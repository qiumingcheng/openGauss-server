# 湖表 DQL 与 DML 代价模型

## 怎样读计划

在 SQL 0.75 湖表上执行 `ANALYZE` 更新可见行数和列统计。用 `EXPLAIN (VERBOSE, COSTS ON)` 查看估值，用 `EXPLAIN (ANALYZE, VERBOSE)` 对照实际访问方式、返回行数和文件覆盖。后者会真正执行语句，写入场景请使用测试库。

```sql
ANALYZE cost_probe;
EXPLAIN (VERBOSE) SELECT id FROM cost_probe WHERE grp = 1;
EXPLAIN (VERBOSE) SELECT * FROM cost_probe WHERE grp = 1;
EXPLAIN (VERBOSE) INSERT INTO cost_probe
    SELECT i, i%8, i::text FROM generate_series(1,1000) i;
EXPLAIN (VERBOSE) UPDATE cost_probe SET grp=grp+1 WHERE id < 200;
EXPLAIN (VERBOSE) DELETE FROM cost_probe WHERE id < 200;
EXPLAIN (VERBOSE) MERGE INTO cost_probe t
    USING (SELECT 1 AS id, 3 AS grp) s ON (t.id=s.id)
    WHEN MATCHED THEN UPDATE SET grp=s.grp
    WHEN NOT MATCHED THEN INSERT (id,grp) VALUES (s.id,s.grp);
```

代价采用 openGauss 优化器的相对单位。下表来自本地 Release 实例，同一份数据含 2,000 个 Delta 版本和一个 8,000 行、3 个行组的 Parquet 文件。为隔离投影影响，前后对照均禁用了索引扫描。基线为 `fb6e23a382`。

| 对照项 | 修改前总成本 | 修改后总成本 | 读写明细 |
|---|---:|---:|---|
| 只返回 id，按 grp 过滤 | 727.00 | 775.01 | Delta 460.00，Parquet 315.01，读取 id 和 grp，预计 56,483 字节 |
| 返回全部列，按 grp 过滤 | 727.00 | 896.26 | Delta 460.00，Parquet 436.26，预计 221,111 字节 |
| 从函数生成 1,000 行并插入 | 15.00 | 84.12 | 子计划 15.00，额外写入 69.12 |

新旧成本差值不能换算为执行时间收益。关注同一版本内不同候选路径的相对排序。专项测试还在 1 万行、有索引的纯 Delta 表上验证了自然选路。出现 9,000 次的键走顺序扫描，只出现一次的键走索引扫描。

## 读路径

串行计划的总成本为 `Base Planner Startup Cost + Delta Scan Cost + Parquet Scan Cost`。两项扫描成本已含各自的准备工作。禁用路径的惩罚以及上层 Sort、Limit、Join、Streaming 成本另计。SMP 让工作线程 0 处理 Delta，按执行器的固定分配顺序分摊整个文件。总成本取最忙线程的工作量，再加基础和线程启动成本。此时两个扫描分项反映所有线程的工作总量，直接相加会高估历时。

| 计划字段 | 计价依据 |
|---|---|
| Delta Physical Rows、Parquet Physical Rows | 存储版本和文件清单估计。已删除、尚未物理清除的版本仍有读取开销。ANALYZE 的可见行数用于 SQL 选择率。 |
| Delta Heap Pages、Delta Toast Pages | 每个载体和 TOAST 的实际块数，分别采用其表空间页成本。下刷后空页仍可能占用 I/O。缺失版本统计时，行数按堆页密度或物理行宽估算。 |
| Parquet Projected Columns、Parquet Projected Bytes | 计入返回列、过滤列及上层需要的列。保留旧行定位信息的写目标、绑定快照和原生分区父表按完整行处理。压缩列统计齐全时，从文件大小扣除未读业务列，保留文件尾及隐藏列。 |
| Parquet Column Stats Files | 使用完整压缩列统计的文件数。投影覆盖全部列时直接使用文件大小。缺列、统计重复、值不可信或超过规划预算时按列宽比例回退。每张表至多一次批量统计查询，限 256 个文件、128 个被裁列和 512 个统计表数据页。 |
| Estimated Pruned Files | 串行 SELECT 仅对可证明的常量条件估计文件裁剪。超过 256 个文件或 4,096 个文件与表达式节点组合时保守计价。执行时独立重做证明，参数、快照和原始过滤条件照常生效。 |
| Estimated Indexed Files、Estimated Read Row Groups、Estimated Parquet Read Bytes | 逐文件评估。未覆盖文件保留完整扫描开销。按候选位置均匀散布估计命中行组，再估算所需压缩数据量。未知行组数按一个不可分割的行组处理。这里不含派生索引文件及删除文件的字节数。 |
| Parquet Preparation Cost、Parquet Decode Cost、Delete Processing Cost | 文件打开、元数据与索引准备，命中行组解码，删除文件和内联位置标记的处理。删除准备已包含在文件准备中。 |

标量索引估算目录、叶页、候选位置排序和按行组回读。Delta 索引复用内核的页面缓存估算，结合索引大小、相关性、NULL 率、数组探测次数和宿主列统计。DiskANN 分开估算搜索、精排和物化候选，区分 PRE、IN、POST 的标量处理方式。候选不足时保留已付的搜索开销，再计完整扫描。图规模、文件内数据聚集程度和压缩分布仍可能估偏。

## 写路径

`ModifyTable` 总成本为输入子计划成本加一次 `Lake Write Cost`。写成本分为下列五项。

| 分项 | 包含的工作 |
|---|---|
| Lake Journal Cost | 事务内记录、行拷贝、新版本载荷和 MERGE 动作表达式 |
| Lake Row Lock Cost | 定位、去重、逻辑行锁和最新版本重检 |
| Lake Publish Cost | 追加新版本，结束 Delta 旧版本，或为文件旧版本追加位置删除标记 |
| Lake Index Maintenance Cost | 已挂载的增量索引维护，含 DiskANN 非空向量的连边估算；文件索引后台重建另计 |
| Lake Partition Routing Cost | 原生分区父表已支持的写入动作定位目标叶 |

`Lake Latest Row Check Cost` 已包含在行锁分项中。`Lake Graph Maintenance Cost` 已包含在索引分项中。无需重复相加。开启行锁时，已提交旧行通常进入 `LakeTxnResolveLatestRow`，它会遍历最新视图以核对行身份，批量修改可能反复读同一张表。分区父表按选中叶的平均读取成本估计。事务私有行有快速路径，混合来源缺少单独统计时保守按已提交行处理。

MERGE 根据连接基数、半连接选择率、WHEN 条件与顺序分摊动作，缺少可用的匹配信息时按一半匹配估计。小批量常量源或数据分布不均时，插入和更新比例可能偏差很大。例如专项用例的两行源实际各插入、更新一行，计划估成两行更新。写成本在生成顶层 ModifyTable 时加入，便于诊断。它不会反向改变已选定的连接策略，也没有扩展 DML 的访问路径支持范围。

模型不预测锁等待、冲突重试、事务最终合并与下刷时机、远端存储延迟或缓存冷热。解码单位、图搜索宽度和索引页占用仍需按实际负载校准。

## 回归入口

使用与 `native_vector_scalar_fusion.py` 相同的隔离实例、SDK 和 gsql 环境。测试账号需能创建测试库与角色，实例需具备 SQL 0.35 至 0.75 升级脚本。测试目录须允许数据库进程访问。普通湖表使用 SQL 0.75。原生分区用例先在独立库使用 0.35 的解绑语义准备数据源，升级到 0.75 后再绑定父表、检查计划并实际读写。

```bash
run=$(mktemp -d)
python3 -B integration/opengauss-native-lake/tests/native_lake_costs.py \
  --data-parent "$run" --output "$run/result.json"
```

结果文件保留测试 SQL、结构化计划和逐项断言。失败现场保留供排查。核心源码位于 `contrib/og_lake/`，其中 `lake_cost.cpp` 负责汇总，`lake_inline_scan.cpp` 和 `lake_analyze.cpp` 采集估价输入，`lake_inline_index.cpp` 与 `lake_inline_ann.cpp` 估算索引访问，`lake_modify.cpp` 计算写入成本。
