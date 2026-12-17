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

## 怎样分开看 Delta 和 Parquet

普通 `EXPLAIN` 只列一个湖表扫描算子。要查这个算子从哪里读数据，加上 `VERBOSE`。下面的第二条语句会执行更新，请在测试库内运行并回滚。

```sql
EXPLAIN (VERBOSE) UPDATE cost_facts SET grp = grp + 10 WHERE grp = 1;

BEGIN;
EXPLAIN (ANALYZE, VERBOSE) UPDATE cost_facts SET grp = grp + 10 WHERE grp = 1;
ROLLBACK;
```

| 看什么 | 怎么读 |
| --- | --- |
| `Delta`、`Parquet` | 同一个扫描算子里的两种数据来源。分别列出计划采用的读法。索引用业务索引名，部分文件有索引时会同时显示索引扫描和顺序扫描。 |
| `cost=a..b` | `a` 是该来源的准备成本，`b` 是含准备工作的总成本。两者都用优化器的相对单位表示。写入成本另见上层的 `Lake Write Cost`。 |
| `rows`、`width` | 将扫描算子预计返回的总行数按两边估计的有效行数占比分配。跳过已剪枝文件，扣除文件已知的删除标记。两边用同一份输出列清单，宽度单位为字节。 |
| `actual rows`、`loops` | 经过本算子过滤后实际交给上层的累计行数，以及进入该来源的次数。当前事务自己写入、尚未发布的行归入 Delta。上层的排序、连接和限制返回条数还会影响最终结果。 |
| `actual time=a..b` | 各次扫描读到首条通过过滤的记录所花的读取时间之和，以及累计读取时间，单位为毫秒。只计读取阶段，扫描前准备索引候选、执行器判断条件和上层写入另计。并行时汇总各线程的读取时间。 |
| `rows=0` 和 `never executed` | 看实际执行部分。前者表示进入过该来源但没有返回记录。后者表示没有进入该来源，如 `LIMIT 1` 从 Delta 拿到一行后就停止。 |

当命中记录集中在一边时，分摊的行数可能有偏差。例如，刚插入的主键只在 Delta 里，按总量分摊时，计划却可能把这行分给 Parquet。判断实际命中情况要看 `actual rows`。索引在执行时回退的情况还可对照 `Delta Access`、`Parquet Access` 和 `Index Fallback`。

使用 `COSTS OFF` 隐藏预估数值，使用 `TIMING OFF` 保留实际行数和次数并关闭计时。用 `FORMAT JSON` 配合 `VERBOSE` 时，读取 `Delta Plan Access`、`Delta Plan Rows`、`Delta Actual Rows` 等字段，Parquet 对应同名后缀。未访问的来源只输出实际次数 0，省略实际行数和时间。没有完整的并行工作线程统计时会注明原因。

## 读路径

串行扫描节点的总成本为 `Delta Scan Cost + Parquet Scan Cost + Other Scan Cost`。两项来源成本都已包含各自的准备工作。其余成本有值时才显示，包含公共启动成本和内核后续加入的表达式计算等，不能再重复加一次 `Base Planner Startup Cost`。上层 Sort、Limit、Join、Streaming 和 ModifyTable 的额外开销另计。

例如，回归用例的 `cost_facts` 表含 16 行 Delta 和 3,072 行 Parquet。`WHERE grp = 1` 选出 193 行，Delta 返回 1 行，Parquet 返回 192 行。`SET grp = grp + 10` 需要做 193 次加法，按每次 0.0025 算，`Other Scan Cost` 为 0.4825。扫描总成本为 `76.4800 + 157.6450 + 0.4825 = 234.6075`，文本计划保留两位小数，显示 234.61。

SMP 让工作线程 0 处理 Delta，按执行器的固定分配顺序分摊整个文件。总成本取最忙线程的工作量，再加基础和线程启动成本。此时两个扫描分项反映所有线程的工作总量，直接相加会高估历时，所以并行计划没有 `Other Scan Cost`。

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

MERGE 先估算匹配、仅源表有、仅目标表有三类行数，再按 WHEN 条件和书写顺序估算各动作的行数。统计信息足够时，连接和写入共用同一份估算。其余场景沿用半连接选择率，无法取得匹配比例时使用一半匹配的默认值。小批量常量源或数据分布不均时，插入和更新比例可能偏差很大。例如专项用例的两行源实际各插入、更新一行，计划估成两行更新。写成本在生成顶层 ModifyTable 时加入，便于诊断。它不会反向改变已选定的连接策略，也没有扩展 DML 的访问路径支持范围。

模型不预测锁等待、冲突重试、事务最终合并与下刷时机、远端存储延迟或缓存冷热。解码单位、图搜索宽度和索引页占用仍需按实际负载校准。

## 怎样看 MERGE 的分支和实际写入量

普通 `EXPLAIN` 按 SQL 中的顺序显示每个 `WHEN` 的条件和动作。同一类分支可以出现多次，每行只执行第一个满足条件的分支。JSON、YAML 和 XML 用有序的 `Merge Actions` 保存各分支。要核对实际插入、更新和删除的行数，在测试库中使用 `EXPLAIN (ANALYZE, VERBOSE)` 并回滚。

例如，目标湖表的 ID 为 1、2、3，源湖表的 ID 为 2、3、4。两表都只有 `id` 和 `val` 两列。以下语句用完整源表做同步。若源表只是部分数据，删除分支也会删除未包含在这批数据中的目标行。

```sql
EXPLAIN MERGE INTO lake_target t USING lake_source s ON (t.id = s.id)
WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)
WHEN NOT MATCHED BY SOURCE THEN DELETE;
```

普通计划节选

```text
Merge on lake_target t  (cost=5.12..11.48 rows=4 width=113)
  Merge Action: WHEN NOT MATCHED THEN INSERT
  Merge Action: WHEN NOT MATCHED BY SOURCE THEN DELETE
  ->  Hash Full Join  (cost=5.12..6.26 rows=4 width=113)
```

全连接返回 4 行，ID 2 和 3 保持不变，插入 ID 4，删除 ID 1。详细计划的 `Lake Insert Rows` 和 `Lake Delete Rows` 均为 1，与实际的 `Merge Inserted`、`Merge Deleted` 一致。若还写了无条件的 `WHEN MATCHED THEN UPDATE`，则预计再更新 2 行。

### 如何估算两边有多少键相同

只知道两侧各有 3 个不同的 ID，无法判断它们是否全部匹配。对两个未过滤基表之间的单列同类型等值连接，原生湖表 MERGE 优先利用现有的 ANALYZE 统计。规划时不扫描业务表。

- 若两边的非空键都估计为唯一，且直方图分别列出了所有非空键，按排序顺序遍历两组值，数出相同的键。本例相同的键为 2 和 3。
- 若直方图只保留部分边界，且两边的整数键都满足“最大值 − 最小值 + 1 等于非空键数”，按连续区间的重叠长度估算。测试中两边各 400 行，重叠 300 行，预计插入 100 行、更新 300 行、删除 100 行，均与实测一致。
- 普通等号不会匹配 NULL。左连接只保留左侧未匹配行，右连接只保留右侧未匹配行，全连接保留两侧未匹配行。

优化器只在有权读取列统计、比较规则兼容时使用上述方法。统计缺失、有高频重复值、稀疏键只保留部分直方图边界、带过滤的来源或多列连接等场景沿用原估算，仍可能有误差。数据分布明显变化后应重新执行 `ANALYZE`。附加的 WHEN 条件仍按选择率估算。

## 回归入口

使用与 `native_vector_scalar_fusion.py` 相同的隔离实例、SDK 和 gsql 环境。测试账号需能创建测试库与角色，实例需具备 SQL 0.35 至 0.75 升级脚本。测试目录须允许数据库进程访问。普通湖表使用 SQL 0.75。原生分区用例先在独立库使用 0.35 的解绑语义准备数据源，升级到 0.75 后再绑定父表、检查计划并实际读写。

```bash
run=$(mktemp -d)
python3 -B integration/opengauss-native-lake/tests/native_lake_costs.py \
  --data-parent "$run" --output "$run/result.json"
python3 -B integration/opengauss-native-lake/tests/native_merge_sync.py \
  --work "$run" --output "$run/merge.json"
```

结果文件保留测试 SQL、结构化计划和逐项断言。失败现场保留供排查。核心源码位于 `contrib/og_lake/`，其中 `lake_cost.cpp` 负责汇总，`lake_inline_scan.cpp` 和 `lake_analyze.cpp` 采集估价输入，`lake_inline_index.cpp` 与 `lake_inline_ann.cpp` 估算索引访问，`lake_modify.cpp` 计算写入成本。
