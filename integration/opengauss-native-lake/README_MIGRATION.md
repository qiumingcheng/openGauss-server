# 原生湖 SQL0.74 迁移资产与新环境接续

SQL 0.75 湖表的 DiskANN 标量过滤开关、JOIN 范围及执行计划示例见[湖表向量与标量过滤](../../公共文档/openGauss原生湖存储/湖表向量与标量过滤.md)。

读写路径的代价计算、执行计划字段和专项验证入口见[湖表 DQL 与 DML 代价模型](../../公共文档/openGauss原生湖存储/湖表DQL与DML代价模型.md)。


本分支为 `qiumingcheng/openGauss-server` 的 `codex/migrate-native-lake`。最初发布时只迁移源码、文档和测试资产，**当时未在新环境编译或复测**；原机历史收据不代表当前机器已经通过测试。本文提供布局、依赖和重建入口，不承诺一键运行；后续新增的显式构建参数见文末。

| 仓内资产 | 工作区映射与用途 |
|---|---|
| 仓库根 | `$CPP_WORKSPACE/.worktrees/opengauss-native-lake`，保留原驱动的产品源码定位 |
| `integration/opengauss-native-lake/` | 原主控驱动与套件 313 文件；使用前恢复到 `$CPP_WORKSPACE/integration/opengauss-native-lake/` |
| `integration/opengauss-native-lake/suites_056_074/` | 从原机 scratch 收录的 24 份 Python，保留 `run_074_compat/replay_056_074/` 层级 |
| `contrib/og_lake/sdk/` | SDK54，`og_lake_parquet_sdk_v5`；原生内部读写 Provider |
| `contrib/og_lake/sdk_external/` | SDK6，`og_lake_parquet_sdk_v6`；PGL-2 外部 Parquet Provider，独立保存 7 份源码，不替换 SDK54 |
| `公共文档/openGauss原生湖存储/` | 设计、交接、迁移指南及筛选后的历史回执；驱动需要时恢复到工作区同名主题目录 |

两个 SDK 需分别构建、安装。外部表使用 `<GAUSSHOME>/lib/postgresql/og_lake_external_sdk/libog_lake_sdk_arrow.so`；SDK54 的库不能代替 SDK6。SDK6 可传给 `sdk/build_provider.py --provider-source`，其余参数及依赖构建说明见迁移指南。

下面命令只用于新机器获取发布分支及恢复最小目录布局。先进入你选择的 `cpp` 工作区根；已有路径时停止自动创建，检查所属仓库、分支和 dirty 状态，再人工决定接续方式。这里不更新已有目录，不执行构建或测试：

```bash
export CPP_WORKSPACE="$(pwd -P)"
LAKE_SOURCE="$CPP_WORKSPACE/.worktrees/opengauss-native-lake"

if [ -e "$LAKE_SOURCE" ] || [ -L "$LAKE_SOURCE" ]; then
    printf '%s\n' '源码路径已存在，请先核对；本段不覆盖。'
    git -C "$LAKE_SOURCE" status --short --branch
    git -C "$LAKE_SOURCE" remote -v
else
    mkdir -p "$CPP_WORKSPACE/.worktrees"
    git clone --branch codex/migrate-native-lake --single-branch \
        https://github.com/qiumingcheng/openGauss-server.git "$LAKE_SOURCE"
fi
```

确认上面的源码确为所需发布分支后，分别恢复辅助目录；已有目录仅提示，不覆盖：

```bash
for LAKE_RELATIVE in integration/opengauss-native-lake 公共文档/openGauss原生湖存储; do
    LAKE_TARGET="$CPP_WORKSPACE/$LAKE_RELATIVE"
    if [ -e "$LAKE_TARGET" ] || [ -L "$LAKE_TARGET" ]; then
        printf '已有目录，请先检查并整合：%s\n' "$LAKE_TARGET"
    else
        mkdir -p "$(dirname "$LAKE_TARGET")"
        cp -a "$LAKE_SOURCE/$LAKE_RELATIVE" "$LAKE_TARGET"
    fi
done
```

辅助目录采用副本是因为部分脚本用 `Path(__file__).resolve().parents[...]` 推导工作区；软链接会解析回产品仓路径，不能保证原推导成立。后续修改辅助副本时，应与仓内对应资产明确同步，避免两份代码分叉。

异机执行前还需要核对以下接续事项；这里保留最初迁移时的缺项说明，后续参数接口见文末：

- 检查 `ROOT`、`WORKSPACE` 及 `/home/qiumc/data/code/cpp` 硬编码，统一使用本机 `CPP_WORKSPACE`。仅导出环境变量不会自动改变未读取该变量的脚本；按上面布局复制后仍需检查硬编码。构建包装脚本、`binarylibs`、`.reference`、`.install` 和数据库目录不是随仓发布的可运行环境，按指南准备，或使用指南的直接构建入口。
- 24 份脚本位于 `suites_056_074/`：两份根脚本、`run_074_compat/` 下四份脚本及 `replay_056_074/` 下十八份脚本。`run_074_scale_soak_and_datavec.py` 的旧 scratch `REPLAY_DIR` 应改为其同目录下的 `replay_056_074`；其他旧 scratch 引用也要检查。Python 外部依赖包括 `numpy`、`psycopg2`；直接导入的本地助手随主驱动一并收录。
- scale/soak 的 `EXPECTED_SDK54`、`EXPECTED_SDK6`、`EXPECTED_RELEASE_CONF` 及旧 `build.json` 路径是历史身份约束。新机器应先形成真实构建回执，再明确更新引用和预期值；不能删除校验、伪造收据或把原机 hash 当作新构建验收。
- **完整运行 `verify_074_suite.py` 的 Part B 必须准备 DuckDB/DuckLake 参考构建**，不只是可选性能对拍依赖。参考版本按 `source-lock.json` 和迁移指南锁定；脚本当前指向 `$CPP_WORKSPACE/.reference/opengauss-native-lake/build/duckdb-gcc10/duckdb`。

2026-11-21 的文档补充曾保留脚本原始内容及历史指纹：`pq_native_build_inputs.py`、`pq_sql020_build_inputs.py` 涉及历史收据的 `invariant_guards`，`reference.sh` 涉及 `source-lock.json` 的 `script_sha256`。当时路径参数化尚未完成；后续适配见下文，确需修改时应保留旧回执，审查改动后为新环境重新生成并核验依赖及构建身份，不能删除校验或把旧 SHA 当成新环境已通过的证据。两仓登记与完整操作说明见[迁移与异地复测指南](../../公共文档/openGauss原生湖存储/迁移与异地复测指南.md)。

迁移指南及设计文档的历史绝对路径、`file://` 链接、旧 bundle/patch 运输包是原机证据定位。它们不表示引用附件均在 Git 仓库中，也不表示相应数据库、二进制、日志或完整 `验证/` 已随仓发布。后续运行验证必须记录实际远端提交、本机源码差异、构建与测试结果。

## 重建环境的显式构建入口

缺少历史 `deliverables/` 包装脚本时，可向 `build_driver.py` 传入仓内
`native_build_entry.sh`。该入口实现迁移指南的 Make 配置、安装和独立实例初始化；
Debug 使用 `-O0 --enable-debug --enable-cassert`，Release 使用 `-O2`。
每个画像必须使用独立、尚未 configure 的工作树；入口不会清理或覆盖已有工作树。
实例初始化使用本次安装的 `gs_initdb`，已有非空数据目录若缺少 `PG_VERSION` 会被拒绝。

先按指南完成 CRoaring OOM 变体及私有 OpenBLAS 构建。新的 OpenBLAS 回执必须同时
提供独立记录的 SHA256；旧回执默认指纹保留，线程、PIC、符号前缀、文件清单和所有权
检查继续生效。以下变量应指向本次实际成功构建的回执，不能使用历史成功记录代替：

```bash
python3 "$CPP_WORKSPACE/integration/opengauss-native-lake/build_driver.py" \
  debug full --run-id native_debug_repro --jobs 2 \
  --build-entry "$CPP_WORKSPACE/integration/opengauss-native-lake/native_build_entry.sh" \
  --roaring-build "$ROARING_BUILD_RECEIPT" \
  --pq-in-tree --blas-build "$BLAS_BUILD_RECEIPT" \
  --blas-build-sha256 "$BLAS_BUILD_RECEIPT_SHA256"
```

Release 使用 `release full` 和另一个唯一 `--run-id`；后续 restart/incremental
仍需传入相同依赖和显式入口。构建回执记录入口、源码、依赖、已安装二进制及实际运行
进程身份。初始实例限制 `max_process_memory=3GB`，性能测试前应记录实际机器资源与配置。
SDK54/SDK6 的构建和部署、CMake 构建以及完整数据库回归仍按迁移指南分别执行；
Make 驱动的基本 SQL 成功不等于 SQL0.74 全量回归通过。

规模与长稳入口支持 `--roaring-build`、`--blas-build`、`--blas-build-sha256`、
`--build-entry`、`--source`、`--sdk54-sha256`、`--sdk6-sha256` 和
`--release-conf-sha256`。SDK 预期指纹从独立构建回执取得；配置预期指纹应在实例
准备完成时记录，测试时校验，不能在测试失败后用实际输出更新预期。
历史回归目录使用脚本旁的 `replay_056_074/`，Release 默认源码为独立的
`.worktrees/opengauss-native-lake-release`。

`run_060_suite.py` 是需单独执行的 Debug 自动维护套，不在 Release 历史批量循环中。
完整运行需使用真实 Debug 构建/重启回执、`enable_thread_pool=on`、4 个 worker、
`enable_lake_maintenance=on`，并按 `worker_060.py` 设置自动 flush 阈值和时间预算；
调用时传 `--build <回执> --output <新目录> --pool on --maintenance on`。
不要用 `--manual-only` 代替完整自动维护验证。结束后恢复原配置并停止不再需要的实例。

## SDK54 有界读取迁移修复（2026-11-22）

从发布源码 `88d9d321` 重建的内部 SDK54 在 SQL0.74 完整用例的 1536 维
`ANALYZE` 阶段触发 `file provider reallocation budget exceeded`。
`LakeFileLimits()` 的 64 MiB 预算独立于 `work_mem`；调整宿主排序内存不能解决此问题。
迁移的 `sdk/arrow_parquet_provider.cpp` 缺少设计正文已记录、且同提交
`sdk_external/arrow_parquet_provider.cpp` 中已有的逐行组读取与内存不足缩批续读实现。

修复将同一公共 reader 实现恢复到 SDK54：只对内存不足缩小未交付批次，重开不可变
行组并精确重放已交付前缀，非整除边界使用 Slice；取消、I/O、模式错误保持终止语义，
单行仍无法容纳时继续报内存不足。64 MiB 预算、瞬时旧/新缓冲计账和 C ABI v1–v5
保持原合同，SDK6 的文件描述符接口不引入 SDK54。SDK 是独立共享库，需按指南重新
构建、记录新 SHA256 并在停止实例后部署；原库和旧构建回执保留原归属。

新增独立 C ABI 回归入口（需已构建锁定 DuckDB、Arrow 头文件和候选 SDK）：

```bash
python3 "$CPP_WORKSPACE/integration/opengauss-native-lake/sdk/test_reader_budget.py" \
  --library "$NEW_SDK54_SO" \
  --previous-library "$OLD_SDK54_SO" \
  --output "$CPP_WORKSPACE/公共文档/openGauss原生湖存储/验证/sdk54_reader_budget_repro"
```

`--previous-library` 可选，仅在保留旧库、需要重现修复前错误时提供。用例固定 320 行、
65 行初始批次与 8 MiB 预算，前 65 行为短文本、后续为 64 KiB 文本；验证已交付
65 行后缩批的非整除续读、全部业务字节与物理位置、未释放批次拒绝、取消及终止性 OOM。
原 SDK 读取合同测试、PQ Parquet 探针和 SQL0.74 完整入口仍需运行，不能用该专项
代替完整复测。原始主套件及兼容性断言无需修改。

## Debug 高维索引准备超时

本机 Debug/O0＋断言构建的 768 维索引准备超过主套默认的 300000 毫秒，原始运行
按规定返回 SQLSTATE 57014 并保留失败记录。主套新增 `--index-fixture-timeout-ms`，
默认仍为 300000，仅包围三处 `build_lake_index` 准备操作，结束或异常时立即恢复原值。
查询及 ANALYZE 超时、固定数据规模、召回率和一致性断言均不因此变化。
性能比较仍使用 Release；慢速 Debug 环境可显式运行：

```bash
python3 "$CPP_WORKSPACE/integration/opengauss-native-lake/suites_056_074/verify_074_suite.py" \
  --profile debug --mode full --dims 32,128,384,768,1536 \
  --index-fixture-timeout-ms 1800000
```

主套发生异常时会保留其独立数据库、角色和临时文件，并打印 `failed-run.json`
位置；成功运行仍清理自身夹具。不要把失败记录改成通过，也不要清理尚需诊断的现场。


## 本机完整复测范围（2026-11-22）

Make Debug/Release和CMake Release构建安装通过；SQL074 Release/Debug完整入口通过，
三画像兼容性361项通过（Release122、Debug117、ann-debug122），SQL060完整Debug自动维护10阶段通过，
Release历史15次调用、datavec3项、百万行规模、20k/50k向量和80表线程池压力入口通过。
ann-debug复用已验证Debug ELF及独立数据库；全部实例已停止，原配置已恢复。
本轮14个计划分组均有实际通过回执；PQ组件83＋270项、新SDK54预算专项1971项另列，不能混为一个用例总数。

这不是所有性能场景均获益：8000行PQ比exact慢，50k行PQ平均/最低Recall为0.96/0.8；
完整五档维度主套Recall为1.0属于不同固定输入。详细数值、6项迁移修复和未验证边界见
[迁移指南本机复测记录](../../公共文档/openGauss原生湖存储/迁移与异地复测指南.md#2026-11-22-openeuler-wsl2-异地重建复测结果)。
72小时生产长稳、真实S3/OGRAC等原后置边界不因本轮通过而关闭。

## P1 补充测试资产（2026-11-22，静态迁移）

本次新增 16 个文件：原盘点的 14 份脚本/探针/原型，加 SDK6 构建助手和 README。
测试目录共 357 文件。为调用链配套修改 16 份 replay 和 3 份兼容脚本的路径配置；
首次发布时没有编译或运行新增用例。后续本机 P1 增量复测见下文。
全部映射见[待提交与补充测试用例清单](../../公共文档/openGauss原生湖存储/原生湖SQL074待提交与补充测试用例清单.md)。

| 入口 | 用途 |
|---|---|
| `suites_056_074/run_074_compat/run_074_smp_closure_suite.py` | N7-SMP 闭环、故障注入、PREPARE/ReScan、扩展类型与宽列 |
| `suites_056_074/run_074_release_perf_bench.py` | Release 主性能、240k 行 SMP 与并发 flush 读延迟 |
| `suites_056_074/run_074_debug_history_campaign.py` | SQL056～070 Debug/线程池/ann-debug 历史回归与 datavec |
| `suites_056_074/run_074_compat_campaign.py` | 三画像 SQL071～073 兼容性＋SMP 闭环编排 |
| `suites_056_074/run_074_release_campaign.py` | Release 兼容性、SMP 和主性能编排 |
| `sdk_external_tests/run_probe.sh` | SDK6 ordinal、fd、openat2 锚点和宿主路径准入四探针 |
| `sdk_external_tests/build_sql_prototype.py`、`run_sql_prototype.py` | 私有 SQL 测试模块构建与隔离实例探针；不属于生产接口 |

沿用文首的真实 `cpp/integration/opengauss-native-lake` 目录副本，不能软链；
设置 `CPP_WORKSPACE`，数据库用户通过 `PGUSER` 或 `--user` 指定。
SMP 和性能入口可单独指定 host/port；总编排会管理已有固定画像端口与配置，
须在专用测试工作区运行。Debug 历史编排还保留结束后无 gaussdb 的原断言。
尚未修改的其他旧 helper 继续遵循上文的路径/冻结指纹限制，不能把此次小范围适配称为全部测试可移植。

基础入口示例（须先准备匹配安装、实例及依赖；以下命令本轮未执行）：

```bash
export S="$CPP_WORKSPACE/integration/opengauss-native-lake/suites_056_074"
python3 "$S/run_074_compat/run_074_smp_closure_suite.py" --profile debug --out "$OUT/smp.json"
python3 "$S/run_074_release_perf_bench.py" --profile release --out-dir "$OUT/performance"

python3 "$S/run_074_debug_history_campaign.py" \
  --workspace "$CPP_WORKSPACE" --source "$CODE_BASE" \
  --build-receipt "$DEBUG_BUILD_RECEIPT" \
  --build-entry "$CPP_WORKSPACE/integration/opengauss-native-lake/native_build_entry.sh" \
  --roaring-build "$ROARING_BUILD_RECEIPT" \
  --blas-build "$BLAS_BUILD_RECEIPT" --blas-build-sha256 "$BLAS_BUILD_RECEIPT_SHA256" \
  --expected-sdk54 "$SDK54_SHA256" --expected-sdk6 "$SDK6_SHA256" \
  --expected-debug-conf "$DEBUG_CONF_SHA256" --expected-ann-debug-conf "$ANN_DEBUG_CONF_SHA256"

python3 "$S/run_074_compat_campaign.py" \
  --workspace "$CPP_WORKSPACE" --build-receipt "$DEBUG_BUILD_RECEIPT" \
  --immutable-manifest "$IMMUTABLE_MANIFEST" --campaign-id native_074_compat_repro_01
python3 "$S/run_074_release_campaign.py" \
  --workspace "$CPP_WORKSPACE" --build-receipt "$RELEASE_BUILD_RECEIPT" \
  --expected-sdk54-sha256 "$SDK54_SHA256" --expected-sdk6-sha256 "$SDK6_SHA256" \
  --out-dir "$OUT/release_campaign"
```

`IMMUTABLE_MANIFEST` 是四键 JSON：`SDK54_SO`、`SDK6_SO`、`DEBUG_CONF`、
`ANN_DEBUG_CONF`，值为从真实构建/原始配置独立记录的 SHA256 字符串。
不得在失败后用实际值替换预期值。Release 编排沿用 SDK 部署步骤：若 Release
安装缺失或指纹不同，从 Debug 安装复制 SDK 目录，复制前后均核验指定 SHA；
执行完停止 Release。兼容编排结束停止 debug/ann-debug 并恢复原始配置。
Debug 历史编排使用仓内 PQ 及显式 BLAS/CRoaring 收据，保留原 SDK/配置校验。

SDK6 夹具与私有模块命令见 [sdk_external_tests/README.md](sdk_external_tests/README.md)。
探针需要锁定 DuckDB、已构建 SDK6 与实际输入 SHA；私有模块还需匹配 Debug
源码/安装的实际编译参数，可用 CMake 编译数据库或核对后的 Make 编译条目。脚本创建新的输出与独立实例，
保留失败回执；原机 Parquet、二进制、旧模块和历史日志没有作为发布文件上传。

本机 P1 增量复测已完成：Release 147 项与四阶段主性能，三画像兼容 399 项，
历史回归三画像各 16 次套件调用、独立 SQL060 自动维护 10 阶段及 datavec 3/3，
SDK6 独立探针 4/4、私有 SQL 17/17。目录修正、测试准备问题和两次历史非零退出
见[迁移指南的 P1 增量复测记录](../../公共文档/openGauss原生湖存储/迁移与异地复测指南.md#2026-11-22-p1-增量复测)。

SDK6 隔离 SQL 可以由 openGauss FastCheck 调度。在已配置源码树执行
`make -C src/test/regress fastcheck PART=.og_lake_sdk6`。此分组沿用原有
17 项断言并保存逐项结果。构建收据、SDK6 库及环境参数见
[SDK6 FastCheck 配置](sdk_external_tests/README.md#fastcheck-sdk6-sql-lane)。

原生湖的完整用例入口是 `make -C src/test/regress fastcheck PART=.og_lake`，
共 41 个调度条目，覆盖 SQL074 主套、兼容与历史回归、规模和性能测试、SDK/PQ/位图、
175 个已实现的任务用例和 130 个独立测试脚本。另有资格门分组 `.og_lake_gates`。
各组的实际安装、构建回执、历史夹具和逐脚本参数见
[原生湖 FastCheck 配置](fastcheck/README.md)。从 `.og_lake_smoke` 开始核对本机环境。
缺少前置条件时调度会报失败并保留明细。已有原生断言与固定输入由原驱动执行。

## SQL 0.75 湖表 MERGE 全量同步

单节点普通原生湖表可以按列名更新和插入。下例假设 `src` 是完整快照，`dst` 是目标湖表。

```sql
MERGE INTO dst t USING src s ON (t.id = s.id)
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;
```

**源表为空时，最后一个分支会删除目标表的全部记录。** 增量批次通常应省略这个分支。
只在目标表存在的行也可以用 `WHEN NOT MATCHED BY SOURCE AND t.flag = 1 THEN UPDATE SET flag = 0` 处理。
这个分支只能引用目标列。星号按目标可写列名查找源列，包含可写的匹配键，忽略多余源列，缺列或重名会报错。
并发改键导致匹配关系变化并返回 `40001` 时，使用新快照重试整个事务。
新语法暂不支持直接使用原生湖分区父表。需要全连接时，连接条件须支持哈希连接或归并连接。

复测前准备独立的单节点实例，安装 SQL 0.75 和从 0.35 升级所需的脚本。配置本机套接字目录
`PGHOST`、`PGPORT`、`PGUSER` 和 `PGDATA`。账号需要建库、创建角色及安装扩展的权限。
从产品仓根目录使用装有 psycopg2 的 Python 执行[专项脚本](tests/native_merge_sync.py)。
脚本保留本次新建的数据库、角色和存储目录，方便核对结果。

```bash
case_dir=$(mktemp -d)
python3 -B integration/opengauss-native-lake/tests/native_merge_sync.py \
  --work "$case_dir" --output "$case_dir/results.json"
```

## SQL 0.75 默认使用 GV 布局

单节点新库执行 `CREATE EXTENSION og_lake` 时，内核在同一事务内安装 `og_lake_gv 1.1` 并创建 `lake_catalog`。管理员按原流程配置内部所有者和 `lake_srv`。新建普通湖表时，省略 `binding_mode` 即使用 GV 布局，默认 `lake_schema` 为 `main`。建表和注册一起提交或回滚，业务读写在建表提交后开始。

在已配置的独立测试库中，使用扩展管理员，开启自动提交。以下示例中，业务表和物理表所在的 `public` 模式由管理员持有。

```sql
CREATE FOREIGN TABLE public.orders (id int, txt text, flag int)
    SERVER lake_srv;
INSERT INTO orders VALUES (1, 'new', 1), (2, 'new', 1);
SELECT lake_catalog.freeze('orders'::regclass);
UPDATE orders SET txt = 'paid' WHERE id = 1;
DELETE FROM orders WHERE id = 2;
SELECT lake_catalog.compact('orders'::regclass);
SELECT lake_catalog.flush_candidate('orders'::regclass);
SELECT lake_catalog.publish('orders'::regclass);
SELECT * FROM orders ORDER BY id;
```

结果应只剩 `(1, 'paid', 1)`。业务表使用原生扫描和写入算子。增量表和删除表分别按 `row_id` 建索引，更新保留行号。冻结后新写入进入下一代。只向业务角色授权宿主表，不直接改内部表或重置行号序列。

### 已有库和原有脚本

- 已有表保留原布局。已安装 `og_lake 0.75` 且缺少 GV 的库，管理员首次按默认方式建表时会在该事务内补装。已有同名模式或对象发生冲突时会报错并回滚，需先核查对象归属。
- 已安装 GV 1.0 的库，安装匹配的新内核及扩展文件后，由管理员执行 `ALTER EXTENSION og_lake_gv UPDATE TO '1.1';`。默认建表不会自动升级已有系统表。验证版本可用 `SELECT extname,extversion FROM pg_extension WHERE extname IN ('og_lake','og_lake_gv');`。
- 原脚本如需兼容新库和旧库，使用 `CREATE EXTENSION IF NOT EXISTS og_lake_gv;`。已显式指定 `OPTIONS (binding_mode 'gv', lake_schema 'main')` 的脚本保留原流程，建表提交后再调用 `lake_catalog.register_table`。默认方式创建的表已注册，勿重复注册。
- 显式指定 `OPTIONS (binding_mode 'create', lake_schema 'main')` 仍创建原生合并增量表。已有的 `attach` 绑定按原方式使用。

### 下刷与系统表

在自动提交下，符合直接写文件条件的整批 `compact` 分批读取冻结数据和旧快照，按 `row_id` 合并并写入候选 Parquet。候选文件和合并进度同步提交。小批量、显式事务、指定批量上限等场景仍可走原路径。

推荐使用 `lake_catalog.flush_candidate('orders'::regclass)`，传入业务表名。此函数在维护锁内确定候选表。返回 `false` 表示合并时已直接生成文件，省去一次空下刷。返回 `true` 表示本次已调用原生下刷，适用于分批合并、内联数据以及升级前的进度记录。已有脚本仍可显式调用 `og_lake.flush('orders_snap2'::regclass)`。

两种方式都需要调用 `publish`。它会独立核对物理文件、行数、行号和位置，确认没有未下刷的记录后才切换快照。计时应覆盖从冻结到发布的全部步骤。

大表可将示例的合并步骤替换为 `SELECT lake_catalog.compact('orders'::regclass, 50000)`。每批单独提交，返回 -1 时继续，返回非负数时合并完成。若单批超出事务写集限制，回滚该批并降低批量。若候选表尚有未下刷的行，继续下刷该候选表，完成后重试发布。

| `lake_catalog` 中的表 | 在当前实现中的用途 |
|---|---|
| `table_info` | 打开表时核对表名、UUID、当前快照，写入时检查只读标志。发布时校验父快照并切换当前版本。 |
| `snapshot` | 建表和发布时记录各代快照、父子关系及摘要。当前读路径通过 `gv_binding` 找到物理快照表，历史记录用于追溯。 |
| `datafile` | 发布时登记文件路径、行数、大小和首行标识。优化器使用行数和大小估算代价。实际读文件仍经 `snapN` 的原生文件元数据。 |
| `flush_state` | 标识一次下刷的状态、阶段和已处理行数，支持分批续跑，并阻止提前或重复发布。 |

此布局限单节点普通湖表和 READ COMMITTED。底层文件仍由本机 og_lake 管理，未验证真实 GV 实例互操作。每代完整合并会增加维护成本。业务索引、在线修改表结构和绑定历史快照读取未在新布局开放。

复测使用独立测试实例，配置本地套接字 `PGHOST`、`PGPORT`、`PGUSER`、`PGDATA` 和带 psycopg2 的 Python。以下命令从产品仓根目录运行，会创建测试库、角色和文件并保留结果。

```bash
case_dir=$(mktemp -d)
tests=integration/opengauss-native-lake/tests
python3 -B "$tests/native_gv_default.py" --work "$case_dir" --output "$case_dir/default.json"
python3 -B "$tests/native_gv_refresh_upgrade.py" --work "$case_dir" --output "$case_dir/upgrade.json"
python3 -B "$tests/native_gv_refresh.py" --work "$case_dir" --rows 300000 --output "$case_dir/refresh.json"
python3 -B "$tests/native_gv_flush_bench.py" --work "$case_dir" --rows 10000 --repeats 9 --output "$case_dir/conditional.json"
python3 -B "$tests/native_gv_flush_bench.py" --work "$case_dir" --rows 10000 --repeats 9 --explicit-flush --output "$case_dir/explicit.json"
python3 -B "$tests/native_gv_layout.py" --work "$case_dir" --rows 300000 --output "$case_dir/gv.json"
python3 -B "$tests/native_gv_bench.py" --work "$case_dir" --repeats 9 --output "$case_dir/delta.json"
python3 -B "$tests/native_gv_bench.py" --work "$case_dir" --snapshot --gv-first --repeats 9 --output "$case_dir/snapshot.json"
python3 -B "$tests/native_dml_epq.py" --work "$case_dir" --output "$case_dir/epq.json"
python3 -B "$tests/native_dml_txn.py" --work "$case_dir" --spill --output "$case_dir/txn.json"
```

## DStore 湖表闪回

`og_lake_gv_flashback` 是可选的 SQL 扩展。它支持单节点 GV 原生湖表和本地 GV 兼容视图，可在 `og_dstore_row` 行级或 `og_dstore` 存页路径上使用。需要已安装的 `og_lake 0.75` 和 `og_lake_gv 1.1`。使用兼容视图时还需 `og_lake_gv_view`。函数使用调用者权限，仅供持有扩展、业务表和模式的管理员在 READ COMMITTED 下执行。

**恢复点是已经发布的整表快照。** 时间参数按 `lake_catalog.snapshot.timestamp_ms` 选取不晚于指定时间的最近一次发布，同一毫秒内选快照号最大的版本。快照只包含冻结时纳入下刷的记录。冻结后的写入即使在发布前已提交，也要到下次下刷才进入快照。需要保留尚未下刷的数据时，先完成一次正常下刷并核对新快照。跨列结构版本、历史数据已过期或快照身份无法核对时会报错。

沿用上面的 `public.orders(id int, txt text, flag int)` 示例。先确认要恢复的快照号，下面以第 2 号为例。

```sql
CREATE EXTENSION IF NOT EXISTS og_lake_gv_flashback;

SELECT s.snapshot_id, to_timestamp(s.timestamp_ms / 1000.0) AS published_at,
       s.summary->>'rows' AS published_rows
FROM lake_catalog.snapshot s JOIN lake_catalog.table_info t ON t.id=s.table_id
WHERE t.namespace='public' AND t.table_name='orders'
ORDER BY s.snapshot_id DESC;

SELECT * FROM lake_catalog.flashback_query('public.orders', 2::bigint)
    AS h(id int, txt text, flag int) ORDER BY id;
SELECT * FROM lake_catalog.flashback_query('public.orders', clock_timestamp()::timestamptz)
    AS h(id int, txt text, flag int) ORDER BY id;

BEGIN;
SELECT lake_catalog.flashback_table('public.orders', 2::bigint);
SELECT * FROM public.orders ORDER BY id;
ROLLBACK;
```

示例用 `ROLLBACK` 演练恢复。正式恢复时，核对结果后用 `COMMIT` 提交。也可以将 `2::bigint` 换成带时区的时间。返回值为选中的历史快照号。恢复会替换当前未下刷的变更，提交后这些变更没有自动备份。恢复期间持有业务表的排他锁，直到事务结束，建议先查询核对，再在维护窗口内执行恢复。冻结或导入未完成时，先结束相应操作。

- 查询按表和快照号找到历史 Snap。原生表从发布文件清单定位行版本，兼容视图从对应 Snap 首次写入定位版本。随后调用 `og_lake.time_travel` 读取原始业务列。
- 恢复先清空活动 Delta 和 Delete，再按 `row_id` 比较历史数据与当前 Snap。历史独有行写入 Delta，当前独有行写入 Delete，内容不同的行两边各写一条。相同行继续从当前 Snap 读取。需要扫描两侧数据，差异很大时写入和锁等待成本也会增大。
- 整个恢复操作可以回滚。原有 Parquet、行号、序列和已发布快照号保持不变。若要为恢复结果生成新的快照，继续使用正常冻结和发布流程。

复测使用专用 DStore 实例，先按原有脚本准备两个表空间及本机连接环境。脚本为每次运行新建独立测试库，保留 SQL 日志和数据库。以下从源码根目录执行，`case_dir` 指向已有的私有测试目录，输出文件名须未被使用。

```bash
for space in og_dstore_row og_dstore; do
    DSTORE_TABLESPACE="$space" python3 -B integration/dstore/flashback.py \
        --work "$case_dir" --output "$case_dir/flashback-$space.json"
done
```

## SQL 0.75 通过 GV 双层视图写入

本地可选扩展 `og_lake_gv_view` 用于迁移前验证。原外表入口和默认的 `og_lake_gv 1.1` 布局保持不变。新扩展在独立测试库创建一组兼容 GV 的视图、表和序列。业务读写只访问公开视图，普通 SELECT 仍按视图定义展开。内层视图合并活动 Delta、冻结数据和 Snap，并用 Delete 过滤旧行。

### 试用

使用单节点、读已提交的隔离测试库。安装 `og_lake`、创建本地目录和 `lake_srv` 的管理会话需保持 `enable_default_ustore_table=off`，以保证内部元数据使用 AStore。建好目录后可恢复业务会话的默认设置。先按上节准备内部所有者和目录。由同时拥有扩展和业务模式的管理员执行以下示例。模板只提供列定义，支持常量默认值。请使用新的对象名。

```sql
CREATE EXTENSION og_lake_gv_view;
CREATE TABLE public.gv_shape(id int, amount int NOT NULL, note text);
SELECT lake_catalog.create_view_table('public','gv_orders','public.gv_shape'::regclass,'gv');

SET enable_native_lake_dml = on;
INSERT INTO public.gv_orders VALUES (1,10,'a'),(2,20,'b');
EXPLAIN (VERBOSE, COSTS OFF) UPDATE public.gv_orders SET amount=amount+1 WHERE id=1;
UPDATE public.gv_orders SET amount=amount+1 WHERE id=1;
DELETE FROM public.gv_orders WHERE id=2;
MERGE INTO public.gv_orders t
USING (SELECT 1 AS id, 3 AS inc UNION ALL SELECT 3, 7) s ON (t.id=s.id)
WHEN MATCHED THEN UPDATE SET amount=t.amount+s.inc
WHEN NOT MATCHED THEN INSERT(id,amount) VALUES(s.id,s.inc);
SELECT id,amount FROM public.gv_orders ORDER BY id;
```

预期返回 `(1,14)` 和 `(3,7)`。详细写计划显示 `Lake View Write: Native`。加上 `ANALYZE` 会真正执行写操作，并显示 `Lake View Rechecks`。如仅需试验，可以用事务包住语句再回滚。序列取号可能留下间隔。

### 本地视图布局

第四个参数只决定新建测试对象的布局。旧库中已经安装的同版本扩展不会自动取得新 SQL，建议在新建的隔离库中验证。

| 参数 | 公开视图和内部视图 | 写入触发器 | 行号索引 |
|---|---|---|---|
| `gv` | 两个独立的 UNION ALL，内部视图名为 `lake_inner_<uuid>` | 按事件拆成三个触发器 | Delta 和 Delete 使用普通 B-tree |
| `gv_no_dt_index` | 同上 | 同上 | 仅 Delete 有行号索引 |
| 省略或 `projection` | 原本地公开视图投影 `<表名>_inner` | 一个触发器处理三个事件 | 两个主键 |

前两种布局使用同一个扩展函数模拟三个系统触发器。正常和冻结状态按同一套规则生成两个视图。写计划只对目标视图的副本增加隐藏行号，公开视图仍承担业务权限检查。执行前核验 UUID、命名空间、属主、列映射、物理对象依赖、代次和删除条件。两视图各自绑定实际的数据源，无须依赖公开视图引用内部视图。原有 SELECT 和写入语句的只读来源不增加隐藏列。

- 旧路和原生路径使用相同的事务级行锁。锁键使用行号低 32 位，实际找行和重检使用完整 64 位行号。相差 2³² 的行可能相互等待。序列须保持正步长、NO CYCLE 和 CACHE 1。
- 推荐为 Delta 保留行号索引。普通索引探测发现重复可见行号会终止语句。缺索引时，UPDATE、DELETE 和 MERGE 需要将无索引表的锁升级到 `ShareRowExclusiveLock` 并持有至事务结束。按需为每个快照建立行号与物理位置的临时映射，合计受 `work_mem` 限制。并发冲突可能返回 `40001`，映射空间不足报 `54000`。纯 INSERT 不建映射，缺少行号索引时首次取号会检查一次活动 Delta。
- 新布局允许 Snap 的只读授权。禁止直接写入内部表，禁止给业务角色开放行号序列或内部视图。加列保留公开视图的授权和 OID，并重建内部视图。另有回归用例模拟两个视图都换 OID 的情况。

### 使用限制

- `enable_native_lake_dml` 是会话级参数，默认关闭。开启后，只有通过身份和布局校验的业务视图才由 ModifyTable 写入。开关变化时使缓存计划失效。关闭后，INSERT、UPDATE、DELETE 沿用本地模拟的系统触发器，双层视图上的 MERGE 不再可用。旧触发器无法区分业务值完全相同的多行时会拒绝修改。
- 首期 MERGE 每类分支最多一条，支持匹配更新、未匹配插入及动作条件。同一目标被重复修改报 `21000`。并发导致原匹配丢失时报 `40001`，需要重试事务。原生外表支持的星号、BY SOURCE、多 WHEN、DELETE 和 DO NOTHING 未扩展到此视图入口。
- 用 `lake_catalog.freeze_view_table`、`publish_view_table` 和 `add_view_column` 复测换代和加列。物理后缀来自当前代次与冻结状态。逻辑快照号独立管理。新布局可以省略本地 `summary.relation_oid`，如果存在则须与视图依赖一致。大批更新或删除会持有每行一把事务级逻辑锁，应在目标环境按同时在途的行数验证共享锁容量。
- 管理员可查询 `lake_catalog.gv_view_settings` 核对参数是否存在、当前值、默认值及生效范围。未接入的 GV 参数显示为不可用。`gv_view_indexes` 用于核对模拟的索引目录，`gv_view_snapshot_indexes` 显示本地真实文件索引状态。两者都不改变优化器选路。
- 大批量发布应在自动提交下单独执行 `SELECT lake_catalog.publish_view_table('gv_orders'::regclass)`。先用 `freeze_view_table` 冻结数据。满足直写条件时使用现有流式文件写入器。显式事务或不满足直写条件的类型会走原有事务写入路径，受 64 MiB 写集限制。内部函数 `gv_view_stage` 不供单独调用。
- 业务账号只授予公开视图的必要权限。请勿直接修改私有对象或目录。该扩展用于本地验证。GV 的 Dstore、Formation、Xstore、导入发布流程与旧路径重试逻辑需在 GV 实机验收。

### 选择 Delta 和 Delete 的行存引擎

新装 `og_lake_gv_view` 后，管理员可以在模板表上显式选择 UStore。Delta 和 Delete 继承模板表的存储类型，换代时再继承上一代 Delta 的类型。UStore 使用 UBTree，AStore 使用 B 树。选择 `gv_no_dt_index` 时只有 Delete 建立非唯一的 `row_id` 索引。Snap 仍然读取 Parquet。

```sql
CREATE TABLE public.orders_template (id int, amount int, flag int) WITH (storage_type=ustore);
SELECT lake_catalog.create_view_table('public','orders','public.orders_template'::regclass,'gv_no_dt_index');
SET enable_native_lake_dml = on;
```

该选择只适用于 GV 兼容视图下的两张本地表。原生外表和系统目录保持原布局。已有数据库中的旧版函数不会随安装目录中的 SQL 文件自动更新，已有表也不会自动转换。

### 回归

使用上节相同的隔离实例环境。测试脚本会创建独立库和文件目录，保留 SQL、计划、锁等待及 JSON 结果。全套用例需要可跟踪函数调用的管理员测试账号和可用的 Parquet SDK。

```bash
case_dir=$(mktemp -d)
tests=integration/opengauss-native-lake/tests
python3 -B "$tests/native_gv_view.py" --work "$case_dir" --output "$case_dir/view.json" --rows 10000
python3 -B "$tests/native_gv_view.py" --work "$case_dir" --output "$case_dir/batch.json" --cases batch snapshot_batch --rows 300000
python3 -B "$tests/native_gv_aligned.py" --work "$case_dir" --output "$case_dir/aligned.json"
python3 -B "$tests/native_gv_aligned.py" --work "$case_dir" --output "$case_dir/probes.json" --cases probes --rows 300000
for storage in astore ustore; do
    python3 -B "$tests/native_gv_aligned.py" --work "$case_dir" --output "$case_dir/delete-$storage.json" \
        --storage "$storage" --layout gv_no_dt_index --cases mixed snapshot_delete --rows 300000
done
for layout in gv gv_no_dt_index; do
    python3 -B "$tests/native_gv_aligned.py" --work "$case_dir" --output "$case_dir/$layout.json" --layout "$layout" --cases batch snapshot_batch --rows 300000
done
python3 -B "$tests/native_gv_compare.py" --work "$case_dir" --output "$case_dir/paired.json" --rows 300000 --timeout-ms 30000
```

最后一项使用同一张表交替开启和关闭原生写入，逐次验证结果后回滚。全表触发器操作的限时分别生效。查看 JSON 中的 `measurements` 和 `timeouts`，超时仅表示在限定时间内未完成，不计为完成耗时。
