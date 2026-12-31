# DStore PX 原生 GaussDB 风格 `Streaming` 分布式执行计划验收汇总（PX-12）

- **日期**：2026-12-31
- **架构设计文档**：`公共文档/openGauss接入DStore/多写评审/DStorePX/执行包/docs/DStore-PX-Stream原生分布式计划架构设计.md`
- **验收二进制（统一单二进制）**：
  - `gaussdb`：`/data/qiumc/code/cpp/.build/px-20261229-first/nodocker/app-px-stream/og/bin/gaussdb`
  - `SHA256`：`c28d9d5cd1dbce882f2c0abf864a62a252aa8b1f1205e9d3a4c7830ef251c10e`
  - `dstore worker`：`cdd93a539a217b19c237e0c8ba59de3896f34a2bbeffdc8ec24f7e367db9857e`
  - `cuts`：`73fb50ea19a84c45691067743cee46654aece99bfe5d0f8842ad3716b02545e7`
  - `resolve`：`959c125100094284337f87fae2f739955bf9baa286bff16b870fa060734d5dce`
  - `libshared_dms`：`3922750f0317b57d98bff42f0ee8460e7c58da5598d4862086adb7315db9ccb5`
- **默认安全开关**：`dstore_px_stream_mode = off`（默认关闭，不改变既有串行、SMP、v1 PX 与 PX-10/PX-11 行为）；`0` 新增 `NodeTag`；`dstore` 内核新增 **`0` 行**。

---

## 1. 门禁验收总览（同一二进制全部 PASS）

| 门禁 | 执行命令 / 套件 | 结果 | 关键指标 |
|---|---|---|---|
| **双节点实测 `--verify-px-stream`（Run 19）** | `native_v3.py --verify-px-stream`（`run-px-stream-19`） | **PASS（exit 0，85.93s）** | **18/18 PX Stream 用例全部 PASS** + 52/52 v1 PX + Phase-1 3 表原子多写；QC0/QC1 逐行零差异；`32/32` 租约归零；`DSS slot0==slot1` |
| **双节点全量兼容回归 `--verify-px-ext`** | `native_v3.py --verify-px-ext`（`run-px-stream-ext-reg-1`） | **PASS（exit 0，91.14s）** | **PX-10**（72,509 行 / 70,005 组 6/6）+ **PX-11**（108/108 等值连接）+ **并发 `G→G+1`**（4 轮 24 读 `torn=0`）+ **v1 基线保护**（`Q1`–`Q4` 双端 `all_v1_clean=true`）+ `32/32` 租约归零 + 物理连接稳定 `[1,1]` |
| **C++ ASan + UBSan 单元测试** | `g++ -fsanitize=address,undefined dstore_px_stream_test.cpp` | **PASS（exit 0）** | `PASS dstore_px_stream_test (routing + wire codecs + 0x83 split-header + bounds)` |
| **准入零漂移门禁** | `check_admission.py --workspace /data/qiumc/code/cpp` | **PASS（exit 0）** | `32` 预编译组合全通过，`nodes 755`，`builtins 4182`，`PASS source comparison`，`PASS static SQL placements` |
| **残留进程核查** | `ps -ef` 核对 `app-px-stream` / `pxcms` / `worker` / `dssserver` | **PASS** | `ZERO_STRAY_PROCS` |

---

## 2. Run 19 全套 18 项原生 `Streaming` 计划测试矩阵

| 用例 | 计划形态与验证重点 | QC0 & QC1 逐行比对 | 结果 |
|---|---|---|---|
| `T1_2tbl_join_agg_avg_having_limit` | 2 表 Hash Join + 2 阶段 HashAgg + `AVG`/`HAVING`/`ORDER BY`/`LIMIT 5`（4 个 `Streaming` 阶段） | `rows=5`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T2_3tbl_join_agg` | 3 表 Hash Join + 2 阶段 HashAgg（6 个 `Streaming` 阶段） | `rows=20`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T3_4tbl_join_agg` | 4 表多级 Hash Join + 2 阶段 HashAgg（8 个 `Streaming` 阶段） | `rows=5`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T4_self_join` | 同表自连接 `rac_t1 a JOIN rac_t1 b`（双扫描同表各独立 range 切分，4 个 `Streaming` 阶段） | `rows=10`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T5_left_outer_join` | `LEFT OUTER JOIN` 含 `NULL` 补全与过滤 | `rows=10`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T6_semi_join_exists` | `WHERE EXISTS (...)` 半连接 | `rows=10`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T7_count_distinct_varchar` | `COUNT(DISTINCT ...)` + `varchar` 分布键哈希一致 | `rows=10`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T8_window_agg` | 分布式 `PX REDISTRIBUTE(tag) -> Sort -> WindowAgg(ROW_NUMBER() OVER PARTITION BY tag) -> Subquery Scan -> PX GATHER` | `rows=20`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T9_union_all_multi_table` | 3 表 `UNION ALL` + 顶层聚合 | `rows=3`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T10_early_limit_5` | 顶层早停 `LIMIT 5`（`EXT_STREAM_STOP` 优雅终止，零挂起） | `rows=5`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T11_early_limit_0` | 空结果早停 `LIMIT 0` | `rows=0`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T12_nestloop_rescan` | `Nested Loop -> Materialize -> Streaming(PX REDISTRIBUTE)` ReScan（`41.3 ms`，优化前 `104.1 ms`） | `rows=10`, `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T13_bound_params` | `PREPARE` / `EXECUTE($1 int4, $2 varchar)` 绑定参数跨节点透传 | `qc0_parity=true`, `qc1_parity=true` | PASS |
| `T14_error_propagation` | 本端与远端 `division by zero` 经 `EXT_STREAM_ERROR` 准确回传并立即恢复后续查询 | `division_by_zero_propagated=true`, `post_error_recovery=true` | PASS |
| `T15_concurrent_same_root` | 并发多表原子写 `G → G+1` 下的同根快照一致性 | `reads=8, pre=5, post=3, torn=0` | PASS |
| `T16_backward_compat_off` | `dstore_px_stream_mode=off` 完整保留 v1 PX 路径 | `v1_preserved=true` | PASS |
| `T17_perf_40k_3tbl_join_agg` | 4 万行 3 表 Join + HashAgg（6 个 `Streaming` 阶段） | 每轮逐行一致（详见 §3） | PASS |
| `T17_perf_40k_4tbl_heavy_join_agg` | 4 万行 4 表 Join（847,188 连接行）+ 内存 HashAgg（7 个 `Streaming` 阶段，含 `PX BROADCAST` + `PX REDISTRIBUTE` + `PX GATHER`） | 每轮逐行一致（详见 §3） | PASS |
| `T18_zero_leaked_leases` | 全部查询结束后核查 DStore 共享租约槽位 | `slots_checked=32, leaked_leases=0` | PASS |

---

## 3. 性能实测（公平 `work_mem='64MB'`，中位数 / 3 轮）

| 场景 | 串行 `1×1`（含 `RowScanBuf` 缓冲优化） | `PX Stream 2×2` | `PX Stream 2×4` | 相对 `1×1` 加速比 | 优化前 `2×4`（优化效果） |
|---|---:|---:|---:|---:|---:|
| **4 万行 3 表 Join + HashAgg**（6 个 `Streaming`，~30 万连接行） | `104.84 ms`（`104.01 / 104.84 / 105.47`） | **`93.51 ms`**（`92.10 / 93.51 / 94.78`） | `118.30 ms`（Run 18 `106.1 ms`，最快 `100.4 ms`） | **`1.12×`（`2×2`）** | `195.8 ms`（-39.6%～-45.8%） |
| **4 万行 4 表重型 Join + HashAgg**（7 个 `Streaming`，**847,188 连接行**，含 `PX BROADCAST` + `PX REDISTRIBUTE` + `PX GATHER`） | **`400.96 ms`**（`401.91 / 400.00 / 400.96`） | **`215.16 ms`**（`207.91 / 215.16 / 219.13`） | **`195.65 ms`**（`188.90 / 195.65 / 245.57`） | **`1.86×`（`2×2`） / `2.05×`（`2×4`，峰值 `2.12×`）** | — |
| **T12 NestLoop ReScan** | — | — | `41.31 ms` | — | `104.1 ms`（`-60.3%`，`2.52×` 提速） |

> 关键性能优化点：并发流水线 `BIND_RELATION`（`OpenWorkerBindRelationsBatch`）、QC/Peer 重叠并发 `ATTACH_BATCH`（每表多 lane 合并为 1 次 DSS 门锁）、`PreStartAllScansBatch` 与 `STREAM_WORKER` 启动重叠、正常 EOF 批量 `DETACH`（每表 1 次 DSS 门锁，早停/异常回落逐 lane 退避零死锁）、50 µs 低延迟出站泵切分与 `StreamNodeGroup::deInit` 快速收口。

---

## 4. 增量代码统计（严格区分本次 PX Stream 与既有 `1×1` 缓冲扫描优化）

### 4.1 `openGauss-server`（分支 `codex/native-lake-clean`，基线 `aca664a15`）

| 类别 | 文件 | 行数 |
|---|---|---:|
| 新增核心头文件 | `src/include/executor/dstore_px_stream.h` | `+325`（290 非空） |
| 新增核心实现 | `src/gausskernel/runtime/executor/dstore_px_stream.cpp` | `+3,015`（2,808 非空） |
| 已有 16 个内核/构建文件最小挂钩 | `guc_sql.cpp` (+15)、`allpaths.cpp` (+13)、`planner.cpp` (+100/-1)、`explain.cpp` (+19/-1)、`execStream.cpp` (+96)、`streamCore.cpp` (+11/-1)、`streamMain.cpp` (+10/-4)、`streamProducer.cpp` (+47/-1)、`dstore_px_comm.cpp` (+5/-2)、`dstore_px_exec.cpp` (+8)、`nodeSeqscan.cpp` (+25)、`heapam.cpp` (+21/-4)、`dstore_px_ext_wire.h` (+35/-2)、`Makefile` (+1/-1)、`multiwrite_adapter.inc` (+19)、`multiwrite_build.py` (+6) | `+431 / -17` |
| DStore 扫描适配补丁 | `integration/dstore/multiwrite_session.patch` 中 PX Stream 范围扫描部分（总 `+305/-37`，其中前期 `1×1` 缓冲扫描占约 `+175/-37`） | 约 `+130` |
| **openGauss 内核净增量合计** | **0 新增 `NodeTag`，复用原版 `T_Stream` 规划器/执行器/序列化** | **约 `+3,901 / -17`（约 `3,570` 非空行）** |
| 新增 C++ 单元测试 | `src/test/dstore_px_stream_test.cpp` | `+202`（181 非空） |

### 4.2 `dstore`（分支 `codex/integrate-opengauss`，基线 `e762dba`）

| 类别 | 文件 | 行数 |
|---|---|---:|
| **dstore 内核净增量** | 完整复用现有 `PxAcquire` / `PxBindRelation` / `cuts[]` / `DssWithPinnedPages` | **`0` 行**（工作树内 `dstore_px_worker.inc` `+85` 与 `build_online.sh` `+6/-1` 为前期保留的 `1×1` 优化） |
| 双节点端到端测试套件 | `px_stream_plan.py` (+527)、`native_v3.py` (+19/-5)、`verify_3table_recovery.py` (+25/-9) | `+571 / -14` |

---

## 5. 归档清单

- `summary.md`：本验收汇总
- `verbatim_plans.txt`：Run 19 抽取的 8 份逐字 `EXPLAIN ANALYZE` 分布式 `Streaming` 计划（含 `PX GATHER`、`PX REDISTRIBUTE`、`PX BROADCAST`、4 表 Join、自连接、分布式 `WindowAgg`、`Nested Loop -> Materialize` ReScan）
- `px-stream-run-19.log` / `run-19-receipt.json`：Run 19 完整日志与回执
- `px-stream-ext-reg-1.log` / `ext-reg-1-receipt.json`：`--verify-px-ext` 全量向后兼容回归日志与回执
- `SHA256SUMS`：本目录所有归档文件校验和
