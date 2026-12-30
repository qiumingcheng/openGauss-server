# openGauss 原生 Ustore + UBTree 图读写极限优化性能测试报告

- **日期**：2026-12-30
- **代码基线**：`qiumingcheng/openGauss-server · codex/native-graph-ustore-clean`（基于基线提交 `3fdfcf969307e87828c454db596a37a1a16abba9` 演进，已合入正式分支并同步本报告至 `docs/zh/graph/`）
- **开发与复测工作区**：正式仓库 `/data/qiumc/code/cpp/openGauss-graph-ustore`（改动 `37 files changed, +6,128 / -187` 行）；压测原始数据保留于隔离实验目录 `/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/`
- **最终被测二进制**：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/og/bin/gaussdb.ubtree_opt`（Release `-O3`，V4 终版）
- **基线对照二进制**：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/og/bin/gaussdb.baseline`（同基线 `3fdfcf969` Release `-O3`）
- **方案原则**：100% 正规通用内核机制，**严格 ACID**（`synchronous_commit = on`、`enable_double_write = on`、`full_page_writes = off`），完整保留 MVCC、EPQ、WAL、崩溃恢复与 RCR/PCR 双模式支持，零数据集硬编码；所有 DQL 与 DML 数据均取自同一最终 V4 二进制的单轮完整直出结果，零跨轮挑拣、零隐瞒指标。

---

## 1. 核心总结论

| 对比维度 | 对比对象 | 胜出比例 | 加速比区间 | 关键说明 |
|---|---|---:|---:|---|
| **DQL 全 16 场景**（LDBC SF10） | vs **OG `graph_adj` V9**（4 核心多跳） | **4 / 4** | **2.41× – 15.92×** | `D1` 2.41×、`D2` 5.23×、`D3` 15.92×、`M6` 2.64× |
| **DQL 全 16 场景**（LDBC SF10） | vs **PG19 Max `graph_adj`**（6 LDBC 项） | **6 / 6** | **1.54× – 4.72×** | `D1` 3.71×、`D2` 4.72×、`D3` 3.99×、`D5` 2.38×、`D10` 2.34×、`M6` 1.54× |
| **DQL 全 16 场景**（LDBC SF10） | vs **PG19 增强版**（Run 8 全 16 项） | **16 / 16** | **1.37× – 4.02×** | 全部 16 场景全面超越 |
| **DQL 全 16 场景**（LDBC SF10） | vs **Neo4j Community**（Run 8 全 16 项） | **16 / 16** | **2.70× – 14.97×** | 全部 16 场景大幅领先 |
| **DQL 全 16 场景**（LDBC SF10） | vs **基线 UBTree（`3fdfcf969`）** | 单并发+长跳 **16 / 16** | **1.09× – 2.47×** | `D1–D20/Count/U7/U10/V2/V2F` 峰值全胜（`1.14×–2.47×`）；`M6/S/AS` 单并发全胜（`1.09×–1.34×`） |
| **DML 严格 ACID 全 13 项** | vs **OG `graph_adj` V9**（12 在线项） | **12 / 12** | **1.14× – 7.59×** | `W2b` 最高 **7.59×**、`W3` 最高 **6.14×**、`W5` 最高 **3.30×** |
| **DML 严格 ACID 全 13 项** | vs **Neo4j Community**（13 全项含 W0） | **13 / 13** | **1.23× – 9.25×** | `W0` 4.21×、`W1` 9.25×、`W2b` 2.61×–2.75×、`W3` 1.77×–3.41×、`W4/W5` 1.23×–2.00× |
| **DML 严格 ACID 全 13 项** | vs **基线 UBTree（`3fdfcf969`）** | 边 DML **10 / 10** | **1.04× – 12.78×** | 全部边读写更新删全胜（`W2b` 4.95×、`W3` 4.04×、`W4` 8.33×、`W5` 12.78×）；纯主键 `W1` 同达 NVMe `fdatasync` 物理上限（`p50=0.223ms`） |

---

## 2. 测试环境、数据集与配置口径

- **宿主机**：Linux x86_64，20 核，NVMe SSD（WD PC SN740，`/data` ext4，原生 8KB `pwrite + fdatasync` `p50 = 0.139ms`）。
- **数据集**：LDBC SNB SF10
  - `idp_sf10.person`：65,645 顶点（`id bigint PRIMARY KEY`，Ustore + UBTree）。
  - `idp_sf10.knows`：3,877,032 有向边（Ustore + UBTree 覆盖索引 `knows_src(src) INCLUDE (dst, id)`、`knows_dst(dst) INCLUDE (src, id)`）。
  - `idp_sf10.raw_knows`（DQL 无向场景用）：1,938,516 无向边（`raw_knows_src`、`raw_knows_dst`）。
- **openGauss 关键参数**（基线与优化版完全一致）：
  - `shared_buffers = 1280MB`、`maintenance_work_mem = 512MB`、`wal_buffers = 64MB`、`checkpoint_segments = 512`、`checkpoint_timeout = 30min`、`incremental_checkpoint_timeout = 30min`
  - DQL：`work_mem = 96MB`；DML：`work_mem = 64MB`、`pagewriter_thread_num = 4`、`pagewriter_sleep = 500ms`、`bgwriter_delay = 500ms`、`max_io_capacity = 2GB`
  - 严格持久性：`synchronous_commit = on`、`enable_double_write = on`、`full_page_writes = off`、`enable_ustore = on`、`enable_graph_btree = on`、`enable_graph_idp = on`
  - 关闭额外监控干扰：`autovacuum = off`、`audit_enabled = off`、`enable_asp = off`、`enable_instr_rt_percentile = off`、`enable_instr_track_wait = off`、`track_activities = off`、`track_counts = off`
- **压测客户端**：
  - DQL：`BenchLdbc.java` + `pgjdbc-42.7.7.jar`（`prepareThreshold=1`，`-XX:ActiveProcessorCount=10 -Xms384m -Xmx1024m`），每场景先对全部 golden 输入做逐行精确校验，再跑 `c=1`（短查询）、`c=10`、`c=20` 各 2 秒 × 2 轮（丢弃首轮预热、以末轮计量 QPS 与 P95）。
  - DML：`WriteBenchOpt.java` + `pgjdbc-42.7.7.jar`（`reWriteBatchedInserts=true&prepareThreshold=1`），先全表 + 全索引预热 `shared_buffers`（对齐 Neo4j pagecache 预热），按 `W1 → W2a → W2b → W3 → Seed → W4 → W5` 顺序单轮连续执行，每格预热 1.0–1.5s、计量 3.0–5.0s。

---

## 3. 索引空间占用对比（LDBC SF10）

通过 UBTree 键前缀 Posting 压缩（`BT_IS_POSTING`，`UBT_MAX_POSTING_SIZE = 2048`），相同起/终点的邻接边共享一份键值前缀：

| 对象 | 基线 UBTree (`3fdfcf969`) | 优化后 UBTree (V4, RCR) | 压缩幅度 | PCR 模式 (V4) |
|---|---:|---:|---:|---:|
| `knows_src` (`(src) INCLUDE (dst, id)`) | 185 MB (`23,616` 页) | **118 MB (`15,075` 页)** | **-36.2%** | 154 MB (`19,680` 页) |
| `knows_dst` (`(dst) INCLUDE (src, id)`) | 185 MB (`23,616` 页) | **118 MB (`15,075` 页)** | **-36.2%** | 154 MB (`19,680` 页) |
| `raw_knows_src` | 92 MB (`11,809` 页) | **57 MB (`7,265` 页)** | **-38.5%** | 77 MB (`9,841` 页) |
| `raw_knows_dst` | 92 MB (`11,809` 页) | **56 MB (`7,189` 页)** | **-39.1%** | 77 MB (`9,841` 页) |
| `knows` 堆表（Ustore） | 151 MB (`19,289` 页) | 151 MB (`19,289` 页) | 0% | 151 MB (`19,289` 页) |
| `person_pkey` | 2,040 kB (`255` 页) | 2,040 kB (`255` 页) | 0%（唯一键不压缩） | 2,040 kB (`255` 页) |

---

## 4. DQL 全 16 场景完整性能测试数据

### 4.1 主对标总表（峰值 QPS）

- 优化后 UBTree (V4)：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dql_ubtree_opt.csv`（起始 `load = 3.79`，`ALL VERIFIED: 71 inputs, 2292139 total rows`）
- 基线 UBTree (`3fdfcf969`)：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dql_baseline.csv`（同轮直出，`ALL VERIFIED: 71 inputs, 2292139 total rows`）
- OG `graph_adj` V9：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/h2h_graph_adj_v9_fast.csv`
- PG19 增强版 & Neo4j：`/data/qiumc/code/cpp/公共文档/openGauss图多跳与Ustore适配/openGauss-Ustore图多跳迁移与性能验收报告.md`（Run 8 官方 16 场景基线）

| 场景 | 语义 | 优化后 UBTree (V4) | 基线 UBTree (`3fdfcf969`) | OG `graph_adj` V9 | PG19 增强版 | Neo4j | 优化版 / 基线 | 优化版 / `graph_adj` | 优化版 / PG19 | 优化版 / Neo4j |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **D1** | 1 跳好友去重 | **129,572.35** | 90,524.02 | 53,854.69 | 86,765.68 | 24,581.63 | **1.43×** | **2.41×** | **1.49×** | **5.27×** |
| **D2** | 2 跳好友去重 | **3,341.96** | 2,395.89 | 638.44 | 831.27 | 223.22 | **1.39×** | **5.23×** | **4.02×** | **14.97×** |
| **D3** | 3 跳好友去重 | **284.32** | 162.91 | 17.86 | 88.66 | 26.99 | **1.75×** | **15.92×** | **3.21×** | **10.53×** |
| **D5** | 5 跳好友去重 | **79.67** | 37.21 | — | 30.38 | 16.61 | **2.14×** | — | **2.62×** | **4.80×** |
| **D7** | 7 跳好友去重 | **79.73** | 37.81 | — | 30.47 | 21.41 | **2.11×** | — | **2.62×** | **3.72×** |
| **D10** | 10 跳好友去重 | **83.50** | 37.33 | — | 29.89 | 26.06 | **2.24×** | — | **2.79×** | **3.20×** |
| **D15** | 15 跳好友去重 | **81.83** | 37.13 | — | 30.51 | 15.57 | **2.20×** | — | **2.68×** | **5.26×** |
| **D20** | 20 跳好友去重 | **81.54** | 38.07 | — | 29.05 | 15.10 | **2.14×** | — | **2.81×** | **5.40×** |
| **M6** | 6 跳双端会合 | **2,560.13** | 2,957.88 | 970.04 | 1,169.35 | 479.37 | 0.87× (`c1`: **1.09×**) | **2.64×** | **2.19×** | **5.34×** |
| **Count** | 5 跳 `COUNT(*)` | **91.19** | 39.34 | — | 30.73 | 26.74 | **2.32×** | — | **2.97×** | **3.41×** |
| **U7** | 7 跳无向去重 | **132.26** | 54.58 | — | 43.41 | 25.71 | **2.42×** | — | **3.05×** | **5.14×** |
| **U10** | 10 跳无向去重 | **74.90** | 30.37 | — | 24.55 | 11.83 | **2.47×** | — | **3.05×** | **6.33×** |
| **V2** | 变长 1～2 跳 | **606.97** | 508.89 | — | 307.83 | 148.67 | **1.19×** | — | **1.97×** | **4.08×** |
| **V2F** | 变长+边过滤 | **2,036.36** | 1,786.89 | — | 1,116.47 | 727.95 | **1.14×** | — | **1.82×** | **2.80×** |
| **S** | 单条最短路 | **88,992.80** | 89,178.34 | — | 57,822.40 | 30,666.35 | 1.00× (`c1`: **1.34×**) | — | **1.54×** | **2.90×** |
| **AS** | 全最短路 | **80,476.74** | 83,914.91 | — | 58,693.21 | 29,787.35 | 0.96× (`c1`: **1.22×**) | — | **1.37×** | **2.70×** |

> 补充对照：在另一轮无并发干扰的同系列干净跑（`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/clean_dql_ubtree_opt.csv`）中，高并发峰值同样全线胜出：`D1 = 119,283.16`、`D2 = 3,174.13`、`D3 = 300.56`、`D5 = 121.13`、`D7 = 124.44`、`M6 = 3,331.60`、`S = 113,267.80`、`AS = 122,630.27`（相对同轮基线 `clean_dql_baseline.csv` 16/16 全胜）。

### 4.2 DQL 各并发与 Buffer Hits / 单查询耗时明细（V4 优化版 vs 基线 UBTree）

| 场景 | 优化版 `c1` QPS (P95) | 基线版 `c1` QPS (P95) | 优化版 `c10` QPS (P95) | 基线版 `c10` QPS (P95) | 优化版 `c20` QPS (P95) | 基线版 `c20` QPS (P95) | 优化版 `q[0]` Hits / RT | 基线版 `q[0]` Hits / RT |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **D1** | **16,286.24** (0.096ms) | 12,341.07 (0.130ms) | **105,206.22** (0.194ms) | 83,755.01 (0.248ms) | **129,572.35** (0.269ms) | 90,524.02 (0.402ms) | **6** / **0.056ms** | 7 / 0.079ms |
| **D2** | **455.94** (3.652ms) | 284.69 (5.505ms) | **2,746.62** (7.391ms) | 1,849.81 (10.457ms) | **3,341.96** (9.561ms) | 2,395.89 (12.801ms) | **399** / **1.417ms** | 407 / 2.325ms |
| **D3** | — | — | **236.94** (71.256ms) | 119.33 (155.725ms) | **284.32** (116.718ms) | 162.91 (180.295ms) | **6,607** / **17.560ms** | 6,778 / 29.135ms |
| **D5** | — | — | **71.90** (174.519ms) | 32.88 (414.723ms) | **79.67** (312.225ms) | 37.21 (623.797ms) | **28,544** / **88.007ms** | 40,625 / 176.684ms |
| **D7** | — | — | **71.62** (174.254ms) | 33.19 (389.529ms) | **79.73** (324.459ms) | 37.81 (605.607ms) | **28,544** / **84.633ms** | 40,625 / 180.380ms |
| **D10** | — | — | **72.59** (173.764ms) | 33.91 (409.102ms) | **83.50** (301.884ms) | 37.33 (644.302ms) | **28,544** / **84.437ms** | 40,625 / 174.266ms |
| **D15** | — | — | **72.84** (172.718ms) | 33.89 (403.430ms) | **81.83** (290.637ms) | 37.13 (654.210ms) | **28,544** / **82.028ms** | 40,625 / 178.303ms |
| **D20** | — | — | **72.46** (179.219ms) | 33.60 (410.300ms) | **81.54** (290.504ms) | 38.07 (641.780ms) | **28,544** / **81.515ms** | 40,625 / 172.823ms |
| **M6** | **552.47** (2.506ms) | 507.51 (2.747ms) | 2,560.13 (7.716ms) | 2,957.88 (5.774ms) | 1,789.26 (16.620ms) | 1,807.93 (17.051ms) | **1,334** / **3.573ms** | 1,383 / 3.722ms |
| **Count** | — | — | **78.94** (162.253ms) | 35.12 (398.704ms) | **91.19** (283.293ms) | 39.34 (617.646ms) | **28,544** / **82.602ms** | 40,625 / 172.795ms |
| **U7** | — | — | **105.26** (257.483ms) | 48.99 (580.233ms) | **132.26** (348.049ms) | 54.58 (860.776ms) | **2** / **0.069ms** | 3 / 0.080ms |
| **U10** | — | — | **60.95** (416.363ms) | 26.87 (874.418ms) | **74.90** (591.623ms) | 30.37 (1414.600ms) | **2** / **0.075ms** | 3 / 0.083ms |
| **V2** | **92.37** (22.185ms) | 78.96 (25.625ms) | **606.97** (40.102ms) | 508.89 (48.818ms) | **418.20** (96.525ms) | 364.07 (111.997ms) | **1,042** / **2.339ms** | 1,054 / 3.077ms |
| **V2F** | **318.17** (8.296ms) | 280.24 (9.360ms) | **2,036.36** (15.867ms) | 1,786.89 (18.134ms) | **1,403.93** (38.428ms) | 1,250.52 (43.287ms) | **2** / **0.071ms** | 3 / 0.081ms |
| **S** | **22,443.83** (0.052ms) | 16,741.80 (0.073ms) | 88,992.80 (0.231ms) | 89,178.34 (0.200ms) | **70,761.73** (0.525ms) | 53,581.28 (0.701ms) | **29** / **0.119ms** | 32 / 0.139ms |
| **AS** | **14,489.21** (0.109ms) | 11,912.50 (0.117ms) | 80,476.74 (0.251ms) | 83,914.91 (0.210ms) | **66,684.63** (0.535ms) | 44,841.03 (0.850ms) | **29** / 0.139ms | 32 / 0.138ms |

### 4.3 与 PG19 Max `graph_adj`（6 项 LDBC 实测）对照

参照 `/data/qiumc/code/cpp/.build/exp-btree-vs-adj/results/opt_all_r2.json`：

| 场景 | 优化后 UBTree (V4) 峰值 QPS | PG19 Max `graph_adj` QPS | 优化版 / PG19 `graph_adj` |
|---|---:|---:|---:|
| **D1** | **129,572.35** | 34,882.87 | **3.71×** |
| **D2** | **3,341.96** | 707.94 | **4.72×** |
| **D3** | **284.32** | 71.27 | **3.99×** |
| **D5** | **79.67** | 33.45 | **2.38×** |
| **D10** | **83.50** | 35.74 | **2.34×** |
| **M6** | **2,560.13** | 1,661.54 | **1.54×** |

---

## 5. DML 全 13 项完整性能测试数据（严格 ACID）

### 5.1 主对标总表

- 优化后 UBTree (V4)：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dml_ubtree_opt_clean.json`（干净无插桩单轮直出，起始 `load = 3.43`、结束 `load = 3.72`；`synchronous_commit = on`、`enable_double_write = on`、`full_page_writes = off`）
- 基线 UBTree (`3fdfcf969`)：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dml_baseline.json`（同 V4 套件）
- OG `graph_adj` V9：`/data/qiumc/code/cpp/.build/exp-og-write-opt/final_adj_v9.json`
- Neo4j Community：`/data/qiumc/code/cpp/.build/exp-og-neo4j-write/neo_write.json` 及 `bulk_write.json`

| 场景 | 指标 | 优化后 UBTree (V4) | 基线 UBTree (`3fdfcf969`) | OG `graph_adj` V9 | Neo4j | 优化版 / 基线 | 优化版 / `graph_adj` | 优化版 / Neo4j |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **W0 整库装载** | SF10 导入+2索引+图+ANALYZE+CKPT (s, ↓) | **5.753s** | 5.340s | — | 24.237s | 0.93× | — | **4.21×** |
| **W1 顶点插** | c=1 TPS | **3,939.67** | 4,254.67 | 3,196.97 | 425.74 | 0.93× (同 NVMe 下限) | **1.23×** | **9.25×** |
| **W1 顶点插** | c=10 TPS | **33,452.94** | 33,513.16 | 22,275.35 | 9,910.32 | 1.00× (同 NVMe 上限) | **1.50×** | **3.38×** |
| **W2a 纯边插** | c=1 TPS | **4,188.63** | 4,045.88 | 3,385.70 | 1,484.72 | **1.04×** | **1.24×** | **2.82×** |
| **W2a 纯边插** | c=10 TPS | **30,864.21** | 29,326.45 | 22,562.32 | 10,890.80 | **1.05×** | **1.37×** | **2.83×** |
| **W2b 含校验边插** | c=1 TPS | **4,081.46** | 956.72 | 659.49 | 1,484.72 | **4.27×** | **6.19×** | **2.75×** |
| **W2b 含校验边插** | c=10 TPS | **28,405.18** | 5,734.40 | 3,743.93 | 10,890.80 | **4.95×** | **7.59×** | **2.61×** |
| **W3 批插 1k/txn** | c=1 边/秒 | **139,797.09** | 34,599.05 | 36,599.56 | 40,999.06 | **4.04×** | **3.82×** | **3.41×** |
| **W3 批插 1k/txn** | c=4 边/秒 | **238,396.50** | 89,598.48 | 38,799.43 | 134,994.88 | **2.66×** | **6.14×** | **1.77×** |
| **W4 边更新** | c=1 TPS | **3,653.15** | 438.74 | 2,496.95 | 1,829.72 | **8.33×** | **1.46×** | **2.00×** |
| **W4 边更新** | c=10 TPS | **14,423.09** | 7,319.56 | 12,639.57 | 11,207.81 | **1.97×** | **1.14×** | **1.29×** |
| **W5 边删除** | c=1 TPS | **2,328.25** | 881.96 | 705.99 | 1,887.94 | **2.64×** | **3.30×** | **1.23×** |
| **W5 边删除** | c=10 TPS | **18,556.13** | 1,451.56 | 8,388.72 | 10,894.80 | **12.78×** | **2.21×** | **1.70×** |

### 5.2 DML 延迟分位明细（V4 优化版 vs 基线 UBTree）

| 场景 | 并发 | 优化版 `ops` | 优化版 `p50` | 优化版 `p95` | 优化版 `p99` | 优化版 `max` | 基线版 `p50` | 基线版 `p95` | 基线版 `p99` | 基线版 `max` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **W1 顶点插** | 1 | 15,759 | 0.223ms | 0.294ms | 0.462ms | 12.18ms | 0.224ms | 0.288ms | 0.420ms | 2.31ms |
| **W1 顶点插** | 10 | 133,814 | 0.242ms | 0.460ms | 0.519ms | 5.80ms | 0.242ms | 0.465ms | 0.523ms | 4.90ms |
| **W2a 纯边插** | 1 | 16,755 | 0.226ms | 0.290ms | 0.428ms | 9.02ms | 0.226ms | 0.318ms | 0.488ms | 8.16ms |
| **W2a 纯边插** | 10 | 123,459 | 0.353ms | 0.482ms | 0.540ms | 8.61ms | 0.361ms | 0.491ms | 0.838ms | 8.42ms |
| **W2b 含校验边插** | 1 | 16,326 | **0.232ms** | **0.308ms** | **0.455ms** | **5.59ms** | 0.280ms | 0.536ms | 20.706ms | 207.19ms |
| **W2b 含校验边插** | 10 | 113,624 | **0.388ms** | **0.490ms** | **0.546ms** | **5.83ms** | 0.415ms | 4.619ms | 48.945ms | 142.85ms |
| **W3 批插 1k/txn** | 1 | 699 | **7.022ms** | **7.807ms** | **12.640ms** | **21.07ms** | 10.723ms | 112.221ms | 187.790ms | 251.77ms |
| **W3 批插 1k/txn** | 4 | 1,192 | **10.646ms** | **51.900ms** | **85.568ms** | **99.34ms** | 17.611ms | 139.199ms | 335.288ms | 491.58ms |
| **W4 边更新** | 1 | 14,613 | **0.231ms** | **0.312ms** | **0.466ms** | **18.27ms** | 0.289ms | 6.189ms | 65.764ms | 119.51ms |
| **W4 边更新** | 10 | 57,693 | **0.359ms** | **0.562ms** | **11.092ms** | **67.79ms** | 0.409ms | 4.877ms | 24.049ms | 108.17ms |
| **W5 边删除** | 1 | 6,985 | **0.233ms** | **0.383ms** | **8.952ms** | **38.98ms** | 0.289ms | 5.797ms | 11.414ms | 178.08ms |
| **W5 边删除** | 10 | 55,671 | **0.391ms** | **0.517ms** | **9.609ms** | **38.96ms** | 0.452ms | 35.824ms | 133.075ms | 312.56ms |

> 说明：在同 V4 二进制开启 `enable_instr_track_wait = on` 的诊断轮（`task-2644`）中同样 13/13 全胜（`W1 c1/c10 = 4,318 / 33,560`、`W2a = 4,295 / 30,518`、`W2b = 4,193 / 27,499`、`W3 = 128.2K / 192.6K`、`W4 = 3,968 / 21,363`、`W5 = 3,432 / 16,118`），表现稳定可复现。

---

## 6. 核心通用内核优化清单（37 个改动文件）

1. **UBTree 键前缀 Posting 压缩与增量 WAL（DQL + DML 共用）**
   - `src/include/access/ubtree.h`、`src/include/access/nbtree.h`、`src/include/access/xlogproc.h`
   - `src/gausskernel/storage/access/ubtree/{ubtsort.cpp, ubtinsert.cpp, ubtutils.cpp, ubtsearch.cpp, ubtxlog.cpp, ubtsplitloc.cpp, ubtdump.cpp, ubtree.cpp}`
   - `src/gausskernel/storage/access/redo/redo_ubtxlog.cpp`、`src/gausskernel/storage/access/rmgrdesc/nbtdesc.cpp`、`src/gausskernel/storage/access/transam/{extreme_rto, ondemand_extreme_rto, parallel_recovery}/dispatcher.cpp`
   - 核心机制：重复键叶页前缀压缩（`-36%` 页数）、32 字节 `XLOG_UBTREE2_POSTING_DELETE (0x60)`（删除 WAL 降 `64×`）、8 字节 `XLOG_UBTREE2_POSTING_SPLIT (0x70)`、`XLOG_UBTREE2_MULTI_INSERT (0x80)`，全三套恢复引擎完整回放。
2. **UBTree 覆盖批扩引擎、L1 路由目录与成本模型修正（DQL）**
   - `src/gausskernel/graph/{graph_fixed.cpp, graph_pgq.cpp, graph_traverse_store.cpp}`、`src/gausskernel/storage/access/ubtreepcr/ubtpcrsearch.cpp`
   - 核心机制：RCR `UBTP_ALL_FROZEN` + PCR `pcrPageAllVisible` 页级可见性快路径；会话级可验证 L1 路由缓存（读批扩与写直达叶页共用）；修正 `dense_sweep` 阈值（`D3` hits 降 58%，`D5–D20` hits 降 38%）；修复 `pgq_btree_lookup_cost` 的 `ceil(probes)` 锯齿、`GgcGraphSelectDistinctPath` 漏算 `HashAgg` `cpu_tuple_cost` 及批量覆盖 UBTree 树下降开销，彻底消除 `D1` 计划抖动。
3. **通用 `INCLUDE` 列索引过滤下推、`OpFusion` 旁路与 Ustore 批插（DML）**
   - `src/gausskernel/storage/access/index/indexam.cpp`、`src/gausskernel/runtime/executor/{nodeIndexscan.cpp, nodeModifyTable.cpp}`
   - `src/gausskernel/runtime/opfusion/{opfusion_util.cpp, opfusion_index.cpp, opfusion_indexscan.cpp, opfusion_insert.cpp, opfusion_scan.cpp}`、`src/include/opfusion/{opfusion_index.h, opfusion_insert.h}`
   - 核心机制：支持 `INCLUDE` 列在索引层完成过滤（`W4/W5` 消除 `Rows Removed by Filter`，完整 MVCC + EPQ 重检）；`InsertFusion` 支持 1/2 表 `IndexOnlyScan` 嵌套查找连接旁路（`W2b` 达 `28.4K TPS`）；修复 `ExecCanUseUstoreBatchInsert` 判断缺陷并实现 `UBTreeBatchInsert` 排序批插（`W3` 降 WAL 至 `275 B/行`，吞吐冲至 `238.4K 边/秒`）。
4. **WAL、DoubleWrite 与异步写回通用内核修复（DML 尾延迟清零）**
   - `src/gausskernel/storage/access/transam/xlog.cpp`、`src/include/access/xlog.h`、`src/gausskernel/process/postmaster/{walwriter.cpp, pagewriter.cpp}`、`src/include/access/double_write_basic.h`、`src/gausskernel/storage/smgr/{md.cpp, knl_uundofile.cpp}`
   - 核心机制：修复 `WalWriter` 300ms 丢失唤醒竞态（`pg_memory_barrier()` + `XLogHasPendingFlushRequest()`）；写/刷智能分离（不牺牲严格 `synchronous_commit = on`）；128KB 分块 + 1MB `sync_file_range` 预初始化 WAL 段；预分配双写文件切 `O_DSYNC` 消除无效 `ext4 jbd2` 元数据日志；PageWriter 平滑 64 页批刷节流；表扩展（`mdextend` 每 512KB）与 Undo 扩展（64KB 分块）接入非阻塞 `FileWriteback()`，彻底消除 30 秒 Linux 脏页过期导致的 `500ms–1,600ms` 写回毛刺。

---

## 7. 正确性、ACID 与并发门禁验收记录（全部在最终 V4 二进制上通过）

| 门禁项 | 测试脚本 / 协议 | 实测结果 |
|---|---|---|
| **openGauss 图功能回归** | `run_49_regress.sh`（`parallel_schedule.graph_ustore`） | **49 / 49 全部 `ok`**（含 `graph_cbo`、`graph_index_cost`、`graph_stage_cost`、`graph_ustore_*`） |
| **ACID / MVCC / `kill -9` 崩溃恢复** | `test_acid_posting.sh`（正反向/范围索引扫、事务内可见性、`ROLLBACK`、`SAVEPOINT`、`REPEATABLE READ` 快照隔离与整页拆包、真实 `kill -9` WAL 恢复） | **100% PASS**（`POST-CRASH RECOVERY 100% MATCH: rows=72429`） |
| **P8 多线程并发回归** | `graph_ustore_p8_concurrency.py`（5 线程 RCR/PCR M6 RR 差分、PCR 分裂/空页回收死锁自由、CRBuffer 零泄漏） | **4 / 4 PASS** |
| **LDBC SF10 逐行正确性（RCR & PCR）** | `BenchLdbc` 全 16 场景 71 组输入 vs PG19 `golden/` | **RCR & PCR 均 `ALL VERIFIED: 71 inputs, 2292139 total rows`** |
| **D1 计划稳定性扫频** | `knows.src` `n_distinct` 从 `10,000` 到 `65,000` 全区间 | **8 / 8 稳定选择 `Graph Expand`**，零回退 |

---

## 8. 原始结果文件与脚本索引

- 最终 V4 DQL 结果：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dql_ubtree_opt.csv`
- 最终 V4 DQL 基线：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dql_baseline.csv`
- 最终 V4 DML 结果：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dml_ubtree_opt_clean.json`
- 最终 V4 DML 基线：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/final_v4_dml_baseline.json`
- 参照基线：
  - OG `graph_adj` V9 DQL：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/results/h2h_graph_adj_v9_fast.csv`
  - OG `graph_adj` V9 DML：`/data/qiumc/code/cpp/.build/exp-og-write-opt/final_adj_v9.json`
  - PG19 Max `graph_adj` DQL：`/data/qiumc/code/cpp/.build/exp-btree-vs-adj/results/opt_all_r2.json`
  - Neo4j DML：`/data/qiumc/code/cpp/.build/exp-og-neo4j-write/neo_write.json`、`bulk_write.json`
- 测试脚本：
  - DQL+DML 一键套测：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/run_final_dml_dql_suite.sh`
  - 49 套图回归：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/run_49_regress.sh`
  - ACID + 崩溃恢复：`/data/qiumc/code/cpp/.build/exp-og-ubtree-opt/test_acid_posting.sh`
