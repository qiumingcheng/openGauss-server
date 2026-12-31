# DStore PX Native Streaming 分布式执行计划架构设计与极限评审

- **日期**：2026-12-31
- **目标分支**：`qiumingcheng/openGauss-server` `codex/native-lake-clean`（本机 `.worktrees/native-lake-clean/`）
- **DStore 仓改动**：**0 行**（100% 复用现有 `PxAcquire`、`PxBindRelation`、同根 `G`、`cuts[]` 范围切分、`DssWithPinnedPages`、`Local::ATTACH/START/DETACH/FINISH`）
- **设计原则**：**尽可能复用 openGauss 原生单机 SMP `T_Stream` 优化器、执行器与序列化框架，复用 DStore PX 同根读视图与 `libcomm` 通道；零新 `NodeTag`（保持 755 节点 / 4,182 内建函数零漂移）、零 `PGXC`/`ENABLE_MULTIPLE_NODES` 魔改、默认关闭（`dstore_px_stream_mode = off`）零回归。**

---

## 1. 总体架构与复用边界

openGauss 单机内核中已经完整编译了约 1.8 万行原生 SMP `T_Stream` 框架（`streampath_single.cpp`、`streamplan_single.cpp`、`execStream.cpp`、`streamProducer.cpp`、`streamConsumer.cpp`、`streamMain.cpp`、`outfuncs.cpp`/`readfuncs.cpp`）。本设计通过 **~2,800 行**增量代码将其扩展为基于 DStore 共享存储双写集群的 **GaussDB 风格真分布式 `Streaming` 计划引擎**：

```text
SQL (任意多表 Join / 2-Stage HashAgg / Sort / Limit / WindowAgg / UNION ALL / 任意类型表达式)
   │
   ▼  [1. 复用 openGauss 原生 SMP 代价优化器]
   planner.cpp (临时开启 query_dop/smp/stream，allpaths.cpp 放行 DStore ROW_SPACE 并行 SeqScan)
   │  └─ DstorePxStreamValidatePlan(): 严格白名单 + 唯一顶层 PX GATHER + 全量 DStore SeqScan 校验
   │     失败则 fail-closed 回退本地普通计划，成功标记 PlannedStmt::dstorePxEligible = 3
   ▼
   计划树示例（真 GaussDB 风格 EXPLAIN / EXPLAIN ANALYZE）:
     Limit
      └─ Sort
          └─ Streaming(type: PX GATHER dop: 1/4 nodes: 2)           ← 仅 QC 消费，Node0+Node1 共 8 线程生产
              └─ HashAggregate (2-stage 或 Redistributed 1-stage)   ← 真正下推到多节点并行执行
                  └─ Hash Join
                      ├─ Streaming(type: PX REDISTRIBUTE dop: 4/4 nodes: 2) ← 按原生多类型 Hash 跨节点重分布
                      │   └─ Seq Scan on px_orders (DStore Range Scan)
                      └─ Streaming(type: PX BROADCAST dop: 4/4 nodes: 2)    ← 1x 跨节点发送 + 对端本地扇出
                          └─ Seq Scan on rac_t1 (DStore Range Scan)
   │
   ▼  [2. 执行期生命周期挂接 (复用 LakePrepareStreamBindings / LakeReleaseStreamBindings 双钩子模式)]
   StartUpStreamInParallel() ──► DstorePxStreamPrepare(pstmt, estate, global_obj)
   │   ├─ QC: PxAcquire(Scan[0]) + PxBindRelation(Scan[1..k-1]) 锁定全表唯一同根读视图 G
   │   ├─ QC: 对全部 k×dop 条本地 lane 执行 Local::ATTACH（独立 lane，零跨 lane 同步死锁）
   │   ├─ QC: PxCommConnect + 紧凑 Wire::PREPARE(EXT_STREAM_PLAN=3) + 分片发送 LZ4(nodeToString(pstmt)) + Params + Tokens[]
   │   ├─ Peer (WorkerMain BGWORKER): 校验 ACL / 加 AccessShareLock / 校验同根 G & schema / Local::ATTACH 全部 k×dop 条远端 lane
   │   ├─ Peer: 以顶层 PX GATHER 为根、dummyThread=true 构建本地 StreamNodeGroup，启动全部原生 StreamThread
   │   └─ QC: 启动全部本地原生 StreamThread
   ▼
   [3. 双工无死锁跨节点流交换 (PxStreamHub — 零裸 std::thread，100% 单线程归属 PxComm)]
   ├─ QC 主线程 (ExecStream(PX GATHER) -> ScanMemoryStream -> DstorePxStreamRecvTuple) 兼任 QC 侧 Duplex Pump
   ├─ Peer WorkerMain 主线程 (RunPeerPump) 兼任 Peer 侧 Duplex Pump
   ├─ 本节点投递 (targetNode == localNode): 直接入本节点内存队列 (MinimalTuple，零网络开销)
   ├─ 跨节点投递 (targetNode != localNode): 按 (planNodeId, targetSmp) 32 KiB 批量打包走 PxCommSendExt(0x83 BULK)
   │   └─ PX BROADCAST 仅发送 1 份 (targetSmp = 0xFFFF)，对端 Pump 收到后本地扇出到全部 consumerDop 队列
   └─ DStore 原生 SeqScan 接入 (dstore_row.inc rowNext):
       ├─ 非 REWIND 扫描：64 KiB RowScanBuf 惰性流式读取单条 HeapTuple（零全表 List 物化）
       └─ REWIND 扫描 (如 NestLoop 内表)：首遍缓存本 lane 元组到 scan->tuples，heap_rescan O(1) 重放
   │
   ▼  [4. 严格清理与零泄漏回收]
   StreamNodeGroup::deInit(status) ──► DstorePxStreamRelease(global_obj, status)
   └─ 等待全部本地 StreamThread 退出 -> 发送 EXT_STREAM_STOP / CLOSE_REQUEST -> 等待 Peer CLOSED
      -> 逐 lane DETACH（中止时 CONFIRM_REMOTE_CLOSE）-> 逆序 FINISH/CANCEL 全部 ownerFd -> 32/32 租约零泄漏
```

### 复用矩阵

| 层次 | 100% 复用的现有能力 | 本次增量代码（预估） |
|---|---|---|
| 优化器 & 计划结构 | `streampath_single` / `streamplan_single` / `streampath_base` / `streamplan_utils` / `streamwalker`（~8,400 行）、`PlannedStmt::dstorePxEligible`（已有 `uint8`，新增值 `3`） | `planner.cpp` (~65 行)、`allpaths.cpp` (~4 行)、`guc_sql.cpp` (~22 行) |
| 序列化 & 计划分发 | `outfuncs.cpp` / `readfuncs.cpp`（已无条件编译全量节点）、`liblz4`、`dstore_px_comm.cpp`（`PxComm*` + `0x83` 扩展帧） | `dstore_px_ext_wire.h` (~55 行)、`dstore_px_exec.cpp` (~12 行) |
| 流执行与跨节点交换 | `execStream.cpp` / `streamCore.cpp` / `streamMain.cpp` / `streamProducer.cpp` / `MinimalTuple` / 原生多类型 Hash 计算 | `dstore_px_stream.{h,cpp}` (~2,100 行)、`execStream.cpp` (~95 行)、`streamCore.cpp` (~18 行)、`streamProducer.cpp` (~70 行)、`streamMain.cpp` (~15 行) |
| DStore 存储读视图 | `dstore` `PxAcquire` / `PxBindRelation` / `DssWithPinnedPages` / `Local::ATTACH/START/DETACH/FINISH`（**0 行改动**） | `nodeSeqscan.cpp` (~25 行)、`heapam.cpp` (~12 行)、`multiwrite_session.patch` + `multiwrite_adapter.inc` (~90 行) |
| EXPLAIN / 可观测性 | `GetStreamType()`、`ExplainDstorePx()` | `execStream.cpp` (~25 行)、`explain.cpp` (~40 行) |

---

## 2. 扩展线协议设计（`0x83` 严格增补，零破坏 v1 / PX-10 / PX-11）

在 `src/include/libcomm/dstore_px_ext_wire.h` 中仅追加枚举值与分支，**不修改**任何现有 `0x82`（v1）或 `0x11..0x13`（PX-10/PX-11）常量及长度校验：

| 常量 / Opcode | 值 | libcomm 通道 | 含义与长度约束 |
|---|---|---|---|
| `ExtKind::EXT_STREAM_PLAN` | `3` | `CONTROL` (`Wire::PREPARE`) | 标识紧凑流计划头（含 `numScans`、`pxDop`、`topGatherNodeId`、`planCompBytes`、`planRawBytes`、`paramBytes`、`scanMetaBytes`、`windowBytes`、`frameBytes`） |
| `EXT_STREAM_PLAN_CHUNK` | `0x21` | `BULK` | 分片传输 `ScanMeta[] + LZ4(nodeToString(pstmt)) + Params`（每片 `<= EXT_BODY_LIMIT`，含 8B 偏移+序号校验） |
| `EXT_STREAM_READY` | `0x22` | `CONTROL` | Peer 完成计划反序列化、ACL 校验、表锁获取及全部 `k×dop` lane `Local::ATTACH` 后的就绪回执（16B: `nonce + attachedLanes`） |
| `EXT_STREAM_DATA` | `0x23` | `BULK` | 批量 `MinimalTuple` 帧：12B 头 `[planNodeId:u32, targetSmp:u16, srcSmp:u16, flags:u16, tupleCount:u16]` + 连续 `[len:u32][MinimalTuple bytes]`；`targetSmp == 0xFFFF` 表示 `PX BROADCAST` 广播扇出 |
| `EXT_STREAM_EOS` | `0x24` | `BULK` | 生产者结束信号（12B: `[planNodeId:u32, srcSmp:u16, targetSmp:u16, flags:u32]`）。**与 `EXT_STREAM_DATA` 同走 FIFO `BULK` 通道**，绝对杜绝 EOS 越过 DATA |
| `EXT_STREAM_STOP` | `0x25` | `CONTROL` | 提前停止信号（如 `LIMIT` 满足，12B: `[nonce:u64, reason:u32]`），走 `CONTROL` 通道立即抢占通知对端停止所有 `StreamThread` |
| `EXT_STREAM_ERROR` | `0x26` | `CONTROL` | 结构化错误传播（16B+短错误码/消息：`[stage:u32, sqlerrcode:i32, msgLen:u16, msg]`），抢占唤醒并透传准确 `SQLSTATE` |

---

## 3. 极限对抗设计评审（12 项核心故障面逐项消解）

在编码前针对分布式流执行引擎最容易触发死锁、静默数据错乱、崩溃、泄漏的 12 个高危风险面进行极限评审，全部转化为硬不变量写入实现：

| # | 高危风险面 | 潜在灾难后果 | 硬不变量 / 工程消解方案 | 验证用例 |
|---|---|---|---|---|
| **R1** | **跨线程调用 `PxComm` / 非共享 `MemoryContext` 竞态** | 若独立 `std::thread` 或 `StreamThread` 直接调用 `PxCommSendExt`/`PxCommTryReceiveAny`，会因无 `t_thrd`/`PG_exception_stack` 及并发操作 `PxCommState` 非共享 `MemoryContext` 直接段错误 | **绝对单线程归属 `PxComm`**：QC 侧仅 QC 主线程（在 `DstorePxStreamRecvTuple` 与 `Release` 中）、Peer 侧仅 `WorkerMain` 主线程（在 `RunPeerPump` 中）调用 `PxComm`；`StreamThread` 仅通过 `pthread_mutex_t` 队列向 Pump 提交出站帧/消费入站帧，**零 `std::thread`** | 全量 live 双节点多阶段压力测试 + ASan/UBSan |
| **R2** | **多阶段嵌套 `Streaming` 传输死锁** | 如 3 表 Join 含两层 `PX REDISTRIBUTE`，双端若阻塞发包会同时卡死在 TCP/libcomm 发送缓冲 | Pump 循环严格执行 **Drain-First（先非阻塞排空所有入站帧，再发 1 个 32 KiB 批次）**；入站队列对远端帧绝不阻塞等待消费者（防止下层消费反压上层发包导致环路死锁），同时施加 `MAX_REMOTE_BUFFER_BYTES = 256 MiB` fail-closed 硬上限；本地同节点队列保留 8 MiB 软背压 | 3 表/4 表嵌套 `REDISTRIBUTE` + `BROADCAST` + 单元死锁压测 |
| **R3** | **EOS 越过 DATA 导致静默丢行** | 若 `EXT_STREAM_EOS` 走 `CONTROL` 而 `EXT_STREAM_DATA` 走 `BULK`，消费者可能提前关闭丢弃在途元组 | `EXT_STREAM_DATA` 与 `EXT_STREAM_EOS` **同走 FIFO `BULK` 通道**；`finalizeLocalStream()` 必先 flush 该 `(planNodeId, srcSmp)` 全部待发 32 KiB 批次入有序出站队尾，最后才压入 `EXT_STREAM_EOS` | 单测乱序/满窗校验 + 10 万行级逐行 parity 核对 |
| **R4** | **重复行 / 漏行（不安全算子或非 DStore 扫描落入分布式子树）** | 若 `IndexScan`、`dop=1` 扫描、本地普通表或无外层 `Limit` 的子 `Limit` 混入两节点执行，会产出 2× 重复行或漏行 | `DstorePxStreamValidatePlan()` 强制检验：① 唯一顶层 `PX GATHER`（`consumerDop==1, producerDop==pxDop`）；② `topGather` 之上零表扫描；③ `topGather` 之下**每个叶子扫描必须是 `T_SeqScan` + `OgDstore::ROW_SPACE` + `dop==pxDop` + `parallel_enabled`**；④ 禁止 `subplans != NIL`、`VecStream`、`RecursiveUnion`、`ModifyTable`、`LockRows`、`CteScan`、`IndexScan`、`PartIterator`、`Limit`(无外层 `Limit` 或带 `OFFSET`)；⑤ `Join` 不可直接消费两个裸 `SeqScan`。任何不满足均 **fail-closed 回退本地计划** | 混合表、索引表、`LIMIT/OFFSET`、边界 SQL 负向校验 |
| **R5** | **同一张表自连接 (`t1 JOIN t1`) / `UNION ALL` 多扫描冲突** | 若按 `relid` 绑定 `PxToken`，自连接两个 `SeqScan` 会共用同一条 socket/lane 导致读乱或漏行 | 严格按 **`SeqScan->plan.plan_node_id`** 索引绑定独立 `PxToken`（Scan 0 用 `PxAcquire`，Scan 1..k-1 用 `PxBindRelation` 绑定到同一读根 `G`），最多 `MAX_STREAM_SCANS = 8` 个扫描（仅占用 32 个租约槽中 <=8 槽） | `px_orders a JOIN px_orders b` 自连接 + `UNION ALL` 实测 |
| **R6** | **`ATTACH_BATCH` 跨 lane 同步死锁** | `dstore_px_worker.inc` 中 `ATTACH_BATCH` 的 `DETACH` 需要同表全部 lane 同步，而 `StreamThread` 结束时间不同（或提前 `LIMIT` 中止），易触发死锁 | 改用单 lane 独立的 **`Local::ATTACH`**！每条 `(planNodeId, smpId)` 独立 `ATTACH -> START -> 流式扫描 -> DETACH`，互不等待；`DstorePxStreamRelease` 在所有线程 join 后兜底清理未启动/未完整读取的 lane | 早停 `LIMIT 5` + 空分支短接 + `32/32` 租约归零检查 |
| **R7** | **`LIMIT` 早停悬挂（Peer 或本地 Producer 永不退出）** | 顶层 `LIMIT` 取够 N 行后不再拉取 `PX GATHER`，下游生产者和 Peer 可能永久阻塞在队列或网络上 | `ExecEndStream` / `ExecEarlyDeinitConsumer` 立即调用 `DstorePxStreamStop(global_obj)`：① 设 `hub->stopped = true` 并广播唤醒所有本地阻塞队列；② 调用 `global_obj->SigStreamThreadClose()`；③ QC Pump 在 `CONTROL` 通道发 `EXT_STREAM_STOP`；④ Peer Pump 收到后立刻终止所有 Peer `StreamThread`、释放 lane、回 `CLOSED` | `ORDER BY ... LIMIT 5`、`LIMIT 0` 实测零挂起 |
| **R8** | **跨节点 Hash 路由不一致 / NULL 桶漂移 / 跨类型 Join** | 若两节点对相同 Join/Group 键算出不同 `(node, smp)`，会导致 Join 漏匹配或 Group 分裂 | 100% 复用 `streamProducer.cpp` 原生多类型/多列/表达式 Hash 值 `hashValue`（`redistributeTupleChannel*` 已处理跨类型隐式转换与 `NULL -> 0`），经统一无平台差异 SplitMix64 混合后取模 `numNodes * consumerDop` 映射为 `(targetNode = slot / dop, targetSmp = slot % dop)` | 单测覆盖 `int4/int8/varchar/numeric/NULL` + 实测多类型 Join/Group |
| **R9** | **Peer 后台线程 (`WorkerMain` BGWORKER) 启动原生 `StreamThread` 环境缺口** | `streamMain.cpp` 依赖 `MyProcPort->user_name/database_name`、`mySessionMemoryEntry`、`WLMGetNodeGroupFromHTAB(ngroup)`、`ActivePortal`（Peer 无 `ActivePortal`） | ① Peer 不依赖 `ActivePortal`，由 `BuildStreamFlowForPxPeer` 显式传入 `topGather` + `dummyThread=true`；② 在 `streamProducer.cpp:init` 与 `streamMain.cpp:ExtractProduerInfo` 增加空安全保护（`MyProcPort`、`mySessionMemoryEntry`、空 `ngroup` 默认回落 `"installation"`）；③ 严格在 `WorkerMain` 事务内持有全部 `rtable` 的 `AccessShareLock` 与 `ActiveSnapshot` 直至 `ReleaseStreamGroup` 结束 | Live 双节点连续执行 50+ 复杂 SQL 零崩溃 |
| **R10** | **大 `PlannedStmt` 超出 `Wire::PREPARE` 单帧上限 & `ParamListInfo` 类型安全** | 复杂 4 表 Join 的 `nodeToString(pstmt)` 可达数万字节，超过 `Cache::MAX_BODY` | `Wire::PREPARE` 仅携带定长头（< 256B）；握手 `Wire::READY` 并开启 `0x83` 扩展后，经 `EXT_STREAM_PLAN_CHUNK` 分片传输 `ScanTokens + LZ4(PlannedStmt) + 通用 ParamListInfo`（按 `Oid` + `typlen`/`typbyval` 精确编解码任意标量/varlena 参数及 NULL） | 4 表 Join + `$1/$2` 绑定参数（`int4`、`varchar`、`numeric`、`NULL`）实测 |
| **R11** | **`NestLoop` 内表 `ReScan` 与大数据流式内存占用** | `rowNext` 原先将整表物化成 `List`，高并发多表会放大内存；而纯流式不缓存又会破坏 `NestLoop` 内表 `heap_rescan` | `BeginScanRelation` 透传 `(eflags & EXEC_FLAG_REWIND)`：① 非 `REWIND`（99% 场景）走 64 KiB `RowScanBuf` 单元组零物化惰性流式读取；② `REWIND` 场景首遍缓存本 lane 元组到 `scan->tuples` 并在 EOF 立即 `DETACH`，后续 `heap_rescan` O(1) 内存重放，绝不二次 `START` | `NestLoop`（`enable_hashjoin=off; enable_mergejoin=off`）+ 10 万行扫描实测 |
| **R12** | **任意节点异常 / Cancel / 并发 `G→G+1` 写入一致性与租约零泄漏** | 一侧除零/超时/Ctrl-C 若未联动清理，可能留孤儿线程或泄漏 DStore 32 槽租约；并发写入若跨不同 `G` 会产生撕裂读 | ① `StreamNodeGroup::saveProducerEdata` 钩子通知 `hub->localError`，Pump 立即在 `CONTROL` 发 `EXT_STREAM_ERROR` / `Wire::CANCEL`；② 所有 `SeqScan` 同根绑定唯一 `G`，并发写入提交 `G+1` 互不干扰（`torn_reads = 0`）；③ `DstorePxStreamRelease` 在正常/异常/早停三条路径统一执行：join 全部线程 -> 对未完整 `DETACH` 的 lane 执行关闭+`CONFIRM_REMOTE_CLOSE` -> 逆序 `FINISH`/`CANCEL` 全部 `ownerFd` -> `PxCommClose` | 除零错误传播 + 并发 `G→G+1` 读写 + `32/32` 槽位核查 + `check_admission.py` |

---

## 4. 关键实现清单（精确到文件与函数）

1. **`src/include/libcomm/dstore_px_ext_wire.h`**：新增 `EXT_STREAM_PLAN = 3` 及 `EXT_STREAM_PLAN_CHUNK / READY / DATA / EOS / STOP / ERROR`（`0x21..0x26`）帧校验与路由。
2. **`src/include/executor/dstore_px_stream.h` + `src/gausskernel/runtime/executor/dstore_px_stream.cpp`**：
   - GUC 读取与规划前后置校验（`DstorePxStreamMode`、`DstorePxStreamPlanningActive`、`DstorePxStreamQueryPrecheck`、`DstorePxStreamValidatePlan`）；
   - `PxStreamHub`（按 `StreamNodeGroup*` 侧表映射，零改动 `StreamNodeGroup` 布局）：同根多表采集/绑定、单 lane 独立 `ATTACH/START/DETACH`、LZ4 计划与 `ParamListInfo` 分片编解码、SplitMix64 确定性路由、32 KiB 批帧收发、`PX BROADCAST` 1× 线缆扇出、Drain-First 双工 Pump、`LIMIT` 早停与结构化错误透传、全量观测指标（发/收批与字节数、读根 `G`、各表扫描行数、本地回退标记）；
   - QC 钩子 `DstorePxStreamPrepare` / `DstorePxStreamRelease` / `DstorePxStreamSendTuple` / `DstorePxStreamBroadcastTuple` / `DstorePxStreamRedistributeTuple` / `DstorePxStreamRoundRobinTuple` / `DstorePxStreamFinalizeProducer` / `DstorePxStreamRecvTuple` / `DstorePxStreamStop` / `DstorePxStreamNotifyError`；
   - Peer 入口 `DstorePxStreamRunRemote`；
   - `SeqScan` 范围扫描接入 API `DstorePxStreamScanBegin` / `DstorePxStreamScanNext` / `DstorePxStreamScanEnd`；
   - `EXPLAIN` 格式化钩子 `DstorePxStreamExplainStreamLabel` / `DstorePxStreamExplainFooter`。
3. **内核极简挂接点**：
   - `src/common/backend/utils/misc/guc/guc_sql.cpp`：注册 `dstore_px_stream_mode`（`off | auto | force`，默认 `off`）；
   - `src/gausskernel/optimizer/plan/planner.cpp` & `src/gausskernel/optimizer/path/allpaths.cpp`：规划入口与 DStore 并行 `SeqScan` 放行；
   - `src/gausskernel/process/stream/execStream.cpp`、`streamCore.cpp`、`streamProducer.cpp`、`streamMain.cpp`：生命周期双钩子、发送/接收/早停/报错分发、Peer `BuildStreamFlowForPxPeer`、BGWORKER 空安全守卫；
   - `src/gausskernel/runtime/executor/dstore_px_exec.cpp`：分发 `EXT_STREAM_PLAN` 到 `DstorePxStreamRunRemote`；
   - `src/gausskernel/runtime/executor/nodeSeqscan.cpp`、`src/gausskernel/storage/access/heap/heapam.cpp`、`integration/dstore/multiwrite_session.patch`、`integration/dstore/multiwrite_adapter.inc`：原生 `SeqScan` 接入 DStore PX 范围流式读取与 `REWIND` 缓存；
   - `src/gausskernel/optimizer/commands/explain.cpp`：展示 GaussDB 风格 `Streaming(type: PX GATHER / PX REDISTRIBUTE / PX BROADCAST dop: ... nodes: 2)` 与执行统计；
   - `src/gausskernel/runtime/executor/Makefile` & `integration/dstore/multiwrite_build.py`：构建清单纳入上述单元。
