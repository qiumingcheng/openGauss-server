/* SPDX-License-Identifier: MulanPSL-2.0
 * PX-10/PX-11 Full-Duplex Hash-Key Redistribution & Broadcast Exchange Engine.
 * Reuses frozen DstorePxDistribution::Router verbatim and abstracts the
 * transport layer so both live libcomm PxComm and offline full-duplex
 * test pairs execute the exact same exchange state machine.
 */
#ifndef OG_DSTORE_PX_EXCHANGE_H
#define OG_DSTORE_PX_EXCHANGE_H

#include "executor/dstore_px_distribution.h"
#include "executor/dstore_px_flow.h"
#include "executor/dstore_px_plan.h"
#include "libcomm/dstore_px_ext_wire.h"
#include <stddef.h>
#include <stdint.h>

namespace DstorePxExchange {

constexpr uint32_t MAX_TARGETS = 16;
constexpr uint32_t MAX_SOURCES = 16;
constexpr uint32_t MAX_LOCAL_SOURCES = DstorePxLocal::MAX_LOCAL_LANES;
constexpr uint32_t BROADCAST_SLOT = MAX_TARGETS;
constexpr uint32_t MAX_CREDIT_SLOTS = MAX_TARGETS + 1;

constexpr uint32_t XCHG_DATA_HDR = 16;
constexpr uint32_t XCHG_EOS_BYTES = DstorePxExtWire::EXT_XCHG_EOS_BYTES;
constexpr uint32_t PARTIAL_ROW_BYTES = 21;
constexpr uint32_t RAW_ROW_HDR = 7;
constexpr uint32_t DRR_QUANTUM = 32 * 1024;

constexpr uint32_t PRECOMBINE_SETS = 1024;
constexpr uint32_t PRECOMBINE_WAYS = 4;
constexpr uint32_t PRECOMBINE_CAP = PRECOMBINE_SETS * PRECOMBINE_WAYS;

constexpr uint16_t FLAG_PARTIAL_AGG = 1;
constexpr uint16_t FLAG_RAW_TUPLE = 2;

constexpr uint8_t PARTIAL_FLAG_KEY_NULL = 0x01;
constexpr uint8_t PARTIAL_FLAG_HAS_SUM = 0x02;

struct DataHeader {
    uint8_t inputKind;
    uint8_t srcLane;
    uint16_t flags;
    uint32_t dstMask;
    uint32_t batchSeq;
    uint32_t rowCount;
};

struct EosPayload {
    uint8_t inputKind;
    uint8_t srcLane;
    uint8_t dstLane;
    uint64_t scannedRows;
    uint64_t batches;
    uint64_t rows;
    uint64_t bytes;
};

struct RawTupleRef {
    int32_t key;
    bool isNull;
    uint16_t len;
    const uint8_t* data;
};

void EncodeDataHeader(uint8_t* out16, const DataHeader& h);
bool DecodeDataHeader(const uint8_t* in, uint32_t len, DataHeader* out);

void EncodeEos(uint8_t* out36, const EosPayload& e);
bool DecodeEos(const uint8_t* in, uint32_t len, EosPayload* out);

bool EncodePartialRow(uint8_t* out21, const DstorePxPartial& row);
bool DecodePartialRow(const uint8_t* in21, DstorePxPartial* out);

bool EncodeRawRow(uint8_t* out, uint32_t capacity, const RawTupleRef& row, uint32_t* written);
bool DecodeRawRow(const uint8_t* in, uint32_t remaining, RawTupleRef* out, uint32_t* consumed);

/* Independent 2*dop x 2*dop per-source/per-target completion ledger and EOS
 * matrix. Enforces strictly sequential batchSeq, rejects duplicate EOS,
 * DATA after EOS, counter mismatches, and inconsistent per-source scannedRows. */
class EosLedger {
public:
    struct Cell {
        uint64_t batches;
        uint64_t rows;
        uint64_t bytes;
        uint64_t scannedRows;
        uint32_t nextBatchSeq;
        bool eosDone;
    };

    bool Init(uint32_t dop, uint32_t localSlot, bool isQc);

    bool IsLocalSource(uint32_t srcLane) const;
    bool IsLocalTarget(uint32_t dstLane) const;
    uint32_t LocalMask() const { return m_localMask; }
    uint32_t RemoteMask() const { return m_remoteMask; }
    uint32_t TotalLanes() const { return m_total; }

    /* Outgoing tracking (local source -> remote target(s)). */
    bool PrepareOutgoingBatch(uint32_t srcLane, uint32_t dstMask, uint32_t rowCount,
        uint32_t wireBytes, uint32_t* outBatchSeq);
    bool MarkOutgoingEosSent(uint32_t srcLane, uint32_t dstLane, uint64_t scannedRows);
    bool MarkLocalSourceTargetDone(uint32_t srcLane, uint32_t dstLane, uint64_t scannedRows);

    /* Incoming tracking (remote source -> local target(s)). */
    bool OnRecvData(uint32_t srcLane, uint32_t dstMask, uint32_t batchSeq,
        uint32_t rowCount, uint32_t wireBytes);
    bool OnRecvEos(uint32_t srcLane, uint32_t dstLane, uint64_t scannedRows,
        uint64_t batches, uint64_t rows, uint64_t bytes);

    const Cell& GetCell(uint32_t srcLane, uint32_t dstLane) const { return m_cells[srcLane][dstLane]; }

    bool TargetComplete(uint32_t targetLane) const;
    bool AllIncomingRemoteComplete() const;
    bool AllLocalSourcesComplete() const;
    bool AllComplete() const;

    uint32_t CompletedCells() const { return m_completedCells; }
    uint32_t TotalCells() const { return m_totalCells; }
    uint64_t TotalRemoteScanned() const;

private:
    uint32_t m_dop = 0;
    uint32_t m_total = 0;
    uint32_t m_localSlot = 0;
    uint32_t m_localSrcBase = 0;
    uint32_t m_localMask = 0;
    uint32_t m_remoteMask = 0;
    uint32_t m_completedCells = 0;
    uint32_t m_totalCells = 0;
    uint32_t m_incomingDone = 0;
    uint32_t m_incomingTotal = 0;
    uint32_t m_localSrcDone = 0;
    uint32_t m_localSrcTotal = 0;
    bool m_remoteScanKnown[MAX_SOURCES] = {};
    uint64_t m_remoteScan[MAX_SOURCES] = {};
    Cell m_cells[MAX_SOURCES][MAX_TARGETS] = {};
};

/* Per-target bounded application credit window: max(frameLimit, windowBytes / dop). */
struct TargetCredit {
    uint64_t sentBytes;
    uint64_t ackedBytes;
    uint32_t window;
    uint32_t frameLimit;

    void Init(uint32_t w, uint32_t f)
    {
        sentBytes = 0;
        ackedBytes = 0;
        window = w;
        frameLimit = f;
    }

    bool CanSend(uint32_t wireBytes) const
    {
        return wireBytes > 0 && wireBytes <= frameLimit && wireBytes <= window &&
            ackedBytes <= sentBytes && sentBytes - ackedBytes <= window - wireBytes &&
            sentBytes <= UINT64_MAX - wireBytes;
    }

    bool OnSend(uint32_t wireBytes)
    {
        if (!CanSend(wireBytes))
            return false;
        sentBytes += wireBytes;
        return true;
    }

    bool OnCredit(uint64_t consumedBytes)
    {
        if (consumedBytes < ackedBytes || consumedBytes > sentBytes)
            return false;
        ackedBytes = consumedBytes;
        return true;
    }

    bool AllAcked() const { return ackedBytes == sentBytes; }
};

struct TargetRecvCredit {
    uint64_t recvBytes;
    uint64_t returnedBytes;
    uint32_t window;
    uint32_t frameLimit;

    void Init(uint32_t w, uint32_t f)
    {
        recvBytes = 0;
        returnedBytes = 0;
        window = w;
        frameLimit = f;
    }

    bool OnRecv(uint32_t wireBytes)
    {
        if (wireBytes == 0 || wireBytes > frameLimit || wireBytes > window ||
            returnedBytes > recvBytes || recvBytes - returnedBytes > window - wireBytes ||
            recvBytes > UINT64_MAX - wireBytes)
            return false;
        recvBytes += wireBytes;
        return true;
    }

    bool ShouldReturn(bool forceTail) const
    {
        return recvBytes > returnedBytes &&
            (forceTail ||
             recvBytes - returnedBytes >= window / 4 ||
             recvBytes - returnedBytes > window - frameLimit);
    }

    uint64_t MarkReturned()
    {
        returnedBytes = recvBytes;
        return returnedBytes;
    }

    bool AllReturned() const { return returnedBytes == recvBytes; }
};

/* 32 KiB quantum Deficit Round-Robin scheduler across runnable remote targets
 * so hot targets can never starve cold targets on the shared BULK stream. */
class TargetDrr {
public:
    void Reset();
    void Enqueue(uint32_t slot);
    void Remove(uint32_t slot);
    bool PickNext(uint32_t (*nextBytesFn)(uint32_t slot, void* ctx),
        bool (*canSendFn)(uint32_t slot, uint32_t bytes, void* ctx),
        void* ctx, uint32_t* outSlot, uint32_t* outBytes);
    bool Empty() const { return m_count == 0; }

private:
    uint32_t m_queue[MAX_CREDIT_SLOTS] = {};
    uint32_t m_head = 0;
    uint32_t m_tail = 0;
    uint32_t m_count = 0;
    bool m_inQueue[MAX_CREDIT_SLOTS] = {};
    uint32_t m_deficit[MAX_CREDIT_SLOTS] = {};
};

/* Per-(localSrcIdx, remoteSlot) bounded staging buffers sized to
 * (frameLimit - HEADER), allocated lazily on first use. */
class PartitionBuffers {
public:
    struct Buffer {
        uint8_t* data;
        uint32_t used;
        uint32_t rowCount;
        uint32_t dstMask;
        bool sealed;
    };

    PartitionBuffers() = default;
    ~PartitionBuffers() { Destroy(); }
    PartitionBuffers(const PartitionBuffers&) = delete;
    PartitionBuffers& operator=(const PartitionBuffers&) = delete;

    bool Init(uint32_t dop, uint32_t frameLimit);
    void Destroy();

    uint32_t MaxBody() const { return m_maxBody; }
    bool HasRoom(uint32_t localSrcIdx, uint32_t slot, uint32_t rowBytes) const;
    bool IsSealed(uint32_t localSrcIdx, uint32_t slot) const;
    bool HasPending(uint32_t localSrcIdx, uint32_t slot) const;
    bool AnyPendingForSource(uint32_t localSrcIdx) const;

    bool AppendPartial(uint32_t localSrcIdx, uint32_t slot, uint32_t dstMask, const DstorePxPartial& row);
    bool AppendRaw(uint32_t localSrcIdx, uint32_t slot, uint32_t dstMask, const RawTupleRef& row);
    void Seal(uint32_t localSrcIdx, uint32_t slot);
    void ResetBuffer(uint32_t localSrcIdx, uint32_t slot);

    /* Find next sealed buffer for a given credit slot in round-robin source order. */
    bool PeekSealed(uint32_t slot, uint32_t* outLocalSrcIdx, Buffer** outBuf);
    void AdvanceSourceCursor(uint32_t slot, uint32_t lastLocalSrcIdx);

private:
    Buffer* EnsureBuffer(uint32_t localSrcIdx, uint32_t slot);

    uint32_t m_dop = 0;
    uint32_t m_maxBody = 0;
    uint32_t m_nextSrc[MAX_CREDIT_SLOTS] = {};
    Buffer m_bufs[MAX_LOCAL_SOURCES][MAX_CREDIT_SLOTS] = {};
};

/* Bounded 4,096-entry (1024 x 4-way) local pre-combiner for PX-10 GroupAgg.
 * Collapses hot keys locally and evicts cleanly without ever failing on
 * high-cardinality inputs (> 65,536 distinct groups). */
class PreCombiner {
public:
    using EmitFn = bool (*)(void* ctx, const DstorePxPartial& row);

    PreCombiner() = default;
    ~PreCombiner() { Destroy(); }
    PreCombiner(const PreCombiner&) = delete;
    PreCombiner& operator=(const PreCombiner&) = delete;

    bool Init();
    void Destroy();
    bool Add(const DstorePxPartial& delta, EmitFn emit, void* ctx);
    bool Flush(EmitFn emit, void* ctx);
    uint32_t Occupied() const { return m_occupied; }

private:
    struct Slot {
        DstorePxPartial partial;
        bool used;
    };
    Slot* m_slots = nullptr;
    uint8_t m_clock[PRECOMBINE_SETS] = {};
    uint32_t m_occupied = 0;
};

/* dop independent per-target DstorePxGroups tables on a node.
 * Total cluster capacity scales linearly to 2 * dop * 65,536 distinct groups. */
class PartitionAggTables {
public:
    PartitionAggTables() = default;
    ~PartitionAggTables() { Destroy(); }
    PartitionAggTables(const PartitionAggTables&) = delete;
    PartitionAggTables& operator=(const PartitionAggTables&) = delete;

    bool Init(const DstorePxPlan& plan, uint32_t dop, uint32_t localSlot, uint64_t upperRows);
    void Destroy();

    bool MergeForTarget(uint32_t targetLane, const DstorePxPartial& partial);
    uint32_t Dop() const { return m_dop; }
    const DstorePxGroups& Table(uint32_t localIdx) const { return m_tables[localIdx].groups; }
    uint32_t TotalGroups() const;
    uint64_t MaxTargetRows() const;
    uint64_t TotalMatched() const;

private:
    struct Partition {
        DstorePxGroups groups;
        DstorePxPartial* rows;
        uint32_t* slots;
        uint32_t capacity;
    };
    static bool GrowPartition(void* ctx, uint32_t oldCap, uint32_t newCap, uint32_t size,
        DstorePxPartial** rowsInOut, uint32_t** slotsInOut);

    DstorePxPlan m_plan = {};
    uint32_t m_dop = 0;
    uint32_t m_localSlot = 0;
    Partition m_tables[MAX_LOCAL_SOURCES] = {};
};

struct Transport {
    void* ctx;
    bool (*sendExt)(void* ctx, uint8_t extOp, const void* body, uint32_t size, bool more);
    /* Returns >0 if frame received, 0 on timeout/no frame yet, <0 on error. */
    int (*tryRecvAny)(void* ctx, uint8_t* version, uint8_t* opcode,
        void* buf, uint32_t capacity, uint32_t* size, uint32_t waitMs);
    bool (*isCancelled)(void* ctx);
};

struct Consumer {
    void* ctx;
    bool (*onPartial)(void* ctx, uint8_t inputKind, uint32_t targetLane, const DstorePxPartial& row);
    bool (*onRawTuple)(void* ctx, uint8_t inputKind, uint32_t targetLane, const RawTupleRef& row);
    bool (*onV1Frame)(void* ctx, uint8_t version, uint8_t opcode,
        const uint8_t* body, uint32_t size, bool allIncomingEosDone);
};

struct Config {
    DstorePxDistribution::Policy policy;
    DstorePxDistribution::Input input;
    uint16_t dataFlags;
    uint32_t dop;
    uint32_t localSlot;
    bool isQc;
    uint32_t windowBytes;
    uint32_t frameLimit;
};

struct Stats {
    uint64_t localRowsDelivered;
    uint64_t remoteRowsSent;
    uint64_t remoteRowsRecv;
    uint64_t sentBatches;
    uint64_t sentBytes;
    uint64_t recvBatches;
    uint64_t recvBytes;
    uint64_t creditSent;
    uint64_t creditRecv;
    uint64_t perTargetSentBatches[MAX_CREDIT_SLOTS];
    uint64_t perTargetSentBytes[MAX_CREDIT_SLOTS];
    uint32_t drrSwitches;
};

/* Full-duplex exchange pump:
 * 1) Drains ready CONTROL (CANCEL/FAILURE/EXT_XCHG_CREDIT) & BULK (EXT_XCHG_DATA/EOS)
 * 2) Emits per-target EXT_XCHG_CREDIT as incoming batches are consumed
 * 3) Flushes runnable remote target batches in 32 KiB DRR order when credit allows
 * 4) Emits per-(srcLane, dstLane) EXT_XCHG_EOS once local source buffers drain
 * 5) Checks cancellation on every step and destroys all owned buffers cleanly. */
class DuplexPump {
public:
    DuplexPump() = default;
    ~DuplexPump() { Destroy(); }
    DuplexPump(const DuplexPump&) = delete;
    DuplexPump& operator=(const DuplexPump&) = delete;

    bool Init(const Config& cfg, const DstorePxDistribution::Router& router,
        const Transport& transport, const Consumer& consumer);
    void Destroy();

    bool PushPartial(uint32_t localSrcIdx, const DstorePxPartial& row);
    bool PushRawTuple(uint32_t localSrcIdx, const RawTupleRef& row);
    bool FinishLocalSource(uint32_t localSrcIdx, uint64_t scannedRows);
    bool PumpStep(uint32_t waitMs, bool* outProgress = nullptr);
    bool FinishAll();

    const EosLedger& Ledger() const { return m_ledger; }
    const Stats& GetStats() const { return m_stats; }
    uint32_t TargetWindow() const { return m_targetWindow; }
    bool AllOutgoingCreditAcked() const;
    bool AllIncomingCreditReturned() const;

private:
    bool Cancelled() const;
    bool HandleIncoming(uint8_t version, uint8_t opcode, const uint8_t* body, uint32_t size);
    bool EmitCreditIfNeeded(uint32_t slot, bool forceTail);
    bool SendOneDrrBatch(bool* outSent);
    bool FlushPendingEos(bool* outSent);
    bool PumpUntilBufferFree(uint32_t localSrcIdx, uint32_t slot);
    void RefreshDrrRunnable();

    static uint32_t DrrNextBytes(uint32_t slot, void* ctx);
    static bool DrrCanSend(uint32_t slot, uint32_t bytes, void* ctx);

    Config m_cfg = {};
    DstorePxDistribution::Router m_router;
    Transport m_transport = {};
    Consumer m_consumer = {};
    EosLedger m_ledger;
    TargetCredit m_sendCredit[MAX_CREDIT_SLOTS] = {};
    TargetRecvCredit m_recvCredit[MAX_CREDIT_SLOTS] = {};
    TargetDrr m_drr;
    PartitionBuffers m_buffers;
    Stats m_stats = {};
    uint32_t m_localSrcBase = 0;
    uint32_t m_targetWindow = 0;
    uint32_t m_lastSentSlot = MAX_CREDIT_SLOTS;
    bool m_localSrcFinished[MAX_LOCAL_SOURCES] = {};
    bool m_localSrcEosSent[MAX_LOCAL_SOURCES] = {};
    uint64_t m_localSrcScanned[MAX_LOCAL_SOURCES] = {};
    uint8_t* m_recvBuf = nullptr;
    uint32_t m_recvCap = 0;
    bool m_initialized = false;
};

} // namespace DstorePxExchange
#endif
