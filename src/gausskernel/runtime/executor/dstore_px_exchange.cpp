/* SPDX-License-Identifier: MulanPSL-2.0
 * PX-10/PX-11 Full-Duplex Hash-Key Redistribution & Broadcast Exchange Engine.
 */
#include "postgres.h"
#ifdef OG_DSTORE_MULTIWRITE_V3
#include "executor/dstore_px_exchange.h"
#include <algorithm>
#include <cstdlib>
#include <cstring>

namespace DstorePxExchange {
namespace {
namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
using DstorePxDistribution::Input;
using DstorePxDistribution::Policy;
using DstorePxDistribution::Targets;

inline uint32_t PopCount32(uint32_t mask)
{
    return static_cast<uint32_t>(__builtin_popcount(mask));
}

inline uint32_t FirstBit32(uint32_t mask)
{
    return static_cast<uint32_t>(__builtin_ctz(mask));
}

inline uint32_t CreditSlotForMask(uint32_t dstMask)
{
    return PopCount32(dstMask) > 1 ? BROADCAST_SLOT : FirstBit32(dstMask);
}
} // namespace

void EncodeDataHeader(uint8_t* out16, const DataHeader& h)
{
    out16[0] = h.inputKind;
    out16[1] = h.srcLane;
    Wire::Put(out16 + 2, h.flags, 2);
    Wire::Put(out16 + 4, h.dstMask, 4);
    Wire::Put(out16 + 8, h.batchSeq, 4);
    Wire::Put(out16 + 12, h.rowCount, 4);
}

bool DecodeDataHeader(const uint8_t* in, uint32_t len, DataHeader* out)
{
    if (!in || !out || len < XCHG_DATA_HDR)
        return false;
    out->inputKind = in[0];
    out->srcLane = in[1];
    out->flags = static_cast<uint16_t>(Wire::Get(in + 2, 2));
    out->dstMask = static_cast<uint32_t>(Wire::Get(in + 4, 4));
    out->batchSeq = static_cast<uint32_t>(Wire::Get(in + 8, 4));
    out->rowCount = static_cast<uint32_t>(Wire::Get(in + 12, 4));
    return out->rowCount > 0 && out->dstMask != 0 &&
        (out->flags == FLAG_PARTIAL_AGG || out->flags == FLAG_RAW_TUPLE);
}

void EncodeEos(uint8_t* out36, const EosPayload& e)
{
    out36[0] = e.inputKind;
    out36[1] = e.srcLane;
    out36[2] = e.dstLane;
    out36[3] = 0;
    Wire::Put(out36 + 4, e.scannedRows, 8);
    Wire::Put(out36 + 12, e.batches, 8);
    Wire::Put(out36 + 20, e.rows, 8);
    Wire::Put(out36 + 28, e.bytes, 8);
}

bool DecodeEos(const uint8_t* in, uint32_t len, EosPayload* out)
{
    if (!in || !out || len != XCHG_EOS_BYTES || in[3] != 0)
        return false;
    out->inputKind = in[0];
    out->srcLane = in[1];
    out->dstLane = in[2];
    out->scannedRows = Wire::Get(in + 4, 8);
    out->batches = Wire::Get(in + 12, 8);
    out->rows = Wire::Get(in + 20, 8);
    out->bytes = Wire::Get(in + 28, 8);
    return true;
}

bool EncodePartialRow(uint8_t* out21, const DstorePxPartial& row)
{
    if (!out21 || row.count < 0 || (row.keyNull && row.key != 0) || (!row.hasSum && row.sum != 0))
        return false;
    Wire::Put(out21, static_cast<uint32_t>(row.key), 4);
    out21[4] = static_cast<uint8_t>((row.keyNull ? PARTIAL_FLAG_KEY_NULL : 0) |
        (row.hasSum ? PARTIAL_FLAG_HAS_SUM : 0));
    Wire::Put(out21 + 5, static_cast<uint64_t>(row.count), 8);
    Wire::Put(out21 + 13, static_cast<uint64_t>(row.sum), 8);
    return true;
}

bool DecodePartialRow(const uint8_t* in21, DstorePxPartial* out)
{
    if (!in21 || !out)
        return false;
    const uint8_t flags = in21[4];
    if (flags & ~(PARTIAL_FLAG_KEY_NULL | PARTIAL_FLAG_HAS_SUM))
        return false;
    DstorePxPartial row = {};
    row.key = static_cast<int32_t>(Wire::Get(in21, 4));
    row.keyNull = (flags & PARTIAL_FLAG_KEY_NULL) != 0;
    row.hasSum = (flags & PARTIAL_FLAG_HAS_SUM) != 0;
    row.count = static_cast<int64_t>(Wire::Get(in21 + 5, 8));
    row.sum = static_cast<int64_t>(Wire::Get(in21 + 13, 8));
    if (row.count < 0 || (row.keyNull && row.key != 0) || (!row.hasSum && row.sum != 0))
        return false;
    *out = row;
    return true;
}

bool EncodeRawRow(uint8_t* out, uint32_t capacity, const RawTupleRef& row, uint32_t* written)
{
    if (!out || !written || (row.isNull && row.key != 0) || (row.len > 0 && !row.data))
        return false;
    const uint32_t need = RAW_ROW_HDR + row.len;
    if (need > capacity)
        return false;
    Wire::Put(out, static_cast<uint32_t>(row.key), 4);
    out[4] = row.isNull ? 1 : 0;
    Wire::Put(out + 5, row.len, 2);
    if (row.len > 0)
        memcpy(out + RAW_ROW_HDR, row.data, row.len);
    *written = need;
    return true;
}

bool DecodeRawRow(const uint8_t* in, uint32_t remaining, RawTupleRef* out, uint32_t* consumed)
{
    if (!in || !out || !consumed || remaining < RAW_ROW_HDR)
        return false;
    const uint8_t isNull = in[4];
    if (isNull > 1)
        return false;
    const int32_t key = static_cast<int32_t>(Wire::Get(in, 4));
    if (isNull && key != 0)
        return false;
    const uint16_t len = static_cast<uint16_t>(Wire::Get(in + 5, 2));
    if (static_cast<uint32_t>(RAW_ROW_HDR) + len > remaining)
        return false;
    out->key = key;
    out->isNull = (isNull != 0);
    out->len = len;
    out->data = len ? (in + RAW_ROW_HDR) : nullptr;
    *consumed = RAW_ROW_HDR + len;
    return true;
}

/* =========================================================================
 * EosLedger
 * ========================================================================= */
bool EosLedger::Init(uint32_t dop, uint32_t localSlot, bool isQc)
{
    if (!dop || dop > MAX_LOCAL_SOURCES || (dop & (dop - 1)) || localSlot > 1)
        return false;
    m_dop = dop;
    m_total = 2 * dop;
    m_localSlot = localSlot;
    m_localSrcBase = isQc ? 0 : dop;
    m_localMask = 0;
    m_remoteMask = 0;
    for (uint32_t t = 0; t < m_total; ++t) {
        if ((t & 1U) == localSlot)
            m_localMask |= (1U << t);
        else
            m_remoteMask |= (1U << t);
    }
    m_completedCells = 0;
    m_incomingDone = 0;
    m_incomingTotal = dop * dop;
    m_localSrcDone = 0;
    m_localSrcTotal = dop * m_total;
    m_totalCells = m_incomingTotal + m_localSrcTotal; // 3 * dop * dop observable cells
    memset(m_remoteScanKnown, 0, sizeof(m_remoteScanKnown));
    memset(m_remoteScan, 0, sizeof(m_remoteScan));
    memset(m_cells, 0, sizeof(m_cells));
    return true;
}

bool EosLedger::IsLocalSource(uint32_t srcLane) const
{
    return srcLane >= m_localSrcBase && srcLane < m_localSrcBase + m_dop;
}

bool EosLedger::IsLocalTarget(uint32_t dstLane) const
{
    return dstLane < m_total && ((dstLane & 1U) == m_localSlot);
}

bool EosLedger::PrepareOutgoingBatch(uint32_t srcLane, uint32_t dstMask, uint32_t rowCount,
    uint32_t wireBytes, uint32_t* outBatchSeq)
{
    if (!outBatchSeq || !IsLocalSource(srcLane) || !dstMask || (dstMask & ~m_remoteMask) || !rowCount || !wireBytes)
        return false;
    bool haveSeq = false;
    uint32_t seq = 0;
    for (uint32_t m = dstMask; m; m &= (m - 1)) {
        const uint32_t dst = FirstBit32(m);
        const Cell& c = m_cells[srcLane][dst];
        if (c.eosDone || c.nextBatchSeq == UINT32_MAX ||
            c.batches == UINT64_MAX || c.rows > UINT64_MAX - rowCount || c.bytes > UINT64_MAX - wireBytes)
            return false;
        if (!haveSeq) {
            seq = c.nextBatchSeq;
            haveSeq = true;
        } else if (c.nextBatchSeq != seq) {
            return false;
        }
    }
    for (uint32_t m = dstMask; m; m &= (m - 1)) {
        const uint32_t dst = FirstBit32(m);
        Cell& c = m_cells[srcLane][dst];
        ++c.batches;
        c.rows += rowCount;
        c.bytes += wireBytes;
        ++c.nextBatchSeq;
    }
    *outBatchSeq = seq;
    return true;
}

bool EosLedger::MarkOutgoingEosSent(uint32_t srcLane, uint32_t dstLane, uint64_t scannedRows)
{
    if (!IsLocalSource(srcLane) || dstLane >= m_total || IsLocalTarget(dstLane))
        return false;
    Cell& c = m_cells[srcLane][dstLane];
    if (c.eosDone)
        return false;
    c.scannedRows = scannedRows;
    c.eosDone = true;
    ++m_localSrcDone;
    ++m_completedCells;
    return true;
}

bool EosLedger::MarkLocalSourceTargetDone(uint32_t srcLane, uint32_t dstLane, uint64_t scannedRows)
{
    if (!IsLocalSource(srcLane) || !IsLocalTarget(dstLane))
        return false;
    Cell& c = m_cells[srcLane][dstLane];
    if (c.eosDone)
        return false;
    c.scannedRows = scannedRows;
    c.eosDone = true;
    ++m_localSrcDone;
    ++m_completedCells;
    return true;
}

bool EosLedger::OnRecvData(uint32_t srcLane, uint32_t dstMask, uint32_t batchSeq,
    uint32_t rowCount, uint32_t wireBytes)
{
    if (srcLane >= m_total || IsLocalSource(srcLane) || !dstMask || (dstMask & ~m_localMask) ||
        !rowCount || !wireBytes)
        return false;
    /* Validate ALL target bits before mutating any cell. */
    for (uint32_t m = dstMask; m; m &= (m - 1)) {
        const uint32_t dst = FirstBit32(m);
        const Cell& c = m_cells[srcLane][dst];
        if (c.eosDone || batchSeq != c.nextBatchSeq || c.nextBatchSeq == UINT32_MAX ||
            c.batches == UINT64_MAX || c.rows > UINT64_MAX - rowCount || c.bytes > UINT64_MAX - wireBytes)
            return false;
    }
    for (uint32_t m = dstMask; m; m &= (m - 1)) {
        const uint32_t dst = FirstBit32(m);
        Cell& c = m_cells[srcLane][dst];
        ++c.batches;
        c.rows += rowCount;
        c.bytes += wireBytes;
        ++c.nextBatchSeq;
    }
    return true;
}

bool EosLedger::OnRecvEos(uint32_t srcLane, uint32_t dstLane, uint64_t scannedRows,
    uint64_t batches, uint64_t rows, uint64_t bytes)
{
    if (srcLane >= m_total || IsLocalSource(srcLane) || !IsLocalTarget(dstLane))
        return false;
    Cell& c = m_cells[srcLane][dstLane];
    if (c.eosDone || c.batches != batches || c.rows != rows || c.bytes != bytes)
        return false;
    if (m_remoteScanKnown[srcLane] && m_remoteScan[srcLane] != scannedRows)
        return false;
    m_remoteScanKnown[srcLane] = true;
    m_remoteScan[srcLane] = scannedRows;
    c.scannedRows = scannedRows;
    c.eosDone = true;
    ++m_incomingDone;
    ++m_completedCells;
    return true;
}

bool EosLedger::TargetComplete(uint32_t targetLane) const
{
    if (targetLane >= m_total)
        return false;
    if (IsLocalTarget(targetLane)) {
        for (uint32_t s = 0; s < m_total; ++s) {
            if (!m_cells[s][targetLane].eosDone)
                return false;
        }
        return true;
    }
    for (uint32_t i = 0; i < m_dop; ++i) {
        if (!m_cells[m_localSrcBase + i][targetLane].eosDone)
            return false;
    }
    return true;
}

bool EosLedger::AllIncomingRemoteComplete() const
{
    return m_incomingTotal > 0 && m_incomingDone == m_incomingTotal;
}

bool EosLedger::AllLocalSourcesComplete() const
{
    return m_localSrcTotal > 0 && m_localSrcDone == m_localSrcTotal;
}

bool EosLedger::AllComplete() const
{
    return m_totalCells > 0 && m_completedCells == m_totalCells;
}

uint64_t EosLedger::TotalRemoteScanned() const
{
    uint64_t total = 0;
    const uint32_t remoteBase = m_localSrcBase == 0 ? m_dop : 0;
    for (uint32_t i = 0; i < m_dop; ++i)
        total += m_remoteScan[remoteBase + i];
    return total;
}

/* =========================================================================
 * TargetDrr
 * ========================================================================= */
void TargetDrr::Reset()
{
    m_head = m_tail = m_count = 0;
    memset(m_queue, 0, sizeof(m_queue));
    memset(m_inQueue, 0, sizeof(m_inQueue));
    memset(m_deficit, 0, sizeof(m_deficit));
}

void TargetDrr::Enqueue(uint32_t slot)
{
    if (slot >= MAX_CREDIT_SLOTS || m_inQueue[slot] || m_count >= MAX_CREDIT_SLOTS)
        return;
    m_queue[m_tail] = slot;
    m_tail = (m_tail + 1) % MAX_CREDIT_SLOTS;
    ++m_count;
    m_inQueue[slot] = true;
    m_deficit[slot] = 0;
}

void TargetDrr::Remove(uint32_t slot)
{
    if (slot >= MAX_CREDIT_SLOTS || !m_inQueue[slot])
        return;
    uint32_t newQ[MAX_CREDIT_SLOTS];
    uint32_t n = 0;
    for (uint32_t i = 0; i < m_count; ++i) {
        const uint32_t cur = m_queue[(m_head + i) % MAX_CREDIT_SLOTS];
        if (cur != slot)
            newQ[n++] = cur;
    }
    for (uint32_t i = 0; i < n; ++i)
        m_queue[i] = newQ[i];
    m_head = 0;
    m_tail = n % MAX_CREDIT_SLOTS;
    m_count = n;
    m_inQueue[slot] = false;
    m_deficit[slot] = 0;
}

bool TargetDrr::PickNext(uint32_t (*nextBytesFn)(uint32_t slot, void* ctx),
    bool (*canSendFn)(uint32_t slot, uint32_t bytes, void* ctx),
    void* ctx, uint32_t* outSlot, uint32_t* outBytes)
{
    if (!nextBytesFn || !canSendFn || !outSlot || !outBytes)
        return false;
    /* Bounded by at most 4 quanta per queued slot (max frame 64 KiB = 2 quanta). */
    uint32_t guard = m_count * 4;
    while (m_count > 0 && guard-- > 0) {
        const uint32_t slot = m_queue[m_head];
        m_head = (m_head + 1) % MAX_CREDIT_SLOTS;
        --m_count;

        const uint32_t bytes = nextBytesFn(slot, ctx);
        if (bytes == 0 || !canSendFn(slot, bytes, ctx)) {
            m_inQueue[slot] = false;
            m_deficit[slot] = 0;
            continue;
        }
        if (m_deficit[slot] < bytes)
            m_deficit[slot] += DRR_QUANTUM;
        if (m_deficit[slot] < bytes) {
            /* Not enough deficit this round: re-enqueue at tail so cold slots run first. */
            m_queue[m_tail] = slot;
            m_tail = (m_tail + 1) % MAX_CREDIT_SLOTS;
            ++m_count;
            continue;
        }
        m_deficit[slot] -= bytes;
        if (m_deficit[slot] > 0) {
            /* Keep remaining quantum at front of queue for small consecutive batches. */
            m_head = (m_head + MAX_CREDIT_SLOTS - 1) % MAX_CREDIT_SLOTS;
            m_queue[m_head] = slot;
            ++m_count;
        } else {
            /* Quantum exhausted: rotate to tail so other runnable targets take a turn. */
            m_queue[m_tail] = slot;
            m_tail = (m_tail + 1) % MAX_CREDIT_SLOTS;
            ++m_count;
        }
        *outSlot = slot;
        *outBytes = bytes;
        return true;
    }
    return false;
}

/* =========================================================================
 * PartitionBuffers
 * ========================================================================= */
bool PartitionBuffers::Init(uint32_t dop, uint32_t frameLimit)
{
    Destroy();
    if (!dop || dop > MAX_LOCAL_SOURCES || frameLimit <= ExtWire::HEADER + XCHG_DATA_HDR ||
        frameLimit > ExtWire::EXT_BLOCK_LIMIT)
        return false;
    m_dop = dop;
    m_maxBody = frameLimit - ExtWire::HEADER;
    memset(m_nextSrc, 0, sizeof(m_nextSrc));
    return true;
}

void PartitionBuffers::Destroy()
{
    for (uint32_t s = 0; s < MAX_LOCAL_SOURCES; ++s) {
        for (uint32_t t = 0; t < MAX_CREDIT_SLOTS; ++t) {
            free(m_bufs[s][t].data);
            m_bufs[s][t] = {};
        }
    }
    m_dop = 0;
    m_maxBody = 0;
}

PartitionBuffers::Buffer* PartitionBuffers::EnsureBuffer(uint32_t localSrcIdx, uint32_t slot)
{
    if (localSrcIdx >= m_dop || slot >= MAX_CREDIT_SLOTS)
        return nullptr;
    Buffer& b = m_bufs[localSrcIdx][slot];
    if (!b.data) {
        b.data = static_cast<uint8_t*>(malloc(m_maxBody));
        if (!b.data)
            return nullptr;
        b.used = XCHG_DATA_HDR;
        b.rowCount = 0;
        b.dstMask = 0;
        b.sealed = false;
    }
    return &b;
}

bool PartitionBuffers::HasRoom(uint32_t localSrcIdx, uint32_t slot, uint32_t rowBytes) const
{
    if (localSrcIdx >= m_dop || slot >= MAX_CREDIT_SLOTS || XCHG_DATA_HDR + rowBytes > m_maxBody)
        return false;
    const Buffer& b = m_bufs[localSrcIdx][slot];
    if (b.sealed)
        return false;
    const uint32_t used = b.data ? b.used : XCHG_DATA_HDR;
    return used + rowBytes <= m_maxBody;
}

bool PartitionBuffers::IsSealed(uint32_t localSrcIdx, uint32_t slot) const
{
    return localSrcIdx < m_dop && slot < MAX_CREDIT_SLOTS && m_bufs[localSrcIdx][slot].sealed;
}

bool PartitionBuffers::HasPending(uint32_t localSrcIdx, uint32_t slot) const
{
    return localSrcIdx < m_dop && slot < MAX_CREDIT_SLOTS && m_bufs[localSrcIdx][slot].rowCount > 0;
}

bool PartitionBuffers::AnyPendingForSource(uint32_t localSrcIdx) const
{
    if (localSrcIdx >= m_dop)
        return false;
    for (uint32_t t = 0; t < MAX_CREDIT_SLOTS; ++t) {
        if (m_bufs[localSrcIdx][t].rowCount > 0)
            return true;
    }
    return false;
}

bool PartitionBuffers::AppendPartial(uint32_t localSrcIdx, uint32_t slot, uint32_t dstMask,
    const DstorePxPartial& row)
{
    if (!dstMask || !HasRoom(localSrcIdx, slot, PARTIAL_ROW_BYTES))
        return false;
    Buffer* b = EnsureBuffer(localSrcIdx, slot);
    if (!b || (b->rowCount > 0 && b->dstMask != dstMask))
        return false;
    if (!EncodePartialRow(b->data + b->used, row))
        return false;
    b->used += PARTIAL_ROW_BYTES;
    ++b->rowCount;
    b->dstMask = dstMask;
    return true;
}

bool PartitionBuffers::AppendRaw(uint32_t localSrcIdx, uint32_t slot, uint32_t dstMask,
    const RawTupleRef& row)
{
    const uint32_t need = RAW_ROW_HDR + row.len;
    if (!dstMask || !HasRoom(localSrcIdx, slot, need))
        return false;
    Buffer* b = EnsureBuffer(localSrcIdx, slot);
    if (!b || (b->rowCount > 0 && b->dstMask != dstMask))
        return false;
    uint32_t written = 0;
    if (!EncodeRawRow(b->data + b->used, m_maxBody - b->used, row, &written))
        return false;
    b->used += written;
    ++b->rowCount;
    b->dstMask = dstMask;
    return true;
}

void PartitionBuffers::Seal(uint32_t localSrcIdx, uint32_t slot)
{
    if (localSrcIdx < m_dop && slot < MAX_CREDIT_SLOTS && m_bufs[localSrcIdx][slot].rowCount > 0)
        m_bufs[localSrcIdx][slot].sealed = true;
}

void PartitionBuffers::ResetBuffer(uint32_t localSrcIdx, uint32_t slot)
{
    if (localSrcIdx >= m_dop || slot >= MAX_CREDIT_SLOTS)
        return;
    Buffer& b = m_bufs[localSrcIdx][slot];
    b.used = XCHG_DATA_HDR;
    b.rowCount = 0;
    b.dstMask = 0;
    b.sealed = false;
}

bool PartitionBuffers::PeekSealed(uint32_t slot, uint32_t* outLocalSrcIdx, Buffer** outBuf)
{
    if (slot >= MAX_CREDIT_SLOTS || !outLocalSrcIdx || !outBuf || m_dop == 0)
        return false;
    const uint32_t start = m_nextSrc[slot] % m_dop;
    for (uint32_t i = 0; i < m_dop; ++i) {
        const uint32_t s = (start + i) % m_dop;
        Buffer& b = m_bufs[s][slot];
        if (b.sealed && b.rowCount > 0) {
            *outLocalSrcIdx = s;
            *outBuf = &b;
            return true;
        }
    }
    return false;
}

void PartitionBuffers::AdvanceSourceCursor(uint32_t slot, uint32_t lastLocalSrcIdx)
{
    if (slot < MAX_CREDIT_SLOTS && m_dop > 0)
        m_nextSrc[slot] = (lastLocalSrcIdx + 1) % m_dop;
}

/* =========================================================================
 * PreCombiner (4,096-entry 4-way set-associative bounded pre-combiner)
 * ========================================================================= */
bool PreCombiner::Init()
{
    Destroy();
    m_slots = static_cast<Slot*>(calloc(PRECOMBINE_CAP, sizeof(Slot)));
    if (!m_slots)
        return false;
    memset(m_clock, 0, sizeof(m_clock));
    m_occupied = 0;
    return true;
}

void PreCombiner::Destroy()
{
    free(m_slots);
    m_slots = nullptr;
    m_occupied = 0;
}

bool PreCombiner::Add(const DstorePxPartial& delta, EmitFn emit, void* ctx)
{
    if (!m_slots || !emit)
        return false;
    uint32_t h = delta.keyNull ? 0x9e3779b1u : static_cast<uint32_t>(delta.key);
    h = (h ^ (h >> 16)) * 0x9e3779b1u;
    h ^= (h >> 16);
    const uint32_t setIdx = h & (PRECOMBINE_SETS - 1);
    Slot* set = m_slots + setIdx * PRECOMBINE_WAYS;

    int emptyWay = -1;
    for (uint32_t w = 0; w < PRECOMBINE_WAYS; ++w) {
        if (set[w].used) {
            if (set[w].partial.key == delta.key && set[w].partial.keyNull == delta.keyNull)
                return DstorePxMerge(delta, &set[w].partial);
        } else if (emptyWay < 0) {
            emptyWay = static_cast<int>(w);
        }
    }
    if (emptyWay >= 0) {
        set[emptyWay].partial = delta;
        set[emptyWay].used = true;
        ++m_occupied;
        return true;
    }
    /* Set full: evict one way cleanly into the exchange pipeline. */
    const uint32_t victim = (m_clock[setIdx]++) & (PRECOMBINE_WAYS - 1);
    const DstorePxPartial evicted = set[victim].partial;
    set[victim].partial = delta;
    return emit(ctx, evicted);
}

bool PreCombiner::Flush(EmitFn emit, void* ctx)
{
    if (!m_slots || !emit)
        return false;
    for (uint32_t i = 0; i < PRECOMBINE_CAP; ++i) {
        if (m_slots[i].used) {
            const DstorePxPartial row = m_slots[i].partial;
            m_slots[i].used = false;
            --m_occupied;
            if (!emit(ctx, row))
                return false;
        }
    }
    return true;
}

/* =========================================================================
 * PartitionAggTables (dop independent DstorePxGroups per node)
 * ========================================================================= */
bool PartitionAggTables::GrowPartition(void* ctx, uint32_t oldCap, uint32_t newCap, uint32_t size,
    DstorePxPartial** rowsInOut, uint32_t** slotsInOut)
{
    Partition* part = static_cast<Partition*>(ctx);
    if (!part || newCap <= oldCap)
        return false;
    DstorePxPartial* newRows = static_cast<DstorePxPartial*>(malloc(sizeof(DstorePxPartial) * newCap));
    if (!newRows)
        return false;
    uint32_t* newSlots = static_cast<uint32_t*>(malloc(sizeof(uint32_t) * newCap * 2));
    if (!newSlots) {
        free(newRows);
        return false;
    }
    if (size > 0 && *rowsInOut)
        memcpy(newRows, *rowsInOut, sizeof(DstorePxPartial) * size);
    free(part->rows);
    free(part->slots);
    part->rows = newRows;
    part->slots = newSlots;
    part->capacity = newCap;
    *rowsInOut = newRows;
    *slotsInOut = newSlots;
    return true;
}

bool PartitionAggTables::Init(const DstorePxPlan& plan, uint32_t dop, uint32_t localSlot, uint64_t upperRows)
{
    Destroy();
    if (!plan.groupAttr || !dop || dop > MAX_LOCAL_SOURCES || (dop & (dop - 1)) || localSlot > 1 ||
        !DstorePxWithinBounds(plan, upperRows))
        return false;
    m_plan = plan;
    m_dop = dop;
    m_localSlot = localSlot;

    uint32_t initCap = 1;
    while (initCap < upperRows && initCap < DstorePxGroups::INITIAL_DYNAMIC_GROUPS)
        initCap *= 2;
    for (uint32_t i = 0; i < dop; ++i) {
        Partition& p = m_tables[i];
        p.rows = static_cast<DstorePxPartial*>(malloc(sizeof(DstorePxPartial) * initCap));
        p.slots = static_cast<uint32_t*>(malloc(sizeof(uint32_t) * initCap * 2));
        if (!p.rows || !p.slots) {
            Destroy();
            return false;
        }
        p.capacity = initCap;
        if (!p.groups.InitDynamic(m_plan, p.rows, p.slots, initCap, DstorePxGroups::MAX_SOURCE_GROUPS,
                GrowPartition, &p)) {
            Destroy();
            return false;
        }
    }
    return true;
}

void PartitionAggTables::Destroy()
{
    for (uint32_t i = 0; i < MAX_LOCAL_SOURCES; ++i) {
        free(m_tables[i].rows);
        free(m_tables[i].slots);
        m_tables[i] = {};
    }
    m_dop = 0;
}

bool PartitionAggTables::MergeForTarget(uint32_t targetLane, const DstorePxPartial& partial)
{
    if ((targetLane & 1U) != m_localSlot)
        return false;
    const uint32_t idx = targetLane >> 1;
    if (idx >= m_dop)
        return false;
    return m_tables[idx].groups.Merge(partial);
}

uint32_t PartitionAggTables::TotalGroups() const
{
    uint32_t total = 0;
    for (uint32_t i = 0; i < m_dop; ++i)
        total += m_tables[i].groups.Size();
    return total;
}

uint64_t PartitionAggTables::MaxTargetRows() const
{
    uint64_t maxRows = 0;
    for (uint32_t i = 0; i < m_dop; ++i) {
        const uint64_t sz = m_tables[i].groups.Size();
        if (sz > maxRows)
            maxRows = sz;
    }
    return maxRows;
}

uint64_t PartitionAggTables::TotalMatched() const
{
    uint64_t matched = 0;
    for (uint32_t i = 0; i < m_dop; ++i) {
        const DstorePxGroups& g = m_tables[i].groups;
        const DstorePxPartial* rows = g.Rows();
        for (uint32_t j = 0; j < g.Size(); ++j)
            matched += static_cast<uint64_t>(rows[j].count);
    }
    return matched;
}

/* =========================================================================
 * DuplexPump
 * ========================================================================= */
bool DuplexPump::Init(const Config& cfg, const DstorePxDistribution::Router& router,
    const Transport& transport, const Consumer& consumer)
{
    Destroy();
    if (!cfg.dop || cfg.dop > MAX_LOCAL_SOURCES || (cfg.dop & (cfg.dop - 1)) || cfg.localSlot > 1 ||
        (cfg.dataFlags != FLAG_PARTIAL_AGG && cfg.dataFlags != FLAG_RAW_TUPLE) ||
        !Wire::Flow::ValidLimits(cfg.windowBytes, cfg.frameLimit) ||
        !transport.sendExt || !transport.tryRecvAny ||
        (cfg.dataFlags == FLAG_PARTIAL_AGG && !consumer.onPartial) ||
        (cfg.dataFlags == FLAG_RAW_TUPLE && !consumer.onRawTuple))
        return false;

    m_cfg = cfg;
    m_router = router;
    m_transport = transport;
    m_consumer = consumer;
    m_localSrcBase = cfg.isQc ? 0 : cfg.dop;
    m_targetWindow = std::max(cfg.frameLimit, cfg.windowBytes / cfg.dop);
    m_lastSentSlot = MAX_CREDIT_SLOTS;
    m_stats = {};
    memset(m_localSrcFinished, 0, sizeof(m_localSrcFinished));
    memset(m_localSrcEosSent, 0, sizeof(m_localSrcEosSent));
    memset(m_localSrcScanned, 0, sizeof(m_localSrcScanned));

    if (!m_ledger.Init(cfg.dop, cfg.localSlot, cfg.isQc) ||
        !m_buffers.Init(cfg.dop, cfg.frameLimit)) {
        Destroy();
        return false;
    }
    for (uint32_t s = 0; s < MAX_CREDIT_SLOTS; ++s) {
        m_sendCredit[s].Init(m_targetWindow, cfg.frameLimit);
        m_recvCredit[s].Init(m_targetWindow, cfg.frameLimit);
    }
    m_drr.Reset();
    m_recvCap = cfg.frameLimit - ExtWire::HEADER;
    m_recvBuf = static_cast<uint8_t*>(malloc(m_recvCap));
    if (!m_recvBuf) {
        Destroy();
        return false;
    }
    m_initialized = true;
    return true;
}

void DuplexPump::Destroy()
{
    free(m_recvBuf);
    m_recvBuf = nullptr;
    m_recvCap = 0;
    m_buffers.Destroy();
    m_drr.Reset();
    m_initialized = false;
}

bool DuplexPump::Cancelled() const
{
    return m_transport.isCancelled && m_transport.isCancelled(m_transport.ctx);
}

bool DuplexPump::AllOutgoingCreditAcked() const
{
    for (uint32_t s = 0; s < MAX_CREDIT_SLOTS; ++s) {
        if (!m_sendCredit[s].AllAcked())
            return false;
    }
    return true;
}

bool DuplexPump::AllIncomingCreditReturned() const
{
    for (uint32_t s = 0; s < MAX_CREDIT_SLOTS; ++s) {
        if (!m_recvCredit[s].AllReturned())
            return false;
    }
    return true;
}

uint32_t DuplexPump::DrrNextBytes(uint32_t slot, void* ctx)
{
    DuplexPump* self = static_cast<DuplexPump*>(ctx);
    uint32_t srcIdx = 0;
    PartitionBuffers::Buffer* buf = nullptr;
    if (!self->m_buffers.PeekSealed(slot, &srcIdx, &buf))
        return 0;
    return ExtWire::HEADER + buf->used;
}

bool DuplexPump::DrrCanSend(uint32_t slot, uint32_t bytes, void* ctx)
{
    DuplexPump* self = static_cast<DuplexPump*>(ctx);
    return slot < MAX_CREDIT_SLOTS && self->m_sendCredit[slot].CanSend(bytes);
}

void DuplexPump::RefreshDrrRunnable()
{
    for (uint32_t m = m_ledger.RemoteMask(); m; m &= (m - 1)) {
        const uint32_t slot = FirstBit32(m);
        const uint32_t bytes = DrrNextBytes(slot, this);
        if (bytes > 0 && m_sendCredit[slot].CanSend(bytes))
            m_drr.Enqueue(slot);
    }
    const uint32_t bBytes = DrrNextBytes(BROADCAST_SLOT, this);
    if (bBytes > 0 && m_sendCredit[BROADCAST_SLOT].CanSend(bBytes))
        m_drr.Enqueue(BROADCAST_SLOT);
}

bool DuplexPump::EmitCreditIfNeeded(uint32_t slot, bool forceTail)
{
    if (slot >= MAX_CREDIT_SLOTS || !m_recvCredit[slot].ShouldReturn(forceTail))
        return true;
    const uint64_t consumed = m_recvCredit[slot].MarkReturned();
    uint8_t body[ExtWire::EXT_CREDIT_BYTES];
    ExtWire::EncodeExtCredit(body, static_cast<uint16_t>(slot), static_cast<uint8_t>(m_cfg.input), consumed);
    if (!m_transport.sendExt(m_transport.ctx, ExtWire::EXT_XCHG_CREDIT, body, sizeof(body), false))
        return false;
    ++m_stats.creditSent;
    return true;
}

bool DuplexPump::HandleIncoming(uint8_t version, uint8_t opcode, const uint8_t* body, uint32_t size)
{
    if (version != ExtWire::EXT_VERSION) {
        if (m_consumer.onV1Frame)
            return m_consumer.onV1Frame(m_consumer.ctx, version, opcode, body, size,
                m_ledger.AllIncomingRemoteComplete());
        return false;
    }
    if (opcode == ExtWire::EXT_XCHG_CREDIT) {
        ExtWire::ExtCredit cr{};
        if (!ExtWire::DecodeExtCredit(body, size, &cr) || cr.inputKind != static_cast<uint8_t>(m_cfg.input))
            return false;
        const bool validSlot = (cr.targetLane == BROADCAST_SLOT) ||
            (cr.targetLane < m_ledger.TotalLanes() && ((m_ledger.RemoteMask() & (1U << cr.targetLane)) != 0));
        if (!validSlot || !m_sendCredit[cr.targetLane].OnCredit(cr.consumedBytes))
            return false;
        ++m_stats.creditRecv;
        const uint32_t nextBytes = DrrNextBytes(cr.targetLane, this);
        if (nextBytes > 0 && m_sendCredit[cr.targetLane].CanSend(nextBytes))
            m_drr.Enqueue(cr.targetLane);
        return true;
    }
    if (opcode == ExtWire::EXT_XCHG_DATA) {
        DataHeader h{};
        if (!DecodeDataHeader(body, size, &h) ||
            h.inputKind != static_cast<uint8_t>(m_cfg.input) ||
            h.flags != m_cfg.dataFlags ||
            (h.dstMask & ~m_ledger.LocalMask()) != 0)
            return false;
        const uint32_t targetCount = PopCount32(h.dstMask);
        if (targetCount > 1 &&
            !(m_cfg.policy == Policy::InnerBroadcastBuild && m_cfg.input == Input::Build &&
              h.dstMask == m_ledger.LocalMask()))
            return false;

        const uint32_t wireBytes = ExtWire::HEADER + size;
        const uint32_t creditSlot = CreditSlotForMask(h.dstMask);
        if (!m_recvCredit[creditSlot].OnRecv(wireBytes) ||
            !m_ledger.OnRecvData(h.srcLane, h.dstMask, h.batchSeq, h.rowCount, wireBytes))
            return false;

        if (h.flags == FLAG_PARTIAL_AGG) {
            if (static_cast<uint64_t>(XCHG_DATA_HDR) +
                static_cast<uint64_t>(h.rowCount) * PARTIAL_ROW_BYTES != size)
                return false;
            const uint8_t* ptr = body + XCHG_DATA_HDR;
            for (uint32_t i = 0; i < h.rowCount; ++i) {
                DstorePxPartial row{};
                if (!DecodePartialRow(ptr, &row))
                    return false;
                ptr += PARTIAL_ROW_BYTES;
                for (uint32_t m = h.dstMask; m; m &= (m - 1)) {
                    if (!m_consumer.onPartial(m_consumer.ctx, h.inputKind, FirstBit32(m), row))
                        return false;
                }
            }
        } else {
            uint32_t offset = XCHG_DATA_HDR;
            for (uint32_t i = 0; i < h.rowCount; ++i) {
                RawTupleRef row{};
                uint32_t consumed = 0;
                if (!DecodeRawRow(body + offset, size - offset, &row, &consumed))
                    return false;
                offset += consumed;
                for (uint32_t m = h.dstMask; m; m &= (m - 1)) {
                    if (!m_consumer.onRawTuple(m_consumer.ctx, h.inputKind, FirstBit32(m), row))
                        return false;
                }
            }
            if (offset != size)
                return false;
        }
        ++m_stats.recvBatches;
        m_stats.recvBytes += wireBytes;
        m_stats.remoteRowsRecv += h.rowCount;
        return EmitCreditIfNeeded(creditSlot, false);
    }
    if (opcode == ExtWire::EXT_XCHG_EOS) {
        EosPayload e{};
        if (!DecodeEos(body, size, &e) || e.inputKind != static_cast<uint8_t>(m_cfg.input))
            return false;
        if (!m_ledger.OnRecvEos(e.srcLane, e.dstLane, e.scannedRows, e.batches, e.rows, e.bytes))
            return false;
        if (m_ledger.TargetComplete(e.dstLane)) {
            if (!EmitCreditIfNeeded(e.dstLane, true))
                return false;
        }
        if (m_ledger.AllIncomingRemoteComplete()) {
            for (uint32_t m = m_ledger.LocalMask(); m; m &= (m - 1)) {
                if (!EmitCreditIfNeeded(FirstBit32(m), true))
                    return false;
            }
            if (!EmitCreditIfNeeded(BROADCAST_SLOT, true))
                return false;
        }
        return true;
    }
    return false;
}

bool DuplexPump::SendOneDrrBatch(bool* outSent)
{
    *outSent = false;
    RefreshDrrRunnable();
    uint32_t slot = 0;
    uint32_t wireBytes = 0;
    if (!m_drr.PickNext(DrrNextBytes, DrrCanSend, this, &slot, &wireBytes))
        return true;

    uint32_t localSrcIdx = 0;
    PartitionBuffers::Buffer* buf = nullptr;
    if (!m_buffers.PeekSealed(slot, &localSrcIdx, &buf))
        return true;

    const uint32_t srcLane = m_localSrcBase + localSrcIdx;
    uint32_t batchSeq = 0;
    if (!m_ledger.PrepareOutgoingBatch(srcLane, buf->dstMask, buf->rowCount, wireBytes, &batchSeq))
        return false;
    if (!m_sendCredit[slot].OnSend(wireBytes))
        return false;

    DataHeader h{};
    h.inputKind = static_cast<uint8_t>(m_cfg.input);
    h.srcLane = static_cast<uint8_t>(srcLane);
    h.flags = m_cfg.dataFlags;
    h.dstMask = buf->dstMask;
    h.batchSeq = batchSeq;
    h.rowCount = buf->rowCount;
    EncodeDataHeader(buf->data, h);

    const uint32_t bodyLen = buf->used;
    const uint32_t rows = buf->rowCount;
    /* Peek whether another target/buffer can follow immediately so SendQueue
     * can keep the remainder of its 32 KiB turn across back-to-back DATA. */
    m_buffers.AdvanceSourceCursor(slot, localSrcIdx);
    const bool more = false;
    if (!m_transport.sendExt(m_transport.ctx, ExtWire::EXT_XCHG_DATA, buf->data, bodyLen, more))
        return false;

    m_buffers.ResetBuffer(localSrcIdx, slot);
    ++m_stats.sentBatches;
    m_stats.sentBytes += wireBytes;
    m_stats.remoteRowsSent += rows;
    ++m_stats.perTargetSentBatches[slot];
    m_stats.perTargetSentBytes[slot] += wireBytes;
    if (m_lastSentSlot != MAX_CREDIT_SLOTS && m_lastSentSlot != slot)
        ++m_stats.drrSwitches;
    m_lastSentSlot = slot;
    *outSent = true;
    return true;
}

bool DuplexPump::FlushPendingEos(bool* outSent)
{
    *outSent = false;
    for (uint32_t i = 0; i < m_cfg.dop; ++i) {
        if (!m_localSrcFinished[i] || m_localSrcEosSent[i])
            continue;
        if (m_buffers.AnyPendingForSource(i))
            continue;
        const uint32_t srcLane = m_localSrcBase + i;
        for (uint32_t m = m_ledger.RemoteMask(); m; m &= (m - 1)) {
            if (Cancelled())
                return false;
            const uint32_t dstLane = FirstBit32(m);
            const EosLedger::Cell& c = m_ledger.GetCell(srcLane, dstLane);
            EosPayload e{};
            e.inputKind = static_cast<uint8_t>(m_cfg.input);
            e.srcLane = static_cast<uint8_t>(srcLane);
            e.dstLane = static_cast<uint8_t>(dstLane);
            e.scannedRows = m_localSrcScanned[i];
            e.batches = c.batches;
            e.rows = c.rows;
            e.bytes = c.bytes;
            uint8_t buf[XCHG_EOS_BYTES];
            EncodeEos(buf, e);
            if (!m_transport.sendExt(m_transport.ctx, ExtWire::EXT_XCHG_EOS, buf, sizeof(buf), false))
                return false;
            if (!m_ledger.MarkOutgoingEosSent(srcLane, dstLane, m_localSrcScanned[i]))
                return false;
        }
        m_localSrcEosSent[i] = true;
        *outSent = true;
    }
    return true;
}

bool DuplexPump::PumpStep(uint32_t waitMs, bool* outProgress)
{
    if (!m_initialized || Cancelled())
        return false;
    bool progress = false;

    /* 1. Drain immediately ready CONTROL (priority) and BULK frames. */
    for (uint32_t burst = 0; burst < 16; ++burst) {
        if (Cancelled())
            return false;
        uint8_t ver = 0;
        uint8_t op = 0;
        uint32_t len = 0;
        const int rc = m_transport.tryRecvAny(m_transport.ctx, &ver, &op, m_recvBuf, m_recvCap, &len, 0);
        if (rc < 0)
            return false;
        if (rc == 0)
            break;
        progress = true;
        if (!HandleIncoming(ver, op, m_recvBuf, len))
            return false;
    }

    /* 2. Flush one DRR-selected runnable remote batch if credit allows. */
    bool sentData = false;
    if (!SendOneDrrBatch(&sentData))
        return false;
    progress = progress || sentData;

    /* 3. Emit EXT_XCHG_EOS for any finished local source whose staging buffers drained. */
    bool sentEos = false;
    if (!FlushPendingEos(&sentEos))
        return false;
    progress = progress || sentEos;

    /* 4. If no progress and caller allows waiting, wait briefly on CONTROL/BULK. */
    if (!progress && waitMs > 0) {
        if (Cancelled())
            return false;
        uint8_t ver = 0;
        uint8_t op = 0;
        uint32_t len = 0;
        const int rc = m_transport.tryRecvAny(m_transport.ctx, &ver, &op, m_recvBuf, m_recvCap, &len, waitMs);
        if (rc < 0)
            return false;
        if (rc > 0) {
            progress = true;
            if (!HandleIncoming(ver, op, m_recvBuf, len))
                return false;
        }
    }
    if (outProgress)
        *outProgress = progress;
    return true;
}

bool DuplexPump::PumpUntilBufferFree(uint32_t localSrcIdx, uint32_t slot)
{
    m_buffers.Seal(localSrcIdx, slot);
    RefreshDrrRunnable();
    while (m_buffers.IsSealed(localSrcIdx, slot)) {
        bool progress = false;
        if (!PumpStep(0, &progress))
            return false;
        if (!progress && m_buffers.IsSealed(localSrcIdx, slot)) {
            if (!PumpStep(1, &progress))
                return false;
        }
    }
    return true;
}

bool DuplexPump::PushPartial(uint32_t localSrcIdx, const DstorePxPartial& row)
{
    if (!m_initialized || m_cfg.dataFlags != FLAG_PARTIAL_AGG ||
        localSrcIdx >= m_cfg.dop || m_localSrcFinished[localSrcIdx] || Cancelled())
        return false;
    Targets targets = 0;
    if (!m_router.Route(m_cfg.input, m_localSrcBase + localSrcIdx, row.key, row.keyNull, targets))
        return false;
    if (!targets)
        return true;

    const uint32_t local = targets & m_ledger.LocalMask();
    for (uint32_t m = local; m; m &= (m - 1)) {
        if (!m_consumer.onPartial(m_consumer.ctx, static_cast<uint8_t>(m_cfg.input), FirstBit32(m), row))
            return false;
        ++m_stats.localRowsDelivered;
    }

    const uint32_t rem = targets & m_ledger.RemoteMask();
    if (rem) {
        if (PopCount32(rem) > 1 && rem != m_ledger.RemoteMask())
            return false;
        const uint32_t slot = CreditSlotForMask(rem);
        if (!m_buffers.HasRoom(localSrcIdx, slot, PARTIAL_ROW_BYTES)) {
            if (!PumpUntilBufferFree(localSrcIdx, slot))
                return false;
        }
        if (!m_buffers.AppendPartial(localSrcIdx, slot, rem, row))
            return false;
        if (!m_buffers.HasRoom(localSrcIdx, slot, PARTIAL_ROW_BYTES)) {
            m_buffers.Seal(localSrcIdx, slot);
            if (!PumpStep(0))
                return false;
        }
    }
    return true;
}

bool DuplexPump::PushRawTuple(uint32_t localSrcIdx, const RawTupleRef& row)
{
    if (!m_initialized || m_cfg.dataFlags != FLAG_RAW_TUPLE ||
        localSrcIdx >= m_cfg.dop || m_localSrcFinished[localSrcIdx] || Cancelled())
        return false;
    Targets targets = 0;
    if (!m_router.Route(m_cfg.input, m_localSrcBase + localSrcIdx, row.key, row.isNull, targets))
        return false;
    if (!targets)
        return true;

    const uint32_t local = targets & m_ledger.LocalMask();
    for (uint32_t m = local; m; m &= (m - 1)) {
        if (!m_consumer.onRawTuple(m_consumer.ctx, static_cast<uint8_t>(m_cfg.input), FirstBit32(m), row))
            return false;
        ++m_stats.localRowsDelivered;
    }

    const uint32_t rem = targets & m_ledger.RemoteMask();
    if (rem) {
        if (PopCount32(rem) > 1 && rem != m_ledger.RemoteMask())
            return false;
        const uint32_t slot = CreditSlotForMask(rem);
        const uint32_t need = RAW_ROW_HDR + row.len;
        if (XCHG_DATA_HDR + need > m_buffers.MaxBody())
            return false;
        if (!m_buffers.HasRoom(localSrcIdx, slot, need)) {
            if (!PumpUntilBufferFree(localSrcIdx, slot))
                return false;
        }
        if (!m_buffers.AppendRaw(localSrcIdx, slot, rem, row))
            return false;
        if (!m_buffers.HasRoom(localSrcIdx, slot, RAW_ROW_HDR)) {
            m_buffers.Seal(localSrcIdx, slot);
            if (!PumpStep(0))
                return false;
        }
    }
    return true;
}

bool DuplexPump::FinishLocalSource(uint32_t localSrcIdx, uint64_t scannedRows)
{
    if (!m_initialized || localSrcIdx >= m_cfg.dop || m_localSrcFinished[localSrcIdx] || Cancelled())
        return false;
    m_localSrcFinished[localSrcIdx] = true;
    m_localSrcScanned[localSrcIdx] = scannedRows;

    const uint32_t srcLane = m_localSrcBase + localSrcIdx;
    for (uint32_t m = m_ledger.LocalMask(); m; m &= (m - 1)) {
        if (!m_ledger.MarkLocalSourceTargetDone(srcLane, FirstBit32(m), scannedRows))
            return false;
    }
    for (uint32_t slot = 0; slot < MAX_CREDIT_SLOTS; ++slot) {
        if (m_buffers.HasPending(localSrcIdx, slot))
            m_buffers.Seal(localSrcIdx, slot);
    }
    return PumpStep(0);
}

bool DuplexPump::FinishAll()
{
    if (!m_initialized)
        return false;
    for (uint32_t i = 0; i < m_cfg.dop; ++i) {
        if (!m_localSrcFinished[i])
            return false;
    }
    while (!m_ledger.AllComplete() || !AllOutgoingCreditAcked() || !AllIncomingCreditReturned()) {
        bool progress = false;
        if (!PumpStep(0, &progress))
            return false;
        if (!progress && (!m_ledger.AllComplete() || !AllOutgoingCreditAcked() || !AllIncomingCreditReturned())) {
            if (!PumpStep(1, &progress))
                return false;
        }
    }
    return true;
}

} // namespace DstorePxExchange
#endif
