/* SPDX-License-Identifier: MulanPSL-2.0
 * PX-11 Same-Root Multi-Table Equi-Inner Join:
 *   - Dual-Redistribute (Policy::InnerRepartition)
 *   - Small-Table Broadcast (Policy::InnerBroadcastBuild)
 */
#include "postgres.h"
#ifdef OG_DSTORE_MULTIWRITE_V3

#include "access/heapam.h"
#include "access/htup.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_index.h"
#include "catalog/pg_opclass.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_type.h"
#include "commands/explain.h"
#include "executor/dstore_px_join.h"
#include "executor/executor.h"
#include "libcomm/dstore_px_comm.h"
#include "miscadmin.h"
#include "optimizer/clauses.h"
#include "storage/ipc.h"
#include "utils/acl.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/sec_rls_utils.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "../../../../integration/dstore/row_protocol.h"
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <new>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

namespace DstorePxJoin {
namespace {
namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
namespace Exch = DstorePxExchange;
namespace Dist = DstorePxDistribution;
namespace Local = DstorePx;

constexpr size_t MAX_STASH_BYTES = 4ULL * 1024ULL * 1024ULL;
constexpr size_t MIN_SLAB_BYTES = 64ULL * 1024ULL;

inline uint32_t PopCount32(uint32_t mask)
{
    return static_cast<uint32_t>(__builtin_popcount(mask));
}

inline uint32_t FirstBit32(uint32_t mask)
{
    return static_cast<uint32_t>(__builtin_ctz(mask));
}

struct StashedFrame {
    uint8_t version;
    uint8_t opcode;
    uint32_t size;
    uint8_t* data;
    StashedFrame* next;
};

class FrameQueue {
public:
    FrameQueue() = default;
    ~FrameQueue() { Destroy(); }
    FrameQueue(const FrameQueue&) = delete;
    FrameQueue& operator=(const FrameQueue&) = delete;

    bool Push(uint8_t version, uint8_t opcode, const uint8_t* body, uint32_t size)
    {
        const size_t charge = sizeof(StashedFrame) + size;
        if (m_bytes > MAX_STASH_BYTES || charge > MAX_STASH_BYTES - m_bytes)
            return false;
        StashedFrame* node = static_cast<StashedFrame*>(calloc(1, sizeof(StashedFrame)));
        if (!node)
            return false;
        node->version = version;
        node->opcode = opcode;
        node->size = size;
        if (size > 0) {
            node->data = static_cast<uint8_t*>(malloc(size));
            if (!node->data) {
                free(node);
                return false;
            }
            memcpy(node->data, body, size);
        }
        if (m_tail)
            m_tail->next = node;
        else
            m_head = node;
        m_tail = node;
        m_bytes += charge;
        return true;
    }

    bool Pop(uint8_t* version, uint8_t* opcode, void* buf, uint32_t capacity, uint32_t* size)
    {
        if (!m_head)
            return false;
        StashedFrame* node = m_head;
        if (node->size > capacity)
            return false;
        m_head = node->next;
        if (!m_head)
            m_tail = nullptr;
        const size_t charge = sizeof(StashedFrame) + node->size;
        m_bytes = (m_bytes >= charge) ? (m_bytes - charge) : 0;
        *version = node->version;
        *opcode = node->opcode;
        *size = node->size;
        if (node->size > 0)
            memcpy(buf, node->data, node->size);
        free(node->data);
        free(node);
        return true;
    }

    bool Empty() const { return m_head == nullptr; }

    void Destroy()
    {
        while (m_head) {
            StashedFrame* cur = m_head;
            m_head = cur->next;
            free(cur->data);
            free(cur);
        }
        m_tail = nullptr;
        m_bytes = 0;
    }

private:
    StashedFrame* m_head = nullptr;
    StashedFrame* m_tail = nullptr;
    size_t m_bytes = 0;
};

struct ByteGuard {
    uint8_t* ptr;
    explicit ByteGuard(uint8_t* p = nullptr) : ptr(p) {}
    ~ByteGuard() { free(ptr); }
    ByteGuard(const ByteGuard&) = delete;
    ByteGuard& operator=(const ByteGuard&) = delete;
};

inline bool SetError(const char** errPhase, const char* msg)
{
    if (errPhase && !*errPhase)
        *errPhase = msg;
    return false;
}

} // namespace

void EncodeJoinDataHeader(uint8_t* out12, uint32_t pairCount, uint32_t payloadBytes)
{
    Wire::Put(out12, JOIN_DATA_MAGIC, 4);
    Wire::Put(out12 + 4, pairCount, 4);
    Wire::Put(out12 + 8, payloadBytes, 4);
}

bool DecodeJoinDataHeader(const uint8_t* in, uint32_t len, uint32_t* pairCount, uint32_t* payloadBytes)
{
    if (!in || !pairCount || !payloadBytes || len < JOIN_DATA_HDR_BYTES)
        return false;
    if (Wire::Get(in, 4) != JOIN_DATA_MAGIC)
        return false;
    const uint32_t n = static_cast<uint32_t>(Wire::Get(in + 4, 4));
    const uint32_t bytes = static_cast<uint32_t>(Wire::Get(in + 8, 4));
    if (n == 0 || static_cast<uint64_t>(JOIN_DATA_HDR_BYTES) + bytes != len)
        return false;
    *pairCount = n;
    *payloadBytes = bytes;
    return true;
}

void EncodeJoinSummary(uint8_t* out60, const JoinSummary& s)
{
    Wire::Put(out60, JOIN_SUMMARY_MAGIC, 4);
    Wire::Put(out60 + 4, s.remoteBuildScanned, 8);
    Wire::Put(out60 + 12, s.remoteBuildNonNull, 8);
    Wire::Put(out60 + 20, s.remoteBuildInserted, 8);
    Wire::Put(out60 + 28, s.remoteBuildNullDropped, 8);
    Wire::Put(out60 + 36, s.remoteProbeNullDropped, 8);
    Wire::Put(out60 + 44, s.remoteMatchedPairs, 8);
    Wire::Put(out60 + 52, s.remoteBuildEosDone, 4);
    Wire::Put(out60 + 56, s.remoteProbeEosDone, 4);
}

bool DecodeJoinSummary(const uint8_t* in, uint32_t len, JoinSummary* out)
{
    if (!in || !out || len != JOIN_SUMMARY_BYTES || Wire::Get(in, 4) != JOIN_SUMMARY_MAGIC)
        return false;
    out->remoteBuildScanned = Wire::Get(in + 4, 8);
    out->remoteBuildNonNull = Wire::Get(in + 12, 8);
    out->remoteBuildInserted = Wire::Get(in + 20, 8);
    out->remoteBuildNullDropped = Wire::Get(in + 28, 8);
    out->remoteProbeNullDropped = Wire::Get(in + 36, 8);
    out->remoteMatchedPairs = Wire::Get(in + 44, 8);
    out->remoteBuildEosDone = static_cast<uint32_t>(Wire::Get(in + 52, 4));
    out->remoteProbeEosDone = static_cast<uint32_t>(Wire::Get(in + 56, 4));
    return true;
}

/* =========================================================================
 * PartitionBuildTables
 * ========================================================================= */
bool PartitionBuildTables::Init(uint32_t dop, uint32_t localSlot, size_t maxBuildBytes)
{
    Destroy();
    if (!dop || dop > Exch::MAX_LOCAL_SOURCES || (dop & (dop - 1)) || localSlot > 1 || maxBuildBytes == 0)
        return false;
    m_dop = dop;
    m_localSlot = localSlot;
    m_maxBuildBytes = maxBuildBytes;
    m_usedBytes = 0;
    m_totalInserted = 0;
    return true;
}

void PartitionBuildTables::Destroy()
{
    for (uint32_t i = 0; i < Exch::MAX_LOCAL_SOURCES; ++i) {
        free(m_parts[i].buckets);
        free(m_parts[i].entries);
        free(m_parts[i].arena);
        m_parts[i] = {};
    }
    m_dop = 0;
    m_localSlot = 0;
    m_maxBuildBytes = 0;
    m_usedBytes = 0;
    m_totalInserted = 0;
}

bool PartitionBuildTables::ReserveBytes(size_t add)
{
    if (add > m_maxBuildBytes || m_usedBytes > m_maxBuildBytes - add)
        return false;
    m_usedBytes += add;
    return true;
}

bool PartitionBuildTables::EnsureBuckets(Partition& p, uint32_t minBuckets)
{
    if (p.bucketCount >= minBuckets)
        return true;
    uint32_t nextCount = p.bucketCount ? p.bucketCount : 16U;
    while (nextCount < minBuckets) {
        if (nextCount > UINT32_MAX / 2)
            return false;
        nextCount *= 2;
    }
    const size_t oldBytes = static_cast<size_t>(p.bucketCount) * sizeof(uint32_t);
    const size_t newBytes = static_cast<size_t>(nextCount) * sizeof(uint32_t);
    if (newBytes < oldBytes || !ReserveBytes(newBytes - oldBytes))
        return false;

    uint32_t* nb = static_cast<uint32_t*>(calloc(nextCount, sizeof(uint32_t)));
    if (!nb) {
        m_usedBytes -= (newBytes - oldBytes);
        return false;
    }
    const uint32_t mask = nextCount - 1;
    for (uint32_t i = 0; i < p.entryCount; ++i) {
        const uint32_t h = DatumGetUInt32(hash_uint32(static_cast<uint32_t>(p.entries[i].key)));
        const uint32_t b = h & mask;
        p.entries[i].next = nb[b];
        nb[b] = i + 1;
    }
    free(p.buckets);
    p.buckets = nb;
    p.bucketCount = nextCount;
    return true;
}

bool PartitionBuildTables::EnsureEntries(Partition& p)
{
    if (p.entryCount < p.entryCap)
        return true;
    const size_t rem = m_maxBuildBytes - m_usedBytes;
    if (rem < sizeof(Entry) || p.entryCap >= UINT32_MAX - 1)
        return false;
    uint32_t nextCap = p.entryCap ? (p.entryCap <= UINT32_MAX / 2 ? p.entryCap * 2 : p.entryCap + 1) : 16U;
    const uint32_t maxExtra = static_cast<uint32_t>(std::min<size_t>(rem / sizeof(Entry), UINT32_MAX - p.entryCap));
    if (maxExtra == 0)
        return false;
    if (nextCap - p.entryCap > maxExtra)
        nextCap = p.entryCap + maxExtra;
    const size_t delta = static_cast<size_t>(nextCap - p.entryCap) * sizeof(Entry);
    if (!ReserveBytes(delta))
        return false;
    Entry* ne = static_cast<Entry*>(realloc(p.entries, static_cast<size_t>(nextCap) * sizeof(Entry)));
    if (!ne) {
        m_usedBytes -= delta;
        return false;
    }
    p.entries = ne;
    p.entryCap = nextCap;
    return true;
}

bool PartitionBuildTables::EnsureArena(Partition& p, uint16_t need)
{
    if (need == 0)
        return true;
    if (p.arenaUsed > static_cast<size_t>(UINT32_MAX) - need)
        return false;
    if (p.arenaCap - p.arenaUsed >= need)
        return true;
    const size_t minCap = p.arenaUsed + need;
    const size_t rem = m_maxBuildBytes - m_usedBytes;
    const size_t minDelta = minCap - p.arenaCap;
    if (minDelta > rem)
        return false;
    size_t targetCap = p.arenaCap ? p.arenaCap : 256U;
    while (targetCap < minCap) {
        if (targetCap > m_maxBuildBytes / 2) {
            targetCap = minCap;
            break;
        }
        targetCap *= 2;
    }
    if (targetCap - p.arenaCap > rem)
        targetCap = p.arenaCap + rem;
    if (targetCap > static_cast<size_t>(UINT32_MAX))
        targetCap = static_cast<size_t>(UINT32_MAX);
    const size_t delta = targetCap - p.arenaCap;
    if (!ReserveBytes(delta))
        return false;
    uint8_t* na = static_cast<uint8_t*>(realloc(p.arena, targetCap));
    if (!na) {
        m_usedBytes -= delta;
        return false;
    }
    p.arena = na;
    p.arenaCap = targetCap;
    return true;
}

bool PartitionBuildTables::Insert(uint32_t targetLane, int32_t key, const uint8_t* payload, uint16_t payloadLen)
{
    if (m_dop == 0 || (targetLane & 1U) != m_localSlot)
        return false;
    const uint32_t idx = targetLane >> 1;
    if (idx >= m_dop || (payloadLen > 0 && payload == nullptr))
        return false;
    Partition& p = m_parts[idx];
    if (p.bucketCount == 0) {
        if (!EnsureBuckets(p, 16U))
            return false;
    } else if (p.entryCount >= p.bucketCount) {
        if (!EnsureBuckets(p, p.bucketCount * 2))
            return false;
    }
    if (!EnsureEntries(p) || !EnsureArena(p, payloadLen))
        return false;

    const uint32_t off = static_cast<uint32_t>(p.arenaUsed);
    if (payloadLen > 0) {
        memcpy(p.arena + off, payload, payloadLen);
        p.arenaUsed += payloadLen;
    }
    const uint32_t h = DatumGetUInt32(hash_uint32(static_cast<uint32_t>(key)));
    const uint32_t b = h & (p.bucketCount - 1);
    Entry& e = p.entries[p.entryCount];
    e.key = key;
    e.payloadOffset = off;
    e.payloadLen = payloadLen;
    e.reserved = 0;
    e.next = p.buckets[b];
    p.buckets[b] = p.entryCount + 1;
    ++p.entryCount;
    ++m_totalInserted;
    return true;
}

bool PartitionBuildTables::Probe(uint32_t targetLane, int32_t key,
    bool (*onMatch)(void* ctx, const uint8_t* buildData, uint16_t buildLen), void* ctx) const
{
    if (m_dop == 0 || !onMatch || (targetLane & 1U) != m_localSlot)
        return false;
    const uint32_t idx = targetLane >> 1;
    if (idx >= m_dop)
        return false;
    const Partition& p = m_parts[idx];
    if (p.entryCount == 0 || p.bucketCount == 0)
        return true;
    const uint32_t h = DatumGetUInt32(hash_uint32(static_cast<uint32_t>(key)));
    const uint32_t b = h & (p.bucketCount - 1);
    for (uint32_t cur = p.buckets[b]; cur != 0; cur = p.entries[cur - 1].next) {
        const Entry& e = p.entries[cur - 1];
        if (e.key == key) {
            const uint8_t* ptr = e.payloadLen ? (p.arena + e.payloadOffset) : nullptr;
            if (!onMatch(ctx, ptr, e.payloadLen))
                return false;
        }
    }
    return true;
}

/* =========================================================================
 * MatchedPairStore
 * ========================================================================= */
bool MatchedPairStore::Init(size_t maxBytes)
{
    Destroy();
    if (maxBytes < 4)
        return false;
    m_maxBytes = maxBytes;
    m_initialized = true;
    return true;
}

void MatchedPairStore::Destroy()
{
    while (m_head) {
        Slab* cur = m_head;
        m_head = cur->next;
        free(cur->data);
        free(cur);
    }
    m_tail = nullptr;
    m_pairCount = 0;
    m_usedBytes = 0;
    m_maxBytes = 0;
    m_initialized = false;
}

bool MatchedPairStore::Append(const uint8_t* probeData, uint16_t probeLen,
    const uint8_t* buildData, uint16_t buildLen)
{
    if (!m_initialized || (probeLen > 0 && !probeData) || (buildLen > 0 && !buildData))
        return false;
    const uint32_t need = 4U + static_cast<uint32_t>(probeLen) + static_cast<uint32_t>(buildLen);
    if (!m_tail || m_tail->cap - m_tail->used < need) {
        const size_t rem = (m_usedBytes <= m_maxBytes) ? (m_maxBytes - m_usedBytes) : 0;
        if (need > rem)
            return false;
        const size_t allocCap = std::min(rem, std::max<size_t>(MIN_SLAB_BYTES, need));
        Slab* slab = static_cast<Slab*>(calloc(1, sizeof(Slab)));
        if (!slab)
            return false;
        slab->data = static_cast<uint8_t*>(malloc(allocCap));
        if (!slab->data) {
            free(slab);
            return false;
        }
        slab->cap = static_cast<uint32_t>(allocCap);
        slab->used = 0;
        if (m_tail)
            m_tail->next = slab;
        else
            m_head = slab;
        m_tail = slab;
        m_usedBytes += allocCap;
    }
    uint8_t* dst = m_tail->data + m_tail->used;
    memcpy(dst, &probeLen, 2);
    memcpy(dst + 2, &buildLen, 2);
    if (probeLen > 0)
        memcpy(dst + 4, probeData, probeLen);
    if (buildLen > 0)
        memcpy(dst + 4 + probeLen, buildData, buildLen);
    m_tail->used += need;
    ++m_pairCount;
    return true;
}

MatchedPairStore::Cursor MatchedPairStore::Begin() const
{
    return {m_head, 0};
}

bool MatchedPairStore::Next(Cursor* cur, const uint8_t** probeData, uint16_t* probeLen,
    const uint8_t** buildData, uint16_t* buildLen) const
{
    if (!cur || !probeData || !probeLen || !buildData || !buildLen)
        return false;
    const Slab* s = static_cast<const Slab*>(cur->slab);
    while (s && cur->offset >= s->used) {
        s = s->next;
        cur->slab = s;
        cur->offset = 0;
    }
    if (!s || cur->offset + 4 > s->used)
        return false;
    uint16_t pLen = 0;
    uint16_t bLen = 0;
    const uint8_t* src = s->data + cur->offset;
    memcpy(&pLen, src, 2);
    memcpy(&bLen, src + 2, 2);
    const uint32_t recLen = 4U + static_cast<uint32_t>(pLen) + static_cast<uint32_t>(bLen);
    if (cur->offset + recLen > s->used)
        return false;
    *probeLen = pLen;
    *buildLen = bLen;
    *probeData = pLen ? (src + 4) : nullptr;
    *buildData = bLen ? (src + 4 + pLen) : nullptr;
    cur->offset += recLen;
    return true;
}

/* =========================================================================
 * Transport-abstracted 3-phase join engine (shared by tests & live backend)
 * ========================================================================= */
bool RunJoinNode(const JoinNodeConfig& cfg, const Dist::Router& router,
    const JoinWireIO& wire, const JoinRowSource& buildSrc, const JoinRowSource& probeSrc,
    MatchedPairStore* outMatched, JoinMetrics* outMetrics, const char** errPhase)
{
    if (errPhase)
        *errPhase = nullptr;
    if ((cfg.policy != Dist::Policy::InnerRepartition && cfg.policy != Dist::Policy::InnerBroadcastBuild) ||
        !cfg.dop || cfg.dop > Exch::MAX_LOCAL_SOURCES || (cfg.dop & (cfg.dop - 1)) || cfg.localSlot > 1 ||
        !Wire::Flow::ValidLimits(cfg.windowBytes, cfg.frameLimit) ||
        !Local::Valid(cfg.probeGrant) || !Local::Valid(cfg.buildGrant) ||
        cfg.probeGrant.local != cfg.dop || cfg.probeGrant.remote != cfg.dop ||
        cfg.buildGrant.local != cfg.dop || cfg.buildGrant.remote != cfg.dop ||
        !wire.sendExt || !wire.sendV1 || !wire.tryRecvAny ||
        !buildSrc.pollRow || !probeSrc.pollRow || !outMatched) {
        return SetError(errPhase, "join node config");
    }

    auto cancelled = [&]() -> bool {
        return wire.isCancelled && wire.isCancelled(wire.ctx);
    };
    auto handleTerminalV1 = [&](uint8_t op, const uint8_t* body, uint32_t size) -> bool {
        if (op == Wire::CANCEL) {
            if (wire.onPeerCancel)
                wire.onPeerCancel(wire.ctx, body, size);
            return SetError(errPhase, "cancelled by peer");
        }
        if (op == Wire::FAILURE) {
            if (wire.onPeerFailure)
                wire.onPeerFailure(wire.ctx, body, size);
            return SetError(errPhase, "peer failed");
        }
        return SetError(errPhase, "unexpected v1 frame");
    };

    const uint32_t dop = cfg.dop;
    const uint32_t localSrcBase = cfg.isQc ? 0U : dop;
    const uint32_t maxBody = cfg.frameLimit - Wire::HEADER;
    uint32_t localMask = 0;
    for (uint32_t t = 0; t < 2 * dop; ++t) {
        if ((t & 1U) == cfg.localSlot)
            localMask |= (1U << t);
    }

    const size_t maxBuildBytes = cfg.maxBuildBytes ? cfg.maxBuildBytes : DEFAULT_MAX_BUILD_BYTES;
    const size_t maxMatchedBytes = cfg.maxMatchedBytes ? cfg.maxMatchedBytes : DEFAULT_MAX_MATCHED_BYTES;

    PartitionBuildTables buildTables;
    if (!buildTables.Init(dop, cfg.localSlot, maxBuildBytes))
        return SetError(errPhase, "build table init");
    if (!outMatched->Init(maxMatchedBytes))
        return SetError(errPhase, "matched store init");

    FrameQueue probeStash;
    FrameQueue gatherStash;

    /* ---------------- Phase 1: Build Exchange ---------------- */
    uint64_t localBuildScanned = 0;
    uint64_t localBuildNonNull = 0;
    uint64_t localBuildNullDropped = 0;
    uint64_t buildRemoteScannedEos = 0;
    uint32_t localBuildEosDone = 0;
    Exch::Stats buildStats = {};

    {
        Exch::DuplexPump buildPump;
        struct BuildCtx {
            const JoinNodeConfig* cfg;
            const JoinWireIO* wire;
            Exch::DuplexPump* pump;
            PartitionBuildTables* tables;
            FrameQueue* probeStash;
            FrameQueue* gatherStash;
            const char** errPhase;
        } bctx = {&cfg, &wire, &buildPump, &buildTables, &probeStash, &gatherStash, errPhase};

        Exch::Transport bt{};
        bt.ctx = &bctx;
        bt.sendExt = [](void* raw, uint8_t extOp, const void* body, uint32_t size, bool more) -> bool {
            auto* c = static_cast<BuildCtx*>(raw);
            return c->wire->sendExt(c->wire->ctx, extOp, body, size, more);
        };
        bt.isCancelled = [](void* raw) -> bool {
            auto* c = static_cast<BuildCtx*>(raw);
            return c->wire->isCancelled && c->wire->isCancelled(c->wire->ctx);
        };
        bt.tryRecvAny = [](void* raw, uint8_t* ver, uint8_t* op, void* buf, uint32_t cap,
            uint32_t* size, uint32_t waitMs) -> int {
            auto* c = static_cast<BuildCtx*>(raw);
            for (int tries = 0; tries < 64; ++tries) {
                const uint32_t w = (tries == 0) ? waitMs : 0;
                const int rc = c->wire->tryRecvAny(c->wire->ctx, ver, op, buf, cap, size, w);
                if (rc <= 0)
                    return rc;
                if (*ver == ExtWire::EXT_VERSION) {
                    const uint8_t* bytes = static_cast<const uint8_t*>(buf);
                    const uint8_t inKind = (*op == ExtWire::EXT_XCHG_CREDIT)
                        ? (*size >= 3 ? bytes[2] : 255)
                        : (*size >= 1 ? bytes[0] : 255);
                    if (inKind == static_cast<uint8_t>(Dist::Input::Build))
                        return 1;
                    if (inKind == static_cast<uint8_t>(Dist::Input::Probe) &&
                        c->cfg->policy == Dist::Policy::InnerRepartition &&
                        (*op == ExtWire::EXT_XCHG_DATA || *op == ExtWire::EXT_XCHG_EOS) &&
                        c->pump->Ledger().AllIncomingRemoteComplete()) {
                        if (!c->probeStash->Push(*ver, *op, bytes, *size)) {
                            SetError(c->errPhase, "probe stash overflow");
                            return -1;
                        }
                        continue;
                    }
                    SetError(c->errPhase, "unexpected extended inputKind during build");
                    return -1;
                }
                return 1;
            }
            return 0;
        };

        Exch::Consumer bc{};
        bc.ctx = &bctx;
        bc.onPartial = nullptr;
        bc.onRawTuple = [](void* raw, uint8_t, uint32_t targetLane, const Exch::RawTupleRef& row) -> bool {
            auto* c = static_cast<BuildCtx*>(raw);
            if (!c->tables->Insert(targetLane, row.key, row.data, row.len))
                return SetError(c->errPhase, "build table memory cap exceeded");
            return true;
        };
        bc.onV1Frame = [](void* raw, uint8_t ver, uint8_t op, const uint8_t* body, uint32_t size,
            bool allIncomingEosDone) -> bool {
            auto* c = static_cast<BuildCtx*>(raw);
            if (ver != Wire::TRIAL_VERSION)
                return SetError(c->errPhase, "unexpected wire version during build");
            if (op == Wire::CANCEL) {
                if (c->wire->onPeerCancel)
                    c->wire->onPeerCancel(c->wire->ctx, body, size);
                return SetError(c->errPhase, "cancelled by peer");
            }
            if (op == Wire::FAILURE) {
                if (c->wire->onPeerFailure)
                    c->wire->onPeerFailure(c->wire->ctx, body, size);
                return SetError(c->errPhase, "peer failed");
            }
            if (c->cfg->isQc && c->cfg->policy == Dist::Policy::InnerBroadcastBuild &&
                allIncomingEosDone && (op == Wire::DATA || op == Wire::EOS)) {
                if (!c->gatherStash->Push(ver, op, body, size))
                    return SetError(c->errPhase, "gather stash overflow");
                return true;
            }
            return SetError(c->errPhase, "unexpected v1 frame during build");
        };

        Exch::Config bcfg{};
        bcfg.policy = cfg.policy;
        bcfg.input = Dist::Input::Build;
        bcfg.dataFlags = Exch::FLAG_RAW_TUPLE;
        bcfg.dop = dop;
        bcfg.localSlot = cfg.localSlot;
        bcfg.isQc = cfg.isQc;
        bcfg.windowBytes = cfg.windowBytes;
        bcfg.frameLimit = cfg.frameLimit;
        if (!buildPump.Init(bcfg, router, bt, bc))
            return SetError(errPhase, "build pump init");

        bool laneEof[Exch::MAX_LOCAL_SOURCES] = {};
        uint64_t laneScanned[Exch::MAX_LOCAL_SOURCES] = {};
        uint32_t activeLanes = dop;
        while (activeLanes > 0) {
            if (cancelled())
                return SetError(errPhase, "cancelled during build");
            bool scanProgress = false;
            for (uint32_t i = 0; i < dop; ++i) {
                if (laneEof[i])
                    continue;
                for (int burst = 0; burst < 64 && !laneEof[i]; ++burst) {
                    bool eof = false;
                    bool passed = false;
                    Exch::RawTupleRef row{};
                    const int rc = buildSrc.pollRow(buildSrc.ctx, i, &eof, &passed, &row);
                    if (rc < 0)
                        return SetError(errPhase, "build local scan");
                    if (rc == 0)
                        break;
                    scanProgress = true;
                    if (eof) {
                        laneEof[i] = true;
                        if (!buildPump.FinishLocalSource(i, laneScanned[i]))
                            return SetError(errPhase, "build local EOS");
                        --activeLanes;
                        break;
                    }
                    if (localBuildScanned >= cfg.buildGrant.upperRows)
                        return SetError(errPhase, "build upperRows exceeded");
                    ++laneScanned[i];
                    ++localBuildScanned;
                    if (!passed)
                        continue;
                    if (row.isNull) {
                        ++localBuildNullDropped;
                        Exch::RawTupleRef nullRow{0, true, 0, nullptr};
                        if (!buildPump.PushRawTuple(i, nullRow))
                            return SetError(errPhase, "build null drop");
                    } else {
                        if (Exch::XCHG_DATA_HDR + Exch::RAW_ROW_HDR + row.len > maxBody)
                            return SetError(errPhase, "build tuple exceeds frame limit");
                        ++localBuildNonNull;
                        if (!buildPump.PushRawTuple(i, row))
                            return SetError(errPhase, "build exchange push");
                    }
                }
            }
            bool netProgress = false;
            if (!buildPump.PumpStep(0, &netProgress))
                return SetError(errPhase, "build pump step");
            if (!scanProgress && !netProgress && activeLanes > 0) {
                int ready = buildSrc.waitReadable ? buildSrc.waitReadable(buildSrc.ctx, 1) : 0;
                if (ready < 0)
                    return SetError(errPhase, "build local wait");
                if (ready == 0) {
                    if (!buildPump.PumpStep(1, &netProgress))
                        return SetError(errPhase, "build pump wait");
                }
            }
        }
        if (buildSrc.onAllLanesEof && !buildSrc.onAllLanesEof(buildSrc.ctx))
            return SetError(errPhase, "build local detach");
        if (!buildPump.FinishAll() || !buildPump.Ledger().AllComplete())
            return SetError(errPhase, "build exchange finish");

        buildStats = buildPump.GetStats();
        buildRemoteScannedEos = buildPump.Ledger().TotalRemoteScanned();
        localBuildEosDone = buildPump.Ledger().CompletedCells();
    }

    const uint64_t localBuildInserted = buildTables.TotalInserted();

    /* ---------------- Phase 2: Probe Exchange / Local Probe ---------------- */
    uint64_t localProbeScanned = 0;
    uint64_t localProbeNullDropped = 0;
    uint64_t probeRemoteScannedEos = 0;
    uint32_t localProbeEosDone = 0;
    Exch::Stats probeStats = {};

    struct MatchEmitCtx {
        MatchedPairStore* store;
        const uint8_t* probeData;
        uint16_t probeLen;
        const char** errPhase;
    };
    auto onBuildMatch = [](void* raw, const uint8_t* buildData, uint16_t buildLen) -> bool {
        auto* c = static_cast<MatchEmitCtx*>(raw);
        if (!c->store->Append(c->probeData, c->probeLen, buildData, buildLen))
            return SetError(c->errPhase, "matched pair memory cap exceeded");
        return true;
    };

    if (cfg.policy == Dist::Policy::InnerBroadcastBuild) {
        /* Strictly local probe: zero probe bytes sent over wire. */
        bool laneEof[Exch::MAX_LOCAL_SOURCES] = {};
        uint32_t activeLanes = dop;
        while (activeLanes > 0) {
            if (cancelled())
                return SetError(errPhase, "cancelled during broadcast probe");
            bool scanProgress = false;
            for (uint32_t i = 0; i < dop; ++i) {
                if (laneEof[i])
                    continue;
                for (int burst = 0; burst < 64 && !laneEof[i]; ++burst) {
                    bool eof = false;
                    bool passed = false;
                    Exch::RawTupleRef row{};
                    const int rc = probeSrc.pollRow(probeSrc.ctx, i, &eof, &passed, &row);
                    if (rc < 0)
                        return SetError(errPhase, "broadcast probe scan");
                    if (rc == 0)
                        break;
                    scanProgress = true;
                    if (eof) {
                        laneEof[i] = true;
                        --activeLanes;
                        break;
                    }
                    if (localProbeScanned >= cfg.probeGrant.upperRows)
                        return SetError(errPhase, "probe upperRows exceeded");
                    ++localProbeScanned;
                    if (!passed)
                        continue;
                    Dist::Targets targets = 0;
                    if (!router.Route(Dist::Input::Probe, localSrcBase + i, row.key, row.isNull, targets))
                        return SetError(errPhase, "broadcast probe route");
                    if (row.isNull) {
                        if (targets != 0)
                            return SetError(errPhase, "broadcast probe null target");
                        ++localProbeNullDropped;
                        continue;
                    }
                    if (targets == 0 || (targets & ~localMask) != 0 || PopCount32(targets) != 1)
                        return SetError(errPhase, "broadcast probe non-local target");
                    MatchEmitCtx mctx = {outMatched, row.data, row.len, errPhase};
                    if (!buildTables.Probe(FirstBit32(targets), row.key, onBuildMatch, &mctx))
                        return false;
                }
            }
            if (!scanProgress && activeLanes > 0 && probeSrc.waitReadable) {
                if (probeSrc.waitReadable(probeSrc.ctx, 1) < 0)
                    return SetError(errPhase, "broadcast probe wait");
            }
        }
        if (probeSrc.onAllLanesEof && !probeSrc.onAllLanesEof(probeSrc.ctx))
            return SetError(errPhase, "broadcast probe detach");
    } else {
        /* Policy::InnerRepartition: full-duplex Probe exchange. */
        Exch::DuplexPump probePump;
        struct ProbeCtx {
            const JoinNodeConfig* cfg;
            const JoinWireIO* wire;
            PartitionBuildTables* tables;
            MatchedPairStore* store;
            FrameQueue* probeStash;
            FrameQueue* gatherStash;
            const char** errPhase;
        } pctx = {&cfg, &wire, &buildTables, outMatched, &probeStash, &gatherStash, errPhase};

        Exch::Transport pt{};
        pt.ctx = &pctx;
        pt.sendExt = [](void* raw, uint8_t extOp, const void* body, uint32_t size, bool more) -> bool {
            auto* c = static_cast<ProbeCtx*>(raw);
            return c->wire->sendExt(c->wire->ctx, extOp, body, size, more);
        };
        pt.isCancelled = [](void* raw) -> bool {
            auto* c = static_cast<ProbeCtx*>(raw);
            return c->wire->isCancelled && c->wire->isCancelled(c->wire->ctx);
        };
        pt.tryRecvAny = [](void* raw, uint8_t* ver, uint8_t* op, void* buf, uint32_t cap,
            uint32_t* size, uint32_t waitMs) -> int {
            auto* c = static_cast<ProbeCtx*>(raw);
            if (!c->probeStash->Empty()) {
                if (!c->probeStash->Pop(ver, op, buf, cap, size)) {
                    SetError(c->errPhase, "probe stash pop");
                    return -1;
                }
                return 1;
            }
            return c->wire->tryRecvAny(c->wire->ctx, ver, op, buf, cap, size, waitMs);
        };

        Exch::Consumer pc{};
        pc.ctx = &pctx;
        pc.onPartial = nullptr;
        pc.onRawTuple = [](void* raw, uint8_t, uint32_t targetLane, const Exch::RawTupleRef& row) -> bool {
            auto* c = static_cast<ProbeCtx*>(raw);
            MatchEmitCtx mctx = {c->store, row.data, row.len, c->errPhase};
            auto matchCb = [](void* mr, const uint8_t* bd, uint16_t bl) -> bool {
                auto* mc = static_cast<MatchEmitCtx*>(mr);
                if (!mc->store->Append(mc->probeData, mc->probeLen, bd, bl))
                    return SetError(mc->errPhase, "matched pair memory cap exceeded");
                return true;
            };
            return c->tables->Probe(targetLane, row.key, matchCb, &mctx);
        };
        pc.onV1Frame = [](void* raw, uint8_t ver, uint8_t op, const uint8_t* body, uint32_t size,
            bool allIncomingEosDone) -> bool {
            auto* c = static_cast<ProbeCtx*>(raw);
            if (ver != Wire::TRIAL_VERSION)
                return SetError(c->errPhase, "unexpected wire version during probe");
            if (op == Wire::CANCEL) {
                if (c->wire->onPeerCancel)
                    c->wire->onPeerCancel(c->wire->ctx, body, size);
                return SetError(c->errPhase, "cancelled by peer");
            }
            if (op == Wire::FAILURE) {
                if (c->wire->onPeerFailure)
                    c->wire->onPeerFailure(c->wire->ctx, body, size);
                return SetError(c->errPhase, "peer failed");
            }
            if (c->cfg->isQc && allIncomingEosDone && (op == Wire::DATA || op == Wire::EOS)) {
                if (!c->gatherStash->Push(ver, op, body, size))
                    return SetError(c->errPhase, "gather stash overflow");
                return true;
            }
            return SetError(c->errPhase, "unexpected v1 frame during probe");
        };

        Exch::Config pcfg{};
        pcfg.policy = Dist::Policy::InnerRepartition;
        pcfg.input = Dist::Input::Probe;
        pcfg.dataFlags = Exch::FLAG_RAW_TUPLE;
        pcfg.dop = dop;
        pcfg.localSlot = cfg.localSlot;
        pcfg.isQc = cfg.isQc;
        pcfg.windowBytes = cfg.windowBytes;
        pcfg.frameLimit = cfg.frameLimit;
        if (!probePump.Init(pcfg, router, pt, pc))
            return SetError(errPhase, "probe pump init");

        bool laneEof[Exch::MAX_LOCAL_SOURCES] = {};
        uint64_t laneScanned[Exch::MAX_LOCAL_SOURCES] = {};
        uint32_t activeLanes = dop;
        while (activeLanes > 0) {
            if (cancelled())
                return SetError(errPhase, "cancelled during probe");
            bool scanProgress = false;
            for (uint32_t i = 0; i < dop; ++i) {
                if (laneEof[i])
                    continue;
                for (int burst = 0; burst < 64 && !laneEof[i]; ++burst) {
                    bool eof = false;
                    bool passed = false;
                    Exch::RawTupleRef row{};
                    const int rc = probeSrc.pollRow(probeSrc.ctx, i, &eof, &passed, &row);
                    if (rc < 0)
                        return SetError(errPhase, "probe local scan");
                    if (rc == 0)
                        break;
                    scanProgress = true;
                    if (eof) {
                        laneEof[i] = true;
                        if (!probePump.FinishLocalSource(i, laneScanned[i]))
                            return SetError(errPhase, "probe local EOS");
                        --activeLanes;
                        break;
                    }
                    if (localProbeScanned >= cfg.probeGrant.upperRows)
                        return SetError(errPhase, "probe upperRows exceeded");
                    ++laneScanned[i];
                    ++localProbeScanned;
                    if (!passed)
                        continue;
                    if (row.isNull) {
                        ++localProbeNullDropped;
                        Exch::RawTupleRef nullRow{0, true, 0, nullptr};
                        if (!probePump.PushRawTuple(i, nullRow))
                            return SetError(errPhase, "probe null drop");
                    } else {
                        if (Exch::XCHG_DATA_HDR + Exch::RAW_ROW_HDR + row.len > maxBody)
                            return SetError(errPhase, "probe tuple exceeds frame limit");
                        if (!probePump.PushRawTuple(i, row))
                            return SetError(errPhase, "probe exchange push");
                    }
                }
            }
            bool netProgress = false;
            if (!probePump.PumpStep(0, &netProgress))
                return SetError(errPhase, "probe pump step");
            if (!scanProgress && !netProgress && activeLanes > 0) {
                int ready = probeSrc.waitReadable ? probeSrc.waitReadable(probeSrc.ctx, 1) : 0;
                if (ready < 0)
                    return SetError(errPhase, "probe local wait");
                if (ready == 0) {
                    if (!probePump.PumpStep(1, &netProgress))
                        return SetError(errPhase, "probe pump wait");
                }
            }
        }
        if (probeSrc.onAllLanesEof && !probeSrc.onAllLanesEof(probeSrc.ctx))
            return SetError(errPhase, "probe local detach");
        if (!probePump.FinishAll() || !probePump.Ledger().AllComplete())
            return SetError(errPhase, "probe exchange finish");

        probeStats = probePump.GetStats();
        probeRemoteScannedEos = probePump.Ledger().TotalRemoteScanned();
        localProbeEosDone = probePump.Ledger().CompletedCells();
    }

    if (!probeStash.Empty())
        return SetError(errPhase, "unconsumed probe stash");
    buildTables.Destroy();

    /* ---------------- Phase 3: Matched Pair Gather -> QC ---------------- */
    Wire::Flow flow{};
    if (!flow.Accept(cfg.windowBytes, cfg.frameLimit, cfg.windowBytes, cfg.frameLimit))
        return SetError(errPhase, "gather flow init");
    const uint32_t payloadCap = flow.FrameLimit() - Wire::HEADER;
    ByteGuard frameGuard(static_cast<uint8_t*>(malloc(payloadCap)));
    ByteGuard ctrlGuard(static_cast<uint8_t*>(malloc(Wire::FAILURE_MAX)));
    if (!frameGuard.ptr || !ctrlGuard.ptr)
        return SetError(errPhase, "gather buffer allocation");
    uint8_t* frameBuf = frameGuard.ptr;
    uint8_t* ctrlBuf = ctrlGuard.ptr;

    auto recvV1 = [&](uint8_t* outOp, uint8_t* buf, uint32_t cap, uint32_t* outLen, bool useStash) -> bool {
        if (useStash && !gatherStash.Empty()) {
            uint8_t ver = 0;
            if (!gatherStash.Pop(&ver, outOp, buf, cap, outLen) || ver != Wire::TRIAL_VERSION)
                return SetError(errPhase, "gather stash pop");
            return true;
        }
        for (;;) {
            if (cancelled())
                return SetError(errPhase, "cancelled during gather");
            uint8_t ver = 0;
            const int rc = wire.tryRecvAny(wire.ctx, &ver, outOp, buf, cap, outLen, 10);
            if (rc < 0)
                return SetError(errPhase, "gather receive error");
            if (rc == 0)
                continue;
            if (ver != Wire::TRIAL_VERSION)
                return SetError(errPhase, "unexpected extended frame during gather");
            if (*outOp == Wire::CANCEL || *outOp == Wire::FAILURE)
                return handleTerminalV1(*outOp, buf, *outLen);
            return true;
        }
    };

    if (!cfg.isQc) {
        auto waitCredit = [&]() -> bool {
            uint8_t op = 0;
            uint32_t len = 0;
            if (!recvV1(&op, ctrlBuf, Wire::FAILURE_MAX, &len, false))
                return false;
            if (op != Wire::CREDIT || len != 8 || !flow.Credit(Wire::Get(ctrlBuf, 8)))
                return SetError(errPhase, "gather credit");
            return true;
        };

        auto flushBatch = [&](uint32_t batchPairs, uint32_t batchPayload, bool hasMore) -> bool {
            EncodeJoinDataHeader(frameBuf, batchPairs, batchPayload);
            const uint32_t bodyLen = JOIN_DATA_HDR_BYTES + batchPayload;
            const uint32_t wireLen = Wire::HEADER + bodyLen;
            while (!flow.Available(wireLen)) {
                if (!waitCredit())
                    return false;
            }
            if (!flow.Add(wireLen, batchPairs))
                return SetError(errPhase, "gather send accounting");
            const bool more = hasMore && flow.Available(flow.FrameLimit());
            if (!wire.sendV1(wire.ctx, Wire::DATA, frameBuf, bodyLen, more))
                return SetError(errPhase, "gather send DATA");
            return true;
        };

        MatchedPairStore::Cursor cur = outMatched->Begin();
        const uint8_t* pData = nullptr;
        const uint8_t* bData = nullptr;
        uint16_t pLen = 0;
        uint16_t bLen = 0;
        uint32_t batchPairs = 0;
        uint32_t batchPayload = 0;
        while (outMatched->Next(&cur, &pData, &pLen, &bData, &bLen)) {
            const uint32_t recLen = 4U + static_cast<uint32_t>(pLen) + static_cast<uint32_t>(bLen);
            if (JOIN_DATA_HDR_BYTES + recLen > payloadCap)
                return SetError(errPhase, "matched pair exceeds frame limit");
            if (batchPairs > 0 && JOIN_DATA_HDR_BYTES + batchPayload + recLen > payloadCap) {
                if (!flushBatch(batchPairs, batchPayload, true))
                    return false;
                batchPairs = 0;
                batchPayload = 0;
            }
            uint8_t* dst = frameBuf + JOIN_DATA_HDR_BYTES + batchPayload;
            Wire::Put(dst, pLen, 2);
            Wire::Put(dst + 2, bLen, 2);
            if (pLen > 0)
                memcpy(dst + 4, pData, pLen);
            if (bLen > 0)
                memcpy(dst + 4 + pLen, bData, bLen);
            batchPayload += recLen;
            ++batchPairs;
        }
        if (batchPairs > 0) {
            if (!flushBatch(batchPairs, batchPayload, true))
                return false;
        }

        /* Final summary DATA frame (always >= 12 bytes, exactly 60 bytes). */
        JoinSummary sum{};
        sum.remoteBuildScanned = localBuildScanned;
        sum.remoteBuildNonNull = localBuildNonNull;
        sum.remoteBuildInserted = localBuildInserted;
        sum.remoteBuildNullDropped = localBuildNullDropped;
        sum.remoteProbeNullDropped = localProbeNullDropped;
        sum.remoteMatchedPairs = outMatched->PairCount();
        sum.remoteBuildEosDone = localBuildEosDone;
        sum.remoteProbeEosDone = localProbeEosDone;
        EncodeJoinSummary(frameBuf, sum);
        const uint32_t sumWireLen = Wire::HEADER + JOIN_SUMMARY_BYTES;
        while (!flow.Available(sumWireLen)) {
            if (!waitCredit())
                return false;
        }
        if (!flow.Add(sumWireLen, 1))
            return SetError(errPhase, "gather summary accounting");
        if (!wire.sendV1(wire.ctx, Wire::DATA, frameBuf, JOIN_SUMMARY_BYTES, false))
            return SetError(errPhase, "gather send summary");

        const uint32_t eosLen = flow.Finish(frameBuf, dop, (1U << dop) - 1);
        if (eosLen == 0 || !wire.sendV1(wire.ctx, Wire::EOS, frameBuf, eosLen, false))
            return SetError(errPhase, "gather send EOS");

        while (flow.consumed != flow.bytes) {
            if (!waitCredit())
                return false;
        }

        uint8_t closeOp = 0;
        uint32_t closeLen = 0;
        if (!recvV1(&closeOp, ctrlBuf, Wire::FAILURE_MAX, &closeLen, false) ||
            closeOp != Wire::CLOSE_REQUEST || closeLen != 8 ||
            Wire::Get(ctrlBuf, 8) != cfg.probeGrant.nonce)
            return SetError(errPhase, "gather close request");

        if (wire.onBeforeClosed)
            wire.onBeforeClosed(wire.ctx);

        Wire::EncodeClosed(frameBuf, cfg.probeGrant.nonce, 0, localProbeScanned);
        if (!wire.sendV1(wire.ctx, Wire::CLOSED, frameBuf, Wire::CLOSED_BYTES, false))
            return SetError(errPhase, "gather send CLOSED");

        if (outMetrics) {
            *outMetrics = {};
            outMetrics->policy = cfg.policy;
            outMetrics->readGeneration = cfg.probeGrant.root.generation;
            outMetrics->dop = dop;
            outMetrics->probeLocalRows = localProbeScanned;
            outMetrics->buildLocalRows = localBuildScanned;
            outMetrics->buildNonNullTotal = localBuildNonNull;
            outMetrics->buildInsertedTotal = localBuildInserted;
            outMetrics->probeNullDropped = localProbeNullDropped;
            outMetrics->buildNullDropped = localBuildNullDropped;
            outMetrics->matchedRows = outMatched->PairCount();
            outMetrics->probeRemoteBytes = probeStats.sentBytes + probeStats.recvBytes;
            outMetrics->xchgSentBatches = buildStats.sentBatches + probeStats.sentBatches;
            outMetrics->xchgSentBytes = buildStats.sentBytes + probeStats.sentBytes;
            outMetrics->xchgRecvBatches = buildStats.recvBatches + probeStats.recvBatches;
            outMetrics->xchgRecvBytes = buildStats.recvBytes + probeStats.recvBytes;
            outMetrics->buildEosDone = localBuildEosDone;
            outMetrics->buildEosTotal = 3 * dop * dop;
            outMetrics->probeEosDone = localProbeEosDone;
            outMetrics->probeEosTotal = (cfg.policy == Dist::Policy::InnerRepartition) ? 3 * dop * dop : 0;
        }
        return true;
    }

    /* QC Phase 3: Gather matched pairs + summary + EOS + CLOSE + invariants. */
    auto returnCredit = [&](bool tail) -> bool {
        if (flow.ReturnCredit(tail)) {
            uint8_t body[8];
            Wire::Put(body, flow.bytes, 8);
            if (!wire.sendV1(wire.ctx, Wire::CREDIT, body, sizeof(body), false))
                return SetError(errPhase, "gather return credit");
            flow.consumed = flow.bytes;
        }
        return true;
    };

    bool sawSummary = false;
    JoinSummary summary{};
    uint64_t remoteMatchedRecv = 0;

    for (;;) {
        uint8_t op = 0;
        uint32_t len = 0;
        if (!recvV1(&op, frameBuf, payloadCap, &len, true))
            return false;
        if (op == Wire::EOS) {
            if (!sawSummary || !gatherStash.Empty() ||
                !flow.Verify(frameBuf, len, cfg.probeGrant.remote) ||
                remoteMatchedRecv != summary.remoteMatchedPairs ||
                flow.rows != summary.remoteMatchedPairs + 1)
                return SetError(errPhase, "gather EOS verification");
            if (!returnCredit(true))
                return false;
            break;
        }
        if (op != Wire::DATA || len < JOIN_DATA_HDR_BYTES || Wire::HEADER + len > flow.FrameLimit())
            return SetError(errPhase, "gather DATA frame");
        const uint32_t magic = static_cast<uint32_t>(Wire::Get(frameBuf, 4));
        if (magic == JOIN_DATA_MAGIC) {
            if (sawSummary)
                return SetError(errPhase, "DATA after summary");
            uint32_t pairCount = 0;
            uint32_t payloadBytes = 0;
            if (!DecodeJoinDataHeader(frameBuf, len, &pairCount, &payloadBytes) ||
                !flow.Add(Wire::HEADER + len, pairCount))
                return SetError(errPhase, "gather DATA header");
            uint32_t off = JOIN_DATA_HDR_BYTES;
            for (uint32_t i = 0; i < pairCount; ++i) {
                if (off + 4 > len)
                    return SetError(errPhase, "gather truncated pair header");
                const uint16_t pLen = static_cast<uint16_t>(Wire::Get(frameBuf + off, 2));
                const uint16_t bLen = static_cast<uint16_t>(Wire::Get(frameBuf + off + 2, 2));
                off += 4;
                if (static_cast<uint64_t>(off) + pLen + bLen > len)
                    return SetError(errPhase, "gather truncated pair body");
                const uint8_t* pPtr = pLen ? (frameBuf + off) : nullptr;
                off += pLen;
                const uint8_t* bPtr = bLen ? (frameBuf + off) : nullptr;
                off += bLen;
                if (!outMatched->Append(pPtr, pLen, bPtr, bLen))
                    return SetError(errPhase, "QC matched store cap exceeded");
            }
            if (off != len)
                return SetError(errPhase, "gather trailing pair bytes");
            remoteMatchedRecv += pairCount;
        } else if (magic == JOIN_SUMMARY_MAGIC) {
            if (sawSummary || !DecodeJoinSummary(frameBuf, len, &summary) ||
                !flow.Add(Wire::HEADER + len, 1))
                return SetError(errPhase, "gather summary frame");
            sawSummary = true;
        } else {
            return SetError(errPhase, "unknown gather DATA magic");
        }
        if (!returnCredit(false))
            return false;
    }

    uint8_t closeReq[8];
    Wire::Put(closeReq, cfg.probeGrant.nonce, 8);
    if (!wire.sendV1(wire.ctx, Wire::CLOSE_REQUEST, closeReq, sizeof(closeReq), false))
        return SetError(errPhase, "gather send CLOSE_REQUEST");

    uint8_t closedOp = 0;
    uint32_t closedLen = 0;
    if (!recvV1(&closedOp, ctrlBuf, Wire::FAILURE_MAX, &closedLen, false) ||
        closedOp != Wire::CLOSED ||
        !Wire::ValidClosed(ctrlBuf, closedLen, cfg.probeGrant.nonce, 0))
        return SetError(errPhase, "gather CLOSED receipt");
    const uint64_t remoteProbeScanned = Wire::Get(ctrlBuf + 9, 8);

    /* Final cluster-wide coverage, EOS, credit, and replication invariants. */
    if (flow.consumed != flow.bytes)
        return SetError(errPhase, "outstanding gather credit");
    if (!Local::ScanComplete(cfg.probeGrant, localProbeScanned, remoteProbeScanned))
        return SetError(errPhase, "probe scan coverage");
    if (!Local::ScanComplete(cfg.buildGrant, localBuildScanned, summary.remoteBuildScanned) ||
        summary.remoteBuildScanned != buildRemoteScannedEos)
        return SetError(errPhase, "build scan coverage");
    const uint32_t expectedNodeEos = 3 * dop * dop;
    const uint32_t fullClusterEos = (2 * dop) * (2 * dop);
    if (localBuildEosDone != expectedNodeEos || summary.remoteBuildEosDone != expectedNodeEos)
        return SetError(errPhase, "build EOS completeness");
    if (cfg.policy == Dist::Policy::InnerRepartition) {
        if (remoteProbeScanned != probeRemoteScannedEos ||
            localProbeEosDone != expectedNodeEos || summary.remoteProbeEosDone != expectedNodeEos)
            return SetError(errPhase, "probe EOS completeness");
    } else {
        if (summary.remoteProbeEosDone != 0 || probeStats.sentBytes != 0 || probeStats.recvBytes != 0)
            return SetError(errPhase, "broadcast probe remote traffic invariant");
    }

    const uint64_t buildNonNullTotal = localBuildNonNull + summary.remoteBuildNonNull;
    const uint64_t buildInsertedTotal = localBuildInserted + summary.remoteBuildInserted;
    if (cfg.policy == Dist::Policy::InnerBroadcastBuild) {
        if (localBuildInserted != buildNonNullTotal * dop ||
            summary.remoteBuildInserted != buildNonNullTotal * dop ||
            buildInsertedTotal != buildNonNullTotal * 2 * dop)
            return SetError(errPhase, "broadcast build replication invariant");
    } else {
        if (buildInsertedTotal != buildNonNullTotal)
            return SetError(errPhase, "repartition build insertion invariant");
    }

    if (outMetrics) {
        *outMetrics = {};
        outMetrics->policy = cfg.policy;
        outMetrics->readGeneration = cfg.probeGrant.root.generation;
        outMetrics->dop = dop;
        outMetrics->probeLocalRows = localProbeScanned;
        outMetrics->probeRemoteRows = remoteProbeScanned;
        outMetrics->buildLocalRows = localBuildScanned;
        outMetrics->buildRemoteRows = summary.remoteBuildScanned;
        outMetrics->buildNonNullTotal = buildNonNullTotal;
        outMetrics->buildInsertedTotal = buildInsertedTotal;
        outMetrics->probeNullDropped = localProbeNullDropped + summary.remoteProbeNullDropped;
        outMetrics->buildNullDropped = localBuildNullDropped + summary.remoteBuildNullDropped;
        outMetrics->matchedRows = outMatched->PairCount();
        outMetrics->probeRemoteBytes = probeStats.sentBytes + probeStats.recvBytes;
        outMetrics->xchgSentBatches = buildStats.sentBatches + probeStats.sentBatches;
        outMetrics->xchgSentBytes = buildStats.sentBytes + probeStats.sentBytes;
        outMetrics->xchgRecvBatches = buildStats.recvBatches + probeStats.recvBatches;
        outMetrics->xchgRecvBytes = buildStats.recvBytes + probeStats.recvBytes;
        outMetrics->buildEosDone = fullClusterEos;
        outMetrics->buildEosTotal = fullClusterEos;
        outMetrics->probeEosDone = (cfg.policy == Dist::Policy::InnerRepartition) ? fullClusterEos : 0;
        outMetrics->probeEosTotal = (cfg.policy == Dist::Policy::InnerRepartition) ? fullClusterEos : 0;
    }
    return true;
}

} // namespace DstorePxJoin

/* =========================================================================
 * Live openGauss SQL Admission, Same-Root Acquisition, Executor & Remote
 * ========================================================================= */
namespace {
namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
namespace Exch = DstorePxExchange;
namespace Dist = DstorePxDistribution;
namespace Local = DstorePx;
namespace Row = OgDstore;
namespace Join = DstorePxJoin;

constexpr uint32 PX_JOIN_TIMEOUT = 30000;
constexpr uint32 GRANT_BYTES = 16 + 8 * Local::TOKEN_WORDS;
constexpr uint32 FRAME = Wire::BLOCK_LIMIT - Wire::HEADER;
constexpr uint32 MAX_PREPARE_PLANS_BYTES = 2048U - 4U - Join::JOIN_PREPARE_FIXED_BYTES;

enum ColumnType : uint8_t {
    PX_I2 = 1, PX_I4, PX_I8, PX_BOOL, PX_F4, PX_F8, PX_INLINE
};
constexpr uint8_t PARAM_INT = 1;
constexpr uint8_t PARAM_BOOL = 2;

struct JoinSockets {
    bool active;
    DstorePxLocal::Sockets probe;
    DstorePxLocal::Sockets build;

    bool Begin()
    {
        if (active)
            return false;
        probe.active = false;
        build.active = false;
        if (!probe.Begin() || !build.Begin()) {
            probe.CloseAll();
            build.CloseAll();
            return false;
        }
        active = true;
        return true;
    }

    void CloseAll()
    {
        if (!active)
            return;
        /* Release BIND_RELATION (build) before ACQUIRE (probe). */
        build.CloseAll();
        probe.CloseAll();
        active = false;
    }
};

static THR_LOCAL JoinSockets g_joinSockets = {};

static void JoinBackendExit(int, Datum)
{
    g_joinSockets.CloseAll();
}

static void JoinSessionExit(XactEvent event, void*)
{
    if (event == XACT_EVENT_ABORT && t_thrd.proc_cxt.sess_exit_inprogress)
        JoinBackendExit(0, 0);
}

static JoinSockets* BeginJoinSockets()
{
    static THR_LOCAL bool registered = false;
    if (!registered) {
        on_shmem_exit(JoinBackendExit, 0);
        registered = true;
    }
    if (IS_THREAD_POOL_WORKER)
        RegisterXactCallback(JoinSessionExit, nullptr);
    if (!g_joinSockets.Begin()) {
        if (IS_THREAD_POOL_WORKER)
            UnregisterXactCallback(JoinSessionExit, nullptr);
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX join local sockets already in use")));
    }
    return &g_joinSockets;
}

static void EndJoinSockets(JoinSockets*& sockets)
{
    if (!sockets)
        return;
    Assert(sockets == &g_joinSockets);
    sockets->CloseAll();
    sockets = nullptr;
    if (IS_THREAD_POOL_WORKER)
        UnregisterXactCallback(JoinSessionExit, nullptr);
}

static void JoinRequire(bool ok, const char* phase)
{
    if (!ok)
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("DStore PX join rejected %s", phase)));
}

static uint32 JoinLimitBytes(const char* name)
{
    const config_generic* opt = find_option(name, false, ERROR);
    JoinRequire(opt && opt->vartype == PGC_INT, "flow configuration");
    return static_cast<uint32>(*(reinterpret_cast<const config_int*>(opt)->variable)) * 1024U;
}

static bool JoinExtModeEnabled()
{
    const char* val = GetConfigOption("dstore_px_ext_mode", true, false);
    return val != nullptr && strcmp(val, "on") == 0;
}

static int JoinPolicyGuc()
{
    const config_generic* opt = find_option("dstore_px_join_policy", false, ERROR);
    if (!opt || opt->vartype != PGC_ENUM)
        return 0;
    return *(reinterpret_cast<const config_enum*>(opt)->variable);
}

static uint64 JoinBroadcastMaxRows()
{
    const config_generic* opt = find_option("dstore_px_broadcast_max_rows", false, ERROR);
    if (!opt || opt->vartype != PGC_INT)
        return 4096;
    const int v = *(reinterpret_cast<const config_int*>(opt)->variable);
    return v > 0 ? static_cast<uint64>(v) : 0ULL;
}

static bool JoinSessionEligible(int* outDop, int* outMode, const char** outReason)
{
    if (outDop)
        *outDop = 0;
    if (outMode)
        *outMode = DSTORE_PX_OFF;
    if (outReason)
        *outReason = "LOCAL (disabled)";
    if (!JoinExtModeEnabled())
        return false;
    const config_generic* modeOpt = find_option("dstore_px_mode", false, ERROR);
    if (!modeOpt || modeOpt->vartype != PGC_ENUM)
        return false;
    const int mode = *(reinterpret_cast<const config_enum*>(modeOpt)->variable);
    if (outMode)
        *outMode = mode;
    if (mode != DSTORE_PX_AUTO && mode != DSTORE_PX_FORCE) {
        if (outReason)
            *outReason = (mode == DSTORE_PX_SMP) ? "LOCAL (join requires cross-instance mode)" : "LOCAL (disabled)";
        return false;
    }
    if (PxCommSlot() < 0 || !superuser() || GetSessionUserId() != GetUserId()) {
        if (outReason)
            *outReason = "LOCAL (context)";
        return false;
    }
    if (IsTransactionBlock() || GetCurrentTransactionNestLevel() != 1 ||
        u_sess->utils_cxt.XactIsoLevel != XACT_READ_COMMITTED) {
        if (outReason)
            *outReason = "LOCAL (transaction)";
        return false;
    }
    const config_generic* dopOpt = find_option("dstore_px_dop", false, ERROR);
    if (!dopOpt || dopOpt->vartype != PGC_INT) {
        if (outReason)
            *outReason = "LOCAL (invalid DOP)";
        return false;
    }
    const int dop = *(reinterpret_cast<const config_int*>(dopOpt)->variable);
    if (dop != 1 && dop != 2 && dop != 4 && dop != 8) {
        if (outReason)
            *outReason = "LOCAL (invalid DOP)";
        return false;
    }
    if (outDop)
        *outDop = dop;
    if (outReason)
        *outReason = "PX Join (eligible)";
    return true;
}

template<class Visit>
static void VisitToken(Local::Token& t, Visit word)
{
    word(t.version); word(t.execution); word(t.nonce); word(t.memberEpoch); word(t.owner); word(t.slot);
    word(t.schema.db); word(t.schema.rel); word(t.schema.columns);
    for (auto& attr : t.schema.attrs)
        word(attr);
    for (auto& digest : t.schema.digest)
        word(digest);
    word(t.root.system); word(t.root.epoch); word(t.root.generation); word(t.root.lastA); word(t.root.lastB);
    word(t.root.records); word(t.root.previous); word(t.root.pages); word(t.root.directoryCrc);
    word(t.local); word(t.remote); word(t.upperRows);
    for (auto& cut : t.cuts)
        word(cut);
}

static void EncodeMapping(uint8* out8, const Dist::Mapping& m)
{
    Wire::Put(out8, m.version, 4);
    out8[4] = static_cast<uint8>(m.policy);
    out8[5] = m.dop;
    out8[6] = m.firstAttr;
    out8[7] = m.buildAttr;
}

static bool DecodeMapping(const uint8* in, uint32 len, Dist::Mapping* out)
{
    if (!in || !out || len < 8)
        return false;
    out->version = static_cast<uint32>(Wire::Get(in, 4));
    out->policy = static_cast<Dist::Policy>(in[4]);
    out->dop = in[5];
    out->firstAttr = in[6];
    out->buildAttr = in[7];
    return true;
}

static void JoinTransfer(int fd, void* buffer, uint32 bytes, bool writing)
{
    char* ptr = static_cast<char*>(buffer);
    while (bytes > 0) {
        CHECK_FOR_INTERRUPTS();
        ssize_t n = writing ? send(fd, ptr, bytes, MSG_NOSIGNAL) : recv(fd, ptr, bytes, 0);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
                errmsg("DStore PX join local worker %s failed", writing ? "write" : "read")));
        ptr += n;
        bytes -= static_cast<uint32>(n);
    }
}

static void JoinExpectReply(int fd, uint32 bytes = 0)
{
    Row::RowReply reply{};
    JoinTransfer(fd, &reply, sizeof(reply), false);
    JoinRequire(!reply.code && !reply.tid && reply.bytes == bytes, "worker acknowledgment");
}

static void ConnectWorkerSocket(int& fd, uint32 timeoutMs)
{
    sockaddr_un address = {};
    address.sun_family = AF_UNIX;
    int rc = snprintf_s(address.sun_path, sizeof(address.sun_path), sizeof(address.sun_path) - 1,
        "%s/%s", t_thrd.proc_cxt.DataDir, Row::SOCKET_NAME);
    securec_check_ss(rc, "", "");
    JoinRequire(fd < 0, "local socket ownership");
    fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    struct ucred peer = {};
    socklen_t len = sizeof(peer);
    timeval timeout = {static_cast<time_t>(timeoutMs / 1000), static_cast<suseconds_t>((timeoutMs % 1000) * 1000)};
    JoinRequire(fd >= 0 &&
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0 &&
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
        connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0 &&
        getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) == 0 && len == sizeof(peer) &&
        peer.uid == geteuid(),
        "local worker connection");
    Row::Request hello = {GetSystemIdentifier(), Row::ROW_MAGIC, static_cast<Row::Operation>(Row::OPEN), {}, 1};
    JoinTransfer(fd, &hello, sizeof(hello), true);
    JoinExpectReply(fd);
}

static void OpenJoinLane(int& fd, Local::Token& grant, uint32 op, uint32 lane)
{
    ConnectWorkerSocket(fd, op == Local::CONFIRM_REMOTE_CLOSE ? 150U : PX_JOIN_TIMEOUT);
    Local::Request q = {Local::VERSION, op, lane, 0, grant};
    Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
    JoinTransfer(fd, &cmd, sizeof(cmd), true);
    JoinTransfer(fd, &q, sizeof(q), true);
    if (op == Local::ACQUIRE) {
        JoinExpectReply(fd, sizeof(grant));
        JoinTransfer(fd, &grant, sizeof(grant), false);
    }
}

static void OpenBindRelation(int& fd, const Local::Token& baseGrant, Local::Token& targetReq)
{
    ConnectWorkerSocket(fd, PX_JOIN_TIMEOUT);
    Local::Request q = {Local::VERSION, Local::BIND_RELATION, 0, 0, baseGrant};
    Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
    JoinTransfer(fd, &cmd, sizeof(cmd), true);
    JoinTransfer(fd, &q, sizeof(q), true);
    JoinTransfer(fd, &targetReq, sizeof(targetReq), true);
    JoinExpectReply(fd, sizeof(targetReq));
    JoinTransfer(fd, &targetReq, sizeof(targetReq), false);
}

static void EndJoinOwner(int& fd, uint32 command)
{
    if (fd < 0)
        return;
    JoinTransfer(fd, &command, sizeof(command), true);
    JoinExpectReply(fd);
    DstorePxLocal::Sockets::Close(fd);
}

static void AttachLanesBatch(DstorePxLocal::Sockets& socks, const Local::Token& grant, bool qc)
{
    const uint32 dop = static_cast<uint32>(qc ? grant.local : grant.remote);
    const uint32 first = static_cast<uint32>(qc ? 0 : grant.local);
    JoinRequire(dop > 0 && dop <= DstorePxLocal::MAX_LOCAL_LANES, "lane count");
    Local::Token copy = grant;
    for (uint32 i = 0; i < dop; ++i)
        OpenJoinLane(socks.lane[i], copy, Local::ATTACH_BATCH, first + i);
    for (uint32 i = 0; i < dop; ++i)
        JoinExpectReply(socks.lane[i]);
}

/* =========================================================================
 * V3 Schema / F1 Scan Filter Compilation Helpers
 * ========================================================================= */
static uint8_t JoinColumnId(Oid oid)
{
    switch (oid) {
        case INT2OID: return PX_I2;
        case INT4OID: return PX_I4;
        case INT8OID: return PX_I8;
        case BOOLOID: return PX_BOOL;
        case FLOAT4OID: return PX_F4;
        case FLOAT8OID: return PX_F8;
        case VARCHAROID:
        case BPCHAROID:
        case TEXTOID:
        case BYTEAOID: return PX_INLINE;
        default: return 0;
    }
}

static bool PopulateV3Source(Relation rel, DstorePxPlan& p)
{
    if (!rel || !rel->rd_rel || !rel->rd_att || rel->rd_node.spcNode != Row::ROW_SPACE ||
        rel->rd_node.dbNode != u_sess->proc_cxt.MyDatabaseId || !rel->rd_node.relNode ||
        rel->rd_rel->relkind != RELKIND_RELATION || rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        rel->rd_rel->relhasoids || rel->rd_rel->relhassubclass || RelationIsPartitioned(rel) ||
        rel->rd_att->tdhasuids || RelationEnableRowSecurity(rel) || RelationForceRowSecurity(rel) ||
        rel->rd_att->natts <= 0 || static_cast<size_t>(rel->rd_att->natts) > DSTORE_PX_MAX_COLS)
        return false;
    p.dbNode = rel->rd_node.dbNode;
    p.relNode = rel->rd_node.relNode;
    p.colCount = static_cast<uint8_t>(rel->rd_att->natts);
    for (int i = 0; i < p.colCount; ++i) {
        const Form_pg_attribute a = TupleDescAttr(rel->rd_att, i);
        const uint8_t type = JoinColumnId(a->atttypid);
        if (a->attisdropped || a->attnum != i + 1 || !type ||
            (type == PX_I4 && a->attlen != 4) || (type == PX_BOOL && a->attlen != 1))
            return false;
        p.cols[i] = {type, static_cast<uint8_t>(!a->attnotnull)};
    }
    return true;
}

static bool ValidJoinRte(const RangeTblEntry* r)
{
    return r && IsA(r, RangeTblEntry) && r->rtekind == RTE_RELATION && r->relkind == RELKIND_RELATION &&
        r->relid >= FirstNormalObjectId && !r->isResultRel && !r->tablesample && !r->timecapsule &&
        !r->ispartrel && !r->isContainPartition && !r->isContainSubPartition && !r->refSynOid &&
        !r->security_barrier && !r->securityQuals && !r->checkAsUser && !r->subquery && !r->lateral &&
        !r->relhasbucket && !r->isbucket && !r->is_ustore && !r->sublink_pull_up && !r->subquery_pull_up &&
        !r->pulled_from_subquery && (r->requiredPerms & ~ACL_SELECT) == 0;
}

static const Expr* ResolveJoinAliasVar(const Query* q, const Expr* expr)
{
    for (int depth = 0; depth < 4 && expr && IsA(expr, Var); ++depth) {
        const Var* v = reinterpret_cast<const Var*>(expr);
        if (v->varlevelsup != 0 || v->varno < 1 || v->varno > static_cast<Index>(list_length(q->rtable)))
            return nullptr;
        const RangeTblEntry* rte = reinterpret_cast<const RangeTblEntry*>(list_nth(q->rtable, v->varno - 1));
        if (!rte || rte->rtekind != RTE_JOIN)
            return expr;
        if (v->varattno < 1 || v->varattno > list_length(rte->joinaliasvars))
            return nullptr;
        expr = reinterpret_cast<const Expr*>(list_nth(rte->joinaliasvars, v->varattno - 1));
    }
    return expr;
}

static bool FindInt4EquiJoinInExpr(const Query* q, const Node* qual, Index rt1, Index rt2,
    int* att1Out, int* att2Out)
{
    if (!qual)
        return false;
    if (IsA(qual, List)) {
        ListCell* lc = NULL;
        foreach (lc, reinterpret_cast<const List*>(qual)) {
            if (FindInt4EquiJoinInExpr(q, reinterpret_cast<const Node*>(lfirst(lc)), rt1, rt2, att1Out, att2Out))
                return true;
        }
        return false;
    }
    if (IsA(qual, BoolExpr)) {
        const BoolExpr* b = reinterpret_cast<const BoolExpr*>(qual);
        if (b->boolop == AND_EXPR)
            return FindInt4EquiJoinInExpr(q, reinterpret_cast<const Node*>(b->args), rt1, rt2, att1Out, att2Out);
        return false;
    }
    if (IsA(qual, OpExpr)) {
        const OpExpr* op = reinterpret_cast<const OpExpr*>(qual);
        if (op->opno != INT4EQOID || (op->opfuncid != InvalidOid && op->opfuncid != F_INT4EQ) ||
            op->opretset || op->opresulttype != BOOLOID || op->opcollid || op->inputcollid ||
            list_length(op->args) != 2)
            return false;
        const Expr* lhs = ResolveJoinAliasVar(q, reinterpret_cast<const Expr*>(linitial(op->args)));
        const Expr* rhs = ResolveJoinAliasVar(q, reinterpret_cast<const Expr*>(lsecond(op->args)));
        if (!lhs || !rhs || !IsA(lhs, Var) || !IsA(rhs, Var))
            return false;
        const Var* vl = reinterpret_cast<const Var*>(lhs);
        const Var* vr = reinterpret_cast<const Var*>(rhs);
        if (vl->varlevelsup || vr->varlevelsup || vl->varattno <= 0 || vr->varattno <= 0 ||
            vl->vartype != INT4OID || vr->vartype != INT4OID || vl->varcollid || vr->varcollid)
            return false;
        if (vl->varno == rt1 && vr->varno == rt2) {
            *att1Out = vl->varattno;
            *att2Out = vr->varattno;
            return true;
        }
        if (vl->varno == rt2 && vr->varno == rt1) {
            *att1Out = vr->varattno;
            *att2Out = vl->varattno;
            return true;
        }
    }
    return false;
}

static bool BasicJoinChildNode(const Plan* p)
{
    return p && !p->initPlan && !p->extParam && !p->allParam &&
        !p->vec_output && !p->parallel_enabled && !p->hasHashFilter && !p->filterIndexList &&
        !p->ndp_pushdown_condition && !p->ndp_pushdown_optimized && !p->ispwj &&
        !p->isDeltaTable && !p->rightRefState && !p->isinherit;
}

static const Expr* TargetAt(List* list, int slot)
{
    if (slot <= 0 || slot > list_length(list))
        return nullptr;
    const TargetEntry* entry = reinterpret_cast<const TargetEntry*>(list_nth(list, slot - 1));
    return entry && IsA(entry, TargetEntry) && entry->resno == slot ? entry->expr : nullptr;
}

static bool CheckIndexForScan(Oid indexOid, Oid tableOid, const DstorePxPlan& plan, int* outKeyAtt)
{
    HeapTuple tuple = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(indexOid));
    if (!HeapTupleIsValid(tuple))
        return false;
    const Form_pg_index idx = reinterpret_cast<const Form_pg_index>(GETSTRUCT(tuple));
    bool predNull = false, exprNull = false, classNull = false, optNull = false;
    (void)SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indpred, &predNull);
    (void)SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indexprs, &exprNull);
    Datum classes = SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indclass, &classNull);
    Datum opts = SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indoption, &optNull);
    bool ok = idx->indrelid == tableOid && idx->indisvalid && idx->indisready && idx->indnatts == 1 &&
        predNull && exprNull && !classNull && !optNull &&
        reinterpret_cast<oidvector*>(DatumGetPointer(classes))->values[0] == INT4_BTREE_OPS_OID &&
        reinterpret_cast<int2vector*>(DatumGetPointer(opts))->values[0] == 0;
    int att = ok ? idx->indkey.values[0] : 0;
    ok = ok && att > 0 && att <= plan.colCount && plan.cols[att - 1].type == PX_I4;
    if (ok && outKeyAtt)
        *outKeyAtt = att;
    ReleaseSysCache(tuple);
    return ok;
}

struct FilterCompiler {
    DstorePxPlan& p;
    ParamListInfo params;
    Index scanRelid;
    int indexKey;
    bool allowUnresolvedOpFunc;

    bool ColumnIs(int att, uint8_t type) const
    {
        return att > 0 && att <= p.colCount && p.cols[att - 1].type == type;
    }

    bool Emit(DstorePxOp op, int32_t arg = 0)
    {
        if (p.opCount >= DSTORE_PX_MAX_OPS)
            return false;
        p.ops[p.opCount++] = {op, arg};
        return true;
    }

    const DstorePxParam* FindParam(int slot) const
    {
        for (int i = 0; i < p.paramCount; ++i) {
            if (p.params[i].slot == slot)
                return &p.params[i];
        }
        return nullptr;
    }

    bool CompileParam(const Param* param)
    {
        if (param->paramkind != PARAM_EXTERN || param->paramid < 1 || param->paramid > UINT16_MAX ||
            (param->paramtype != INT4OID && param->paramtype != BOOLOID) || param->paramcollid ||
            param->tableOfIndexType || param->recordVarTypOid || param->tableOfIndexTypeList ||
            param->is_pkg_var || param->args || !params || params->numParams < param->paramid ||
            params->paramFetch)
            return false;
        const ParamExternData& value = params->params[param->paramid - 1];
        if (value.ptype != param->paramtype || value.tabInfo)
            return false;
        const bool isInt = value.ptype == INT4OID;
        if (!FindParam(param->paramid)) {
            if (p.paramCount == DSTORE_PX_MAX_PARAMS)
                return false;
            int pos = p.paramCount++;
            while (pos > 0 && p.params[pos - 1].slot > param->paramid) {
                p.params[pos] = p.params[pos - 1];
                --pos;
            }
            p.params[pos] = {static_cast<uint16_t>(param->paramid), isInt ? PARAM_INT : PARAM_BOOL,
                static_cast<uint8_t>(value.isnull),
                value.isnull ? 0 : (isInt ? DatumGetInt32(value.value) : DatumGetBool(value.value))};
        }
        return Emit(isInt ? DstorePxOp::ParamInt : DstorePxOp::ParamBool, param->paramid);
    }

    bool CompileExpr(const Expr* expr, unsigned depth = 0, Oid expected = BOOLOID)
    {
        if (!expr || depth >= DSTORE_PX_MAX_OPS)
            return false;
        if (expected == INT4OID && !IsA(expr, Var) && !IsA(expr, Const) && !IsA(expr, Param))
            return false;
        switch (nodeTag(expr)) {
            case T_Var: {
                const Var* v = reinterpret_cast<const Var*>(expr);
                if (v->varlevelsup || v->varattno <= 0 || v->varcollid ||
                    (expected && v->vartype != expected) ||
                    (v->vartype != INT4OID && v->vartype != BOOLOID))
                    return false;
                int att = v->varattno;
                if (v->varno == INDEX_VAR && indexKey && att == 1)
                    att = indexKey;
                else if (v->varno != scanRelid)
                    return false;
                return ColumnIs(att, JoinColumnId(v->vartype)) && Emit(DstorePxOp::Column, att);
            }
            case T_Const: {
                const Const* c = reinterpret_cast<const Const*>(expr);
                const bool isInt = c->consttype == INT4OID;
                if ((expected && c->consttype != expected) || (c->consttype != BOOLOID && !isInt) ||
                    !c->constbyval || c->ismaxvalue || c->constlen != (isInt ? 4 : 1) || c->constcollid)
                    return false;
                if (c->constisnull)
                    return Emit(isInt ? DstorePxOp::NullInt : DstorePxOp::NullBool);
                return isInt ? Emit(DstorePxOp::Int, DatumGetInt32(c->constvalue))
                             : Emit(DstorePxOp::Bool, DatumGetBool(c->constvalue));
            }
            case T_Param: {
                const Param* param = reinterpret_cast<const Param*>(expr);
                return (!expected || param->paramtype == expected) && CompileParam(param);
            }
            case T_OpExpr: {
                const OpExpr* op = reinterpret_cast<const OpExpr*>(expr);
                if (list_length(op->args) != 2 || op->opretset || op->opresulttype != BOOLOID ||
                    op->opcollid || op->inputcollid)
                    return false;
                struct Cmp { DstorePxOp op; Oid oid; Oid fn; };
                static const Cmp cmps[] = {
                    {DstorePxOp::Eq, INT4EQOID, F_INT4EQ}, {DstorePxOp::Ne, INT4NEOID, F_INT4NE},
                    {DstorePxOp::Lt, INT4LTOID, F_INT4LT}, {DstorePxOp::Le, INT4LEOID, F_INT4LE},
                    {DstorePxOp::Gt, INT4GTOID, F_INT4GT}, {DstorePxOp::Ge, INT4GEOID, F_INT4GE},
                    {DstorePxOp::BoolEq, BooleanEqualOperator, F_BOOLEQ}
                };
                for (const Cmp& c : cmps) {
                    if (c.oid == op->opno &&
                        (c.fn == op->opfuncid || (allowUnresolvedOpFunc && op->opfuncid == InvalidOid))) {
                        const Oid type = (c.op == DstorePxOp::BoolEq) ? BOOLOID : INT4OID;
                        return CompileExpr(reinterpret_cast<const Expr*>(linitial(op->args)), depth + 1, type) &&
                            CompileExpr(reinterpret_cast<const Expr*>(lsecond(op->args)), depth + 1, type) &&
                            Emit(c.op);
                    }
                }
                return false;
            }
            case T_NullTest: {
                const NullTest* n = reinterpret_cast<const NullTest*>(expr);
                return !n->argisrow && (n->nulltesttype == IS_NULL || n->nulltesttype == IS_NOT_NULL) &&
                    CompileExpr(n->arg, depth + 1, InvalidOid) &&
                    Emit(n->nulltesttype == IS_NULL ? DstorePxOp::IsNull : DstorePxOp::IsNotNull);
            }
            case T_BooleanTest: {
                const BooleanTest* b = reinterpret_cast<const BooleanTest*>(expr);
                return (b->booltesttype == IS_UNKNOWN || b->booltesttype == IS_NOT_UNKNOWN) &&
                    CompileExpr(b->arg, depth + 1) &&
                    Emit(b->booltesttype == IS_UNKNOWN ? DstorePxOp::IsNull : DstorePxOp::IsNotNull);
            }
            case T_BoolExpr: {
                const BoolExpr* b = reinterpret_cast<const BoolExpr*>(expr);
                if (b->boolop == NOT_EXPR)
                    return list_length(b->args) == 1 &&
                        CompileExpr(reinterpret_cast<const Expr*>(linitial(b->args)), depth + 1) &&
                        Emit(DstorePxOp::Not);
                if ((b->boolop != AND_EXPR && b->boolop != OR_EXPR) || list_length(b->args) < 2)
                    return false;
                int count = 0;
                ListCell* lc = NULL;
                foreach (lc, b->args) {
                    if (!CompileExpr(reinterpret_cast<const Expr*>(lfirst(lc)), depth + 1) ||
                        (count++ && !Emit(b->boolop == AND_EXPR ? DstorePxOp::And : DstorePxOp::Or)))
                        return false;
                }
                return true;
            }
            default:
                return false;
        }
    }

    /* Try to compile a single conjunct transactionally (rolls back on failure). */
    bool TryAppendConjunct(const Expr* expr)
    {
        const DstorePxPlan saved = p;
        const bool hadPrior = (p.opCount > 0);
        if (!CompileExpr(expr) || (hadPrior && !Emit(DstorePxOp::And))) {
            p = saved;
            return false;
        }
        return true;
    }
};

struct JoinPlanInfo {
    ScanState* outerScan;
    ScanState* innerScan;
    Relation outerRel;
    Relation innerRel;
    uint8_t outerKeyAttr;
    uint8_t innerKeyAttr;
    bool outerHasResidualQual;
    bool innerHasResidualQual;
    bool sortByKey;
    bool sortDesc;
    DstorePxPlan outerPlan;
    DstorePxPlan innerPlan;
};

/* Walk down pass-through Hash/Sort/Material nodes to the leaf ScanState. */
static ScanState* ExtractLeafScan(PlanState* ps, int* attnoInOut)
{
    int attno = attnoInOut ? *attnoInOut : 0;
    for (int depth = 0; depth < 6 && ps != NULL; ++depth) {
        if (IsA(ps, SeqScanState) || IsA(ps, IndexScanState) ||
            IsA(ps, IndexOnlyScanState) || IsA(ps, BitmapHeapScanState)) {
            ScanState* ss = reinterpret_cast<ScanState*>(ps);
            const Scan* scan = reinterpret_cast<const Scan*>(ss->ps.plan);
            if (!BasicJoinChildNode(&scan->plan) || scan->isPartTbl || scan->tablesample ||
                scan->bucketInfo || scan->scan_qual_optimized ||
                scan->predicate_pushdown_optimized || scan->pruningInfo)
                return nullptr;
            if (attnoInOut) {
                const Expr* te = TargetAt(scan->plan.targetlist, attno);
                if (!te || !IsA(te, Var))
                    return nullptr;
                const Var* v = reinterpret_cast<const Var*>(te);
                if (v->varlevelsup || v->varattno <= 0 || v->vartype != INT4OID || v->varcollid)
                    return nullptr;
                int resolved = v->varattno;
                if (IsA(scan, IndexOnlyScan) && v->varno == INDEX_VAR) {
                    const IndexOnlyScan* ios = reinterpret_cast<const IndexOnlyScan*>(scan);
                    const Expr* ie = TargetAt(ios->indextlist, v->varattno);
                    if (!ie || !IsA(ie, Var))
                        return nullptr;
                    const Var* iv = reinterpret_cast<const Var*>(ie);
                    if (iv->varlevelsup || iv->varno != scan->scanrelid || iv->varattno <= 0 ||
                        iv->vartype != INT4OID || iv->varcollid)
                        return nullptr;
                    resolved = iv->varattno;
                } else if (v->varno != scan->scanrelid) {
                    return nullptr;
                }
                *attnoInOut = resolved;
            }
            return ss;
        }
        if (IsA(ps, HashState) || IsA(ps, SortState) || IsA(ps, MaterialState)) {
            if (!BasicJoinChildNode(ps->plan) || ps->plan->righttree != NULL ||
                ps->qual != NIL || ps->ps_ProjInfo != NULL || outerPlanState(ps) == NULL)
                return nullptr;
            if (attnoInOut) {
                const Expr* te = TargetAt(ps->plan->targetlist, attno);
                if (!te || !IsA(te, Var))
                    return nullptr;
                const Var* v = reinterpret_cast<const Var*>(te);
                if (v->varlevelsup || v->varno != OUTER_VAR || v->varattno <= 0 ||
                    v->vartype != INT4OID || v->varcollid)
                    return nullptr;
                attno = v->varattno;
            }
            ps = outerPlanState(ps);
            continue;
        }
        return nullptr;
    }
    return nullptr;
}

static bool CompileScanFragment(ScanState* ss, Relation rel, uint8_t keyAttr, ParamListInfo params,
    DstorePxPlan* outPlan, bool* outHasResidualQual, int skipIndexParamNo = -1)
{
    DstorePxPlan p{};
    if (!PopulateV3Source(rel, p))
        return false;
    if (keyAttr == 0 || keyAttr > p.colCount || p.cols[keyAttr - 1].type != PX_I4)
        return false;
    p.countStar = 1;
    p.groupAttr = keyAttr;
    p.sumAttr = 0;

    const Plan* plan = ss->ps.plan;
    const Scan* scan = reinterpret_cast<const Scan*>(plan);
    int indexKey = 0;
    List* indexQuals = NIL;
    if (IsA(plan, BitmapHeapScan)) {
        const BitmapHeapScan* bhs = reinterpret_cast<const BitmapHeapScan*>(plan);
        const BitmapIndexScan* bis = reinterpret_cast<const BitmapIndexScan*>(plan->lefttree);
        if (!bis || !IsA(bis, BitmapIndexScan) || !BasicJoinChildNode(&bis->scan.plan) ||
            bis->scan.plan.lefttree || bis->scan.plan.qual || bis->scan.plan.targetlist ||
            bis->is_partial || !CheckIndexForScan(bis->indexid, RelationGetRelid(rel), p, &indexKey) ||
            !equal(bhs->bitmapqualorig, bis->indexqualorig))
            return false;
        indexQuals = bis->indexqual;
    } else if (plan->lefttree != NULL) {
        return false;
    } else if (IsA(plan, IndexScan)) {
        const IndexScan* is = reinterpret_cast<const IndexScan*>(plan);
        if (is->is_partial || is->indexorderby || is->indexorderbyorig || is->idx_cstorequal ||
            is->cstorequal || is->targetlist || is->is_ustore || is->usecstoreindex ||
            !CheckIndexForScan(is->indexid, RelationGetRelid(rel), p, &indexKey))
            return false;
        indexQuals = is->indexqual;
    } else if (IsA(plan, IndexOnlyScan)) {
        const IndexOnlyScan* ios = reinterpret_cast<const IndexOnlyScan*>(plan);
        if (ios->is_partial || ios->indexorderby ||
            !CheckIndexForScan(ios->indexid, RelationGetRelid(rel), p, &indexKey))
            return false;
        /* Verify every indextlist entry maps directly to a plain table Var. */
        ListCell* lc = NULL;
        foreach (lc, ios->indextlist) {
            const TargetEntry* te = reinterpret_cast<const TargetEntry*>(lfirst(lc));
            if (!te || !IsA(te, TargetEntry) || !te->expr || !IsA(te->expr, Var))
                return false;
            const Var* v = reinterpret_cast<const Var*>(te->expr);
            if (v->varlevelsup || v->varno != scan->scanrelid || v->varattno <= 0 ||
                v->varattno > p.colCount)
                return false;
        }
        indexQuals = ios->indexqual;
    } else if (!IsA(plan, SeqScan)) {
        return false;
    }

    FilterCompiler fc{p, params, scan->scanrelid, indexKey, false};
    if (indexQuals != NIL) {
        ListCell* lc = NULL;
        foreach (lc, indexQuals) {
            const Expr* q = reinterpret_cast<const Expr*>(lfirst(lc));
            if (skipIndexParamNo >= 0 && IsA(q, OpExpr)) {
                const OpExpr* op = reinterpret_cast<const OpExpr*>(q);
                if (op->opno == INT4EQOID && list_length(op->args) == 2) {
                    const Expr* a = reinterpret_cast<const Expr*>(linitial(op->args));
                    const Expr* b = reinterpret_cast<const Expr*>(lsecond(op->args));
                    if ((IsA(a, Param) && reinterpret_cast<const Param*>(a)->paramkind == PARAM_EXEC &&
                         reinterpret_cast<const Param*>(a)->paramid == skipIndexParamNo) ||
                        (IsA(b, Param) && reinterpret_cast<const Param*>(b)->paramkind == PARAM_EXEC &&
                         reinterpret_cast<const Param*>(b)->paramid == skipIndexParamNo))
                        continue;
                }
            }
            /* Every non-join index qual MUST compile into F1 so no index filter is ever lost. */
            if (!fc.TryAppendConjunct(q))
                return false;
        }
    }

    bool hasResidual = false;
    if (plan->qual != NIL) {
        ListCell* lc = NULL;
        foreach (lc, plan->qual) {
            const Expr* q = reinterpret_cast<const Expr*>(lfirst(lc));
            if (!fc.TryAppendConjunct(q))
                hasResidual = true;
        }
    }
    /* If any residual qual contains PARAM_EXEC, decline to keep QC evaluation simple & exact. */
    if (hasResidual && skipIndexParamNo >= 0)
        return false;

    if (!DstorePxCheckRelation(p, rel))
        return false;

    *outPlan = p;
    *outHasResidualQual = hasResidual;
    return true;
}

static bool ExtractJoinClauseAttnos(List* clauses, int* outerSlotOut, int* innerSlotOut)
{
    ListCell* lc = NULL;
    foreach (lc, clauses) {
        const Node* n = reinterpret_cast<const Node*>(lfirst(lc));
        if (!n || !IsA(n, OpExpr))
            continue;
        const OpExpr* op = reinterpret_cast<const OpExpr*>(n);
        if (op->opno != INT4EQOID || (op->opfuncid != InvalidOid && op->opfuncid != F_INT4EQ) ||
            op->opretset || op->opresulttype != BOOLOID || op->opcollid || op->inputcollid ||
            list_length(op->args) != 2)
            continue;
        const Expr* a = reinterpret_cast<const Expr*>(linitial(op->args));
        const Expr* b = reinterpret_cast<const Expr*>(lsecond(op->args));
        if (!a || !b || !IsA(a, Var) || !IsA(b, Var))
            continue;
        const Var* va = reinterpret_cast<const Var*>(a);
        const Var* vb = reinterpret_cast<const Var*>(b);
        if (va->varlevelsup || vb->varlevelsup || va->varattno <= 0 || vb->varattno <= 0 ||
            va->vartype != INT4OID || vb->vartype != INT4OID || va->varcollid || vb->varcollid)
            continue;
        if (va->varno == OUTER_VAR && vb->varno == INNER_VAR) {
            *outerSlotOut = va->varattno;
            *innerSlotOut = vb->varattno;
            return true;
        }
        if (va->varno == INNER_VAR && vb->varno == OUTER_VAR) {
            *outerSlotOut = vb->varattno;
            *innerSlotOut = va->varattno;
            return true;
        }
    }
    return false;
}

static bool ExtractJoinPlanInfo(PlannedStmt* stmt, ParamListInfo params, JoinState* js, JoinPlanInfo* out)
{
    if (!stmt || !js || !out || !IsA(stmt, PlannedStmt) || stmt->dstorePxEligible != 2 ||
        stmt->commandType != CMD_SELECT || stmt->hasReturning || stmt->hasModifyingCTE ||
        stmt->resultRelations || stmt->rowMarks || stmt->utilityStmt || stmt->initPlan ||
        stmt->subplans || stmt->num_streams || stmt->has_obsrel || stmt->in_compute_pool)
        return false;
#ifdef USE_SPQ
    if (stmt->is_spq_optmized)
        return false;
#endif
    if (js->jointype != JOIN_INNER || !js->ps.plan || !js->ps.ps_ProjInfo ||
        !BasicJoinChildNode(js->ps.plan))
        return false;
    if (outerPlanState(js) == NULL || innerPlanState(js) == NULL)
        return false;

    int outerSlot = 0;
    int innerSlot = 0;
    int nestParamNo = -1;
    bool sortByKey = false;
    bool sortDesc = false;

    if (IsA(js, HashJoinState)) {
        const HashJoin* hj = reinterpret_cast<const HashJoin*>(js->ps.plan);
        if (stmt->nParamExec != 0 || !ExtractJoinClauseAttnos(hj->hashclauses, &outerSlot, &innerSlot))
            return false;
    } else if (IsA(js, MergeJoinState)) {
        const MergeJoin* mj = reinterpret_cast<const MergeJoin*>(js->ps.plan);
        if (stmt->nParamExec != 0 || list_length(mj->mergeclauses) != 1 ||
            !mj->mergeStrategies || !mj->mergeCollations || mj->mergeCollations[0] != InvalidOid ||
            (mj->mergeStrategies[0] != BTLessStrategyNumber &&
             mj->mergeStrategies[0] != BTGreaterStrategyNumber) ||
            !ExtractJoinClauseAttnos(mj->mergeclauses, &outerSlot, &innerSlot))
            return false;
        sortByKey = true;
        sortDesc = (mj->mergeStrategies[0] == BTGreaterStrategyNumber);
    } else if (IsA(js, NestLoopState)) {
        const NestLoop* nl = reinterpret_cast<const NestLoop*>(js->ps.plan);
        if (nl->nestParams == NIL) {
            if (stmt->nParamExec != 0)
                return false;
            if (!ExtractJoinClauseAttnos(nl->join.joinqual, &outerSlot, &innerSlot) &&
                !ExtractJoinClauseAttnos(nl->join.plan.qual, &outerSlot, &innerSlot))
                return false;
        } else if (list_length(nl->nestParams) == 1 && stmt->nParamExec == 1) {
            const NestLoopParam* nlp = reinterpret_cast<const NestLoopParam*>(linitial(nl->nestParams));
            if (!nlp || !IsA(nlp, NestLoopParam) || !nlp->paramval || !IsA(nlp->paramval, Var) ||
                nlp->paramval->varno != OUTER_VAR || nlp->paramval->varattno <= 0 ||
                nlp->paramval->vartype != INT4OID || nlp->paramval->varcollid)
                return false;
            outerSlot = nlp->paramval->varattno;
            nestParamNo = nlp->paramno;
        } else {
            return false;
        }
    } else {
        return false;
    }

    int outerAtt = outerSlot;
    ScanState* outerScan = ExtractLeafScan(outerPlanState(js), &outerAtt);
    if (!outerScan || !outerScan->ss_currentRelation)
        return false;

    int innerAtt = innerSlot;
    ScanState* innerScan = nullptr;
    if (nestParamNo >= 0) {
        innerScan = ExtractLeafScan(innerPlanState(js), nullptr);
        if (!innerScan || !innerScan->ss_currentRelation ||
            !(IsA(innerScan, IndexScanState) || IsA(innerScan, IndexOnlyScanState)))
            return false;
        List* iq = IsA(innerScan->ps.plan, IndexScan)
            ? reinterpret_cast<const IndexScan*>(innerScan->ps.plan)->indexqual
            : reinterpret_cast<const IndexOnlyScan*>(innerScan->ps.plan)->indexqual;
        Oid idxOid = IsA(innerScan->ps.plan, IndexScan)
            ? reinterpret_cast<const IndexScan*>(innerScan->ps.plan)->indexid
            : reinterpret_cast<const IndexOnlyScan*>(innerScan->ps.plan)->indexid;
        DstorePxPlan tmp{};
        int idxKey = 0;
        if (!PopulateV3Source(innerScan->ss_currentRelation, tmp) ||
            !CheckIndexForScan(idxOid, RelationGetRelid(innerScan->ss_currentRelation), tmp, &idxKey))
            return false;
        bool foundParamEq = false;
        ListCell* lc = NULL;
        foreach (lc, iq) {
            const Expr* q = reinterpret_cast<const Expr*>(lfirst(lc));
            if (!IsA(q, OpExpr))
                continue;
            const OpExpr* op = reinterpret_cast<const OpExpr*>(q);
            if (op->opno != INT4EQOID || (op->opfuncid != InvalidOid && op->opfuncid != F_INT4EQ) ||
                op->opretset || op->opresulttype != BOOLOID || list_length(op->args) != 2)
                continue;
            const Expr* a = reinterpret_cast<const Expr*>(linitial(op->args));
            const Expr* b = reinterpret_cast<const Expr*>(lsecond(op->args));
            auto isIdxCol = [&](const Expr* e) -> bool {
                if (!IsA(e, Var))
                    return false;
                const Var* v = reinterpret_cast<const Var*>(e);
                return !v->varlevelsup && v->vartype == INT4OID && !v->varcollid &&
                    ((v->varno == INDEX_VAR && v->varattno == 1) ||
                     (v->varno == reinterpret_cast<const Scan*>(innerScan->ps.plan)->scanrelid &&
                      v->varattno == idxKey));
            };
            auto isNestPrm = [&](const Expr* e) -> bool {
                if (!IsA(e, Param))
                    return false;
                const Param* pm = reinterpret_cast<const Param*>(e);
                return pm->paramkind == PARAM_EXEC && pm->paramid == nestParamNo &&
                    pm->paramtype == INT4OID && !pm->paramcollid;
            };
            if ((isIdxCol(a) && isNestPrm(b)) || (isIdxCol(b) && isNestPrm(a))) {
                innerAtt = idxKey;
                foundParamEq = true;
                break;
            }
        }
        if (!foundParamEq)
            return false;
    } else {
        innerScan = ExtractLeafScan(innerPlanState(js), &innerAtt);
        if (!innerScan || !innerScan->ss_currentRelation)
            return false;
    }

    Relation outerRel = outerScan->ss_currentRelation;
    Relation innerRel = innerScan->ss_currentRelation;
    const Oid outerRelid = RelationGetRelid(outerRel);
    const Oid innerRelid = RelationGetRelid(innerRel);
    if (outerRelid < FirstNormalObjectId || innerRelid < FirstNormalObjectId ||
        pg_class_aclcheck(outerRelid, GetUserId(), ACL_SELECT) != ACLCHECK_OK ||
        pg_class_aclcheck(innerRelid, GetUserId(), ACL_SELECT) != ACLCHECK_OK)
        return false;

    DstorePxPlan outerPlan{};
    DstorePxPlan innerPlan{};
    bool outerRes = false;
    bool innerRes = false;
    if (!CompileScanFragment(outerScan, outerRel, static_cast<uint8_t>(outerAtt), params,
            &outerPlan, &outerRes, -1) ||
        !CompileScanFragment(innerScan, innerRel, static_cast<uint8_t>(innerAtt), params,
            &innerPlan, &innerRes, nestParamNo))
        return false;

    uint8_t encTmp[DSTORE_PX_PLAN_BYTES];
    size_t outerLen = 0;
    size_t innerLen = 0;
    if (!DstorePxPlanEncode(outerPlan, encTmp, sizeof(encTmp), &outerLen) ||
        !DstorePxPlanEncode(innerPlan, encTmp, sizeof(encTmp), &innerLen) ||
        outerLen + innerLen > MAX_PREPARE_PLANS_BYTES)
        return false;

    out->outerScan = outerScan;
    out->innerScan = innerScan;
    out->outerRel = outerRel;
    out->innerRel = innerRel;
    out->outerKeyAttr = static_cast<uint8_t>(outerAtt);
    out->innerKeyAttr = static_cast<uint8_t>(innerAtt);
    out->outerHasResidualQual = outerRes;
    out->innerHasResidualQual = innerRes;
    out->sortByKey = sortByKey;
    out->sortDesc = sortDesc;
    out->outerPlan = outerPlan;
    out->innerPlan = innerPlan;
    return true;
}

/* =========================================================================
 * Live Local DStore Lane Reader (non-blocking poll + batched START/DETACH)
 * ========================================================================= */
struct LiveLaneStream {
    int fd;
    uint8* recvBuf;
    size_t offset;
    size_t end;
    uint8 hdrBuf[sizeof(Row::RowReply)];
    uint32 hdrGot;
    Row::RowReply hdr;
    uint8* rowBuf;
    uint32 rowCap;
    uint32 rowGot;
    bool readingRow;
    uint64 scanned;
    bool eof;
};

struct LiveScanCtx {
    DstorePxLocal::Sockets* socks;
    const DstorePxPlan* plan;
    Local::Token grant;
    uint32 dop;
    bool started;
    bool detached;
    uint32 completedMask;
    TimestampTz beginTs;
    LiveLaneStream lanes[DstorePxLocal::MAX_LOCAL_LANES];

    void Init(DstorePxLocal::Sockets* s, const DstorePxPlan* p, const Local::Token& g, uint32 d)
    {
        socks = s;
        plan = p;
        grant = g;
        dop = d;
        started = false;
        detached = false;
        completedMask = 0;
        beginTs = GetCurrentTimestamp();
        for (uint32 i = 0; i < DstorePxLocal::MAX_LOCAL_LANES; ++i)
            lanes[i] = {};
        for (uint32 i = 0; i < dop; ++i) {
            lanes[i].fd = s->lane[i];
            lanes[i].recvBuf = static_cast<uint8*>(malloc(DstorePxLocal::BLOCK));
            JoinRequire(lanes[i].recvBuf != nullptr, "join lane recv buffer");
        }
    }

    void Destroy()
    {
        for (uint32 i = 0; i < DstorePxLocal::MAX_LOCAL_LANES; ++i) {
            free(lanes[i].recvBuf);
            free(lanes[i].rowBuf);
            lanes[i] = {};
        }
    }

    bool EnsureStarted()
    {
        if (started)
            return true;
        started = true;
        beginTs = GetCurrentTimestamp();
        uint32 cmd = Local::START;
        for (uint32 i = 0; i < dop; ++i)
            JoinTransfer(socks->lane[i], &cmd, sizeof(cmd), true);
        return true;
    }

    bool DetachAll()
    {
        if (detached)
            return true;
        uint32 cmd = Local::DETACH;
        for (uint32 i = 0; i < dop; ++i)
            JoinTransfer(socks->lane[i], &cmd, sizeof(cmd), true);
        for (uint32 i = 0; i < dop; ++i) {
            JoinExpectReply(socks->lane[i]);
            completedMask |= (1U << i);
            DstorePxLocal::Sockets::Close(socks->lane[i]);
            lanes[i].fd = -1;
        }
        detached = true;
        return true;
    }

    static int PollRowCb(void* raw, uint32_t laneIdx, bool* eof, bool* passed, Exch::RawTupleRef* outRow)
    {
        auto* self = static_cast<LiveScanCtx*>(raw);
        if (!self->EnsureStarted())
            return -1;
        if (TimestampDifferenceExceeds(self->beginTs, GetCurrentTimestamp(), PX_JOIN_TIMEOUT))
            return -1;
        LiveLaneStream& st = self->lanes[laneIdx];
        if (st.eof) {
            *eof = true;
            return 1;
        }
        auto refill = [&]() -> int {
            for (;;) {
                CHECK_FOR_INTERRUPTS();
                const ssize_t n = recv(st.fd, st.recvBuf, DstorePxLocal::BLOCK, MSG_DONTWAIT);
                if (n > 0) {
                    st.offset = 0;
                    st.end = static_cast<size_t>(n);
                    return 1;
                }
                if (n < 0 && errno == EINTR)
                    continue;
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
                    return 0;
                return -1;
            }
        };

        if (!st.readingRow) {
            while (st.hdrGot < sizeof(Row::RowReply)) {
                if (st.offset == st.end) {
                    const int rc = refill();
                    if (rc <= 0)
                        return rc;
                }
                const size_t avail = st.end - st.offset;
                const size_t take = Min(avail, sizeof(Row::RowReply) - st.hdrGot);
                memcpy(st.hdrBuf + st.hdrGot, st.recvBuf + st.offset, take);
                st.offset += take;
                st.hdrGot += static_cast<uint32>(take);
            }
            memcpy(&st.hdr, st.hdrBuf, sizeof(Row::RowReply));
            st.hdrGot = 0;
            if (st.hdr.code != 0 || st.hdr.bytes > Row::MAX_ROW)
                return -1;
            if (st.hdr.bytes == 0) {
                if (st.hdr.tid != st.scanned || st.offset != st.end)
                    return -1;
                st.eof = true;
                *eof = true;
                return 1;
            }
            if (st.hdr.tid == 0)
                return -1;
            st.readingRow = true;
            st.rowGot = 0;
        }

        const uint8* rawPtr = nullptr;
        if (st.rowGot == 0 && st.end - st.offset >= st.hdr.bytes) {
            rawPtr = st.recvBuf + st.offset;
            st.offset += st.hdr.bytes;
            st.readingRow = false;
        } else {
            if (st.hdr.bytes > st.rowCap) {
                uint8* nb = static_cast<uint8*>(realloc(st.rowBuf, st.hdr.bytes));
                if (!nb)
                    return -1;
                st.rowBuf = nb;
                st.rowCap = st.hdr.bytes;
            }
            while (st.rowGot < st.hdr.bytes) {
                if (st.offset == st.end) {
                    const int rc = refill();
                    if (rc <= 0)
                        return rc;
                }
                const size_t avail = st.end - st.offset;
                const size_t take = Min(avail, static_cast<size_t>(st.hdr.bytes - st.rowGot));
                memcpy(st.rowBuf + st.rowGot, st.recvBuf + st.offset, take);
                st.offset += take;
                st.rowGot += static_cast<uint32>(take);
            }
            rawPtr = st.rowBuf;
            st.readingRow = false;
        }

        ++st.scanned;
        DstorePxPartial delta{};
        bool matched = false;
        if (!DstorePxAccumulate(*self->plan, rawPtr, st.hdr.bytes, &delta, &matched))
            return -1;
        *eof = false;
        *passed = matched;
        if (matched) {
            if (!delta.keyNull && st.hdr.bytes > UINT16_MAX)
                return -1;
            outRow->key = delta.keyNull ? 0 : delta.key;
            outRow->isNull = delta.keyNull;
            outRow->len = delta.keyNull ? 0 : static_cast<uint16_t>(st.hdr.bytes);
            outRow->data = delta.keyNull ? nullptr : rawPtr;
        }
        return 1;
    }

    static bool OnAllEofCb(void* raw)
    {
        return static_cast<LiveScanCtx*>(raw)->DetachAll();
    }

    static int WaitReadableCb(void* raw, uint32_t waitMs)
    {
        auto* self = static_cast<LiveScanCtx*>(raw);
        pollfd pfds[DstorePxLocal::MAX_LOCAL_LANES];
        nfds_t nfds = 0;
        for (uint32 i = 0; i < self->dop; ++i) {
            if (!self->lanes[i].eof && self->lanes[i].fd >= 0) {
                pfds[nfds].fd = self->lanes[i].fd;
                pfds[nfds].events = POLLIN;
                pfds[nfds].revents = 0;
                ++nfds;
            }
        }
        if (nfds == 0)
            return 0;
        int rc = poll(pfds, nfds, static_cast<int>(waitMs));
        if (rc < 0 && errno == EINTR)
            return 0;
        return rc;
    }
};

/* =========================================================================
 * Live Abort & Control Helpers (QC and Participant)
 * ========================================================================= */
struct LiveJoinRun {
    PxComm comm;
    JoinSockets* sockets;
    uint64 execution;
    uint8 stage;
    bool isQc;
    bool prepared;
    bool cancelled;
    bool probeAttached;
    bool buildAttached;
    Local::Token probeGrant;
    Local::Token buildGrant;
    Relation probeRel;
    Relation buildRel;
    LiveScanCtx buildScan;
    LiveScanCtx probeScan;
    Join::MatchedPairStore* store;
    uint8 frame[FRAME];
};

static bool WaitJoinAbortControl(LiveJoinRun* r)
{
    for (;;) {
        uint8 op = 0;
        uint32 len = 0;
        PxCommReceiveControl(&r->comm, &op, r->frame, FRAME, &len, true);
        if (r->isQc ? (op == Wire::READY || op == Wire::PLAN_MISS || op == Wire::FAILURE)
                    : (op == Wire::START || op == Wire::CREDIT || op == Wire::CLOSE_REQUEST))
            continue;
        const char* reason = "unexpected control opcode";
        if (r->isQc && op == Wire::CLOSED)
            reason = Wire::ClosedError(r->frame, len, r->probeGrant.nonce, 1);
        else if (!r->isQc && op == Wire::CANCEL)
            reason = Wire::CancelError(r->frame, len, r->probeGrant.nonce);
        if (!reason)
            return true;
        ereport(LOG, (errmsg("DStore PX join abort control rejected exec=%lu qc=%d stage=%u op=%u reason=%s",
            r->execution, (int)r->isQc, (unsigned)r->stage, (unsigned)op, reason)));
        return false;
    }
}

static void CancelJoinRemote(LiveJoinRun* r, int code)
{
    Wire::EncodeCancel(r->frame, r->probeGrant.nonce, code == ERRCODE_QUERY_CANCELED ? 1 : 2);
    PxCommSend(&r->comm, Wire::CANCEL, r->frame, Wire::CANCEL_BYTES);
    (void)WaitJoinAbortControl(r);
}

static void ReceiveJoinControlOnly(LiveJoinRun* r, uint8* op, uint32* len)
{
    JoinRequire(PxCommReceiveControl(&r->comm, op, r->frame, FRAME, len, true), "control frame");
    if (*op == Wire::CANCEL) {
        JoinRequire(Wire::ValidCancel(r->frame, *len, r->probeGrant.nonce), "cancel token");
        r->cancelled = true;
        ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX join cancelled by peer")));
    }
    if (*op == Wire::FAILURE) {
        const Wire::FailureInfo failure(r->frame);
        const int code = failure.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION;
        if (r->isQc && r->sockets && r->sockets->probe.owner >= 0 &&
            PxCommBeginAbort(&r->comm, r->execution, 250)) {
            MemoryContext saved = CurrentMemoryContext;
            PG_TRY();
            {
                CancelJoinRemote(r, code);
            }
            PG_CATCH();
            {
                MemoryContextSwitchTo(saved);
                FlushErrorState();
            }
            PG_END_TRY();
        }
        ereport(ERROR, (errcode(code),
            errmsg("DStore PX join peer failed at stage %u (SQLSTATE %s)", failure.stage, failure.sqlstate)));
    }
}

static void ConfirmRemoteCloseIfNeeded(DstorePxLocal::Sockets& socks, const Local::Token& grant, bool attached,
    bool detached)
{
    if (!attached || detached)
        return;
    for (unsigned i = 0; i < DstorePxLocal::MAX_LOCAL_LANES; ++i)
        DstorePxLocal::Sockets::Close(socks.lane[i]);
    Local::Token copy = grant;
    OpenJoinLane(socks.lane[0], copy, Local::CONFIRM_REMOTE_CLOSE, 0);
    JoinExpectReply(socks.lane[0]);
    DstorePxLocal::Sockets::Close(socks.lane[0]);
}

static void AbortJoinParticipant(LiveJoinRun* r, int code)
{
    if (!r->cancelled) {
        Wire::EncodeFailure(r->frame, r->stage, unpack_sql_state(code), 2);
        PxCommSend(&r->comm, Wire::FAILURE, r->frame, Wire::FAILURE_PREFIX);
        if (!WaitJoinAbortControl(r))
            return;
    }
    if (r->sockets) {
        ConfirmRemoteCloseIfNeeded(r->sockets->build, r->buildGrant, r->buildAttached, r->buildScan.detached);
        ConfirmRemoteCloseIfNeeded(r->sockets->probe, r->probeGrant, r->probeAttached, r->probeScan.detached);
    }
    Wire::EncodeClosed(r->frame, r->probeGrant.nonce, 1, 0);
    PxCommSend(&r->comm, Wire::CLOSED, r->frame, Wire::CLOSED_BYTES);
}

static void CleanupLiveJoinRun(LiveJoinRun* r, bool freeStore)
{
    r->buildScan.Destroy();
    r->probeScan.Destroy();
    if (freeStore && r->store) {
        r->store->Destroy();
        delete r->store;
        r->store = nullptr;
    }
    if (r->buildRel) {
        heap_close(r->buildRel, AccessShareLock);
        r->buildRel = NULL;
    }
    if (r->probeRel) {
        heap_close(r->probeRel, AccessShareLock);
        r->probeRel = NULL;
    }
    EndJoinSockets(r->sockets);
    if (r->isQc)
        PxCommClose(&r->comm);
}

static void AbortLiveJoinRun(LiveJoinRun* r, MemoryContext saved)
{
    MemoryContextSwitchTo(saved);
    ErrorData* original = CopyErrorData();
    FlushErrorState();
    PG_TRY();
    {
        if ((!r->isQc || r->prepared) && r->probeGrant.execution == r->execution &&
            r->probeGrant.nonce && PxCommBeginAbort(&r->comm, r->execution, 250)) {
            if (r->isQc)
                CancelJoinRemote(r, original->sqlerrcode);
            else
                AbortJoinParticipant(r, original->sqlerrcode);
        }
    }
    PG_CATCH();
    {
        MemoryContextSwitchTo(saved);
        ErrorData* cleanup = CopyErrorData();
        FlushErrorState();
        ereport(LOG, (errmsg("DStore PX join abort exchange incomplete exec=%lu qc=%d stage=%u reason=%s",
            r->execution, (int)r->isQc, (unsigned)r->stage, cleanup->message)));
        FreeErrorData(cleanup);
    }
    PG_END_TRY();
    CleanupLiveJoinRun(r, true);
    ReThrowError(original);
}

static Join::JoinWireIO BuildLiveWireIO(LiveJoinRun* r)
{
    Join::JoinWireIO w{};
    w.ctx = r;
    w.sendExt = [](void* raw, uint8_t extOp, const void* body, uint32_t size, bool more) -> bool {
        auto* run = static_cast<LiveJoinRun*>(raw);
        PxCommSendExt(&run->comm, extOp, body, size, more);
        return true;
    };
    w.sendV1 = [](void* raw, uint8_t op, const void* body, uint32_t size, bool more) -> bool {
        auto* run = static_cast<LiveJoinRun*>(raw);
        if (op == Wire::DATA)
            PxCommSendData(&run->comm, body, size, more);
        else
            PxCommSend(&run->comm, op, body, size);
        return true;
    };
    w.tryRecvAny = [](void* raw, uint8_t* ver, uint8_t* op, void* buf, uint32_t cap,
        uint32_t* size, uint32_t waitMs) -> int {
        auto* run = static_cast<LiveJoinRun*>(raw);
        return PxCommTryReceiveAny(&run->comm, ver, op, buf, cap, size, waitMs) ? 1 : 0;
    };
    w.isCancelled = [](void*) -> bool {
        CHECK_FOR_INTERRUPTS();
        return false;
    };
    w.onPeerCancel = [](void* raw, const uint8_t* body, uint32_t size) {
        auto* run = static_cast<LiveJoinRun*>(raw);
        JoinRequire(Wire::ValidCancel(body, size, run->probeGrant.nonce), "cancel token");
        run->cancelled = true;
        ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX join cancelled by peer")));
    };
    w.onPeerFailure = [](void* raw, const uint8_t* body, uint32_t size) {
        auto* run = static_cast<LiveJoinRun*>(raw);
        (void)size;
        const Wire::FailureInfo failure(body);
        const int code = failure.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION;
        if (run->isQc && run->sockets && run->sockets->probe.owner >= 0 &&
            PxCommBeginAbort(&run->comm, run->execution, 250)) {
            MemoryContext saved = CurrentMemoryContext;
            PG_TRY();
            {
                CancelJoinRemote(run, code);
            }
            PG_CATCH();
            {
                MemoryContextSwitchTo(saved);
                FlushErrorState();
            }
            PG_END_TRY();
        }
        ereport(ERROR, (errcode(code),
            errmsg("DStore PX join peer failed at stage %u (SQLSTATE %s)", failure.stage, failure.sqlstate)));
    };
    w.onBeforeClosed = [](void* raw) {
        auto* run = static_cast<LiveJoinRun*>(raw);
        if (!run->isQc) {
            if (run->buildRel) {
                heap_close(run->buildRel, AccessShareLock);
                run->buildRel = NULL;
            }
            if (run->probeRel) {
                heap_close(run->probeRel, AccessShareLock);
                run->probeRel = NULL;
            }
        }
    };
    return w;
}

/* =========================================================================
 * V3 Tuple Materialization & MergeJoin Order Preservation
 * ========================================================================= */
static void FillHeapTupleFromV3(Relation rel, HeapTupleData* tup, uint8* alignedBuf,
    const uint8* raw, uint32 len)
{
    JoinRequire(len >= SizeofHeapTupleHeader && len <= Row::MAX_ROW, "V3 tuple header length");
    memcpy(alignedBuf, raw, len);
    HeapTupleHeader hdr = reinterpret_cast<HeapTupleHeader>(alignedBuf);
    tup->t_data = hdr;
    tup->t_len = len;
    tup->tupTableType = HEAP_TUPLE;
    tup->t_tableOid = RelationGetRelid(rel);
    tup->t_bucketId = RelationGetBktid(rel);
    ItemPointerSet(&tup->t_self, 0, 1);
    TransactionId writer = FrozenTransactionId;
    if (HeapTupleHeaderGetRawCommandId(hdr) == Row::ROW_MAGIC) {
        memcpy(&writer, hdr, sizeof(writer));
        tup->t_xid_base = TransactionIdIsNormal(writer) ? (writer - FirstNormalTransactionId) : 0;
        hdr->t_ctid = tup->t_self;
        hdr->t_infomask = (hdr->t_infomask & ~HEAP_XACT_MASK) | HEAP_XMIN_COMMITTED | HEAP_XMAX_INVALID;
        HeapTupleSetXmin(tup, writer);
        HeapTupleSetXmax(tup, InvalidTransactionId);
        HeapTupleHeaderSetCmin(hdr, 0);
    } else {
        writer = HeapTupleGetRawXmin(tup);
        tup->t_xid_base = TransactionIdIsNormal(writer) ? (writer - FirstNormalTransactionId) : 0;
        hdr->t_ctid = tup->t_self;
    }
}

static uint8* EnsureAlignedBuf(uint8*& buf, uint32_t& cap, uint32_t need)
{
    if (need <= cap && buf)
        return buf;
    uint32_t nextCap = Max(need, 1024U);
    nextCap = (nextCap + 7U) & ~7U;
    uint8* nb = static_cast<uint8*>(realloc(buf, nextCap));
    if (!nb)
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory for DStore PX join tuple buffer")));
    buf = nb;
    cap = nextCap;
    return buf;
}

static TupleTableSlot* MaterializeScanSlot(ScanState* scan, TupleTableSlot* heapSlot,
    HeapTupleData* tup, uint8*& buf, uint32_t& cap, const uint8* raw, uint16 len,
    bool hasResidualQual, bool* passedQual)
{
    *passedQual = true;
    Relation rel = scan->ss_currentRelation;
    uint8* dst = EnsureAlignedBuf(buf, cap, len);
    (void)ExecClearTuple(scan->ss_ScanTupleSlot);
    if (heapSlot)
        (void)ExecClearTuple(heapSlot);
    FillHeapTupleFromV3(rel, tup, dst, raw, len);

    if (IsA(scan, IndexOnlyScanState)) {
        JoinRequire(heapSlot != NULL, "index-only heap slot");
        (void)ExecStoreTuple(tup, heapSlot, InvalidBuffer, false);
        const IndexOnlyScan* ios = reinterpret_cast<const IndexOnlyScan*>(scan->ps.plan);
        TupleTableSlot* scanSlot = scan->ss_ScanTupleSlot;
        (void)ExecClearTuple(scanSlot);
        int idx = 0;
        ListCell* lc = NULL;
        foreach (lc, ios->indextlist) {
            const TargetEntry* te = reinterpret_cast<const TargetEntry*>(lfirst(lc));
            const Var* v = reinterpret_cast<const Var*>(te->expr);
            scanSlot->tts_values[idx] = tableam_tslot_getattr(heapSlot, v->varattno, &scanSlot->tts_isnull[idx]);
            ++idx;
        }
        ExecStoreVirtualTuple(scanSlot);
    } else {
        (void)ExecStoreTuple(tup, scan->ss_ScanTupleSlot, InvalidBuffer, false);
    }

    if (scan->ps.ps_ExprContext != NULL) {
        ResetExprContext(scan->ps.ps_ExprContext);
        scan->ps.ps_ExprContext->ecxt_scantuple = scan->ss_ScanTupleSlot;
    }
    if (hasResidualQual) {
        if (!ExecQual(scan->ps.qual, scan->ps.ps_ExprContext, false)) {
            *passedQual = false;
            return NULL;
        }
    }
    if (scan->ps.ps_ProjInfo != NULL) {
        ExprDoneCond isDone;
        return ExecProject(scan->ps.ps_ProjInfo, &isDone);
    }
    return scan->ss_ScanTupleSlot;
}

struct SortedPairRef {
    int32_t key;
    const uint8_t* probeData;
    const uint8_t* buildData;
    uint16_t probeLen;
    uint16_t buildLen;
};

static void JoinStateResetCallback(std::shared_ptr<void> arg)
{
    DstorePxJoinEnd(static_cast<DstorePxJoinState*>(arg.get()));
}

static bool CoordinateJoin(DstorePxJoinState* px, JoinState* js, const JoinPlanInfo& info, int dop)
{
    const uint64 execution = PxCommNextExecId();
    JoinRequire(execution != 0, "execution id");

    MemoryContext savedCxt = MemoryContextSwitchTo(js->ps.state->es_query_cxt);
    LiveJoinRun* r = static_cast<LiveJoinRun*>(palloc0(sizeof(LiveJoinRun)));
    r->execution = execution;
    r->stage = 1;
    r->isQc = true;

    bool executed = false;
    PG_TRY();
    {
        if (!PxCommAdmit(&r->comm, execution)) {
            px->drained = true;
            CleanupLiveJoinRun(r, true);
        } else {
            r->sockets = BeginJoinSockets();

            /* 1. Acquire outer lease, then immediately bind inner to exact same root. */
            Local::Token outerGrant{};
            outerGrant.execution = execution;
            outerGrant.schema.db = info.outerPlan.dbNode;
            outerGrant.schema.rel = info.outerPlan.relNode;
            outerGrant.local = dop;
            outerGrant.remote = dop;
            OpenJoinLane(r->sockets->probe.owner, outerGrant, Local::ACQUIRE, 0);
            JoinRequire(Local::Valid(outerGrant) && outerGrant.execution == execution &&
                outerGrant.local == static_cast<uint64>(dop) &&
                outerGrant.remote == static_cast<uint64>(dop),
                "outer ACQUIRE grant");

            Local::Token innerGrant{};
            innerGrant.execution = execution;
            innerGrant.schema.db = info.innerPlan.dbNode;
            innerGrant.schema.rel = info.innerPlan.relNode;
            innerGrant.local = dop;
            innerGrant.remote = dop;
            OpenBindRelation(r->sockets->build.owner, outerGrant, innerGrant);
            JoinRequire(Local::Valid(innerGrant) && innerGrant.execution == execution &&
                innerGrant.local == static_cast<uint64>(dop) &&
                innerGrant.remote == static_cast<uint64>(dop),
                "inner BIND_RELATION grant");

            /* Select smaller live relation as logical build side. */
            const bool swapped = outerGrant.upperRows < innerGrant.upperRows;
            const Local::Token& probeGrant = swapped ? innerGrant : outerGrant;
            const Local::Token& buildGrant = swapped ? outerGrant : innerGrant;
            const DstorePxPlan& probePlan = swapped ? info.innerPlan : info.outerPlan;
            const DstorePxPlan& buildPlan = swapped ? info.outerPlan : info.innerPlan;
            const Oid probeRelid = RelationGetRelid(swapped ? info.innerRel : info.outerRel);
            const Oid buildRelid = RelationGetRelid(swapped ? info.outerRel : info.innerRel);
            const uint8_t probeKeyAttr = swapped ? info.innerKeyAttr : info.outerKeyAttr;
            const uint8_t buildKeyAttr = swapped ? info.outerKeyAttr : info.innerKeyAttr;

            r->probeGrant = probeGrant;
            r->buildGrant = buildGrant;

            /* Policy selection: auto / repartition / broadcast. */
            const int policyMode = JoinPolicyGuc();
            Dist::Policy policy = Dist::Policy::InnerRepartition;
            if (policyMode == 2) {
                policy = Dist::Policy::InnerBroadcastBuild;
            } else if (policyMode == 1) {
                policy = Dist::Policy::InnerRepartition;
            } else {
                const uint64 maxBcast = JoinBroadcastMaxRows();
                policy = (maxBcast > 0 && buildGrant.upperRows <= maxBcast)
                    ? Dist::Policy::InnerBroadcastBuild
                    : Dist::Policy::InnerRepartition;
            }

            const Dist::Mapping map = {
                Dist::INT4_V1, policy, static_cast<uint8_t>(dop), probeKeyAttr, buildKeyAttr
            };
            Dist::Router router;
            JoinRequire(router.Bind(map, map, probeGrant, &buildGrant), "QC router bind");

            /* Check peer drain BEFORE connecting / attaching. */
            const uint64 rootGen = probeGrant.root.generation;
            bool declined = PxCommPeerDraining(&r->comm, execution, rootGen, false);
            uint8 op = 0;
            uint32 len = 0;
            uint32 preparePlanBytes = 0;
            if (!declined) {
                PxCommConnect(&r->comm, execution, PX_JOIN_TIMEOUT);

                /* Encode PREPARE: 16B header + probeGrant + magic(4) + Mapping(8) +
                 * buildRelid(4) + buildGrant(464) + lens(4) + probePlan + buildPlan. */
                uint8* ptr = r->frame;
                Wire::Put(ptr, probeRelid, 4);
                Wire::Put(ptr + 4, GetUserId(), 4);
                Wire::Put(ptr + 8, GetSessionUserId(), 4);
                Wire::Put(ptr + 12, u_sess->proc_cxt.MyDatabaseId, 4);
                ptr += 16;
                Local::Token pCopy = probeGrant;
                VisitToken(pCopy, [&](uint64_t val) {
                    Wire::Put(ptr, val, 8);
                    ptr += 8;
                });
                JoinRequire(ptr == r->frame + GRANT_BYTES, "probe grant encoding");
                Wire::Put(ptr, ExtWire::PREPARE_EXT_MAGIC, 2);
                Wire::Put(ptr + 2, ExtWire::EXT_INNER_JOIN, 2);
                ptr += 4;
                EncodeMapping(ptr, map);
                ptr += 8;
                Wire::Put(ptr, buildRelid, 4);
                ptr += 4;
                Local::Token bCopy = buildGrant;
                VisitToken(bCopy, [&](uint64_t val) {
                    Wire::Put(ptr, val, 8);
                    ptr += 8;
                });
                uint8* lenPtr = ptr;
                ptr += 4;
                size_t pPlanLen = 0;
                size_t bPlanLen = 0;
                JoinRequire(DstorePxPlanEncode(probePlan, ptr, MAX_PREPARE_PLANS_BYTES, &pPlanLen) &&
                    pPlanLen <= UINT16_MAX &&
                    DstorePxPlanEncode(buildPlan, ptr + pPlanLen, MAX_PREPARE_PLANS_BYTES - pPlanLen, &bPlanLen) &&
                    bPlanLen <= UINT16_MAX,
                    "join plan encoding");
                Wire::Put(lenPtr, pPlanLen, 2);
                Wire::Put(lenPtr + 2, bPlanLen, 2);
                ptr += pPlanLen + bPlanLen;
                const uint32 totalBytes = static_cast<uint32>(ptr - r->frame);
                preparePlanBytes = totalBytes - GRANT_BYTES;
                JoinRequire(Wire::TrialLength(Wire::PREPARE, totalBytes) && totalBytes <= FRAME,
                    "join PREPARE size");

                r->prepared = true;
                PxCommSend(&r->comm, Wire::PREPARE, r->frame, totalBytes);
                ReceiveJoinControlOnly(r, &op, &len);
                if (op == Wire::CLOSED) {
                    JoinRequire(Wire::ValidClosed(r->frame, len, probeGrant.nonce, 2) &&
                        PxCommPeerDraining(&r->comm, execution, rootGen, true),
                        "join prepare decline");
                    declined = true;
                }
            }

            if (declined) {
                /* Clean lease release in LIFO order and transparent fallback to native join. */
                EndJoinOwner(r->sockets->build.owner, Local::CANCEL);
                EndJoinOwner(r->sockets->probe.owner, Local::CANCEL);
                px->drained = true;
                CleanupLiveJoinRun(r, true);
            } else {
                Wire::Flow negFlow{};
                JoinRequire(op == Wire::READY && len == 24 &&
                    Wire::Get(r->frame, 8) == probeGrant.nonce &&
                    Wire::Get(r->frame + 8, 8) == probeGrant.remote &&
                    negFlow.Negotiate(JoinLimitBytes("dstore_px_window_kb"), JoinLimitBytes("dstore_px_frame_kb"),
                        Wire::Get(r->frame + 16, 4), Wire::Get(r->frame + 20, 4)),
                    "join READY confirmation");

                AttachLanesBatch(r->sockets->build, buildGrant, true);
                r->buildAttached = true;
                AttachLanesBatch(r->sockets->probe, probeGrant, true);
                r->probeAttached = true;

                r->buildScan.Init(&r->sockets->build, &buildPlan, buildGrant, static_cast<uint32>(dop));
                r->probeScan.Init(&r->sockets->probe, &probePlan, probeGrant, static_cast<uint32>(dop));
                r->store = new (std::nothrow) Join::MatchedPairStore();
                JoinRequire(r->store != nullptr, "matched pair store allocation");

                /* Enable 0x83 reception before START hits the wire. */
                PxCommEnableExtExchange(&r->comm, negFlow.FrameLimit());
                Wire::Put(r->frame, probeGrant.nonce, 8);
                Wire::Put(r->frame + 8, negFlow.Window(), 4);
                Wire::Put(r->frame + 12, negFlow.FrameLimit(), 4);
                PxCommSend(&r->comm, Wire::START, r->frame, 16);
                r->stage = 2;

                Join::JoinNodeConfig jcfg{};
                jcfg.policy = policy;
                jcfg.dop = static_cast<uint32_t>(dop);
                jcfg.localSlot = static_cast<uint32_t>(PxCommSlot());
                jcfg.isQc = true;
                jcfg.windowBytes = negFlow.Window();
                jcfg.frameLimit = negFlow.FrameLimit();
                jcfg.probeGrant = probeGrant;
                jcfg.buildGrant = buildGrant;
                jcfg.maxBuildBytes = Join::DEFAULT_MAX_BUILD_BYTES;
                jcfg.maxMatchedBytes = Join::DEFAULT_MAX_MATCHED_BYTES;

                Join::JoinRowSource bSrc = {
                    &r->buildScan, LiveScanCtx::PollRowCb, LiveScanCtx::OnAllEofCb, LiveScanCtx::WaitReadableCb
                };
                Join::JoinRowSource pSrc = {
                    &r->probeScan, LiveScanCtx::PollRowCb, LiveScanCtx::OnAllEofCb, LiveScanCtx::WaitReadableCb
                };
                Join::JoinWireIO wio = BuildLiveWireIO(r);

                const char* errPhase = nullptr;
                Join::JoinMetrics metrics{};
                const bool ok = Join::RunJoinNode(jcfg, router, wio, bSrc, pSrc, r->store, &metrics, &errPhase);
                JoinRequire(ok, errPhase ? errPhase : "join execution");
                r->stage = 4;

                /* Release BIND_RELATION lease first, then ACQUIRE lease. */
                EndJoinOwner(r->sockets->build.owner, Local::FINISH);
                EndJoinOwner(r->sockets->probe.owner, Local::FINISH);

                ereport(DEBUG1, (errmsg("DStore PX join exec=%lu G=%lu lanes=2x%u policy=%s "
                    "probe=%lu/%lu build=%lu/%lu replicated=%lu matched=%lu eos=%u/%u",
                    execution, metrics.readGeneration, metrics.dop,
                    metrics.policy == Dist::Policy::InnerBroadcastBuild ? "broadcast" : "repartition",
                    metrics.probeLocalRows, metrics.probeRemoteRows,
                    metrics.buildLocalRows, metrics.buildRemoteRows,
                    metrics.buildInsertedTotal, metrics.matchedRows,
                    metrics.buildEosDone, metrics.buildEosTotal)));

                px->active = true;
                px->swapped = swapped;
                px->outerHasResidualQual = info.outerHasResidualQual;
                px->innerHasResidualQual = info.innerHasResidualQual;
                px->sortByKey = info.sortByKey;
                px->sortDesc = info.sortDesc;
                px->outerKeyAttr = info.outerKeyAttr;
                px->innerKeyAttr = info.innerKeyAttr;
                px->execution = execution;
                px->windowBytes = negFlow.Window();
                px->frameBytes = negFlow.FrameLimit();
                px->planBytes = preparePlanBytes;
                px->outerScan = info.outerScan;
                px->innerScan = info.innerScan;
                if (IsA(info.outerScan, IndexOnlyScanState))
                    px->outerHeapSlot = MakeSingleTupleTableSlot(info.outerRel->rd_att);
                if (IsA(info.innerScan, IndexOnlyScanState))
                    px->innerHeapSlot = MakeSingleTupleTableSlot(info.innerRel->rd_att);
                px->resultStore = r->store;
                px->cursor = r->store->Begin();
                px->metrics = metrics;
                r->store = nullptr; /* Ownership transferred to px. */

                /* Register reset callback so malloc-backed slabs are guaranteed freed even on ERROR. */
                void* cbMem = MemoryContextAllocZero(js->ps.state->es_query_cxt, sizeof(MemoryContextCallback));
                MemoryContextCallback* cb = new (cbMem) MemoryContextCallback();
                cb->func = JoinStateResetCallback;
                cb->arg = std::shared_ptr<void>(std::shared_ptr<void>(), px);
                MemoryContextRegisterResetCallback(js->ps.state->es_query_cxt, cb);

                /* Preserve exact MergeJoin sort contract when intercepting MergeJoinState. */
                if (px->sortByKey && px->resultStore->PairCount() > 1) {
                    const uint64_t n = px->resultStore->PairCount();
                    SortedPairRef* refs = static_cast<SortedPairRef*>(malloc(sizeof(SortedPairRef) * n));
                    JoinRequire(refs != nullptr, "merge join sort buffer");
                    Join::MatchedPairStore::Cursor cur = px->resultStore->Begin();
                    uint64_t idx = 0;
                    const uint8_t* pData = nullptr;
                    const uint8_t* bData = nullptr;
                    uint16_t pLen = 0;
                    uint16_t bLen = 0;
                    while (px->resultStore->Next(&cur, &pData, &pLen, &bData, &bLen)) {
                        DstorePxPartial delta{};
                        bool matched = false;
                        const DstorePxPlan& keyPlan = swapped ? info.innerPlan : info.outerPlan;
                        if (!DstorePxAccumulate(keyPlan, pData, pLen, &delta, &matched) || delta.keyNull) {
                            free(refs);
                            JoinRequire(false, "merge join key decode");
                        }
                        refs[idx++] = {delta.key, pData, bData, pLen, bLen};
                    }
                    const bool desc = px->sortDesc;
                    std::sort(refs, refs + idx, [desc](const SortedPairRef& a, const SortedPairRef& b) {
                        return desc ? (a.key > b.key) : (a.key < b.key);
                    });
                    px->sortedRefs = refs;
                    px->sortedCount = idx;
                    px->sortedPos = 0;
                }

                CleanupLiveJoinRun(r, false);
                executed = true;
            }
        }
    }
    PG_CATCH();
    {
        AbortLiveJoinRun(r, js->ps.state->es_query_cxt);
    }
    PG_END_TRY();
    MemoryContextSwitchTo(savedCxt);
    return executed;
}

} // namespace

/* =========================================================================
 * Strong Participant Hook (overrides weak symbol in dstore_px_exec.cpp)
 * ========================================================================= */
bool PxExecuteRemoteJoin(PxComm* comm, uint64 execution, Oid firstRelid,
    const DstorePx::Token& firstGrant, const uint8* extBody, uint32 extLen)
{
    JoinRequire(comm != NULL && extBody != NULL && extLen > Join::JOIN_PREPARE_FIXED_BYTES,
        "remote join PREPARE body");

    LiveJoinRun* r = static_cast<LiveJoinRun*>(palloc0(sizeof(LiveJoinRun)));
    r->comm = *comm;
    r->execution = execution;
    r->stage = 1;
    r->isQc = false;
    r->probeGrant = firstGrant;

    MemoryContext saved = CurrentMemoryContext;
    PG_TRY();
    {
        Dist::Mapping peerMap{};
        JoinRequire(DecodeMapping(extBody, extLen, &peerMap), "remote join mapping");
        const uint8* ptr = extBody + 8;
        const Oid buildRelid = static_cast<Oid>(Wire::Get(ptr, 4));
        ptr += 4;
        VisitToken(r->buildGrant, [&](uint64_t& val) {
            val = Wire::Get(ptr, 8);
            ptr += 8;
        });
        const uint16 pPlanLen = static_cast<uint16>(Wire::Get(ptr, 2));
        const uint16 bPlanLen = static_cast<uint16>(Wire::Get(ptr + 2, 2));
        ptr += 4;
        JoinRequire(static_cast<uint32>(ptr - extBody) + pPlanLen + bPlanLen == extLen,
            "remote join plan length");

        DstorePxPlan probePlan{};
        DstorePxPlan buildPlan{};
        JoinRequire(DstorePxPlanDecode(ptr, pPlanLen, &probePlan) &&
            DstorePxPlanDecode(ptr + pPlanLen, bPlanLen, &buildPlan),
            "remote join plan decode");

        JoinRequire(peerMap.version == Dist::INT4_V1 &&
            (peerMap.policy == Dist::Policy::InnerRepartition ||
             peerMap.policy == Dist::Policy::InnerBroadcastBuild) &&
            peerMap.firstAttr == probePlan.groupAttr && peerMap.buildAttr == buildPlan.groupAttr &&
            firstGrant.local == firstGrant.remote && firstGrant.remote == peerMap.dop &&
            r->buildGrant.local == r->buildGrant.remote && r->buildGrant.remote == peerMap.dop &&
            firstGrant.owner == static_cast<uint64>(1 - PxCommSlot()) &&
            r->buildGrant.owner == firstGrant.owner &&
            r->buildGrant.execution == execution &&
            firstGrant.schema.db == probePlan.dbNode && firstGrant.schema.rel == probePlan.relNode &&
            firstGrant.schema.columns == probePlan.colCount &&
            r->buildGrant.schema.db == buildPlan.dbNode && r->buildGrant.schema.rel == buildPlan.relNode &&
            r->buildGrant.schema.columns == buildPlan.colCount,
            "remote join grants");

        for (unsigned i = 0; i < probePlan.colCount; ++i) {
            JoinRequire(firstGrant.schema.attrs[i] ==
                (static_cast<uint64>(probePlan.cols[i].type) | (static_cast<uint64>(probePlan.cols[i].nullable) << 8)),
                "remote probe V3 column");
        }
        for (unsigned i = 0; i < buildPlan.colCount; ++i) {
            JoinRequire(r->buildGrant.schema.attrs[i] ==
                (static_cast<uint64>(buildPlan.cols[i].type) | (static_cast<uint64>(buildPlan.cols[i].nullable) << 8)),
                "remote build V3 column");
        }

        /* Independent ACL + V3 catalog + INT4EQ/HASHINT4 signature checks on BOTH relations. */
        JoinRequire(firstRelid >= FirstNormalObjectId && buildRelid >= FirstNormalObjectId &&
            pg_class_aclcheck(firstRelid, GetUserId(), ACL_SELECT) == ACLCHECK_OK &&
            pg_class_aclcheck(buildRelid, GetUserId(), ACL_SELECT) == ACLCHECK_OK,
            "remote relation privileges");
        r->probeRel = heap_open(firstRelid, AccessShareLock);
        r->buildRel = heap_open(buildRelid, AccessShareLock);
        JoinRequire(DstorePxCheckRelation(probePlan, r->probeRel) &&
            DstorePxCheckRelation(buildPlan, r->buildRel),
            "remote relations or signatures");

        const Dist::Mapping localMap = {
            Dist::INT4_V1, peerMap.policy, static_cast<uint8_t>(firstGrant.remote),
            probePlan.groupAttr, buildPlan.groupAttr
        };
        Dist::Router router;
        JoinRequire(router.Bind(localMap, peerMap, firstGrant, &r->buildGrant), "remote router bind");

        /* Attach BOTH relations' remote lanes on independent JoinSockets. */
        r->sockets = BeginJoinSockets();
        AttachLanesBatch(r->sockets->probe, firstGrant, false);
        r->probeAttached = true;
        AttachLanesBatch(r->sockets->build, r->buildGrant, false);
        r->buildAttached = true;

        const uint32 window = JoinLimitBytes("dstore_px_window_kb");
        const uint32 frame = JoinLimitBytes("dstore_px_frame_kb");
        JoinRequire(Wire::Flow::ValidLimits(window, frame), "producer limits");
        Wire::Put(r->frame, firstGrant.nonce, 8);
        Wire::Put(r->frame + 8, firstGrant.remote, 8);
        Wire::Put(r->frame + 16, window, 4);
        Wire::Put(r->frame + 20, frame, 4);
        r->prepared = true;
        PxCommSend(&r->comm, Wire::READY, r->frame, 24);

        uint8 startOp = 0;
        uint32 startLen = 0;
        ReceiveJoinControlOnly(r, &startOp, &startLen);
        Wire::Flow accFlow{};
        JoinRequire(startOp == Wire::START && startLen == 16 &&
            Wire::Get(r->frame, 8) == firstGrant.nonce &&
            accFlow.Accept(window, frame, Wire::Get(r->frame + 8, 4), Wire::Get(r->frame + 12, 4)),
            "remote join START limits");

        PxCommEnableExtExchange(&r->comm, accFlow.FrameLimit());
        r->stage = 2;

        const uint32 dop = static_cast<uint32>(firstGrant.remote);
        r->buildScan.Init(&r->sockets->build, &buildPlan, r->buildGrant, dop);
        r->probeScan.Init(&r->sockets->probe, &probePlan, firstGrant, dop);
        r->store = new (std::nothrow) Join::MatchedPairStore();
        JoinRequire(r->store != nullptr, "remote matched store allocation");

        Join::JoinNodeConfig jcfg{};
        jcfg.policy = peerMap.policy;
        jcfg.dop = dop;
        jcfg.localSlot = static_cast<uint32_t>(PxCommSlot());
        jcfg.isQc = false;
        jcfg.windowBytes = accFlow.Window();
        jcfg.frameLimit = accFlow.FrameLimit();
        jcfg.probeGrant = firstGrant;
        jcfg.buildGrant = r->buildGrant;
        jcfg.maxBuildBytes = Join::DEFAULT_MAX_BUILD_BYTES;
        jcfg.maxMatchedBytes = Join::DEFAULT_MAX_MATCHED_BYTES;

        Join::JoinRowSource bSrc = {
            &r->buildScan, LiveScanCtx::PollRowCb, LiveScanCtx::OnAllEofCb, LiveScanCtx::WaitReadableCb
        };
        Join::JoinRowSource pSrc = {
            &r->probeScan, LiveScanCtx::PollRowCb, LiveScanCtx::OnAllEofCb, LiveScanCtx::WaitReadableCb
        };
        Join::JoinWireIO wio = BuildLiveWireIO(r);

        const char* errPhase = nullptr;
        const bool ok = Join::RunJoinNode(jcfg, router, wio, bSrc, pSrc, r->store, nullptr, &errPhase);
        JoinRequire(ok, errPhase ? errPhase : "remote join execution");

        CleanupLiveJoinRun(r, true);
    }
    PG_CATCH();
    {
        AbortLiveJoinRun(r, saved);
    }
    PG_END_TRY();
    return true;
}

/* =========================================================================
 * Public SQL / Executor / Explain Entrypoints
 * ========================================================================= */
bool DstorePxJoinCheckQuery(const Query* q)
{
    if (!q || !IsA(q, Query) || q->commandType != CMD_SELECT || q->utilityStmt ||
        q->resultRelation || q->resultRelations || q->hasModifyingCTE || q->returningList ||
        q->hasWindowFuncs || q->hasTargetSRFs || q->hasSubLinks || q->hasRecursive ||
        q->hasSynonyms || q->cteList || q->windowClause || q->setOperations ||
        q->has_uservar || q->has_rotate || q->hasForUpdate || q->rowMarks || q->hasRowSecurity ||
        !q->jointree || !IsA(q->jointree, FromExpr))
        return false;

    Index rt1 = 0;
    Index rt2 = 0;
    Node* joinQuals = nullptr;
    const int nfrom = list_length(q->jointree->fromlist);
    if (nfrom == 1) {
        const Node* item = reinterpret_cast<const Node*>(linitial(q->jointree->fromlist));
        if (!item || !IsA(item, JoinExpr))
            return false;
        const JoinExpr* j = reinterpret_cast<const JoinExpr*>(item);
        if (j->jointype != JOIN_INNER || !j->larg || !j->rarg ||
            !IsA(j->larg, RangeTblRef) || !IsA(j->rarg, RangeTblRef))
            return false;
        rt1 = reinterpret_cast<const RangeTblRef*>(j->larg)->rtindex;
        rt2 = reinterpret_cast<const RangeTblRef*>(j->rarg)->rtindex;
        if (rt1 == 0 || rt2 == 0 || rt1 == rt2)
            return false;
        const int nrte = list_length(q->rtable);
        if (nrte != (j->rtindex ? 3 : 2))
            return false;
        if (j->rtindex) {
            if (j->rtindex < 1 || j->rtindex > nrte)
                return false;
            const RangeTblEntry* jrte = reinterpret_cast<const RangeTblEntry*>(list_nth(q->rtable, j->rtindex - 1));
            if (!jrte || jrte->rtekind != RTE_JOIN || jrte->jointype != JOIN_INNER ||
                jrte->security_barrier || jrte->securityQuals || jrte->lateral)
                return false;
        }
        joinQuals = j->quals;
    } else if (nfrom == 2) {
        if (list_length(q->rtable) != 2)
            return false;
        const Node* a = reinterpret_cast<const Node*>(linitial(q->jointree->fromlist));
        const Node* b = reinterpret_cast<const Node*>(lsecond(q->jointree->fromlist));
        if (!a || !b || !IsA(a, RangeTblRef) || !IsA(b, RangeTblRef))
            return false;
        rt1 = reinterpret_cast<const RangeTblRef*>(a)->rtindex;
        rt2 = reinterpret_cast<const RangeTblRef*>(b)->rtindex;
        if (rt1 == 0 || rt2 == 0 || rt1 == rt2)
            return false;
    } else {
        return false;
    }

    const Index nrte = static_cast<Index>(list_length(q->rtable));
    if (rt1 < 1 || rt1 > nrte || rt2 < 1 || rt2 > nrte)
        return false;
    const RangeTblEntry* rte1 = reinterpret_cast<const RangeTblEntry*>(list_nth(q->rtable, rt1 - 1));
    const RangeTblEntry* rte2 = reinterpret_cast<const RangeTblEntry*>(list_nth(q->rtable, rt2 - 1));
    if (!ValidJoinRte(rte1) || !ValidJoinRte(rte2))
        return false;

    int att1 = 0;
    int att2 = 0;
    if (!FindInt4EquiJoinInExpr(q, joinQuals, rt1, rt2, &att1, &att2) &&
        !FindInt4EquiJoinInExpr(q, q->jointree->quals, rt1, rt2, &att1, &att2))
        return false;

    if (contain_volatile_functions(reinterpret_cast<Node*>(q->jointree)) ||
        contain_volatile_functions(reinterpret_cast<Node*>(q->targetList)) ||
        contain_volatile_functions(q->havingQual))
        return false;

    /* Verify BOTH relations are permanent non-partitioned DStore V3 tables with INT4 keys. */
    Relation rel1 = try_relation_open(rte1->relid, NoLock);
    if (!rel1)
        return false;
    DstorePxPlan p1{};
    const bool ok1 = PopulateV3Source(rel1, p1) && att1 > 0 && att1 <= p1.colCount &&
        p1.cols[att1 - 1].type == PX_I4;
    relation_close(rel1, NoLock);
    if (!ok1)
        return false;

    Relation rel2 = try_relation_open(rte2->relid, NoLock);
    if (!rel2)
        return false;
    DstorePxPlan p2{};
    const bool ok2 = PopulateV3Source(rel2, p2) && att2 > 0 && att2 <= p2.colCount &&
        p2.cols[att2 - 1].type == PX_I4;
    relation_close(rel2, NoLock);
    return ok2;
}

bool DstorePxJoinNext(DstorePxJoinState* px, JoinState* js, TupleTableSlot** outSlot)
{
    if (!px || !js || !outSlot)
        return false;
    if (!px->evaluated) {
        px->evaluated = true;
        PlannedStmt* stmt = js->ps.state ? js->ps.state->es_plannedstmt : NULL;
        int dop = 0;
        if (!stmt || stmt->dstorePxEligible != 2 || !JoinSessionEligible(&dop, nullptr, nullptr))
            return false;
        JoinPlanInfo info{};
        if (!ExtractJoinPlanInfo(stmt, js->ps.state->es_param_list_info, js, &info))
            return false;
        if (!CoordinateJoin(px, js, info, dop))
            return false;
    }
    if (!px->active)
        return false;

    ExprContext* econtext = js->ps.ps_ExprContext;
    List* joinqual = js->joinqual;
    List* otherqual = js->ps.qual;

    for (;;) {
        CHECK_FOR_INTERRUPTS();
        const uint8_t* pData = nullptr;
        const uint8_t* bData = nullptr;
        uint16_t pLen = 0;
        uint16_t bLen = 0;
        if (px->sortedRefs) {
            if (px->sortedPos >= px->sortedCount) {
                *outSlot = NULL;
                return true;
            }
            const SortedPairRef& ref = static_cast<const SortedPairRef*>(px->sortedRefs)[px->sortedPos++];
            pData = ref.probeData;
            pLen = ref.probeLen;
            bData = ref.buildData;
            bLen = ref.buildLen;
        } else {
            if (!px->resultStore || !px->resultStore->Next(&px->cursor, &pData, &pLen, &bData, &bLen)) {
                *outSlot = NULL;
                return true;
            }
        }

        const uint8_t* outerRaw = px->swapped ? bData : pData;
        const uint16_t outerLen = px->swapped ? bLen : pLen;
        const uint8_t* innerRaw = px->swapped ? pData : bData;
        const uint16_t innerLen = px->swapped ? pLen : bLen;

        ResetExprContext(econtext);

        bool outerOk = true;
        TupleTableSlot* outerSlot = MaterializeScanSlot(px->outerScan, px->outerHeapSlot,
            &px->outerTup, px->outerTupleBuf, px->outerTupleCap, outerRaw, outerLen,
            px->outerHasResidualQual, &outerOk);
        if (!outerOk)
            continue;

        bool innerOk = true;
        TupleTableSlot* innerSlot = MaterializeScanSlot(px->innerScan, px->innerHeapSlot,
            &px->innerTup, px->innerTupleBuf, px->innerTupleCap, innerRaw, innerLen,
            px->innerHasResidualQual, &innerOk);
        if (!innerOk)
            continue;

        econtext->ecxt_outertuple = outerSlot;
        econtext->ecxt_innertuple = innerSlot;

        if (joinqual != NIL && !ExecQual(joinqual, econtext, false))
            continue;
        if (otherqual != NIL && !ExecQual(otherqual, econtext, false))
            continue;

        ExprDoneCond isDone;
        TupleTableSlot* result = ExecProject(js->ps.ps_ProjInfo, &isDone);
        if (isDone != ExprEndResult) {
            *outSlot = result;
            return true;
        }
    }
}

void DstorePxJoinRewind(DstorePxJoinState* px, JoinState* js)
{
    if (!px || !px->active)
        return;
    if (js && js->ps.chgParam != NULL)
        ereport(ERROR, (errmsg("DStore PX join cannot change parameters on rescan")));
    if (px->sortedRefs)
        px->sortedPos = 0;
    else if (px->resultStore)
        px->cursor = px->resultStore->Begin();
}

void DstorePxJoinEnd(DstorePxJoinState* px)
{
    if (!px)
        return;
    if (px->outerScan && px->outerScan->ss_ScanTupleSlot)
        (void)ExecClearTuple(px->outerScan->ss_ScanTupleSlot);
    if (px->innerScan && px->innerScan->ss_ScanTupleSlot)
        (void)ExecClearTuple(px->innerScan->ss_ScanTupleSlot);
    if (px->outerHeapSlot) {
        ExecDropSingleTupleTableSlot(px->outerHeapSlot);
        px->outerHeapSlot = NULL;
    }
    if (px->innerHeapSlot) {
        ExecDropSingleTupleTableSlot(px->innerHeapSlot);
        px->innerHeapSlot = NULL;
    }
    if (px->sortedRefs) {
        free(px->sortedRefs);
        px->sortedRefs = NULL;
        px->sortedCount = 0;
        px->sortedPos = 0;
    }
    if (px->resultStore) {
        px->resultStore->Destroy();
        delete px->resultStore;
        px->resultStore = NULL;
    }
    if (px->outerTupleBuf) {
        free(px->outerTupleBuf);
        px->outerTupleBuf = NULL;
        px->outerTupleCap = 0;
    }
    if (px->innerTupleBuf) {
        free(px->innerTupleBuf);
        px->innerTupleBuf = NULL;
        px->innerTupleCap = 0;
    }
}

void DstorePxJoinExplain(ExplainState* es, QueryDesc* desc)
{
    if (!es || !desc || !desc->plannedstmt || desc->plannedstmt->dstorePxEligible != 2)
        return;
    int dop = 0;
    int mode = DSTORE_PX_OFF;
    const char* reason = nullptr;
    if (!JoinSessionEligible(&dop, &mode, &reason)) {
        if (mode != DSTORE_PX_OFF && reason)
            ExplainPropertyText("DStore PX", reason, es);
        return;
    }

    /* Walk down Limit / Sort / Agg / Group / Unique / Material / Result to the JoinState. */
    PlanState* node = desc->planstate;
    for (int depth = 0; depth < 8 && node != NULL; ++depth) {
        if (IsA(node, HashJoinState) || IsA(node, NestLoopState) || IsA(node, MergeJoinState))
            break;
        if (IsA(node, LimitState) || IsA(node, SortState) || IsA(node, AggState) ||
            IsA(node, GroupState) || IsA(node, UniqueState) || IsA(node, MaterialState) ||
            (IsA(node, ResultState) && outerPlanState(node) != NULL)) {
            node = outerPlanState(node);
        } else {
            break;
        }
    }
    if (!node)
        return;

    const DstorePxJoinState* px = NULL;
    JoinState* js = NULL;
    if (IsA(node, HashJoinState)) {
        px = &reinterpret_cast<const DstorePxHashJoinState*>(node)->px;
        js = &reinterpret_cast<HashJoinState*>(node)->js;
    } else if (IsA(node, NestLoopState)) {
        px = &reinterpret_cast<const DstorePxNestLoopState*>(node)->px;
        js = &reinterpret_cast<NestLoopState*>(node)->js;
    } else if (IsA(node, MergeJoinState)) {
        px = &reinterpret_cast<const DstorePxMergeJoinState*>(node)->px;
        js = &reinterpret_cast<MergeJoinState*>(node)->js;
    } else {
        return;
    }

    if (!es->analyze) {
        JoinPlanInfo info{};
        if (!ExtractJoinPlanInfo(desc->plannedstmt, desc->params, js, &info)) {
            ExplainPropertyText("DStore PX", "LOCAL (join plan checks)", es);
            return;
        }
        const int pm = JoinPolicyGuc();
        const char* pName = (pm == 2) ? "InnerBroadcastBuild" : (pm == 1 ? "InnerRepartition" : "Auto");
        ExplainPropertyText("DStore PX Candidate", "PX Join (eligible)", es);
        ExplainPropertyInteger("DStore PX Requested DOP Per Node", dop, es);
        ExplainPropertyText("DStore PX Join Policy", pName, es);
        return;
    }

    const char* execPath = px->active ? "Cross-instance"
        : (px->drained ? "Local (participant draining or unavailable)" : "No PX execution");
    ExplainPropertyText("DStore PX Execution", execPath, es);
    if (!px->active)
        return;

    const Join::JoinMetrics& m = px->metrics;
    const char* policyName = (m.policy == Dist::Policy::InnerBroadcastBuild)
        ? "InnerBroadcastBuild" : "InnerRepartition";
    char buildEosBuf[48];
    char probeEosBuf[48];
    int rc = snprintf_s(buildEosBuf, sizeof(buildEosBuf), sizeof(buildEosBuf) - 1, "%u/%u",
        m.buildEosDone, m.buildEosTotal);
    securec_check_ss(rc, "", "");
    rc = snprintf_s(probeEosBuf, sizeof(probeEosBuf), sizeof(probeEosBuf) - 1, "%u/%u",
        m.probeEosDone, m.probeEosTotal);
    securec_check_ss(rc, "", "");

    ExplainPropertyText("DStore PX Join Policy", policyName, es);
    ExplainPropertyInteger("DStore PX Requested DOP Per Node", static_cast<int>(m.dop), es);
    ExplainPropertyLong("DStore PX Read Generation", static_cast<long>(m.readGeneration), es);
    ExplainPropertyLong("DStore PX Probe Rows", static_cast<long>(m.probeLocalRows + m.probeRemoteRows), es);
    ExplainPropertyLong("DStore PX Probe Local Rows", static_cast<long>(m.probeLocalRows), es);
    ExplainPropertyLong("DStore PX Probe Remote Rows", static_cast<long>(m.probeRemoteRows), es);
    ExplainPropertyLong("DStore PX Build Rows", static_cast<long>(m.buildLocalRows + m.buildRemoteRows), es);
    ExplainPropertyLong("DStore PX Build Local Rows", static_cast<long>(m.buildLocalRows), es);
    ExplainPropertyLong("DStore PX Build Remote Rows", static_cast<long>(m.buildRemoteRows), es);
    ExplainPropertyLong("DStore PX Build Non-Null Rows", static_cast<long>(m.buildNonNullTotal), es);
    ExplainPropertyLong("DStore PX Build Replicated Rows", static_cast<long>(m.buildInsertedTotal), es);
    ExplainPropertyLong("DStore PX Probe Remote Bytes", static_cast<long>(m.probeRemoteBytes), es);
    ExplainPropertyLong("DStore PX Null Dropped", static_cast<long>(m.probeNullDropped + m.buildNullDropped), es);
    ExplainPropertyLong("DStore PX Matched Rows", static_cast<long>(m.matchedRows), es);
    ExplainPropertyLong("DStore PX Exchange Sent Batches", static_cast<long>(m.xchgSentBatches), es);
    ExplainPropertyLong("DStore PX Exchange Sent Bytes", static_cast<long>(m.xchgSentBytes), es);
    ExplainPropertyLong("DStore PX Exchange Recv Batches", static_cast<long>(m.xchgRecvBatches), es);
    ExplainPropertyLong("DStore PX Exchange Recv Bytes", static_cast<long>(m.xchgRecvBytes), es);
    ExplainPropertyText("DStore PX Build EOS Matrix", buildEosBuf, es);
    ExplainPropertyText("DStore PX Probe EOS Matrix", probeEosBuf, es);
    ExplainPropertyInteger("DStore PX Window Bytes", static_cast<int>(px->windowBytes), es);
    ExplainPropertyInteger("DStore PX Frame Limit", static_cast<int>(px->frameBytes), es);
    ExplainPropertyInteger("DStore PX Plan Bytes", static_cast<int>(px->planBytes), es);
}

#endif /* OG_DSTORE_MULTIWRITE_V3 */
