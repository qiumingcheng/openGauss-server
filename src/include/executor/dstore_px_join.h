/* SPDX-License-Identifier: MulanPSL-2.0
 * PX-11 Same-Root Multi-Table Equi-Inner Join:
 *   - Dual-Redistribute (Policy::InnerRepartition)
 *   - Small-Table Broadcast (Policy::InnerBroadcastBuild)
 * Reuses frozen DstorePxDistribution::Router, DstorePxExchange::DuplexPump,
 * and DStore BIND_RELATION (11) without altering any node ABI or v1 path.
 */
#ifndef OG_DSTORE_PX_JOIN_H
#define OG_DSTORE_PX_JOIN_H
#ifdef OG_DSTORE_MULTIWRITE_V3

#include "executor/dstore_px_exchange.h"
#include "nodes/execnodes.h"
#include <stddef.h>
#include <stdint.h>

struct ExplainState;
struct QueryDesc;
struct Query;

namespace DstorePxJoin {

constexpr size_t DEFAULT_MAX_BUILD_BYTES = 64ULL * 1024ULL * 1024ULL;
constexpr size_t DEFAULT_MAX_MATCHED_BYTES = 256ULL * 1024ULL * 1024ULL;

constexpr uint32_t JOIN_DATA_MAGIC = 0x4A4E4431U;    /* "JND1" */
constexpr uint32_t JOIN_SUMMARY_MAGIC = 0x4A4E5331U; /* "JNS1" */
constexpr uint32_t JOIN_DATA_HDR_BYTES = 12;
constexpr uint32_t JOIN_SUMMARY_BYTES = 60;
constexpr uint32_t JOIN_PREPARE_FIXED_BYTES = 8 + 4 + 8 * DstorePx::TOKEN_WORDS + 4;

struct JoinMetrics {
    DstorePxDistribution::Policy policy;
    uint64_t readGeneration;
    uint32_t dop;
    uint64_t probeLocalRows;
    uint64_t probeRemoteRows;
    uint64_t buildLocalRows;
    uint64_t buildRemoteRows;
    uint64_t buildNonNullTotal;
    uint64_t buildInsertedTotal;
    uint64_t probeNullDropped;
    uint64_t buildNullDropped;
    uint64_t matchedRows;
    uint64_t probeRemoteBytes;
    uint64_t xchgSentBatches;
    uint64_t xchgSentBytes;
    uint64_t xchgRecvBatches;
    uint64_t xchgRecvBytes;
    uint32_t buildEosDone;
    uint32_t buildEosTotal;
    uint32_t probeEosDone;
    uint32_t probeEosTotal;
};

struct JoinSummary {
    uint64_t remoteBuildScanned;
    uint64_t remoteBuildNonNull;
    uint64_t remoteBuildInserted;
    uint64_t remoteBuildNullDropped;
    uint64_t remoteProbeNullDropped;
    uint64_t remoteMatchedPairs;
    uint32_t remoteBuildEosDone;
    uint32_t remoteProbeEosDone;
};

void EncodeJoinDataHeader(uint8_t* out12, uint32_t pairCount, uint32_t payloadBytes);
bool DecodeJoinDataHeader(const uint8_t* in, uint32_t len, uint32_t* pairCount, uint32_t* payloadBytes);

void EncodeJoinSummary(uint8_t* out60, const JoinSummary& s);
bool DecodeJoinSummary(const uint8_t* in, uint32_t len, JoinSummary* out);

/* dop independent per-target bucket-chain hash tables keyed by int32_t
 * (hash_uint32), storing raw build tuple payloads in contiguous arenas bounded
 * across all local partitions by maxBuildBytes (fail-closed on OOM/cap). */
class PartitionBuildTables {
public:
    PartitionBuildTables() = default;
    ~PartitionBuildTables() { Destroy(); }
    PartitionBuildTables(const PartitionBuildTables&) = delete;
    PartitionBuildTables& operator=(const PartitionBuildTables&) = delete;

    bool Init(uint32_t dop, uint32_t localSlot, size_t maxBuildBytes = DEFAULT_MAX_BUILD_BYTES);
    void Destroy();

    bool Insert(uint32_t targetLane, int32_t key, const uint8_t* payload, uint16_t payloadLen);
    bool Probe(uint32_t targetLane, int32_t key,
        bool (*onMatch)(void* ctx, const uint8_t* buildData, uint16_t buildLen), void* ctx) const;

    uint32_t Dop() const { return m_dop; }
    uint64_t TotalInserted() const { return m_totalInserted; }
    uint64_t PartitionInserted(uint32_t localIdx) const
    {
        return localIdx < m_dop ? m_parts[localIdx].entryCount : 0;
    }
    size_t UsedBytes() const { return m_usedBytes; }
    size_t MaxBuildBytes() const { return m_maxBuildBytes; }

private:
    struct Entry {
        int32_t key;
        uint32_t payloadOffset;
        uint16_t payloadLen;
        uint16_t reserved;
        uint32_t next; /* 0 = end of chain, else 1-based index in entries[] */
    };
    struct Partition {
        uint32_t* buckets;
        Entry* entries;
        uint8_t* arena;
        uint32_t bucketCount;
        uint32_t entryCount;
        uint32_t entryCap;
        size_t arenaUsed;
        size_t arenaCap;
    };

    bool ReserveBytes(size_t add);
    bool EnsureBuckets(Partition& p, uint32_t minBuckets);
    bool EnsureEntries(Partition& p);
    bool EnsureArena(Partition& p, uint16_t need);

    uint32_t m_dop = 0;
    uint32_t m_localSlot = 0;
    size_t m_maxBuildBytes = 0;
    size_t m_usedBytes = 0;
    uint64_t m_totalInserted = 0;
    Partition m_parts[DstorePxExchange::MAX_LOCAL_SOURCES] = {};
};

/* Slab-backed storage for matched (probeLen:u16, buildLen:u16, probeBytes, buildBytes)
 * pairs with bounded memory cap and O(1) cursor rewind. */
class MatchedPairStore {
public:
    struct Cursor {
        const void* slab;
        uint32_t offset;
    };

    MatchedPairStore() = default;
    ~MatchedPairStore() { Destroy(); }
    MatchedPairStore(const MatchedPairStore&) = delete;
    MatchedPairStore& operator=(const MatchedPairStore&) = delete;

    bool Init(size_t maxBytes = DEFAULT_MAX_MATCHED_BYTES);
    void Destroy();

    bool Append(const uint8_t* probeData, uint16_t probeLen,
        const uint8_t* buildData, uint16_t buildLen);

    Cursor Begin() const;
    bool Next(Cursor* cur, const uint8_t** probeData, uint16_t* probeLen,
        const uint8_t** buildData, uint16_t* buildLen) const;

    uint64_t PairCount() const { return m_pairCount; }
    size_t UsedBytes() const { return m_usedBytes; }

private:
    struct Slab {
        Slab* next;
        uint32_t used;
        uint32_t cap;
        uint8_t* data;
    };

    Slab* m_head = nullptr;
    Slab* m_tail = nullptr;
    uint64_t m_pairCount = 0;
    size_t m_usedBytes = 0;
    size_t m_maxBytes = 0;
    bool m_initialized = false;
};

struct JoinNodeConfig {
    DstorePxDistribution::Policy policy;
    uint32_t dop;
    uint32_t localSlot;
    bool isQc;
    uint32_t windowBytes;
    uint32_t frameLimit;
    DstorePx::Token probeGrant;
    DstorePx::Token buildGrant;
    size_t maxBuildBytes;   /* 0 -> DEFAULT_MAX_BUILD_BYTES */
    size_t maxMatchedBytes; /* 0 -> DEFAULT_MAX_MATCHED_BYTES */
};

struct JoinRowSource {
    void* ctx;
    /* Returns >0 if a row was read (passedFilter=true -> outRow populated;
     * passedFilter=false -> row counted as scanned and filtered out) or eof set;
     * 0 if no row ready yet (non-blocking); <0 on error. */
    int (*pollRow)(void* ctx, uint32_t laneIdx, bool* eof, bool* passedFilter,
        DstorePxExchange::RawTupleRef* outRow);
    bool (*onAllLanesEof)(void* ctx);
    int (*waitReadable)(void* ctx, uint32_t waitMs);
};

struct JoinWireIO {
    void* ctx;
    bool (*sendExt)(void* ctx, uint8_t extOp, const void* body, uint32_t size, bool more);
    bool (*sendV1)(void* ctx, uint8_t op, const void* body, uint32_t size, bool more);
    /* Returns >0 if frame received, 0 on timeout/no frame, <0 on error. */
    int (*tryRecvAny)(void* ctx, uint8_t* version, uint8_t* opcode,
        void* buf, uint32_t capacity, uint32_t* size, uint32_t waitMs);
    bool (*isCancelled)(void* ctx);
    void (*onPeerCancel)(void* ctx, const uint8_t* body, uint32_t size);
    void (*onPeerFailure)(void* ctx, const uint8_t* body, uint32_t size);
    void (*onBeforeClosed)(void* ctx);
};

/* Transport-abstracted 3-phase distributed equi-inner join engine shared verbatim
 * by offline Release/ASan C++ tests and live openGauss libcomm execution. */
bool RunJoinNode(const JoinNodeConfig& cfg, const DstorePxDistribution::Router& router,
    const JoinWireIO& wire, const JoinRowSource& buildSrc, const JoinRowSource& probeSrc,
    MatchedPairStore* outMatched, JoinMetrics* outMetrics, const char** errPhase = nullptr);

} // namespace DstorePxJoin

/* Zero-ABI executor extensions: only ExecInit*Join allocates these wrappers. */
struct DstorePxJoinState {
    bool evaluated;
    bool active;
    bool drained;
    bool swapped; /* true when logical probe=inner, build=outer */
    bool outerHasResidualQual;
    bool innerHasResidualQual;
    bool sortByKey;
    bool sortDesc;
    uint32_t outerKeyAttr;
    uint32_t innerKeyAttr;
    uint64_t execution;
    uint32_t windowBytes;
    uint32_t frameBytes;
    uint32_t planBytes;
    ScanState* outerScan;
    ScanState* innerScan;
    TupleTableSlot* outerHeapSlot;
    TupleTableSlot* innerHeapSlot;
    uint8* outerTupleBuf;
    uint32_t outerTupleCap;
    uint8* innerTupleBuf;
    uint32_t innerTupleCap;
    HeapTupleData outerTup;
    HeapTupleData innerTup;
    DstorePxJoin::MatchedPairStore* resultStore;
    DstorePxJoin::MatchedPairStore::Cursor cursor;
    void* sortedRefs;
    uint64_t sortedCount;
    uint64_t sortedPos;
    DstorePxJoin::JoinMetrics metrics;
};

struct DstorePxHashJoinState {
    HashJoinState base;
    DstorePxJoinState px;
};

struct DstorePxNestLoopState {
    NestLoopState base;
    DstorePxJoinState px;
};

struct DstorePxMergeJoinState {
    MergeJoinState base;
    DstorePxJoinState px;
};

bool DstorePxJoinCheckQuery(const Query* query);
bool DstorePxJoinNext(DstorePxJoinState* px, JoinState* js, TupleTableSlot** outSlot);
void DstorePxJoinRewind(DstorePxJoinState* px, JoinState* js);
void DstorePxJoinEnd(DstorePxJoinState* px);
void DstorePxJoinExplain(ExplainState* es, QueryDesc* desc);

#endif /* OG_DSTORE_MULTIWRITE_V3 */
#endif /* OG_DSTORE_PX_JOIN_H */
