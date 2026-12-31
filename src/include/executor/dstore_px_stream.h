/* SPDX-License-Identifier: MulanPSL-2.0
 * DStore PX Native Distributed Streaming Plan Engine.
 *
 * Reuses openGauss native SMP T_Stream planner/executor/serialization and
 * DStore same-root multi-relation read views (PxAcquire + PxBindRelation)
 * + libcomm 0x83 full-duplex transport. Zero new NodeTags, zero PGXC hacks,
 * default off (dstore_px_stream_mode = off).
 */
#ifndef OG_DSTORE_PX_STREAM_H
#define OG_DSTORE_PX_STREAM_H

#include <stddef.h>
#include <stdint.h>

namespace DstorePxStreamCore {

constexpr uint16_t BROADCAST_TARGET_SMP = 0xFFFFU;
constexpr uint32_t MAX_STREAM_SCANS = 8;
constexpr uint32_t MAX_STREAM_DOP = 8;
constexpr uint32_t BATCH_TARGET_BYTES = 32 * 1024;
constexpr size_t LOCAL_QUEUE_SOFT_BYTES = 8ULL * 1024ULL * 1024ULL;
constexpr size_t MAX_REMOTE_BUFFER_BYTES = 256ULL * 1024ULL * 1024ULL;
constexpr uint32_t STREAM_PLAN_MAGIC = 0x50585331U; /* "PXS1" */
constexpr uint32_t STREAM_PREPARE_HDR_BYTES = 48;
constexpr uint32_t STREAM_DATA_HDR_BYTES = 12;
constexpr uint32_t STREAM_EOS_BYTES = 12;
constexpr uint32_t STREAM_READY_BYTES = 16;
constexpr uint32_t STREAM_STOP_BYTES = 12;
constexpr uint32_t STREAM_ERROR_HDR_BYTES = 10;

struct RouteTarget {
    uint32_t node;
    uint32_t smp;
};

/* Deterministic cross-node hash routing (SplitMix64 avalanche on openGauss
 * native multi-type hashValue; NULL keys deterministically hash to 0 -> slot 0). */
inline RouteTarget RouteHash(uint64_t hashValue, uint32_t numNodes, uint32_t consumerDop)
{
    if (numNodes == 0 || consumerDop == 0)
        return {0, 0};
    uint64_t x = hashValue;
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    const uint32_t total = numNodes * consumerDop;
    const uint32_t slot = static_cast<uint32_t>(x % total);
    return {slot / consumerDop, slot % consumerDop};
}

inline void PutLE(uint8_t* dst, uint64_t v, size_t n)
{
    for (size_t i = 0; i < n; ++i)
        dst[i] = static_cast<uint8_t>((v >> (i * 8)) & 0xFFU);
}

inline uint64_t GetLE(const uint8_t* src, size_t n)
{
    uint64_t v = 0;
    for (size_t i = 0; i < n; ++i)
        v |= static_cast<uint64_t>(src[i]) << (i * 8);
    return v;
}

struct PrepareHeader {
    uint32_t magic;
    uint16_t numScans;
    uint16_t pxDop;
    uint32_t topGatherNodeId;
    uint32_t planCompBytes;
    uint32_t planRawBytes;
    uint32_t paramBytes;
    uint32_t scanMetaBytes;
    uint32_t windowBytes;
    uint32_t frameBytes;
    uint32_t totalChunks;
    uint64_t queryId;
};

inline void EncodePrepareHeader(uint8_t* out48, const PrepareHeader& h)
{
    PutLE(out48 + 0, h.magic, 4);
    PutLE(out48 + 4, h.numScans, 2);
    PutLE(out48 + 6, h.pxDop, 2);
    PutLE(out48 + 8, h.topGatherNodeId, 4);
    PutLE(out48 + 12, h.planCompBytes, 4);
    PutLE(out48 + 16, h.planRawBytes, 4);
    PutLE(out48 + 20, h.paramBytes, 4);
    PutLE(out48 + 24, h.scanMetaBytes, 4);
    PutLE(out48 + 28, h.windowBytes, 4);
    PutLE(out48 + 32, h.frameBytes, 4);
    PutLE(out48 + 36, h.totalChunks, 4);
    PutLE(out48 + 40, h.queryId, 8);
}

inline bool DecodePrepareHeader(const uint8_t* in, uint32_t len, PrepareHeader* h)
{
    if (!in || !h || len != STREAM_PREPARE_HDR_BYTES)
        return false;
    h->magic = static_cast<uint32_t>(GetLE(in + 0, 4));
    h->numScans = static_cast<uint16_t>(GetLE(in + 4, 2));
    h->pxDop = static_cast<uint16_t>(GetLE(in + 6, 2));
    h->topGatherNodeId = static_cast<uint32_t>(GetLE(in + 8, 4));
    h->planCompBytes = static_cast<uint32_t>(GetLE(in + 12, 4));
    h->planRawBytes = static_cast<uint32_t>(GetLE(in + 16, 4));
    h->paramBytes = static_cast<uint32_t>(GetLE(in + 20, 4));
    h->scanMetaBytes = static_cast<uint32_t>(GetLE(in + 24, 4));
    h->windowBytes = static_cast<uint32_t>(GetLE(in + 28, 4));
    h->frameBytes = static_cast<uint32_t>(GetLE(in + 32, 4));
    h->totalChunks = static_cast<uint32_t>(GetLE(in + 36, 4));
    h->queryId = GetLE(in + 40, 8);
    return h->magic == STREAM_PLAN_MAGIC && h->numScans >= 1 && h->numScans <= MAX_STREAM_SCANS &&
        h->pxDop >= 1 && h->pxDop <= MAX_STREAM_DOP && h->topGatherNodeId > 0 &&
        h->planCompBytes > 0 && h->planRawBytes > 0 && h->totalChunks >= 1;
}

struct DataFrameHeader {
    uint32_t planNodeId;
    uint16_t targetSmp; /* 0xFFFF => broadcast fan-out to all local consumers */
    uint16_t srcSmp;
    uint16_t flags;
    uint16_t tupleCount;
};

inline void EncodeDataHeader(uint8_t* out12, const DataFrameHeader& h)
{
    PutLE(out12 + 0, h.planNodeId, 4);
    PutLE(out12 + 4, h.targetSmp, 2);
    PutLE(out12 + 6, h.srcSmp, 2);
    PutLE(out12 + 8, h.flags, 2);
    PutLE(out12 + 10, h.tupleCount, 2);
}

inline bool DecodeDataHeader(const uint8_t* in, uint32_t len, DataFrameHeader* h)
{
    if (!in || !h || len < STREAM_DATA_HDR_BYTES)
        return false;
    h->planNodeId = static_cast<uint32_t>(GetLE(in + 0, 4));
    h->targetSmp = static_cast<uint16_t>(GetLE(in + 4, 2));
    h->srcSmp = static_cast<uint16_t>(GetLE(in + 6, 2));
    h->flags = static_cast<uint16_t>(GetLE(in + 8, 2));
    h->tupleCount = static_cast<uint16_t>(GetLE(in + 10, 2));
    return h->planNodeId > 0 && h->tupleCount > 0;
}

struct EosFrame {
    uint32_t planNodeId;
    uint16_t srcSmp;
    uint16_t targetSmp;
    uint32_t flags;
};

inline void EncodeEosFrame(uint8_t* out12, const EosFrame& f)
{
    PutLE(out12 + 0, f.planNodeId, 4);
    PutLE(out12 + 4, f.srcSmp, 2);
    PutLE(out12 + 6, f.targetSmp, 2);
    PutLE(out12 + 8, f.flags, 4);
}

inline bool DecodeEosFrame(const uint8_t* in, uint32_t len, EosFrame* f)
{
    if (!in || !f || len != STREAM_EOS_BYTES)
        return false;
    f->planNodeId = static_cast<uint32_t>(GetLE(in + 0, 4));
    f->srcSmp = static_cast<uint16_t>(GetLE(in + 4, 2));
    f->targetSmp = static_cast<uint16_t>(GetLE(in + 6, 2));
    f->flags = static_cast<uint32_t>(GetLE(in + 8, 4));
    return f->planNodeId > 0;
}

inline void EncodeReadyFrame(uint8_t* out16, uint64_t nonce, uint32_t attachedLanes, uint32_t flags)
{
    PutLE(out16 + 0, nonce, 8);
    PutLE(out16 + 8, attachedLanes, 4);
    PutLE(out16 + 12, flags, 4);
}

inline bool DecodeReadyFrame(const uint8_t* in, uint32_t len, uint64_t* nonce,
    uint32_t* attachedLanes, uint32_t* flags)
{
    if (!in || len != STREAM_READY_BYTES)
        return false;
    if (nonce)
        *nonce = GetLE(in + 0, 8);
    if (attachedLanes)
        *attachedLanes = static_cast<uint32_t>(GetLE(in + 8, 4));
    if (flags)
        *flags = static_cast<uint32_t>(GetLE(in + 12, 4));
    return true;
}

inline void EncodeStopFrame(uint8_t* out12, uint64_t nonce, uint32_t reason)
{
    PutLE(out12 + 0, nonce, 8);
    PutLE(out12 + 8, reason, 4);
}

inline bool DecodeStopFrame(const uint8_t* in, uint32_t len, uint64_t* nonce, uint32_t* reason)
{
    if (!in || len != STREAM_STOP_BYTES)
        return false;
    if (nonce)
        *nonce = GetLE(in + 0, 8);
    if (reason)
        *reason = static_cast<uint32_t>(GetLE(in + 8, 4));
    return true;
}

inline uint32_t EncodeErrorFrame(uint8_t* out, uint32_t capacity, uint32_t stage, int32_t sqlerrcode,
    const char* msg)
{
    if (!out || capacity < STREAM_ERROR_HDR_BYTES)
        return 0;
    size_t msgLen = 0;
    if (msg) {
        while (msg[msgLen] != '\0' && msgLen < capacity - STREAM_ERROR_HDR_BYTES && msgLen < 480)
            ++msgLen;
    }
    PutLE(out + 0, stage, 4);
    PutLE(out + 4, static_cast<uint32_t>(sqlerrcode), 4);
    PutLE(out + 8, msgLen, 2);
    for (size_t i = 0; i < msgLen; ++i)
        out[STREAM_ERROR_HDR_BYTES + i] = static_cast<uint8_t>(msg[i]);
    return static_cast<uint32_t>(STREAM_ERROR_HDR_BYTES + msgLen);
}

inline bool DecodeErrorFrame(const uint8_t* in, uint32_t len, uint32_t* stage, int32_t* sqlerrcode,
    char* msgBuf, size_t msgCap)
{
    if (!in || len < STREAM_ERROR_HDR_BYTES)
        return false;
    const uint32_t st = static_cast<uint32_t>(GetLE(in + 0, 4));
    const int32_t code = static_cast<int32_t>(GetLE(in + 4, 4));
    const uint16_t mlen = static_cast<uint16_t>(GetLE(in + 8, 2));
    if (STREAM_ERROR_HDR_BYTES + mlen != len)
        return false;
    if (stage)
        *stage = st;
    if (sqlerrcode)
        *sqlerrcode = code;
    if (msgBuf && msgCap > 0) {
        size_t copy = mlen < (msgCap - 1) ? mlen : (msgCap - 1);
        for (size_t i = 0; i < copy; ++i)
            msgBuf[i] = static_cast<char>(in[STREAM_ERROR_HDR_BYTES + i]);
        msgBuf[copy] = '\0';
    }
    return true;
}

} // namespace DstorePxStreamCore

#ifdef OG_DSTORE_MULTIWRITE_V3

struct Query;
struct PlannedStmt;
struct Plan;
struct Stream;
struct StreamState;
struct EState;
struct TupleTableSlot;
struct ExplainState;
struct QueryDesc;
struct PxComm;
class StreamNodeGroup;
namespace DstorePx { struct Token; }

/* GUC mode: 0 = off, 1 = auto, 2 = force */
int DstorePxStreamGetMode();
int DstorePxStreamGetDop();

/* Planner integration */
bool DstorePxStreamPlanningActive();
bool DstorePxStreamForcePlanning();
bool DstorePxStreamQueryPrecheck(Query* parse);
void DstorePxStreamSetPlanning(bool active, bool force = false);
bool DstorePxStreamValidatePlan(PlannedStmt* stmt, int expectedDop);

/* Stream lifecycle hooks (modeled on LakePrepareStreamBindings / LakeReleaseStreamBindings) */
void DstorePxStreamPrepare(PlannedStmt* pstmt, EState* estate, StreamNodeGroup* group);
void DstorePxStreamRelease(StreamNodeGroup* group, int streamStatus);
bool DstorePxStreamIsGroupActive(StreamNodeGroup* group);
bool DstorePxStreamIsActive();

/* Producer send & finalize hooks (called from StreamProducer) */
void DstorePxStreamSetLastHash(uint64_t hashValue);
bool DstorePxStreamSendBroadcast(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp,
    TupleTableSlot* slot);
bool DstorePxStreamSendRedistribute(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp,
    TupleTableSlot* slot);
bool DstorePxStreamSendRoundRobin(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp,
    TupleTableSlot* slot, bool isGather);
bool DstorePxStreamFinalizeProducer(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp);

/* Consumer receive & early-stop / error hooks (called from execStream / streamCore) */
bool DstorePxStreamRecvTuple(StreamState* node);
void DstorePxStreamNotifyStop(StreamNodeGroup* group);
void DstorePxStreamCloseConsumerQueue(StreamNodeGroup* group, uint32_t planNodeId, uint32_t smpId);
void DstorePxStreamNotifyLocalError(StreamNodeGroup* group);

/* Native SeqScan DStore range-scan hooks (called from nodeSeqscan / heapam / dstore_row.inc) */
void DstorePxStreamSetCurrentScan(int planNodeId, bool needsRewind);
void DstorePxStreamGetCurrentScan(int* planNodeId, bool* needsRewind);
bool DstorePxStreamBeginScan(int planNodeId, uint32_t dbNode, uint32_t relNode,
    int* outFd, uint64_t* outUpperRows);
void DstorePxStreamEndScan(int planNodeId, uint64_t scannedRows, bool reachedEof);

/* Peer entry point (dispatched from dstore_px_exec.cpp Remote() on EXT_STREAM_PLAN) */
bool DstorePxStreamRunRemote(PxComm* comm, uint64_t execution, uint32_t firstRelid,
    const DstorePx::Token& firstGrant, const uint8_t* extBody, uint32_t extLen);

/* Peer helper implemented in execStream.cpp to build StreamNodeGroup starting at topGather */
void BuildStreamFlowForPxPeer(PlannedStmt* pstmt, Plan* topGather);

/* EXPLAIN integration */
void DstorePxStreamExplainEnter(PlannedStmt* stmt);
void DstorePxStreamExplainLeave();
bool DstorePxStreamExplainActive();
const char* DstorePxStreamFormatType(Stream* node);
void DstorePxStreamExplainFooter(ExplainState* es, QueryDesc* desc);

#endif /* OG_DSTORE_MULTIWRITE_V3 */
#endif /* OG_DSTORE_PX_STREAM_H */
