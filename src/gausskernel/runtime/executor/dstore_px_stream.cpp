/* SPDX-License-Identifier: MulanPSL-2.0
 * DStore PX Native Distributed Streaming Plan Engine.
 *
 * Extends openGauss single-node SMP T_Stream plans into true cross-instance
 * GaussDB-style distributed Streaming plans over DStore shared-storage
 * multi-writer (PxAcquire + PxBindRelation same-root G + libcomm 0x83).
 */
#include "postgres.h"
#ifdef OG_DSTORE_MULTIWRITE_V3

#include "access/heapam.h"
#include "access/htup.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_type.h"
#include "commands/explain.h"
#include "distributelayer/streamCore.h"
#include "distributelayer/streamProducer.h"
#include "executor/dstore_px_flow.h"
#include "executor/dstore_px_local.h"
#include "executor/dstore_px_plan.h"
#include "executor/dstore_px_stream.h"
#include "executor/exec/execStream.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "knl/knl_variable.h"
#include "libcomm/dstore_px_comm.h"
#include "libcomm/dstore_px_ext_wire.h"
#include "lz4.h"
#include "miscadmin.h"
#include "nodes/nodes.h"
#include "nodes/plannodes.h"
#include "nodes/readfuncs.h"
#include "optimizer/streamplan.h"
#include "parser/parsetree.h"
#include "px/dstore_px.h"
#include "storage/ipc.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/sec_rls_utils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "../../../../integration/dstore/row_protocol.h"

#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <mutex>
#include <new>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <vector>

extern void StartUpStreamInParallel(PlannedStmt* pstmt, EState* estate);

namespace {

namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
namespace Local = DstorePx;
namespace Row = OgDstore;
namespace Core = DstorePxStreamCore;

constexpr uint32 PX_STREAM_TIMEOUT_MS = 30000;
constexpr uint32 GRANT_BYTES = 16 + 8 * Local::TOKEN_WORDS;
constexpr uint32 MAX_FRAME_BODY = Wire::BLOCK_LIMIT - Wire::HEADER;
constexpr uint32 MAX_PLAN_RAW_BYTES = 4 * 1024 * 1024;
constexpr uint32 MAX_PARAM_BYTES = 1 * 1024 * 1024;
constexpr uint32 MAX_STREAM_NODES = 64;

/* Thread-local planning / explain / hash / scan state (zero ABI change to openGauss structs). */
THR_LOCAL bool t_planningActive = false;
THR_LOCAL bool t_planningForce = false;
THR_LOCAL bool t_explainActive = false;
THR_LOCAL int t_explainNodes = 2;
THR_LOCAL uint64_t t_lastHashValue = 0;
THR_LOCAL int t_currentScanPlanNodeId = 0;
THR_LOCAL bool t_currentScanRewind = false;

struct LastMetrics {
    uint64_t queryId;
    uint64_t generation;
    uint64_t localScanRows;
    uint64_t remoteScanRows;
    uint64_t sentBatches;
    uint64_t sentBytes;
    uint64_t sentTuples;
    uint64_t recvBatches;
    uint64_t recvBytes;
    uint64_t recvTuples;
    uint32_t numScans;
    uint32_t numStreams;
    uint32_t pxDop;
    bool localOnly;
    bool valid;
};

THR_LOCAL LastMetrics t_lastMetrics = {};

inline void StreamRequire(bool ok, const char* phase)
{
    if (!ok) {
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
            errmsg("DStore PX stream rejected %s", phase)));
    }
}

uint32 LimitBytesGuc(const char* name, uint32 fallback)
{
    const config_generic* opt = find_option(name, false, DEBUG1);
    if (!opt || opt->vartype != PGC_INT)
        return fallback;
    int kb = *((const config_int*)opt)->variable;
    if (kb <= 0)
        return fallback;
    return static_cast<uint32>(kb) * 1024U;
}

template<class Visit>
void VisitToken(Local::Token& t, Visit word)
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

void EncodeToken(uint8* out, Local::Token& tok)
{
    uint8* ptr = out;
    VisitToken(tok, [&](uint64_t v) {
        Wire::Put(ptr, v, 8);
        ptr += 8;
    });
}

void DecodeToken(const uint8* in, Local::Token& tok)
{
    const uint8* ptr = in;
    VisitToken(tok, [&](uint64_t& v) {
        v = Wire::Get(ptr, 8);
        ptr += 8;
    });
}

/* =========================================================================
 * DStore Worker Unix Socket Helpers (Single-Lane Independent ATTACH)
 * ========================================================================= */
bool RawTransfer(int fd, void* ptr, size_t bytes, bool writeMode)
{
    char* cur = static_cast<char*>(ptr);
    while (bytes > 0) {
        ssize_t n = writeMode ? send(fd, cur, bytes, MSG_NOSIGNAL) : recv(fd, cur, bytes, 0);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return false;
        cur += n;
        bytes -= static_cast<size_t>(n);
    }
    return true;
}

void TransferChecked(int fd, void* ptr, size_t bytes, bool writeMode, const char* phase)
{
    char* cur = static_cast<char*>(ptr);
    while (bytes > 0) {
        CHECK_FOR_INTERRUPTS();
        ssize_t n = writeMode ? send(fd, cur, bytes, MSG_NOSIGNAL) : recv(fd, cur, bytes, 0);
        if (n < 0 && errno == EINTR)
            continue;
        StreamRequire(n > 0, phase);
        cur += n;
        bytes -= static_cast<size_t>(n);
    }
}

void ExpectReplyChecked(int fd, uint32 expectedBytes = 0, const char* phase = "worker reply")
{
    Row::RowReply r{};
    TransferChecked(fd, &r, sizeof(r), false, phase);
    StreamRequire(r.code == 0 && r.bytes == expectedBytes, phase);
}

int ConnectLocalWorkerNoWait(uint32 timeoutMs)
{
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    int rc = snprintf_s(addr.sun_path, sizeof(addr.sun_path), sizeof(addr.sun_path) - 1,
        "%s/%s", t_thrd.proc_cxt.DataDir, Row::SOCKET_NAME);
    securec_check_ss(rc, "", "");
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    StreamRequire(fd >= 0, "local worker socket");
    timeval tv = {static_cast<time_t>(timeoutMs / 1000), static_cast<suseconds_t>((timeoutMs % 1000) * 1000)};
    struct ucred peer{};
    socklen_t len = sizeof(peer);
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) != 0 ||
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) != 0 ||
        connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
        getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) != 0 ||
        len != sizeof(peer) || peer.uid != geteuid()) {
        (void)close(fd);
        StreamRequire(false, "local worker connection");
    }
    Row::Request hello = {GetSystemIdentifier(), Row::ROW_MAGIC, static_cast<Row::Operation>(Row::OPEN), {}, 1};
    if (!RawTransfer(fd, &hello, sizeof(hello), true)) {
        (void)close(fd);
        StreamRequire(false, "local worker hello");
    }
    return fd;
}

void ExpectWorkerHello(int fd)
{
    Row::RowReply r{};
    StreamRequire(RawTransfer(fd, &r, sizeof(r), false) && r.code == 0 && r.bytes == 0,
        "local worker hello reply");
}

int ConnectLocalWorker(uint32 timeoutMs)
{
    int fd = ConnectLocalWorkerNoWait(timeoutMs);
    PG_TRY();
    {
        ExpectWorkerHello(fd);
    }
    PG_CATCH();
    {
        (void)close(fd);
        PG_RE_THROW();
    }
    PG_END_TRY();
    return fd;
}

void CloseFdSafe(int& fd)
{
    if (fd >= 0) {
        int old = fd;
        fd = -1;
        (void)close(old);
    }
}

void OpenWorkerAcquire(int& fd, Local::Token& grant)
{
    fd = ConnectLocalWorker(PX_STREAM_TIMEOUT_MS);
    Local::Request q = {Local::VERSION, Local::ACQUIRE, 0, 0, grant};
    Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
    TransferChecked(fd, &cmd, sizeof(cmd), true, "PX stream ACQUIRE cmd");
    TransferChecked(fd, &q, sizeof(q), true, "PX stream ACQUIRE req");
    ExpectReplyChecked(fd, sizeof(grant), "PX stream ACQUIRE reply");
    TransferChecked(fd, &grant, sizeof(grant), false, "PX stream ACQUIRE token");
}

void OpenWorkerBindRelation(int& fd, const Local::Token& baseGrant, Local::Token& targetReq)
{
    fd = ConnectLocalWorker(PX_STREAM_TIMEOUT_MS);
    Local::Request q = {Local::VERSION, Local::BIND_RELATION, 0, 0, baseGrant};
    Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
    TransferChecked(fd, &cmd, sizeof(cmd), true, "PX stream BIND_RELATION cmd");
    TransferChecked(fd, &q, sizeof(q), true, "PX stream BIND_RELATION req");
    TransferChecked(fd, &targetReq, sizeof(targetReq), true, "PX stream BIND_RELATION target");
    ExpectReplyChecked(fd, sizeof(targetReq), "PX stream BIND_RELATION reply");
    TransferChecked(fd, &targetReq, sizeof(targetReq), false, "PX stream BIND_RELATION token");
}

void OpenWorkerAttachSingle(int& fd, const Local::Token& grant, uint32 lane)
{
    fd = ConnectLocalWorker(PX_STREAM_TIMEOUT_MS);
    Local::Request q = {Local::VERSION, Local::ATTACH, lane, 0, grant};
    Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
    TransferChecked(fd, &cmd, sizeof(cmd), true, "PX stream ATTACH cmd");
    TransferChecked(fd, &q, sizeof(q), true, "PX stream ATTACH req");
    ExpectReplyChecked(fd, 0, "PX stream ATTACH reply");
}

bool TryEndLaneNoThrow(int& fd, uint32 command)
{
    if (fd < 0)
        return true;
    timeval tv = {0, 200000};
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    bool ok = RawTransfer(fd, &command, sizeof(command), true);
    if (ok) {
        Row::RowReply r{};
        ok = RawTransfer(fd, &r, sizeof(r), false) && r.code == 0 && r.bytes == 0;
    }
    CloseFdSafe(fd);
    return ok;
}

bool TryConfirmRemoteCloseNoThrow(const Local::Token& grant)
{
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    int rc = snprintf_s(addr.sun_path, sizeof(addr.sun_path), sizeof(addr.sun_path) - 1,
        "%s/%s", t_thrd.proc_cxt.DataDir, Row::SOCKET_NAME);
    securec_check_ss(rc, "", "");
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return false;
    timeval tv = {0, 250000};
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        (void)close(fd);
        return false;
    }
    Row::Request hello = {GetSystemIdentifier(), Row::ROW_MAGIC, static_cast<Row::Operation>(Row::OPEN), {}, 1};
    Row::RowReply r{};
    if (!RawTransfer(fd, &hello, sizeof(hello), true) ||
        !RawTransfer(fd, &r, sizeof(r), false) || r.code != 0 || r.bytes != 0) {
        (void)close(fd);
        return false;
    }
    Local::Request q = {Local::VERSION, Local::CONFIRM_REMOTE_CLOSE, 0, 0, grant};
    Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
    bool ok = RawTransfer(fd, &cmd, sizeof(cmd), true) &&
              RawTransfer(fd, &q, sizeof(q), true) &&
              RawTransfer(fd, &r, sizeof(r), false) &&
              r.code == 0 && r.bytes == 0;
    (void)close(fd);
    return ok;
}

/* =========================================================================
 * Plan Discovery & Strict Fail-Closed Validator
 * ========================================================================= */
struct DiscoveredScan {
    int planNodeId;
    Index scanrelid;
    Oid relid;
};

struct DiscoveredStream {
    uint32 planNodeId;
    Stream* node;
    uint32 consumerDop;
    uint32 producerDop;
    bool isGather;
};

struct PlanAnalysis {
    Stream* topGather;
    bool hasLimitAboveGather;
    bool ok;
    int expectedDop;
    std::vector<DiscoveredScan> scans;
    std::vector<DiscoveredStream> streams;
};

bool CheckDstoreRelationOid(Oid relid)
{
    if (relid < FirstNormalObjectId)
        return false;
    Relation rel = relation_open(relid, AccessShareLock);
    bool ok = (rel->rd_rel->relkind == RELKIND_RELATION &&
               rel->rd_rel->relpersistence == RELPERSISTENCE_PERMANENT &&
               !RelationIsPartitioned(rel) &&
               !RelationIsColStore(rel) &&
               !RelationIsUstoreFormat(rel) &&
               !RELATION_OWN_BUCKET(rel) &&
               rel->rd_rel->reltablespace == Row::ROW_SPACE &&
               !RelationEnableRowSecurity(rel) &&
               !rel->rd_rel->relhasrules &&
               !rel->rd_rel->relhastriggers);
    relation_close(rel, AccessShareLock);
    return ok;
}

void WalkPlanTree(Plan* plan, PlannedStmt* stmt, bool underGather, bool seenStreamBelowGather,
    PlanAnalysis& out)
{
    if (!plan || !out.ok)
        return;

    switch (nodeTag(plan)) {
        /* Explicitly forbidden nodes anywhere in distributed PX Stream plans (v1 fail-closed). */
        case T_VecStream:
        case T_RecursiveUnion:
        case T_ModifyTable:
        case T_VecModifyTable:
        case T_LockRows:
        case T_CteScan:
        case T_WorkTableScan:
        case T_FunctionScan:
        case T_ValuesScan:
        case T_TableFuncScan:
        case T_IndexScan:
        case T_IndexOnlyScan:
        case T_AnnIndexScan:
        case T_BitmapIndexScan:
        case T_BitmapHeapScan:
        case T_BitmapAnd:
        case T_BitmapOr:
        case T_TidScan:
        case T_TidRangeScan:
        case T_ForeignScan:
        case T_VecForeignScan:
        case T_PartIterator:
        case T_VecPartIterator:
        case T_RemoteQuery:
        case T_VecRemoteQuery:
        case T_ExtensiblePlan:
        case T_ShareInputScan:
        case T_CStoreScan:
            out.ok = false;
            return;
        default:
            break;
    }

    if (IsA(plan, Limit)) {
        Limit* lim = reinterpret_cast<Limit*>(plan);
        if (!underGather) {
            out.hasLimitAboveGather = true;
        } else {
            /* Partial Limit below topGather is only valid with an outer Limit and no OFFSET. */
            if (!out.hasLimitAboveGather || lim->limitOffset != NULL) {
                out.ok = false;
                return;
            }
        }
    }

    if (underGather && IsA(plan, WindowAgg)) {
        WindowAgg* wa = reinterpret_cast<WindowAgg*>(plan);
        if (wa->partNumCols <= 0) {
            out.ok = false;
            return;
        }
    }

    if (IsA(plan, Stream)) {
        Stream* s = reinterpret_cast<Stream*>(plan);
        if (s->is_dummy || s->sort != NULL || s->scan.plan.vec_output ||
            !STREAM_IS_LOCAL_NODE(s->smpDesc.distriType)) {
            out.ok = false;
            return;
        }
        if (s->type != STREAM_REDISTRIBUTE && s->type != STREAM_BROADCAST) {
            out.ok = false;
            return;
        }
        if (!underGather) {
            /* Must be the unique top-level PX GATHER. */
            if (out.topGather != NULL ||
                s->smpDesc.consumerDop != 1 ||
                s->smpDesc.producerDop != out.expectedDop ||
                s->smpDesc.distriType != LOCAL_ROUNDROBIN) {
                out.ok = false;
                return;
            }
            out.topGather = s;
            if (out.streams.size() >= MAX_STREAM_NODES) {
                out.ok = false;
                return;
            }
            out.streams.push_back({
                static_cast<uint32>(s->scan.plan.plan_node_id),
                s,
                static_cast<uint32>(s->smpDesc.consumerDop),
                static_cast<uint32>(s->smpDesc.producerDop),
                true
            });
            WalkPlanTree(plan->lefttree, stmt, true, false, out);
            if (plan->righttree != NULL)
                out.ok = false;
            return;
        } else {
            /* Child Stream below topGather: must be dop/dop exchange. */
            if (s->smpDesc.consumerDop != out.expectedDop ||
                s->smpDesc.producerDop != out.expectedDop) {
                out.ok = false;
                return;
            }
            if (out.streams.size() >= MAX_STREAM_NODES) {
                out.ok = false;
                return;
            }
            out.streams.push_back({
                static_cast<uint32>(s->scan.plan.plan_node_id),
                s,
                static_cast<uint32>(s->smpDesc.consumerDop),
                static_cast<uint32>(s->smpDesc.producerDop),
                false
            });
            WalkPlanTree(plan->lefttree, stmt, true, true, out);
            if (plan->righttree != NULL)
                out.ok = false;
            return;
        }
    }

    if (IsA(plan, SeqScan)) {
        SeqScan* seq = reinterpret_cast<SeqScan*>(plan);
        if (!underGather || seq->isPartTbl || seq->tablesample != NULL ||
            seq->plan.dop != out.expectedDop || !seq->plan.parallel_enabled ||
            seq->scanrelid == 0 || seq->scanrelid > static_cast<Index>(list_length(stmt->rtable))) {
            out.ok = false;
            return;
        }
        RangeTblEntry* rte = rt_fetch(seq->scanrelid, stmt->rtable);
        if (!rte || rte->rtekind != RTE_RELATION || !CheckDstoreRelationOid(rte->relid)) {
            out.ok = false;
            return;
        }
        if (out.scans.size() >= Core::MAX_STREAM_SCANS) {
            out.ok = false;
            return;
        }
        out.scans.push_back({seq->plan.plan_node_id, seq->scanrelid, rte->relid});
        return;
    }

    /* Defensive check: a Join below topGather must never directly join two raw SeqScans
     * without an intervening Stream (streampath_single always inserts REDISTRIBUTE/BROADCAST). */
    if (underGather && (IsA(plan, HashJoin) || IsA(plan, MergeJoin) || IsA(plan, NestLoop))) {
        auto isDirectRawScan = [](Plan* p) -> bool {
            while (p && (IsA(p, Hash) || IsA(p, Sort) || IsA(p, Material)))
                p = p->lefttree;
            return p != NULL && IsA(p, SeqScan);
        };
        if (isDirectRawScan(plan->lefttree) && isDirectRawScan(plan->righttree)) {
            out.ok = false;
            return;
        }
    }

    if (IsA(plan, Append)) {
        Append* app = reinterpret_cast<Append*>(plan);
        ListCell* lc = NULL;
        foreach (lc, app->appendplans) {
            WalkPlanTree(static_cast<Plan*>(lfirst(lc)), stmt, underGather, seenStreamBelowGather, out);
            if (!out.ok)
                return;
        }
        return;
    }
    if (IsA(plan, MergeAppend)) {
        MergeAppend* ma = reinterpret_cast<MergeAppend*>(plan);
        ListCell* lc = NULL;
        foreach (lc, ma->mergeplans) {
            WalkPlanTree(static_cast<Plan*>(lfirst(lc)), stmt, underGather, seenStreamBelowGather, out);
            if (!out.ok)
                return;
        }
        return;
    }
    if (IsA(plan, SubqueryScan)) {
        SubqueryScan* ss = reinterpret_cast<SubqueryScan*>(plan);
        WalkPlanTree(ss->subplan, stmt, underGather, seenStreamBelowGather, out);
        return;
    }

    WalkPlanTree(plan->lefttree, stmt, underGather, seenStreamBelowGather, out);
    WalkPlanTree(plan->righttree, stmt, underGather, seenStreamBelowGather, out);
}

bool AnalyzePlan(PlannedStmt* stmt, int expectedDop, PlanAnalysis& out)
{
    out = {};
    out.ok = true;
    out.expectedDop = expectedDop;
    if (!stmt || stmt->commandType != CMD_SELECT || stmt->planTree == NULL ||
        stmt->num_streams <= 0 || stmt->subplans != NIL || stmt->rowMarks != NIL ||
        stmt->hasModifyingCTE || expectedDop < 2 ||
        static_cast<uint32>(expectedDop) > Core::MAX_STREAM_DOP) {
        out.ok = false;
        return false;
    }
    WalkPlanTree(stmt->planTree, stmt, false, false, out);
    if (!out.ok || out.topGather == NULL || out.scans.empty() || out.streams.empty()) {
        out.ok = false;
        return false;
    }
    /* Verify all plan_node_ids of scans and streams are unique. */
    for (size_t i = 0; i < out.scans.size(); ++i) {
        if (out.scans[i].planNodeId <= 0) {
            out.ok = false;
            return false;
        }
        for (size_t j = i + 1; j < out.scans.size(); ++j) {
            if (out.scans[i].planNodeId == out.scans[j].planNodeId) {
                out.ok = false;
                return false;
            }
        }
    }
    return true;
}

/* =========================================================================
 * ParamListInfo Serialization / Deserialization (All Built-in Types & NULL)
 * ========================================================================= */
void AppendBytes(std::vector<uint8>& dst, const void* src, size_t n)
{
    if (n == 0)
        return;
    const size_t old = dst.size();
    dst.resize(old + n);
    memcpy(dst.data() + old, src, n);
}

void AppendU32(std::vector<uint8>& dst, uint32 v)
{
    uint8 b[4];
    Core::PutLE(b, v, 4);
    AppendBytes(dst, b, 4);
}

void AppendU64(std::vector<uint8>& dst, uint64 v)
{
    uint8 b[8];
    Core::PutLE(b, v, 8);
    AppendBytes(dst, b, 8);
}

bool EncodeParamList(ParamListInfo params, std::vector<uint8>& out)
{
    out.clear();
    if (!params || params->numParams <= 0) {
        AppendU32(out, 0);
        return true;
    }
    const uint32 n = static_cast<uint32>(params->numParams);
    AppendU32(out, n);
    for (uint32 i = 0; i < n; ++i) {
        ParamExternData* p = &params->params[i];
        AppendU32(out, p->ptype);
        uint8 meta[4];
        Core::PutLE(meta + 0, p->pflags, 2);
        meta[2] = p->isnull ? 1 : 0;
        meta[3] = 0;
        if (p->isnull || !OidIsValid(p->ptype)) {
            AppendBytes(out, meta, 4);
            AppendU32(out, 0);
            continue;
        }
        int16 typlen = 0;
        bool typbyval = false;
        get_typlenbyval(p->ptype, &typlen, &typbyval);
        meta[3] = typbyval ? 1 : 0;
        AppendBytes(out, meta, 4);
        if (typbyval) {
            AppendU32(out, 8);
            AppendU64(out, static_cast<uint64>(p->value));
        } else if (typlen > 0) {
            AppendU32(out, static_cast<uint32>(typlen));
            AppendBytes(out, DatumGetPointer(p->value), static_cast<size_t>(typlen));
        } else if (typlen == -1) {
            struct varlena* detoasted = PG_DETOAST_DATUM(p->value);
            uint32 sz = static_cast<uint32>(VARSIZE_ANY(detoasted));
            if (out.size() + 4 + sz > MAX_PARAM_BYTES)
                return false;
            AppendU32(out, sz);
            AppendBytes(out, detoasted, sz);
        } else if (typlen == -2) {
            const char* cstr = DatumGetCString(p->value);
            uint32 sz = static_cast<uint32>(strlen(cstr) + 1);
            if (out.size() + 4 + sz > MAX_PARAM_BYTES)
                return false;
            AppendU32(out, sz);
            AppendBytes(out, cstr, sz);
        } else {
            return false;
        }
    }
    return out.size() <= MAX_PARAM_BYTES;
}

bool DecodeParamList(const uint8* data, size_t len, ParamListInfo* out)
{
    *out = NULL;
    if (!data || len < 4)
        return false;
    size_t pos = 0;
    const uint32 n = static_cast<uint32>(Core::GetLE(data + pos, 4));
    pos += 4;
    if (n == 0)
        return pos == len;
    if (n > 4096)
        return false;
    ParamListInfo pli = static_cast<ParamListInfo>(
        palloc0(offsetof(ParamListInfoData, params) + n * sizeof(ParamExternData)));
    pli->numParams = static_cast<int>(n);
    for (uint32 i = 0; i < n; ++i) {
        if (pos + 12 > len)
            return false;
        ParamExternData* p = &pli->params[i];
        p->ptype = static_cast<Oid>(Core::GetLE(data + pos, 4));
        pos += 4;
        p->pflags = static_cast<uint16>(Core::GetLE(data + pos, 2));
        p->isnull = (data[pos + 2] != 0);
        const bool encodedByVal = (data[pos + 3] != 0);
        pos += 4;
        const uint32 vlen = static_cast<uint32>(Core::GetLE(data + pos, 4));
        pos += 4;
        if (pos + vlen > len)
            return false;
        if (p->isnull || !OidIsValid(p->ptype)) {
            if (vlen != 0)
                return false;
            p->value = (Datum)0;
            continue;
        }
        int16 typlen = 0;
        bool typbyval = false;
        get_typlenbyval(p->ptype, &typlen, &typbyval);
        if (typbyval != encodedByVal)
            return false;
        if (typbyval) {
            if (vlen != 8)
                return false;
            p->value = static_cast<Datum>(Core::GetLE(data + pos, 8));
        } else {
            if (vlen == 0)
                return false;
            void* copy = palloc(vlen);
            memcpy(copy, data + pos, vlen);
            p->value = PointerGetDatum(copy);
        }
        pos += vlen;
    }
    if (pos != len)
        return false;
    *out = pli;
    return true;
}

/* =========================================================================
 * PxStreamHub: Lock-Guarded Multi-Stage Exchange & DStore Scan Coordinator
 * ========================================================================= */
struct RawTupleItem {
    uint8* bytes;
    uint32 len;
    bool fromRemote;
};

struct ConsumerQueue {
    pthread_mutex_t mu;
    pthread_cond_t dataCv;
    pthread_cond_t spaceCv;
    std::deque<RawTupleItem> items;
    size_t queuedBytes;
    uint32 eosReceived;
    uint32 expectedEos;
    bool closed;

    void Init(uint32 expEos)
    {
        pthread_mutex_init(&mu, NULL);
        pthread_cond_init(&dataCv, NULL);
        pthread_cond_init(&spaceCv, NULL);
        queuedBytes = 0;
        eosReceived = 0;
        expectedEos = expEos;
        closed = false;
    }

    void Destroy()
    {
        pthread_mutex_lock(&mu);
        for (auto& it : items)
            free(it.bytes);
        items.clear();
        queuedBytes = 0;
        closed = true;
        pthread_mutex_unlock(&mu);
        pthread_cond_destroy(&dataCv);
        pthread_cond_destroy(&spaceCv);
        pthread_mutex_destroy(&mu);
    }

    void WakeAll()
    {
        pthread_mutex_lock(&mu);
        closed = true;
        pthread_cond_broadcast(&dataCv);
        pthread_cond_broadcast(&spaceCv);
        pthread_mutex_unlock(&mu);
    }
};

struct OutboundFrame {
    uint8 extOp;
    uint8* data;
    uint32 len;
};

/* Per-(stream, srcSmp) private remote batch accumulator (zero lock while appending!). */
struct RemoteBatchBuf {
    std::vector<uint8> body;
    uint16 tupleCount = 0;
    uint16 targetSmp = 0;
    uint32 planNodeId = 0;
    uint16 srcSmp = 0;

    void Reset(uint32 nodeId, uint16 src, uint16 target)
    {
        planNodeId = nodeId;
        srcSmp = src;
        targetSmp = target;
        tupleCount = 0;
        body.resize(Core::STREAM_DATA_HDR_BYTES);
    }
};

struct StreamChannel {
    uint32 planNodeId = 0;
    uint32 consumerDop = 0;
    uint32 producerDop = 0;
    bool isGather = false;
    bool hasLocalConsumers = false;
    ConsumerQueue queues[Core::MAX_STREAM_DOP];
    /* Per-producer remote accumulators: index = srcSmp * (MAX_STREAM_DOP + 1) + slot
     * where slot in [0..consumerDop-1] is unicast targetSmp, slot == MAX_STREAM_DOP is broadcast. */
    std::vector<RemoteBatchBuf> batches;
    std::atomic<uint32> rrCounter[Core::MAX_STREAM_DOP];
};

struct ScanBinding {
    int planNodeId = 0;
    Oid relid = InvalidOid;
    uint32 dbNode = 0;
    uint32 relNode = 0;
    Local::Token token = {};
    int ownerFd = -1;
    int laneFds[Core::MAX_STREAM_DOP];
    bool laneStarted[Core::MAX_STREAM_DOP];
    bool laneClaimed[Core::MAX_STREAM_DOP];
    bool laneDetached[Core::MAX_STREAM_DOP];
    bool laneEof[Core::MAX_STREAM_DOP];
    uint64 laneScanned[Core::MAX_STREAM_DOP];

    ScanBinding()
    {
        for (uint32 i = 0; i < Core::MAX_STREAM_DOP; ++i) {
            laneFds[i] = -1;
            laneStarted[i] = false;
            laneClaimed[i] = false;
            laneDetached[i] = false;
            laneEof[i] = false;
            laneScanned[i] = 0;
        }
    }
};

/* Pipeline BIND_RELATION across scans[1..k-1] concurrently in dstore_worker. */
void OpenWorkerBindRelationsBatch(std::vector<ScanBinding>& scans, uint64 execId, uint32 localDop, uint32 remoteDop)
{
    if (scans.size() <= 1)
        return;
    for (size_t i = 1; i < scans.size(); ++i) {
        scans[i].ownerFd = ConnectLocalWorkerNoWait(PX_STREAM_TIMEOUT_MS);
    }
    for (size_t i = 1; i < scans.size(); ++i) {
        ExpectWorkerHello(scans[i].ownerFd);
        ScanBinding& sc = scans[i];
        sc.token = {};
        sc.token.execution = execId;
        sc.token.schema.db = sc.dbNode;
        sc.token.schema.rel = sc.relNode;
        sc.token.local = localDop;
        sc.token.remote = remoteDop;
        Local::Request q = {Local::VERSION, Local::BIND_RELATION, 0, 0, scans[0].token};
        Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
        TransferChecked(sc.ownerFd, &cmd, sizeof(cmd), true, "PX stream BIND_RELATION cmd");
        TransferChecked(sc.ownerFd, &q, sizeof(q), true, "PX stream BIND_RELATION req");
        TransferChecked(sc.ownerFd, &sc.token, sizeof(sc.token), true, "PX stream BIND_RELATION target");
    }
    for (size_t i = 1; i < scans.size(); ++i) {
        ScanBinding& sc = scans[i];
        ExpectReplyChecked(sc.ownerFd, sizeof(sc.token), "PX stream BIND_RELATION reply");
        TransferChecked(sc.ownerFd, &sc.token, sizeof(sc.token), false, "PX stream BIND_RELATION token");
        StreamRequire(Local::Valid(sc.token) && sc.token.execution == execId &&
            sc.token.local == localDop && sc.token.remote == remoteDop, "stream DStore bind grant");
    }
}

/* Pipeline ATTACH_BATCH across ALL scans and ALL dop lanes concurrently:
 * each scan's dop lanes coalesce into ONE DSS gate lock instead of dop sequential locks! */
void AttachAllScansBatch(std::vector<ScanBinding>& scans, uint32 pxDop, bool isRemote)
{
    for (auto& sc : scans) {
        for (uint32 l = 0; l < pxDop; ++l) {
            sc.laneFds[l] = ConnectLocalWorkerNoWait(PX_STREAM_TIMEOUT_MS);
            sc.laneStarted[l] = false;
            sc.laneClaimed[l] = false;
            sc.laneDetached[l] = false;
            sc.laneEof[l] = false;
            sc.laneScanned[l] = 0;
        }
    }
    for (auto& sc : scans) {
        for (uint32 l = 0; l < pxDop; ++l) {
            ExpectWorkerHello(sc.laneFds[l]);
            const uint32 laneIdx = isRemote ? (sc.token.local + l) : l;
            Local::Request q = {Local::VERSION, Local::ATTACH_BATCH, laneIdx, 0, sc.token};
            Row::RowCommand cmd = {0, static_cast<Row::RowOp>(Local::REQUEST), 0, 0, 0, sizeof(q), 0};
            TransferChecked(sc.laneFds[l], &cmd, sizeof(cmd), true, "PX stream ATTACH_BATCH cmd");
            TransferChecked(sc.laneFds[l], &q, sizeof(q), true, "PX stream ATTACH_BATCH req");
        }
    }
    for (auto& sc : scans) {
        for (uint32 l = 0; l < pxDop; ++l) {
            ExpectReplyChecked(sc.laneFds[l], 0, "PX stream ATTACH_BATCH reply");
        }
    }
}

/* Pipeline Local::START across ALL scans and ALL dop lanes BEFORE StartUpStreamInParallel:
 * completes PxMarkStarted in ONE DSS gate lock per scan AND overlaps dstore_worker page reads
 * with STREAM_WORKER thread startup! */
void PreStartAllScansBatch(std::vector<ScanBinding>& scans, uint32 pxDop)
{
    uint32 startCmd = Local::START;
    for (auto& sc : scans) {
        for (uint32 l = 0; l < pxDop; ++l) {
            StreamRequire(sc.laneFds[l] >= 0 && !sc.laneStarted[l], "PX stream pre-start lane");
            TransferChecked(sc.laneFds[l], &startCmd, sizeof(startCmd), true, "PX stream lane pre-START");
            sc.laneStarted[l] = true;
        }
    }
}

struct PxStreamHub {
    StreamNodeGroup* group = nullptr;
    PxComm comm = {};
    bool isQc = false;
    bool localOnly = false;
    bool commOpened = false;
    bool extEnabled = false;
    uint32 localNode = 0;
    uint32 peerNode = 1;
    uint32 pxDop = 0;
    uint32 topGatherNodeId = 0;
    uint32 framePayloadLimit = Core::BATCH_TARGET_BYTES;
    uint64 execution = 0;
    uint64 queryId = 0;
    uint64 generation = 0;
    uint64 baseNonce = 0;

    std::vector<ScanBinding> scans;
    std::vector<StreamChannel*> streams;

    /* Outbound frames queued by StreamThreads, flushed ONLY by the single PxComm owner thread. */
    pthread_mutex_t outMu;
    pthread_cond_t outCv;
    std::deque<OutboundFrame> outCtrl;
    std::deque<OutboundFrame> outBulk;

    /* Lifecycle / error / stop flags */
    std::atomic<bool> stopped{false};
    std::atomic<bool> localError{false};
    std::atomic<bool> remoteError{false};
    std::atomic<bool> topGatherEof{false};
    std::atomic<bool> stopFrameSent{false};
    std::atomic<bool> peerCloseRequested{false};
    std::atomic<bool> peerCancelReceived{false};
    std::atomic<uint32> totalLocalProducers{0};
    std::atomic<uint32> finishedLocalProducers{0};
    std::atomic<size_t> remoteBufferedBytes{0};

    /* Captured local & remote error details (persistent, never lost to one-shot CAS). */
    pthread_mutex_t errMu;
    int32 localSqlErrCode = ERRCODE_DATA_EXCEPTION;
    char localErrMsg[512] = {};
    int32 remoteSqlErrCode = ERRCODE_DATA_EXCEPTION;
    char remoteErrMsg[512] = {};

    /* Observability counters */
    std::atomic<uint64> sentBatches{0};
    std::atomic<uint64> sentBytes{0};
    std::atomic<uint64> sentTuples{0};
    std::atomic<uint64> recvBatches{0};
    std::atomic<uint64> recvBytes{0};
    std::atomic<uint64> recvTuples{0};
    uint64 remoteScanRows = 0;

    /* Scratch receive buffer owned exclusively by the single PxComm owner thread. */
    uint8* recvScratch = nullptr;

    PxStreamHub()
    {
        pthread_mutex_init(&outMu, NULL);
        pthread_cond_init(&outCv, NULL);
        pthread_mutex_init(&errMu, NULL);
        recvScratch = static_cast<uint8*>(malloc(MAX_FRAME_BODY));
    }

    ~PxStreamHub()
    {
        for (StreamChannel* ch : streams) {
            if (!ch)
                continue;
            if (ch->hasLocalConsumers) {
                for (uint32 i = 0; i < ch->consumerDop; ++i)
                    ch->queues[i].Destroy();
            }
            delete ch;
        }
        streams.clear();
        pthread_mutex_lock(&outMu);
        for (auto& f : outCtrl)
            free(f.data);
        outCtrl.clear();
        for (auto& f : outBulk)
            free(f.data);
        outBulk.clear();
        pthread_mutex_unlock(&outMu);
        pthread_cond_destroy(&outCv);
        pthread_mutex_destroy(&outMu);
        pthread_mutex_destroy(&errMu);
        free(recvScratch);
    }

    StreamChannel* FindChannel(uint32 planNodeId)
    {
        for (StreamChannel* ch : streams) {
            if (ch->planNodeId == planNodeId)
                return ch;
        }
        return nullptr;
    }

    ScanBinding* FindScan(int planNodeId)
    {
        for (auto& sc : scans) {
            if (sc.planNodeId == planNodeId)
                return &sc;
        }
        return nullptr;
    }

    void WakeAllQueues()
    {
        for (StreamChannel* ch : streams) {
            if (ch->hasLocalConsumers) {
                for (uint32 i = 0; i < ch->consumerDop; ++i)
                    ch->queues[i].WakeAll();
            }
        }
        pthread_mutex_lock(&outMu);
        pthread_cond_broadcast(&outCv);
        pthread_mutex_unlock(&outMu);
    }

    void SetLocalError(int32 code, const char* msg)
    {
        pthread_mutex_lock(&errMu);
        if (!localError.load(std::memory_order_acquire)) {
            localSqlErrCode = code ? code : ERRCODE_DATA_EXCEPTION;
            size_t len = msg ? strlen(msg) : 0;
            if (len >= sizeof(localErrMsg))
                len = sizeof(localErrMsg) - 1;
            if (len > 0)
                memcpy(localErrMsg, msg, len);
            localErrMsg[len] = '\0';
            localError.store(true, std::memory_order_release);
        }
        pthread_mutex_unlock(&errMu);
        stopped.store(true, std::memory_order_release);
        WakeAllQueues();
    }

    void SetRemoteError(int32 code, const char* msg)
    {
        pthread_mutex_lock(&errMu);
        if (!remoteError.load(std::memory_order_acquire)) {
            remoteSqlErrCode = code ? code : ERRCODE_DATA_EXCEPTION;
            size_t len = msg ? strlen(msg) : 0;
            if (len >= sizeof(remoteErrMsg))
                len = sizeof(remoteErrMsg) - 1;
            if (len > 0)
                memcpy(remoteErrMsg, msg, len);
            remoteErrMsg[len] = '\0';
            remoteError.store(true, std::memory_order_release);
        }
        pthread_mutex_unlock(&errMu);
        stopped.store(true, std::memory_order_release);
        WakeAllQueues();
    }

    bool EnqueueOutbound(uint8 extOp, const uint8* data, uint32 len, bool isCtrl)
    {
        uint8* copy = static_cast<uint8*>(malloc(len));
        if (!copy)
            return false;
        memcpy(copy, data, len);
        pthread_mutex_lock(&outMu);
        if (isCtrl)
            outCtrl.push_back({extOp, copy, len});
        else
            outBulk.push_back({extOp, copy, len});
        pthread_cond_signal(&outCv);
        pthread_mutex_unlock(&outMu);
        return true;
    }

    bool HasOutboundPending()
    {
        pthread_mutex_lock(&outMu);
        bool has = !outCtrl.empty() || !outBulk.empty();
        pthread_mutex_unlock(&outMu);
        return has;
    }

    bool PushLocalTuple(StreamChannel* ch, uint32 targetSmp, const uint8* raw, uint32 len, bool fromRemote)
    {
        if (!ch || !ch->hasLocalConsumers || targetSmp >= ch->consumerDop)
            return false;
        ConsumerQueue& q = ch->queues[targetSmp];
        uint8* copy = static_cast<uint8*>(malloc(len));
        if (!copy)
            return false;
        memcpy(copy, raw, len);

        if (fromRemote) {
            const size_t cur = remoteBufferedBytes.fetch_add(len, std::memory_order_relaxed) + len;
            if (cur > Core::MAX_REMOTE_BUFFER_BYTES) {
                free(copy);
                remoteBufferedBytes.fetch_sub(len, std::memory_order_relaxed);
                SetRemoteError(ERRCODE_OUT_OF_MEMORY, "DStore PX stream remote buffer limit exceeded");
                return false;
            }
            pthread_mutex_lock(&q.mu);
            if (q.closed || stopped.load(std::memory_order_acquire)) {
                pthread_mutex_unlock(&q.mu);
                free(copy);
                remoteBufferedBytes.fetch_sub(len, std::memory_order_relaxed);
                return true;
            }
            q.items.push_back({copy, len, true});
            q.queuedBytes += len;
            pthread_cond_signal(&q.dataCv);
            pthread_mutex_unlock(&q.mu);
            return true;
        }

        /* Local-to-local delivery: apply soft backpressure to avoid runaway memory. */
        pthread_mutex_lock(&q.mu);
        while (!q.closed && !stopped.load(std::memory_order_acquire) &&
               !localError.load(std::memory_order_acquire) &&
               !remoteError.load(std::memory_order_acquire) &&
               q.queuedBytes >= Core::LOCAL_QUEUE_SOFT_BYTES) {
            struct timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_nsec += 5 * 1000 * 1000; /* 5 ms wake slice for interrupt/stop responsiveness */
            if (ts.tv_nsec >= 1000000000L) {
                ts.tv_sec += 1;
                ts.tv_nsec -= 1000000000L;
            }
            pthread_cond_timedwait(&q.spaceCv, &q.mu, &ts);
        }
        if (q.closed) {
            pthread_mutex_unlock(&q.mu);
            free(copy);
            /* Only stop producer if the whole query stopped/errored; a single consumer closing
             * early (e.g. empty HashJoin build on one SMP lane) must not starve sibling lanes. */
            return !stopped.load(std::memory_order_acquire) &&
                   !localError.load(std::memory_order_acquire) &&
                   !remoteError.load(std::memory_order_acquire);
        }
        if (stopped.load(std::memory_order_acquire) ||
            localError.load(std::memory_order_acquire) ||
            remoteError.load(std::memory_order_acquire)) {
            pthread_mutex_unlock(&q.mu);
            free(copy);
            return false;
        }
        q.items.push_back({copy, len, false});
        q.queuedBytes += len;
        pthread_cond_signal(&q.dataCv);
        pthread_mutex_unlock(&q.mu);
        return true;
    }

    void PushLocalEos(StreamChannel* ch, uint32 targetSmp)
    {
        if (!ch || !ch->hasLocalConsumers || targetSmp >= ch->consumerDop)
            return;
        ConsumerQueue& q = ch->queues[targetSmp];
        pthread_mutex_lock(&q.mu);
        ++q.eosReceived;
        if (q.eosReceived >= q.expectedEos)
            pthread_cond_broadcast(&q.dataCv);
        pthread_mutex_unlock(&q.mu);
    }

    void FlushBatch(RemoteBatchBuf& buf)
    {
        if (buf.tupleCount == 0)
            return;
        Core::DataFrameHeader hdr{};
        hdr.planNodeId = buf.planNodeId;
        hdr.targetSmp = buf.targetSmp;
        hdr.srcSmp = buf.srcSmp;
        hdr.flags = 0;
        hdr.tupleCount = buf.tupleCount;
        Core::EncodeDataHeader(buf.body.data(), hdr);
        sentTuples.fetch_add(buf.tupleCount, std::memory_order_relaxed);
        (void)EnqueueOutbound(ExtWire::EXT_STREAM_DATA, buf.body.data(),
            static_cast<uint32>(buf.body.size()), false);
        buf.tupleCount = 0;
        buf.body.resize(Core::STREAM_DATA_HDR_BYTES);
    }

    void AppendToRemoteBatch(StreamChannel* ch, uint32 srcSmp, uint16 targetSmp,
        const uint8* raw, uint32 len)
    {
        const uint32 stride = Core::MAX_STREAM_DOP + 1;
        const uint32 slot = (targetSmp == Core::BROADCAST_TARGET_SMP) ? Core::MAX_STREAM_DOP : targetSmp;
        RemoteBatchBuf& buf = ch->batches[srcSmp * stride + slot];
        if (buf.body.size() < Core::STREAM_DATA_HDR_BYTES)
            buf.Reset(ch->planNodeId, static_cast<uint16>(srcSmp), targetSmp);
        const uint32 need = 4 + len;
        if (buf.tupleCount > 0 && (buf.body.size() + need > framePayloadLimit || buf.tupleCount >= 60000)) {
            FlushBatch(buf);
        }
        /* Single huge tuple larger than framePayloadLimit? Cap by MAX_FRAME_BODY. */
        if (Core::STREAM_DATA_HDR_BYTES + need > MAX_FRAME_BODY) {
            ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                errmsg("DStore PX stream tuple exceeds wire frame limit (%u bytes)", len)));
        }
        const size_t pos = buf.body.size();
        buf.body.resize(pos + need);
        Core::PutLE(buf.body.data() + pos, len, 4);
        memcpy(buf.body.data() + pos + 4, raw, len);
        ++buf.tupleCount;
        if (buf.body.size() >= framePayloadLimit) {
            FlushBatch(buf);
        }
    }

    /* Decode one incoming 0x83 or 0x82 frame delivered by PxCommTryReceiveAny.
     * ALWAYS runs ONLY on the single PxComm owner thread! */
    void HandleIncomingFrame(uint8 version, uint8 opcode, const uint8* body, uint32 len)
    {
        if (version == Wire::TRIAL_VERSION) {
            if (opcode == Wire::CANCEL) {
                StreamRequire(Wire::ValidCancel(body, len, baseNonce), "stream cancel token");
                peerCancelReceived.store(true, std::memory_order_release);
                SetRemoteError(ERRCODE_QUERY_CANCELED, "DStore PX stream cancelled by peer");
                if (group)
                    group->SigStreamThreadClose();
                return;
            }
            if (opcode == Wire::FAILURE) {
                const Wire::FailureInfo f(body);
                char msg[128];
                snprintf_s(msg, sizeof(msg), sizeof(msg) - 1,
                    "DStore PX peer failed at stage %u (SQLSTATE %s)", f.stage, f.sqlstate);
                SetRemoteError(f.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION, msg);
                if (group)
                    group->SigStreamThreadClose();
                return;
            }
            if (opcode == Wire::CLOSE_REQUEST && !isQc) {
                StreamRequire(len == 8 && Wire::Get(body, 8) == baseNonce, "stream CLOSE_REQUEST");
                peerCloseRequested.store(true, std::memory_order_release);
                return;
            }
            StreamRequire(false, "unexpected v1 frame during PX stream");
        }

        StreamRequire(version == ExtWire::EXT_VERSION, "PX stream frame version");
        switch (opcode) {
            case ExtWire::EXT_STREAM_DATA: {
                Core::DataFrameHeader hdr{};
                StreamRequire(Core::DecodeDataHeader(body, len, &hdr), "EXT_STREAM_DATA header");
                StreamChannel* ch = FindChannel(hdr.planNodeId);
                StreamRequire(ch != nullptr && ch->hasLocalConsumers, "EXT_STREAM_DATA channel");
                recvBatches.fetch_add(1, std::memory_order_relaxed);
                recvBytes.fetch_add(len, std::memory_order_relaxed);
                recvTuples.fetch_add(hdr.tupleCount, std::memory_order_relaxed);

                uint32 off = Core::STREAM_DATA_HDR_BYTES;
                for (uint16 i = 0; i < hdr.tupleCount; ++i) {
                    StreamRequire(off + 4 <= len, "EXT_STREAM_DATA tuple len");
                    const uint32 tlen = static_cast<uint32>(Core::GetLE(body + off, 4));
                    off += 4;
                    StreamRequire(tlen > 0 && off + tlen <= len, "EXT_STREAM_DATA tuple payload");
                    const uint8* tptr = body + off;
                    off += tlen;
                    if (hdr.targetSmp == Core::BROADCAST_TARGET_SMP) {
                        for (uint32 c = 0; c < ch->consumerDop; ++c) {
                            if (!PushLocalTuple(ch, c, tptr, tlen, true))
                                return;
                        }
                    } else {
                        StreamRequire(hdr.targetSmp < ch->consumerDop, "EXT_STREAM_DATA targetSmp");
                        if (!PushLocalTuple(ch, hdr.targetSmp, tptr, tlen, true))
                            return;
                    }
                }
                StreamRequire(off == len, "EXT_STREAM_DATA trailing bytes");
                return;
            }
            case ExtWire::EXT_STREAM_EOS: {
                Core::EosFrame eos{};
                StreamRequire(Core::DecodeEosFrame(body, len, &eos), "EXT_STREAM_EOS frame");
                StreamChannel* ch = FindChannel(eos.planNodeId);
                StreamRequire(ch != nullptr && ch->hasLocalConsumers, "EXT_STREAM_EOS channel");
                if (eos.targetSmp == Core::BROADCAST_TARGET_SMP) {
                    for (uint32 c = 0; c < ch->consumerDop; ++c)
                        PushLocalEos(ch, c);
                } else {
                    StreamRequire(eos.targetSmp < ch->consumerDop, "EXT_STREAM_EOS targetSmp");
                    PushLocalEos(ch, eos.targetSmp);
                }
                return;
            }
            case ExtWire::EXT_STREAM_STOP: {
                uint64 nonce = 0;
                uint32 reason = 0;
                StreamRequire(Core::DecodeStopFrame(body, len, &nonce, &reason) && nonce == baseNonce,
                    "EXT_STREAM_STOP");
                stopped.store(true, std::memory_order_release);
                WakeAllQueues();
                if (group)
                    group->SigStreamThreadClose();
                return;
            }
            case ExtWire::EXT_STREAM_ERROR: {
                uint32 stage = 0;
                int32 code = 0;
                char msg[512] = {};
                StreamRequire(Core::DecodeErrorFrame(body, len, &stage, &code, msg, sizeof(msg)),
                    "EXT_STREAM_ERROR");
                SetRemoteError(code, msg[0] ? msg : "DStore PX remote stream error");
                if (group)
                    group->SigStreamThreadClose();
                return;
            }
            default:
                StreamRequire(false, "unexpected 0x83 opcode during PX stream");
        }
    }

    /* Drain-First Duplex Pump step — MUST ONLY be called by the single PxComm owner thread! */
    bool PumpStep(uint32 waitMs)
    {
        if (localOnly || !extEnabled)
            return false;
        bool progress = false;

        /* 1) Drain all immediately available inbound frames (never starve receives!). */
        for (int burst = 0; burst < 64; ++burst) {
            uint8 ver = 0, op = 0;
            uint32 sz = 0;
            if (!PxCommTryReceiveAny(&comm, &ver, &op, recvScratch, MAX_FRAME_BODY, &sz, 0))
                break;
            progress = true;
            HandleIncomingFrame(ver, op, recvScratch, sz);
            if (remoteError.load(std::memory_order_acquire) ||
                peerCloseRequested.load(std::memory_order_acquire))
                return true;
        }

        /* 2) Flush outbound frames (CONTROL first, then up to 8 BULK frames interleaved with drain). */
        for (int sent = 0; sent < 8; ++sent) {
            OutboundFrame f{};
            bool hasMoreBulk = false;
            pthread_mutex_lock(&outMu);
            if (!outCtrl.empty()) {
                f = outCtrl.front();
                outCtrl.pop_front();
            } else if (!outBulk.empty()) {
                f = outBulk.front();
                outBulk.pop_front();
                hasMoreBulk = !outBulk.empty();
            }
            pthread_mutex_unlock(&outMu);
            if (!f.data)
                break;
            progress = true;
            const bool isData = (f.extOp == ExtWire::EXT_STREAM_DATA);
            if (isData) {
                sentBatches.fetch_add(1, std::memory_order_relaxed);
                sentBytes.fetch_add(f.len, std::memory_order_relaxed);
            }
            PG_TRY();
            {
                PxCommSendExt(&comm, f.extOp, f.data, f.len, isData && hasMoreBulk);
            }
            PG_CATCH();
            {
                free(f.data);
                PG_RE_THROW();
            }
            PG_END_TRY();
            free(f.data);
        }

        /* 3) If completely idle and caller allowed wait, wait up to waitMs on PxComm. */
        if (!progress && waitMs > 0 && !HasOutboundPending()) {
            uint8 ver = 0, op = 0;
            uint32 sz = 0;
            if (PxCommTryReceiveAny(&comm, &ver, &op, recvScratch, MAX_FRAME_BODY, &sz, waitMs)) {
                progress = true;
                HandleIncomingFrame(ver, op, recvScratch, sz);
            }
        }
        return progress;
    }

    void FlushAllOutboundOnOwner()
    {
        if (localOnly || !extEnabled)
            return;
        while (HasOutboundPending() && !remoteError.load(std::memory_order_acquire)) {
            (void)PumpStep(0);
        }
    }

    void SendStopFrameOnOwner(uint32 reason)
    {
        if (localOnly || !extEnabled)
            return;
        bool expected = false;
        if (!stopFrameSent.compare_exchange_strong(expected, true, std::memory_order_acq_rel))
            return;
        uint8 body[Core::STREAM_STOP_BYTES];
        Core::EncodeStopFrame(body, baseNonce, reason);
        PxCommSendExt(&comm, ExtWire::EXT_STREAM_STOP, body, sizeof(body), false);
    }

    void CleanupLocalLanesAndOwners(bool allowFinish, bool isRemotePeer)
    {
        /* 1) Detach/close every scan's local/remote lanes cleanly.
         * With ATTACH_BATCH, when all dop lanes of a scan reached EOF (or none started),
         * pipeline Local::DETACH across all dop lanes simultaneously so PxClose coalesces
         * into ONE DSS gate lock. On early stop / error, close sockets so dstore_worker
         * detaches each lane independently without any batch barrier. */
        for (size_t i = 0; i < scans.size(); ++i) {
            ScanBinding& sc = scans[i];
            bool anyOpen = false;
            bool allReadyForBatchDetach = true;
            for (uint32 l = 0; l < pxDop; ++l) {
                if (sc.laneFds[l] < 0) {
                    allReadyForBatchDetach = false;
                    continue;
                }
                anyOpen = true;
                if (sc.laneStarted[l] && !sc.laneEof[l]) {
                    allReadyForBatchDetach = false;
                }
            }
            if (!anyOpen)
                continue;

            bool anyAbortedMidScan = false;
            if (allReadyForBatchDetach) {
                uint32 detachCmd = Local::DETACH;
                timeval tv = {0, 250000};
                bool allSent = true;
                for (uint32 l = 0; l < pxDop; ++l) {
                    (void)setsockopt(sc.laneFds[l], SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
                    (void)setsockopt(sc.laneFds[l], SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
                    if (!RawTransfer(sc.laneFds[l], &detachCmd, sizeof(detachCmd), true))
                        allSent = false;
                }
                for (uint32 l = 0; l < pxDop; ++l) {
                    Row::RowReply r{};
                    bool ok = allSent && RawTransfer(sc.laneFds[l], &r, sizeof(r), false) &&
                              r.code == 0 && r.bytes == 0;
                    CloseFdSafe(sc.laneFds[l]);
                    if (ok)
                        sc.laneDetached[l] = true;
                    else
                        anyAbortedMidScan = true;
                }
            } else {
                for (uint32 l = 0; l < pxDop; ++l) {
                    if (sc.laneFds[l] >= 0) {
                        CloseFdSafe(sc.laneFds[l]);
                        anyAbortedMidScan = true;
                    }
                }
            }
            if (isRemotePeer && anyAbortedMidScan) {
                (void)TryConfirmRemoteCloseNoThrow(sc.token);
            }
        }

        /* 2) QC only: release owner grants in reverse order (BIND_RELATION scans before ACQUIRE scan #0). */
        if (!isRemotePeer) {
            for (int i = static_cast<int>(scans.size()) - 1; i >= 0; --i) {
                ScanBinding& sc = scans[i];
                if (sc.ownerFd < 0)
                    continue;
                bool allClean = allowFinish;
                for (uint32 l = 0; l < pxDop && allClean; ++l) {
                    if (!sc.laneEof[l] || !sc.laneDetached[l])
                        allClean = false;
                }
                const uint32 cmd = allClean ? Local::FINISH : Local::CANCEL;
                (void)TryEndLaneNoThrow(sc.ownerFd, cmd);
            }
        }
    }
};

/* Global side-table mapping StreamNodeGroup* -> PxStreamHub* (zero StreamNodeGroup ABI change). */
struct HubRegistry {
    pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    struct Entry {
        StreamNodeGroup* group;
        PxStreamHub* hub;
    };
    std::vector<Entry> entries;

    void Register(StreamNodeGroup* g, PxStreamHub* h)
    {
        pthread_mutex_lock(&mu);
        entries.push_back({g, h});
        pthread_mutex_unlock(&mu);
    }

    PxStreamHub* Find(StreamNodeGroup* g)
    {
        if (!g)
            return nullptr;
        pthread_mutex_lock(&mu);
        PxStreamHub* found = nullptr;
        for (const auto& e : entries) {
            if (e.group == g) {
                found = e.hub;
                break;
            }
        }
        pthread_mutex_unlock(&mu);
        return found;
    }

    PxStreamHub* Unregister(StreamNodeGroup* g)
    {
        if (!g)
            return nullptr;
        pthread_mutex_lock(&mu);
        PxStreamHub* found = nullptr;
        for (auto it = entries.begin(); it != entries.end(); ++it) {
            if (it->group == g) {
                found = it->hub;
                entries.erase(it);
                break;
            }
        }
        pthread_mutex_unlock(&mu);
        return found;
    }
};

HubRegistry g_hubRegistry;

void InitHubChannels(PxStreamHub* hub, const PlanAnalysis& analysis)
{
    uint32 localProducers = 0;
    const uint32 stride = Core::MAX_STREAM_DOP + 1;
    for (const auto& ds : analysis.streams) {
        StreamChannel* ch = new StreamChannel();
        ch->planNodeId = ds.planNodeId;
        ch->consumerDop = ds.consumerDop;
        ch->producerDop = ds.producerDop;
        ch->isGather = ds.isGather;
        ch->hasLocalConsumers = (hub->isQc || !ds.isGather);
        const uint32 expEos = hub->localOnly ? ds.producerDop : (2U * ds.producerDop);
        if (ch->hasLocalConsumers) {
            for (uint32 c = 0; c < ds.consumerDop; ++c)
                ch->queues[c].Init(expEos);
        }
        ch->batches.resize(ds.producerDop * stride);
        for (uint32 p = 0; p < ds.producerDop; ++p)
            ch->rrCounter[p].store(0, std::memory_order_relaxed);
        hub->streams.push_back(ch);
        localProducers += ds.producerDop;
    }
    hub->totalLocalProducers.store(localProducers, std::memory_order_release);
}

void RecordMetrics(const PxStreamHub* hub)
{
    if (!hub)
        return;
    uint64 localRows = 0;
    for (const auto& sc : hub->scans) {
        for (uint32 l = 0; l < hub->pxDop; ++l)
            localRows += sc.laneScanned[l];
    }
    t_lastMetrics.queryId = hub->queryId;
    t_lastMetrics.generation = hub->generation;
    t_lastMetrics.localScanRows = localRows;
    t_lastMetrics.remoteScanRows = hub->remoteScanRows;
    t_lastMetrics.sentBatches = hub->sentBatches.load(std::memory_order_relaxed);
    t_lastMetrics.sentBytes = hub->sentBytes.load(std::memory_order_relaxed);
    t_lastMetrics.sentTuples = hub->sentTuples.load(std::memory_order_relaxed);
    t_lastMetrics.recvBatches = hub->recvBatches.load(std::memory_order_relaxed);
    t_lastMetrics.recvBytes = hub->recvBytes.load(std::memory_order_relaxed);
    t_lastMetrics.recvTuples = hub->recvTuples.load(std::memory_order_relaxed);
    t_lastMetrics.numScans = static_cast<uint32>(hub->scans.size());
    t_lastMetrics.numStreams = static_cast<uint32>(hub->streams.size());
    t_lastMetrics.pxDop = hub->pxDop;
    t_lastMetrics.localOnly = hub->localOnly;
    t_lastMetrics.valid = true;
}

bool ValidateRelationSchemaAgainstToken(Oid relid, const Local::Token& tok)
{
    Relation rel = relation_open(relid, AccessShareLock);
    bool ok = (rel->rd_node.dbNode == tok.schema.db &&
               rel->rd_node.relNode == tok.schema.rel &&
               rel->rd_rel->reltablespace == Row::ROW_SPACE);
    relation_close(rel, AccessShareLock);
    return ok;
}

void RaiseHubErrorIfAny(PxStreamHub* hub)
{
    if (!hub)
        return;
    /* Child StreamThreads must NEVER consume StreamNodeGroup's one-shot getProducerEdata()
     * CAS or duplicate errors; only the top consumer (QC main thread) rethrows to the client. */
    if (!StreamTopConsumerAmI()) {
        if (hub->localError.load(std::memory_order_acquire) ||
            hub->remoteError.load(std::memory_order_acquire)) {
            u_sess->exec_cxt.executorStopFlag = true;
        }
        return;
    }
    if (hub->localError.load(std::memory_order_acquire)) {
        int32 code = ERRCODE_DATA_EXCEPTION;
        char msg[512] = {};
        pthread_mutex_lock(&hub->errMu);
        code = hub->localSqlErrCode;
        memcpy(msg, hub->localErrMsg, sizeof(msg));
        pthread_mutex_unlock(&hub->errMu);
        if (hub->group) {
            ErrorData* edata = hub->group->getProducerEdata();
            if (edata && edata->message && edata->message[0] != '\0') {
                code = edata->sqlerrcode;
                size_t len = strlen(edata->message);
                if (len >= sizeof(msg))
                    len = sizeof(msg) - 1;
                memcpy(msg, edata->message, len);
                msg[len] = '\0';
            }
        }
        /* Always ereport fresh on QC main thread so output_to_client=true is guaranteed! */
        ereport(ERROR, (errcode(code), errmsg("%s", msg[0] ? msg : "DStore PX local stream worker error")));
    }
    if (hub->remoteError.load(std::memory_order_acquire)) {
        int32 code = ERRCODE_DATA_EXCEPTION;
        char msg[512] = {};
        pthread_mutex_lock(&hub->errMu);
        code = hub->remoteSqlErrCode;
        memcpy(msg, hub->remoteErrMsg, sizeof(msg));
        pthread_mutex_unlock(&hub->errMu);
        ereport(ERROR, (errcode(code), errmsg("%s", msg[0] ? msg : "DStore PX remote stream error")));
    }
}

/* Receive control-only during setup / teardown. */
void ReceiveControlChecked(PxComm* comm, uint64 expectedNonce, uint8* outOp,
    uint8* buf, uint32 cap, uint32* outLen)
{
    StreamRequire(PxCommReceiveControl(comm, outOp, buf, cap, outLen, true), "stream control receive");
    if (*outOp == Wire::CANCEL) {
        StreamRequire(Wire::ValidCancel(buf, *outLen, expectedNonce), "stream cancel token");
        ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX stream cancelled by peer")));
    }
    if (*outOp == Wire::FAILURE) {
        const Wire::FailureInfo f(buf);
        ereport(ERROR, (errcode(f.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION),
            errmsg("DStore PX peer failed at stage %u (SQLSTATE %s)", f.stage, f.sqlstate)));
    }
}

} // namespace

/* =========================================================================
 * Public API Implementation
 * ========================================================================= */

int DstorePxStreamGetMode()
{
    const char* val = GetConfigOption("dstore_px_stream_mode", true, false);
    if (!val)
        return 0;
    if (strcmp(val, "force") == 0)
        return 2;
    if (strcmp(val, "auto") == 0)
        return 1;
    return 0;
}

int DstorePxStreamGetDop()
{
    const config_generic* opt = find_option("dstore_px_dop", false, DEBUG1);
    int dop = 4;
    if (opt && opt->vartype == PGC_INT)
        dop = *((const config_int*)opt)->variable;
    if (dop < 2)
        return 0;
    if (dop > static_cast<int>(Core::MAX_STREAM_DOP))
        dop = static_cast<int>(Core::MAX_STREAM_DOP);
    return dop;
}

bool DstorePxStreamPlanningActive()
{
    return t_planningActive;
}

bool DstorePxStreamForcePlanning()
{
    return t_planningActive && t_planningForce;
}

void DstorePxStreamSetPlanning(bool active, bool force)
{
    t_planningActive = active;
    t_planningForce = active && force;
}

static bool CheckQueryDstoreRels(Query* parse, int& dstoreRels, int depth)
{
    if (!parse || !IsA(parse, Query) || depth > 8 ||
        parse->commandType != CMD_SELECT ||
        parse->utilityStmt != NULL || parse->rowMarks != NIL ||
        parse->hasModifyingCTE || parse->hasForUpdate ||
        parse->rtable == NIL || parse->cteList != NIL) {
        return false;
    }
    ListCell* lc = NULL;
    foreach (lc, parse->rtable) {
        RangeTblEntry* rte = static_cast<RangeTblEntry*>(lfirst(lc));
        if (rte->rtekind == RTE_RELATION) {
            if (!CheckDstoreRelationOid(rte->relid))
                return false;
            ++dstoreRels;
        } else if (rte->rtekind == RTE_SUBQUERY) {
            if (!CheckQueryDstoreRels(rte->subquery, dstoreRels, depth + 1))
                return false;
        } else if (rte->rtekind == RTE_JOIN) {
            continue;
        } else {
            return false;
        }
    }
    return true;
}

bool DstorePxStreamQueryPrecheck(Query* parse)
{
    if (RecoveryInProgress() || IsolationIsSerializable())
        return false;
    int dstoreRels = 0;
    if (!CheckQueryDstoreRels(parse, dstoreRels, 0))
        return false;
    return dstoreRels >= 1 && dstoreRels <= static_cast<int>(Core::MAX_STREAM_SCANS);
}

bool DstorePxStreamValidatePlan(PlannedStmt* stmt, int expectedDop)
{
    PlanAnalysis analysis;
    return AnalyzePlan(stmt, expectedDop, analysis);
}

void DstorePxStreamPrepare(PlannedStmt* pstmt, EState* estate, StreamNodeGroup* group)
{
    if (!pstmt || pstmt->dstorePxEligible != 3 || !group)
        return;
    /* Peer already registered its hub before calling StartUpStreamInParallel. */
    if (g_hubRegistry.Find(group) != nullptr)
        return;

    const int pxDop = (pstmt->query_dop > 1 && pstmt->query_dop <= static_cast<int>(Core::MAX_STREAM_DOP))
        ? pstmt->query_dop : DstorePxStreamGetDop();
    PlanAnalysis analysis;
    StreamRequire(AnalyzePlan(pstmt, pxDop, analysis), "stream plan validation");

    PxStreamHub* hub = new (std::nothrow) PxStreamHub();
    StreamRequire(hub != nullptr, "PxStreamHub allocation");
    hub->group = group;
    hub->isQc = true;
    hub->pxDop = static_cast<uint32>(pxDop);
    hub->topGatherNodeId = static_cast<uint32>(analysis.topGather->scan.plan.plan_node_id);
    hub->queryId = pstmt->queryId;
    hub->localNode = static_cast<uint32>(PxCommSlot() >= 0 ? PxCommSlot() : 0);
    hub->peerNode = 1U - hub->localNode;

    const uint64 execId = PxCommNextExecId();
    StreamRequire(execId != 0, "stream execution id");
    hub->execution = execId;

    /* Allocate PxCommState / buffers in group->m_streamRuntimeContext so they outlive
     * FreeExecutorState(es_query_cxt) until StreamNodeGroup::deInit -> DstorePxStreamRelease! */
    MemoryContext prevCxt = CurrentMemoryContext;
    if (group->m_streamRuntimeContext != NULL) {
        MemoryContextSwitchTo(group->m_streamRuntimeContext);
    }

    PG_TRY();
    {
        /* 1) Check 2-node admission; fall back cleanly to local 1xDOP SMP if peer unavailable. */
        if (PxCommAdmit(&hub->comm, execId)) {
            hub->commOpened = true;
            hub->localOnly = false;
        } else {
            hub->localOnly = true;
        }

        /* 2) Acquire same-root DStore read view across ALL SeqScans (Scan[0] ACQUIRE + pipelined BIND_RELATION). */
        hub->scans.resize(analysis.scans.size());
        for (size_t i = 0; i < analysis.scans.size(); ++i) {
            ScanBinding& sc = hub->scans[i];
            sc.planNodeId = analysis.scans[i].planNodeId;
            sc.relid = analysis.scans[i].relid;
            Relation rel = relation_open(sc.relid, AccessShareLock);
            sc.dbNode = rel->rd_node.dbNode;
            sc.relNode = rel->rd_node.relNode;
            relation_close(rel, AccessShareLock);
        }
        {
            ScanBinding& sc0 = hub->scans[0];
            sc0.token = {};
            sc0.token.execution = execId;
            sc0.token.schema.db = sc0.dbNode;
            sc0.token.schema.rel = sc0.relNode;
            sc0.token.local = hub->pxDop;
            sc0.token.remote = hub->localOnly ? 0 : hub->pxDop;
            OpenWorkerAcquire(sc0.ownerFd, sc0.token);
            StreamRequire(Local::Valid(sc0.token) && sc0.token.execution == execId &&
                sc0.token.local == hub->pxDop &&
                sc0.token.remote == (hub->localOnly ? 0U : hub->pxDop), "stream DStore grant");
            OpenWorkerBindRelationsBatch(hub->scans, execId, hub->pxDop, hub->localOnly ? 0 : hub->pxDop);
        }
        hub->generation = hub->scans[0].token.root.generation;
        hub->baseNonce = hub->scans[0].token.nonce;

        /* 3) Check peer drain before connect; if draining, re-acquire local-only cleanly. */
        if (!hub->localOnly && PxCommPeerDraining(&hub->comm, execId, hub->generation, false)) {
            hub->CleanupLocalLanesAndOwners(false, false);
            PxCommClose(&hub->comm);
            hub->commOpened = false;
            hub->localOnly = true;
            const uint64 localExecId = PxCommNextExecId();
            hub->execution = localExecId;
            ScanBinding& sc0 = hub->scans[0];
            sc0.token = {};
            sc0.token.execution = localExecId;
            sc0.token.schema.db = sc0.dbNode;
            sc0.token.schema.rel = sc0.relNode;
            sc0.token.local = hub->pxDop;
            sc0.token.remote = 0;
            OpenWorkerAcquire(sc0.ownerFd, sc0.token);
            OpenWorkerBindRelationsBatch(hub->scans, localExecId, hub->pxDop, 0);
            hub->generation = hub->scans[0].token.root.generation;
            hub->baseNonce = hub->scans[0].token.nonce;
        }

        /* 4) If 2-node mode, dispatch plan FIRST so Peer attaches concurrently while QC attaches! */
        bool remoteDispatched = false;
        if (!hub->localOnly) {
            /* Serialize PlannedStmt + LZ4 compress + Params + ScanMeta payload.
             * Guard upstream single-node _outPlannedStmt/_readPlannedStmt mismatch:
             * when nodesDefinition == NULL, temporarily zero num_nodes so
             * _readPlannedStmt does not try to parse non-existent nodesDefinition[0]. */
            const int savedNumNodes = pstmt->num_nodes;
            if (pstmt->nodesDefinition == NULL)
                pstmt->num_nodes = 0;
            char* planStr = nodeToString(pstmt);
            pstmt->num_nodes = savedNumNodes;
            StreamRequire(planStr != NULL, "nodeToString(PlannedStmt)");
            const uint32 planRawBytes = static_cast<uint32>(strlen(planStr));
            StreamRequire(planRawBytes > 0 && planRawBytes <= MAX_PLAN_RAW_BYTES, "PlannedStmt size");
            const int maxComp = LZ4_compressBound(static_cast<int>(planRawBytes));
            std::vector<uint8> compPlan(static_cast<size_t>(maxComp));
            const int compLen = LZ4_compress_default(planStr, reinterpret_cast<char*>(compPlan.data()),
                static_cast<int>(planRawBytes), maxComp);
            pfree(planStr);
            StreamRequire(compLen > 0, "LZ4 compress PlannedStmt");
            compPlan.resize(static_cast<size_t>(compLen));

            std::vector<uint8> paramBuf;
            StreamRequire(EncodeParamList(estate ? estate->es_param_list_info : NULL, paramBuf),
                "ParamListInfo encoding");

            /* ScanMeta[] = for each scan: [planNodeId:4][relid:4][token:8*TOKEN_WORDS] */
            const uint32 perScanBytes = 8 + 8 * Local::TOKEN_WORDS;
            const uint32 scanMetaBytes = static_cast<uint32>(hub->scans.size()) * perScanBytes;
            std::vector<uint8> blob;
            blob.reserve(scanMetaBytes + compPlan.size() + paramBuf.size());
            for (auto& sc : hub->scans) {
                AppendU32(blob, static_cast<uint32>(sc.planNodeId));
                AppendU32(blob, static_cast<uint32>(sc.relid));
                uint8 tokBytes[8 * Local::TOKEN_WORDS];
                EncodeToken(tokBytes, sc.token);
                AppendBytes(blob, tokBytes, sizeof(tokBytes));
            }
            AppendBytes(blob, compPlan.data(), compPlan.size());
            AppendBytes(blob, paramBuf.data(), paramBuf.size());

            const uint32 window = LimitBytesGuc("dstore_px_window_kb", 256 * 1024);
            const uint32 frame = LimitBytesGuc("dstore_px_frame_kb", 64 * 1024);
            const uint32 maxChunkPayload = Min(frame, static_cast<uint32>(Wire::BLOCK_LIMIT)) - Wire::HEADER - 8;
            const uint32 totalChunks = static_cast<uint32>((blob.size() + maxChunkPayload - 1) / maxChunkPayload);

            PxCommConnect(&hub->comm, execId, PX_STREAM_TIMEOUT_MS);

            /* Build compact Wire::PREPARE: GRANT_BYTES + 4 (magic+kind) + STREAM_PREPARE_HDR_BYTES */
            uint8 prepBuf[GRANT_BYTES + 4 + Core::STREAM_PREPARE_HDR_BYTES];
            uint8* ptr = prepBuf;
            Wire::Put(ptr + 0, hub->scans[0].relid, 4);
            Wire::Put(ptr + 4, GetUserId(), 4);
            Wire::Put(ptr + 8, GetSessionUserId(), 4);
            Wire::Put(ptr + 12, u_sess->proc_cxt.MyDatabaseId, 4);
            ptr += 16;
            EncodeToken(ptr, hub->scans[0].token);
            ptr += 8 * Local::TOKEN_WORDS;
            Wire::Put(ptr + 0, ExtWire::PREPARE_EXT_MAGIC, 2);
            Wire::Put(ptr + 2, ExtWire::EXT_STREAM_PLAN, 2);
            ptr += 4;

            Core::PrepareHeader ph{};
            ph.magic = Core::STREAM_PLAN_MAGIC;
            ph.numScans = static_cast<uint16>(hub->scans.size());
            ph.pxDop = static_cast<uint16>(hub->pxDop);
            ph.topGatherNodeId = hub->topGatherNodeId;
            ph.planCompBytes = static_cast<uint32>(compPlan.size());
            ph.planRawBytes = planRawBytes;
            ph.paramBytes = static_cast<uint32>(paramBuf.size());
            ph.scanMetaBytes = scanMetaBytes;
            ph.windowBytes = window;
            ph.frameBytes = frame;
            ph.totalChunks = totalChunks;
            ph.queryId = hub->queryId;
            Core::EncodePrepareHeader(ptr, ph);

            PxCommSend(&hub->comm, Wire::PREPARE, prepBuf, sizeof(prepBuf));

            /* Wait for Wire::READY (or Wire::CLOSED decline if peer started draining). */
            uint8 op = 0;
            uint32 rlen = 0;
            ReceiveControlChecked(&hub->comm, hub->baseNonce, &op, hub->recvScratch, MAX_FRAME_BODY, &rlen);
            if (op == Wire::CLOSED) {
                StreamRequire(Wire::ValidClosed(hub->recvScratch, rlen, hub->baseNonce, 2),
                    "stream prepare decline");
                /* Peer declined before attach -> fail closed to local SMP! */
                hub->CleanupLocalLanesAndOwners(false, false);
                PxCommClose(&hub->comm);
                hub->commOpened = false;
                hub->localOnly = true;
                const uint64 localExecId = PxCommNextExecId();
                hub->execution = localExecId;
                ScanBinding& sc0 = hub->scans[0];
                sc0.token = {};
                sc0.token.execution = localExecId;
                sc0.token.schema.db = sc0.dbNode;
                sc0.token.schema.rel = sc0.relNode;
                sc0.token.local = hub->pxDop;
                sc0.token.remote = 0;
                OpenWorkerAcquire(sc0.ownerFd, sc0.token);
                OpenWorkerBindRelationsBatch(hub->scans, localExecId, hub->pxDop, 0);
                hub->generation = hub->scans[0].token.root.generation;
                hub->baseNonce = hub->scans[0].token.nonce;
            } else {
                StreamRequire(op == Wire::READY && rlen == 24 &&
                    Wire::Get(hub->recvScratch, 8) == hub->baseNonce &&
                    Wire::Get(hub->recvScratch + 8, 8) == hub->pxDop,
                    "stream Wire::READY");
                const uint32 peerWin = static_cast<uint32>(Wire::Get(hub->recvScratch + 16, 4));
                const uint32 peerFrm = static_cast<uint32>(Wire::Get(hub->recvScratch + 20, 4));
                const uint32 negWin = Min(window, peerWin);
                const uint32 negFrm = Min(frame, peerFrm);
                StreamRequire(Wire::Flow::ValidLimits(negWin, negFrm), "stream negotiated limits");
                hub->framePayloadLimit = Min(Core::BATCH_TARGET_BYTES, negFrm - Wire::HEADER);
                PxCommEnableExtExchange(&hub->comm, negFrm);
                hub->extEnabled = true;

                /* Send chunked plan + scan tokens + params over BULK (0x83). */
                std::vector<uint8> chunkBuf;
                for (uint32 seq = 0; seq < totalChunks; ++seq) {
                    const size_t off = static_cast<size_t>(seq) * maxChunkPayload;
                    const size_t take = Min(static_cast<size_t>(maxChunkPayload), blob.size() - off);
                    chunkBuf.resize(8 + take);
                    Core::PutLE(chunkBuf.data() + 0, seq, 4);
                    Core::PutLE(chunkBuf.data() + 4, totalChunks, 4);
                    if (take > 0)
                        memcpy(chunkBuf.data() + 8, blob.data() + off, take);
                    PxCommSendExt(&hub->comm, ExtWire::EXT_STREAM_PLAN_CHUNK,
                        chunkBuf.data(), static_cast<uint32>(chunkBuf.size()), seq + 1 < totalChunks);
                }

                /* OVERLAP: attach ALL QC local lanes via pipelined ATTACH_BATCH while Peer
                 * deserializes, locks, and attaches ALL remote lanes on Node B simultaneously! */
                AttachAllScansBatch(hub->scans, hub->pxDop, false);

                /* Wait for EXT_STREAM_READY (Peer validated plan, ACLs, locks, and attached ALL remote lanes). */
                for (;;) {
                    uint8 ver = 0, rop = 0;
                    uint32 sz = 0;
                    if (!PxCommTryReceiveAny(&hub->comm, &ver, &rop, hub->recvScratch, MAX_FRAME_BODY, &sz, 50))
                        continue;
                    if (ver == ExtWire::EXT_VERSION && rop == ExtWire::EXT_STREAM_READY) {
                        uint64 rnonce = 0;
                        uint32 attached = 0, flags = 0;
                        StreamRequire(Core::DecodeReadyFrame(hub->recvScratch, sz, &rnonce, &attached, &flags) &&
                            rnonce == hub->baseNonce && attached == hub->scans.size() * hub->pxDop,
                            "EXT_STREAM_READY");
                        break;
                    }
                    hub->HandleIncomingFrame(ver, rop, hub->recvScratch, sz);
                    RaiseHubErrorIfAny(hub);
                }

                /* Initialize channels BEFORE sending Wire::START so QC queues are ready immediately. */
                InitHubChannels(hub, analysis);
                g_hubRegistry.Register(group, hub);

                uint8 startBody[16];
                Wire::Put(startBody + 0, hub->baseNonce, 8);
                Wire::Put(startBody + 8, negWin, 4);
                Wire::Put(startBody + 12, negFrm, 4);
                PxCommSend(&hub->comm, Wire::START, startBody, sizeof(startBody));
                /* Pre-START all QC lanes immediately so dstore_worker scans while StreamThreads boot! */
                PreStartAllScansBatch(hub->scans, hub->pxDop);
                remoteDispatched = true;
            }
        }

        /* Local-only SMP fallback path */
        if (!remoteDispatched) {
            AttachAllScansBatch(hub->scans, hub->pxDop, false);
            InitHubChannels(hub, analysis);
            g_hubRegistry.Register(group, hub);
            PreStartAllScansBatch(hub->scans, hub->pxDop);
        }
    }
    PG_CATCH();
    {
        MemoryContextSwitchTo(prevCxt);
        (void)g_hubRegistry.Unregister(group);
        hub->CleanupLocalLanesAndOwners(false, false);
        if (hub->commOpened)
            PxCommClose(&hub->comm);
        delete hub;
        PG_RE_THROW();
    }
    PG_END_TRY();
    MemoryContextSwitchTo(prevCxt);
}

void DstorePxStreamRelease(StreamNodeGroup* group, int streamStatus)
{
    PxStreamHub* hub = g_hubRegistry.Unregister(group);
    if (!hub)
        return;

    /* Peer manages its own cleanup inside DstorePxStreamRunRemote(). */
    if (!hub->isQc)
        return;

    const bool hadError = (streamStatus == STREAM_ERROR) ||
                          hub->localError.load(std::memory_order_acquire) ||
                          hub->remoteError.load(std::memory_order_acquire);
    const bool earlyStop = !hadError && !hub->topGatherEof.load(std::memory_order_acquire);

    if (!hub->localOnly && hub->commOpened) {
        MemoryContext saved = CurrentMemoryContext;
        PG_TRY();
        {
            if (hadError) {
                if (PxCommBeginAbort(&hub->comm, hub->execution, 250)) {
                    uint8 cancelBuf[Wire::CANCEL_BYTES];
                    Wire::EncodeCancel(cancelBuf, hub->baseNonce, 2);
                    PxCommSend(&hub->comm, Wire::CANCEL, cancelBuf, sizeof(cancelBuf));
                    for (;;) {
                        uint8 op = 0;
                        uint32 len = 0;
                        if (!PxCommReceiveControl(&hub->comm, &op, hub->recvScratch, MAX_FRAME_BODY, &len, true))
                            break;
                        if (op == Wire::CLOSED)
                            break;
                    }
                }
            } else {
                if (earlyStop) {
                    hub->SendStopFrameOnOwner(1);
                }
                uint8 closeReq[8];
                Wire::Put(closeReq, hub->baseNonce, 8);
                PxCommSend(&hub->comm, Wire::CLOSE_REQUEST, closeReq, sizeof(closeReq));
                /* Drain any trailing 0x83 BULK/CONTROL frames until Peer's Wire::CLOSED arrives. */
                for (;;) {
                    uint8 ver = 0, op = 0;
                    uint32 sz = 0;
                    if (!PxCommTryReceiveAny(&hub->comm, &ver, &op, hub->recvScratch, MAX_FRAME_BODY, &sz, 50))
                        continue;
                    if (ver == Wire::TRIAL_VERSION && op == Wire::CLOSED) {
                        const uint8 expectedStatus = earlyStop ? 1 : 0;
                        if (Wire::ValidClosed(hub->recvScratch, sz, hub->baseNonce, 0)) {
                            hub->remoteScanRows = Wire::Get(hub->recvScratch + 9, 8);
                        } else {
                            StreamRequire(Wire::ValidClosed(hub->recvScratch, sz, hub->baseNonce, expectedStatus),
                                "stream CLOSED receipt");
                        }
                        break;
                    }
                    if (ver == Wire::TRIAL_VERSION && (op == Wire::FAILURE || op == Wire::CANCEL)) {
                        break;
                    }
                }
            }
        }
        PG_CATCH();
        {
            MemoryContextSwitchTo(saved);
            ErrorData* cleanupErr = CopyErrorData();
            FlushErrorState();
            ereport(LOG, (errmsg("DStore PX stream QC release cleanup warning exec=%lu: %s",
                hub->execution, cleanupErr->message)));
            FreeErrorData(cleanupErr);
        }
        PG_END_TRY();
        PxCommClose(&hub->comm);
    }

    hub->CleanupLocalLanesAndOwners(!hadError && !earlyStop, false);
    RecordMetrics(hub);
    delete hub;
}

bool DstorePxStreamIsGroupActive(StreamNodeGroup* group)
{
    return g_hubRegistry.Find(group) != nullptr;
}

bool DstorePxStreamIsActive()
{
    return u_sess->stream_cxt.global_obj != NULL &&
           g_hubRegistry.Find(u_sess->stream_cxt.global_obj) != nullptr;
}

void DstorePxStreamSetLastHash(uint64_t hashValue)
{
    t_lastHashValue = hashValue;
}

bool DstorePxStreamSendBroadcast(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp,
    TupleTableSlot* slot)
{
    PxStreamHub* hub = g_hubRegistry.Find(group);
    if (!hub)
        return false;
    if (hub->stopped.load(std::memory_order_acquire) ||
        hub->localError.load(std::memory_order_acquire) ||
        hub->remoteError.load(std::memory_order_acquire)) {
        u_sess->exec_cxt.executorStopFlag = true;
        return false;
    }
    StreamChannel* ch = hub->FindChannel(planNodeId);
    StreamRequire(ch != nullptr && srcSmp < ch->producerDop, "PX stream broadcast channel");

    MinimalTuple mtup = ExecCopySlotMinimalTuple(slot, false);
    const uint8* raw = reinterpret_cast<const uint8*>(mtup);
    const uint32 len = mtup->t_len;

    if (ch->hasLocalConsumers) {
        for (uint32 c = 0; c < ch->consumerDop; ++c) {
            if (!hub->PushLocalTuple(ch, c, raw, len, false)) {
                pfree(mtup);
                return false;
            }
        }
    }
    if (!hub->localOnly) {
        /* 1x wire transfer with BROADCAST_TARGET_SMP (0xFFFF) -> peer fans out locally! */
        hub->AppendToRemoteBatch(ch, srcSmp, Core::BROADCAST_TARGET_SMP, raw, len);
    }
    pfree(mtup);
    return true;
}

bool DstorePxStreamSendRedistribute(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp,
    TupleTableSlot* slot)
{
    PxStreamHub* hub = g_hubRegistry.Find(group);
    if (!hub)
        return false;
    if (hub->stopped.load(std::memory_order_acquire) ||
        hub->localError.load(std::memory_order_acquire) ||
        hub->remoteError.load(std::memory_order_acquire)) {
        u_sess->exec_cxt.executorStopFlag = true;
        return false;
    }
    StreamChannel* ch = hub->FindChannel(planNodeId);
    StreamRequire(ch != nullptr && srcSmp < ch->producerDop, "PX stream redistribute channel");

    const uint32 numNodes = hub->localOnly ? 1U : 2U;
    const Core::RouteTarget tgt = Core::RouteHash(t_lastHashValue, numNodes, ch->consumerDop);

    MinimalTuple mtup = ExecCopySlotMinimalTuple(slot, false);
    const uint8* raw = reinterpret_cast<const uint8*>(mtup);
    const uint32 len = mtup->t_len;

    bool ok = true;
    if (hub->localOnly || tgt.node == hub->localNode) {
        ok = hub->PushLocalTuple(ch, tgt.smp, raw, len, false);
    } else {
        hub->AppendToRemoteBatch(ch, srcSmp, static_cast<uint16>(tgt.smp), raw, len);
    }
    pfree(mtup);
    return ok;
}

bool DstorePxStreamSendRoundRobin(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp,
    TupleTableSlot* slot, bool isGather)
{
    PxStreamHub* hub = g_hubRegistry.Find(group);
    if (!hub)
        return false;
    if (hub->stopped.load(std::memory_order_acquire) ||
        hub->localError.load(std::memory_order_acquire) ||
        hub->remoteError.load(std::memory_order_acquire)) {
        u_sess->exec_cxt.executorStopFlag = true;
        return false;
    }
    StreamChannel* ch = hub->FindChannel(planNodeId);
    StreamRequire(ch != nullptr && srcSmp < ch->producerDop, "PX stream roundrobin/gather channel");

    MinimalTuple mtup = ExecCopySlotMinimalTuple(slot, false);
    const uint8* raw = reinterpret_cast<const uint8*>(mtup);
    const uint32 len = mtup->t_len;

    bool ok = true;
    if (isGather || ch->isGather) {
        if (hub->isQc) {
            ok = hub->PushLocalTuple(ch, 0, raw, len, false);
        } else {
            hub->AppendToRemoteBatch(ch, srcSmp, 0, raw, len);
        }
    } else {
        const uint32 numNodes = hub->localOnly ? 1U : 2U;
        const uint32 seq = ch->rrCounter[srcSmp].fetch_add(1, std::memory_order_relaxed);
        const uint32 total = numNodes * ch->consumerDop;
        const uint32 gslot = seq % total;
        const uint32 tgtNode = gslot / ch->consumerDop;
        const uint32 tgtSmp = gslot % ch->consumerDop;
        if (hub->localOnly || tgtNode == hub->localNode) {
            ok = hub->PushLocalTuple(ch, tgtSmp, raw, len, false);
        } else {
            hub->AppendToRemoteBatch(ch, srcSmp, static_cast<uint16>(tgtSmp), raw, len);
        }
    }
    pfree(mtup);
    return ok;
}

bool DstorePxStreamFinalizeProducer(StreamNodeGroup* group, uint32_t planNodeId, uint32_t srcSmp)
{
    PxStreamHub* hub = g_hubRegistry.Find(group);
    if (!hub)
        return false;
    StreamChannel* ch = hub->FindChannel(planNodeId);
    if (!ch || srcSmp >= ch->producerDop)
        return false;

    /* 1) Flush ALL pending remote batches for (planNodeId, srcSmp) BEFORE sending EOS (FIFO BULK!). */
    if (!hub->localOnly) {
        const uint32 stride = Core::MAX_STREAM_DOP + 1;
        for (uint32 slot = 0; slot < stride; ++slot) {
            hub->FlushBatch(ch->batches[srcSmp * stride + slot]);
        }
        /* Peer sends EOS for topGather to QC (targetSmp=0); QC never sends topGather EOS to Peer. */
        if (!ch->isGather || !hub->isQc) {
            Core::EosFrame eos{};
            eos.planNodeId = planNodeId;
            eos.srcSmp = static_cast<uint16>(srcSmp);
            eos.targetSmp = ch->isGather ? 0 : Core::BROADCAST_TARGET_SMP;
            eos.flags = 0;
            uint8 body[Core::STREAM_EOS_BYTES];
            Core::EncodeEosFrame(body, eos);
            (void)hub->EnqueueOutbound(ExtWire::EXT_STREAM_EOS, body, sizeof(body), false);
        }
    }

    /* 2) Deliver local EOS to all local consumers of this stream channel. */
    if (ch->hasLocalConsumers) {
        for (uint32 c = 0; c < ch->consumerDop; ++c)
            hub->PushLocalEos(ch, c);
    }

    hub->finishedLocalProducers.fetch_add(1, std::memory_order_release);
    pthread_mutex_lock(&hub->outMu);
    pthread_cond_signal(&hub->outCv);
    pthread_mutex_unlock(&hub->outMu);
    return true;
}

bool DstorePxStreamRecvTuple(StreamState* node)
{
    PxStreamHub* hub = g_hubRegistry.Find(u_sess->stream_cxt.global_obj);
    StreamRequire(hub != nullptr, "active PxStreamHub");
    const uint32 planNodeId = static_cast<uint32>(node->ss.ps.plan->plan_node_id);
    const uint32 smpId = StreamTopConsumerAmI() ? 0U : static_cast<uint32>(u_sess->stream_cxt.smp_id);
    StreamChannel* ch = hub->FindChannel(planNodeId);
    StreamRequire(ch != nullptr && ch->hasLocalConsumers && smpId < ch->consumerDop, "PX stream consumer queue");

    const bool isQcPumpThread = hub->isQc && StreamTopConsumerAmI() && !hub->localOnly;
    ConsumerQueue& q = ch->queues[smpId];
    uint32 fastPops = 0;
    uint32 idlePumps = 0;

    for (;;) {
        CHECK_FOR_INTERRUPTS();
        RaiseHubErrorIfAny(hub);

        /* QC main thread keeps PxComm pumped continuously so nested streams never stall! */
        if (isQcPumpThread && (hub->HasOutboundPending() || (fastPops & 31U) == 0)) {
            (void)hub->PumpStep(0);
            RaiseHubErrorIfAny(hub);
        }

        RawTupleItem item{nullptr, 0, false};
        bool eof = false;
        pthread_mutex_lock(&q.mu);
        if (!q.items.empty()) {
            item = q.items.front();
            q.items.pop_front();
            q.queuedBytes = (q.queuedBytes >= item.len) ? (q.queuedBytes - item.len) : 0;
            pthread_cond_signal(&q.spaceCv);
        } else if (q.eosReceived >= q.expectedEos || q.closed ||
                   hub->stopped.load(std::memory_order_acquire) ||
                   hub->localError.load(std::memory_order_acquire) ||
                   hub->remoteError.load(std::memory_order_acquire)) {
            eof = true;
        }
        pthread_mutex_unlock(&q.mu);

        if (item.bytes != nullptr) {
            ++fastPops;
            if (item.fromRemote) {
                hub->remoteBufferedBytes.fetch_sub(item.len, std::memory_order_relaxed);
            }
            TupleTableSlot* slot = node->ss.ps.ps_ResultTupleSlot;
            MinimalTuple mtup = static_cast<MinimalTuple>(MemoryContextAlloc(slot->tts_mcxt, item.len));
            memcpy(mtup, item.bytes, item.len);
            free(item.bytes);
            ExecStoreMinimalTuple(mtup, slot, true);
            return true;
        }

        if (eof) {
            RaiseHubErrorIfAny(hub);
            if (ch->isGather && hub->isQc && q.eosReceived >= q.expectedEos) {
                hub->topGatherEof.store(true, std::memory_order_release);
            }
            return false;
        }

        if (isQcPumpThread) {
            /* Low-latency duplex pump: flush newly enqueued outbound batches within ~50us
             * before falling back to 1ms network poll wait. */
            if (hub->PumpStep(0U)) {
                idlePumps = 0;
            } else if (++idlePumps <= 16U) {
                pg_usleep(50);
            } else {
                (void)hub->PumpStep(hub->HasOutboundPending() ? 0U : 1U);
                idlePumps = 0;
            }
        } else {
            /* StreamThread consumer waits cleanly on condvar with 5 ms interrupt check slice. */
            pthread_mutex_lock(&q.mu);
            if (q.items.empty() && q.eosReceived < q.expectedEos && !q.closed &&
                !hub->stopped.load(std::memory_order_acquire) &&
                !hub->localError.load(std::memory_order_acquire) &&
                !hub->remoteError.load(std::memory_order_acquire)) {
                struct timespec ts;
                clock_gettime(CLOCK_REALTIME, &ts);
                ts.tv_nsec += 5 * 1000 * 1000;
                if (ts.tv_nsec >= 1000000000L) {
                    ts.tv_sec += 1;
                    ts.tv_nsec -= 1000000000L;
                }
                pthread_cond_timedwait(&q.dataCv, &q.mu, &ts);
            }
            pthread_mutex_unlock(&q.mu);
        }
    }
}

void DstorePxStreamNotifyStop(StreamNodeGroup* group)
{
    PxStreamHub* hub = g_hubRegistry.Find(group);
    if (!hub || !hub->isQc || !StreamTopConsumerAmI())
        return;
    if (hub->topGatherEof.load(std::memory_order_acquire))
        return;
    hub->stopped.store(true, std::memory_order_release);
    hub->WakeAllQueues();
    if (!hub->localOnly && hub->extEnabled) {
        PG_TRY();
        {
            hub->SendStopFrameOnOwner(1);
        }
        PG_CATCH();
        {
            FlushErrorState();
        }
        PG_END_TRY();
    }
}

void DstorePxStreamCloseConsumerQueue(StreamNodeGroup* group, uint32_t planNodeId, uint32_t smpId)
{
    PxStreamHub* hub = g_hubRegistry.Find(group);
    if (!hub)
        return;
    StreamChannel* ch = hub->FindChannel(planNodeId);
    if (!ch || !ch->hasLocalConsumers || smpId >= ch->consumerDop)
        return;
    ConsumerQueue& q = ch->queues[smpId];
    pthread_mutex_lock(&q.mu);
    q.closed = true;
    for (auto& it : q.items) {
        if (it.fromRemote)
            hub->remoteBufferedBytes.fetch_sub(it.len, std::memory_order_relaxed);
        free(it.bytes);
    }
    q.items.clear();
    q.queuedBytes = 0;
    pthread_cond_broadcast(&q.dataCv);
    pthread_cond_broadcast(&q.spaceCv);
    pthread_mutex_unlock(&q.mu);
}

void DstorePxStreamNotifyLocalError(StreamNodeGroup* group)
{
    PxStreamHub* hub = g_hubRegistry.Find(group);
    if (!hub)
        return;
    int32 code = ERRCODE_DATA_EXCEPTION;
    char msg[512] = {};
    ErrorData* edata = CopyErrorData();
    if (edata) {
        code = edata->sqlerrcode;
        if (edata->message) {
            size_t len = strlen(edata->message);
            if (len >= sizeof(msg))
                len = sizeof(msg) - 1;
            memcpy(msg, edata->message, len);
            msg[len] = '\0';
        }
        FreeErrorData(edata);
    }
    hub->SetLocalError(code, msg[0] ? msg : "DStore PX stream worker error");
}

/* =========================================================================
 * Native SeqScan -> DStore Range Scan Hooks
 * ========================================================================= */
void DstorePxStreamSetCurrentScan(int planNodeId, bool needsRewind)
{
    t_currentScanPlanNodeId = planNodeId;
    t_currentScanRewind = needsRewind;
}

void DstorePxStreamGetCurrentScan(int* planNodeId, bool* needsRewind)
{
    if (planNodeId)
        *planNodeId = t_currentScanPlanNodeId;
    if (needsRewind)
        *needsRewind = t_currentScanRewind;
}

bool DstorePxStreamBeginScan(int planNodeId, uint32_t dbNode, uint32_t relNode,
    int* outFd, uint64_t* outUpperRows)
{
    PxStreamHub* hub = g_hubRegistry.Find(u_sess->stream_cxt.global_obj);
    if (!hub || planNodeId <= 0 || !StreamThreadAmI())
        return false;
    ScanBinding* sc = hub->FindScan(planNodeId);
    StreamRequire(sc != nullptr && sc->dbNode == dbNode && sc->relNode == relNode,
        "PX stream SeqScan binding");
    const uint32 smpId = static_cast<uint32>(u_sess->stream_cxt.smp_id);
    StreamRequire(smpId < hub->pxDop && sc->laneFds[smpId] >= 0 && !sc->laneClaimed[smpId],
        "PX stream lane state");

    if (!sc->laneStarted[smpId]) {
        uint32 startCmd = Local::START;
        TransferChecked(sc->laneFds[smpId], &startCmd, sizeof(startCmd), true, "PX stream lane START");
        sc->laneStarted[smpId] = true;
    }
    sc->laneClaimed[smpId] = true;
    *outFd = sc->laneFds[smpId];
    *outUpperRows = sc->token.upperRows;
    return true;
}

void DstorePxStreamEndScan(int planNodeId, uint64_t scannedRows, bool reachedEof)
{
    PxStreamHub* hub = g_hubRegistry.Find(u_sess->stream_cxt.global_obj);
    if (!hub || planNodeId <= 0)
        return;
    ScanBinding* sc = hub->FindScan(planNodeId);
    if (!sc)
        return;
    const uint32 smpId = static_cast<uint32>(u_sess->stream_cxt.smp_id);
    if (smpId >= hub->pxDop)
        return;
    sc->laneScanned[smpId] = scannedRows;
    sc->laneEof[smpId] = reachedEof;
    /* Batch DETACH runs pipelined across all dop lanes inside CleanupLocalLanesAndOwners. */
}

/* =========================================================================
 * Peer (Node 1) Remote Execution Entry Point
 * ========================================================================= */
bool DstorePxStreamRunRemote(PxComm* comm, uint64_t execution, uint32_t firstRelid,
    const DstorePx::Token& firstGrant, const uint8_t* extBody, uint32_t extLen)
{
    Core::PrepareHeader ph{};
    StreamRequire(Core::DecodePrepareHeader(extBody, extLen, &ph), "remote PrepareHeader");
    StreamRequire(firstRelid >= FirstNormalObjectId &&
        pg_class_aclcheck(firstRelid, GetUserId(), ACL_SELECT) == ACLCHECK_OK,
        "remote primary ACL");
    StreamRequire(Local::Valid(firstGrant) && firstGrant.execution == execution &&
        firstGrant.remote == ph.pxDop && firstGrant.local == ph.pxDop,
        "remote primary grant");

    const uint32 localWin = LimitBytesGuc("dstore_px_window_kb", 256 * 1024);
    const uint32 localFrm = LimitBytesGuc("dstore_px_frame_kb", 64 * 1024);
    const uint32 negWin = Min(localWin, ph.windowBytes);
    const uint32 negFrm = Min(localFrm, ph.frameBytes);
    StreamRequire(Wire::Flow::ValidLimits(negWin, negFrm), "remote negotiated limits");

    /* 1) Acknowledge PREPARE with Wire::READY and enable 0x83 extended exchange. */
    uint8 readyBuf[24];
    Wire::Put(readyBuf + 0, firstGrant.nonce, 8);
    Wire::Put(readyBuf + 8, firstGrant.remote, 8);
    Wire::Put(readyBuf + 16, localWin, 4);
    Wire::Put(readyBuf + 20, localFrm, 4);
    PxCommSend(comm, Wire::READY, readyBuf, sizeof(readyBuf));
    PxCommEnableExtExchange(comm, negFrm);

    PxStreamHub* hub = new (std::nothrow) PxStreamHub();
    StreamRequire(hub != nullptr, "remote PxStreamHub allocation");
    hub->comm = *comm;
    hub->isQc = false;
    hub->localOnly = false;
    hub->commOpened = false; /* WorkerMain owns comm close */
    hub->extEnabled = true;
    hub->pxDop = ph.pxDop;
    hub->topGatherNodeId = ph.topGatherNodeId;
    hub->framePayloadLimit = Min(Core::BATCH_TARGET_BYTES, negFrm - Wire::HEADER);
    hub->execution = execution;
    hub->generation = firstGrant.root.generation;
    hub->baseNonce = firstGrant.nonce;
    hub->localNode = static_cast<uint32>(PxCommSlot() >= 0 ? PxCommSlot() : 1);
    hub->peerNode = 1U - hub->localNode;

    std::vector<Relation> lockedRels;
    EState* peerEstate = NULL;
    bool streamGroupBuilt = false;
    bool streamGroupReleased = false;
    const int savedDop = u_sess->opt_cxt.query_dop;

    auto releaseLocksAndEstate = [&]() {
        if (peerEstate != NULL) {
            FreeExecutorState(peerEstate);
            peerEstate = NULL;
        }
        for (Relation r : lockedRels) {
            if (r)
                heap_close(r, AccessShareLock);
        }
        lockedRels.clear();
        u_sess->opt_cxt.query_dop = savedDop;
    };

    PG_TRY();
    {
        /* 2) Reassemble chunked [ScanMeta[] + LZ4(PlannedStmt) + Params]. */
        const size_t expectedBlobSize = static_cast<size_t>(ph.scanMetaBytes) +
            static_cast<size_t>(ph.planCompBytes) + static_cast<size_t>(ph.paramBytes);
        StreamRequire(expectedBlobSize > 0 &&
            ph.planRawBytes <= MAX_PLAN_RAW_BYTES && ph.paramBytes <= MAX_PARAM_BYTES,
            "remote blob bounds");
        std::vector<uint8> blob;
        blob.reserve(expectedBlobSize);
        for (uint32 expectedSeq = 0; expectedSeq < ph.totalChunks; ++expectedSeq) {
            uint8 ver = 0, op = 0;
            uint32 sz = 0;
            while (!PxCommTryReceiveAny(&hub->comm, &ver, &op, hub->recvScratch, MAX_FRAME_BODY, &sz, 50)) {
                CHECK_FOR_INTERRUPTS();
            }
            if (ver == Wire::TRIAL_VERSION && op == Wire::CANCEL) {
                StreamRequire(Wire::ValidCancel(hub->recvScratch, sz, firstGrant.nonce), "cancel token");
                ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX stream cancelled")));
            }
            StreamRequire(ver == ExtWire::EXT_VERSION && op == ExtWire::EXT_STREAM_PLAN_CHUNK && sz >= 8,
                "EXT_STREAM_PLAN_CHUNK");
            const uint32 seq = static_cast<uint32>(Core::GetLE(hub->recvScratch + 0, 4));
            const uint32 tot = static_cast<uint32>(Core::GetLE(hub->recvScratch + 4, 4));
            StreamRequire(seq == expectedSeq && tot == ph.totalChunks, "chunk sequence");
            AppendBytes(blob, hub->recvScratch + 8, sz - 8);
        }
        StreamRequire(blob.size() == expectedBlobSize, "reassembled blob length");

        /* 3) Parse ScanMeta[], decompress & deserialize PlannedStmt, decode Params. */
        const uint32 perScanBytes = 8 + 8 * Local::TOKEN_WORDS;
        StreamRequire(ph.scanMetaBytes == static_cast<uint32>(ph.numScans) * perScanBytes,
            "scanMetaBytes");
        hub->scans.resize(ph.numScans);
        for (uint16 i = 0; i < ph.numScans; ++i) {
            const uint8* sp = blob.data() + static_cast<size_t>(i) * perScanBytes;
            ScanBinding& sc = hub->scans[i];
            sc.planNodeId = static_cast<int>(Core::GetLE(sp + 0, 4));
            sc.relid = static_cast<Oid>(Core::GetLE(sp + 4, 4));
            DecodeToken(sp + 8, sc.token);
            sc.dbNode = static_cast<uint32>(sc.token.schema.db);
            sc.relNode = static_cast<uint32>(sc.token.schema.rel);
            StreamRequire(Local::Valid(sc.token) && sc.token.execution == execution &&
                sc.token.local == ph.pxDop && sc.token.remote == ph.pxDop &&
                memcmp(&sc.token.root, &firstGrant.root, sizeof(firstGrant.root)) == 0,
                "remote scan token root consistency");
            if (i == 0) {
                StreamRequire(sc.relid == firstRelid &&
                    memcmp(&sc.token, &firstGrant, sizeof(firstGrant)) == 0,
                    "remote primary scan mismatch");
            }
        }

        const uint8* compPtr = blob.data() + ph.scanMetaBytes;
        char* rawPlanStr = static_cast<char*>(palloc(ph.planRawBytes + 1));
        const int decLen = LZ4_decompress_safe(reinterpret_cast<const char*>(compPtr), rawPlanStr,
            static_cast<int>(ph.planCompBytes), static_cast<int>(ph.planRawBytes));
        StreamRequire(decLen == static_cast<int>(ph.planRawBytes), "LZ4 decompress PlannedStmt");
        rawPlanStr[ph.planRawBytes] = '\0';
        Node* parsedNode = static_cast<Node*>(stringToNode(rawPlanStr));
        pfree(rawPlanStr);
        StreamRequire(parsedNode != NULL && IsA(parsedNode, PlannedStmt), "stringToNode(PlannedStmt)");
        PlannedStmt* pstmt = reinterpret_cast<PlannedStmt*>(parsedNode);
        if (pstmt->num_nodes == 0)
            pstmt->num_nodes = u_sess->pgxc_cxt.NumDataNodes > 0 ? u_sess->pgxc_cxt.NumDataNodes : 1;
        pstmt->queryId = u_sess->debug_query_id;
        pstmt->dstorePxEligible = 3;
        hub->queryId = pstmt->queryId;

        ParamListInfo peerParams = NULL;
        const uint8* paramPtr = blob.data() + ph.scanMetaBytes + ph.planCompBytes;
        StreamRequire(DecodeParamList(paramPtr, ph.paramBytes, &peerParams), "DecodeParamList");

        /* 4) Check ACLs & acquire AccessShareLock on EVERY relation in rtable BEFORE attaching! */
        ListCell* lc = NULL;
        foreach (lc, pstmt->rtable) {
            RangeTblEntry* rte = static_cast<RangeTblEntry*>(lfirst(lc));
            if (rte->rtekind == RTE_RELATION) {
                StreamRequire(rte->relid >= FirstNormalObjectId &&
                    pg_class_aclcheck(rte->relid, GetUserId(), ACL_SELECT) == ACLCHECK_OK,
                    "remote relation ACL");
                Relation rel = heap_open(rte->relid, AccessShareLock);
                lockedRels.push_back(rel);
            }
        }
        for (const auto& sc : hub->scans) {
            StreamRequire(ValidateRelationSchemaAgainstToken(sc.relid, sc.token),
                "remote scan relation/token schema");
        }

        PlanAnalysis analysis;
        StreamRequire(AnalyzePlan(pstmt, static_cast<int>(ph.pxDop), analysis) &&
            static_cast<uint32>(analysis.topGather->scan.plan.plan_node_id) == ph.topGatherNodeId &&
            analysis.scans.size() == hub->scans.size(),
            "remote plan validation");
        for (size_t i = 0; i < analysis.scans.size(); ++i) {
            StreamRequire(analysis.scans[i].planNodeId == hub->scans[i].planNodeId &&
                analysis.scans[i].relid == hub->scans[i].relid,
                "remote scan order mismatch");
        }

        /* 5) Pre-attach ALL remote DStore lanes via pipelined ATTACH_BATCH. */
        AttachAllScansBatch(hub->scans, hub->pxDop, true);

        /* 6) Notify QC EXT_STREAM_READY and await Wire::START on CONTROL (via TryReceiveAny since 0x83 is active). */
        uint8 extReady[Core::STREAM_READY_BYTES];
        Core::EncodeReadyFrame(extReady, firstGrant.nonce,
            static_cast<uint32>(hub->scans.size() * hub->pxDop), 0);
        PxCommSendExt(&hub->comm, ExtWire::EXT_STREAM_READY, extReady, sizeof(extReady), false);

        for (;;) {
            uint8 ver = 0, startOp = 0;
            uint32 startLen = 0;
            if (!PxCommTryReceiveAny(&hub->comm, &ver, &startOp, hub->recvScratch, MAX_FRAME_BODY, &startLen, 50)) {
                CHECK_FOR_INTERRUPTS();
                continue;
            }
            if (ver == Wire::TRIAL_VERSION && startOp == Wire::START) {
                StreamRequire(startLen == 16 && Wire::Get(hub->recvScratch, 8) == firstGrant.nonce,
                    "remote Wire::START");
                break;
            }
            if (ver == Wire::TRIAL_VERSION && startOp == Wire::CANCEL) {
                StreamRequire(Wire::ValidCancel(hub->recvScratch, startLen, firstGrant.nonce), "stream cancel token");
                ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX stream cancelled by peer")));
            }
            StreamRequire(false, "unexpected frame waiting for remote Wire::START");
        }

        /* 7) Pre-START all remote lanes BEFORE spawning StreamThreads so dstore_worker scans
         * while StreamThreads boot, then build Peer StreamNodeGroup & spawn native StreamThreads. */
        PreStartAllScansBatch(hub->scans, hub->pxDop);
        if (KNL_UTILS_GUC_FIELD(&u_sess->utils_cxt, sync_guc_variables) == NULL) {
            MemoryContext oldCxt = MemoryContextSwitchTo(u_sess->top_mem_cxt);
            init_sync_guc_variables();
            MemoryContextSwitchTo(oldCxt);
        }
        if (t_thrd.proc != NULL && t_thrd.shemem_ptr_cxt.mySessionMemoryEntry != NULL) {
            t_thrd.proc->sessMemorySessionid = t_thrd.shemem_ptr_cxt.mySessionMemoryEntry->sessionid;
        }
        u_sess->opt_cxt.query_dop = static_cast<int>(ph.pxDop);
        StreamTopConsumerIam();
        BuildStreamFlowForPxPeer(pstmt, reinterpret_cast<Plan*>(analysis.topGather));
        streamGroupBuilt = true;
        hub->group = u_sess->stream_cxt.global_obj;
        InitHubChannels(hub, analysis);
        g_hubRegistry.Register(hub->group, hub);

        peerEstate = CreateExecutorState();
        peerEstate->es_plannedstmt = pstmt;
        peerEstate->es_snapshot = GetActiveSnapshot();
        peerEstate->es_param_list_info = peerParams;
        peerEstate->es_range_table = pstmt->rtable;
        StartUpStreamInParallel(pstmt, peerEstate);

        /* 8) Run Peer Duplex Pump on WorkerMain until CLOSE_REQUEST, early STOP, or ERROR. */
        uint32 peerIdle = 0;
        while (!hub->peerCloseRequested.load(std::memory_order_acquire) &&
               !hub->stopped.load(std::memory_order_acquire) &&
               !hub->localError.load(std::memory_order_acquire) &&
               !hub->remoteError.load(std::memory_order_acquire)) {
            CHECK_FOR_INTERRUPTS();
            if (hub->PumpStep(0U)) {
                peerIdle = 0;
            } else if (++peerIdle <= 16U) {
                pg_usleep(50);
            } else {
                (void)hub->PumpStep(hub->HasOutboundPending() ? 0U : 1U);
                peerIdle = 0;
            }
        }

        /* 9) Handle Peer local StreamThread error: transmit EXT_STREAM_ERROR to QC immediately. */
        const bool hadLocalErr = hub->localError.load(std::memory_order_acquire);
        const bool hadRemoteErr = hub->remoteError.load(std::memory_order_acquire);
        if (hadLocalErr && !hadRemoteErr) {
            ErrorData* edata = hub->group ? hub->group->getProducerEdata() : NULL;
            int32 ecode = edata ? edata->sqlerrcode : ERRCODE_DATA_EXCEPTION;
            char emsg[512] = {};
            if (edata && edata->message) {
                size_t len = strlen(edata->message);
                if (len >= sizeof(emsg))
                    len = sizeof(emsg) - 1;
                memcpy(emsg, edata->message, len);
                emsg[len] = '\0';
            } else {
                pthread_mutex_lock(&hub->errMu);
                ecode = hub->localSqlErrCode;
                memcpy(emsg, hub->localErrMsg, sizeof(emsg));
                pthread_mutex_unlock(&hub->errMu);
            }
            uint8 errFrame[ExtWire::EXT_STREAM_ERROR_MAX];
            const uint32 elen = Core::EncodeErrorFrame(errFrame, sizeof(errFrame), 2,
                ecode, emsg[0] ? emsg : "DStore PX peer worker error");
            if (elen > 0)
                PxCommSendExt(&hub->comm, ExtWire::EXT_STREAM_ERROR, errFrame, elen, false);
        } else if (!hadRemoteErr && !hub->stopped.load(std::memory_order_acquire)) {
            /* Normal path: flush any trailing outbound frames before teardown. */
            hub->FlushAllOutboundOnOwner();
        }

        /* 10) Stop & join ALL Peer StreamThreads cleanly! */
        const bool earlyStopped = hub->stopped.load(std::memory_order_acquire) && !hadLocalErr && !hadRemoteErr;
        if (earlyStopped || hadLocalErr || hadRemoteErr) {
            hub->WakeAllQueues();
            if (hub->group)
                hub->group->SigStreamThreadClose();
        }
        StreamNodeGroup::ReleaseStreamGroup(false,
            (hadLocalErr || hadRemoteErr) ? STREAM_ERROR : STREAM_COMPLETE);
        streamGroupReleased = true;

        /* 11) Detach/confirm all Peer DStore lanes and close relation locks. */
        hub->CleanupLocalLanesAndOwners(!hadLocalErr && !hadRemoteErr && !earlyStopped, true);
        uint64 totalRemoteScanned = 0;
        for (const auto& sc : hub->scans) {
            for (uint32 l = 0; l < hub->pxDop; ++l)
                totalRemoteScanned += sc.laneScanned[l];
        }
        releaseLocksAndEstate();

        /* 12) Complete terminal handshake with QC: wait for CLOSE_REQUEST / CANCEL -> reply CLOSED. */
        if (hadLocalErr || hadRemoteErr) {
            if (PxCommBeginAbort(&hub->comm, execution, 500)) {
                if (!hub->peerCancelReceived.load(std::memory_order_acquire)) {
                    for (;;) {
                        uint8 op = 0;
                        uint32 len = 0;
                        if (!PxCommReceiveControl(&hub->comm, &op, hub->recvScratch, MAX_FRAME_BODY, &len, true))
                            break;
                        if (op == Wire::CANCEL || op == Wire::CLOSE_REQUEST)
                            break;
                    }
                }
                uint8 closedBuf[Wire::CLOSED_BYTES];
                Wire::EncodeClosed(closedBuf, firstGrant.nonce, 1, 0);
                PxCommSend(&hub->comm, Wire::CLOSED, closedBuf, sizeof(closedBuf));
            }
        } else {
            bool gotCancel = false;
            if (!hub->peerCloseRequested.load(std::memory_order_acquire)) {
                for (;;) {
                    uint8 ver = 0, op = 0;
                    uint32 len = 0;
                    if (!PxCommTryReceiveAny(&hub->comm, &ver, &op, hub->recvScratch, MAX_FRAME_BODY, &len, 50)) {
                        CHECK_FOR_INTERRUPTS();
                        continue;
                    }
                    if (ver == Wire::TRIAL_VERSION && op == Wire::CLOSE_REQUEST) {
                        StreamRequire(len == 8 && Wire::Get(hub->recvScratch, 8) == firstGrant.nonce,
                            "remote CLOSE_REQUEST nonce");
                        break;
                    }
                    if (ver == Wire::TRIAL_VERSION && op == Wire::CANCEL) {
                        StreamRequire(Wire::ValidCancel(hub->recvScratch, len, firstGrant.nonce),
                            "remote CANCEL nonce");
                        gotCancel = true;
                        break;
                    }
                    /* Ignore trailing in-flight 0x83 stream frames (DATA/EOS/STOP) during teardown. */
                }
            }
            const bool abortedClose = earlyStopped || gotCancel;
            uint8 closedBuf[Wire::CLOSED_BYTES];
            Wire::EncodeClosed(closedBuf, firstGrant.nonce, abortedClose ? 1 : 0,
                abortedClose ? 0 : totalRemoteScanned);
            PxCommSend(&hub->comm, Wire::CLOSED, closedBuf, sizeof(closedBuf));
        }

        delete hub;
        hub = nullptr;
    }
    PG_CATCH();
    {
        MemoryContext saved = CurrentMemoryContext;
        ErrorData* orig = CopyErrorData();
        FlushErrorState();

        hub->stopped.store(true, std::memory_order_release);
        hub->WakeAllQueues();
        if (streamGroupBuilt && !streamGroupReleased) {
            PG_TRY();
            {
                if (hub->group)
                    hub->group->SigStreamThreadClose();
                StreamNodeGroup::ReleaseStreamGroup(false, STREAM_ERROR);
            }
            PG_CATCH();
            {
                MemoryContextSwitchTo(saved);
                FlushErrorState();
            }
            PG_END_TRY();
        }
        (void)g_hubRegistry.Unregister(hub->group);
        hub->CleanupLocalLanesAndOwners(false, true);
        releaseLocksAndEstate();
        delete hub;

        MemoryContextSwitchTo(saved);
        ReThrowError(orig);
    }
    PG_END_TRY();
    return true;
}

/* =========================================================================
 * EXPLAIN Integration (GaussDB-Style Streaming Labels + Execution Footer)
 * ========================================================================= */
void DstorePxStreamExplainEnter(PlannedStmt* stmt)
{
    if (stmt && stmt->dstorePxEligible == 3) {
        t_explainActive = true;
        PxStreamHub* hub = g_hubRegistry.Find(u_sess->stream_cxt.global_obj);
        if (hub) {
            t_explainNodes = hub->localOnly ? 1 : 2;
        } else {
            PxCommMembership status{};
            t_explainNodes = (PxCommGetMembership(&status) && status.eligible) ? 2 : 2;
        }
    } else {
        t_explainActive = false;
    }
}

void DstorePxStreamExplainLeave()
{
    t_explainActive = false;
}

bool DstorePxStreamExplainActive()
{
    return t_explainActive;
}

const char* DstorePxStreamFormatType(Stream* node)
{
    if (!node)
        return NULL;
    const char* tag = NULL;
    if (node->type == STREAM_BROADCAST || node->smpDesc.distriType == LOCAL_BROADCAST) {
        tag = "PX BROADCAST";
    } else if (node->smpDesc.distriType == LOCAL_DISTRIBUTE) {
        tag = "PX REDISTRIBUTE";
    } else if (node->smpDesc.distriType == LOCAL_ROUNDROBIN) {
        tag = (node->smpDesc.consumerDop == 1) ? "PX GATHER" : "PX ROUNDROBIN";
    } else {
        return NULL;
    }
    StringInfo buf = makeStringInfo();
    appendStringInfo(buf, "Streaming(type: %s dop: %d/%d nodes: %d)",
        tag, node->smpDesc.consumerDop, node->smpDesc.producerDop, t_explainNodes);
    return buf->data;
}

void DstorePxStreamExplainFooter(ExplainState* es, QueryDesc* desc)
{
    if (!es || !desc || !desc->plannedstmt || desc->plannedstmt->dstorePxEligible != 3)
        return;
    PlannedStmt* stmt = desc->plannedstmt;
    PxStreamHub* hub = g_hubRegistry.Find(u_sess->stream_cxt.global_obj);

    if (!es->analyze) {
        PlanAnalysis analysis;
        const int dop = stmt->query_dop > 1 ? stmt->query_dop : DstorePxStreamGetDop();
        (void)AnalyzePlan(stmt, dop, analysis);
        char buf[160];
        snprintf_s(buf, sizeof(buf), sizeof(buf) - 1,
            "Distributed Streaming (2 nodes x dop %d, scans: %zu, streams: %zu)",
            dop, analysis.scans.size(), analysis.streams.size());
        ExplainPropertyText("DStore PX Stream", buf, es);
        return;
    }

    /* Live metrics from active hub (before ExecutorEnd) or fallback to t_lastMetrics. */
    if (hub) {
        uint64 localRows = 0;
        for (const auto& sc : hub->scans) {
            for (uint32 l = 0; l < hub->pxDop; ++l)
                localRows += sc.laneScanned[l];
        }
        char modeBuf[96];
        snprintf_s(modeBuf, sizeof(modeBuf), sizeof(modeBuf) - 1, "%s (%ux%u, scans: %zu, streams: %zu)",
            hub->localOnly ? "Local SMP fallback" : "Cross-instance",
            hub->localOnly ? 1U : 2U, hub->pxDop, hub->scans.size(), hub->streams.size());
        ExplainPropertyText("DStore PX Stream Execution", modeBuf, es);
        ExplainPropertyLong("DStore PX Read Generation", static_cast<long>(hub->generation), es);
        ExplainPropertyLong("DStore PX Local Scan Rows", static_cast<long>(localRows), es);
        if (!hub->localOnly) {
            char netBuf[160];
            snprintf_s(netBuf, sizeof(netBuf), sizeof(netBuf) - 1,
                "sent=%lu batches (%lu tuples, %lu bytes), recv=%lu batches (%lu tuples, %lu bytes)",
                static_cast<unsigned long>(hub->sentBatches.load(std::memory_order_relaxed)),
                static_cast<unsigned long>(hub->sentTuples.load(std::memory_order_relaxed)),
                static_cast<unsigned long>(hub->sentBytes.load(std::memory_order_relaxed)),
                static_cast<unsigned long>(hub->recvBatches.load(std::memory_order_relaxed)),
                static_cast<unsigned long>(hub->recvTuples.load(std::memory_order_relaxed)),
                static_cast<unsigned long>(hub->recvBytes.load(std::memory_order_relaxed)));
            ExplainPropertyText("DStore PX Stream Exchange", netBuf, es);
        }
    } else if (t_lastMetrics.valid && t_lastMetrics.queryId == stmt->queryId) {
        char modeBuf[96];
        snprintf_s(modeBuf, sizeof(modeBuf), sizeof(modeBuf) - 1, "%s (%ux%u, scans: %u, streams: %u)",
            t_lastMetrics.localOnly ? "Local SMP fallback" : "Cross-instance",
            t_lastMetrics.localOnly ? 1U : 2U, t_lastMetrics.pxDop,
            t_lastMetrics.numScans, t_lastMetrics.numStreams);
        ExplainPropertyText("DStore PX Stream Execution", modeBuf, es);
        ExplainPropertyLong("DStore PX Read Generation", static_cast<long>(t_lastMetrics.generation), es);
        ExplainPropertyLong("DStore PX Local Scan Rows", static_cast<long>(t_lastMetrics.localScanRows), es);
    }
}

#endif /* OG_DSTORE_MULTIWRITE_V3 */
