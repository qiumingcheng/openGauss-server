/* SPDX-License-Identifier: MulanPSL-2.0
 * DStore V3 physical fragments. Only node-local traffic uses Unix sockets.
 */
#ifdef OG_DSTORE_MULTIWRITE_V3
#include "postgres.h"
#include "access/heapam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_operator.h"
#include "executor/executor.h"
#include "executor/dstore_px_exec.h"
#include "executor/dstore_px_cache.h"
#include "executor/dstore_px_exchange.h"
#include "executor/dstore_px_local.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/timestamp.h"
#include "utils/rel.h"
#include "libcomm/dstore_px_comm.h"
#include "libcomm/dstore_px_ext_wire.h"
#include "executor/dstore_px_flow.h"
#include "multiwrite/integration/dstore/row_protocol.h"
#include "px/dstore_px.h"
#include <algorithm>
#include <cstdlib>
#include <new>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

/* Optional PX-11 participant hook; weak so PX-10 links cleanly before PX-11. */
extern bool PxExecuteRemoteJoin(PxComm* comm, uint64 execution, Oid relid,
    const DstorePx::Token& firstGrant, const uint8* extBody, uint32 extLen) __attribute__((weak));
/* Optional PX-12 Native Streaming participant hook. */
extern bool DstorePxStreamRunRemote(PxComm* comm, uint64_t execution, uint32_t firstRelid,
    const DstorePx::Token& firstGrant, const uint8_t* extBody, uint32_t extLen) __attribute__((weak));

namespace {
namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
namespace Exchange = DstorePxExchange;
namespace Dist = DstorePxDistribution;
namespace Local = DstorePx;
namespace Row = OgDstore;
namespace Cache = DstorePxCache;
constexpr uint32 PX_TIMEOUT = 30000;
constexpr uint32 MAX_GROUPS = DstorePxGroups::MAX_SOURCE_GROUPS;
constexpr uint32 BATCH = 1024;
constexpr uint32 GRANT_BYTES = 16 + 8 * Local::TOKEN_WORDS;
constexpr uint32 FRAME = Wire::BLOCK_LIMIT - Wire::HEADER;
static_assert(GRANT_BYTES + Cache::MAX_BODY <= FRAME, "prepare fits a single frame");

struct StashedV1Frame {
    uint8 op;
    uint32 len;
    uint8* data;
    StashedV1Frame* next;
};

struct LocalLaneStream {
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

struct ShuffleState {
    Exchange::PartitionAggTables tables;
    Exchange::PreCombiner pre[DstorePxLocal::MAX_LOCAL_LANES];
    Exchange::DuplexPump pump;
    LocalLaneStream lanes[DstorePxLocal::MAX_LOCAL_LANES];
    StashedV1Frame* stashHead;
    StashedV1Frame* stashTail;
    uint32 stashCount;
    uint32 dop;
};

void DestroyShuffleState(ShuffleState*& s)
{
    if (!s)
        return;
    s->pump.Destroy();
    s->tables.Destroy();
    for (uint32 i = 0; i < DstorePxLocal::MAX_LOCAL_LANES; ++i) {
        s->pre[i].Destroy();
        free(s->lanes[i].recvBuf);
        free(s->lanes[i].rowBuf);
        s->lanes[i] = {};
    }
    while (s->stashHead) {
        StashedV1Frame* cur = s->stashHead;
        s->stashHead = cur->next;
        free(cur->data);
        free(cur);
    }
    s->stashTail = nullptr;
    s->stashCount = 0;
    delete s;
    s = nullptr;
}

struct Run {
    PxComm comm;
    DstorePxLocal::Team* team;
    DstorePxLocal::TeamInfo localInfo;
    Wire::Flow flow;
    uint32 completed;
    uint8 stage;
    bool cancelled;
    bool binding;
    bool prepared;
    bool shuffled;
    DstorePxLocal::Sockets* sockets;
    uint32 first;
    uint32 lanes;
    Local::Token grant;
    DstorePxPlan plan;
    PlannedStmt* stmt;
    Cache::Exchange exchange;
    Oid relid;
    DstorePxGroups groups;
    MemoryContext groupCxt;
    uint32 groupCap;
    DstorePxPartial* output;
    uint32 shuffleCount;
    uint32* groupSlots;
    uint64 scanned;
    ShuffleState* shuffle;
    uint8 frame[FRAME];
};

void Require(bool ok, const char* phase)
{
    if (!ok)
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("DStore PX rejected %s", phase)));
}

/* Report the same counters used for CLOSED and EOS, without comparing
 * timestamps from different nodes or adding another message. */
void ReportBarrier(const Run* r, const char* stage)
{
    ereport(DEBUG1, (errmodule(MOD_EXECUTOR), errmsg("DStore PX barrier exec=%lu stage=%s lanes=%u scanned=%lu batches=%lu",
        r->grant.execution, stage, r->lanes, r->scanned, r->flow.batches)));
}

/* The consumer reports returned credit, the producer reports credit
 * actually received. Only a clean shutdown can provide both receipts. */
void ReportCredit(const Run* r)
{
    Require(r->flow.consumed == r->flow.bytes, "outstanding DATA credit");
    ereport(DEBUG1, (errmodule(MOD_EXECUTOR),
        errmsg("DStore PX credit exec=%lu batches=%lu bytes=%lu consumed=%lu",
            r->grant.execution, r->flow.batches, r->flow.bytes, r->flow.consumed)));
}

uint32 LimitBytes(const char* name)
{
    const config_generic* opt = find_option(name, false, ERROR);
    Require(opt && opt->vartype == PGC_INT, "flow configuration");
    return (uint32)(*((const config_int*)opt)->variable) * 1024U;
}

Run* NewRun()
{
    Run* run = (Run*)palloc0(sizeof(Run));
    run->stage = 1;
    return run;
}

void Cleanup(Run* r)
{
    DestroyShuffleState(r->shuffle);
    DstorePxAbortLocal(r->team);
    /* EOF aborts a partial lane. Each reader confirms its own departure. */
    DstorePxLocal::EndSockets(r->sockets);
    PxCommClose(&r->comm);
}

bool ExtModeEnabled()
{
    const char* val = GetConfigOption("dstore_px_ext_mode", true, false);
    return val != nullptr && strcmp(val, "on") == 0;
}

uint32 ShuffleMinGroups()
{
    const char* val = GetConfigOption("dstore_px_shuffle_min_groups", true, false);
    if (!val || *val == '\0')
        return 0;
    char* end = nullptr;
    unsigned long n = strtoul(val, &end, 10);
    return (end != val && *end == '\0' && n <= 1048576UL) ? static_cast<uint32>(n) : 0U;
}

void EncodeMapping(uint8* out8, const Dist::Mapping& m)
{
    Wire::Put(out8, m.version, 4);
    out8[4] = static_cast<uint8>(m.policy);
    out8[5] = m.dop;
    out8[6] = m.firstAttr;
    out8[7] = m.buildAttr;
}

bool DecodeMapping(const uint8* in, uint32 len, Dist::Mapping* out)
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

bool SortShuffleOutput(DstorePxPartial* rows, uint32 count, const Agg* agg)
{
    if (!agg || agg->aggstrategy != AGG_SORTED || count < 2)
        return true;
    const Plan* child = agg->plan.lefttree;
    if (!child)
        return false;
    bool descending, nullsFirst;
    if (IsA(child, Sort)) {
        const Sort* sort = (const Sort*)child;
        descending = sort->sortOperators[0] == INT4GTOID;
        nullsFirst = sort->nullsFirst[0];
    } else if (IsA(child, IndexScan) || IsA(child, IndexOnlyScan)) {
        const ScanDirection direction = IsA(child, IndexScan) ? ((IndexScan*)child)->indexorderdir :
            ((IndexOnlyScan*)child)->indexorderdir;
        descending = ScanDirectionIsBackward(direction);
        nullsFirst = descending;
    } else {
        return false;
    }
    std::sort(rows, rows + count, [descending, nullsFirst](const DstorePxPartial& a, const DstorePxPartial& b) {
        if (a.keyNull != b.keyNull)
            return a.keyNull == nullsFirst;
        return descending ? a.key > b.key : a.key < b.key;
    });
    return true;
}

void Transfer(int fd, void* buffer, uint32 bytes, bool writing)
{
    char* ptr = (char*)buffer;
    while (bytes > 0) {
        CHECK_FOR_INTERRUPTS();
        ssize_t n = writing ? send(fd, ptr, bytes, MSG_NOSIGNAL) : recv(fd, ptr, bytes, 0);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
                errmsg("DStore PX local worker %s failed", writing ? "write" : "read")));
        ptr += n;
        bytes -= (uint32)n;
    }
}

void ExpectReply(int fd, uint32 bytes = 0)
{
    Row::RowReply reply;
    Transfer(fd, &reply, sizeof(reply), false);
    Require(!reply.code && !reply.tid && reply.bytes == bytes, "worker acknowledgment");
}

void OpenLane(int& fd, Local::Token& grant, uint32 op, uint32 lane)
{
    sockaddr_un address = {};
    address.sun_family = AF_UNIX;
    int rc = snprintf_s(address.sun_path, sizeof(address.sun_path), sizeof(address.sun_path)-1,
        "%s/%s", t_thrd.proc_cxt.DataDir, Row::SOCKET_NAME);
    securec_check_ss(rc, "", "");
    Require(fd < 0, "local socket ownership");
    fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    struct ucred peer = {};
    socklen_t len = sizeof(peer);
    const uint32 ms = op == Local::CONFIRM_REMOTE_CLOSE ? 150 : PX_TIMEOUT;
    timeval timeout = {ms / 1000, (ms % 1000) * 1000};
    Require(fd >= 0 && setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0 &&
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
        connect(fd, (sockaddr*)&address, sizeof(address)) == 0 &&
        getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) == 0 && len == sizeof(peer) && peer.uid == geteuid(),
        "local worker connection");
    Row::Request hello = {GetSystemIdentifier(), Row::ROW_MAGIC, (Row::Operation)Row::OPEN, {}, 1};
    Transfer(fd, &hello, sizeof(hello), true);
    ExpectReply(fd);
    Local::Request q = {Local::VERSION, op, lane, 0, grant};
    Row::RowCommand cmd = {0, (Row::RowOp)Local::REQUEST, 0, 0, 0, sizeof(q), 0};
    Transfer(fd, &cmd, sizeof(cmd), true);
    Transfer(fd, &q, sizeof(q), true);
    // Grouped ATTACH replies wait for all lanes. Submit the complete
    // local assignment before collecting any of their acknowledgments.
    if (op == Local::ACQUIRE) {
        ExpectReply(fd, sizeof(grant));
        Transfer(fd, &grant, sizeof(grant), false);
    }
}

void EndLane(int& fd, uint32 command)
{
    Transfer(fd, &command, sizeof(command), true);
    ExpectReply(fd);
    DstorePxLocal::Sockets::Close(fd);
}

bool GrowRunGroups(void* ctx, uint32_t oldCap, uint32_t newCap, uint32_t size,
    DstorePxPartial** rowsInOut, uint32_t** slotsInOut)
{
    Run* r = static_cast<Run*>(ctx);
    if (!r || !r->groupCxt || newCap <= oldCap)
        return false;
    DstorePxPartial* newRows = static_cast<DstorePxPartial*>(
        MemoryContextAllocExtended(r->groupCxt, sizeof(DstorePxPartial) * newCap, MCXT_ALLOC_NO_OOM));
    if (!newRows)
        return false;
    uint32* newSlots = static_cast<uint32*>(
        MemoryContextAllocExtended(r->groupCxt, sizeof(uint32) * newCap * 2, MCXT_ALLOC_NO_OOM));
    if (!newSlots) {
        pfree(newRows);
        return false;
    }
    if (size > 0)
        memcpy(newRows, *rowsInOut, sizeof(DstorePxPartial) * size);
    pfree(*rowsInOut);
    pfree(*slotsInOut);
    r->output = newRows;
    r->groupSlots = newSlots;
    r->groupCap = newCap;
    *rowsInOut = newRows;
    *slotsInOut = newSlots;
    return true;
}

void BindAttach(Run* r, bool qc, uint64 execution)
{
    const Local::Token& t = r->grant;
    const DstorePxPlan& p = r->plan;
    Require(Local::Valid(t) && t.execution == execution && t.owner == (unsigned)(qc ? PxCommSlot() : 1-PxCommSlot()) &&
        (qc || t.remote) && t.schema.db == p.dbNode && t.schema.rel == p.relNode && t.schema.columns == p.colCount &&
        DstorePxWithinBounds(p, t.upperRows), "read grant");
    for (unsigned i = 0; i < p.colCount; ++i)
        Require(t.schema.attrs[i] == ((uint64)p.cols[i].type | ((uint64)p.cols[i].nullable << 8)), "V3 column");
    Require((qc ? t.local : t.remote) <= DstorePxLocal::MAX_LOCAL_LANES, "local lane count");
    r->binding = true;
    r->lanes = qc ? t.local : t.remote;
    r->first = qc ? 0 : t.local;
    const uint32 maxCap = p.groupAttr ? MAX_GROUPS : 1;
    uint32 initCap = 1;
    if (p.groupAttr) {
        while (initCap < t.upperRows && initCap < DstorePxGroups::INITIAL_DYNAMIC_GROUPS)
            initCap *= 2;
    }
    if (!r->output) {
        r->groupCxt = CurrentMemoryContext;
        r->output = (DstorePxPartial*)palloc(sizeof(DstorePxPartial) * initCap);
        r->groupSlots = (uint32*)palloc(sizeof(uint32) * initCap * 2);
        r->groupCap = initCap;
    }
    Require(r->groups.InitDynamic(p, r->output, r->groupSlots, r->groupCap, maxCap, GrowRunGroups, r),
        "group initialization");
    for (unsigned i = 0; i < r->lanes; ++i)
        OpenLane(r->sockets->lane[i], r->grant, Local::ATTACH_BATCH, r->first + i);
    for (unsigned i = 0; i < r->lanes; ++i)
        ExpectReply(r->sockets->lane[i]);
}

void BindTeam(Run* r)
{
    const uint32 cap = r->plan.groupAttr ? MAX_GROUPS : 1;
    r->team = DstorePxPrepareLocal(r->plan, r->sockets->lane, r->lanes, r->grant.upperRows, cap, &r->localInfo);
}

void Bind(Run* r, bool qc, uint64 execution)
{
    BindAttach(r, qc, execution);
    BindTeam(r);
}

#ifdef DSTORE_PX_TEST_WIRE_FAULTS
#include "../../../test/dstore_px_credit_fixture.h"
#endif

void ScanRows(Run* r)
{
    r->stage = 2;
    uint32 start = Local::START;
    for (unsigned i = 0; i < r->lanes; ++i)
        Transfer(r->sockets->lane[i], &start, sizeof(start), true);
    r->scanned = DstorePxRunLocal(r->team, r->groups, &r->localInfo);
    Require(r->scanned <= r->grant.upperRows, "scan count");
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    if (r->first > 0)
        PxTestRemoteStage(r, "scan");
#endif
    uint32 detach = Local::DETACH;
    for (unsigned i = 0; i < r->lanes; ++i)
        Transfer(r->sockets->lane[i], &detach, sizeof(detach), true);
    for (unsigned i = 0; i < r->lanes; ++i) {
        ExpectReply(r->sockets->lane[i]);
        Require(!(r->completed & (1U << i)), "duplicate completion");
        r->completed |= 1U << i;
        DstorePxLocal::Sockets::Close(r->sockets->lane[i]);
    }
}

/* Keep field order explicit. No native layout, SQL string or backend pointer
 * crosses the node boundary. Both peers validate the grant in storage. */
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

Cache::Scope CacheScope(Run* r)
{
    const auto& t = r->grant;
    uint64 qc = 0;
    uint64 peer = 0;
    if (!PxCommPlanCache(&r->comm, &qc, &peer))
        qc = peer = 0;
    return {qc, peer, t.memberEpoch, t.root.system, t.owner, t.local, t.remote,
        {t.schema.digest[0], t.schema.digest[1], t.schema.digest[2], t.schema.digest[3]},
        u_sess->proc_cxt.MyDatabaseId, r->relid, GetUserId(), GetSessionUserId()};
}

void Prepare(Run* r)
{
    uint8* ptr = r->frame;
    Wire::Put(ptr, r->relid, 4);
    Wire::Put(ptr + 4, GetUserId(), 4);
    Wire::Put(ptr + 8, GetSessionUserId(), 4);
    Wire::Put(ptr + 12, u_sess->proc_cxt.MyDatabaseId, 4);
    ptr += 16;
    VisitToken(r->grant, [&](uint64_t value) {
        Wire::Put(ptr, value, 8);
        ptr += 8;
    });
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    PxTestStaleEpoch(r);
#endif
    size_t len = 0;
    Require(ptr == r->frame + GRANT_BYTES &&
        Cache::Prepare(r->exchange, CacheScope(r), r->stmt, r->plan, ptr, Cache::MAX_BODY, &len), "physical plan encoding");
    r->prepared = true;
    PxCommSend(&r->comm, Wire::PREPARE, r->frame, GRANT_BYTES + len);
    ereport(DEBUG1, (errmsg("DStore PX submitted PREPARE exec=%lu bytes=%zu",
        r->grant.execution, static_cast<size_t>(GRANT_BYTES) + len)));
}

void CancelRemote(Run* r, int code);

/* Terminal messages may arrive at any stage. A remote error is not an
 * ordinary disconnect. Do not accept or forward arbitrary error text. */
void ReceiveFrame(Run* r, uint8* op, uint32* len, uint8* body = nullptr, uint32 capacity = FRAME,
    bool* declined = nullptr)
{
    if (!body)
        body = r->frame;
    PxCommReceive(&r->comm, op, body, capacity, len, declined);
    if (*op == Wire::CANCEL) {
        Require(Wire::ValidCancel(body, *len, r->grant.nonce), "cancel token");
        r->cancelled = true;
        ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX execution cancelled by peer")));
    }
    if (*op == Wire::FAILURE) {
        const Wire::FailureInfo failure(body);
        const int code = failure.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION;
        /* Retire an explicit failure while both control producers are open.
         * A late disconnect during acknowledgement must not hide the error. */
        if (r->sockets->owner >= 0 && PxCommBeginAbort(&r->comm, r->grant.execution, 250)) {
            MemoryContext saved = CurrentMemoryContext;
            PG_TRY();
            {
                CancelRemote(r, code);
            }
            PG_CATCH();
            {
                MemoryContextSwitchTo(saved);
                ErrorData* secondary = CopyErrorData();
                FlushErrorState();
                ereport(LOG, (errmsg("DStore PX error receipt incomplete exec=%lu reason=%s",
                    r->grant.execution, secondary->message)));
                FreeErrorData(secondary);
            }
            PG_END_TRY();
        }
        ereport(ERROR, (errcode(code),
            errmsg("DStore PX peer failed at stage %u (SQLSTATE %s)", failure.stage, failure.sqlstate)));
    }
}

uint32 Receive(Run* r, uint8 expected)
{
    uint8 op;
    uint32 size;
    ReceiveFrame(r, &op, &size);
    Require(op == expected, "unexpected remote execution phase");
    return size;
}

void Signal(Run* r, uint8 op)
{
    uint8 body[8];
    Wire::Put(body, r->grant.nonce, 8);
    PxCommSend(&r->comm, op, body, sizeof(body));
}

void Expect(Run* r, uint8 op)
{
    Require(Receive(r, op) == 8 && Wire::Get(r->frame, 8) == r->grant.nonce, "participant confirmation");
}

void WaitCredit(Run* r)
{
    uint8 op;
    uint32 len;
    /* The encoded DATA batch in r->frame must survive a credit wait. */
    uint8 body[Wire::FAILURE_MAX];
    ReceiveFrame(r, &op, &len, body, sizeof(body));
    Require(op == Wire::CREDIT && len == 8 && r->flow.Credit(Wire::Get(body, 8)), "credit");
}

void SendResults(Run* r)
{
    const uint32 size = r->groups.Size();
    const uint32 payload = r->flow.FrameLimit() - Wire::HEADER;
    const uint32 batch = DstorePxRowsPerBatch(r->plan, payload, BATCH);
    Require(batch, "DATA frame capacity");
    for (uint32 i = 0; i < size; i += batch) {
        size_t len = 0;
        const uint32 count = Min(batch, size - i);
        Require(DstorePxPartialEncode(r->plan, r->output + i, count, r->frame, payload, &len) &&
            len && len <= payload, "partial encoding");
        while (!r->flow.Available(Wire::HEADER + len)) {
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
            if (!r->flow.consumed)
                PxTestCredit(r, Wire::HEADER + len);
#endif
            WaitCredit(r);
        }
        Require(r->flow.Add(Wire::HEADER + len, count), "send accounting");
        /* Fixed-width states: the next batch is no larger than this one. */
        const bool more = i + count < size && r->flow.Available(Wire::HEADER + len);
        PxCommSendData(&r->comm, r->frame, len, more);
    }
    /* EOS is never subject to application credit. The tail credit follows
     * consumption at QC, before CLOSE on the same ordered control stream. */
    uint32 len = r->flow.Finish(r->frame, r->lanes, r->completed);
    Require(len != 0, "completion bitmap");
    ReportBarrier(r, "EOS");
    PxCommSend(&r->comm, Wire::EOS, r->frame, len);
    while (r->flow.consumed != r->flow.bytes)
        WaitCredit(r);
}

void ReturnCredit(Run* r, bool tail)
{
    if (r->flow.ReturnCredit(tail)) {
        uint8 body[8];
        Wire::Put(body, r->flow.bytes, 8);
        PxCommSend(&r->comm, Wire::CREDIT, body, 8);
        r->flow.consumed = r->flow.bytes;
    }
}

uint64 Gather(Run* r)
{
    DstorePxPartial* batch = (DstorePxPartial*)palloc(sizeof(DstorePxPartial) * BATCH);
    // Keys may overlap local groups, but each producer emits a key only once.
    auto* seen = r->plan.groupAttr ? (DstorePxGroups::SourceSeen*)palloc0(sizeof(DstorePxGroups::SourceSeen)) : nullptr;
    uint64 matched = 0;
    for (;;) {
        uint8 op;
        uint32 len;
        ReceiveFrame(r, &op, &len);
        if (op == Wire::EOS) {
            Require(r->flow.Verify(r->frame, len, r->grant.remote) &&
                (r->plan.groupAttr || r->flow.rows == 1), "end of stream");
            ReturnCredit(r, true);
            break;
        }
        uint32 count = 0;
        Require(op == Wire::DATA && Wire::HEADER + len <= r->flow.FrameLimit() &&
            DstorePxPartialDecode(r->plan, r->frame, len, batch, BATCH, &count) &&
            count && count <= MAX_GROUPS - r->flow.rows &&
            r->flow.Add(Wire::HEADER + len, count), "partial batch");
        for (uint32 i = 0; i < count; ++i) {
            Require(batch[i].count >= 0 && (uint64)batch[i].count <= r->grant.upperRows - matched &&
                r->groups.Merge(batch[i], seen), "aggregate merge");
            matched += batch[i].count;
        }
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
        if (r->flow.batches == 1)
            PxTestCredit(r, 0);
#endif
        ReturnCredit(r, false);
    }
    if (seen)
        pfree(seen);
    pfree(batch);
    return matched;
}

void RemoteShuffle(Run* r, uint64 execution, const uint8* extBody, uint32 extLen);
void CoordinateShuffle(Run* r, uint64 execution, int lanes, DstorePxAggState* stats);

void Remote(Run* r, uint64 execution)
{
    uint8 op;
    uint32 size;
    bool declined = false;
    ReceiveFrame(r, &op, &size, nullptr, FRAME, &declined);
    Require(op == Wire::PREPARE, "initial physical fragment");
    const uint8* ptr = r->frame;
    Require(size > GRANT_BYTES && size <= GRANT_BYTES + Cache::MAX_BODY &&
        Wire::Get(ptr + 4, 4) == GetUserId() && Wire::Get(ptr + 8, 4) == GetSessionUserId() &&
        Wire::Get(ptr + 12, 4) == u_sess->proc_cxt.MyDatabaseId, "database or role");
    r->relid = Wire::Get(ptr, 4);
    ptr += 16;
    VisitToken(r->grant, [&](uint64_t& value) {
        value = Wire::Get(ptr, 8);
        ptr += 8;
    });
    Require(ptr == r->frame + GRANT_BYTES &&
        Local::Valid(r->grant) && r->grant.execution == execution, "physical fragment");
    if (declined) {
        // The membership lock revoked this provisional request before
        // registration. Neither a plan lookup nor a reader is permitted.
        Require(r->grant.owner == (unsigned)(1 - PxCommSlot()) && r->grant.remote, "declined peer");
        ReportBarrier(r, "DECLINED");
        Wire::EncodeClosed(r->frame, r->grant.nonce, 2, 0);
        PxCommSend(&r->comm, Wire::CLOSED, r->frame, Wire::CLOSED_BYTES);
        return;
    }
    if (size - GRANT_BYTES >= 4 && Wire::Get(ptr, 2) == ExtWire::PREPARE_EXT_MAGIC) {
        const uint16 extKind = static_cast<uint16>(Wire::Get(ptr + 2, 2));
        if (extKind == ExtWire::EXT_SHUFFLE_AGG) {
            RemoteShuffle(r, execution, ptr + 4, size - GRANT_BYTES - 4);
            return;
        }
        if (extKind == ExtWire::EXT_INNER_JOIN && PxExecuteRemoteJoin != NULL) {
            Require(PxExecuteRemoteJoin(&r->comm, execution, r->relid, r->grant, ptr + 4,
                size - GRANT_BYTES - 4), "remote inner join");
            return;
        }
        if (extKind == ExtWire::EXT_STREAM_PLAN && DstorePxStreamRunRemote != NULL) {
            Require(DstorePxStreamRunRemote(&r->comm, execution, r->relid, r->grant, ptr + 4,
                size - GRANT_BYTES - 4), "remote stream plan");
            return;
        }
        Require(false, "unsupported extended physical fragment");
    }
    Cache::Result result = Cache::Accept(r->exchange, CacheScope(r), ptr, size - GRANT_BYTES, &r->plan);
    if (result == Cache::Result::MISS) {
        Require(Cache::Miss(r->exchange, r->grant.nonce, r->frame), "plan miss");
        PxCommSend(&r->comm, Wire::PLAN_MISS, r->frame, Cache::MISS_BYTES);
        uint32 fill = Receive(r, Wire::PLAN_FILL);
        Require(Cache::AcceptFill(r->exchange, r->grant.nonce, r->frame, fill, &r->plan), "plan fill");
    } else
        Require(result == Cache::Result::OK, "physical plan");
    Require(r->relid >= FirstNormalObjectId &&
        pg_class_aclcheck(r->relid, GetUserId(), ACL_SELECT) == ACLCHECK_OK, "relation privileges");
    Relation rel = heap_open(r->relid, AccessShareLock);
    Require(DstorePxCheckRelation(r->plan, rel), "local relation or signatures");
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    PxTestRemoteStage(r, "before_bind");
#endif
    Bind(r, false, execution);
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    PxTestRemoteStage(r, "attach");
#endif
    Wire::Put(r->frame, r->grant.nonce, 8);
    Wire::Put(r->frame + 8, r->grant.remote, 8);
    const uint32 window = LimitBytes("dstore_px_window_kb");
    const uint32 frame = LimitBytes("dstore_px_frame_kb");
    Require(Wire::Flow::ValidLimits(window, frame), "producer limits");
    Wire::Put(r->frame + 16, window, 4);
    Wire::Put(r->frame + 20, frame, 4);
    size_t ready = 0;
    Require(Cache::Ready(r->exchange, r->frame + 24, &ready), "plan receipt");
    r->prepared = true;
    ReportBarrier(r, "READY");
    PxCommSend(&r->comm, Wire::READY, r->frame, 24 + ready);
    Require(Receive(r, Wire::START) == 16 && Wire::Get(r->frame, 8) == r->grant.nonce &&
        r->flow.Accept(window, frame, Wire::Get(r->frame + 8, 4), Wire::Get(r->frame + 12, 4)),
        "START limits");
    ReportBarrier(r, "START");
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    PxTestRemoteStage(r, "before_start");
#endif
    ScanRows(r);
    r->stage = 3;
    SendResults(r);
    r->stage = 4;
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    PxTestRemoteStage(r, "confirm");
#endif
    Expect(r, Wire::CLOSE_REQUEST);
    ReportCredit(r);
    heap_close(rel, AccessShareLock);
    Wire::EncodeClosed(r->frame, r->grant.nonce, 0, r->scanned);
    PxCommSend(&r->comm, Wire::CLOSED, r->frame, Wire::CLOSED_BYTES);
}

/* Drain only messages that could already be queued in this direction.
 * A rejected receipt must neither acknowledge cancellation nor replace
 * the SQL error which caused the abort. Never log the grant or nonce. */
bool WaitAbortControl(Run* r, bool qc)
{
    for (;;) {
        uint8 op;
        uint32 len;
        PxCommReceiveControl(&r->comm, &op, r->frame, FRAME, &len, true);
        if (qc ? (op == Wire::READY || op == Wire::PLAN_MISS || op == Wire::FAILURE) :
                 (op == Wire::START || op == Wire::CREDIT || op == Wire::CLOSE_REQUEST))
            continue;
        const char* reason = "unexpected control opcode";
        if (qc && op == Wire::CLOSED)
            reason = Wire::ClosedError(r->frame, len, r->grant.nonce, 1);
        else if (!qc && op == Wire::CANCEL)
            reason = Wire::CancelError(r->frame, len, r->grant.nonce);
        if (!reason)
            return true;
        ereport(LOG, (errmsg("DStore PX abort control rejected exec=%lu qc=%d stage=%u opcode=%u reason=%s",
            r->grant.execution, (int)qc, (unsigned)r->stage, (unsigned)op, reason)));
        return false;
    }
}

void CancelRemote(Run* r, int code)
{
    Wire::EncodeCancel(r->frame, r->grant.nonce, code == ERRCODE_QUERY_CANCELED ? 1 : 2);
    PxCommSend(&r->comm, Wire::CANCEL, r->frame, Wire::CANCEL_BYTES);
    if (WaitAbortControl(r, true))
        ereport(DEBUG1, (errmsg("DStore PX cancel acknowledged exec=%lu", r->grant.execution)));
}

/* A disconnect is not proof of reader detachment. Keep the storage
 * ledger intact on ambiguous failures. Never fabricate CLOSED. */
void AbortParticipant(Run* r, int code)
{
    if (!r->cancelled) {
        Wire::EncodeFailure(r->frame, r->stage, unpack_sql_state(code), 2);
        PxCommSend(&r->comm, Wire::FAILURE, r->frame, Wire::FAILURE_PREFIX);
        if (!WaitAbortControl(r, false))
            return;
    }
    if (r->binding) {
        if (!r->prepared)
            return;
        if (r->stage == 1) {
            /* No START was submitted. No rows can precede DETACH. */
            DstorePxAbortLocal(r->team);
            timeval limit = {0, 10000};
            for (unsigned i = 0; i < r->lanes; ++i) {
                int fd = r->sockets->lane[i];
                if (fd < 0 || setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)) ||
                    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof(limit)))
                    return;
                EndLane(r->sockets->lane[i], Local::DETACH);
                r->completed |= 1U << i;
            }
        }
        if (r->completed != (1U << r->lanes) - 1) {
            // An interrupted batch may still have bytes queued. Terminate
            // local reads and ask storage to check the exact remote mask
            // before acknowledging cancellation on the control stream.
            DstorePxAbortLocal(r->team);
            for (unsigned i = 0; i < r->lanes; ++i)
                DstorePxLocal::Sockets::Close(r->sockets->lane[i]);
            OpenLane(r->sockets->lane[0], r->grant, Local::CONFIRM_REMOTE_CLOSE, 0);
            ExpectReply(r->sockets->lane[0]);
            DstorePxLocal::Sockets::Close(r->sockets->lane[0]);
        }
    }
    Wire::EncodeClosed(r->frame, r->grant.nonce, 1, 0);
    PxCommSend(&r->comm, Wire::CLOSED, r->frame, Wire::CLOSED_BYTES);
}

/* Preserve the original SQL error even if the peer goes away. A worker
 * owns its incoming connection and retires it in the outer PG_CATCH. */
void AbortRun(Run* r, bool qc, uint64 execution, MemoryContext saved)
{
    MemoryContextSwitchTo(saved);
    ErrorData* original = CopyErrorData();
    FlushErrorState();
    PG_TRY();
    {
        if ((!qc || r->prepared) && r->grant.execution == execution && r->grant.nonce &&
            PxCommBeginAbort(&r->comm, execution, 250)) {
            if (qc)
                CancelRemote(r, original->sqlerrcode);
            else
                AbortParticipant(r, original->sqlerrcode);
        }
    }
    PG_CATCH();
    {
        MemoryContextSwitchTo(saved);
        ErrorData* cleanup = CopyErrorData();
        FlushErrorState();
        ereport(LOG, (errmsg("DStore PX abort exchange incomplete exec=%lu qc=%d stage=%u SQLSTATE=%s reason=%s",
            execution, (int)qc, (unsigned)r->stage, unpack_sql_state(cleanup->sqlerrcode), cleanup->message)));
        FreeErrorData(cleanup);
    }
    PG_END_TRY();
    if (!qc)
        r->comm.state = nullptr;
    Cleanup(r);
    ReThrowError(original);
}

/* Either no dispatch, or a conclusive first response with zero readers.
 * Storage independently seals the old lease under its exclusive grant
 * and rejects any prior remote attach, START or incomplete local mask. */
uint64 HandoffLocal(Run* r, bool declined)
{
    const Local::Token old = r->grant;
    Require(r->stage == 1 && r->binding && r->prepared == declined && !r->cancelled && !r->completed &&
        !r->scanned && old.remote && r->lanes == old.local && r->first == 0 && (!declined || r->team || r->shuffled),
        "pre-start local handoff");
    CHECK_FOR_INTERRUPTS();
    uint64 execution = PxCommNextExecId();
    Require(execution && execution != old.execution, "fresh local execution");
    uint32 command = Local::SEAL_LOCAL;
    Transfer(r->sockets->owner, &command, sizeof(command), true);
    ExpectReply(r->sockets->owner);
    if (r->team)
        DstorePxAbortLocal(r->team);
    for (unsigned i = 0; i < r->lanes; ++i)
        EndLane(r->sockets->lane[i], Local::DETACH);
    CHECK_FOR_INTERRUPTS();
    command = Local::HANDOFF_LOCAL;
    Transfer(r->sockets->owner, &command, sizeof(command), true);
    Transfer(r->sockets->owner, &execution, sizeof(execution), true);
    Local::Token next = {};
    ExpectReply(r->sockets->owner, sizeof(next));
    Transfer(r->sockets->owner, &next, sizeof(next), false);
    Require(Local::Valid(next) && next.execution == execution && next.nonce != old.nonce &&
        next.owner == old.owner && next.memberEpoch == old.memberEpoch && next.slot != old.slot &&
        !memcmp(&next.root, &old.root, sizeof(old.root)) && !memcmp(&next.schema, &old.schema, sizeof(old.schema)) &&
        next.upperRows == old.upperRows && next.local == 1 && !next.remote, "same-root local handoff");
    r->grant = next;
    Bind(r, true, execution);
    ereport(DEBUG1, (errmodule(MOD_EXECUTOR),
        errmsg("DStore PX handoff old=%lu new=%lu G=%lu lanes=%u peer=%u",
            old.execution, execution, old.root.generation, (unsigned)old.local, (unsigned)(1 - old.owner))));
    return execution;
}

void Coordinate(Run* r, uint64 execution, int lanes, DstorePxAggState* stats)
{
    r->grant.execution = execution;
    r->grant.schema.db = r->plan.dbNode;
    r->grant.schema.rel = r->plan.relNode;
    r->grant.local = lanes;
    r->grant.remote = stats->localOnly ? 0 : lanes;
    TimestampTz begin = GetCurrentTimestamp();
    OpenLane(r->sockets->owner, r->grant, Local::ACQUIRE, 0);
    TimestampTz pinned = GetCurrentTimestamp();
    Require(r->grant.local == (unsigned)lanes &&
        r->grant.remote == (stats->localOnly ? 0U : (unsigned)lanes), "range count");
    BindAttach(r, true, execution);
    if (stats->localOnly)
        BindTeam(r);
    TimestampTz bound = 0;
    TimestampTz connected = 0;
    uint8 op = 0;
    uint32 len = 0;
    if (!stats->localOnly) {
        ReportBarrier(r, "BOUND");
        const uint64 root = r->grant.root.generation;
        bool drain = PxCommPeerDraining(&r->comm, execution, root, false);
        if (!drain) {
            bound = GetCurrentTimestamp();
            PxCommConnect(&r->comm, execution, PX_TIMEOUT);
            connected = GetCurrentTimestamp();
            Prepare(r);
            /* Overlap QC local worker-pool setup behind remote PREPARE -> Bind -> READY.
             * r->prepared is already true, so any failure here unwinds via AbortRun -> CANCEL. */
            BindTeam(r);
            ReceiveFrame(r, &op, &len);
            // Only the first response can decline. A miss, an error,
            // a timeout or a disconnect cannot authorize local execution.
            if (op == Wire::CLOSED) {
                Require(Wire::ValidClosed(r->frame, len, r->grant.nonce, 2) &&
                    PxCommPeerDraining(&r->comm, execution, root, true), "prepare decline");
                ReportBarrier(r, "DECLINED");
                drain = true;
            }
        }
        if (drain) {
            execution = HandoffLocal(r, op == Wire::CLOSED);
            lanes = 1;
            stats->localOnly = true;
        }
    }
    stats->execution = execution;
    if (stats->localOnly) {
        ScanRows(r);
        Require(Local::ScanComplete(r->grant, r->scanned, 0), "SMP scan coverage");
        EndLane(r->sockets->owner, Local::FINISH);
        stats->localRows = r->scanned;
        stats->generation = r->grant.root.generation;
        char tidBuf[256];
        DstorePxFormatTids(r->localInfo, tidBuf, sizeof(tidBuf));
        ereport(DEBUG1, (errmsg("DStore SMP exec=%lu G=%lu lanes=%d local=%lu groups=%u leader_tid=%lu pooled=%d reused=%u worker_tids=%s",
            execution, stats->generation, lanes, r->scanned, r->groups.Size(),
            (unsigned long)r->localInfo.leaderTid, r->localInfo.pooled ? 1 : 0,
            r->localInfo.reusedWorkers, tidBuf)));
        return;
    }
    if (op == Wire::PLAN_MISS) {
        uint8 fill[Cache::MAX_BODY];
        size_t used = 0;
        Require(Cache::Fill(r->exchange, r->grant.nonce, r->frame, len, fill, sizeof(fill), &used), "plan repair");
        PxCommSend(&r->comm, Wire::PLAN_FILL, fill, used);
        ReceiveFrame(r, &op, &len);
    }
    Require(op == Wire::READY && len >= 24 && Wire::Get(r->frame, 8) == r->grant.nonce &&
        Wire::Get(r->frame + 8, 8) == r->grant.remote &&
        r->flow.Negotiate(LimitBytes("dstore_px_window_kb"), LimitBytes("dstore_px_frame_kb"),
            Wire::Get(r->frame + 16, 4), Wire::Get(r->frame + 20, 4)) &&
        Cache::Confirm(r->exchange, r->frame + 24, len - 24), "plan confirmation");
    stats->windowBytes = r->flow.Window();
    stats->frameBytes = r->flow.FrameLimit();
    ReportBarrier(r, "READY");
    TimestampTz prepared = GetCurrentTimestamp();
    ReportBarrier(r, "START");
    Wire::Put(r->frame, r->grant.nonce, 8);
    Wire::Put(r->frame + 8, stats->windowBytes, 4);
    Wire::Put(r->frame + 12, stats->frameBytes, 4);
    PxCommSend(&r->comm, Wire::START, r->frame, 16);
    ScanRows(r);
    TimestampTz localDone = GetCurrentTimestamp();
    r->stage = 3;
    uint64 matched = Gather(r);
    TimestampTz gathered = GetCurrentTimestamp();
    r->stage = 4;
    Signal(r, Wire::CLOSE_REQUEST);
    uint32 closedBytes = Receive(r, Wire::CLOSED);
    Require(Wire::ValidClosed(r->frame, closedBytes, r->grant.nonce, 0), "close receipt");
    uint64 remote = Wire::Get(r->frame + 9, 8);
    Require(Local::ScanComplete(r->grant, r->scanned, remote) &&
        DstorePxCheckCounts(r->plan, remote, matched, r->flow.rows), "PX scan coverage");
    ReportCredit(r);
    TimestampTz closed = GetCurrentTimestamp();
    EndLane(r->sockets->owner, Local::FINISH);
    stats->localRows = r->scanned;
    stats->remoteRows = remote;
    stats->generation = r->grant.root.generation;
    stats->planBytes = r->exchange.p5Bytes;
    stats->batches = r->flow.batches;
    stats->dataBytes = r->flow.bytes;
    stats->hit = r->exchange.status == 2;
    ereport(DEBUG1, (errmsg("DStore PX timings us acquire=%ld bind=%ld connect=%ld prepare=%ld "
        "scan=%ld gather=%ld close=%ld release=%ld", pinned - begin, bound - pinned, connected - bound,
        prepared - connected, localDone - prepared, gathered - localDone, closed - gathered, GetCurrentTimestamp() - closed)));
    uint64 physicalCtrl = 0, physicalData = 0;
    PxCommPhysicalCounts(&physicalCtrl, &physicalData);
    ereport(DEBUG1, (errmsg("DStore PX physical exec=%lu physical_ctrl=%lu physical_data=%lu",
        execution, physicalCtrl, physicalData)));
    ereport(DEBUG1, (errmsg("DStore PX exec=%lu G=%lu lanes=2x%d local=%lu remote=%lu groups=%u kind=%d mode=%d cache=%d P5=%zu fill=%zu qc_pid=%lu tpl=%lu:%lu:%lu",
        execution, r->grant.root.generation, lanes, r->scanned, remote, r->groups.Size(),
        (int)r->exchange.kind, (int)r->exchange.mode, (int)r->exchange.status,
        r->exchange.p5Bytes, r->exchange.fillBytes, (unsigned long)t_thrd.proc_cxt.MyProcPid,
        (unsigned long)r->exchange.key.source, (unsigned long)r->exchange.key.generation,
        (unsigned long)r->exchange.key.id)));
}

/* =========================================================================
 * PX-10 Hash-Key Redistribution GroupAggregate over real libcomm (0x83)
 * ========================================================================= */
void BindAttachShuffle(Run* r, bool qc, uint64 execution)
{
    const Local::Token& t = r->grant;
    const DstorePxPlan& p = r->plan;
    Require(Local::Valid(t) && t.execution == execution &&
        t.owner == (unsigned)(qc ? PxCommSlot() : 1 - PxCommSlot()) &&
        t.local && t.remote == t.local &&
        t.schema.db == p.dbNode && t.schema.rel == p.relNode && t.schema.columns == p.colCount &&
        DstorePxWithinBounds(p, t.upperRows), "shuffle read grant");
    for (unsigned i = 0; i < p.colCount; ++i)
        Require(t.schema.attrs[i] == ((uint64)p.cols[i].type | ((uint64)p.cols[i].nullable << 8)), "V3 column");
    Require((qc ? t.local : t.remote) <= DstorePxLocal::MAX_LOCAL_LANES, "shuffle local lane count");
    r->binding = true;
    r->lanes = qc ? t.local : t.remote;
    r->first = qc ? 0 : t.local;
    for (unsigned i = 0; i < r->lanes; ++i)
        OpenLane(r->sockets->lane[i], r->grant, Local::ATTACH_BATCH, r->first + i);
    for (unsigned i = 0; i < r->lanes; ++i)
        ExpectReply(r->sockets->lane[i]);
}

void ReceiveControlOnly(Run* r, uint8* op, uint32* len)
{
    Require(PxCommReceiveControl(&r->comm, op, r->frame, FRAME, len, true), "control frame");
    if (*op == Wire::CANCEL) {
        Require(Wire::ValidCancel(r->frame, *len, r->grant.nonce), "cancel token");
        r->cancelled = true;
        ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX execution cancelled by peer")));
    }
    if (*op == Wire::FAILURE) {
        const Wire::FailureInfo failure(r->frame);
        const int code = failure.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION;
        if (r->sockets->owner >= 0 && PxCommBeginAbort(&r->comm, r->grant.execution, 250)) {
            MemoryContext saved = CurrentMemoryContext;
            PG_TRY();
            {
                CancelRemote(r, code);
            }
            PG_CATCH();
            {
                MemoryContextSwitchTo(saved);
                ErrorData* secondary = CopyErrorData();
                FlushErrorState();
                ereport(LOG, (errmsg("DStore PX error receipt incomplete exec=%lu reason=%s",
                    r->grant.execution, secondary->message)));
                FreeErrorData(secondary);
            }
            PG_END_TRY();
        }
        ereport(ERROR, (errcode(code),
            errmsg("DStore PX peer failed at stage %u (SQLSTATE %s)", failure.stage, failure.sqlstate)));
    }
}

uint32 PrepareShuffle(Run* r, const Dist::Mapping& map)
{
    uint8* ptr = r->frame;
    Wire::Put(ptr, r->relid, 4);
    Wire::Put(ptr + 4, GetUserId(), 4);
    Wire::Put(ptr + 8, GetSessionUserId(), 4);
    Wire::Put(ptr + 12, u_sess->proc_cxt.MyDatabaseId, 4);
    ptr += 16;
    VisitToken(r->grant, [&](uint64_t value) {
        Wire::Put(ptr, value, 8);
        ptr += 8;
    });
    Require(ptr == r->frame + GRANT_BYTES, "shuffle grant encoding");
    Wire::Put(ptr, ExtWire::PREPARE_EXT_MAGIC, 2);
    Wire::Put(ptr + 2, ExtWire::EXT_SHUFFLE_AGG, 2);
    EncodeMapping(ptr + 4, map);
    size_t planLen = 0;
    Require(DstorePxPlanEncode(r->plan, ptr + 16, DSTORE_PX_PLAN_BYTES, &planLen) &&
        planLen > 0 && planLen <= DSTORE_PX_PLAN_BYTES, "shuffle plan encoding");
    Wire::Put(ptr + 12, planLen, 4);
    const uint32 extBytes = static_cast<uint32>(16 + planLen);
    const uint32 totalBytes = GRANT_BYTES + extBytes;
    Require(Wire::TrialLength(Wire::PREPARE, totalBytes) && totalBytes <= FRAME, "shuffle PREPARE size");
    r->prepared = true;
    PxCommSend(&r->comm, Wire::PREPARE, r->frame, totalBytes);
    ereport(DEBUG1, (errmsg("DStore PX submitted shuffle PREPARE exec=%lu bytes=%u",
        r->grant.execution, totalBytes)));
    return extBytes;
}

int PollLocalLane(Run* r, ShuffleState* s, uint32 laneIdx, uint64& totalScanned,
    int maxRows, bool& madeProgress)
{
    LocalLaneStream& st = s->lanes[laneIdx];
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

    struct EmitCtx {
        Exchange::DuplexPump* pump;
        uint32 localSrcIdx;
    } emitCtx = {&s->pump, laneIdx};
    auto emitFn = [](void* raw, const DstorePxPartial& row) -> bool {
        auto* c = static_cast<EmitCtx*>(raw);
        return c->pump->PushPartial(c->localSrcIdx, row);
    };

    int processed = 0;
    while (!st.eof && processed < maxRows) {
        if (!st.readingRow) {
            while (st.hdrGot < sizeof(Row::RowReply)) {
                if (st.offset == st.end) {
                    int rc = refill();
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
                madeProgress = true;
                return 1;
            }
            if (st.hdr.tid == 0 || totalScanned >= r->grant.upperRows)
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
                    int rc = refill();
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
        ++totalScanned;
        ++processed;
        madeProgress = true;

        DstorePxPartial delta{};
        bool matched = false;
        if (!DstorePxAccumulate(r->plan, rawPtr, st.hdr.bytes, &delta, &matched))
            return -1;
        if (matched) {
            if (!s->pre[laneIdx].Add(delta, emitFn, &emitCtx))
                return -1;
        }
    }
    return 1;
}

void RunShuffleExchange(Run* r, bool isQc, const Dist::Mapping& map, const Dist::Router& router)
{
    ShuffleState* s = new (std::nothrow) ShuffleState();
    Require(s != nullptr, "shuffle state allocation");
    s->stashHead = nullptr;
    s->stashTail = nullptr;
    s->stashCount = 0;
    s->dop = r->lanes;
    for (uint32 i = 0; i < DstorePxLocal::MAX_LOCAL_LANES; ++i)
        s->lanes[i] = {};
    r->shuffle = s;

    const uint32 localSlot = static_cast<uint32>(PxCommSlot());
    Require(s->tables.Init(r->plan, r->lanes, localSlot, r->grant.upperRows), "shuffle agg tables");
    for (uint32 i = 0; i < r->lanes; ++i) {
        Require(s->pre[i].Init(), "shuffle pre-combiner");
        s->lanes[i].fd = r->sockets->lane[i];
        s->lanes[i].recvBuf = static_cast<uint8*>(malloc(DstorePxLocal::BLOCK));
        Require(s->lanes[i].recvBuf != nullptr, "shuffle lane buffer");
    }

    struct CommCtx {
        Run* run;
        ShuffleState* shuf;
        bool isQc;
    } commCtx = {r, s, isQc};

    Exchange::Transport transport{};
    transport.ctx = &commCtx;
    transport.sendExt = [](void* raw, uint8_t extOp, const void* body, uint32_t size, bool more) -> bool {
        auto* c = static_cast<CommCtx*>(raw);
        PxCommSendExt(&c->run->comm, extOp, body, size, more);
        return true;
    };
    transport.tryRecvAny = [](void* raw, uint8_t* version, uint8_t* opcode,
        void* buf, uint32_t capacity, uint32_t* size, uint32_t waitMs) -> int {
        auto* c = static_cast<CommCtx*>(raw);
        return PxCommTryReceiveAny(&c->run->comm, version, opcode, buf, capacity, size, waitMs) ? 1 : 0;
    };
    transport.isCancelled = [](void*) -> bool {
        CHECK_FOR_INTERRUPTS();
        return false;
    };

    Exchange::Consumer consumer{};
    consumer.ctx = &commCtx;
    consumer.onPartial = [](void* raw, uint8_t, uint32_t targetLane, const DstorePxPartial& row) -> bool {
        auto* c = static_cast<CommCtx*>(raw);
        return c->shuf->tables.MergeForTarget(targetLane, row);
    };
    consumer.onRawTuple = nullptr;
    consumer.onV1Frame = [](void* raw, uint8_t version, uint8_t opcode,
        const uint8_t* body, uint32_t size, bool allIncomingEosDone) -> bool {
        auto* c = static_cast<CommCtx*>(raw);
        Run* run = c->run;
        if (version != Wire::TRIAL_VERSION)
            return false;
        if (opcode == Wire::CANCEL) {
            Require(Wire::ValidCancel(body, size, run->grant.nonce), "cancel token");
            run->cancelled = true;
            ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX execution cancelled by peer")));
        }
        if (opcode == Wire::FAILURE) {
            const Wire::FailureInfo failure(body);
            const int code = failure.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION;
            if (run->sockets->owner >= 0 && PxCommBeginAbort(&run->comm, run->grant.execution, 250)) {
                MemoryContext saved = CurrentMemoryContext;
                PG_TRY();
                {
                    CancelRemote(run, code);
                }
                PG_CATCH();
                {
                    MemoryContextSwitchTo(saved);
                    ErrorData* secondary = CopyErrorData();
                    FlushErrorState();
                    ereport(LOG, (errmsg("DStore PX error receipt incomplete exec=%lu reason=%s",
                        run->grant.execution, secondary->message)));
                    FreeErrorData(secondary);
                }
                PG_END_TRY();
            }
            ereport(ERROR, (errcode(code),
                errmsg("DStore PX peer failed at stage %u (SQLSTATE %s)", failure.stage, failure.sqlstate)));
        }
        /* Cross-stream phase boundary: after all incoming 0x83 EOS have arrived on QC,
         * Participant may already emit Phase-2 v1 DATA/EOS on BULK while its final
         * EXT_XCHG_CREDIT is still in flight on CONTROL. Stash for GatherShuffle. */
        if (c->isQc && allIncomingEosDone && (opcode == Wire::DATA || opcode == Wire::EOS) &&
            c->shuf->stashCount < 512) {
            StashedV1Frame* node = static_cast<StashedV1Frame*>(calloc(1, sizeof(StashedV1Frame)));
            if (!node)
                return false;
            node->op = opcode;
            node->len = size;
            if (size > 0) {
                node->data = static_cast<uint8*>(malloc(size));
                if (!node->data) {
                    free(node);
                    return false;
                }
                memcpy(node->data, body, size);
            }
            if (c->shuf->stashTail)
                c->shuf->stashTail->next = node;
            else
                c->shuf->stashHead = node;
            c->shuf->stashTail = node;
            ++c->shuf->stashCount;
            return true;
        }
        return false;
    };

    Exchange::Config cfg{};
    cfg.policy = map.policy;
    cfg.input = Dist::Input::Group;
    cfg.dataFlags = Exchange::FLAG_PARTIAL_AGG;
    cfg.dop = r->lanes;
    cfg.localSlot = localSlot;
    cfg.isQc = isQc;
    cfg.windowBytes = r->flow.Window();
    cfg.frameLimit = r->flow.FrameLimit();
    Require(s->pump.Init(cfg, router, transport, consumer), "shuffle duplex pump init");

    r->stage = 2;
    uint32 startCmd = Local::START;
    for (uint32 i = 0; i < r->lanes; ++i)
        Transfer(r->sockets->lane[i], &startCmd, sizeof(startCmd), true);

    TimestampTz scanBegin = GetCurrentTimestamp();
    uint64 totalScanned = 0;
    uint32 activeLanes = r->lanes;
    while (activeLanes > 0) {
        CHECK_FOR_INTERRUPTS();
        if (TimestampDifferenceExceeds(scanBegin, GetCurrentTimestamp(), PX_TIMEOUT))
            ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX shuffle scan timed out")));

        bool scanProgress = false;
        for (uint32 i = 0; i < r->lanes; ++i) {
            if (s->lanes[i].eof)
                continue;
            int rc = PollLocalLane(r, s, i, totalScanned, 64, scanProgress);
            Require(rc >= 0, "shuffle local scan");
            if (s->lanes[i].eof) {
                struct EmitCtx {
                    Exchange::DuplexPump* pump;
                    uint32 localSrcIdx;
                } emitCtx = {&s->pump, i};
                auto emitFn = [](void* raw, const DstorePxPartial& row) -> bool {
                    auto* c = static_cast<EmitCtx*>(raw);
                    return c->pump->PushPartial(c->localSrcIdx, row);
                };
                Require(s->pre[i].Flush(emitFn, &emitCtx), "shuffle pre-combiner flush");
                Require(s->pump.FinishLocalSource(i, s->lanes[i].scanned), "shuffle local source EOS");
                r->scanned += s->lanes[i].scanned;
                --activeLanes;
            }
        }

        bool netProgress = false;
        Require(s->pump.PumpStep(0, &netProgress), "shuffle duplex pump");
        if (!scanProgress && !netProgress && activeLanes > 0) {
            pollfd pfds[DstorePxLocal::MAX_LOCAL_LANES];
            nfds_t nfds = 0;
            for (uint32 i = 0; i < r->lanes; ++i) {
                if (!s->lanes[i].eof && s->lanes[i].fd >= 0) {
                    pfds[nfds].fd = s->lanes[i].fd;
                    pfds[nfds].events = POLLIN;
                    pfds[nfds].revents = 0;
                    ++nfds;
                }
            }
            int ready = nfds > 0 ? poll(pfds, nfds, 1) : 0;
            if (ready <= 0)
                Require(s->pump.PumpStep(1, &netProgress), "shuffle duplex wait");
        }
    }

    /* Send DETACH to all lanes before awaiting replies: ATTACH_BATCH detaches
     * synchronize across all local lanes on the worker side. */
    uint32 detachCmd = Local::DETACH;
    for (uint32 i = 0; i < r->lanes; ++i)
        Transfer(r->sockets->lane[i], &detachCmd, sizeof(detachCmd), true);
    for (uint32 i = 0; i < r->lanes; ++i) {
        ExpectReply(r->sockets->lane[i]);
        Require(!(r->completed & (1U << i)), "duplicate lane completion");
        r->completed |= (1U << i);
        DstorePxLocal::Sockets::Close(r->sockets->lane[i]);
        s->lanes[i].fd = -1;
    }

    Require(s->pump.FinishAll() && s->pump.Ledger().AllComplete() &&
        r->scanned <= r->grant.upperRows, "shuffle completion");
}

void SendShuffleResults(Run* r, const Exchange::PartitionAggTables& tables)
{
    const uint32 payload = r->flow.FrameLimit() - Wire::HEADER;
    const uint32 batch = DstorePxRowsPerBatch(r->plan, payload, BATCH);
    Require(batch > 0, "shuffle gather DATA frame capacity");

    const uint32 totalRows = tables.TotalGroups();
    uint32 sentTotal = 0;
    for (uint32 t = 0; t < tables.Dop(); ++t) {
        const DstorePxGroups& g = tables.Table(t);
        const DstorePxPartial* rows = g.Rows();
        const uint32 sz = g.Size();
        for (uint32 i = 0; i < sz; i += batch) {
            size_t len = 0;
            const uint32 count = Min(batch, sz - i);
            Require(DstorePxPartialEncode(r->plan, rows + i, count, r->frame, payload, &len) &&
                len && len <= payload, "shuffle gather partial encoding");
            while (!r->flow.Available(Wire::HEADER + len))
                WaitCredit(r);
            Require(r->flow.Add(Wire::HEADER + len, count), "shuffle gather send accounting");
            sentTotal += count;
            const bool more = (sentTotal < totalRows) && r->flow.Available(Wire::HEADER + len);
            PxCommSendData(&r->comm, r->frame, len, more);
        }
    }
    uint32 eosLen = r->flow.Finish(r->frame, r->lanes, r->completed);
    Require(eosLen != 0, "shuffle gather completion bitmap");
    ReportBarrier(r, "EOS");
    PxCommSend(&r->comm, Wire::EOS, r->frame, eosLen);
    while (r->flow.consumed != r->flow.bytes)
        WaitCredit(r);
}

void GatherShuffle(Run* r, ShuffleState* s, const Dist::Router& router,
    uint32* outCount, uint64* outTotalMatched)
{
    const uint32 localGroups = s->tables.TotalGroups();
    uint32 outCap = Max(localGroups + BATCH, 64U);
    DstorePxPartial* outRows = static_cast<DstorePxPartial*>(
        MemoryContextAlloc(r->groupCxt, sizeof(DstorePxPartial) * outCap));
    uint32 count = 0;
    for (uint32 t = 0; t < s->tables.Dop(); ++t) {
        const DstorePxGroups& g = s->tables.Table(t);
        if (g.Size() > 0) {
            memcpy(outRows + count, g.Rows(), sizeof(DstorePxPartial) * g.Size());
            count += g.Size();
        }
    }
    uint64 totalMatched = s->tables.TotalMatched();
    Require(totalMatched <= r->grant.upperRows, "shuffle local matched count");

    DstorePxPartial* batch = static_cast<DstorePxPartial*>(palloc(sizeof(DstorePxPartial) * BATCH));
    const uint64 maxRemoteGroups = static_cast<uint64>(r->grant.remote) * MAX_GROUPS;
    const uint32 remoteMask = s->pump.Ledger().RemoteMask();

    for (;;) {
        uint8 op = 0;
        uint32 len = 0;
        if (s->stashHead) {
            StashedV1Frame* node = s->stashHead;
            s->stashHead = node->next;
            if (!s->stashHead)
                s->stashTail = nullptr;
            --s->stashCount;
            op = node->op;
            len = node->len;
            Require(len <= FRAME, "stashed frame size");
            if (len > 0)
                memcpy(r->frame, node->data, len);
            free(node->data);
            free(node);
        } else {
            ReceiveFrame(r, &op, &len);
        }
        if (op == Wire::EOS) {
            Require(r->flow.Verify(r->frame, len, r->grant.remote) && s->stashHead == nullptr,
                "shuffle gather end of stream");
            ReturnCredit(r, true);
            break;
        }
        uint32 n = 0;
        Require(op == Wire::DATA && Wire::HEADER + len <= r->flow.FrameLimit() &&
            DstorePxPartialDecode(r->plan, r->frame, len, batch, BATCH, &n) &&
            n > 0 && n <= maxRemoteGroups - r->flow.rows &&
            r->flow.Add(Wire::HEADER + len, n), "shuffle gather batch");
        if (count + n > outCap) {
            uint32 nextCap = outCap;
            while (nextCap < count + n) {
                Require(nextCap <= UINT32_MAX / 2, "shuffle output capacity");
                nextCap *= 2;
            }
            outRows = static_cast<DstorePxPartial*>(
                repalloc(outRows, sizeof(DstorePxPartial) * nextCap));
            outCap = nextCap;
        }
        for (uint32 i = 0; i < n; ++i) {
            Dist::Targets mask = 0;
            Require(router.Route(Dist::Input::Group, 0, batch[i].key, batch[i].keyNull, mask) &&
                (mask & remoteMask) != 0, "shuffle remote key ownership");
            Require(batch[i].count >= 0 &&
                static_cast<uint64>(batch[i].count) <= r->grant.upperRows - totalMatched,
                "shuffle matched row bound");
            totalMatched += static_cast<uint64>(batch[i].count);
            outRows[count++] = batch[i];
        }
        ReturnCredit(r, false);
    }
    pfree(batch);
    r->output = outRows;
    *outCount = count;
    *outTotalMatched = totalMatched;
}

void RemoteShuffle(Run* r, uint64 execution, const uint8* extBody, uint32 extLen)
{
    Dist::Mapping peerMap{};
    Require(extLen > 12 && DecodeMapping(extBody, extLen, &peerMap), "shuffle mapping");
    const uint32 planLen = static_cast<uint32>(Wire::Get(extBody + 8, 4));
    Require(12 + planLen == extLen &&
        DstorePxPlanDecode(extBody + 12, planLen, &r->plan) &&
        r->plan.groupAttr != 0 &&
        peerMap.version == Dist::INT4_V1 && peerMap.policy == Dist::Policy::Group &&
        peerMap.firstAttr == r->plan.groupAttr && peerMap.buildAttr == 0 &&
        peerMap.dop == r->grant.remote && r->grant.local == r->grant.remote,
        "shuffle physical plan");

    Require(r->relid >= FirstNormalObjectId &&
        pg_class_aclcheck(r->relid, GetUserId(), ACL_SELECT) == ACLCHECK_OK, "relation privileges");
    Relation rel = heap_open(r->relid, AccessShareLock);
    Require(DstorePxCheckRelation(r->plan, rel), "local relation or signatures");

    const Dist::Mapping localMap = {
        Dist::INT4_V1, Dist::Policy::Group, static_cast<uint8_t>(r->grant.remote), r->plan.groupAttr, 0
    };
    Dist::Router router;
    Require(router.Bind(localMap, peerMap, r->grant), "shuffle router bind");

    r->shuffled = true;
    BindAttachShuffle(r, false, execution);

    Wire::Put(r->frame, r->grant.nonce, 8);
    Wire::Put(r->frame + 8, r->grant.remote, 8);
    const uint32 window = LimitBytes("dstore_px_window_kb");
    const uint32 frame = LimitBytes("dstore_px_frame_kb");
    Require(Wire::Flow::ValidLimits(window, frame), "producer limits");
    Wire::Put(r->frame + 16, window, 4);
    Wire::Put(r->frame + 20, frame, 4);
    r->prepared = true;
    ReportBarrier(r, "READY");
    PxCommSend(&r->comm, Wire::READY, r->frame, 24);

    /* Receive START on CONTROL only so early 0x83 BULK frames from QC stay untouched
     * in libcomm until PxCommEnableExtExchange is enabled immediately below. */
    uint8 startOp = 0;
    uint32 startLen = 0;
    ReceiveControlOnly(r, &startOp, &startLen);
    Require(startOp == Wire::START && startLen == 16 &&
        Wire::Get(r->frame, 8) == r->grant.nonce &&
        r->flow.Accept(window, frame, Wire::Get(r->frame + 8, 4), Wire::Get(r->frame + 12, 4)),
        "shuffle START limits");
    ReportBarrier(r, "START");

    PxCommEnableExtExchange(&r->comm, r->flow.FrameLimit());
    RunShuffleExchange(r, false, localMap, router);

    r->stage = 3;
    SendShuffleResults(r, r->shuffle->tables);
    DestroyShuffleState(r->shuffle);

    r->stage = 4;
    Expect(r, Wire::CLOSE_REQUEST);
    ReportCredit(r);
    heap_close(rel, AccessShareLock);
    Wire::EncodeClosed(r->frame, r->grant.nonce, 0, r->scanned);
    PxCommSend(&r->comm, Wire::CLOSED, r->frame, Wire::CLOSED_BYTES);
}

void CoordinateShuffle(Run* r, uint64 execution, int lanes, DstorePxAggState* stats)
{
    r->grant.execution = execution;
    r->grant.schema.db = r->plan.dbNode;
    r->grant.schema.rel = r->plan.relNode;
    r->grant.local = lanes;
    r->grant.remote = lanes;
    r->groupCxt = CurrentMemoryContext;

    OpenLane(r->sockets->owner, r->grant, Local::ACQUIRE, 0);
    Require(r->grant.local == (unsigned)lanes && r->grant.remote == (unsigned)lanes, "shuffle range count");

    const Dist::Mapping map = {
        Dist::INT4_V1, Dist::Policy::Group, static_cast<uint8_t>(lanes), r->plan.groupAttr, 0
    };
    Dist::Router router;
    Require(router.Bind(map, map, r->grant), "shuffle router bind");

    r->shuffled = true;
    BindAttachShuffle(r, true, execution);
    ReportBarrier(r, "BOUND");

    const uint64 root = r->grant.root.generation;
    bool drain = PxCommPeerDraining(&r->comm, execution, root, false);
    uint8 op = 0;
    uint32 len = 0;
    uint32 planBytes = 0;
    if (!drain) {
        PxCommConnect(&r->comm, execution, PX_TIMEOUT);
        planBytes = PrepareShuffle(r, map);
        ReceiveControlOnly(r, &op, &len);
        if (op == Wire::CLOSED) {
            Require(Wire::ValidClosed(r->frame, len, r->grant.nonce, 2) &&
                PxCommPeerDraining(&r->comm, execution, root, true), "prepare decline");
            ReportBarrier(r, "DECLINED");
            drain = true;
        }
    }
    if (drain) {
        execution = HandoffLocal(r, op == Wire::CLOSED);
        r->shuffled = false;
        stats->localOnly = true;
        stats->execution = execution;
        ScanRows(r);
        Require(Local::ScanComplete(r->grant, r->scanned, 0), "SMP scan coverage");
        EndLane(r->sockets->owner, Local::FINISH);
        stats->localRows = r->scanned;
        stats->generation = r->grant.root.generation;
        return;
    }

    stats->execution = execution;
    Require(op == Wire::READY && len == 24 &&
        Wire::Get(r->frame, 8) == r->grant.nonce &&
        Wire::Get(r->frame + 8, 8) == r->grant.remote &&
        r->flow.Negotiate(LimitBytes("dstore_px_window_kb"), LimitBytes("dstore_px_frame_kb"),
            Wire::Get(r->frame + 16, 4), Wire::Get(r->frame + 20, 4)),
        "shuffle READY confirmation");
    stats->windowBytes = r->flow.Window();
    stats->frameBytes = r->flow.FrameLimit();
    ReportBarrier(r, "READY");

    /* Enable 0x83 reception before START hits the wire so Participant's first
     * extended frame can never race ahead of local enablement. */
    PxCommEnableExtExchange(&r->comm, stats->frameBytes);
    ReportBarrier(r, "START");
    Wire::Put(r->frame, r->grant.nonce, 8);
    Wire::Put(r->frame + 8, stats->windowBytes, 4);
    Wire::Put(r->frame + 12, stats->frameBytes, 4);
    PxCommSend(&r->comm, Wire::START, r->frame, 16);

    RunShuffleExchange(r, true, map, router);
    const Exchange::Stats xstats = r->shuffle->pump.GetStats();
    const uint64 remoteScannedEos = r->shuffle->pump.Ledger().TotalRemoteScanned();
    stats->shuffled = true;
    stats->xchgTargets = static_cast<uint32>(2 * lanes);
    stats->xchgSentBatches = xstats.sentBatches;
    stats->xchgSentBytes = xstats.sentBytes;
    stats->xchgRecvBatches = xstats.recvBatches;
    stats->xchgRecvBytes = xstats.recvBytes;
    stats->xchgMaxTargetRows = r->shuffle->tables.MaxTargetRows();
    const uint32 localEosDone = r->shuffle->pump.Ledger().CompletedCells();
    const uint32 localEosTotal = r->shuffle->pump.Ledger().TotalCells();
    const uint32 peerLocalCells = static_cast<uint32>(lanes * lanes);
    stats->xchgEosDone = localEosDone;
    stats->xchgEosTotal = localEosTotal + peerLocalCells;

    r->stage = 3;
    uint32 totalGroups = 0;
    uint64 totalMatched = 0;
    GatherShuffle(r, r->shuffle, router, &totalGroups, &totalMatched);
    r->shuffleCount = totalGroups;
    DestroyShuffleState(r->shuffle);

    r->stage = 4;
    Signal(r, Wire::CLOSE_REQUEST);
    uint32 closedBytes = Receive(r, Wire::CLOSED);
    Require(Wire::ValidClosed(r->frame, closedBytes, r->grant.nonce, 0), "shuffle close receipt");
    uint64 remote = Wire::Get(r->frame + 9, 8);
    Require(Local::ScanComplete(r->grant, r->scanned, remote) &&
        remote == remoteScannedEos &&
        DstorePxCheckCounts(r->plan, r->grant.upperRows, totalMatched, totalGroups),
        "PX shuffle scan coverage");
    stats->xchgEosDone = localEosDone + peerLocalCells;
    ReportCredit(r);
    EndLane(r->sockets->owner, Local::FINISH);

    stats->localRows = r->scanned;
    stats->remoteRows = remote;
    stats->generation = r->grant.root.generation;
    stats->planBytes = planBytes;
    stats->batches = r->flow.batches;
    stats->dataBytes = r->flow.bytes;
    stats->hit = false;
    ereport(DEBUG1, (errmsg("DStore PX shuffle exec=%lu G=%lu lanes=2x%d local=%lu remote=%lu groups=%u "
        "xchg_sent=%lu/%luB xchg_recv=%lu/%luB eos=%u/%u",
        execution, r->grant.root.generation, lanes, r->scanned, remote, totalGroups,
        stats->xchgSentBatches, stats->xchgSentBytes, stats->xchgRecvBatches, stats->xchgRecvBytes,
        stats->xchgEosDone, stats->xchgEosTotal)));
}
} // namespace

/* The postmaster worker owns the connection and the read-only transaction. */
void PxExecuteRemoteFragment(PxComm* conn, uint64 execution)
{
    Run* r = NewRun();
    MemoryContext saved = CurrentMemoryContext;
    r->comm = *conn;
    PG_TRY();
    {
        r->sockets = DstorePxLocal::BeginSockets();
        Remote(r, execution);
        DstorePxLocal::EndSockets(r->sockets);
    }
    PG_CATCH();
    {
        AbortRun(r, false, execution, saved);
    }
    PG_END_TRY();
}

static void BeginPxAgg(DstorePxAggState* s)
{
    PlanState* ps = &s->agg.ss.ps;
    PlannedStmt* stmt = ps->state->es_plannedstmt;
    const DstorePxChoice choice = DstorePxChoose(stmt);
    int lanes = choice.dop;
    s->localOnly = choice.mode == DSTORE_PX_SMP;
    Relation rel = DstorePxScanRelation(&s->agg);
    if (!rel)
        return;
    DstorePxPlan plan{};
    if (lanes <= 0 || DstorePxBuildPlan(stmt, ps->state->es_param_list_info, rel, &plan) != DstorePxResult::OK)
        return;
    const uint32 minGroups = ShuffleMinGroups();
    const Agg* aggPlan = (const Agg*)ps->plan;
    const bool useShuffle = ExtModeEnabled() && !s->localOnly && plan.groupAttr != 0 &&
        (minGroups == 0 || (aggPlan && aggPlan->numGroups >= static_cast<long>(minGroups)));
    uint64 execution = PxCommNextExecId();
    Require(execution != 0, "execution id");
    MemoryContext old = MemoryContextSwitchTo(ps->state->es_query_cxt);
    Run* r = NewRun();
    r->stmt = stmt;
    r->plan = plan;
    r->relid = RelationGetRelid(rel);
    PG_TRY();
    {
        if (s->localOnly || PxCommAdmit(&r->comm, execution)) {
            r->sockets = DstorePxLocal::BeginSockets();
            if (useShuffle)
                CoordinateShuffle(r, execution, lanes, s);
            else
                Coordinate(r, execution, lanes, s);
        } else {
            s->drained = true;
        }
        Cleanup(r);
    }
    PG_CATCH();
    {
        AbortRun(r, true, execution, ps->state->es_query_cxt);
    }
    PG_END_TRY();
    if (s->drained) {
        MemoryContextSwitchTo(old);
        return;
    }
    if (s->shuffled) {
        Require(SortShuffleOutput(r->output, r->shuffleCount, (Agg*)ps->plan), "shuffle group ordering");
        s->rows = r->output;
        s->count = r->shuffleCount;
    } else {
        Require(r->groups.Finish((Agg*)ps->plan), "group ordering");
        s->rows = r->output;
        s->count = r->groups.Size();
    }
    MemoryContextSwitchTo(old);
}

bool DstorePxNext(DstorePxAggState* s, TupleTableSlot** slot)
{
    if (!s->evaluated) {
        s->evaluated = true;
        BeginPxAgg(s);
    }
    if (!s->rows)
        return false;
    *slot = nullptr;
    for (;;) {
        CHECK_FOR_INTERRUPTS();
        const DstorePxPartial* row = s->NextPartial();
        if (!row)
            break;
        *slot = DstorePxProject(&s->agg, *row);
        if (*slot)
            break;
    }
    return true;
}
#endif
