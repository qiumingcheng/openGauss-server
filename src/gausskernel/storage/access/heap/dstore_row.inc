/* Native SQL row access. Share the SQL tuple ABI, never acquire a heap page.
 * This entry is also used by callers that bypass tableam (native lake, COPY).
 * The SQL relation's relfilenode is a generation ID, not a data file.
 */
#include "../../../../../integration/dstore/row_protocol.h"
#include <sys/socket.h>
#include <sys/un.h>

namespace OgDstore {
static inline bool rowTable(Relation rel)
{
    return rel->rd_node.spcNode == ROW_SPACE && rel->rd_rel->relkind == RELKIND_RELATION;
}

struct RowState {
    int fd;
    int depth;
    bool dirty;
    bool failed;
    bool registered;
    uint64 epqTid;
    HeapTuple epqTuple;
    bool fresh;
    CommandId boundCid;
};
/* Only this gaussdb can use its worker. Concurrent writers finish under the
 * worker's decision mutex. Publish the SQL decision before releasing it.
 * A restart also discards every live SQL snapshot. */
static TransactionId latestRowCommit = InvalidTransactionId;
static THR_LOCAL RowState state = {-1, 0, false, false, false, 0, NULL, false, InvalidCommandId};

static void resetRow()
{
    if (state.fd >= 0)
        close(state.fd);
    state.fd = -1;
    state.boundCid = InvalidCommandId;
    state.depth = 0;
    state.epqTid = 0;
    state.epqTuple = NULL;
    state.fresh = false;
    state.dirty = state.failed = false;
}

static bool rowIO(void *ptr, Size n, bool output)
{
    char *p = (char *)ptr;
    while (n > 0) {
        ssize_t done = output ? send(state.fd, p, n, MSG_NOSIGNAL) : recv(state.fd, p, n, 0);
        if (done < 0 && errno == EINTR)
            continue;
        if (done <= 0) {
            state.failed = true;
            return false;
        }
        p += done;
        n -= done;
    }
    return true;
}

static void rowCheck(bool ok)
{
    if (!ok) {
        state.failed = true;
        ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("lost DStore row transaction")));
    }
}

static bool rowControl(RowOp op, int level = 0, uint64 xid = 0)
{
    RowCommand q = {xid, op, 0, 0, 0, 0, (uint32)level};
    RowReply r;
    return !state.failed && rowIO(&q, sizeof(q), true) && rowIO(&r, sizeof(r), false) &&
           r.code == 0 && r.bytes == 0;
}

static void rowFinish(XactEvent event, void *)
{
    if (event == XACT_EVENT_ABORT) {
        if (state.fd >= 0)
            (void)rowControl(ABORT_TX);
        resetRow();
    } else if (event == XACT_EVENT_PRE_PREPARE && state.fd >= 0) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DStore row transactions cannot be prepared")));
    }
}

/* PRE_COMMIT callbacks may themselves write Delta. Seal the transcript only
 * after all callbacks. The openGauss commit record is the durable decision. */
void stageRows()
{
    if (!state.registered)
        return;
    rowCheck(!state.failed);
    if (state.fd < 0)
        return;
    if (!state.dirty) {
        rowCheck(rowControl(COMMIT_TX));
        resetRow();
        return;
    }
    ForceSyncCommit();
    rowCheck(rowControl(STAGE, 0, GetTopTransactionId()));
}

void finishRows()
{
    if (state.fd >= 0) {
        __atomic_store_n(&latestRowCommit, GetTopTransactionIdIfAny(), __ATOMIC_RELEASE);
        bool ok = rowControl(COMMIT_TX);
        resetRow();
        if (!ok)
            ereport(WARNING, (errmsg("DStore commit acknowledgment lost, recovery required on next access")));
    }
}

static void rowSubFinish(SubXactEvent event, SubTransactionId, SubTransactionId, void *)
{
    if (event == SUBXACT_EVENT_ABORT_SUB) {
        state.fresh = false;
        state.epqTid = 0;
        state.epqTuple = NULL;
    }
    if (state.fd < 0 || state.failed || state.depth < 2 || state.depth != GetCurrentTransactionNestLevel())
        return;
    if (event == SUBXACT_EVENT_COMMIT_SUB || event == SUBXACT_EVENT_ABORT_SUB) {
        if (!rowControl(event == SUBXACT_EVENT_ABORT_SUB ? ROLLBACK_TO : RELEASE_SAVE, state.depth))
            state.failed = true;
        --state.depth;
    }
}

static void rowConnect()
{
    rowCheck(!state.failed);
    if (state.fd < 0) {
        if (ENABLE_THREAD_POOL || RecoveryInProgress() || IsolationIsSerializable())
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported DStore row session")));
        if (!state.registered) {
            RegisterXactCallback(rowFinish, NULL);
            RegisterSubXactCallback(rowSubFinish, NULL);
            state.registered = true;
        }
        sockaddr_un addr = {};
        addr.sun_family = AF_UNIX;
        int rc = snprintf_s(addr.sun_path, sizeof(addr.sun_path), sizeof(addr.sun_path)-1,
                            "%s/%s", t_thrd.proc_cxt.DataDir, SOCKET_NAME);
        securec_check_ss(rc, "", "");
        struct ucred peer = {};
        socklen_t len = sizeof(peer);
        timeval timeout = {60, 0};
        state.fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        Request hello = {GetSystemIdentifier(), ROW_MAGIC, (Operation)OPEN, {}, IsolationUsesXactSnapshot() ? 2U : 1U};
        RowReply response;
        rowCheck(state.fd >= 0 &&
            setsockopt(state.fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
            setsockopt(state.fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0 &&
            connect(state.fd, (sockaddr *)&addr, sizeof(addr)) == 0 &&
            getsockopt(state.fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) == 0 && peer.uid == geteuid() &&
            rowIO(&hello, sizeof(hello), true) && rowIO(&response, sizeof(response), false) && response.code == 0);
        if (response.tid) {
            TransactionId prior = response.tid;
            if (TransactionIdIsInProgress(prior)) {
                state.failed = true;
                ereport(ERROR, (errcode(ERRCODE_OBJECT_IN_USE), errmsg("DStore commit is still in progress")));
            }
            rowCheck(rowControl(TransactionIdDidCommit(prior) ? RECOVER_COMMIT : RECOVER_ABORT, 0, prior));
        }
        state.depth = 1;
    }
    while (state.depth < GetCurrentTransactionNestLevel()) {
        ++state.depth;
        rowCheck(rowControl(SAVE, state.depth));
    }

    // Pin the engine snapshot before checking the SQL snapshot. If a mixed
    // writer committed between the two snapshots, retry rather than expose a
    // newer row (or miss a deleted row). Repeated reads keep the first pin.
    CommandId cid = GetCurrentCommandId(true);
    if (state.boundCid == InvalidCommandId || (!IsolationUsesXactSnapshot() && state.boundCid != cid)) {
        RowCommand bind = {0, OPEN, 0, 0, cid, 0, 0};
        RowReply reply;
        rowCheck(rowIO(&bind, sizeof(bind), true) && rowIO(&reply, sizeof(reply), false) &&
                 !reply.tid && !reply.code && !reply.bytes);
        TransactionId last = __atomic_load_n(&latestRowCommit, __ATOMIC_ACQUIRE);
        if (TransactionIdIsValid(last) && !state.fresh && ActiveSnapshotSet()) {
            Snapshot snapshot = GetActiveSnapshot();
            if (snapshot->satisfies == SNAPSHOT_MVCC &&
                !CommittedXidVisibleInSnapshot(last, snapshot, InvalidBuffer))
                ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                                errmsg("DStore and SQL snapshots crossed a commit, retry transaction")));
        }
        state.boundCid = cid;
    }
}

static void rowSetTid(ItemPointer item, uint64 raw)
{
    uint32 file = raw & 65535;
    uint32 block = (raw >> 16) & 0xffffffff;
    uint16 offset = raw >> 48;
    if (!offset || file >= 16384 || block >= (1U << 18))
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("DStore TID exceeds local range")));
    ItemPointerSet(item, (file << 18) | block, offset);
}

static uint64 rowGetTid(ItemPointer item)
{
    uint32 block = ItemPointerGetBlockNumber(item);
    return ((uint64)ItemPointerGetOffsetNumber(item) << 48) |
           ((uint64)(block & 0x3ffff) << 16) | (block >> 18);
}

void rowFresh(bool fresh)
{
    state.fresh = fresh;
}

static void rowRequest(Relation rel, RowOp op, ItemPointer item, HeapTuple tuple, uint32 param = 0)
{
    if (tuple && (tuple->t_len > MAX_ROW || HeapTupleHasExternal(tuple)))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("DStore row requires an inline tuple of at most %u bytes", MAX_ROW)));
    rowConnect();
    RowCommand q = {item ? rowGetTid(item) : 0, op, rel->rd_node.dbNode, rel->rd_node.relNode,
                    GetCurrentCommandId(true), tuple ? tuple->t_len : 0, param};
    // Carry the SQL writer identity alongside the DStore MVCC version.
    // This is needed when GV compares its original and latest snapshots.
    if (state.fresh)
        q.param |= 0x80000000U;
    char *payload = NULL;
    if (tuple) {
        TransactionId writer = GetTopTransactionId();
        payload = (char *)palloc(q.bytes);
        errno_t rc = memcpy_s(payload, q.bytes, tuple->t_data, q.bytes);
        securec_check(rc, "", "");
        rc = memcpy_s(payload, q.bytes, &writer, sizeof(writer));
        securec_check(rc, "", "");
        ((HeapTupleHeader)payload)->t_choice.t_heap.t_field3.t_cid = ROW_MAGIC;
    }
    rowCheck(rowIO(&q, sizeof(q), true) && (!tuple || rowIO(payload, q.bytes, true)));
    if (payload)
        pfree(payload);
}

static HeapTuple rowReceive(Relation rel)
{
    RowReply r;
    rowCheck(rowIO(&r, sizeof(r), false) && !r.code && r.bytes <= MAX_ROW);
    if (!r.bytes)
        return NULL;
    rowCheck(r.bytes >= SizeofHeapTupleHeader);
    HeapTuple t = (HeapTuple)palloc0(HEAPTUPLESIZE + r.bytes);
    t->t_data = (HeapTupleHeader)((char *)t + HEAPTUPLESIZE);
    t->t_len = r.bytes;
    t->tupTableType = HEAP_TUPLE;
    rowCheck(rowIO(t->t_data, r.bytes, false) && t->t_data->t_hoff <= r.bytes &&
             HeapTupleHeaderGetNatts(t->t_data, RelationGetDescr(rel)) <= (uint32)RelationGetDescr(rel)->natts);
    t->t_tableOid = RelationGetRelid(rel);
    t->t_bucketId = RelationGetBktid(rel);
    rowSetTid(&t->t_self, r.tid);
    t->t_data->t_ctid = t->t_self;
    t->t_data->t_infomask &= ~HEAP_XACT_MASK;
    t->t_data->t_infomask |= HEAP_XMIN_COMMITTED | HEAP_XMAX_INVALID;
    TransactionId writer = FrozenTransactionId;
    if (HeapTupleHeaderGetRawCommandId(t->t_data) == ROW_MAGIC) {
        errno_t rc = memcpy_s(&writer, sizeof(writer), t->t_data, sizeof(writer));
        securec_check(rc, "", "");
        t->t_xid_base = writer - FirstNormalTransactionId;
    }
    HeapTupleSetXmin(t, writer);
    HeapTupleSetXmax(t, InvalidTransactionId);
    HeapTupleHeaderSetCmin(t->t_data, 0);
    return t;
}

static bool rowFetch(Relation rel, HeapTuple target)
{
    rowRequest(rel, FETCH, &target->t_self, NULL);
    HeapTuple result = rowReceive(rel);
    if (!result)
        return false;
    rowCheck(rowReceive(rel) == NULL);
    *target = *result;
    return true;
}

#include "dstore_index.inc"

static TM_Result rowModify(Relation rel, RowOp op, ItemPointer item, HeapTuple tup, TM_FailureData *failure = NULL, bool noWait = false)
{
    bool epq = item && rowGetTid(item) == state.epqTid;
    HeapTupleData prior = {};
    HeapTuple old = NULL;
    if (item && op != LOCK_ROW && rel->rd_rel->relhasindex) {
        if (epq)
            old = state.epqTuple;
        else {
            prior.t_self = *item;
            if (!rowFetch(rel, &prior))
                ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE), errmsg("missing DStore index source")));
            old = &prior;
        }
    }
    state.epqTid = 0;
    state.epqTuple = NULL;
    if (epq)
        state.fresh = true;
    rowRequest(rel, op, item, tup, op == LOCK_ROW ? (uint32)noWait : (uint32)epq);
    if (epq)
        state.fresh = false;
    RowReply r;
    rowCheck(rowIO(&r, sizeof(r), false) && !r.bytes);
    if (r.code != 0) {
        if (failure && (r.code == 3 || r.code == 4)) {
            failure->ctid = *item;
            failure->xmax = InvalidTransactionId;
            failure->cmax = InvalidCommandId;
            return r.code == 3 ? TM_Updated : TM_Deleted;
        }
        if (noWait)
            ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE), errmsg("DStore row lock unavailable")));
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                errmsg("DStore row conflict (reason %d)", r.code)));
    }
    if (op != LOCK_ROW)
        state.dirty = true;
    if (tup) {
        rowSetTid(&tup->t_self, r.tid);
        tup->t_tableOid = RelationGetRelid(rel);
        tup->t_data->t_ctid = tup->t_self;
    }
    if (op != LOCK_ROW && rel->rd_rel->relhasindex)
        rowIndexes(rel, old, tup);
    if (epq && old)
        heap_freetuple(old);
    return TM_Ok;
}

static void rowRemember(HeapTuple t)
{
    MemoryContext save = MemoryContextSwitchTo(u_sess->top_transaction_mem_cxt);
    state.epqTid = rowGetTid(&t->t_self);
    if (state.epqTuple)
        heap_freetuple(state.epqTuple);
    state.epqTuple = heap_copytuple(t);
    MemoryContextSwitchTo(save);
}

HeapTuple rowNewest(Relation rel, ItemPointer tid)
{
    rowRequest(rel, NEWEST, tid, NULL);
    HeapTuple t = rowReceive(rel);
    if (t)
        rowRemember(t);
    return t;
}

struct RowScan {
    MemoryContext memory;
    List *tuples;
    ListCell *next;
    bool started;
};

static RowScan *rowScan(TableScanDesc desc)
{
    return (RowScan *)((HeapScanDesc)desc + 1);
}

static HeapTuple rowNext(TableScanDesc desc, ScanDirection direction)
{
    RowScan *scan = rowScan(desc);
    if (!ScanDirectionIsForward(direction))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DStore row scan requires forward direction")));
    if (!scan->started) {
        MemoryContext old = MemoryContextSwitchTo(scan->memory);
        rowRequest(desc->rs_rd, SCAN, NULL, NULL);
        HeapTuple t;
        while ((t = rowReceive(desc->rs_rd)) != NULL)
            scan->tuples = lappend(scan->tuples, t);
        scan->next = list_head(scan->tuples);
        scan->started = true;
        MemoryContextSwitchTo(old);
    }
    while (scan->next != NULL) {
        HeapTuple t = (HeapTuple)lfirst(scan->next);
        scan->next = lnext(scan->next);
        bool valid = true;
        if (desc->rs_nkeys) {
            HeapKeyTest(t, ((HeapScanDesc)desc)->rs_tupdesc, desc->rs_nkeys, desc->rs_key, valid);
        }
        if (valid) {
            ((HeapScanDesc)desc)->rs_ctup = *t;
            return t;
        }
    }
    return NULL;
}
}
