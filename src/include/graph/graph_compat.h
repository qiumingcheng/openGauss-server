/*-------------------------------------------------------------------------
 *
 * graph_compat.h
 *    PG19 -> openGauss (C++11 + multi-thread + Ustore/UBTree RCR & PCR)
 *    compatibility helpers for the native graph B-tree / UBTree multi-hop
 *    engine.
 *
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_COMPAT_H
#define GRAPH_COMPAT_H

#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/tuptoaster.h"
#include "access/ubtree.h"
#include "access/ubtreepcr.h"
#include "access/ustore/knl_uheap.h"
#include "access/ustore/knl_uscan.h"
#include "access/ustore/knl_utuple.h"
#include "access/visibilitymap.h"
#include "catalog/index.h"
#include "catalog/pg_am.h"
#include "catalog/pg_opfamily.h"
#include "catalog/pg_type.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "executor/tuptable.h"
#include "knl/knl_session.h"
#include "nodes/pg_list.h"
#include "portability/instr_time.h"
#include "storage/buf/bufmgr.h"
#include "storage/predicate.h"
#include "storage/shmem.h"
#include "utils/array.h"
#include "utils/hashfn.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

/* Typed allocation macros matching PG16+ style in C++ */
#ifndef palloc_object
#define palloc_object(type) ((type *) palloc(sizeof(type)))
#endif
#ifndef palloc0_object
#define palloc0_object(type) ((type *) palloc0(sizeof(type)))
#endif
#ifndef palloc_array
#define palloc_array(type, count) ((type *) palloc(sizeof(type) * (size_t) (count)))
#endif
#ifndef palloc0_array
#define palloc0_array(type, count) ((type *) palloc0(sizeof(type) * (size_t) (count)))
#endif
#ifndef repalloc_array
#define repalloc_array(ptr, type, count) ((type *) repalloc((ptr), sizeof(type) * (size_t) (count)))
#endif

/* PG17+ typed foreach macros implemented via C++11 range-for (supports break/continue cleanly) */
template <typename T>
struct GraphPtrListRange {
    const List *lst;
    struct Iter {
        ListCell *lc;
        bool operator!=(const Iter &o) const { return lc != o.lc; }
        void operator++() { lc = lnext(lc); }
        T *operator*() const { return (T *) lfirst(lc); }
    };
    Iter begin() const { return Iter{ list_head(lst) }; }
    Iter end() const { return Iter{ NULL }; }
};

struct GraphOidListRange {
    const List *lst;
    struct Iter {
        ListCell *lc;
        bool operator!=(const Iter &o) const { return lc != o.lc; }
        void operator++() { lc = lnext(lc); }
        Oid operator*() const { return lfirst_oid(lc); }
    };
    Iter begin() const { return Iter{ list_head(lst) }; }
    Iter end() const { return Iter{ NULL }; }
};

struct GraphIntListRange {
    const List *lst;
    struct Iter {
        ListCell *lc;
        bool operator!=(const Iter &o) const { return lc != o.lc; }
        void operator++() { lc = lnext(lc); }
        int operator*() const { return lfirst_int(lc); }
    };
    Iter begin() const { return Iter{ list_head(lst) }; }
    Iter end() const { return Iter{ NULL }; }
};

#ifndef foreach_node
#define foreach_node(type, var, lst) for (type *var : GraphPtrListRange<type>{ (lst) })
#endif
#ifndef foreach_ptr
#define foreach_ptr(type, var, lst) for (type *var : GraphPtrListRange<type>{ (lst) })
#endif
#ifndef foreach_oid
#define foreach_oid(var, lst) for (Oid var : GraphOidListRange{ (lst) })
#endif
#ifndef foreach_int
#define foreach_int(var, lst) for (int var : GraphIntListRange{ (lst) })
#endif

#ifndef castNode
#define castNode(_type_, nodeptr) ((_type_ *) (nodeptr))
#endif
#ifndef linitial_node
#define linitial_node(_type_, l) castNode(_type_, linitial(l))
#endif
#ifndef lsecond_node
#define lsecond_node(_type_, l) castNode(_type_, lsecond(l))
#endif
#ifndef llast_node
#define llast_node(_type_, l) castNode(_type_, llast(l))
#endif
#ifndef list_nth_node
#define list_nth_node(_type_, l, n) castNode(_type_, list_nth((l), (n)))
#endif

#ifndef list_make5
#define list_make5(x1, x2, x3, x4, x5) lcons((x1), list_make4((x2), (x3), (x4), (x5)))
#endif

#ifndef GRAPH_COUNT_STAR_OID
#define GRAPH_COUNT_STAR_OID ((Oid) 2803)
#endif

static inline List *
graph_init_qual(List *exprs, PlanState *parent)
{
    if (exprs == NIL) {
        return NIL;
    }
    if (parent->state->es_is_flt_frame) {
        return (List *) ExecInitQualByFlatten(exprs, parent);
    }
    return (List *) ExecInitExprByRecursion((Expr *) exprs, parent);
}

#ifndef PG_INT64_MAX
#define PG_INT64_MAX INT64CONST(0x7FFFFFFFFFFFFFFF)
#endif
#ifndef PG_UINT64_MAX
#define PG_UINT64_MAX UINT64CONST(0xFFFFFFFFFFFFFFFF)
#endif
#ifndef PG_INT32_MIN
#define PG_INT32_MIN (-0x7FFFFFFF - 1)
#endif
#ifndef PG_INT32_MAX
#define PG_INT32_MAX (0x7FFFFFFF)
#endif
#ifndef PG_INT16_MIN
#define PG_INT16_MIN (-0x7FFF - 1)
#endif
#ifndef PG_INT16_MAX
#define PG_INT16_MAX (0x7FFF)
#endif
#ifndef TYPALIGN_DOUBLE
#define TYPALIGN_DOUBLE 'd'
#endif
#ifndef TYPALIGN_INT
#define TYPALIGN_INT 'i'
#endif
#ifndef TYPALIGN_SHORT
#define TYPALIGN_SHORT 's'
#endif

/* Per-session thread-safe GUC aliases */
#define GRAPH_ENABLE_BTREE (u_sess->attr.attr_sql.enable_graph_btree)
#define GRAPH_ENABLE_IDP (u_sess->attr.attr_sql.enable_graph_idp)
#define GRAPH_BTREE_MAX_CANDIDATES (u_sess->attr.attr_sql.graph_btree_max_candidates)
#define GRAPH_IDP_MAX_STATES (u_sess->attr.attr_sql.graph_idp_max_states)
#define GRAPH_WORK_MEM (u_sess->attr.attr_memory.work_mem)
#define GRAPH_PG_BUFFER_USAGE (*u_sess->instr_cxt.pg_buffer_usage)

/* Timing helper */
#ifndef INSTR_TIME_SET_CURRENT_FAST
#define INSTR_TIME_SET_CURRENT_FAST(t) INSTR_TIME_SET_CURRENT(t)
#endif

static inline void
graph_buffer_usage_accum_diff(BufferUsage *dst, const BufferUsage *add, const BufferUsage *sub)
{
    dst->shared_blks_hit += add->shared_blks_hit - sub->shared_blks_hit;
    dst->shared_blks_read += add->shared_blks_read - sub->shared_blks_read;
    dst->shared_blks_dirtied += add->shared_blks_dirtied - sub->shared_blks_dirtied;
    dst->shared_blks_written += add->shared_blks_written - sub->shared_blks_written;
    dst->local_blks_hit += add->local_blks_hit - sub->local_blks_hit;
    dst->local_blks_read += add->local_blks_read - sub->local_blks_read;
    dst->local_blks_dirtied += add->local_blks_dirtied - sub->local_blks_dirtied;
    dst->local_blks_written += add->local_blks_written - sub->local_blks_written;
    dst->temp_blks_read += add->temp_blks_read - sub->temp_blks_read;
    dst->temp_blks_written += add->temp_blks_written - sub->temp_blks_written;
    INSTR_TIME_ADD(dst->blk_read_time, add->blk_read_time);
    INSTR_TIME_SUBTRACT(dst->blk_read_time, sub->blk_read_time);
    INSTR_TIME_ADD(dst->blk_write_time, add->blk_write_time);
    INSTR_TIME_SUBTRACT(dst->blk_write_time, sub->blk_write_time);
}

#ifndef BufferUsageAccumDiff
#define BufferUsageAccumDiff(dst, add, sub) graph_buffer_usage_accum_diff((dst), (add), (sub))
#endif

static inline int64
graph_timestamp_diff_us(TimestampTz start_time, TimestampTz stop_time)
{
    long secs = 0;
    int microsecs = 0;
    if (start_time >= stop_time) {
        return 0;
    }
    TimestampDifference(start_time, stop_time, &secs, &microsecs);
    return (int64) secs * INT64CONST(1000000) + (int64) microsecs;
}

#ifndef TimestampDifferenceMicroseconds
#define TimestampDifferenceMicroseconds(a, b) graph_timestamp_diff_us((a), (b))
#endif

static inline List *
graph_list_delete_last(List *list)
{
    if (list == NIL) {
        return NIL;
    }
    return list_truncate(list, list_length(list) - 1);
}

static inline List *
list_copy_head(const List *list, int n)
{
    List *result = NIL;
    ListCell *lc;
    int i = 0;

    foreach (lc, list) {
        if (i++ >= n) {
            break;
        }
        result = lappend(result, lfirst(lc));
    }
    return result;
}

static inline bool
graph_rel_is_row_table(Relation rel);

static inline bool
graph_rel_is_row_table_oid(Oid relid)
{
    Relation rel;
    bool ok;

    if (!OidIsValid(relid)) {
        return false;
    }
    rel = heap_open(relid, AccessShareLock);
    ok = graph_rel_is_row_table(rel);
    heap_close(rel, NoLock);
    return ok;
}

#define graph_rel_cheapest_total_path(rel) \
    (((rel) != NULL && (rel)->cheapest_total_path != NIL) ? (Path *) linitial((rel)->cheapest_total_path) : NULL)

static inline Datum
graph_syscache_getattr_notnull(int cacheId, HeapTuple tup, AttrNumber attnum)
{
    bool isnull = false;
    Datum d = SysCacheGetAttr(cacheId, tup, attnum, &isnull);
    if (isnull) {
        elog(ERROR, "unexpected NULL attribute %d in syscache %d", (int) attnum, cacheId);
    }
    return d;
}

#ifndef table_open
#define table_open(relid, lockmode) heap_open((relid), (lockmode))
#endif
#ifndef table_close
#define table_close(rel, lockmode) heap_close((rel), (lockmode))
#endif

static inline Relation
graph_try_index_open(Oid relationId, LOCKMODE lockmode)
{
    Relation r = try_relation_open(relationId, lockmode);
    if (r == NULL) {
        return NULL;
    }
    if (r->rd_rel->relkind != RELKIND_INDEX && r->rd_rel->relkind != RELKIND_GLOBAL_INDEX) {
        relation_close(r, lockmode);
        return NULL;
    }
    return r;
}

#ifndef try_index_open
#define try_index_open(relid, lockmode) graph_try_index_open((relid), (lockmode))
#endif

static inline uint64
graph_shared_inval_counter(void)
{
    uint64 c = u_sess->inval_cxt.SIMCounter;
    if (t_thrd.lsc_cxt.lsc != NULL) {
        c += t_thrd.lsc_cxt.lsc->inval_cxt.SIMCounter;
    }
    return c;
}

#ifndef SharedInvalidMessageCounter
#define SharedInvalidMessageCounter (graph_shared_inval_counter())
#endif

#ifndef StaticAssertDecl
#define StaticAssertDecl(cond, msg) static_assert(cond, msg)
#endif

/* Bit utilities */
static inline int
graph_rightmost_one_pos64(uint64 word)
{
    Assert(word != 0);
    return __builtin_ctzll(word);
}

static inline int
graph_popcount64(uint64 word)
{
    return __builtin_popcountll(word);
}

static inline uint32
graph_prevpower2_32(uint32 num)
{
    Assert(num > 0);
    return ((uint32) 1U) << (31 - __builtin_clz(num));
}

#ifndef pg_rightmost_one_pos64
#define pg_rightmost_one_pos64(w) graph_rightmost_one_pos64(w)
#endif
#ifndef pg_popcount64
#define pg_popcount64(w) graph_popcount64(w)
#endif
#ifndef pg_prevpower2_32
#define pg_prevpower2_32(n) graph_prevpower2_32(n)
#endif

/* Lockless totalSpace accounting for private MemoryContexts (avoids PG_TRY/sigsetjmp in GetMemoryTotalSpace) */
static inline Size
graph_mcxt_mem_allocated(MemoryContext context, bool recurse)
{
    if (unlikely(context == NULL)) {
        return 0;
    }
    if (unlikely(MemoryContextIsShared(context))) {
        return GetMemoryTotalSpace(context, recurse);
    }
#ifndef ENABLE_MEMORY_CHECK
    Size total = ((AllocSet) context)->totalSpace;
#else
    Size total = ((AsanSet) context)->totalSpace;
#endif
    if (recurse) {
        for (MemoryContext child = context->firstchild; child != NULL; child = child->nextchild) {
            total += graph_mcxt_mem_allocated(child, true);
        }
    }
    return total;
}

#ifndef MemoryContextMemAllocated
#define MemoryContextMemAllocated(ctx, rec) graph_mcxt_mem_allocated((ctx), (rec))
#endif

/* Relation capability predicates for Ustore + Astore + UBTree (RCR & PCR) + BTree */
static inline bool
graph_rel_is_row_table(Relation rel)
{
    if (rel == NULL || rel->rd_rel == NULL) {
        return false;
    }
    if (rel->rd_rel->relkind != RELKIND_RELATION) {
        return false;
    }
    if (RelationIsColStore(rel)) {
        return false;
    }
    return RelationIsUstoreFormat(rel) || RelationIsAstoreFormat(rel);
}

static inline bool
graph_index_is_btree_family(Relation index)
{
    return index != NULL && index->rd_rel != NULL &&
           index->rd_rel->relkind == RELKIND_INDEX &&
           OID_IS_BTREE(index->rd_rel->relam);
}

static inline bool
graph_opfamily_is_integer_btree(Oid opfamily)
{
    return opfamily == INTEGER_BTREE_FAM_OID ||
           opfamily == INTEGER_UBTREE_FAM_OID;
}

static inline bool
graph_index_xmin_valid(Relation index)
{
    if (index == NULL || index->rd_index == NULL) {
        return false;
    }
    if (!index->rd_index->indcheckxmin) {
        return true;
    }
    TransactionId xmin = HeapTupleGetRawXmin(index->rd_indextuple);
    if (RelationIsUBTree(index) && TransactionIdIsCurrentTransactionId(xmin) &&
        !IsolationUsesXactSnapshot()) {
        return true;
    }
    if (TransactionIdIsValid(u_sess->utils_cxt.TransactionXmin) &&
        TransactionIdPrecedes(xmin, u_sess->utils_cxt.TransactionXmin)) {
        return true;
    }
    if (u_sess->utils_cxt.CurrentSnapshot != NULL) {
        CommitSeqNo csn = TransactionIdGetCommitSeqNo(xmin, false, true, false, NULL);
        if (COMMITSEQNO_IS_COMMITTED(csn) && csn < u_sess->utils_cxt.CurrentSnapshot->snapshotcsn) {
            return true;
        }
    }
    return false;
}

static inline bool
graph_rel_has_rls(Relation rel)
{
    if (rel == NULL) {
        return false;
    }
    if (rel->rd_rlsdesc != NULL) {
        return true;
    }
    if (rel->rd_options != NULL && ((StdRdOptions *) rel->rd_options)->enable_rowsecurity) {
        return true;
    }
    return false;
}

static inline int
graph_index_nkeyatts(Relation index)
{
    return IndexRelationGetNumberOfKeyAttributes(index);
}

/* Slot helpers supporting BOTH Ustore and Astore */
#ifndef slot_getattr
#define slot_getattr(slot, attnum, isnull) tableam_tslot_getattr((slot), (attnum), (isnull))
#endif
#ifndef slot_getallattrs
#define slot_getallattrs(slot) tableam_tslot_getallattrs((slot))
#endif

static inline TupleTableSlot *
graph_slot_create(Relation rel, List **tupleTable)
{
    TupleTableSlot *slot;

    if (tupleTable != NULL) {
        slot = ExecAllocTableSlot(tupleTable, rel->rd_tam_ops);
        ExecSetSlotDescriptor(slot, RelationGetDescr(rel));
    } else {
        slot = MakeSingleTupleTableSlot(RelationGetDescr(rel), false, rel->rd_tam_ops);
    }
    return slot;
}

static inline TupleTableSlot *
graph_virtual_slot_create(TupleDesc desc, List **tupleTable)
{
    TupleTableSlot *slot;

    if (tupleTable != NULL) {
        slot = ExecAllocTableSlot(tupleTable, TableAmHeap);
        ExecSetSlotDescriptor(slot, desc);
    } else {
        slot = MakeSingleTupleTableSlot(desc, false, TableAmHeap);
    }
    return slot;
}

static inline ItemPointerData
graph_slot_get_tid(const TupleTableSlot *slot)
{
    ItemPointerData invalid;
    ItemPointerSetInvalid(&invalid);

    if (slot == NULL || slot->tts_tuple == NULL) {
        return invalid;
    }
    if (slot->tts_tam_ops == TableAmUstore) {
        return ((UHeapTuple) slot->tts_tuple)->ctid;
    }
    return ((HeapTuple) slot->tts_tuple)->t_self;
}

/*
 * Standalone TID-based index-fetch state (replaces PG19 TableIndexFetchData).
 * Safe on BOTH Ustore (via UHeapSearchBuffer + pinned buffer + reusable data-page
 * tuple scratch; NEVER calls unsupported UHeapamScanIndexFetchBegin!) and Astore
 * (via heap_hot_search_buffer + pinned buffer).
 */
typedef struct GraphIndexFetchData {
    Relation        rel;
    bool            is_ustore;
    Buffer          buf;
    HeapTupleData   htup;
    UHeapTuple      uheap_buf; /* preallocated UHeapTuple + MaxHeapTupleSize scratch */
} GraphIndexFetchData;

static inline GraphIndexFetchData *
graph_index_fetch_begin(Relation rel)
{
    GraphIndexFetchData *fetch = palloc0_object(GraphIndexFetchData);
    fetch->rel = rel;
    fetch->is_ustore = RelationIsUstoreFormat(rel);
    fetch->buf = InvalidBuffer;
    if (fetch->is_ustore) {
        Size sz = MAXALIGN(UHeapTupleDataSize) + SizeofHeapTupleHeader + MaxHeapTupleSize;
        fetch->uheap_buf = (UHeapTuple) palloc(sz);
        fetch->uheap_buf->disk_tuple =
            (UHeapDiskTuple) ((char *) fetch->uheap_buf + MAXALIGN(UHeapTupleDataSize));
    }
    return fetch;
}

static inline void
graph_index_fetch_reset(GraphIndexFetchData *fetch)
{
    if (fetch != NULL && BufferIsValid(fetch->buf)) {
        ReleaseBuffer(fetch->buf);
        fetch->buf = InvalidBuffer;
    }
}

static inline void
graph_index_fetch_end(GraphIndexFetchData *fetch)
{
    if (fetch == NULL) {
        return;
    }
    graph_index_fetch_reset(fetch);
    if (fetch->uheap_buf != NULL) {
        pfree(fetch->uheap_buf);
        fetch->uheap_buf = NULL;
    }
    pfree(fetch);
}

static inline bool
graph_index_fetch_tuple(GraphIndexFetchData *fetch, ItemPointer tid, Snapshot snapshot,
                        TupleTableSlot *slot, bool *call_again, bool *all_dead)
{
    Relation rel = fetch->rel;

    if (fetch->is_ustore) {
        UHeapTuple visibleTuple = NULL;

        fetch->buf = ReleaseAndReadBuffer(fetch->buf, rel, ItemPointerGetBlockNumber(tid));
        if (RecoveryInProgress() && !BufferIsValid(fetch->buf)) {
            *call_again = false;
            return false;
        }
        LockBuffer(fetch->buf, BUFFER_LOCK_SHARE);
        visibleTuple = UHeapSearchBuffer(tid, rel, fetch->buf, snapshot, all_dead, fetch->uheap_buf, NULL);
        LockBuffer(fetch->buf, BUFFER_LOCK_UNLOCK);
        *call_again = false;
        if (visibleTuple == NULL) {
            return false;
        }
        ExecStoreTuple(visibleTuple, slot, InvalidBuffer, (visibleTuple != fetch->uheap_buf));
        return true;
    } else {
        bool first_call = !(*call_again);
        bool found;

        if (first_call) {
            fetch->buf = ReleaseAndReadBuffer(fetch->buf, rel, ItemPointerGetBlockNumber(tid));
        }
        LockBuffer(fetch->buf, BUFFER_LOCK_SHARE);
        found = heap_hot_search_buffer(tid, rel, fetch->buf, snapshot, &fetch->htup, NULL, all_dead, first_call);
        LockBuffer(fetch->buf, BUFFER_LOCK_UNLOCK);
        if (!found) {
            *call_again = false;
            return false;
        }
        ExecStoreTuple(&fetch->htup, slot, fetch->buf, false);
        *call_again = !IsMVCCSnapshot(snapshot);
        return true;
    }
}

/*
 * IndexScanDesc-based heap fetch (replaces PG19 index_fetch_heap).
 * Handles BOTH Ustore (IndexFetchUHeap + RCR RecheckIndexTuple) and Astore (IndexFetchTuple + ExecStoreTuple).
 */
static inline bool
graph_index_fetch_heap(IndexScanDesc scan, TupleTableSlot *slot)
{
    if (RelationIsUstoreFormat(scan->heapRelation)) {
        if (!IndexFetchUHeap(scan, slot, NULL)) {
            return false;
        }
        if (unlikely(scan->xs_recheck_itup)) {
            if (!RecheckIndexTuple(scan, slot)) {
                ExecClearTuple(slot);
                return false;
            }
        }
        return true;
    } else {
        HeapTuple tuple = (HeapTuple) IndexFetchTuple(scan, NULL);
        if (tuple == NULL) {
            return false;
        }
        ExecStoreTuple(tuple, slot, scan->xs_cbuf, false);
        return true;
    }
}

/*
 * Allocation-free IndexGetnextSlot replacement working on BOTH Ustore and Astore.
 */
static inline bool
graph_index_getnext_slot(IndexScanDesc scan, ScanDirection dir, TupleTableSlot *slot)
{
    ItemPointer tid;

    for (;;) {
        if (likely(!scan->xs_continue_hot)) {
            tid = index_getnext_tid(scan, dir);
            if (tid == NULL) {
                return false;
            }
        }
        if (graph_index_fetch_heap(scan, slot)) {
            return true;
        }
    }
}

static inline bool
graph_table_scan_getnextslot(TableScanDesc scan, ScanDirection dir, TupleTableSlot *slot)
{
    Tuple tuple = tableam_scan_getnexttuple(scan, dir);
    if (tuple == NULL) {
        ExecClearTuple(slot);
        return false;
    }
    if (RelationIsUstoreFormat(scan->rs_rd)) {
        slot->tts_tam_ops = TableAmUstore;
        UHeapSlotStoreUHeapTuple((UHeapTuple) tuple, slot, false, false);
    } else {
        slot->tts_tam_ops = TableAmHeap;
        heap_slot_store_heap_tuple((HeapTuple) tuple, slot, scan->rs_cbuf, false, false);
    }
    return true;
}

/*
 * Index-only visibility test:
 * - On Ustore + UBTree (RCR & PCR): MVCC visibility is ALREADY enforced at the
 *   UBTree leaf page during index_getnext_tid(). Only when scan->xs_recheck_itup
 *   is true (RCR uncommitted self-update CID) must we fall back to heap fetch +
 *   RecheckIndexTuple (caller falls through to graph_index_fetch_heap).
 *   ZERO Visibility Map checks!
 * - On Astore + BTree: falls back to standard visibilitymap_test().
 */
static inline bool
graph_index_tuple_visible_index_only(IndexScanDesc scan, BlockNumber blk, Buffer *vmbuffer)
{
    if (RelationIsUstoreFormat(scan->heapRelation)) {
        return !scan->xs_recheck_itup;
    }
    return visibilitymap_test(scan->heapRelation, blk, vmbuffer);
}

/*
 * P6 UBTree/BTree hot-path batch hooks (wired to no-op/0 in P3-P5 for clean
 * correctness verification on stock UBTree; implemented natively in ubtree/
 * and ubtreepcr/ in P6!).
 */
extern void graph_bt_seek_hint(IndexScanDesc scan);
extern void graph_bt_batch_opts(IndexScanDesc scan, bool routes, bool int8_cmp);
extern int graph_bt_next_block(IndexScanDesc scan, BlockNumber blk, IndexTuple *items, int max_items);

/* Explain helpers matching PG19 signatures */
static inline void
graph_explain_property_bool(const char *qlabel, bool value, ExplainState *es)
{
    ExplainPropertyText(qlabel, value ? "true" : "false", es);
}

static inline void
graph_explain_property_int64(const char *qlabel, const char *unit, int64 value, ExplainState *es)
{
    (void) unit;
    ExplainPropertyLong(qlabel, (long) value, es);
}

static inline void
graph_explain_property_uint64(const char *qlabel, const char *unit, uint64 value, ExplainState *es)
{
    (void) unit;
    ExplainPropertyLong(qlabel, (long) value, es);
}

/* Safe typed array construction (openGauss construct_array_builtin only handles CSTRINGOID!) */
static inline ArrayType *
graph_construct_int8_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, INT8OID, sizeof(int64), FLOAT8PASSBYVAL, 'd');
}

static inline ArrayType *
graph_construct_int2_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, INT2OID, sizeof(int16), true, 's');
}

static inline ArrayType *
graph_construct_oid_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, OIDOID, sizeof(Oid), true, 'i');
}

static inline ArrayType *
graph_construct_text_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, TEXTOID, -1, false, 'i');
}

static inline void
graph_deconstruct_int2_array(ArrayType *arr, Datum **elemsp, int *nelemsp)
{
    bool *nulls = NULL;
    deconstruct_array(arr, INT2OID, sizeof(int16), true, 's', elemsp, &nulls, nelemsp);
    if (nulls != NULL) {
        pfree(nulls);
    }
}

static inline void
graph_deconstruct_oid_array(ArrayType *arr, Datum **elemsp, int *nelemsp)
{
    bool *nulls = NULL;
    deconstruct_array(arr, OIDOID, sizeof(Oid), true, 'i', elemsp, &nulls, nelemsp);
    if (nulls != NULL) {
        pfree(nulls);
    }
}

static inline void
graph_deconstruct_int8_array(ArrayType *arr, Datum **elemsp, bool **nullsp, int *nelemsp)
{
    deconstruct_array(arr, INT8OID, sizeof(int64), FLOAT8PASSBYVAL, 'd', elemsp, nullsp, nelemsp);
}

static inline void
graph_deconstruct_text_array(ArrayType *arr, Datum **elemsp, bool **nullsp, int *nelemsp)
{
    deconstruct_array(arr, TEXTOID, -1, false, 'i', elemsp, nullsp, nelemsp);
}

/* openGauss Jsonb lookup wrapper (PG19 getKeyJsonValueFromContainer equivalent) */
static inline JsonbValue *
graph_jsonb_get_key(JsonbSuperHeader sheader, const char *keyval, int keylen, JsonbValue *res)
{
    JsonbValue kval;
    JsonbValue *found;

    kval.type = jbvString;
    kval.string.val = (char *) keyval;
    kval.string.len = keylen;

    found = findJsonbValueFromSuperHeader(sheader, JB_FOBJECT, NULL, &kval);
    if (found == NULL) {
        return NULL;
    }
    if (res != NULL) {
        *res = *found;
        pfree(found);
        return res;
    }
    return found;
}

#endif /* GRAPH_COMPAT_H */
