/* -------------------------------------------------------------------------
 *
 * ubtsearch.cpp
 *	  Search code for openGauss btrees.
 *
 *
 * Portions Copyright (c) 2020 Huawei Technologies Co.,Ltd.
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/gausskernel/storage/access/ubtree/ubtsearch.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/nbtree.h"
#include "access/ubtree.h"
#include "access/ubtreepcr.h"
#include "access/relscan.h"
#include "access/ustore/knl_uverify.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/predicate.h"
#include "storage/procarray.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"
#include "gstrace/gstrace_infra.h"
#include "gstrace/access_gstrace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "utils/fmgroids.h"
#include "utils/snapmgr.h"
#include "access/xact.h"
#include "ubtwrite.h"

static bool UBTreeEndPoint(IndexScanDesc scan, ScanDirection dir);
static void UBTreeSaveItem(BTScanOpaque so, int itemIndex, OffsetNumber offnum, const IndexTuple itup,
    Oid partOid, bool wantItup, bool needRecheck);
static bool UBTreeStepPage(IndexScanDesc scan, ScanDirection dir);
static OffsetNumber ubt_binsrch_hint(Relation rel, BTScanInsert key, Buffer buf, BTGraphSeekHints *hints);
static void ubt_graph_routes(IndexScanDesc scan, BTScanInsert key, Buffer buf, OffsetNumber off);
static BTStack UBTreeSearchHint(Relation rel, BTScanInsert key, Buffer *bufP, int access, bool needStack,
    BTGraphSeekHints *hints, IndexScanDesc graphscan, BlockNumber parallel_end);

static Buffer ubt_seek_leaf_int8_l1(Relation rel, BTScanInsert key, BTGraphL1Cache *dir,
    int64 target, BlockNumber nblocks);
static void ubt_populate_l1_cache(Relation rel, Page page, BlockNumber blkno, BTGraphL1Cache *dir);

/* Non-NULL first int8 key attribute layout after graph admission. */
static inline int32 ubt_compare_int8_tuple(int64 value, IndexTuple itup)
{
    int64 attribute;

    Assert(!IndexTupleHasNulls(itup));
    memcpy(&attribute, (char *)itup + MAXALIGN(sizeof(IndexTupleData)), sizeof(attribute));
    return value > attribute ? 1 : (value < attribute ? -1 : 0);
}

/*
 * Fast inline 3-way compare for single-column ascending INT8 insertion keys.
 * Falls back to full UBTreeCompare on equal keys (so truncated-pivot / heapTID
 * tie-breakers remain 100% exact) or on NULL/truncated tuples.
 */
static inline int32 ubt_compare_int8_key(Relation rel, BTScanInsert key, Page page, OffsetNumber offnum)
{
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    if (!P_ISLEAF(opaque) && offnum == P_FIRSTDATAKEY(opaque)) {
        return 1;
    }
    IndexTuple itup = (IndexTuple)PageGetItem(page, PageGetItemId(page, offnum));
    if (likely(!IndexTupleHasNulls(itup) && UBTreeTupleGetNAtts(itup, rel) >= 1)) {
        int64 value = DatumGetInt64(key->scankeys[0].sk_argument);
        int32 cmp = ubt_compare_int8_tuple(value, itup);
        if (likely(cmp != 0)) {
            return cmp;
        }
    }
    return UBTreeCompare(rel, key, page, offnum, InvalidBuffer);
}

static inline void ubt_save_item_fast(BTScanOpaque so, int itemIndex, OffsetNumber offnum,
    const IndexTuple itup, Oid partOid, bool wantItup)
{
    BTScanPosItem *currItem = &so->currPos.items[itemIndex];
    currItem->heapTid = itup->t_tid;
    currItem->indexOffset = offnum;
    currItem->partitionOid = partOid;
    currItem->needRecheck = false;
    if (wantItup) {
        Size itupsz = IndexTupleSize(itup);
        currItem->tupleOffset = (uint16)so->currPos.nextTupleOffset;
        memcpy(so->currTuples + so->currPos.nextTupleOffset, itup, itupsz);
        so->currPos.nextTupleOffset += MAXALIGN(itupsz);
    } else {
        currItem->tupleOffset = INVALID_TUPLE_OFFSET;
    }
}

static inline void ubt_ensure_curr_tuples(BTScanOpaque so, Size min_bytes)
{
    if (likely(so->currTuples != NULL && so->currTuplesSize >= min_bytes)) {
        return;
    }
    MemoryContext old = MemoryContextSwitchTo(GetMemoryChunkContext(so));
    Size alloc_sz = Max(min_bytes, (Size)(BLCKSZ * 4));
    if (so->currTuples == NULL) {
        if (!so->xs_want_xid && so->tupleWorkspace != NULL && so->currTuplesSize >= alloc_sz) {
            so->currTuples = so->tupleWorkspace;
            so->markTuples = so->tupleWorkspace + so->currTuplesSize;
        } else if (!so->xs_want_xid) {
            if (so->tupleWorkspace != NULL) {
                pfree(so->tupleWorkspace);
            }
            so->tupleWorkspace = (char *)palloc(alloc_sz * 2);
            so->currTuples = so->tupleWorkspace;
            so->markTuples = so->tupleWorkspace + alloc_sz;
            so->currTuplesSize = (uint32)alloc_sz;
        } else {
            so->currTuples = (char *)palloc(alloc_sz);
            so->currTuplesSize = (uint32)alloc_sz;
        }
    } else if (so->currTuples == so->tupleWorkspace) {
        char *newws = (char *)palloc(alloc_sz * 2);
        if (so->currPos.nextTupleOffset > 0) {
            memcpy(newws, so->currTuples, so->currPos.nextTupleOffset);
        }
        pfree(so->tupleWorkspace);
        so->tupleWorkspace = newws;
        so->currTuples = newws;
        so->markTuples = newws + alloc_sz;
        so->currTuplesSize = (uint32)alloc_sz;
    } else {
        so->currTuples = (char *)repalloc(so->currTuples, alloc_sz);
        so->currTuplesSize = (uint32)alloc_sz;
    }
    MemoryContextSwitchTo(old);
}

static inline bool ubt_filter_match_bytes(const UBTreeIdxFilterKey *fk, const char *val_ptr)
{
    if (unlikely(fk->is_null)) {
        return false;
    }
    switch (fk->typid) {
        case INT8OID: {
            int64 v;
            memcpy(&v, val_ptr, sizeof(v));
            return v == DatumGetInt64(fk->value);
        }
        case INT4OID: {
            int32 v;
            memcpy(&v, val_ptr, sizeof(v));
            return v == DatumGetInt32(fk->value);
        }
        case OIDOID: {
            Oid v;
            memcpy(&v, val_ptr, sizeof(v));
            return v == DatumGetObjectId(fk->value);
        }
        case INT2OID: {
            int16 v;
            memcpy(&v, val_ptr, sizeof(v));
            return v == DatumGetInt16(fk->value);
        }
        case BOOLOID: {
            bool v;
            memcpy(&v, val_ptr, sizeof(v));
            return v == DatumGetBool(fk->value);
        }
        default:
            return true;
    }
}

static inline bool ubt_posting_entry_matches_filters(BTScanOpaque so, const UBTreePostingLayout *layout,
    IndexTuple posting, uint16 entry_idx)
{
    int nf = so->idx_nfilter_keys;
    const char *entry = UBTreeTupleGetPostingEntry(posting, entry_idx);
    const char *key_base = (const char *)posting + MAXALIGN(sizeof(IndexTupleData));
    const char *inc_base = entry + sizeof(ItemPointerData);

    for (int i = 0; i < nf; i++) {
        const UBTreeIdxFilterKey *fk = &so->idx_filter_buf[i];
        if (unlikely(fk->is_null)) {
            return false;
        }
        const char *ptr = (fk->attno <= (AttrNumber)layout->nkeyatts)
            ? (key_base + fk->data_off)
            : (inc_base + (fk->data_off - layout->include_data_off));
        if (!ubt_filter_match_bytes(fk, ptr)) {
            return false;
        }
    }
    return true;
}

static inline bool ubt_itup_matches_filters(Relation rel, BTScanOpaque so, IndexTuple itup)
{
    int nf = so->idx_nfilter_keys;
    if (likely(nf == 0)) {
        return true;
    }
    if (likely(!IndexTupleHasNulls(itup))) {
        const char *base = (const char *)itup + MAXALIGN(sizeof(IndexTupleData));
        for (int i = 0; i < nf; i++) {
            const UBTreeIdxFilterKey *fk = &so->idx_filter_buf[i];
            if (!ubt_filter_match_bytes(fk, base + fk->data_off)) {
                return false;
            }
        }
        return true;
    }
    TupleDesc tupdesc = RelationGetDescr(rel);
    for (int i = 0; i < nf; i++) {
        const UBTreeIdxFilterKey *fk = &so->idx_filter_buf[i];
        if (fk->is_null) {
            return false;
        }
        bool isnull = false;
        Datum d = index_getattr(itup, fk->attno, tupdesc, &isnull);
        if (isnull) {
            return false;
        }
        switch (fk->typid) {
            case INT8OID: if (DatumGetInt64(d) != DatumGetInt64(fk->value)) return false; break;
            case INT4OID: if (DatumGetInt32(d) != DatumGetInt32(fk->value)) return false; break;
            case OIDOID:  if (DatumGetObjectId(d) != DatumGetObjectId(fk->value)) return false; break;
            case INT2OID: if (DatumGetInt16(d) != DatumGetInt16(fk->value)) return false; break;
            case BOOLOID: if (DatumGetBool(d) != DatumGetBool(fk->value)) return false; break;
            default: break;
        }
    }
    return true;
}

void UBTreeSetIndexFilterKeys(IndexScanDesc scan, const UBTreeIdxFilterKey *keys, int nkeys)
{
    if (scan == NULL || scan->indexRelation == NULL || scan->opaque == NULL ||
        !RelationIsUBTree(scan->indexRelation) || UBTreeIndexIsPCRType(scan->indexRelation)) {
        return;
    }
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    if (keys == NULL || nkeys <= 0) {
        so->idx_nfilter_keys = 0;
        return;
    }
    if (nkeys > UBT_MAX_IDX_FILTER_KEYS) {
        nkeys = UBT_MAX_IDX_FILTER_KEYS;
    }
    memcpy(so->idx_filter_buf, keys, sizeof(UBTreeIdxFilterKey) * (Size)nkeys);
    so->idx_nfilter_keys = nkeys;
}

static inline void ubt_save_posting_items(Relation rel, BTScanOpaque so, int *itemIndexP,
    OffsetNumber offnum, const IndexTuple itup, Oid partOid, bool wantItup, bool forward,
    UBTreePostingLayout *layout, bool *hasLayout, bool needRecheck = false)
{
    if (unlikely(!*hasLayout)) {
        if (!UBTreeGetPostingLayout(rel, layout)) {
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("posting tuple found in non-posting UBTree \"%s\"", RelationGetRelationName(rel))));
        }
        *hasLayout = true;
    }
    uint16 n = UBTreeTupleGetNPosting(itup);
    bool hasFilter = (so->idx_nfilter_keys > 0);
    bool needTuple = wantItup || needRecheck;
    if (needTuple) {
        Size stride = MAXALIGN(layout->normal_itupsz);
        Size need = (Size)so->currPos.nextTupleOffset +
            ((layout->payload_len == 0 && !needRecheck) ? stride : (Size)n * stride);
        ubt_ensure_curr_tuples(so, need);
    }
    /* Point updates and deletes typically need only TIDs. Hoist type and
     * offset decoding out of the posting loop for a bigint INCLUDE filter.
     * An unaligned entry is read with memcpy. Additional predicates are
     * checked only on hits and the original visibility/recheck path remains
     * responsible for every emitted candidate. */
    if (hasFilter && forward && !needTuple) {
        const UBTreeIdxFilterKey *first = &so->idx_filter_buf[0];
        if (first->is_null) {
            return;
        }
        if (first->typid == INT8OID && first->attno > (AttrNumber)layout->nkeyatts &&
            first->data_off >= layout->include_data_off &&
            first->data_off - layout->include_data_off + sizeof(int64) <= layout->payload_len) {
            const char *base = UBTreeTupleGetPostingBase(itup);
            Size stride = UBTreeTupleGetPostingEntrySize(itup);
            Size off = sizeof(ItemPointerData) + first->data_off - layout->include_data_off;
            int64 value = DatumGetInt64(first->value);
            int idx = *itemIndexP;
            for (uint16 j = 0; j < n; ++j) {
                int64 attr;
                const char *entry = base + j * stride;
                memcpy(&attr, entry + off, sizeof(attr));
                if (attr != value || (so->idx_nfilter_keys > 1 &&
                    !ubt_posting_entry_matches_filters(so, layout, itup, j))) {
                    continue;
                }
                BTScanPosItem *ci = &so->currPos.items[idx++];
                memcpy(&ci->heapTid, entry, sizeof(ItemPointerData));
                ci->indexOffset = offnum;
                ci->partitionOid = partOid;
                ci->needRecheck = false;
                ci->tupleOffset = INVALID_TUPLE_OFFSET;
            }
            *itemIndexP = idx;
            return;
        }
    }
    if (forward) {
        int idx = *itemIndexP;
        if (!needTuple) {
            for (uint16 j = 0; j < n; j++) {
                if (unlikely(hasFilter) && !ubt_posting_entry_matches_filters(so, layout, itup, j)) {
                    continue;
                }
                BTScanPosItem *ci = &so->currPos.items[idx++];
                ci->heapTid = *UBTreeTupleGetPostingTID(itup, j);
                ci->indexOffset = offnum;
                ci->partitionOid = partOid;
                ci->needRecheck = false;
                ci->tupleOffset = INVALID_TUPLE_OFFSET;
            }
        } else if (layout->payload_len == 0 && !needRecheck) {
            uint16 baseOff = (uint16)so->currPos.nextTupleOffset;
            IndexTuple out = (IndexTuple)(so->currTuples + baseOff);
            UBTreePostingUnpackTuple(layout, itup, 0, out);
            so->currPos.nextTupleOffset += MAXALIGN(layout->normal_itupsz);
            for (uint16 j = 0; j < n; j++) {
                if (unlikely(hasFilter) && !ubt_posting_entry_matches_filters(so, layout, itup, j)) {
                    continue;
                }
                BTScanPosItem *ci = &so->currPos.items[idx++];
                ci->heapTid = *UBTreeTupleGetPostingTID(itup, j);
                ci->indexOffset = offnum;
                ci->partitionOid = partOid;
                ci->needRecheck = false;
                ci->tupleOffset = baseOff;
            }
        } else {
            Size stride = MAXALIGN(layout->normal_itupsz);
            for (uint16 j = 0; j < n; j++) {
                if (unlikely(hasFilter) && !ubt_posting_entry_matches_filters(so, layout, itup, j)) {
                    continue;
                }
                BTScanPosItem *ci = &so->currPos.items[idx++];
                ci->heapTid = *UBTreeTupleGetPostingTID(itup, j);
                ci->indexOffset = offnum;
                ci->partitionOid = partOid;
                ci->needRecheck = needRecheck;
                ci->tupleOffset = (uint16)so->currPos.nextTupleOffset;
                UBTreePostingUnpackTuple(layout, itup, j,
                    (IndexTuple)(so->currTuples + so->currPos.nextTupleOffset));
                so->currPos.nextTupleOffset += (int)stride;
            }
        }
        *itemIndexP = idx;
    } else {
        int idx = *itemIndexP;
        if (!needTuple) {
            for (int j = (int)n - 1; j >= 0; j--) {
                if (unlikely(hasFilter) && !ubt_posting_entry_matches_filters(so, layout, itup, (uint16)j)) {
                    continue;
                }
                BTScanPosItem *ci = &so->currPos.items[--idx];
                ci->heapTid = *UBTreeTupleGetPostingTID(itup, (uint16)j);
                ci->indexOffset = offnum;
                ci->partitionOid = partOid;
                ci->needRecheck = false;
                ci->tupleOffset = INVALID_TUPLE_OFFSET;
            }
        } else if (layout->payload_len == 0 && !needRecheck) {
            uint16 baseOff = (uint16)so->currPos.nextTupleOffset;
            IndexTuple out = (IndexTuple)(so->currTuples + baseOff);
            UBTreePostingUnpackTuple(layout, itup, 0, out);
            so->currPos.nextTupleOffset += MAXALIGN(layout->normal_itupsz);
            for (int j = (int)n - 1; j >= 0; j--) {
                if (unlikely(hasFilter) && !ubt_posting_entry_matches_filters(so, layout, itup, (uint16)j)) {
                    continue;
                }
                BTScanPosItem *ci = &so->currPos.items[--idx];
                ci->heapTid = *UBTreeTupleGetPostingTID(itup, (uint16)j);
                ci->indexOffset = offnum;
                ci->partitionOid = partOid;
                ci->needRecheck = false;
                ci->tupleOffset = baseOff;
            }
        } else {
            Size stride = MAXALIGN(layout->normal_itupsz);
            for (int j = (int)n - 1; j >= 0; j--) {
                if (unlikely(hasFilter) && !ubt_posting_entry_matches_filters(so, layout, itup, (uint16)j)) {
                    continue;
                }
                BTScanPosItem *ci = &so->currPos.items[--idx];
                ci->heapTid = *UBTreeTupleGetPostingTID(itup, (uint16)j);
                ci->indexOffset = offnum;
                ci->partitionOid = partOid;
                ci->needRecheck = needRecheck;
                ci->tupleOffset = (uint16)so->currPos.nextTupleOffset;
                UBTreePostingUnpackTuple(layout, itup, (uint16)j,
                    (IndexTuple)(so->currTuples + so->currPos.nextTupleOffset));
                so->currPos.nextTupleOffset += (int)stride;
            }
        }
        *itemIndexP = idx;
    }
}

static OffsetNumber ubt_binsrch_int8_leaf(Relation rel, BTScanInsert key, Page page,
    OffsetNumber low, OffsetNumber high)
{
    int64 value = DatumGetInt64(key->scankeys[0].sk_argument);

    Assert(P_ISLEAF((UBTPageOpaqueInternal)PageGetSpecialPointer(page)));
    Assert(key->graphint8 && key->keysz == 1);
    Assert(!key->nextkey && key->scantid == NULL);
    while (low < high) {
        OffsetNumber mid = (uint16)((low + high) >> 1);
        IndexTuple itup = (IndexTuple)PageGetItem(page, PageGetItemId(page, mid));
        int32 result;

        Assert(UBTreeCheckNatts(rel, key->heapkeyspace, page, mid));
        result = IndexTupleHasNulls(itup) ? UBTreeCompare(rel, key, page, mid, InvalidBuffer)
                                          : ubt_compare_int8_tuple(value, itup);
        if (result >= 1) {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    return low;
}

static OffsetNumber ubt_binsrch_hint(Relation rel, BTScanInsert key, Buffer buf, BTGraphSeekHints *hints)
{
    Page page = BufferGetPage(buf);
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    OffsetNumber low = P_FIRSTDATAKEY(opaque);
    OffsetNumber high = PageGetMaxOffsetNumber(page) + 1;
    OffsetNumber result;
    BTGraphSeekHint *hint;
    int32 cmpval = key->nextkey ? 0 : 1;
    BlockNumber block = BufferGetBlockNumber(buf);

    Assert(!P_ISLEAF(opaque));
    if (opaque->btpo.level >= BT_GRAPH_HINT_LEVELS) {
        return UBTreeBinarySearch(rel, key, buf, false);
    }
    hint = &hints->levels[opaque->btpo.level];
    if (!hint->valid || hint->block != block || hint->offset < low || hint->offset >= high) {
        result = UBTreeBinarySearch(rel, key, buf, false);
    } else {
        OffsetNumber probe = hint->offset;
        int32 pcmp = key->graphint8 ? ubt_compare_int8_key(rel, key, page, probe)
                                    : UBTreeCompare(rel, key, page, probe, InvalidBuffer);
        if (pcmp < cmpval) {
            high = probe;
        } else {
            uint32 step = 1;
            low = probe + 1;
            while (low < high) {
                probe = (OffsetNumber)Min((uint32)hint->offset + step, (uint32)high - 1);
                pcmp = key->graphint8 ? ubt_compare_int8_key(rel, key, page, probe)
                                      : UBTreeCompare(rel, key, page, probe, InvalidBuffer);
                if (pcmp < cmpval) {
                    high = probe;
                    break;
                }
                low = probe + 1;
                step *= 2;
            }
        }
        while (low < high) {
            OffsetNumber mid = (uint16)((low + high) >> 1);
            pcmp = key->graphint8 ? ubt_compare_int8_key(rel, key, page, mid)
                                  : UBTreeCompare(rel, key, page, mid, InvalidBuffer);
            if (pcmp >= cmpval) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        Assert(low > P_FIRSTDATAKEY(opaque));
        result = OffsetNumberPrev(low);
    }
    Assert(result == UBTreeBinarySearch(rel, key, buf, false));
    hint->block = block;
    hint->offset = result;
    hint->valid = true;
    return result;
}

/*
 * Route a bounded suffix of an ascending SAOP batch while its level-1 parent
 * is read-locked once. Saved leaf downlinks still pass normal right-link
 * correction (UBTreeMoveRight) and MVCC leaf checks on use.
 */
static void ubt_graph_routes(IndexScanDesc scan, BTScanInsert key, Buffer buf, OffsetNumber off)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    BTGraphRoutes *routes = so->graph_routes;
    BTArrayKeyInfo *array = &so->arrayKeys[0];
    Relation rel = scan->indexRelation;
    Page page = BufferGetPage(buf);
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    Datum saved = key->scankeys[0].sk_argument;
    int64 current = DatumGetInt64(saved);
    int64 previous = current;
    OffsetNumber maxoff = PageGetMaxOffsetNumber(page);

    Assert(!P_ISLEAF(opaque) && opaque->btpo.level == 1);
    Assert(!key->nextkey);
    Assert(off >= P_FIRSTDATAKEY(opaque) && off <= maxoff);

    routes->count = 0;
    routes->cursor = 0;
    for (int i = array->cur_elem; i < array->num_elems && routes->count < BT_GRAPH_ROUTE_KEYS; i++) {
        IndexTuple itup;
        int64 value = DatumGetInt64(array->elem_values[i]);

        if (value < current) {
            continue;
        }
        key->scankeys[0].sk_argument = array->elem_values[i];
        if (!P_RIGHTMOST(opaque) &&
            (key->graphint8 ? ubt_compare_int8_key(rel, key, page, P_HIKEY)
                            : UBTreeCompare(rel, key, page, P_HIKEY, InvalidBuffer)) >= 1) {
            break;
        }
        if (value < previous) {
            /* Non-monotonic array key: bail out safely. */
            break;
        }
        if (value != previous) {
            OffsetNumber low = off + 1;
            OffsetNumber high = maxoff + 1;
            uint32 step = 1;

            while (low < high) {
                OffsetNumber probe = (OffsetNumber)Min((uint32)off + step, (uint32)high - 1);
                int32 pcmp = key->graphint8 ? ubt_compare_int8_key(rel, key, page, probe)
                                            : UBTreeCompare(rel, key, page, probe, InvalidBuffer);
                if (pcmp < 1) {
                    high = probe;
                    break;
                }
                low = probe + 1;
                step *= 2;
            }
            while (low < high) {
                OffsetNumber mid = (uint16)((low + high) >> 1);
                int32 mcmp = key->graphint8 ? ubt_compare_int8_key(rel, key, page, mid)
                                            : UBTreeCompare(rel, key, page, mid, InvalidBuffer);
                if (mcmp >= 1) {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            off = OffsetNumberPrev(low);
        }
        Assert(off == UBTreeBinarySearch(rel, key, buf, false));
        previous = value;
        itup = (IndexTuple)PageGetItem(page, PageGetItemId(page, off));
        routes->routes[routes->count].key = value;
        routes->routes[routes->count++].child = UBTreeTupleGetDownLink(itup);
    }
    key->scankeys[0].sk_argument = saved;
}
/*
 *	UBTreeSearch() -- Search the tree for a particular scankey,
 *		or more precisely for the first leaf page it could be on.
 *
 * The passed scankey must be an insertion-type scankey (see nbtree/README),
 * but it can omit the rightmost column(s) of the index.
 *
 * When nextkey is false (the usual case), we are looking for the first
 * item >= scankey.  When nextkey is true, we are looking for the first
 * item strictly greater than scankey.
 *
 * Return value is a stack of parent-page pointers.  *bufP is set to the
 * address of the leaf-page buffer, which is read-locked and pinned.
 * No locks are held on the parent pages, however!
 *
 * The returned buffer is locked according to access parameter.  Additionally,
 * access = BT_WRITE will allow an empty root page to be created and returned.
 * When access = BT_READ, an empty index will result in *bufP being set to
 * InvalidBuffer.  Also, in BT_WRITE mode, any incomplete splits encountered
 * during the search will be finished
 */
BTStack UBTreeSearch(Relation rel, BTScanInsert key, Buffer *bufP, int access, bool needStack,
    BlockNumber parallel_end)
{
    return UBTreeSearchHint(rel, key, bufP, access, needStack, NULL, NULL, parallel_end);
}

static BTStack UBTreeSearchHint(Relation rel, BTScanInsert key, Buffer *bufP, int access, bool needStack,
    BTGraphSeekHints *hints, IndexScanDesc graphscan, BlockNumber parallel_end)
{
    BTStack stack_in = NULL;
    int pageAccess = BT_READ;

    if (graphscan != NULL) {
        BTScanOpaque so = (BTScanOpaque)graphscan->opaque;
        BTGraphRoutes *routes = so->graph_routes;
        int64 value = DatumGetInt64(key->scankeys[0].sk_argument);

        Assert(access == BT_READ && !needStack);
        while (routes->cursor < routes->count && routes->routes[routes->cursor].key < value) {
            routes->cursor++;
        }
        if (routes->cursor < routes->count && routes->routes[routes->cursor].key == value) {
            *bufP = _bt_getbuf(rel, routes->routes[routes->cursor].child, BT_READ);
            *bufP = UBTreeMoveRight(rel, key, *bufP, false, NULL, BT_READ, parallel_end);
            Assert(P_ISLEAF((UBTPageOpaqueInternal)PageGetSpecialPointer(BufferGetPage(*bufP))));
            return NULL;
        }
    }

    /* Get the root page to start with */
    *bufP = UBTreeGetRoot(rel, access);

    /* If index is empty and access = BT_READ, no root page is created. */
    if (SECUREC_UNLIKELY(!BufferIsValid(*bufP)))
        return (BTStack)NULL;

    /* Loop iterates once per level descended in the tree */
    for (;;) {
        Page page;
        UBTPageOpaqueInternal opaque;
        OffsetNumber offnum;
        ItemId itemid;
        IndexTuple itup;
        BlockNumber blkno;
        BlockNumber par_blkno;
        BTStack new_stack = NULL;

        /*
         * Race -- the page we just grabbed may have split since we read its
         * pointer in the parent (or metapage).  If it has, we may need to
         * move right to its new sibling.  Do that.
         * In write-mode, allow _bt_moveright to finish any incomplete splits
         * along the way.  Strictly speaking, we'd only need to finish an
         * incomplete split on the leaf page we're about to insert to, not on
         * any of the upper levels (they are taken care of in _bt_getstackbuf,
         * if the leaf page is split and we insert to the parent page).  But
         * this is a good opportunity to finish splits of internal pages too.
         */
        *bufP = UBTreeMoveRight(rel, key, *bufP, (access == BT_WRITE), stack_in, pageAccess, parallel_end);

        /* if this is a leaf page, we're done */
        page = BufferGetPage(*bufP);
        opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        if (P_ISLEAF(opaque))
            break;

        /*
         * Find the appropriate item on the internal page, and get the child
         * page that it points to.
         */
        offnum = (hints != NULL) ? ubt_binsrch_hint(rel, key, *bufP, hints)
                                 : UBTreeBinarySearch(rel, key, *bufP, false);
        itemid = PageGetItemId(page, offnum);
        itup = (IndexTuple) PageGetItem(page, itemid);
        Assert(UBTreeTupleIsPivot(itup) || !key->heapkeyspace);
        blkno = UBTreeTupleGetDownLink(itup);
        par_blkno = BufferGetBlockNumber(*bufP);
        if (graphscan != NULL && opaque->btpo.level == 1) {
            ubt_graph_routes(graphscan, key, *bufP, offnum);
        } else if (access == BT_WRITE && opaque->btpo.level == 1 &&
                   key->heapkeyspace && rel->rd_index != NULL &&
                   !UBTreeIndexIsPCRType(rel) && !RelationIsGlobalIndex(rel) &&
                   RelationGetNamespace(rel) != PG_CATALOG_NAMESPACE &&
                   RelationGetNamespace(rel) != PG_TOAST_NAMESPACE &&
                   !rel->rd_rel->relisshared &&
                   TupleDescAttr(RelationGetDescr(rel), 0)->atttypid == INT8OID &&
                   (rel->rd_indoption[0] & INDOPTION_DESC) == 0) {
            BTGraphL1Cache *dir = (BTGraphL1Cache *)GgcSessionUbtL1CacheGet(&rel->rd_node);
            if (dir != NULL) {
                ubt_populate_l1_cache(rel, page, par_blkno, dir);
            }
        }

        /*
         * We need to save the location of the index entry we chose in the
         * parent page on a stack. In case we split the tree, we'll use the
         * stack to work back up to the parent page.  We also save the actual
         * downlink (TID) to uniquely identify the index entry, in case it
         * moves right while we're working lower in the tree.  See the paper
         * by Lehman and Yao for how this is detected and handled. (We use the
         * child link during the second half of a page split -- if caller ends
         * up splitting the child it usually ends up inserting a new pivot
         * tuple for child's new right sibling immediately after the original
         * bts_offset offset recorded here.  The downlink block will be needed
         * to check if bts_offset remains the position of this same pivot
         * tuple.)
         */
        if (needStack) {
            new_stack = (BTStack)palloc(sizeof(BTStackData));
            new_stack->bts_blkno = par_blkno;
            new_stack->bts_offset = offnum;
            new_stack->bts_btentry = blkno;
            new_stack->bts_parent = stack_in;
        }

        /*
         * Page level 1 is lowest non-leaf page level prior to leaves.  So,
         * if we're on the level 1 and asked to lock leaf page in write mode,
         * then lock next page in write mode, because it must be a leaf.
         */
        if (opaque->btpo.level == 1 && access == BT_WRITE)
            pageAccess = BT_WRITE;
        /* drop the read lock on the parent page, acquire one on the child */
        *bufP = _bt_relandgetbuf(rel, *bufP, blkno, pageAccess, par_blkno);

        /* okay, all set to move down a level */
        stack_in = new_stack;
    }

    /*
     * If we're asked to lock leaf in write mode, but didn't manage to, then
     * relock.  This should only happen when the root page is a leaf page (and
     * the only page in the index other than the metapage).
     */
    if (access == BT_WRITE && pageAccess == BT_READ) {
        /* trade in our read lock for a write lock */
        LockBuffer(*bufP, BUFFER_LOCK_UNLOCK);
        LockBuffer(*bufP, BT_WRITE);

        /*
         * If the page was split between the time that we surrendered our read
         * lock and acquired our write lock, then this page may no longer be
         * the right place for the key we want to insert.  In this case, we
         * need to move right in the tree.  See Lehman and Yao for an
         * excruciatingly precise description.
         */
        *bufP = UBTreeMoveRight(rel, key, *bufP, true, stack_in, BT_WRITE);
    }

    return stack_in;
}

/*
 *	UBTreeMoveRight() -- move right in the btree if necessary.
 *
 * When we follow a pointer to reach a page, it is possible that
 * the page has changed in the meanwhile.  If this happens, we're
 * guaranteed that the page has "split right" -- that is, that any
 * data that appeared on the page originally is either on the page
 * or strictly to the right of it.
 *
 * This routine decides whether or not we need to move right in the
 * tree by examining the high key entry on the page.  If that entry
 * is strictly less than the scankey, or <= the scankey in the nextkey=true
 * case, then we followed the wrong link and we need to move right.
 *
 * The passed scankey must be an insertion-type scankey (see nbtree/README),
 * but it can omit the rightmost column(s) of the index.
 *
 * When nextkey is false (the usual case), we are looking for the first
 * item >= scankey.  When nextkey is true, we are looking for the first
 * item strictly greater than scankey.
 *
 * If forupdate is true, we will attempt to finish any incomplete splits
 * that we encounter.  This is required when locking a target page for an
 * insertion, because we don't allow inserting on a page before the split
 * is completed.  'stack' is only used if forupdate is true.
 *
 * On entry, we have the buffer pinned and a lock of the type specified by
 * 'access'.  If we move right, we release the buffer and lock and acquire
 * the same on the right sibling.  Return value is the buffer we stop at.
 */
Buffer UBTreeMoveRight(Relation rel, BTScanInsert itup_key, Buffer buf, bool forupdate, BTStack stack, int access,
                       BlockNumber parallel_end)
{
    Page page;
    UBTPageOpaqueInternal opaque;
    int32 cmpval;

    /*
     * When nextkey = false (normal case): if the scan key that brought us to
     * this page is > the high key stored on the page, then the page has split
     * and we need to move right.  (pg_upgrade'd !heapkeyspace indexes could
     * have some duplicates to the right as well as the left, but that's
     * something that's only ever dealt with on the leaf level, after
     * _bt_search has found an initial leaf page.)
     *
     * When nextkey = true: move right if the scan key is >= page's high key.
     * (Note that key.scantid cannot be set in this case.)
     *
     * The page could even have split more than once, so scan as far as
     * needed.
     *
     * We also have to move right if we followed a link that brought us to a
     * dead page.
     */
    cmpval = itup_key->nextkey ? 0 : 1;

    for (;;) {
        page = BufferGetPage(buf);
        opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        if (P_RIGHTMOST(opaque)) {
            break;
        }

        /*
         * Finish any incomplete splits we encounter along the way.
         */
        if (forupdate && P_INCOMPLETE_SPLIT(opaque)) {
            BlockNumber blkno = BufferGetBlockNumber(buf);

            /* upgrade our lock if necessary */
            if (access == BT_READ) {
                LockBuffer(buf, BUFFER_LOCK_UNLOCK);
                LockBuffer(buf, BT_WRITE);
            }

            if (P_INCOMPLETE_SPLIT(opaque)) {
                UBTreeFinishSplit(rel, buf, stack);
            } else {
                _bt_relbuf(rel, buf);
            }

            /* re-acquire the lock in the right mode, and re-check */
            buf = _bt_getbuf(rel, blkno, access);
            continue;
        }
        if (P_IGNORE(opaque) ||
            (itup_key->graphint8 ? ubt_compare_int8_key(rel, itup_key, page, P_HIKEY)
                                 : UBTreeCompare(rel, itup_key, page, P_HIKEY, InvalidBuffer)) >= cmpval) {
            /* step right one page */
            buf = _bt_relandgetbuf(rel, buf, opaque->btpo_next, access);
            if (parallel_end != InvalidBlockNumber && opaque->btpo_next == parallel_end) {
                return buf;
            }
            continue;
        } else {
            break;
        }
    }

    if (P_IGNORE(opaque))
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("fell off the end of index \"%s\" at blkno %u",
                       RelationGetRelationName(rel), BufferGetBlockNumber(buf))));

    return buf;
}

static void UBTreeFixActiveTupleCount(Relation rel, Buffer buf, UBTPageOpaqueInternal opaque,
    IndexTuple itup, ItemId iid);

/*
 * Same lower bound as UBTreeCompare(..., buf) for an ascending bigint leaf.
 * The search only needs to know whether a tuple is strictly smaller. For a
 * posting this means the last TID, since equality includes the whole run.
 * Preserve the active-count/freeze maintenance performed by write probes.
 */
static inline bool ubt_write_before_key(Relation rel, BTScanInsert key, Buffer buf, Page page,
    UBTPageOpaqueInternal opaque, OffsetNumber off, int64 value)
{
    ItemId iid = PageGetItemId(page, off);
    IndexTuple itup = (IndexTuple)PageGetItem(page, iid);
    if (unlikely(IndexTupleHasNulls(itup) || UBTreeTupleIsPivot(itup))) {
        return UBTreeCompare(rel, key, page, off, buf) > 0;
    }
    if (!IndexItemIdIsFrozen(iid) && !ItemIdIsDead(iid)) {
        UBTreeFixActiveTupleCount(rel, buf, opaque, itup, iid);
    }
    int32 cmp = ubt_compare_int8_tuple(value, itup);
    if (cmp != 0) {
        return cmp > 0;
    }
    return key->scantid != NULL && ItemPointerCompare(key->scantid, UBTreeTupleGetMaxHeapTID(itup)) > 0;
}

/*
 *	UBTreeBinarySearch() -- Do a binary search for a key on a particular page.
 *
 * The passed scankey must be an insertion-type scankey (see nbtree/README),
 * but it can omit the rightmost column(s) of the index.
 *
 * When nextkey is false (the usual case), we are looking for the first
 * item >= scankey.  When nextkey is true, we are looking for the first
 * item strictly greater than scankey.
 *
 * On a leaf page, _bt_binsrch() returns the OffsetNumber of the first
 * key >= given scankey, or > scankey if nextkey is true.  (NOTE: in
 * particular, this means it is possible to return a value 1 greater than the
 * number of keys on the page, if the scankey is > all keys on the page.)
 *
 * On an internal (non-leaf) page, _bt_binsrch() returns the OffsetNumber
 * of the last key < given scankey, or last key <= given scankey if nextkey
 * is true.  (Since _bt_compare treats the first data key of such a page as
 * minus infinity, there will be at least one key < scankey, so the result
 * always points at one of the keys on the page.)  This key indicates the
 * right place to descend to be sure we find all leaf keys >= given scankey
 * (or leaf keys > given scankey when nextkey is true).
 *
 * This procedure is not responsible for walking right, it just examines
 * the given page.	_bt_binsrch() has no lock or refcount side effects
 * on the buffer.
 */
OffsetNumber UBTreeBinarySearch(Relation rel, BTScanInsert key, Buffer buf, bool fixActiveCount)
{
    Page page;
    UBTPageOpaqueInternal opaque;
    OffsetNumber low, high;
    int32 result, cmpval;

    page = BufferGetPage(buf);
    opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);

    /* Requesting nextkey semantics while using scantid seems nonsensical */
    Assert(!key->nextkey || key->scantid == NULL);

    low = P_FIRSTDATAKEY(opaque);
    high = PageGetMaxOffsetNumber(page);
    /*
     * If there are no keys on the page, return the first available slot. Note
     * this covers two cases: the page is really empty (no keys), or it
     * contains only a high key.  The latter case is possible after vacuuming.
     * This can never happen on an internal page, however, since they are
     * never empty (an internal page must have children).
     */
    if (unlikely(high < low))
        return low;

    /*
     * Binary search to find the first key on the page >= scan key, or first
     * key > scankey when nextkey is true.
     *
     * For nextkey=false (cmpval=1), the loop invariant is: all slots before
     * 'low' are < scan key, all slots at or after 'high' are >= scan key.
     *
     * For nextkey=true (cmpval=0), the loop invariant is: all slots before
     * 'low' are <= scan key, all slots at or after 'high' are > scan key.
     *
     * We can fall out when high == low.
     */
    high++; /* establish the loop invariant for high */

    if (key->graphint8 && P_ISLEAF(opaque) && !fixActiveCount) {
        OffsetNumber result_off = ubt_binsrch_int8_leaf(rel, key, page, low, high);
#ifdef USE_ASSERT_CHECKING
        BTScanInsertData reference;
        errno_t rc_ref = memcpy_s(&reference, offsetof(BTScanInsertData, scankeys[1]),
                                  key, offsetof(BTScanInsertData, scankeys[1]));
        securec_check(rc_ref, "", "");
        reference.graphint8 = false;
        Assert(result_off == UBTreeBinarySearch(rel, &reference, buf, false));
#endif
        return result_off;
    }

    if (fixActiveCount && P_ISLEAF(opaque) && !key->nextkey && key->keysz == 1 &&
        key->scankeys[0].sk_func.fn_oid == F_BTINT8CMP &&
        !(key->scankeys[0].sk_flags & (SK_ISNULL | SK_BT_DESC)) &&
        TupleDescAttr(RelationGetDescr(rel), 0)->atttypid == INT8OID) {
        int64 value = DatumGetInt64(key->scankeys[0].sk_argument);
        /* Increasing keys (including the first uniqueness pass) need just
         * one comparison on the rightmost leaf. */
        if (P_RIGHTMOST(opaque) && ubt_write_before_key(rel, key, buf, page, opaque, high - 1, value)) {
            low = high;
        }
        while (low < high) {
            OffsetNumber mid = (uint16)((low + high) >> 1);
            if (ubt_write_before_key(rel, key, buf, page, opaque, mid, value)) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        Assert(low == UBTreeBinarySearch(rel, key, buf, false));
        return low;
    }

    cmpval = key->nextkey ? 0 : 1; /* select comparison value */

    /* if we want to fix active tuple count, must pass current buffer to UBTreeCompare */
    Buffer argBuf = (fixActiveCount ? buf : InvalidBuffer);
    while (high > low) {
        OffsetNumber mid = (uint16)((low + high) >> 1);

        /* We have low <= mid < high, so mid points at a real slot */

        result = UBTreeCompare(rel, key, page, mid, argBuf);
        if (result >= cmpval)
            low = mid + 1;
        else
            high = mid;
    }

    /*
     * At this point we have high == low, but be careful: they could point
     * past the last slot on the page.
     *
     * On a leaf page, we always return the first key >= scan key (resp. >
     * scan key), which could be the last slot + 1.
     */
    if (P_ISLEAF(opaque))
        return low;

    /*
     * On a non-leaf page, return the last key < scan key (resp. <= scan key).
     * There must be one if _bt_compare() is playing by the rules.
     */
    Assert(low > P_FIRSTDATAKEY(opaque));

    return OffsetNumberPrev(low);
}

static void UBTreeFixActiveTupleCount(Relation rel, Buffer buf, UBTPageOpaqueInternal opaque,
    IndexTuple itup, ItemId iid)
{
    UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
    TransactionId xmin = ShortTransactionIdToNormal(opaque->xid_base, uxid->xmin);
    TransactionId oldestXmin = u_sess->utils_cxt.RecentGlobalDataXmin;
    if (RelationGetNamespace(rel) == PG_TOAST_NAMESPACE) {
        GetOldestXminForUndo(&oldestXmin);
    }
    if (TransactionIdPrecedes(xmin, oldestXmin)) {
        if (UBTreeCheckXid(xmin) == XID_ABORTED) {
            ItemIdMarkDead(iid);
            opaque->activeTupleCount--;
            if (opaque->activeTupleCount == 0) {
                UBTreeRecordEmptyPage(rel, BufferGetBlockNumber(buf), opaque->last_delete_xid);
            }
        } else {
            /* freeze this index tuple */
            IndexItemIdSetFrozen(iid);
        }
    }
}

/* ----------
 *	UBTreeCompare() -- Compare scankey to a particular tuple on the page.
 *
 * The passed scankey must be an insertion-type scankey (see nbtree/README),
 * but it can omit the rightmost column(s) of the index.
 *
 *	keysz: number of key conditions to be checked (might be less than the
 *		number of index columns!)
 *	page/offnum: location of btree item to be compared to.
 *
 *		This routine returns:
 *			<0 if scankey < tuple at offnum;
 *			 0 if scankey == tuple at offnum;
 *			>0 if scankey > tuple at offnum.
 *		NULLs in the keys are treated as sortable values.  Therefore
 *		"equality" does not necessarily mean that the item should be
 *		returned to the caller as a matching key!
 *	buf: only passed if we want to fix active tuple count when necessary
 *
 * CRUCIAL NOTE: on a non-leaf page, the first data key is assumed to be
 * "minus infinity": this routine will always claim it is less than the
 * scankey.  The actual key value stored (if any, which there probably isn't)
 * does not matter.  This convention allows us to implement the Lehman and
 * Yao convention that the first down-link pointer is before the first key.
 * See backend/access/nbtree/README for details.
 * ----------
 */
int32 UBTreeCompare(Relation rel, BTScanInsert key, Page page, OffsetNumber offnum, Buffer buf)
{
    TupleDesc itupdesc = RelationGetDescr(rel);
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);

    /*
     * Check tuple has correct number of attributes.
     */
    Assert(UBTreeCheckNatts(rel, key->heapkeyspace, page, offnum));

    /*
     * Force result ">" if target item is first data item on an internal page
     * --- see NOTE above.
     */
    if (!P_ISLEAF(opaque) && offnum == P_FIRSTDATAKEY(opaque))
        return 1;

    ItemId iid = PageGetItemId(page, offnum);
    IndexTuple itup = (IndexTuple)PageGetItem(page, iid);
    int ntupatts = UBTreeTupleGetNAtts(itup, rel);

    /*
     * we must hold write lock when passed buf is valid. This means we need to check whether xmin is
     * valid, and fix activeTupleCount if necessary.
     */
    if (BufferIsValid(buf) && P_ISLEAF(opaque) && !UBTreeTupleIsPivot(itup) &&
        !IndexItemIdIsFrozen(iid) && !ItemIdIsDead(iid)) {
        UBTreeFixActiveTupleCount(rel, buf, opaque, itup, iid);
    }

    /*
     * The scan key is set up with the attribute number associated with each
     * term in the key.  It is important that, if the index is multi-key, the
     * scan contain the first k key attributes, and that they be in order.	If
     * you think about how multi-key ordering works, you'll understand why
     * this is.
     *
     * We don't test for violation of this condition here, however.  The
     * initial setup for the index scan had better have gotten it right (see
     * _bt_first).
     */
    int ncmpkey = Min(ntupatts, key->keysz);
    Assert(key->heapkeyspace || ncmpkey == key->keysz);
    ScanKey scankey = key->scankeys;
    for (int i = 1; i <= ncmpkey; i++, scankey++) {
        Datum datum;
        bool isNull = false;
        int32 result;

        Assert(scankey->sk_attno == i);
        datum = index_getattr(itup, scankey->sk_attno, itupdesc, &isNull);

        if (likely((!(scankey->sk_flags & SK_ISNULL)) && !isNull)) {
            /* btint4cmp / btint8cmp */
            if (scankey->sk_func.fn_oid == BTINT4CMP_OID) {
                if ((int32)datum != (int32)scankey->sk_argument) {
                    result = ((int32)datum > (int32)scankey->sk_argument) ? 1 : -1;
                } else {
                    continue;
                }
            } else if (scankey->sk_func.fn_oid == F_BTINT8CMP) {
                int64 dval = DatumGetInt64(datum);
                int64 kval = DatumGetInt64(scankey->sk_argument);
                if (dval != kval) {
                    result = (dval > kval) ? 1 : -1;
                } else {
                    continue;
                }
            } else {
                result = DatumGetInt32(
                    FunctionCall2Coll(&scankey->sk_func, scankey->sk_collation, datum, scankey->sk_argument));
                if (result == 0)
                    continue;
            }

            if (!(scankey->sk_flags & SK_BT_DESC))
                result = -result;
        } else {
            if (scankey->sk_flags & SK_ISNULL) { /* key is NULL */
                if (isNull) {
                    continue; /* result = 0 since NULL "=" NULL */
                } else if (scankey->sk_flags & SK_BT_NULLS_FIRST) {
                    result = -1; /* NULL "<" NOT_NULL */
                } else
                    result = 1; /* NULL ">" NOT_NULL */
            } else if (isNull) { /* key is NOT_NULL and item is NULL */
                result = (scankey->sk_flags & SK_BT_NULLS_FIRST) ? 1 : -1;
            }
        }

        /* keys are unequal, return the difference */
        return result;
    }

    /*
     * All non-truncated attributes (other than heap TID) were found to be
     * equal.  Treat truncated attributes as minus infinity when scankey has a
     * key attribute value that would otherwise be compared directly.
     *
     * Note: it doesn't matter if ntupatts includes non-key attributes;
     * scankey won't, so explicitly excluding non-key attributes isn't
     * necessary.
     */
    if (key->keysz > ntupatts)
        return 1;

    /*
     * Use the heap TID attribute and scantid to try to break the tie.  The
     * rules are the same as any other key attribute -- only the
     * representation differs.
     */
    ItemPointer heapTid = UBTreeTupleGetHeapTID(itup);
    if (key->scantid == NULL) {
        /*
         * Most searches have a scankey that is considered greater than a
         * truncated pivot tuple if and when the scankey has equal values for
         * attributes up to and including the least significant untruncated
         * attribute in tuple.
         *
         * For example, if an index has the minimum two attributes (single
         * user key attribute, plus heap TID attribute), and a page's high key
         * is ('foo', -inf), and scankey is ('foo', <omitted>), the search
         * will not descend to the page to the left.  The search will descend
         * right instead.  The truncated attribute in pivot tuple means that
         * all non-pivot tuples on the page to the left are strictly < 'foo',
         * so it isn't necessary to descend left.  In other words, search
         * doesn't have to descend left because it isn't interested in a match
         * that has a heap TID value of -inf.
         *
         * However, some searches (pivotsearch searches) actually require that
         * we descend left when this happens.  -inf is treated as a possible
         * match for omitted scankey attribute(s).  This is needed by page
         * deletion, which must re-find leaf pages that are targets for
         * deletion using their high keys.
         *
         * Note: the heap TID part of the test ensures that scankey is being
         * compared to a pivot tuple with one or more truncated key
         * attributes.
         *
         * Note: pg_upgrade'd !heapkeyspace indexes must always descend to the
         * left here, since they have no heap TID attribute (and cannot have
         * any -inf key values in any case, since truncation can only remove
         * non-key attributes).  !heapkeyspace searches must always be
         * prepared to deal with matches on both sides of the pivot once the
         * leaf level is reached.
         */
        if (key->heapkeyspace && !key->pivotsearch &&
            key->keysz == ntupatts && heapTid == NULL)
            return 1;

        /* All provided scankey arguments found to be equal */
        return 0;
    }

    /*
     * Treat truncated heap TID as minus infinity, since scankey has a key
     * attribute value (scantid) that would otherwise be compared directly
     */
    Assert(key->keysz == IndexRelationGetNumberOfKeyAttributes(rel));
    if (heapTid == NULL)
        return 1;

    Assert(ntupatts >= IndexRelationGetNumberOfKeyAttributes(rel));
    int32 tidcmp = ItemPointerCompare(key->scantid, heapTid);
    if (tidcmp > 0 && UBTreeTupleIsPosting(itup)) {
        if (ItemPointerCompare(key->scantid, UBTreeTupleGetMaxHeapTID(itup)) <= 0) {
            return 0;
        }
    }
    return tidcmp;
}

/*
 *	UBTreeFirst() -- Find the first item in a scan.
 *
 *		We need to be clever about the direction of scan, the search
 *		conditions, and the tree ordering.	We find the first item (or,
 *		if backwards scan, the last item) in the tree that satisfies the
 *		qualifications in the scan key.  On success exit, the page containing
 *		the current index tuple is pinned but not locked, and data about
 *		the matching tuple(s) on the page has been loaded into so->currPos.
 *		scan->xs_ctup.t_self is set to the heap TID of the current tuple,
 *		and if requested, scan->xs_itup points to a copy of the index tuple.
 *
 * If there are no matching items in the index, we return FALSE, with no
 * pins or locks held.
 *
 * Note that scan->keyData[], and the so->keyData[] scankey built from it,
 * are both search-type scankeys (see nbtree/README for more about this).
 * Within this routine, we build a temporary insertion-type scankey to use
 * in locating the scan start position.
 */
bool UBTreeFirst(IndexScanDesc scan, ScanDirection dir)
{
    Relation rel = scan->indexRelation;
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    Buffer buf;
    OffsetNumber offnum;
    StrategyNumber strat;
    bool nextkey = false;
    bool goback = false;
    BTScanInsertData inskey;
    ScanKey startKeys[INDEX_MAX_KEYS];
    ScanKeyData notnullkeys[INDEX_MAX_KEYS];
    int keysCount = 0;
    int i;
    StrategyNumber strat_total;
    BTScanPosItem *currItem = NULL;

    pgstat_count_index_scan(rel);

    /*
     * Examine the scan keys and eliminate any redundant keys; also mark the
     * keys that must be matched to continue the scan.
     */
    _bt_preprocess_keys(scan);

    /*
     * Quit now if _bt_preprocess_keys() discovered that the scan keys can
     * never be satisfied (eg, x == 1 AND x > 2).
     */
    if (!so->qual_ok)
        return false;
    if (scan->dop > 1) {
        return UBTreeParallelFirst(scan, dir);
    }

    /* ----------
     * Examine the scan keys to discover where we need to start the scan.
     *
     * We want to identify the keys that can be used as starting boundaries;
     * these are =, >, or >= keys for a forward scan or =, <, <= keys for
     * a backwards scan.  We can use keys for multiple attributes so long as
     * the prior attributes had only =, >= (resp. =, <=) keys.	Once we accept
     * a > or < boundary or find an attribute with no boundary (which can be
     * thought of as the same as "> -infinity"), we can't use keys for any
     * attributes to its right, because it would break our simplistic notion
     * of what initial positioning strategy to use.
     *
     * When the scan keys include cross-type operators, _bt_preprocess_keys
     * may not be able to eliminate redundant keys; in such cases we will
     * arbitrarily pick a usable one for each attribute.  This is correct
     * but possibly not optimal behavior.  (For example, with keys like
     * "x >= 4 AND x >= 5" we would elect to scan starting at x=4 when
     * x=5 would be more efficient.)  Since the situation only arises given
     * a poorly-worded query plus an incomplete opfamily, live with it.
     *
     * When both equality and inequality keys appear for a single attribute
     * (again, only possible when cross-type operators appear), we *must*
     * select one of the equality keys for the starting point, because
     * _bt_checkkeys() will stop the scan as soon as an equality qual fails.
     * For example, if we have keys like "x >= 4 AND x = 10" and we elect to
     * start at x=4, we will fail and stop before reaching x=10.  If multiple
     * equality quals survive preprocessing, however, it doesn't matter which
     * one we use --- by definition, they are either redundant or
     * contradictory.
     *
     * Any regular (not SK_SEARCHNULL) key implies a NOT NULL qualifier.
     * If the index stores nulls at the end of the index we'll be starting
     * from, and we have no boundary key for the column (which means the key
     * we deduced NOT NULL from is an inequality key that constrains the other
     * end of the index), then we cons up an explicit SK_SEARCHNOTNULL key to
     * use as a boundary key.  If we didn't do this, we might find ourselves
     * traversing a lot of null entries at the start of the scan.
     *
     * In this loop, row-comparison keys are treated the same as keys on their
     * first (leftmost) columns.  We'll add on lower-order columns of the row
     * comparison below, if possible.
     *
     * The selected scan keys (at most one per index column) are remembered by
     * storing their addresses into the local startKeys[] array.
     * ----------
     */
    strat_total = BTEqualStrategyNumber;
    if (so->numberOfKeys > 0) {
        AttrNumber curattr;
        ScanKey chosen;
        ScanKey impliesNN;
        ScanKey cur;

        /*
         * chosen is the so-far-chosen key for the current attribute, if any.
         * We don't cast the decision in stone until we reach keys for the
         * next attribute.
         */
        curattr = 1;
        chosen = NULL;
        /* Also remember any scankey that implies a NOT NULL constraint */
        impliesNN = NULL;

        /*
         * Loop iterates from 0 to numberOfKeys inclusive; we use the last
         * pass to handle after-last-key processing.  Actual exit from the
         * loop is at one of the "break" statements below.
         */
        for (cur = so->keyData, i = 0;; cur++, i++) {
            if (i >= so->numberOfKeys || cur->sk_attno != curattr) {
                /*
                 * Done looking at keys for curattr.  If we didn't find a
                 * usable boundary key, see if we can deduce a NOT NULL key.
                 */
                if (chosen == NULL && impliesNN != NULL &&
                    ((impliesNN->sk_flags & SK_BT_NULLS_FIRST) ? ScanDirectionIsForward(dir) :
                    ScanDirectionIsBackward(dir))) {
                    /* Yes, so build the key in notnullkeys[keysCount] */
                    chosen = &notnullkeys[keysCount];
                    ScanKeyEntryInitialize(chosen,
                                           (SK_SEARCHNOTNULL | SK_ISNULL |
                                            (impliesNN->sk_flags & (SK_BT_DESC | SK_BT_NULLS_FIRST))),
                                           curattr,
                                           ((impliesNN->sk_flags & SK_BT_NULLS_FIRST) ? BTGreaterStrategyNumber
                                                                                      : BTLessStrategyNumber),
                                           InvalidOid, InvalidOid, InvalidOid, (Datum)0);
                }

                /*
                 * If we still didn't find a usable boundary key, quit; else
                 * save the boundary key pointer in startKeys.
                 */
                if (chosen == NULL)
                    break;
                startKeys[keysCount++] = chosen;

                /*
                 * Adjust strat_total, and quit if we have stored a > or <
                 * key.
                 */
                strat = chosen->sk_strategy;
                if (strat != BTEqualStrategyNumber) {
                    strat_total = strat;
                    if (strat == BTGreaterStrategyNumber || strat == BTLessStrategyNumber)
                        break;
                }

                /*
                 * Done if that was the last attribute, or if next key is not
                 * in sequence (implying no boundary key is available for the
                 * next attribute).
                 */
                if (i >= so->numberOfKeys || cur->sk_attno != curattr + 1)
                    break;

                /*
                 * Reset for next attr.
                 */
                curattr = cur->sk_attno;
                chosen = NULL;
                impliesNN = NULL;
            }

            /*
             * Can we use this key as a starting boundary for this attr?
             *
             * If not, does it imply a NOT NULL constraint?  (Because
             * SK_SEARCHNULL keys are always assigned BTEqualStrategyNumber,
             * *any* inequality key works for that; we need not test.)
             */
            switch (cur->sk_strategy) {
                case BTLessStrategyNumber:
                case BTLessEqualStrategyNumber:
                    if (chosen == NULL) {
                        if (ScanDirectionIsBackward(dir))
                            chosen = cur;
                        else
                            impliesNN = cur;
                    }
                    break;
                case BTEqualStrategyNumber:
                    /* override any non-equality choice */
                    chosen = cur;
                    break;
                case BTGreaterEqualStrategyNumber:
                case BTGreaterStrategyNumber:
                    if (chosen == NULL) {
                        if (ScanDirectionIsForward(dir))
                            chosen = cur;
                        else
                            impliesNN = cur;
                    }
                    break;
                default:
                    break;
            }
        }
    }

    /*
     * If we found no usable boundary keys, we have to start from one end of
     * the tree.  Walk down that edge to the first or last key, and scan from
     * there.
     */
    if (keysCount == 0)
        return UBTreeEndPoint(scan, dir);

    /*
     * We want to start the scan somewhere within the index.  Set up an
     * insertion scankey we can use to search for the boundary point we
     * identified above.  The insertion scankey is built in the local
     * scankeys[] array, using the keys identified by startKeys[].
     */
    Assert(keysCount <= INDEX_MAX_KEYS);
    for (i = 0; i < keysCount; i++) {
        ScanKey cur = startKeys[i];
        errno_t rc;

        Assert(cur->sk_attno == i + 1);

        if (cur->sk_flags & SK_ROW_HEADER) {
            /*
             * Row comparison header: look to the first row member instead.
             *
             * The member scankeys are already in insertion format (ie, they
             * have sk_func = 3-way-comparison function), but we have to watch
             * out for nulls, which _bt_preprocess_keys didn't check. A null
             * in the first row member makes the condition unmatchable, just
             * like qual_ok = false.
             */
            ScanKey subkey = (ScanKey)DatumGetPointer(cur->sk_argument);
            Assert(subkey->sk_flags & SK_ROW_MEMBER);
            if (subkey->sk_flags & SK_ISNULL)
                return false;
            rc = memcpy_s(inskey.scankeys + i, sizeof(ScanKeyData), subkey, sizeof(ScanKeyData));
            securec_check(rc, "\0", "\0");

            /*
             * If the row comparison is the last positioning key we accepted,
             * try to add additional keys from the lower-order row members.
             * (If we accepted independent conditions on additional index
             * columns, we use those instead --- doesn't seem worth trying to
             * determine which is more restrictive.)  Note that this is OK
             * even if the row comparison is of ">" or "<" type, because the
             * condition applied to all but the last row member is effectively
             * ">=" or "<=", and so the extra keys don't break the positioning
             * scheme.	But, by the same token, if we aren't able to use all
             * the row members, then the part of the row comparison that we
             * did use has to be treated as just a ">=" or "<=" condition, and
             * so we'd better adjust strat_total accordingly.
             */
            if (i == keysCount - 1) {
                bool used_all_subkeys = false;

                Assert(!(subkey->sk_flags & SK_ROW_END));
                for (;;) {
                    subkey++;
                    Assert(subkey->sk_flags & SK_ROW_MEMBER);
                    if (subkey->sk_attno != keysCount + 1)
                        break; /* out-of-sequence, can't use it */
                    if (subkey->sk_strategy != cur->sk_strategy)
                        break; /* wrong direction, can't use it */
                    if (subkey->sk_flags & SK_ISNULL)
                        break; /* can't use null keys */
                    Assert(keysCount < INDEX_MAX_KEYS);
                    rc = memcpy_s(inskey.scankeys + keysCount, sizeof(ScanKeyData), subkey, sizeof(ScanKeyData));
                    securec_check(rc, "\0", "\0");
                    keysCount++;
                    if (subkey->sk_flags & SK_ROW_END) {
                        used_all_subkeys = true;
                        break;
                    }
                }
                if (!used_all_subkeys) {
                    switch (strat_total) {
                        case BTLessStrategyNumber:
                            strat_total = BTLessEqualStrategyNumber;
                            break;
                        case BTGreaterStrategyNumber:
                            strat_total = BTGreaterEqualStrategyNumber;
                            break;
                        default:
                            break;
                    }
                }
                break; /* done with outer loop */
            }
        } else {
            /*
             * Ordinary comparison key.  Transform the search-style scan key
             * to an insertion scan key by replacing the sk_func with the
             * appropriate btree comparison function.
             *
             * If scankey operator is not a cross-type comparison, we can use
             * the cached comparison function; otherwise gotta look it up in
             * the catalogs.  (That can't lead to infinite recursion, since no
             * indexscan initiated by syscache lookup will use cross-data-type
             * operators.)
             *
             * We support the convention that sk_subtype == InvalidOid means
             * the opclass input type; this is a hack to simplify life for ScanKeyInit().
             */
            if (cur->sk_subtype == rel->rd_opcintype[i] || cur->sk_subtype == InvalidOid) {
                FmgrInfo *procinfo = NULL;

                procinfo = index_getprocinfo(rel, cur->sk_attno, BTORDER_PROC);
                ScanKeyEntryInitializeWithInfo(inskey.scankeys + i, cur->sk_flags, cur->sk_attno, InvalidStrategy,
                                               cur->sk_subtype, cur->sk_collation, procinfo, cur->sk_argument);
            } else {
                RegProcedure cmp_proc;

                cmp_proc = get_opfamily_proc(rel->rd_opfamily[i], rel->rd_opcintype[i], cur->sk_subtype, BTORDER_PROC);
                if (SECUREC_UNLIKELY(!RegProcedureIsValid(cmp_proc)))
                    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                            errmsg("missing support function %d(%u,%u) for attribute %d of index \"%s\"",
                                   BTORDER_PROC, rel->rd_opcintype[i], cur->sk_subtype, cur->sk_attno,
                                   RelationGetRelationName(rel))));
                ScanKeyEntryInitialize(inskey.scankeys + i, cur->sk_flags, cur->sk_attno, InvalidStrategy,
                                       cur->sk_subtype, cur->sk_collation, cmp_proc, cur->sk_argument);
            }
        }
    }

    /* ----------
     * Examine the selected initial-positioning strategy to determine exactly
     * where we need to start the scan, and set flag variables to control the
     * code below.
     *
     * If nextkey = false, _bt_search and _bt_binsrch will locate the first
     * item >= scan key.  If nextkey = true, they will locate the first
     * item > scan key.
     *
     * If goback = true, we will then step back one item, while if
     * goback = false, we will start the scan on the located item.
     * ----------
     */
    switch (strat_total) {
        case BTLessStrategyNumber:

            /*
             * Find first item >= scankey, then back up one to arrive at last
             * item < scankey.	(Note: this positioning strategy is only used
             * for a backward scan, so that is always the correct starting
             * position.)
             */
            nextkey = false;
            goback = true;
            break;

        case BTLessEqualStrategyNumber:

            /*
             * Find first item > scankey, then back up one to arrive at last
             * item <= scankey.  (Note: this positioning strategy is only used
             * for a backward scan, so that is always the correct starting
             * position.)
             */
            nextkey = true;
            goback = true;
            break;

        case BTEqualStrategyNumber:

            /*
             * If a backward scan was specified, need to start with last equal
             * item not first one.
             */
            if (ScanDirectionIsBackward(dir)) {
                /*
                 * This is the same as the <= strategy.  We will check at the
                 * end whether the found item is actually =.
                 */
                nextkey = true;
                goback = true;
            } else {
                /*
                 * This is the same as the >= strategy.  We will check at the
                 * end whether the found item is actually =.
                 */
                nextkey = false;
                goback = false;
            }
            break;

        case BTGreaterEqualStrategyNumber:

            /*
             * Find first item >= scankey.	(This is only used for forward
             * scans.)
             */
            nextkey = false;
            goback = false;
            break;

        case BTGreaterStrategyNumber:

            /*
             * Find first item > scankey.  (This is only used for forward
             * scans.)
             */
            nextkey = true;
            goback = false;
            break;

        default:
            /* can't get here, but keep compiler quiet */
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                    errmsg("unrecognized strat_total: %d in index \"%s\"",
                           (int)strat_total, RelationGetRelationName(scan->indexRelation))));
            return false;
    }

    /* Initialize remaining insertion scan key fields */
    inskey.heapkeyspace = true; /* ubtree always take TID as tie-breaker */

    inskey.anynullkeys = false; /* unused */
    inskey.nextkey = nextkey;
    inskey.pivotsearch = false;
    inskey.graphint8 = false;
    inskey.scantid = NULL;
    inskey.keysz = keysCount;

    /*
     * Use the manufactured insertion scan key to descend the tree and
     * position ourselves on the target leaf page.
     */
    if (keysCount == 1 && IndexRelationGetNumberOfKeyAttributes(rel) == 1 &&
        TupleDescAttr(RelationGetDescr(rel), 0)->atttypid == INT8OID &&
        inskey.heapkeyspace && !inskey.nextkey && !goback &&
        inskey.scantid == NULL && inskey.scankeys[0].sk_attno == 1 &&
        !(inskey.scankeys[0].sk_flags & (SK_ISNULL | SK_BT_DESC)) &&
        inskey.scankeys[0].sk_func.fn_oid == F_BTINT8CMP &&
        scan->parallelScan == NULL && scan->dop <= 1 && ScanDirectionIsForward(dir)) {
        inskey.graphint8 = true;
        if (so->graph_route_enabled && so->numArrayKeys == 1 &&
            so->arrayKeys[0].scan_key == 0 &&
            scan->xs_snapshot != NULL && IsMVCCSnapshot(scan->xs_snapshot) &&
            (scan->xs_snapshot->active_count > 0 || scan->xs_snapshot->regd_count > 0)) {
            (void)UBTreeSearchHint(rel, &inskey, &buf, BT_READ, false,
                                   so->graph_seek_hints, scan, InvalidBlockNumber);
            goto graph_search_done;
        }
        /* Persistent session-scoped multi-page L1 route cache for repeated single-key int8 probes. */
        if (so->numArrayKeys == 0 && scan->xs_snapshot != NULL &&
            scan->xs_snapshot->satisfies == SNAPSHOT_MVCC) {
            if (so->graph_l1_cache == NULL) {
                so->graph_l1_cache = (BTGraphL1Cache *)GgcSessionUbtL1CacheGet(&rel->rd_node);
            }
            buf = ubt_seek_leaf_int8_l1(rel, &inskey, so->graph_l1_cache,
                                        DatumGetInt64(inskey.scankeys[0].sk_argument),
                                        RelationGetNumberOfBlocks(rel));
            goto graph_search_done;
        }
    }
    if (so->graph_seek_hints != NULL && so->numArrayKeys > 0 &&
        scan->parallelScan == NULL && scan->dop <= 1 && ScanDirectionIsForward(dir)) {
        (void)UBTreeSearchHint(rel, &inskey, &buf, BT_READ, false,
                               so->graph_seek_hints, NULL, InvalidBlockNumber);
    } else {
        (void)UBTreeSearch(rel, &inskey, &buf, BT_READ, false);
    }

graph_search_done:

    /*
     * remember which buffer we have pinned, if any
     */
    so->currPos.buf = buf;

    if (!BufferIsValid(buf)) {
        /*
         * We only get here if the index is completely empty. Lock relation
         * because nothing finer to lock exists.
         */
        PredicateLockRelation(rel, scan->xs_snapshot);
        return false;
    } else if (unlikely(IsolationIsSerializable())) {
        PredicateLockPage(rel, BufferGetBlockNumber(buf), scan->xs_snapshot);
    }

    /* initialize moreLeft/moreRight appropriately for scan direction */
    if (ScanDirectionIsForward(dir)) {
        so->currPos.moreLeft = false;
        so->currPos.moreRight = true;
    } else {
        so->currPos.moreLeft = true;
        so->currPos.moreRight = false;
    }
    so->numKilled = 0;      /* just paranoia */
    so->markItemIndex = -1; /* ditto */

    /* position to the precise item on the page */
    offnum = UBTreeBinarySearch(rel, &inskey, buf, false);

    /*
     * If nextkey = false, we are positioned at the first item >= scan key, or
     * possibly at the end of a page on which all the existing items are less
     * than the scan key and we know that everything on later pages is greater
     * than or equal to scan key.
     *
     * If nextkey = true, we are positioned at the first item > scan key, or
     * possibly at the end of a page on which all the existing items are less
     * than or equal to the scan key and we know that everything on later
     * pages is greater than scan key.
     *
     * The actually desired starting point is either this item or the prior
     * one, or in the end-of-page case it's the first item on the next page or
     * the last item on this page.	Adjust the starting offset if needed. (If
     * this results in an offset before the first item or after the last one,
     * _bt_readpage will report no items found, and then we'll step to the
     * next page as needed.)
     */
    if (goback)
        offnum = OffsetNumberPrev(offnum);

    /*
     * Now load data from the first page of the scan.
     */
    if (!UBTreeReadPage(scan, dir, offnum)) {
        /*
         * There's no actually-matching data on this page.  Try to advance to
         * the next page.  Return false if there's no matching data at all.
         */
        if (!UBTreeStepPage(scan, dir))
            return false;
    }

    /* Drop the lock, but not pin, on the current page */
    LockBuffer(so->currPos.buf, BUFFER_LOCK_UNLOCK);

    /* OK, itemIndex says what to return */
    currItem = &so->currPos.items[so->currPos.itemIndex];

    scan->xs_ctup.t_self = currItem->heapTid;
    scan->xs_recheck_itup = false;
    if (scan->xs_want_itup || currItem->needRecheck) {
        /* in this case, currTuples and tupleOffset must be valid. */
        Assert(so->currTuples != NULL && currItem->tupleOffset != INVALID_TUPLE_OFFSET);
        scan->xs_itup = (IndexTuple)(so->currTuples + currItem->tupleOffset);
        /* if we can't tell whether this tuple is visible with out CID, we must fetch UHeapTuple to recheck. */
        scan->xs_recheck_itup = currItem->needRecheck;
    }

    if (scan->xs_want_ext_oid && GPIScanCheckPartOid(scan->xs_gpi_scan, currItem->partitionOid)) {
        GPISetCurrPartOid(scan->xs_gpi_scan, currItem->partitionOid);
    }

    return true;
}

/*
 *	UBTreeNext() -- Get the next item in a scan.
 *
 *		On entry, so->currPos describes the current page, which is pinned
 *		but not locked, and so->currPos.itemIndex identifies which item was
 *		previously returned.
 *
 *		On successful exit, scan->xs_ctup.t_self is set to the TID of the
 *		next heap tuple, and if requested, scan->xs_itup points to a copy of
 *		the index tuple.  so->currPos is updated as needed.
 *
 *		On failure exit (no more tuples), we release pin and set
 *		so->currPos.buf to InvalidBuffer.
 */
bool UBTreeNext(IndexScanDesc scan, ScanDirection dir)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    BTScanPosItem *currItem = NULL;

    /*
     * Advance to next tuple on current page; or if there's no more, try to
     * step to the next page with data.
     */
    if (ScanDirectionIsForward(dir)) {
        if (++so->currPos.itemIndex > so->currPos.lastItem) {
            /* We must acquire lock before applying _bt_steppage */
            Assert(BufferIsValid(so->currPos.buf));
            LockBuffer(so->currPos.buf, BT_READ);
            if (!UBTreeStepPage(scan, dir))
                return false;
            /* Drop the lock, but not pin, on the new page */
            LockBuffer(so->currPos.buf, BUFFER_LOCK_UNLOCK);
        }
    } else {
        if (--so->currPos.itemIndex < so->currPos.firstItem) {
            /* We must acquire lock before applying _bt_steppage */
            Assert(BufferIsValid(so->currPos.buf));
            LockBuffer(so->currPos.buf, BT_READ);
            if (!UBTreeStepPage(scan, dir))
                return false;
            /* Drop the lock, but not pin, on the new page */
            LockBuffer(so->currPos.buf, BUFFER_LOCK_UNLOCK);
        }
    }

    /* OK, itemIndex says what to return */
    currItem = &so->currPos.items[so->currPos.itemIndex];

    scan->xs_ctup.t_self = currItem->heapTid;
    scan->xs_recheck_itup = false;
    if (scan->xs_want_itup || currItem->needRecheck) {
        /* in this case, currTuples and tupleOffset must be valid. */
        Assert(so->currTuples != NULL && currItem->tupleOffset != INVALID_TUPLE_OFFSET);
        scan->xs_itup = (IndexTuple)(so->currTuples + currItem->tupleOffset);
        /* if we can't tell whether this tuple is visible with out CID, we must fetch UHeapTuple to recheck. */
        scan->xs_recheck_itup = currItem->needRecheck;
    }

    if (scan->xs_want_ext_oid && GPIScanCheckPartOid(scan->xs_gpi_scan, currItem->partitionOid)) {
        GPISetCurrPartOid(scan->xs_gpi_scan, currItem->partitionOid);
    }

    return true;
}

void UBTreeTraceTuple(IndexScanDesc scan, OffsetNumber offnum, bool isVisible, bool isHikey)
{
    Relation rel = scan->indexRelation;
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    if (scan->xs_sampling_scan) {
        return; /* we don't trace tuple when sampling */
    }

    Buffer buf = so->currPos.buf;
    Page page = BufferGetPage(buf);
    ItemId iid = PageGetItemId(page, offnum);
    IndexTuple itup = (IndexTuple)PageGetItem(page, iid);

    if (!so->isPageInfoLogged) {
        ereport(INFO, (errmsg("Index Trace Page: rel \"%s\", oid %u, blkno %u",
                              RelationGetRelationName(rel), rel->rd_id, BufferGetBlockNumber(buf))));
        so->isPageInfoLogged = true;
    }

    /* part 1: tuple info */
    StringInfo tupleInfo = makeStringInfo();
    if (u_sess->attr.attr_storage.enable_log_tuple && !isHikey) {
        Datum values[INDEX_MAX_KEYS];
        bool isnull[INDEX_MAX_KEYS];
        index_deform_tuple(itup, RelationGetDescr(rel), values, isnull);
        char *keyDesc = BuildIndexValueDescription(rel, values, isnull);

        appendStringInfo(tupleInfo, "Tuple %s, ", keyDesc ? keyDesc : "(Unknown)");
    }

    /* part 2: state info */
    char *stateStr = NULL;
    if (isHikey) {
        stateStr = "HIKEY";
    } else if (ItemIdIsDead(iid)) {
        stateStr = "DEAD";
    } else if (IndexItemIdIsFrozen(iid)) {
        stateStr = "XMIN_FROZEN";
    } else {
        stateStr = "NORMAL";
    }

    /* part 4: partOid */
    Oid partOid = InvalidOid;
    if (RelationIsGlobalIndex(rel) && !isHikey) {
        bool isnull = false;
        AttrNumber partitionOidAttr = IndexRelationGetNumberOfAttributes(rel);
        TupleDesc tupdesc = RelationGetDescr(rel);
        partOid = DatumGetUInt32(index_getattr(itup, partitionOidAttr, tupdesc, &isnull));
        if (isnull) {
            partOid = InvalidOid;
        }
    }

    /* part 5: transaction info */
    TransactionId xmin = InvalidTransactionId;
    TransactionId xmax = InvalidTransactionId;
    if (!UBTreeTupleIsPivot(itup)) {
        UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
        xmin = ShortTransactionIdToNormal(opaque->xid_base, uxid->xmin);
        xmax = ShortTransactionIdToNormal(opaque->xid_base, uxid->xmax);
    }

    ereport(INFO, (errmsg("%sOffset %u, State %s, TID (%u, %u), partOid %u, xmin/xmax %lu/%lu, %s",
                          tupleInfo->data, offnum, stateStr, ItemPointerGetBlockNumber(&itup->t_tid),
                          ItemPointerGetOffsetNumber(&itup->t_tid), partOid, xmin, xmax,
                          isVisible ? "Visible" : "Invisible")));
    DestroyStringInfo(tupleInfo);
}

static void UBTreeTraceTupleInRange(IndexScanDesc scan, ScanDirection dir, OffsetNumber startOff, OffsetNumber endOff)
{
    if (u_sess->attr.attr_storage.index_trace_level < TRACE_SHOWHIKEY) {
        return;
    }

    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    Page page = BufferGetPage(so->currPos.buf);
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    if (!P_RIGHTMOST(opaque) && startOff == P_HIKEY && startOff == endOff) {
        UBTreeTraceTuple(scan, P_HIKEY, false, true);
        return; /* we are done */
    }

    if (u_sess->attr.attr_storage.index_trace_level < TRACE_ALL) {
        return;
    }

    bool ignore1 = false;
    bool ignore2 = false;
    if (ScanDirectionIsForward(dir)) {
        for (OffsetNumber curOff = startOff; curOff <= endOff; curOff = OffsetNumberNext(curOff)) {
            UBTreeCheckKeys(scan, page, curOff, dir, &ignore1, &ignore2);
        }
    } else {
        for (OffsetNumber curOff = startOff; curOff >= endOff; curOff = OffsetNumberPrev(curOff)) {
            UBTreeCheckKeys(scan, page, curOff, dir, &ignore1, &ignore2);
        }
    }
}

/*
 *	UBTreeReadPage() -- Load data from current index page into so->currPos
 *
 * Caller must have pinned and read-locked so->currPos.buf; the buffer's state
 * is not changed here.  Also, currPos.moreLeft and moreRight must be valid;
 * they are updated as appropriate.  All other fields of so->currPos are
 * initialized from scratch here.
 *
 * We scan the current page starting at offnum and moving in the indicated
 * direction.  All items matching the scan keys are loaded into currPos.items.
 * moreLeft or moreRight (as appropriate) is cleared if _bt_checkkeys reports
 * that there can be no more matching tuples in the current scan direction.
 *
 * Returns true if any matching items found on the page, false if none.
 */
bool UBTreeReadPage(IndexScanDesc scan, ScanDirection dir, OffsetNumber offnum)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    Page page;
    UBTPageOpaqueInternal opaque;
    OffsetNumber minoff;
    OffsetNumber maxoff;
    int itemIndex;
    IndexTuple itup;
    bool continuescan = true;
    TupleDesc tupdesc;
    AttrNumber PartitionOidAttr;
    Oid partOid = InvalidOid;
    Oid heapOid = IndexScanGetPartHeapOid(scan);
    TransactionId xidBase;
    bool isnull = false;

    tupdesc = RelationGetDescr(scan->indexRelation);
    PartitionOidAttr = IndexRelationGetNumberOfAttributes(scan->indexRelation);

    /* we must have the buffer pinned and locked */
    Assert(BufferIsValid(so->currPos.buf));

    page = BufferGetPage(so->currPos.buf);
    opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    minoff = P_FIRSTDATAKEY(opaque);
    maxoff = PageGetMaxOffsetNumber(page);
    xidBase = opaque->xid_base;

    /*
     * we must save the page's right-link while scanning it; this tells us
     * where to step right to after we're done with these items.  There is no
     * corresponding need for the left-link, since splits always go right.
     */
    so->currPos.nextPage = opaque->btpo_next;

    /* initialize tuple workspace to empty */
    so->currPos.nextTupleOffset = 0;

    so->currPos.xid_base = xidBase;

    so->isPageInfoLogged = false;

    /* log the HIKEY before we scan tuples */
    if (!P_RIGHTMOST(opaque)) {
        UBTreeTraceTupleInRange(scan, dir, P_HIKEY, P_HIKEY);
    }
    UBTreePostingLayout postingLayout;
    bool hasPostingLayout = false;
    int tupleLimit = so->currTuplesSize > 0 ? (int)so->currTuplesSize : BLCKSZ;

    if (ScanDirectionIsForward(dir)) {
        /* load items[] in ascending order */
        itemIndex = 0;

        offnum = Max(offnum, minoff);

        /* try to log front tuples */
        UBTreeTraceTupleInRange(scan, dir, minoff, OffsetNumberPrev(offnum));

        /*
         * Same-leaf-page multi-key SAOP fast path for sorted graph frontier batches:
         * When multiple ascending int8 array keys fall on this already read-locked
         * leaf page (<= P_HIKEY, or any remaining key on the rightmost leaf), advance
         * right across the page via inline int8 gallop/binary-search instead of
         * unpinning and re-descending from the B-tree root for every single key.
         */
        bool mvcc_fast = (scan->xs_snapshot != NULL &&
            scan->xs_snapshot->satisfies == SNAPSHOT_MVCC &&
            !(u_sess->attr.attr_common.XactReadOnly && u_sess->attr.attr_storage.enable_show_any_tuples) &&
            u_sess->attr.attr_storage.index_trace_level < TRACE_NORMAL &&
            !so->xs_want_xid && !scan->xs_want_ext_oid);
        bool page_all_frozen = mvcc_fast && P_ALL_FROZEN(opaque);
        bool single_int8_eq = mvcc_fast &&
            so->numberOfKeys == 1 &&
            TupleDescAttr(tupdesc, 0)->atttypid == INT8OID &&
            so->keyData[0].sk_attno == 1 &&
            so->keyData[0].sk_strategy == BTEqualStrategyNumber &&
            (so->keyData[0].sk_flags & SK_BT_REQFWD) != 0 &&
            !(so->keyData[0].sk_flags & (SK_ISNULL | SK_BT_DESC | SK_ROW_HEADER)) &&
            so->keyData[0].sk_func.fn_oid == F_INT8EQ;
        bool same_page_saop = so->graph_int8_enabled &&
            so->numArrayKeys == 1 && so->numberOfKeys == 1 &&
            !so->xs_want_xid && !scan->xs_want_ext_oid &&
            scan->parallelScan == NULL && scan->dop <= 1 &&
            IndexRelationGetNumberOfKeyAttributes(scan->indexRelation) == 1 &&
            TupleDescAttr(tupdesc, 0)->atttypid == INT8OID &&
            so->keyData[0].sk_attno == 1 &&
            so->keyData[0].sk_strategy == BTEqualStrategyNumber &&
            (so->keyData[0].sk_flags & SK_BT_REQFWD) != 0 &&
            !(so->keyData[0].sk_flags & (SK_ISNULL | SK_BT_DESC | SK_ROW_HEADER)) &&
            so->keyData[0].sk_func.fn_oid == F_INT8EQ &&
            so->arrayKeys[0].scan_key == 0 &&
            so->arrayKeys[0].num_elems > 1 &&
            u_sess->attr.attr_storage.index_trace_level < TRACE_ALL;
        bool has_hikey = !P_RIGHTMOST(opaque);
        int64 hikey_val = 0;
        if (same_page_saop && has_hikey) {
            IndexTuple hikey = (IndexTuple)PageGetItem(page, PageGetItemId(page, P_HIKEY));
            if (UBTreeTupleGetNAtts(hikey, scan->indexRelation) < 1 || IndexTupleHasNulls(hikey)) {
                same_page_saop = false;
            } else {
                memcpy(&hikey_val, (char *)hikey + MAXALIGN(sizeof(IndexTupleData)), sizeof(hikey_val));
            }
        }

        if (same_page_saop) {
            BTArrayKeyInfo *array = &so->arrayKeys[0];
            int64 cur_val = DatumGetInt64(so->keyData[0].sk_argument);
            ShortTransactionId cached_vis_xmin = InvalidTransactionId;

            for (;;) {
                continuescan = true;
                while (offnum <= maxoff) {
                    ItemId iid = PageGetItemId(page, offnum);
                    if (unlikely(!page_all_frozen && ItemIdIsDead(iid) && scan->ignore_killed_tuples)) {
                        if (offnum < maxoff) {
                            offnum = OffsetNumberNext(offnum);
                            continue;
                        }
                        bool needRecheck = false;
                        (void)UBTreeCheckKeys(scan, page, offnum, dir, &continuescan, &needRecheck);
                        if (continuescan) {
                            offnum = OffsetNumberNext(offnum);
                        }
                        break;
                    }
                    itup = (IndexTuple)PageGetItem(page, iid);
                    if (likely(!IndexTupleHasNulls(itup))) {
                        int64 attr;
                        memcpy(&attr, (char *)itup + MAXALIGN(sizeof(IndexTupleData)), sizeof(attr));
                        if (attr != cur_val) {
                            if (attr > cur_val) {
                                continuescan = false;
                                break;
                            }
                            offnum = OffsetNumberNext(offnum);
                            continue;
                        }
                        if (likely(page_all_frozen)) {
                            if (UBTreeTupleIsPosting(itup)) {
                                ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                                    heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout);
                            } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                                ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                                itemIndex++;
                            }
                            offnum = OffsetNumberNext(offnum);
                            continue;
                        }
                        if (likely(mvcc_fast && !ItemIdIsDead(iid))) {
                            UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                            if (likely(uxid->xmax == InvalidTransactionId &&
                                       (IndexItemIdIsFrozen(iid) ||
                                        (uxid->xmin != InvalidTransactionId && uxid->xmin == cached_vis_xmin)))) {
                                if (UBTreeTupleIsPosting(itup)) {
                                    ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                                        heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout);
                                } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                                    ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                                    itemIndex++;
                                }
                                offnum = OffsetNumberNext(offnum);
                                continue;
                            }
                        }
                    }
                    bool needRecheck = false;
                    itup = UBTreeCheckKeys(scan, page, offnum, dir, &continuescan, &needRecheck);
                    if (itup != NULL) {
                        if (UBTreeTupleIsPosting(itup)) {
                            if (!needRecheck && mvcc_fast && !ItemIdIsDead(iid)) {
                                UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                                if (uxid->xmax == InvalidTransactionId && uxid->xmin != InvalidTransactionId) {
                                    cached_vis_xmin = uxid->xmin;
                                }
                            }
                            ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                                heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout, needRecheck);
                        } else if (!needRecheck && mvcc_fast && !ItemIdIsDead(iid)) {
                            UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                            if (uxid->xmax == InvalidTransactionId && uxid->xmin != InvalidTransactionId) {
                                cached_vis_xmin = uxid->xmin;
                            }
                            if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                                ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                                itemIndex++;
                            }
                        } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                            UBTreeSaveItem(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup, needRecheck);
                            itemIndex++;
                        }
                    }
                    if (!continuescan) {
                        break;
                    }
                    offnum = OffsetNumberNext(offnum);
                }

                /*
                 * Check if cur_val itself may continue onto btpo_next:
                 * Only possible when offnum ran past maxoff AND !rightmost AND cur_val == hikey_val.
                 */
                if (offnum > maxoff && has_hikey && cur_val >= hikey_val) {
                    /* Leave cur_elem unchanged and moreRight = true so UBTreeStepPage continues cur_val. */
                    break;
                }

                /* cur_val is completely finished on this leaf page. Try next ascending array key on same page. */
                if (array->cur_elem + 1 < array->num_elems &&
                    itemIndex < MAX_TIDS_PER_BTREE_PAGE - 256 &&
                    (!scan->xs_want_itup ||
                     so->currPos.nextTupleOffset + (int)UBTDefaultMaxItemSize * 2 < tupleLimit)) {
                    int64 next_val = DatumGetInt64(array->elem_values[array->cur_elem + 1]);
                    if (next_val > cur_val && (!has_hikey || next_val <= hikey_val)) {
                        array->cur_elem++;
                        so->arrayKeyData[0].sk_argument = array->elem_values[array->cur_elem];
                        so->keyData[0].sk_argument = array->elem_values[array->cur_elem];
                        cur_val = next_val;

                        /* If offnum is still within the page, gallop + binary-search forward to first tuple >= cur_val. */
                        if (offnum <= maxoff) {
                            OffsetNumber lo = offnum;
                            OffsetNumber hi = maxoff + 1;
                            uint32 step = 1;
                            while (lo < hi) {
                                OffsetNumber probe = (OffsetNumber)Min((uint32)offnum + step, (uint32)hi - 1);
                                IndexTuple pitup = (IndexTuple)PageGetItem(page, PageGetItemId(page, probe));
                                if (IndexTupleHasNulls(pitup) || ubt_compare_int8_tuple(cur_val, pitup) <= 0) {
                                    hi = probe;
                                    break;
                                }
                                lo = probe + 1;
                                step *= 2;
                            }
                            while (lo < hi) {
                                OffsetNumber mid = (uint16)((lo + hi) >> 1);
                                IndexTuple mitup = (IndexTuple)PageGetItem(page, PageGetItemId(page, mid));
                                if (!IndexTupleHasNulls(mitup) && ubt_compare_int8_tuple(cur_val, mitup) >= 1) {
                                    lo = mid + 1;
                                } else {
                                    hi = mid;
                                }
                            }
                            offnum = lo;
                        }
                        continue;
                    }
                }
                /* No more array keys on this page (or tuple buffer nearly full). */
                so->currPos.moreRight = false;
                break;
            }
        } else if (single_int8_eq) {
            int64 cur_val = DatumGetInt64(so->keyData[0].sk_argument);
            ShortTransactionId cached_vis_xmin = InvalidTransactionId;

            while (offnum <= maxoff) {
                ItemId iid = PageGetItemId(page, offnum);
                if (unlikely(!page_all_frozen && ItemIdIsDead(iid) && scan->ignore_killed_tuples)) {
                    if (offnum < maxoff) {
                        offnum = OffsetNumberNext(offnum);
                        continue;
                    }
                    bool needRecheck = false;
                    (void)UBTreeCheckKeys(scan, page, offnum, dir, &continuescan, &needRecheck);
                    if (!continuescan) {
                        so->currPos.moreRight = false;
                    }
                    break;
                }
                itup = (IndexTuple)PageGetItem(page, iid);
                if (likely(!IndexTupleHasNulls(itup))) {
                    int64 attr;
                    memcpy(&attr, (char *)itup + MAXALIGN(sizeof(IndexTupleData)), sizeof(attr));
                    if (attr != cur_val) {
                        if (attr > cur_val) {
                            so->currPos.moreRight = false;
                            break;
                        }
                        offnum = OffsetNumberNext(offnum);
                        continue;
                    }
                    if (likely(page_all_frozen)) {
                        if (UBTreeTupleIsPosting(itup)) {
                            ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                                heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout, false);
                        } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                            ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                            itemIndex++;
                        }
                        offnum = OffsetNumberNext(offnum);
                        continue;
                    }
                    if (likely(!ItemIdIsDead(iid))) {
                        UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                        if (likely(uxid->xmax == InvalidTransactionId &&
                                   (IndexItemIdIsFrozen(iid) ||
                                    (uxid->xmin != InvalidTransactionId && uxid->xmin == cached_vis_xmin)))) {
                            if (UBTreeTupleIsPosting(itup)) {
                                ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                                    heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout);
                            } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                                ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                                itemIndex++;
                            }
                            offnum = OffsetNumberNext(offnum);
                            continue;
                        }
                    }
                    /* The key is equal and this non-null tuple would enter
                     * the slow MVCC path. Reject an impossible covering
                     * match before consulting CLOG. Never infer visibility
                     * from a filter hit or skip the key-range stop test. */
                    if (so->idx_nfilter_keys > 0 && !UBTreeTupleIsPosting(itup) &&
                        !ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                        offnum = OffsetNumberNext(offnum);
                        continue;
                    }
                }
                bool needRecheck = false;
                itup = UBTreeCheckKeys(scan, page, offnum, dir, &continuescan, &needRecheck);
                if (itup != NULL) {
                    if (UBTreeTupleIsPosting(itup)) {
                        if (!needRecheck && !ItemIdIsDead(iid)) {
                            UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                            if (uxid->xmax == InvalidTransactionId && uxid->xmin != InvalidTransactionId) {
                                cached_vis_xmin = uxid->xmin;
                            }
                        }
                        ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                            heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout, needRecheck);
                    } else if (!needRecheck && !ItemIdIsDead(iid)) {
                        UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                        if (uxid->xmax == InvalidTransactionId && uxid->xmin != InvalidTransactionId) {
                            cached_vis_xmin = uxid->xmin;
                        }
                        if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                            ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                            itemIndex++;
                        }
                    } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                        UBTreeSaveItem(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup, needRecheck);
                        itemIndex++;
                    }
                }
                if (!continuescan) {
                    so->currPos.moreRight = false;
                    break;
                }
                offnum = OffsetNumberNext(offnum);
            }
        } else if (mvcc_fast && so->numberOfKeys == 0) {
            ShortTransactionId cached_vis_xmin = InvalidTransactionId;

            while (offnum <= maxoff) {
                ItemId iid = PageGetItemId(page, offnum);
                if (unlikely(!page_all_frozen && ItemIdIsDead(iid) && scan->ignore_killed_tuples)) {
                    offnum = OffsetNumberNext(offnum);
                    continue;
                }
                itup = (IndexTuple)PageGetItem(page, iid);
                if (likely(page_all_frozen)) {
                    if (UBTreeTupleIsPosting(itup)) {
                        ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                            heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout, false);
                    } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                        ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                        itemIndex++;
                    }
                    offnum = OffsetNumberNext(offnum);
                    continue;
                }
                if (likely(!ItemIdIsDead(iid))) {
                    UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                    if (likely(uxid->xmax == InvalidTransactionId &&
                               (IndexItemIdIsFrozen(iid) ||
                                (uxid->xmin != InvalidTransactionId && uxid->xmin == cached_vis_xmin)))) {
                        if (UBTreeTupleIsPosting(itup)) {
                            ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                                heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout, false);
                        } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                            ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                            itemIndex++;
                        }
                        offnum = OffsetNumberNext(offnum);
                        continue;
                    }
                }
                bool needRecheck = false;
                itup = UBTreeCheckKeys(scan, page, offnum, dir, &continuescan, &needRecheck);
                if (itup != NULL) {
                    if (UBTreeTupleIsPosting(itup)) {
                        if (!needRecheck && !ItemIdIsDead(iid)) {
                            UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                            if (uxid->xmax == InvalidTransactionId && uxid->xmin != InvalidTransactionId) {
                                cached_vis_xmin = uxid->xmin;
                            }
                        }
                        ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                            heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout, needRecheck);
                    } else if (!needRecheck && !ItemIdIsDead(iid)) {
                        UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
                        if (uxid->xmax == InvalidTransactionId && uxid->xmin != InvalidTransactionId) {
                            cached_vis_xmin = uxid->xmin;
                        }
                        if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                            ubt_save_item_fast(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup);
                            itemIndex++;
                        }
                    } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                        UBTreeSaveItem(so, itemIndex, offnum, itup, heapOid, scan->xs_want_itup, needRecheck);
                        itemIndex++;
                    }
                }
                offnum = OffsetNumberNext(offnum);
            }
        } else {
            while (offnum <= maxoff) {
                bool needRecheck = false;
                itup = UBTreeCheckKeys(scan, page, offnum, dir, &continuescan, &needRecheck);
                if (itup != NULL) {
                    if (UBTreeTupleIsPosting(itup)) {
                        ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                            heapOid, scan->xs_want_itup, true, &postingLayout, &hasPostingLayout, needRecheck);
                    } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                        /* Get partition oid for global partition index */
                        isnull = false;
                        partOid = scan->xs_want_ext_oid
                                  ? DatumGetUInt32(index_getattr(itup, PartitionOidAttr, tupdesc, &isnull))
                                  : heapOid;
                        Assert(!isnull);
                        /* tuple passes all scan key conditions, so remember it */
                        UBTreeSaveItem(so, itemIndex, offnum, itup, partOid, scan->xs_want_itup, needRecheck);
                        itemIndex++;
                    }
                }
                if (!continuescan) {
                    /* try to log remain tuples */
                    UBTreeTraceTupleInRange(scan, dir, OffsetNumberNext(offnum), maxoff);
                    /* there can't be any more matches, so stop */
                    so->currPos.moreRight = false;
                    break;
                }

                offnum = OffsetNumberNext(offnum);
            }
        }

        Assert(itemIndex <= MAX_TIDS_PER_BTREE_PAGE);
        so->currPos.firstItem = 0;
        so->currPos.lastItem = itemIndex - 1;
        so->currPos.itemIndex = 0;
    } else {
        /* load items[] in descending order */
        itemIndex = MAX_TIDS_PER_BTREE_PAGE;

        offnum = Min(offnum, maxoff);

        /* try to log front tuples */
        UBTreeTraceTupleInRange(scan, dir, maxoff, OffsetNumberNext(offnum));

        while (offnum >= minoff) {
            bool needRecheck = false;
            itup = UBTreeCheckKeys(scan, page, offnum, dir, &continuescan, &needRecheck);
            if (itup != NULL) {
                if (UBTreeTupleIsPosting(itup)) {
                    ubt_save_posting_items(scan->indexRelation, so, &itemIndex, offnum, itup,
                        heapOid, scan->xs_want_itup, false, &postingLayout, &hasPostingLayout, needRecheck);
                } else if (ubt_itup_matches_filters(scan->indexRelation, so, itup)) {
                    isnull = false;
                    partOid = scan->xs_want_ext_oid
                              ? DatumGetUInt32(index_getattr(itup, PartitionOidAttr, tupdesc, &isnull))
                              : heapOid;
                    Assert(!isnull);
                    /* tuple passes all scan key conditions, so remember it */
                    itemIndex--;
                    UBTreeSaveItem(so, itemIndex, offnum, itup, partOid, scan->xs_want_itup, needRecheck);
                }
            }
            if (!continuescan) {
                /* try to log remain tuples */
                UBTreeTraceTupleInRange(scan, dir, OffsetNumberPrev(offnum), minoff);
                /* there can't be any more matches, so stop */
                so->currPos.moreLeft = false;
                break;
            }

            offnum = OffsetNumberPrev(offnum);
        }

        Assert(itemIndex >= 0);
        so->currPos.firstItem = itemIndex;
        so->currPos.lastItem = MAX_TIDS_PER_BTREE_PAGE - 1;
        so->currPos.itemIndex = MAX_TIDS_PER_BTREE_PAGE - 1;
    }
    return (so->currPos.firstItem <= so->currPos.lastItem);
}

/* UBTreeSaveItem() -- Save an index item into so->currPos.items[itemIndex] */
static void UBTreeSaveItem(BTScanOpaque so, int itemIndex, OffsetNumber offnum, const IndexTuple itup,
    Oid partOid, bool wantItup, bool needRecheck)
{
    BTScanPosItem *currItem = &so->currPos.items[itemIndex];

    currItem->heapTid = itup->t_tid;
    currItem->indexOffset = offnum;
    currItem->partitionOid = partOid;
    currItem->tupleOffset = INVALID_TUPLE_OFFSET;
    currItem->needRecheck = needRecheck;

    if (needRecheck) {
        Size itupsz = IndexTupleSize(itup);
        ubt_ensure_curr_tuples(so, (Size)so->currPos.nextTupleOffset + MAXALIGN(itupsz));
        currItem->tupleOffset = (uint16)so->currPos.nextTupleOffset;
        errno_t rc = memcpy_s(so->currTuples + so->currPos.nextTupleOffset, itupsz, itup, itupsz);
        securec_check(rc, "\0", "\0");
        so->currPos.nextTupleOffset += MAXALIGN(itupsz);
    }

    /* save index tuple for index only scan and other similar cases */
    if (wantItup) {
        IndexTuple output_itup = itup;
        Size itupsz = IndexTupleSize(output_itup);

        /* we may require xid included in output for UStore's multi-version index */
        if (so->xs_want_xid) {
            /* copy and reserve addition 16B for xmin/xmax */
            output_itup = CopyIndexTupleAndReserveSpace(output_itup, sizeof(TransactionId) * 2);
            /* transInfo points to the xmin/xmax field */
            IndexTransInfo *transInfo = (IndexTransInfo *)(((char *)output_itup) + itupsz);
            /* uxid points to the ShortTransactionId xmin/xmax of the original index tuple */
            UstoreIndexXid uxid = (UstoreIndexXid) UstoreIndexTupleGetXid(itup);

            /* set up xid for out put */
            transInfo->xmin = ShortTransactionIdToNormal(so->currPos.xid_base, uxid->xmin);
            transInfo->xmax = ShortTransactionIdToNormal(so->currPos.xid_base, uxid->xmax);

            itupsz = IndexTupleSize(output_itup);
        }

        currItem->tupleOffset = (uint16)so->currPos.nextTupleOffset;
        errno_t rc = memcpy_s(so->currTuples + so->currPos.nextTupleOffset, itupsz, output_itup, itupsz);
        securec_check(rc, "", "");
        so->currPos.nextTupleOffset += MAXALIGN(itupsz);

        if (output_itup != itup) {
            pfree(output_itup);
        }
    }
}

/*
 *	UBTreeStepPage() -- Step to next page containing valid data for scan
 *
 * On entry, so->currPos.buf must be pinned and read-locked.  We'll drop
 * the lock and pin before moving to next page.
 *
 * On success exit, we hold pin and read-lock on the next interesting page,
 * and so->currPos is updated to contain data from that page.
 *
 * If there are no more matching records in the given direction, we drop all
 * locks and pins, set so->currPos.buf to InvalidBuffer, and return FALSE.
 */
static bool UBTreeStepPage(IndexScanDesc scan, ScanDirection dir)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    Relation rel;
    Page page;
    UBTPageOpaqueInternal opaque;

    /* we must have the buffer pinned and locked */
    Assert(BufferIsValid(so->currPos.buf));

    /* Before leaving current page, deal with any killed items (skip posting tuples) */
    if (so->numKilled > 0) {
        Page kpage = BufferGetPage(so->currPos.buf);
        int kept = 0;
        for (int ki = 0; ki < so->numKilled; ki++) {
            OffsetNumber koff = so->currPos.items[so->killedItems[ki]].indexOffset;
            if (koff >= FirstOffsetNumber && koff <= PageGetMaxOffsetNumber(kpage)) {
                IndexTuple kit = (IndexTuple)PageGetItem(kpage, PageGetItemId(kpage, koff));
                if (!UBTreeTupleIsPosting(kit)) {
                    so->killedItems[kept++] = so->killedItems[ki];
                }
            }
        }
        so->numKilled = kept;
        if (so->numKilled > 0)
            _bt_killitems(scan, true);
    }

    /*
     * Before we modify currPos, make a copy of the page data if there was a
     * mark position that needs it.
     */
    if (so->markItemIndex >= 0) {
        /* bump pin on current buffer for assignment to mark buffer */
        IncrBufferRefCount(so->currPos.buf);
        errno_t rc =
            memcpy_s(&so->markPos, offsetof(BTScanPosData, items[1]) + so->currPos.lastItem * sizeof(BTScanPosItem),
                &so->currPos, offsetof(BTScanPosData, items[1]) + so->currPos.lastItem * sizeof(BTScanPosItem));
        securec_check(rc, "", "");
        if (so->markTuples) {
            rc = memcpy_s(so->markTuples, (size_t)so->currPos.nextTupleOffset, so->currTuples,
                          (size_t)so->currPos.nextTupleOffset);
            securec_check(rc, "", "");
        }
        so->markPos.itemIndex = so->markItemIndex;
        so->markItemIndex = -1;
    }

    rel = scan->indexRelation;

    if (ScanDirectionIsForward(dir)) {
        /* Walk right to the next page with data */
        /* We must rely on the previously saved nextPage link! */
        BlockNumber blkno = so->currPos.nextPage;

        /* Remember we left a page with data */
        so->currPos.moreLeft = true;

        for (;;) {
            /* release the previous buffer */
            _bt_relbuf(rel, so->currPos.buf);
            so->currPos.buf = InvalidBuffer;
            /* if we're at end of scan, give up */
            if (blkno == P_NONE || !so->currPos.moreRight)
                return false;
            /* check for interrupts while we're not holding any buffer lock */
            CHECK_FOR_INTERRUPTS();
            /* step right one page */
            so->currPos.buf = _bt_getbuf(rel, blkno, BT_READ);
            /* check for deleted page */
            page = BufferGetPage(so->currPos.buf);
            opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
            if (!P_IGNORE(opaque)) {
                if (unlikely(IsolationIsSerializable())) {
                    PredicateLockPage(rel, blkno, scan->xs_snapshot);
                }
                /* see if there are any matches on this page */
                /* note that this will clear moreRight if we can stop */
                if (UBTreeReadPage(scan, dir, P_FIRSTDATAKEY(opaque)))
                    break;
            }
            /* nope, keep going */
            blkno = opaque->btpo_next;
        }
    } else {
        /* Remember we left a page with data */
        so->currPos.moreRight = true;

        /*
         * Walk left to the next page with data.  This is much more complex
         * than the walk-right case because of the possibility that the page
         * to our left splits while we are in flight to it, plus the
         * possibility that the page we were on gets deleted after we leave
         * it.	See nbtree/README for details.
         */
        for (;;) {
            /* Done if we know there are no matching keys to the left */
            if (!so->currPos.moreLeft) {
                _bt_relbuf(rel, so->currPos.buf);
                so->currPos.buf = InvalidBuffer;
                return false;
            }

            /* Step to next physical page */
            Buffer temp = so->currPos.buf;
            so->currPos.buf = InvalidBuffer;
            so->currPos.buf = _bt_walk_left(rel, temp);

            /* if we're physically at end of index, return failure */
            if (so->currPos.buf == InvalidBuffer)
                return false;

            /*
             * Okay, we managed to move left to a non-deleted page. Done if
             * it's not half-dead and contains matching tuples. Else loop back
             * and do it all again.
             */
            page = BufferGetPage(so->currPos.buf);
            opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
            if (!P_IGNORE(opaque)) {
                PredicateLockPage(rel, BufferGetBlockNumber(so->currPos.buf), scan->xs_snapshot);
                /* see if there are any matches on this page */
                /* note that this will clear moreLeft if we can stop */
                if (UBTreeReadPage(scan, dir, PageGetMaxOffsetNumber(page)))
                    break;
            }
        }
    }

    return true;
}

/*
 * UBTreeGetEndPoint() -- Find the first or last page on a given tree level
 *
 * If the index is empty, we will return InvalidBuffer; any other failure
 * condition causes ereport().	We will not return a dead page.
 *
 * The returned buffer is pinned and read-locked.
 */
Buffer UBTreeGetEndPoint(Relation rel, uint32 level, bool rightmost)
{
    Buffer buf;
    Page page;
    UBTPageOpaqueInternal opaque;
    OffsetNumber offnum;
    BlockNumber blkno;
    IndexTuple itup;

    /*
     * If we are looking for a leaf page, okay to descend from fast root;
     * otherwise better descend from true root.  (There is no point in being
     * smarter about intermediate levels.)
     */
    if (level == 0)
        buf = UBTreeGetRoot(rel, BT_READ);
    else
        buf = _bt_gettrueroot(rel);

    if (!BufferIsValid(buf))
        return InvalidBuffer;

    page = BufferGetPage(buf);
    opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);

    for (;;) {
        /*
         * If we landed on a deleted page, step right to find a live page
         * (there must be one).  Also, if we want the rightmost page, step
         * right if needed to get to it (this could happen if the page split
         * since we obtained a pointer to it).
         */
        while (P_IGNORE(opaque) || (rightmost && !P_RIGHTMOST(opaque))) {
            blkno = opaque->btpo_next;
            if (blkno == P_NONE)
                ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                        errmsg("fell off the end of index \"%s\" at blkno %u",
                               RelationGetRelationName(rel), BufferGetBlockNumber(buf))));
            buf = _bt_relandgetbuf(rel, buf, blkno, BT_READ);
            page = BufferGetPage(buf);
            opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        }

        /* Done? */
        if (opaque->btpo.level == level)
            break;
        if (opaque->btpo.level < level)
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                    errmsg("btree level %u not found in index \"%s\", max level is %u",
                           level, RelationGetRelationName(rel), opaque->btpo.level)));

        /* Descend to leftmost or rightmost child page */
        if (rightmost)
            offnum = PageGetMaxOffsetNumber(page);
        else
            offnum = P_FIRSTDATAKEY(opaque);

        itup = (IndexTuple)PageGetItem(page, PageGetItemId(page, offnum));
        blkno = UBTreeTupleGetDownLink(itup);
        buf = _bt_relandgetbuf(rel, buf, blkno, BT_READ);
        page = BufferGetPage(buf);
        opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    }

    return buf;
}

/*
 *	UBTreeEndPoint() -- Find the first or last page in the index, and scan
 * from there to the first key satisfying all the quals.
 *
 * This is used by _bt_first() to set up a scan when we've determined
 * that the scan must start at the beginning or end of the index (for
 * a forward or backward scan respectively).  Exit conditions are the
 * same as for _bt_first().
 */
static bool UBTreeEndPoint(IndexScanDesc scan, ScanDirection dir)
{
    Relation rel = scan->indexRelation;
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    Buffer buf;
    Page page;
    UBTPageOpaqueInternal opaque;
    OffsetNumber start;
    BTScanPosItem *currItem = NULL;

    /*
     * Scan down to the leftmost or rightmost leaf page.  This is a simplified
     * version of _bt_search().  We don't maintain a stack since we know we
     * won't need it.
     */
    buf = UBTreeGetEndPoint(rel, 0, ScanDirectionIsBackward(dir));
    if (!BufferIsValid(buf)) {
        /*
         * Empty index. Lock the whole relation, as nothing finer to lock
         * exists.
         */
        PredicateLockRelation(rel, scan->xs_snapshot);
        so->currPos.buf = InvalidBuffer;
        return false;
    }

    if (unlikely(IsolationIsSerializable())) {
        PredicateLockPage(rel, BufferGetBlockNumber(buf), scan->xs_snapshot);
    }
    page = BufferGetPage(buf);
    opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    Assert(P_ISLEAF(opaque));

    if (ScanDirectionIsForward(dir)) {
        /* There could be dead pages to the left, so not this: */
        start = P_FIRSTDATAKEY(opaque);
    } else if (ScanDirectionIsBackward(dir)) {
        Assert(P_RIGHTMOST(opaque));

        start = PageGetMaxOffsetNumber(page);
    } else {
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid scan direction: %d", (int)dir)));
        start = 0; /* keep compiler quiet */
    }

    /* remember which buffer we have pinned */
    so->currPos.buf = buf;

    /* initialize moreLeft/moreRight appropriately for scan direction */
    if (ScanDirectionIsForward(dir)) {
        so->currPos.moreLeft = false;
        so->currPos.moreRight = true;
    } else {
        so->currPos.moreLeft = true;
        so->currPos.moreRight = false;
    }
    so->numKilled = 0;      /* just paranoia */
    so->markItemIndex = -1; /* ditto */

    /*
     * Now load data from the first page of the scan.
     */
    if (!UBTreeReadPage(scan, dir, start)) {
        /*
         * There's no actually-matching data on this page.  Try to advance to
         * the next page.  Return false if there's no matching data at all.
         */
        if (!UBTreeStepPage(scan, dir))
            return false;
    }

    /* Drop the lock, but not pin, on the current page */
    LockBuffer(so->currPos.buf, BUFFER_LOCK_UNLOCK);

    /* OK, itemIndex says what to return */
    currItem = &so->currPos.items[so->currPos.itemIndex];

    scan->xs_ctup.t_self = currItem->heapTid;
    scan->xs_recheck_itup = false;
    if (scan->xs_want_itup || currItem->needRecheck) {
        /* in this case, currTuples and tupleOffset must be valid. */
        Assert(so->currTuples != NULL && currItem->tupleOffset != INVALID_TUPLE_OFFSET);
        scan->xs_itup = (IndexTuple)(so->currTuples + currItem->tupleOffset);
        /* if we can't tell whether this tuple is visible with out CID, we must fetch UHeapTuple to recheck. */
        scan->xs_recheck_itup = currItem->needRecheck;
    }

    if (scan->xs_want_ext_oid && GPIScanCheckPartOid(scan->xs_gpi_scan, currItem->partitionOid)) {
        GPISetCurrPartOid(scan->xs_gpi_scan, currItem->partitionOid);
    }

    return true;
}

bool UBTreeGetTupleInternal(IndexScanDesc scan, ScanDirection dir)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    bool res = false;

    /* btree indexes are never lossy */
    scan->xs_recheck = false;

    /*
     * If we have any array keys, initialize them during first call for a
     * scan.  We can't do this in btrescan because we don't know the scan
     * direction at that time.
     */
    if (so->numArrayKeys && !BTScanPosIsValid(so->currPos)) {
        /* punt if we have any unsatisfiable array keys */
        if (so->numArrayKeys < 0) {
            return false;
        }

        _bt_start_array_keys(scan, dir);
    }

    /* This loop handles advancing to the next array elements, if any */
    do {
        /*
         * If we've already initialized this scan, we can just advance it in
         * the appropriate direction.  If we haven't done so yet, we call
         * _bt_first() to get the first item in the scan.
         */
        if (!BTScanPosIsValid(so->currPos))
            res = UBTreeFirst(scan, dir);
        else {
            /*
             * Check to see if we should kill the previously-fetched tuple.
             */
            if (scan->kill_prior_tuple) {
                /*
                 * Yes, remember it for later. (We'll deal with all such
                 * tuples at once right before leaving the index page.)  The
                 * test for numKilled overrun is not just paranoia: if the
                 * caller reverses direction in the indexscan then the same
                 * item might get entered multiple times. It's not worth
                 * trying to optimize that, so we don't detect it, but instead
                 * just forget any excess entries.
                 */
                if (so->killedItems == NULL)
                    so->killedItems = (int *)palloc(MaxIndexTuplesPerPage * sizeof(int));
                if (so->numKilled < MaxIndexTuplesPerPage)
                    so->killedItems[so->numKilled++] = so->currPos.itemIndex;
            }

            /*
             * Now continue the scan.
             */
            if (scan->dop > 1) {
                res = UBTreeParallelNext(scan, dir);
            } else {
                res = UBTreeNext(scan, dir);
            }
        }

        /* If we have a tuple, return it ... */
        if (res)
            break;
        /* ... otherwise see if we have more array keys to deal with */
    } while (so->numArrayKeys && _bt_advance_array_keys(scan, dir));

    return res;
}

/*
 * Return additional already-visible matches from the current pinned UBTree
 * leaf page (both RCR and PCR) for a graph covering index-only scan.
 *
 * Unlike Astore+nbtree, UBTree leaf pages carry per-tuple/TD MVCC visibility
 * checked during UBTreeReadPage / UBTreePCRReadPage. Any entry with
 * !needRecheck requires zero heap fetches and zero Visibility Map probes.
 * Under non-SERIALIZABLE isolation we drain all consecutive !needRecheck
 * entries across the entire leaf page regardless of heap block boundaries;
 * under SERIALIZABLE we respect heapblk boundaries so SSI PredicateLockPage
 * remains exact.
 */
int ubtgraphnextblock(IndexScanDesc scan, BlockNumber heapblk, IndexTuple *items, int capacity)
{
    BTScanOpaque so;
    BTScanPos pos;
    int count = 0;
    bool check_heapblk;

    if (capacity <= 0 || items == NULL || !BlockNumberIsValid(heapblk) ||
        scan == NULL || scan->opaque == NULL || scan->heapRelation == NULL ||
        scan->indexRelation == NULL || !RelationIsUBTree(scan->indexRelation) ||
        scan->xs_snapshot == NULL || !IsMVCCSnapshot(scan->xs_snapshot) ||
        !scan->xs_want_itup || scan->xs_itup == NULL || scan->xs_itupdesc == NULL ||
        scan->parallelScan != NULL || scan->dop > 1 || scan->kill_prior_tuple ||
        scan->xs_recheck || scan->xs_recheck_itup || scan->xs_want_ext_oid ||
        !ItemPointerIsValid(&scan->xs_ctup.t_self)) {
        return 0;
    }

    so = (BTScanOpaque)scan->opaque;
    pos = &so->currPos;
    if (so->currTuples == NULL || !BTScanPosIsValid(*pos) ||
        pos->itemIndex < pos->firstItem || pos->itemIndex >= pos->lastItem ||
        pos->items[pos->itemIndex].tupleOffset == INVALID_TUPLE_OFFSET ||
        scan->xs_itup != (IndexTuple)(so->currTuples + pos->items[pos->itemIndex].tupleOffset)) {
        return 0;
    }

    check_heapblk = IsolationIsSerializable();
    while (count < capacity && pos->itemIndex + count < pos->lastItem) {
        BTScanPosItem *next = &pos->items[pos->itemIndex + count + 1];

        if (next->needRecheck || next->tupleOffset == INVALID_TUPLE_OFFSET) {
            break;
        }
        if (check_heapblk &&
            (!ItemPointerIsValid(&next->heapTid) ||
             ItemPointerGetBlockNumber(&next->heapTid) != heapblk)) {
            break;
        }
        items[count++] = (IndexTuple)(so->currTuples + next->tupleOffset);
    }

    if (count > 0) {
        BTScanPosItem *last;
        pos->itemIndex += count;
        last = &pos->items[pos->itemIndex];
        scan->xs_ctup.t_self = last->heapTid;
        scan->xs_itup = (IndexTuple)(so->currTuples + last->tupleOffset);
        scan->xs_recheck_itup = false;
        pgstat_count_index_tuples(scan->indexRelation, count);
    }
    return count;
}

/* -------------------------------------------------------------------------
 * General-Purpose Zero-Copy Sorted Multi-Key Covering Batch Probe Engine
 * for UBTree RCR (supports both posting-compressed & normal leaf pages).
 *
 * - Persistent scan-local Level-1 internal route cache (100% concurrency-safe
 *   via Lehman-Yao right-link & disjoint leaf key-range validation).
 * - Adaptive Sequential Leaf-Chain Sweep when probe batch is dense relative
 *   to leaf page count (classic Semi-Join / Index Leaf-Scan switch).
 * - Zero IndexTuple copy, zero ArrayType allocation, zero currTuples memcpy,
 *   page-level UBTP_ALL_FROZEN fast path, full MVCC + SSI predicate locking.
 * -------------------------------------------------------------------------
 */
static void ubt_populate_l1_cache(Relation rel, Page page, BlockNumber blkno, BTGraphL1Cache *dir)
{
    if (dir == NULL) {
        return;
    }
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    OffsetNumber minoff = P_FIRSTDATAKEY(opaque);
    OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
    int nentries = (int)(maxoff - minoff + 1);

    if (P_ISLEAF(opaque) || opaque->btpo.level != 1 || nentries < 2 || nentries > BT_GRAPH_L1_MAX_ENTRIES) {
        return;
    }

    bool has_hikey = !P_RIGHTMOST(opaque);
    int64 hikey_val = 0;
    if (has_hikey) {
        IndexTuple hikey = (IndexTuple)PageGetItem(page, PageGetItemId(page, P_HIKEY));
        if (IndexTupleHasNulls(hikey) || UBTreeTupleGetNAtts(hikey, rel) < 1) {
            return;
        }
        memcpy(&hikey_val, (char *)hikey + MAXALIGN(sizeof(IndexTupleData)), sizeof(hikey_val));
    }

    /* Find existing slot for blkno, or allocate/evict one in dir's memory context. */
    int existing = -1;
    for (uint32 i = 0; i < dir->npages; i++) {
        if (dir->pages[i]->blkno == blkno) {
            existing = (int)i;
            break;
        }
    }

    BTGraphL1Page *lp = NULL;
    if (existing >= 0) {
        lp = dir->pages[existing];
        /* Remove from sorted array before re-inserting in updated min_key order. */
        if ((uint32)(existing + 1) < dir->npages) {
            memmove(&dir->pages[existing], &dir->pages[existing + 1],
                    sizeof(BTGraphL1Page *) * (dir->npages - 1 - existing));
        }
        dir->npages--;
    } else if (dir->npages < BT_GRAPH_L1_DIR_MAX_PAGES) {
        MemoryContext old = MemoryContextSwitchTo(GetMemoryChunkContext(dir));
        lp = (BTGraphL1Page *)palloc(sizeof(BTGraphL1Page));
        MemoryContextSwitchTo(old);
    } else {
        uint32 ev = dir->evict_cursor++ % dir->npages;
        lp = dir->pages[ev];
        if (ev + 1 < dir->npages) {
            memmove(&dir->pages[ev], &dir->pages[ev + 1],
                    sizeof(BTGraphL1Page *) * (dir->npages - 1 - ev));
        }
        dir->npages--;
    }

    /* Item 0 is minus-infinity downlink; items 1..nentries-1 carry separator keys. */
    IndexTuple it0 = (IndexTuple)PageGetItem(page, PageGetItemId(page, minoff));
    lp->keys[0] = PG_INT64_MIN;
    lp->children[0] = UBTreeTupleGetDownLink(it0);

    for (int i = 1; i < nentries; i++) {
        IndexTuple it = (IndexTuple)PageGetItem(page, PageGetItemId(page, (OffsetNumber)(minoff + i)));
        if (IndexTupleHasNulls(it) || UBTreeTupleGetNAtts(it, rel) < 1) {
            pfree(lp);
            return;
        }
        int64 kval;
        memcpy(&kval, (char *)it + MAXALIGN(sizeof(IndexTupleData)), sizeof(kval));
        lp->keys[i] = kval;
        lp->children[i] = UBTreeTupleGetDownLink(it);
    }

    lp->blkno = blkno;
    lp->count = nentries;
    lp->has_hikey = has_hikey;
    lp->hikey = hikey_val;
    lp->min_key = P_LEFTMOST(opaque) ? PG_INT64_MIN : lp->keys[1];

    /* Keep dir->pages sorted by min_key for O(log npages) lookup. */
    uint32 pos = 0;
    while (pos < dir->npages && dir->pages[pos]->min_key < lp->min_key) {
        pos++;
    }
    if (pos < dir->npages) {
        memmove(&dir->pages[pos + 1], &dir->pages[pos], sizeof(BTGraphL1Page *) * (dir->npages - pos));
    }
    dir->pages[pos] = lp;
    dir->npages++;
    dir->last_hit_idx = pos;
}

static inline BTGraphL1Page *ubt_l1_dir_find(BTGraphL1Cache *dir, int64 target, uint32 *idx_out)
{
    if (dir == NULL || dir->npages == 0) {
        return NULL;
    }
    if (dir->last_hit_idx < dir->npages) {
        BTGraphL1Page *lp = dir->pages[dir->last_hit_idx];
        if (target >= lp->min_key && (!lp->has_hikey || target <= lp->hikey)) {
            *idx_out = dir->last_hit_idx;
            return lp;
        }
    }
    uint32 lo = 0;
    uint32 hi = dir->npages;
    while (lo < hi) {
        uint32 mid = (lo + hi) >> 1;
        if (dir->pages[mid]->min_key <= target) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if (lo == 0) {
        return NULL;
    }
    uint32 cand = lo - 1;
    BTGraphL1Page *lp = dir->pages[cand];
    if (target >= lp->min_key && (!lp->has_hikey || target <= lp->hikey)) {
        dir->last_hit_idx = cand;
        *idx_out = cand;
        return lp;
    }
    return NULL;
}

static Buffer ubt_seek_leaf_int8_l1(Relation rel, BTScanInsert key, BTGraphL1Cache *dir,
    int64 target, BlockNumber nblocks)
{
    key->scankeys[0].sk_argument = Int64GetDatum(target);

    uint32 dir_idx = 0;
    BTGraphL1Page *lp = ubt_l1_dir_find(dir, target, &dir_idx);
    if (lp != NULL) {
        /* Binary search cached L1 separators in CPU L1 cache (zero buffer locks!). */
        int lo = (lp->min_key == PG_INT64_MIN) ? 1 : 2;
        int hi = lp->count;
        while (lo < hi) {
            int mid = (lo + hi) >> 1;
            if (lp->keys[mid] < target) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        int idx = lo - 1;
        /* Only use direct jump if strictly past separator and block is within relation bounds. */
        if ((idx == 0 || lp->keys[idx] < target) && lp->children[idx] < nblocks) {
            BlockNumber child = lp->children[idx];
            Buffer buf = _bt_getbuf(rel, child, BT_READ);
            Page page = BufferGetPage(buf);
            UBTPageOpaqueInternal op = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
            if (likely(P_ISLEAF(op) && !P_IGNORE(op))) {
                buf = UBTreeMoveRight(rel, key, buf, false, NULL, BT_READ, InvalidBlockNumber);
                page = BufferGetPage(buf);
                op = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
                OffsetNumber minoff = P_FIRSTDATAKEY(op);
                OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
                if (likely(P_ISLEAF(op) && !P_IGNORE(op))) {
                    if (P_LEFTMOST(op)) {
                        return buf;
                    }
                    if (minoff <= maxoff) {
                        IndexTuple first = (IndexTuple)PageGetItem(page, PageGetItemId(page, minoff));
                        if (likely(!IndexTupleHasNulls(first))) {
                            int64 fval;
                            memcpy(&fval, (char *)first + MAXALIGN(sizeof(IndexTupleData)), sizeof(fval));
                            if (fval < target ||
                                (fval == target && idx > 0 && lp->keys[idx] < target &&
                                 op->btpo_prev == lp->children[idx - 1])) {
                                /* Disjoint lower bound proves no matching key can exist left of this leaf. */
                                return buf;
                            }
                        }
                    } else if (idx > 0 && lp->keys[idx] < target && op->btpo_prev == lp->children[idx - 1]) {
                        return buf;
                    }
                }
            }
            /* Stale/split/recycled leaf: evict this L1 page entry & fall back to exact root descent. */
            _bt_relbuf(rel, buf);
            pfree(lp);
            if (dir_idx + 1 < dir->npages) {
                memmove(&dir->pages[dir_idx], &dir->pages[dir_idx + 1],
                        sizeof(BTGraphL1Page *) * (dir->npages - 1 - dir_idx));
            }
            dir->npages--;
            dir->last_hit_idx = 0;
        }
    }

    /* Full descent from fast root, populating L1 cache when passing through level 1. */
    Buffer buf = UBTreeGetRoot(rel, BT_READ);
    if (unlikely(!BufferIsValid(buf))) {
        return InvalidBuffer;
    }

    for (;;) {
        buf = UBTreeMoveRight(rel, key, buf, false, NULL, BT_READ, InvalidBlockNumber);
        Page page = BufferGetPage(buf);
        UBTPageOpaqueInternal op = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        if (P_ISLEAF(op)) {
            return buf;
        }
        OffsetNumber offnum = UBTreeBinarySearch(rel, key, buf, false);
        IndexTuple itup = (IndexTuple)PageGetItem(page, PageGetItemId(page, offnum));
        BlockNumber child = UBTreeTupleGetDownLink(itup);
        BlockNumber par_blkno = BufferGetBlockNumber(buf);
        if (dir != NULL && op->btpo.level == 1) {
            ubt_populate_l1_cache(rel, page, par_blkno, dir);
        }
        buf = _bt_relandgetbuf(rel, buf, child, BT_READ, par_blkno);
    }
}

/*
 * Validated L1-cached direct leaf seek for BT_WRITE (INSERT & DELETE).
 * Strictly verifies under leaf BT_WRITE lock:
 *   1. P_ISLEAF && !P_IGNORE && !P_INCOMPLETE_SPLIT
 *   2. Lower bound: P_LEFTMOST || first_tuple < key, including the TID
 *   3. Upper bound: P_RIGHTMOST || key <= pivot (as in UBTreeMoveRight)
 *   4. Free space headroom for inserts.
 * These tests are independent of the cached downlink, so a stale candidate
 * can only cause a miss. Delete follows the same stackless path as a full
 * UBTreeSearch(..., BT_WRITE, false), including posting unpack and retry.
 */
static inline bool ubt_try_leaf_write(Relation rel, BTScanInsert itup_key, Buffer *bufP,
    bool for_insert, Size itemsz, BlockNumber *batchBlocks, BTGraphL1Cache *batchDir = NULL)
{
    /* UBTreeBatchInsert checked the relation and key once for the entire
     * sorted batch. A nested operation may have reassigned an LRU slot. */
    if (!batchDir && (rel == NULL || rel->rd_index == NULL || itup_key == NULL ||
        !RelationIsUBTree(rel) || UBTreeIndexIsPCRType(rel) ||
        RelationIsGlobalIndex(rel) || !itup_key->heapkeyspace || itup_key->keysz < 1 ||
        RelationGetNamespace(rel) == PG_CATALOG_NAMESPACE ||
        RelationGetNamespace(rel) == PG_TOAST_NAMESPACE ||
        rel->rd_rel->relisshared)) {
        return false;
    }
    if (!batchDir && ((itup_key->scankeys[0].sk_flags & SK_ISNULL) != 0 ||
        itup_key->scankeys[0].sk_func.fn_oid != F_BTINT8CMP ||
        (rel->rd_indoption[0] & INDOPTION_DESC) != 0 ||
        TupleDescAttr(RelationGetDescr(rel), 0)->atttypid != INT8OID)) {
        return false;
    }

    BTGraphL1Cache *dir = batchDir;
    if (!dir || !RelFileNodeEquals(dir->rnode, rel->rd_node))
        dir = (BTGraphL1Cache *)GgcSessionUbtL1CacheGet(&rel->rd_node);
    if (dir == NULL || dir->npages == 0) {
        return false;
    }

    int64 target = DatumGetInt64(itup_key->scankeys[0].sk_argument);
    uint32 dir_idx = 0;
    BTGraphL1Page *lp = ubt_l1_dir_find(dir, target, &dir_idx);
    if (lp == NULL) {
        return false;
    }

    /* New heap TIDs often land in the last leaf of an equal-key run.
     * Use the last matching separator as a hint only, then prove both
     * bounds below with the complete insertion key. Unique checks that
     * omit the TID must start at the first possible duplicate instead. */
    bool preferLast = itup_key->scantid != NULL;
    int lo = (lp->min_key == PG_INT64_MIN) ? 1 : 2;
    int hi = lp->count;
    while (lo < hi) {
        int mid = (lo + hi) >> 1;
        if (lp->keys[mid] < target || (preferLast && lp->keys[mid] == target)) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    int idx = lo - 1;
    if (idx > 0 && !preferLast && lp->keys[idx] >= target) {
        return false;
    }

    BlockNumber child = lp->children[idx];
    /* A batch holds its relation lock throughout. A size sampled now
     * cannot shrink during the batch. Concurrent extensions just cause
     * an ordinary root descent for a child outside the sampled range. */
    if (batchBlocks && *batchBlocks == InvalidBlockNumber) {
        *batchBlocks = RelationGetNumberOfBlocksInFork(rel, MAIN_FORKNUM);
    }
    BlockNumber nblocks = batchBlocks ? *batchBlocks : RelationGetNumberOfBlocksInFork(rel, MAIN_FORKNUM);
    if (child == InvalidBlockNumber || child >= nblocks) {
        return false;
    }

    Buffer buf = _bt_getbuf(rel, child, BT_WRITE);
    Page page = BufferGetPage(buf);
    UBTPageOpaqueInternal op = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    if (unlikely(!P_ISLEAF(op) || P_IGNORE(op) || P_INCOMPLETE_SPLIT(op))) {
        bool stale = (!P_ISLEAF(op) || P_IGNORE(op));
        _bt_relbuf(rel, buf);
        if (stale) {
            pfree(lp);
            if (dir_idx + 1 < dir->npages) {
                memmove(&dir->pages[dir_idx], &dir->pages[dir_idx + 1],
                        sizeof(BTGraphL1Page *) * (dir->npages - 1 - dir_idx));
            }
            dir->npages--;
            dir->last_hit_idx = 0;
        }
        return false;
    }

    if (!P_RIGHTMOST(op) && ubt_compare_int8_key(rel, itup_key, page, P_HIKEY) > 0) {
        /* A cached separator can lag a leaf split. Probe at most one
         * right sibling, without ever holding two write latches. The
         * backlink is only a hint: both exact key/TID fences, page
         * status and space must still pass on the locked target. */
        BlockNumber right = op->btpo_next;
        _bt_relbuf(rel, buf);
        if (right >= nblocks || right == child || right == P_NONE)
            return false;
        buf = _bt_getbuf(rel, right, BT_WRITE);
        page = BufferGetPage(buf);
        op = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        if (!P_ISLEAF(op) || P_IGNORE(op) || P_INCOMPLETE_SPLIT(op) ||
            op->btpo_prev != child ||
            (!P_RIGHTMOST(op) && ubt_compare_int8_key(rel, itup_key, page, P_HIKEY) > 0)) {
            _bt_relbuf(rel, buf);
            return false;
        }
    }
    if (!P_LEFTMOST(op)) {
        OffsetNumber minoff = P_FIRSTDATAKEY(op);
        if (minoff > PageGetMaxOffsetNumber(page) ||
            ubt_compare_int8_key(rel, itup_key, page, minoff) <= 0) {
            _bt_relbuf(rel, buf);
            return false;
        }
    }
    if (for_insert && PageGetFreeSpace(page) < itemsz + 64) {
        _bt_relbuf(rel, buf);
        return false;
    }

    *bufP = buf;
    return true;
}

bool UBTreeTrySeekLeafWriteInt8L1(Relation rel, BTScanInsert key, Buffer *bufP,
    bool for_insert, Size itemsz, bool *from_l1)
{
    *from_l1 = ubt_try_leaf_write(rel, key, bufP, for_insert, itemsz, NULL);
    return *from_l1;
}

bool UBTreeTryBatchLeafWrite(Relation rel, BTScanInsert key, Buffer *bufP,
    Size itemsz, BlockNumber *batchBlocks, BTGraphL1Cache *batchDir)
{
    return ubt_try_leaf_write(rel, key, bufP, true, itemsz, batchBlocks, batchDir);
}

static inline bool ubt_batch_tuple_visible(IndexScanDesc scan, Page page, UBTPageOpaqueInternal opaque,
    OffsetNumber offnum, ItemId iid, IndexTuple itup, bool page_all_frozen,
    ShortTransactionId *cached_vis_xmin)
{
    if (likely(page_all_frozen)) {
        return true;
    }
    if (unlikely(ItemIdIsDead(iid))) {
        return false;
    }
    UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
    if (likely(uxid->xmax == InvalidTransactionId &&
               (IndexItemIdIsFrozen(iid) ||
                (uxid->xmin != InvalidTransactionId && uxid->xmin == *cached_vis_xmin)))) {
        return true;
    }
    TransactionId xmin, xmax;
    bool xminCommitted = false, xmaxCommitted = false;
    bool isDead = UBTreeItupGetXminXmax(page, offnum, InvalidTransactionId,
                                        &xmin, &xmax, &xminCommitted, &xmaxCommitted, false);
    if (isDead) {
        return false;
    }
    Snapshot snap = scan->xs_snapshot;
    TransactionIdStatus ignore;
    if (TransactionIdIsValid(xmax) &&
        (xmax == FrozenTransactionId || XidVisibleInSnapshot(xmax, snap, &ignore, InvalidBuffer, NULL))) {
        return false;
    }
    if (!TransactionIdIsValid(xmin) ||
        (xmin != FrozenTransactionId && !XidVisibleInSnapshot(xmin, snap, &ignore, InvalidBuffer, NULL))) {
        return false;
    }
    if (uxid->xmax == InvalidTransactionId && uxid->xmin != InvalidTransactionId) {
        *cached_vis_xmin = uxid->xmin;
    }
    return true;
}

static inline OffsetNumber ubt_leaf_gallop_int8(Page page, OffsetNumber start, OffsetNumber maxoff, int64 target)
{
    OffsetNumber lo = start;
    OffsetNumber hi = maxoff + 1;
    uint32 step = 1;

    while (lo < hi) {
        OffsetNumber probe = (OffsetNumber)Min((uint32)start + step, (uint32)hi - 1);
        IndexTuple pit = (IndexTuple)PageGetItem(page, PageGetItemId(page, probe));
        if (unlikely(IndexTupleHasNulls(pit))) {
            hi = probe;
            break;
        }
        int64 pval;
        memcpy(&pval, (char *)pit + MAXALIGN(sizeof(IndexTupleData)), sizeof(pval));
        if (pval >= target) {
            hi = probe;
            break;
        }
        lo = probe + 1;
        step <<= 1;
    }
    while (lo < hi) {
        OffsetNumber mid = (OffsetNumber)((lo + hi) >> 1);
        IndexTuple mit = (IndexTuple)PageGetItem(page, PageGetItemId(page, mid));
        if (likely(!IndexTupleHasNulls(mit))) {
            int64 mval;
            memcpy(&mval, (char *)mit + MAXALIGN(sizeof(IndexTupleData)), sizeof(mval));
            if (mval < target) {
                lo = mid + 1;
                continue;
            }
        }
        hi = mid;
    }
    return lo;
}

bool UBTreeGraphBatchProbe(IndexScanDesc scan, const int64 *keys, uint32 nkeys,
    int16 val1_off, bool val1_int8, int16 val2_off, bool val2_int8,
    bool check_id_notnull, int16 id_attno,
    UBTreeBatchEmitFunc emit, void *ctx,
    uint64 *index_only_cnt, uint64 *heap_fetch_cnt,
    UBTreeBatchSliceFunc emit_slice, const bool *matched)
{
    if (scan == NULL || scan->opaque == NULL || scan->indexRelation == NULL ||
        keys == NULL || nkeys == 0 || emit == NULL) {
        return false;
    }
    Relation rel = scan->indexRelation;
    if (!RelationIsUBTree(rel) || UBTreeIndexIsPCRType(rel) ||
        scan->xs_snapshot == NULL || scan->xs_snapshot->satisfies != SNAPSHOT_MVCC ||
        scan->xs_want_ext_oid || scan->parallelScan != NULL || scan->dop > 1 ||
        (u_sess->attr.attr_common.XactReadOnly && u_sess->attr.attr_storage.enable_show_any_tuples) ||
        u_sess->attr.attr_storage.index_trace_level >= TRACE_NORMAL ||
        TransactionIdIsValid(GetTopTransactionIdIfAny())) {
        return false;
    }

    TupleDesc tupdesc = RelationGetDescr(rel);
    if (TupleDescAttr(tupdesc, 0)->atttypid != INT8OID ||
        (rel->rd_indoption[0] & INDOPTION_DESC) != 0 ||
        val1_off < 0 || !val1_int8) {
        return false;
    }

    /* Map fixed tuple offsets back to exact attribute numbers for NULL-bitmap tuples. */
    AttrNumber val1_attno = InvalidAttrNumber;
    AttrNumber val2_attno = InvalidAttrNumber;
    {
        uint32 aoff = 0;
        int natts = IndexRelationGetNumberOfAttributes(rel);
        for (int a = 0; a < natts; a++) {
            Form_pg_attribute att = TupleDescAttr(tupdesc, a);
            if (att->attlen <= 0) {
                break;
            }
            aoff = att_align_nominal(aoff, att->attalign);
            if ((int16)aoff == val1_off && att->atttypid == INT8OID) {
                val1_attno = (AttrNumber)(a + 1);
            }
            if (val2_off >= 0 && val2_int8 && (int16)aoff == val2_off && att->atttypid == INT8OID) {
                val2_attno = (AttrNumber)(a + 1);
            }
            aoff += (uint32)att->attlen;
        }
        if (val1_attno == InvalidAttrNumber || (val2_off >= 0 && val2_int8 && val2_attno == InvalidAttrNumber)) {
            return false;
        }
    }

    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    if (so->graph_l1_cache == NULL) {
        so->graph_l1_cache = (BTGraphL1Cache *)GgcSessionUbtL1CacheGet(&rel->rd_node);
    }
    BTGraphL1Cache *l1 = so->graph_l1_cache;

    UBTreePostingLayout pl;
    bool has_pl = UBTreeGetPostingLayout(rel, &pl);
    int16 p_v1_off = -1;
    int16 p_v2_off = -1;
    if (has_pl) {
        if (val1_off >= (int16)pl.include_data_off) {
            p_v1_off = (int16)(sizeof(ItemPointerData) + (val1_off - (int16)pl.include_data_off));
        }
        if (val2_off >= 0 && val2_int8 && val2_off >= (int16)pl.include_data_off) {
            p_v2_off = (int16)(sizeof(ItemPointerData) + (val2_off - (int16)pl.include_data_off));
        }
    }

    BTScanInsertData inskey;
    inskey.heapkeyspace = true;
    inskey.anynullkeys = false;
    inskey.nextkey = false;
    inskey.pivotsearch = false;
    inskey.graphint8 = true;
    inskey.scantid = NULL;
    inskey.keysz = 1;
    FmgrInfo *cmpproc = index_getprocinfo(rel, 1, BTORDER_PROC);
    ScanKeyEntryInitializeWithInfo(&inskey.scankeys[0], 0, 1, InvalidStrategy,
                                   INT8OID, InvalidOid, cmpproc, Int64GetDatum(keys[0]));

    pgstat_count_index_scan(rel);

    bool is_ssi = IsolationIsSerializable();
    BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
    bool dense_sweep = (nkeys >= 256 && nblocks > 4 && (uint64)nkeys * 3 >= (uint64)nblocks * 2);
    uint64 emitted = 0;
    uint32 ki = 0;
    uint32 sibling_streak = 0;

    Buffer buf = ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[0], nblocks);
    if (!BufferIsValid(buf)) {
        if (unlikely(is_ssi)) {
            PredicateLockRelation(rel, scan->xs_snapshot);
        }
        return true;
    }

    while (ki < nkeys && BufferIsValid(buf)) {
        CHECK_FOR_INTERRUPTS();
        Page page = BufferGetPage(buf);
        UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        if (unlikely(P_IGNORE(opaque))) {
            BlockNumber next = opaque->btpo_next;
            _bt_relbuf(rel, buf);
            if (next == P_NONE) {
                break;
            }
            buf = dense_sweep ? _bt_getbuf(rel, next, BT_READ)
                              : ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[ki], nblocks);
            continue;
        }

        if (unlikely(is_ssi)) {
            PredicateLockPage(rel, BufferGetBlockNumber(buf), scan->xs_snapshot);
        }

        OffsetNumber minoff = P_FIRSTDATAKEY(opaque);
        OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
        bool has_hikey = !P_RIGHTMOST(opaque);
        int64 hikey_val = 0;
        bool hikey_valid = false;
        if (has_hikey) {
            IndexTuple hikey = (IndexTuple)PageGetItem(page, PageGetItemId(page, P_HIKEY));
            if (likely(!IndexTupleHasNulls(hikey) && UBTreeTupleGetNAtts(hikey, rel) >= 1)) {
                memcpy(&hikey_val, (char *)hikey + MAXALIGN(sizeof(IndexTupleData)), sizeof(hikey_val));
                hikey_valid = true;
            }
        }

        if (minoff <= maxoff) {
            /* Fast lower-bound check: advance ki past keys strictly smaller than page's first key. */
            IndexTuple first_it = (IndexTuple)PageGetItem(page, PageGetItemId(page, minoff));
            if (likely(!IndexTupleHasNulls(first_it))) {
                int64 first_k;
                memcpy(&first_k, (char *)first_it + MAXALIGN(sizeof(IndexTupleData)), sizeof(first_k));
                if (first_k > keys[nkeys - 1]) {
                    _bt_relbuf(rel, buf);
                    buf = InvalidBuffer;
                    break;
                }
                if (keys[ki] < first_k) {
                    /* Gallop/binary-search forward in keys[] to first key >= first_k. */
                    uint32 lo = ki + 1, hi = nkeys, step = 1;
                    while (lo < hi) {
                        uint32 p = Min(ki + step, hi - 1);
                        if (keys[p] >= first_k) {
                            hi = p;
                            break;
                        }
                        lo = p + 1;
                        step <<= 1;
                    }
                    while (lo < hi) {
                        uint32 m = (lo + hi) >> 1;
                        if (keys[m] < first_k) {
                            lo = m + 1;
                        } else {
                            hi = m;
                        }
                    }
                    ki = lo;
                    if (ki >= nkeys) {
                        _bt_relbuf(rel, buf);
                        buf = InvalidBuffer;
                        break;
                    }
                }
            }

            if (!hikey_valid || keys[ki] <= hikey_val) {
                bool page_all_frozen = P_ALL_FROZEN(opaque);
                ShortTransactionId cached_vis_xmin = InvalidTransactionId;
                OffsetNumber off = minoff;

                while (ki < nkeys && off <= maxoff) {
                    int64 target = keys[ki];
                    if (hikey_valid && target > hikey_val) {
                        break;
                    }
                    /* Advance off to first tuple >= target. */
                    IndexTuple cur_it = (IndexTuple)PageGetItem(page, PageGetItemId(page, off));
                    if (likely(!IndexTupleHasNulls(cur_it))) {
                        int64 ck;
                        memcpy(&ck, (char *)cur_it + MAXALIGN(sizeof(IndexTupleData)), sizeof(ck));
                        if (ck < target) {
                            off = ubt_leaf_gallop_int8(page, OffsetNumberNext(off), maxoff, target);
                        }
                    }

                    /* Drain all tuples on this page matching target. */
                    while (off <= maxoff) {
                        ItemId iid = PageGetItemId(page, off);
                        IndexTuple it = (IndexTuple)PageGetItem(page, iid);
                        if (unlikely(IndexTupleHasNulls(it))) {
                            bool isnull = false;
                            int64 ak = DatumGetInt64(index_getattr(it, 1, tupdesc, &isnull));
                            if (isnull || ak < target) {
                                off = OffsetNumberNext(off);
                                continue;
                            }
                            if (ak > target) {
                                break;
                            }
                        } else {
                            int64 ak;
                            memcpy(&ak, (char *)it + MAXALIGN(sizeof(IndexTupleData)), sizeof(ak));
                            if (ak < target) {
                                off = OffsetNumberNext(off);
                                continue;
                            }
                            if (ak > target) {
                                break;
                            }
                        }

                        if (ubt_batch_tuple_visible(scan, page, opaque, off, iid, it,
                                                    page_all_frozen, &cached_vis_xmin)) {
                            if (UBTreeTupleIsPosting(it)) {
                                uint16 npost = UBTreeTupleGetNPosting(it);
                                uint16 esz = UBTreeTupleGetPostingEntrySize(it);
                                char *ep = UBTreeTupleGetPostingBase(it);
                                if (p_v1_off >= 0 && (val2_off < 0 || p_v2_off >= 0)) {
                                    if (likely(!is_ssi && emit_slice != NULL)) {
                                        emit_slice(ki, ep, npost, esz, p_v1_off, p_v2_off, ctx);
                                    } else {
                                        for (uint16 j = 0; j < npost; j++, ep += esz) {
                                            int64 v1 = 0, v2 = 0;
                                            memcpy(&v1, ep + p_v1_off, sizeof(v1));
                                            if (p_v2_off >= 0) {
                                                memcpy(&v2, ep + p_v2_off, sizeof(v2));
                                            }
                                            if (unlikely(is_ssi)) {
                                                PredicateLockPage(scan->heapRelation,
                                                    ItemPointerGetBlockNumber((ItemPointer)ep),
                                                    scan->xs_snapshot);
                                            }
                                            emit(ki, v1, v2, (ItemPointer)ep, ctx);
                                        }
                                    }
                                    emitted += npost;
                                } else {
                                    char tmpbuf[UBTDefaultMaxItemSize];
                                    for (uint16 j = 0; j < npost; j++) {
                                        IndexTuple ut = (IndexTuple)tmpbuf;
                                        UBTreePostingUnpackTuple(&pl, it, j, ut);
                                        int64 v1 = 0, v2 = 0;
                                        memcpy(&v1, (char *)ut + MAXALIGN(sizeof(IndexTupleData)) + val1_off, sizeof(v1));
                                        if (val2_off >= 0 && val2_int8) {
                                            memcpy(&v2, (char *)ut + MAXALIGN(sizeof(IndexTupleData)) + val2_off, sizeof(v2));
                                        }
                                        emit(ki, v1, v2, &ut->t_tid, ctx);
                                    }
                                    emitted += npost;
                                }
                            } else {
                                if (unlikely(check_id_notnull && IndexTupleHasNulls(it))) {
                                    bool idnull = false;
                                    (void)index_getattr(it, id_attno, tupdesc, &idnull);
                                    if (idnull) {
                                        _bt_relbuf(rel, buf);
                                        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                                            errmsg("visible graph edge has a null identity")));
                                    }
                                }
                                int64 v1 = 0, v2 = 0;
                                if (likely(!IndexTupleHasNulls(it))) {
                                    memcpy(&v1, (char *)it + MAXALIGN(sizeof(IndexTupleData)) + val1_off, sizeof(v1));
                                    if (val2_off >= 0 && val2_int8) {
                                        memcpy(&v2, (char *)it + MAXALIGN(sizeof(IndexTupleData)) + val2_off, sizeof(v2));
                                    }
                                } else {
                                    bool isnull1 = false;
                                    Datum d1 = index_getattr(it, val1_attno, tupdesc, &isnull1);
                                    if (isnull1) {
                                        off = OffsetNumberNext(off);
                                        continue;
                                    }
                                    v1 = DatumGetInt64(d1);
                                    if (val2_attno != InvalidAttrNumber) {
                                        bool isnull2 = false;
                                        Datum d2 = index_getattr(it, val2_attno, tupdesc, &isnull2);
                                        if (isnull2) {
                                            _bt_relbuf(rel, buf);
                                            ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                                                errmsg("null graph edge identity")));
                                        }
                                        v2 = DatumGetInt64(d2);
                                    }
                                }
                                if (unlikely(is_ssi)) {
                                    PredicateLockPage(scan->heapRelation,
                                        ItemPointerGetBlockNumber(&it->t_tid),
                                        scan->xs_snapshot);
                                }
                                emit(ki, v1, v2, &it->t_tid, ctx);
                                emitted++;
                            }
                        }
                        off = OffsetNumberNext(off);
                        /* A semi-join already satisfied this key. The next
                         * key starts at the current lower bound, so its
                         * normal seek skips duplicates and prior postings. */
                        if (matched && matched[ki] && !is_ssi)
                            break;
                    }

                    /* If target may continue onto btpo_next (off > maxoff && target >= hikey_val), keep ki! */
                    if (off > maxoff && has_hikey && (!hikey_valid || target >= hikey_val) &&
                        (!matched || !matched[ki] || is_ssi)) {
                        break;
                    }
                    ki++;
                }
            }
        }

        if (ki >= nkeys) {
            _bt_relbuf(rel, buf);
            buf = InvalidBuffer;
            break;
        }

        BlockNumber next_blk = opaque->btpo_next;
        _bt_relbuf(rel, buf);
        buf = InvalidBuffer;
        if (next_blk == P_NONE) {
            break;
        }

        /* Choose next page: sequential right-sibling step (dense sweep or key spans hikey) vs L1 seek. */
        bool key_spans = has_hikey && (!hikey_valid || keys[ki] <= hikey_val);
        if (dense_sweep || key_spans) {
            buf = _bt_getbuf(rel, next_blk, BT_READ);
        } else {
            uint32 dummy_idx = 0;
            if (ubt_l1_dir_find(l1, keys[ki], &dummy_idx) != NULL) {
                buf = ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[ki], nblocks);
            } else if (sibling_streak < 2) {
                /* Optimistic right-sibling peek for nearby keys when L1 not yet populated. */
                buf = _bt_getbuf(rel, next_blk, BT_READ);
                Page np = BufferGetPage(buf);
                UBTPageOpaqueInternal nop = (UBTPageOpaqueInternal)PageGetSpecialPointer(np);
                if (!P_RIGHTMOST(nop) && !P_IGNORE(nop)) {
                    IndexTuple nhk = (IndexTuple)PageGetItem(np, PageGetItemId(np, P_HIKEY));
                    if (!IndexTupleHasNulls(nhk) && UBTreeTupleGetNAtts(nhk, rel) >= 1) {
                        int64 nhv;
                        memcpy(&nhv, (char *)nhk + MAXALIGN(sizeof(IndexTupleData)), sizeof(nhv));
                        if (keys[ki] > nhv) {
                            sibling_streak++;
                            _bt_relbuf(rel, buf);
                            buf = ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[ki], nblocks);
                        } else {
                            sibling_streak = 0;
                        }
                    }
                }
            } else {
                buf = ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[ki], nblocks);
            }
        }
    }

    if (BufferIsValid(buf)) {
        _bt_relbuf(rel, buf);
    }
    if (emitted > 0) {
        pgstat_count_index_tuples(rel, emitted);
    }
    if (index_only_cnt != NULL) {
        *index_only_cnt += emitted;
    }
    if (heap_fetch_cnt != NULL) {
        (void)heap_fetch_cnt;
    }
    return true;
}

bool UBTreeGraphBatchExpand(IndexScanDesc scan, const int64 *keys, uint32 nkeys,
    int16 val1_off, bool val1_int8, int16 val2_off, bool val2_int8,
    bool check_id_notnull, int16 id_attno,
    UBTreeBatchEmitFunc emit, void *ctx,
    uint64 *index_only_cnt, uint64 *heap_fetch_cnt,
    UBTreeBatchSliceFunc emit_slice)
{
    return UBTreeGraphBatchProbe(scan, keys, nkeys, val1_off, val1_int8, val2_off, val2_int8,
        check_id_notnull, id_attno, emit, ctx, index_only_cnt, heap_fetch_cnt, emit_slice, NULL);
}

bool UBTreeGraphBatchExists(IndexScanDesc scan, const int64 *keys, uint32 nkeys,
    bool *found_out, uint64 *index_only_cnt, uint64 *heap_fetch_cnt)
{
    if (scan == NULL || scan->opaque == NULL || scan->indexRelation == NULL ||
        keys == NULL || nkeys == 0 || found_out == NULL) {
        return false;
    }
    Relation rel = scan->indexRelation;
    if (!RelationIsUBTree(rel) || UBTreeIndexIsPCRType(rel) ||
        scan->xs_snapshot == NULL || scan->xs_snapshot->satisfies != SNAPSHOT_MVCC ||
        scan->xs_want_ext_oid || scan->parallelScan != NULL || scan->dop > 1 ||
        (u_sess->attr.attr_common.XactReadOnly && u_sess->attr.attr_storage.enable_show_any_tuples) ||
        u_sess->attr.attr_storage.index_trace_level >= TRACE_NORMAL ||
        TransactionIdIsValid(GetTopTransactionIdIfAny())) {
        return false;
    }

    TupleDesc tupdesc = RelationGetDescr(rel);
    if (TupleDescAttr(tupdesc, 0)->atttypid != INT8OID ||
        (rel->rd_indoption[0] & INDOPTION_DESC) != 0) {
        return false;
    }

    BTScanOpaque so = (BTScanOpaque)scan->opaque;
    if (so->graph_l1_cache == NULL) {
        so->graph_l1_cache = (BTGraphL1Cache *)GgcSessionUbtL1CacheGet(&rel->rd_node);
    }
    BTGraphL1Cache *l1 = so->graph_l1_cache;

    BTScanInsertData inskey;
    inskey.heapkeyspace = true;
    inskey.anynullkeys = false;
    inskey.nextkey = false;
    inskey.pivotsearch = false;
    inskey.graphint8 = true;
    inskey.scantid = NULL;
    inskey.keysz = 1;
    FmgrInfo *cmpproc = index_getprocinfo(rel, 1, BTORDER_PROC);
    ScanKeyEntryInitializeWithInfo(&inskey.scankeys[0], 0, 1, InvalidStrategy,
                                   INT8OID, InvalidOid, cmpproc, Int64GetDatum(keys[0]));

    pgstat_count_index_scan(rel);

    bool is_ssi = IsolationIsSerializable();
    BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
    bool dense_sweep = (nkeys >= 128 && nblocks > 4 && (uint64)nkeys * 3 >= (uint64)nblocks * 2);
    uint64 found_cnt = 0;
    uint32 ki = 0;

    Buffer buf = ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[0], nblocks);
    if (!BufferIsValid(buf)) {
        if (unlikely(is_ssi)) {
            PredicateLockRelation(rel, scan->xs_snapshot);
        }
        return true;
    }

    while (ki < nkeys && BufferIsValid(buf)) {
        CHECK_FOR_INTERRUPTS();
        Page page = BufferGetPage(buf);
        UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        if (unlikely(P_IGNORE(opaque))) {
            BlockNumber next = opaque->btpo_next;
            _bt_relbuf(rel, buf);
            if (next == P_NONE) {
                break;
            }
            buf = dense_sweep ? _bt_getbuf(rel, next, BT_READ)
                              : ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[ki], nblocks);
            continue;
        }
        if (unlikely(is_ssi)) {
            PredicateLockPage(rel, BufferGetBlockNumber(buf), scan->xs_snapshot);
        }

        OffsetNumber minoff = P_FIRSTDATAKEY(opaque);
        OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
        bool has_hikey = !P_RIGHTMOST(opaque);
        int64 hikey_val = 0;
        bool hikey_valid = false;
        if (has_hikey) {
            IndexTuple hikey = (IndexTuple)PageGetItem(page, PageGetItemId(page, P_HIKEY));
            if (likely(!IndexTupleHasNulls(hikey) && UBTreeTupleGetNAtts(hikey, rel) >= 1)) {
                memcpy(&hikey_val, (char *)hikey + MAXALIGN(sizeof(IndexTupleData)), sizeof(hikey_val));
                hikey_valid = true;
            }
        }

        if (minoff <= maxoff) {
            IndexTuple first_it = (IndexTuple)PageGetItem(page, PageGetItemId(page, minoff));
            if (likely(!IndexTupleHasNulls(first_it))) {
                int64 first_k;
                memcpy(&first_k, (char *)first_it + MAXALIGN(sizeof(IndexTupleData)), sizeof(first_k));
                if (first_k > keys[nkeys - 1]) {
                    _bt_relbuf(rel, buf);
                    buf = InvalidBuffer;
                    break;
                }
                while (ki < nkeys && keys[ki] < first_k) {
                    ki++;
                }
                if (ki >= nkeys) {
                    _bt_relbuf(rel, buf);
                    buf = InvalidBuffer;
                    break;
                }
            }

            if (!hikey_valid || keys[ki] <= hikey_val) {
                bool page_all_frozen = P_ALL_FROZEN(opaque);
                ShortTransactionId cached_vis_xmin = InvalidTransactionId;
                OffsetNumber off = minoff;

                while (ki < nkeys && off <= maxoff) {
                    int64 target = keys[ki];
                    if (hikey_valid && target > hikey_val) {
                        break;
                    }
                    off = ubt_leaf_gallop_int8(page, off, maxoff, target);
                    while (off <= maxoff) {
                        ItemId iid = PageGetItemId(page, off);
                        IndexTuple it = (IndexTuple)PageGetItem(page, iid);
                        if (unlikely(IndexTupleHasNulls(it))) {
                            off = OffsetNumberNext(off);
                            continue;
                        }
                        int64 ak;
                        memcpy(&ak, (char *)it + MAXALIGN(sizeof(IndexTupleData)), sizeof(ak));
                        if (ak < target) {
                            off = OffsetNumberNext(off);
                            continue;
                        }
                        if (ak > target) {
                            break;
                        }
                        if (ubt_batch_tuple_visible(scan, page, opaque, off, iid, it,
                                                    page_all_frozen, &cached_vis_xmin)) {
                            if (unlikely(is_ssi)) {
                                PredicateLockPage(scan->heapRelation,
                                    ItemPointerGetBlockNumber(UBTreeTupleGetHeapTID(it)),
                                    scan->xs_snapshot);
                            }
                            if (!found_out[ki]) {
                                found_out[ki] = true;
                                found_cnt++;
                            }
                            off = OffsetNumberNext(off);
                            break;
                        }
                        off = OffsetNumberNext(off);
                    }
                    if (!found_out[ki] && off > maxoff && has_hikey && (!hikey_valid || target >= hikey_val)) {
                        break;
                    }
                    ki++;
                }
            }
        }

        if (ki >= nkeys) {
            _bt_relbuf(rel, buf);
            buf = InvalidBuffer;
            break;
        }

        BlockNumber next_blk = opaque->btpo_next;
        _bt_relbuf(rel, buf);
        buf = InvalidBuffer;
        if (next_blk == P_NONE) {
            break;
        }
        bool key_spans = has_hikey && (!hikey_valid || keys[ki] <= hikey_val);
        buf = (dense_sweep || key_spans) ? _bt_getbuf(rel, next_blk, BT_READ)
                                         : ubt_seek_leaf_int8_l1(rel, &inskey, l1, keys[ki], nblocks);
    }

    if (BufferIsValid(buf)) {
        _bt_relbuf(rel, buf);
    }
    if (found_cnt > 0) {
        pgstat_count_index_tuples(rel, found_cnt);
    }
    if (index_only_cnt != NULL) {
        *index_only_cnt += found_cnt;
    }
    (void)heap_fetch_cnt;
    return true;
}

/*
 * General-purpose zero-copy full leaf-chain scan of an ascending int8 UBTree RCR
 * index under an MVCC snapshot (used e.g. for vertex existence bitmap construction).
 */
bool UBTreeGraphScanAllInt8Keys(IndexScanDesc scan, uint32 max_keys,
    UBTreeScanKeysFunc emit_keys, void *ctx, uint64 *index_only_cnt)
{
    if (scan == NULL || scan->indexRelation == NULL || emit_keys == NULL) {
        return false;
    }
    Relation rel = scan->indexRelation;
    if (!RelationIsUBTree(rel) || UBTreeIndexIsPCRType(rel) ||
        scan->xs_snapshot == NULL || scan->xs_snapshot->satisfies != SNAPSHOT_MVCC ||
        scan->xs_want_ext_oid || scan->parallelScan != NULL || scan->dop > 1 ||
        IsolationIsSerializable() ||
        (u_sess->attr.attr_common.XactReadOnly && u_sess->attr.attr_storage.enable_show_any_tuples) ||
        u_sess->attr.attr_storage.index_trace_level >= TRACE_NORMAL ||
        TransactionIdIsValid(GetTopTransactionIdIfAny())) {
        return false;
    }
    TupleDesc tupdesc = RelationGetDescr(rel);
    if (TupleDescAttr(tupdesc, 0)->atttypid != INT8OID ||
        (rel->rd_indoption[0] & INDOPTION_DESC) != 0) {
        return false;
    }

    pgstat_count_index_scan(rel);

    Buffer buf = UBTreeGetEndPoint(rel, 0, false);
    if (!BufferIsValid(buf)) {
        return true;
    }

    int64 batch[512];
    uint32 nbatch = 0;
    uint64 total = 0;
    bool ok = true;

    while (BufferIsValid(buf) && ok) {
        CHECK_FOR_INTERRUPTS();
        Page page = BufferGetPage(buf);
        UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
        if (likely(!P_IGNORE(opaque))) {
            OffsetNumber minoff = P_FIRSTDATAKEY(opaque);
            OffsetNumber maxoff = PageGetMaxOffsetNumber(page);
            bool page_all_frozen = P_ALL_FROZEN(opaque);
            ShortTransactionId cached_vis_xmin = InvalidTransactionId;

            for (OffsetNumber off = minoff; off <= maxoff; off = OffsetNumberNext(off)) {
                ItemId iid = PageGetItemId(page, off);
                IndexTuple it = (IndexTuple)PageGetItem(page, iid);
                if (unlikely(IndexTupleHasNulls(it))) {
                    bool isnull = false;
                    Datum d = index_getattr(it, 1, tupdesc, &isnull);
                    if (isnull) {
                        continue;
                    }
                    if (!ubt_batch_tuple_visible(scan, page, opaque, off, iid, it,
                                                 page_all_frozen, &cached_vis_xmin)) {
                        continue;
                    }
                    batch[nbatch++] = DatumGetInt64(d);
                    total++;
                } else {
                    if (!ubt_batch_tuple_visible(scan, page, opaque, off, iid, it,
                                                 page_all_frozen, &cached_vis_xmin)) {
                        continue;
                    }
                    int64 k;
                    memcpy(&k, (char *)it + MAXALIGN(sizeof(IndexTupleData)), sizeof(k));
                    uint16 mult = UBTreeTupleIsPosting(it) ? UBTreeTupleGetNPosting(it) : 1;
                    for (uint16 j = 0; j < mult; j++) {
                        batch[nbatch++] = k;
                        total++;
                        if (nbatch == 512) {
                            if (!emit_keys(batch, nbatch, ctx) || total > max_keys) {
                                ok = false;
                                break;
                            }
                            nbatch = 0;
                        }
                    }
                    if (!ok) {
                        break;
                    }
                    continue;
                }
                if (nbatch == 512 || total > max_keys) {
                    if (!emit_keys(batch, nbatch, ctx) || total > max_keys) {
                        ok = false;
                        break;
                    }
                    nbatch = 0;
                }
            }
        }
        BlockNumber next_blk = opaque->btpo_next;
        _bt_relbuf(rel, buf);
        buf = (next_blk != P_NONE && ok) ? _bt_getbuf(rel, next_blk, BT_READ) : InvalidBuffer;
    }

    if (BufferIsValid(buf)) {
        _bt_relbuf(rel, buf);
    }
    if (ok && nbatch > 0) {
        (void)emit_keys(batch, nbatch, ctx);
    }
    if (total > 0) {
        pgstat_count_index_tuples(rel, total);
    }
    if (index_only_cnt != NULL) {
        *index_only_cnt += total;
    }
    return true;
}