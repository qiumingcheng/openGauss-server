/* -------------------------------------------------------------------------
 *
 * ubtutils.cpp
 *	  Utility code for openGauss btree implementation.
 *
 * Portions Copyright (c) 2020 Huawei Technologies Co.,Ltd.
 * Portions Copyright (c) 1996-2012, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/gausskernel/storage/access/ubtree/ubtutils.cpp
 *
 * -------------------------------------------------------------------------
 */
#include <time.h>
#include "postgres.h"
#include "knl/knl_variable.h"
#include "access/ubtreepcr.h"
#include "access/reloptions.h"
#include "access/relscan.h"
#include "access/transam.h"
#include "miscadmin.h"
#include "storage/procarray.h"
#include "utils/array.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/fmgroids.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"
#include "utils/snapmgr.h"

static bool UBTreeVisibilityCheckWrap(IndexScanDesc scan, Page page, OffsetNumber offnum, bool *needRecheck);
static bool UBTreeShowAnyTupleCheckWrap(IndexScanDesc scan, Page page, 
    OffsetNumber offnum, bool *needRecheck);
static bool UBTreeVisibilityCheckXid(TransactionId xmin, TransactionId xmax, bool xminCommitted, bool xmaxCommitted,
    Snapshot snapshot, Buffer buffer, bool isUpsert = false);
static bool UBTreeXidSatisfiesMVCC(TransactionId xid, bool committed, Snapshot snapshot, Buffer buffer);
static int UBTreeKeepNatts(Relation rel, IndexTuple lastleft, IndexTuple firstright, BTScanInsert itupKey);
static bool UBTreeVisibilityCheckCid(IndexScanDesc scan, IndexTuple itup, bool *needRecheck);

#define MAX(A, B) (((B) > (A)) ? (B) : (A))
#define MIN(A, B) (((B) < (A)) ? (B) : (A))

/*
 * _bt_mkscankey
 *      Build an insertion scan key that contains comparison data from itup
 *      as well as comparator routines appropriate to the key datatypes.
 *
 *      When itup is a non-pivot tuple, the returned insertion scan key is
 *      suitable for finding a place for it to go on the leaf level.  Pivot
 *      tuples can be used to re-find leaf page with matching high key, but
 *      then caller needs to set scan key's pivotsearch field to true.  This
 *      allows caller to search for a leaf page with a matching high key,
 *      which is usually to the left of the first leaf page a non-pivot match
 *      might appear on.
 *
 *      The result is intended for use with _bt_compare() and _bt_truncate().
 *      Callers that don't need to fill out the insertion scankey arguments
 *      (e.g. they use an ad-hoc comparison routine, or only need a scankey
 *      for _bt_truncate()) can pass a NULL index tuple.  The scankey will
 *      be initialized as if an "all truncated" pivot tuple was passed
 *      instead.
 *
 *      Note that we may occasionally have to share lock the metapage to
 *      determine whether or not the keys in the index are expected to be
 *      unique (i.e. if this is a "heapkeyspace" index).  We assume a
 *      heapkeyspace index when caller passes a NULL tuple, allowing index
 *      build callers to avoid accessing the non-existent metapage.
 */
BTScanInsert UBTreeMakeScanKey(Relation rel, IndexTuple itup)
{
    BTScanInsert key;
    ScanKey skey;
    TupleDesc itupdesc;
    int indnkeyatts;
    int16* indoption = NULL;
    int	tupnatts;
    int i;

    itupdesc = RelationGetDescr(rel);
    indnkeyatts = IndexRelationGetNumberOfKeyAttributes(rel);
    indoption = rel->rd_indoption;
    tupnatts = itup ? UBTreeTupleGetNAtts(itup, rel) : 0;

    Assert(indnkeyatts != 0);
    Assert(tupnatts <= IndexRelationGetNumberOfAttributes(rel));
    Assert(indnkeyatts <= IndexRelationGetNumberOfAttributes(rel));

    /*
     * We'll execute search using scan key constructed on key columns.
     * Truncated attributes and non-key attributes are omitted from the final
     * scan key.
     */
    key = (BTScanInsert) palloc(offsetof(BTScanInsertData, scankeys) +
                                sizeof(ScanKeyData) * indnkeyatts);

    /* ubtree always take TID as tie-breaker */
    key->heapkeyspace = true;
    key->anynullkeys = false; /* initial assumption */
    key->nextkey = false;
    key->pivotsearch = false;
    key->graphint8 = false;
    key->keysz = Min(indnkeyatts, tupnatts);
    key->scantid = (key->heapkeyspace && itup) ?
                   UBTreeTupleGetHeapTID(itup) : NULL;
    skey = key->scankeys;
    for (i = 0; i < indnkeyatts; i++) {
        FmgrInfo* procinfo = NULL;
        Datum arg;
        bool null = false;
        uint32 flags;

        /*
         * We can use the cached (default) support procs since no cross-type
         * comparison can be needed.
         */
        procinfo = index_getprocinfo(rel, i + 1, (uint16)BTORDER_PROC);

        /*
         * Key arguments built from truncated attributes (or when caller
         * provides no tuple) are defensively represented as NULL values. They
         * should never be used.
         */
        if (i < tupnatts) {
            arg = index_getattr(itup, i + 1, itupdesc, &null);
        } else {
            arg = (Datum)0;
            null = true;
        }
        flags = (null ? SK_ISNULL : 0) | (((uint16)indoption[i]) << SK_BT_INDOPTION_SHIFT);
        ScanKeyEntryInitializeWithInfo(&skey[i], flags, (AttrNumber)(i + 1), InvalidStrategy, InvalidOid,
                                       rel->rd_indcollation[i], procinfo, arg);
        /* Record if any key attribute is NULL (or truncated) */
        if (null)
            key->anynullkeys = true;
    }

    return key;
}

/*
 * Test whether an indextuple satisfies all the scankey conditions.
 *
 * If so, return the address of the index tuple on the index page.
 * If not, return NULL.
 *
 * If the tuple fails to pass the qual, we also determine whether there's
 * any need to continue the scan beyond this tuple, and set *continuescan
 * accordingly.  See comments for _bt_preprocess_keys(), above, about how
 * this is done.
 *
 * scan: index scan descriptor (containing a search-type scankey)
 * page: buffer page containing index tuple
 * offnum: offset number of index tuple (must be a valid item!)
 * dir: direction we are scanning in
 * continuescan: output parameter (will be set correctly in all cases)
 *
 * Caller must hold pin and lock on the index page.
 */
IndexTuple UBTreeCheckKeys(IndexScanDesc scan, Page page, OffsetNumber offnum, ScanDirection dir,
    bool *continuescan, bool *needRecheck)
{
    ItemId iid = PageGetItemId(page, offnum);
    bool tupleAlive = false;
    bool tupleVisible = true;
    IndexTuple tuple;
    TupleDesc tupdesc;
    BTScanOpaque so;
    int keysz;
    int ikey;
    ScanKey key;
    bool showAnyTupleMode = u_sess->attr.attr_common.XactReadOnly &&
            u_sess->attr.attr_storage.enable_show_any_tuples;
    
    *continuescan = true; /* default assumption */

    /*
     * If the scan specifies not to return killed tuples, then we treat a
     * killed tuple as not passing the qual.  Most of the time, it's a win to
     * not bother examining the tuple's index keys, but just return
     * immediately with continuescan = true to proceed to the next tuple.
     * However, if this is the last tuple on the page, we should check the
     * index keys to prevent uselessly advancing to the next page.
     */
    if (scan->ignore_killed_tuples && ItemIdIsDead(iid) &&
        (!showAnyTupleMode || ItemIdHasStorage(iid))) {
        /* return immediately if there are more tuples on the page */
        if (ScanDirectionIsForward(dir)) {
            if (offnum < PageGetMaxOffsetNumber(page)) {
                if (u_sess->attr.attr_storage.index_trace_level >= TRACE_VISIBILITY) {
                    UBTreeVisibilityCheckWrap(scan, page, offnum, needRecheck);
                }
                return NULL;
            }
        } else {
            UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
            if (offnum > P_FIRSTDATAKEY(opaque)) {
                if (u_sess->attr.attr_storage.index_trace_level >= TRACE_VISIBILITY) {
                    UBTreeVisibilityCheckWrap(scan, page, offnum, needRecheck);
                }
                return NULL;
            }
        }

        /*
         * OK, we want to check the keys so we can set continuescan correctly,
         * but we'll return NULL even if the tuple passes the key tests.
         */
        tupleAlive = false;
    } else {
        tupleAlive = true;
    }

    tuple = (IndexTuple)PageGetItem(page, iid);
    tupdesc = RelationGetDescr(scan->indexRelation);
    so = (BTScanOpaque)scan->opaque;
    keysz = so->numberOfKeys;

    for (key = so->keyData, ikey = 0; ikey < keysz; key++, ikey++) {
        Datum datum;
        bool isNull = false;
        Datum test;

        /* row-comparison keys need special processing */
        if (key->sk_flags & SK_ROW_HEADER) {
            if (_bt_check_rowcompare(key, tuple, tupdesc, dir, continuescan)) {
                continue;
            }
            if (u_sess->attr.attr_storage.index_trace_level >= TRACE_ALL) {
                UBTreeVisibilityCheckWrap(scan, page, offnum, needRecheck);
            }
            return NULL;
        }

        datum = index_getattr(tuple, key->sk_attno, tupdesc, &isNull);

        if (key->sk_flags & SK_ISNULL) {
            /* Handle IS NULL/NOT NULL tests */
            if (key->sk_flags & SK_SEARCHNULL) {
                if (isNull) {
                    continue; /* tuple satisfies this qual */
                }
            } else {
                Assert(key->sk_flags & SK_SEARCHNOTNULL);
                if (!isNull) {
                    continue; /* tuple satisfies this qual */
                }
            }

            /*
             * Tuple fails this qual.  If it's a required qual for the current
             * scan direction, then we can conclude no further tuples will
             * pass, either.
             */
            if ((key->sk_flags & SK_BT_REQFWD) && ScanDirectionIsForward(dir)) {
                *continuescan = false;
            } else if ((key->sk_flags & SK_BT_REQBKWD) && ScanDirectionIsBackward(dir)) {
                *continuescan = false;
            }

            /*
             * In any case, this indextuple doesn't match the qual.
             */
            if (u_sess->attr.attr_storage.index_trace_level >= TRACE_ALL) {
                UBTreeVisibilityCheckWrap(scan, page, offnum, needRecheck);
            }
            return NULL;
        }

        if (isNull) {
            if (key->sk_flags & SK_BT_NULLS_FIRST) {
                /*
                 * Since NULLs are sorted before non-NULLs, we know we have
                 * reached the lower limit of the range of values for this
                 * index attr.	On a backward scan, we can stop if this qual
                 * is one of the "must match" subset.  We can stop regardless
                 * of whether the qual is > or <, so long as it's required,
                 * because it's not possible for any future tuples to pass. On
                 * a forward scan, however, we must keep going, because we may
                 * have initially positioned to the start of the index.
                 */
                if ((key->sk_flags & (SK_BT_REQFWD | SK_BT_REQBKWD)) && ScanDirectionIsBackward(dir)) {
                    *continuescan = false;
                }
            } else {
                /*
                 * Since NULLs are sorted after non-NULLs, we know we have
                 * reached the upper limit of the range of values for this
                 * index attr.	On a forward scan, we can stop if this qual is
                 * one of the "must match" subset.	We can stop regardless of
                 * whether the qual is > or <, so long as it's required,
                 * because it's not possible for any future tuples to pass. On
                 * a backward scan, however, we must keep going, because we
                 * may have initially positioned to the end of the index.
                 */
                if ((key->sk_flags & (SK_BT_REQFWD | SK_BT_REQBKWD)) && ScanDirectionIsForward(dir)) {
                    *continuescan = false;
                }
            }

            /*
             * In any case, this indextuple doesn't match the qual.
             */
            if (u_sess->attr.attr_storage.index_trace_level >= TRACE_ALL) {
                UBTreeVisibilityCheckWrap(scan, page, offnum, needRecheck);
            }
            return NULL;
        }

        if (likely(key->sk_func.fn_oid == F_INT8EQ)) {
            test = BoolGetDatum(DatumGetInt64(datum) == DatumGetInt64(key->sk_argument));
        } else {
            test = FunctionCall2Coll(&key->sk_func, key->sk_collation, datum, key->sk_argument);
        }
        if (!DatumGetBool(test)) {
            /*
             * Tuple fails this qual.  If it's a required qual for the current
             * scan direction, then we can conclude no further tuples will
             * pass, either.
             *
             * Note: because we stop the scan as soon as any required equality
             * qual fails, it is critical that equality quals be used for the
             * initial positioning in _bt_first() when they are available. See
             * comments in _bt_first().
             */
            if ((key->sk_flags & SK_BT_REQFWD) && ScanDirectionIsForward(dir)) {
                *continuescan = false;
            } else if ((key->sk_flags & SK_BT_REQBKWD) && ScanDirectionIsBackward(dir)) {
                *continuescan = false;
            }

            /*
             * In any case, this indextuple doesn't match the qual.
             */
            if (u_sess->attr.attr_storage.index_trace_level >= TRACE_ALL) {
                UBTreeVisibilityCheckWrap(scan, page, offnum, needRecheck);
            }
            return NULL;
        }
    }
    if (!showAnyTupleMode) {
        tupleVisible = UBTreeVisibilityCheckWrap(scan, page, offnum, needRecheck);
    } else {
        tupleVisible = UBTreeShowAnyTupleCheckWrap(scan, page, offnum, needRecheck);
    }
    /* Check for failure due to it being a killed tuple. */
    if (!tupleAlive || !tupleVisible) {
        return NULL;
    }

    /* If we get here, the tuple passes all index quals. */
    return tuple;
}

static bool UBTreeShowAnyTupleCheckWrap(IndexScanDesc scan, Page page, 
    OffsetNumber offnum, bool *needRecheck)
{
    *needRecheck = false;
    uint64 oldestRecycleXidHavingUndo = pg_atomic_read_u64(&g_instance.undo_cxt.globalRecycleXid);
    ItemId iid = PageGetItemId(page, offnum);
    IndexTuple itup = (IndexTuple)PageGetItem(page, iid);
    UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    TransactionId xmin = ShortTransactionIdToNormal(opaque->xid_base, uxid->xmin);
    TransactionId xmax = ShortTransactionIdToNormal(opaque->xid_base, uxid->xmax);
    if (TransactionIdIsValid(xmax) && xmax < oldestRecycleXidHavingUndo) {
        TransactionIdStatus ts = UBTreeCheckXid(xmax);
        if (ts == XID_COMMITTED) {
            return false;
        }
    }
    if (!IndexItemIdIsFrozen(iid) && TransactionIdIsValid(xmin) && xmin < oldestRecycleXidHavingUndo) {
        TransactionIdStatus ts = UBTreeCheckXid(xmin);
        if (ts != XID_COMMITTED) {
            return false;
        }
    }
    if (!TransactionIdIsValid(xmin)) {
        return false;
    }
    return true;
}

static bool UBTreeVisibilityCheckWrap(IndexScanDesc scan, Page page, OffsetNumber offnum, bool *needRecheck)
{
    bool needVisibilityCheck = scan->xs_snapshot->satisfies != SNAPSHOT_ANY &&
                               scan->xs_snapshot->satisfies != SNAPSHOT_TOAST;
    TransactionId xmin, xmax;
    bool xminCommitted = false;
    bool xmaxCommitted = false;
    bool isDead = UBTreeItupGetXminXmax(page, offnum, InvalidTransactionId,
                                        &xmin, &xmax, &xminCommitted, &xmaxCommitted,
                                        RelationGetNamespace(scan->indexRelation) == PG_TOAST_NAMESPACE);

    bool isVisible = !isDead;
    if (needVisibilityCheck && !isDead) {
        /*
         * If this IndexTuple is not visible to the current Snapshot, try to get the next one.
         * We're not going to tell heap to skip visibility check, because it doesn't cost a lot and we need heap
         * to check the visibility with CID when snapshot's xid equals to xmin or xmax.
         */
        if (scan->xs_snapshot->satisfies == SNAPSHOT_MVCC &&
            (TransactionIdIsCurrentTransactionId(xmin) || TransactionIdIsCurrentTransactionId(xmax))) {
            ItemId iid = PageGetItemId(page, offnum);
            IndexTuple tuple = (IndexTuple)PageGetItem(page, iid);
            isVisible = UBTreeVisibilityCheckCid(scan, tuple, needRecheck); /* need check cid */
        } else {
            BTScanOpaque so = (BTScanOpaque)scan->opaque;
            Buffer buffer = so->currPos.buf;
            isVisible = UBTreeVisibilityCheckXid(xmin, xmax, xminCommitted, xmaxCommitted,
                                                 scan->xs_snapshot, buffer, scan->isUpsert);
        }
    }

    /* log index trace info */
    if (u_sess->attr.attr_storage.index_trace_level >= TRACE_VISIBILITY) {
        UBTreeTraceTuple(scan, offnum, isVisible);
    } else if (u_sess->attr.attr_storage.index_trace_level >= TRACE_NORMAL && isVisible) {
        UBTreeTraceTuple(scan, offnum, isVisible);
    }

    return isVisible;
}

/*
 *  BtCheckXid() -- return the status of the given xid
 *
 *      XID_COMMITTED / XID_ABORTED / XID_INPROGRESS
 */
TransactionIdStatus UBTreeCheckXid(TransactionId xid)
{
    TransactionIdStatus ts = TransactionIdGetStatus(xid);
    /* Please refer to HeapTupleSatisfiesVaccum */
    if (ts == XID_INPROGRESS) {
        if (TransactionIdIsInProgress(xid)) {
            /* Inprogress */
        } else if (TransactionIdDidCommit(xid)) {
            ts = XID_COMMITTED;
        } else {
            ts = XID_ABORTED;
        }
    }
    return ts;
}

/*
 *  _bt_itup_get_xmin_xmax() -- Get xmin/xmax from a IndexTuple, aborted xid won't be returned.
 *
 * We promise if the returned xids are not Invalid, they must not be aborted at this moment.
 *
 * return (isDead)
 */
bool UBTreeItupGetXminXmax(Page page, OffsetNumber offnum, TransactionId oldest_xmin, TransactionId *xmin,
    TransactionId *xmax, bool *xminCommitted, bool *xmaxCommitted, bool isToast)
{
    ItemId iid = PageGetItemId(page, offnum);
    IndexTuple itup = (IndexTuple)PageGetItem(page, iid);
    UstoreIndexXid uxid = (UstoreIndexXid)UstoreIndexTupleGetXid(itup);
    bool isDead = false;
    bool needCheckXmin = true;
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);

    *xminCommitted = *xmaxCommitted = false;

    if (ItemIdIsDead(iid)) {
        *xmin = InvalidTransactionId;
        *xmax = InvalidTransactionId;
        return true;
    }

    *xmin = ShortTransactionIdToNormal(opaque->xid_base, uxid->xmin);
    *xmax = ShortTransactionIdToNormal(opaque->xid_base, uxid->xmax);

    /* examine xmax */
    if (TransactionIdIsValid(*xmax)) {
        TransactionIdStatus ts = UBTreeCheckXid(*xmax);
        switch (ts) {
            case XID_INPROGRESS:
                if (TransactionIdEquals(*xmin, *xmax)) {
                    needCheckXmin = false;
                }
                break;
            case XID_COMMITTED:
                *xminCommitted = *xmaxCommitted = true;
                needCheckXmin = false;
                break;
            case XID_ABORTED:
                uxid->xmax = InvalidTransactionId;
                *xmax = InvalidTransactionId;
                if (TransactionIdEquals(*xmin, *xmax)) {
                    /* xmin xmax aborted */
                    uxid->xmin = InvalidTransactionId;
                    *xmin = InvalidTransactionId;
                    needCheckXmin = false;
                }
                break;
        }
    }

    /* examine xmin */
    if (needCheckXmin) {
        if (IndexItemIdIsFrozen(iid)) {
            *xminCommitted = true;
        } else if (TransactionIdIsValid(*xmin)) {
            TransactionIdStatus ts = UBTreeCheckXid(*xmin);
            switch (ts) {
                case XID_INPROGRESS:
                    break;
                case XID_COMMITTED:
                    *xminCommitted = true;
                    break;
                case XID_ABORTED:
                    uxid->xmin = InvalidTransactionId;
                    *xmin = InvalidTransactionId;
                    break;
            }
        }
    }

    /* if there is no passed oldest_xmin, we will ues the current oldest_xmin */
    if (!TransactionIdIsValid(oldest_xmin)) {
        if (isToast) {
            GetOldestXminForUndo(&oldest_xmin);
        } else {
            oldest_xmin = u_sess->utils_cxt.RecentGlobalDataXmin;
        }
    }
    /* we can't do bypass in hotstandby read mode, or there will be different between index scan and seq scan */
    if (RecoveryInProgress()) {
        oldest_xmin = InvalidTransactionId;
    }

    if (!TransactionIdIsValid(*xmin)) {
        isDead = true;
    }
    /* before we mark the tuple as DEAD because of xmax, must comfirm that xmax has committed */
    if (*xmaxCommitted && TransactionIdPrecedes(*xmax, oldest_xmin)) {
        isDead = true;
    }

    /* before we mark the tuple as FROZEN, must comfirm that xmin has committed */
    if (IndexItemIdIsFrozen(iid)) {
        *xmin = FrozenTransactionId;
    } else if (*xminCommitted && TransactionIdPrecedes(*xmin, oldest_xmin)) {
        IndexItemIdSetFrozen(iid);
        *xmin = FrozenTransactionId;
    }

    if (isDead) {
        ItemIdMarkDead(iid);
        *xmin = InvalidTransactionId;
        *xmax = InvalidTransactionId;
        *xminCommitted = *xmaxCommitted = false;
    }

    return isDead;
}

/*
 *  _bt_truncate() -- create tuple without unneeded suffix attributes.
 *
 * Returns truncated pivot index tuple allocated in caller's memory context,
 * with key attributes copied from caller's firstright argument.  If rel is
 * an INCLUDE index, non-key attributes will definitely be truncated away,
 * since they're not part of the key space.  More aggressive suffix
 * truncation can take place when it's clear that the returned tuple does not
 * need one or more suffix key attributes.  We only need to keep firstright
 * attributes up to and including the first non-lastleft-equal attribute.
 * Caller's insertion scankey is used to compare the tuples; the scankey's
 * argument values are not considered here.
 *
 * Sometimes this routine will return a new pivot tuple that takes up more
 * space than firstright, because a new heap TID attribute had to be added to
 * distinguish lastleft from firstright.  This should only happen when the
 * caller is in the process of splitting a leaf page that has many logical
 * duplicates, where it's unavoidable.
 *
 * Note that returned tuple's t_tid offset will hold the number of attributes
 * present, so the original item pointer offset is not represented.  Caller
 * should only change truncated tuple's downlink.  Note also that truncated
 * key attributes are treated as containing "minus infinity" values by
 * _bt_compare().
 *
 * In the worst case (when a heap TID is appended) the size of the returned
 * tuple is the size of the first right tuple plus an additional MAXALIGN()'d
 * item pointer.  This guarantee is important, since callers need to stay
 * under the 1/3 of a page restriction on tuple size.  If this routine is ever
 * taught to truncate within an attribute/datum, it will need to avoid
 * returning an enlarged tuple to caller when truncation + TOAST compression
 * ends up enlarging the final datum.
 */
IndexTuple UBTreeTruncate(Relation rel, IndexTuple lastleft, IndexTuple firstright, BTScanInsert itup_key,
    bool itup_extended)
{
    TupleDesc itupdesc = RelationGetDescr(rel);
    int16 nkeyatts = IndexRelationGetNumberOfKeyAttributes(rel);
    int keepnatts;
    IndexTuple pivot;
    IndexTuple tidpivot;
    ItemPointer pivotheaptid;
    Size newsize;

    /*
     * We should only ever truncate non-pivot tuples from leaf pages.  It's
     * never okay to truncate when splitting an internal page.
     */
    Assert(!UBTreeTupleIsPivot(lastleft) && !UBTreeTupleIsPivot(firstright));
    Assert(itup_key != NULL);

    /* Determine how many attributes must be kept in truncated tuple */
    keepnatts = UBTreeKeepNatts(rel, lastleft, firstright, itup_key);

#ifdef DEBUG_NO_TRUNCATE
    /* Force truncation to be ineffective for testing purposes */
    keepnatts = nkeyatts + 1;
#endif

    if (UBTreeTupleIsPosting(firstright)) {
        UBTreePostingLayout layout;
        char unpacked_buf[UBTDefaultMaxItemSize];
        if (!UBTreeGetPostingLayout(rel, &layout)) {
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("posting tuple found in non-posting UBTree \"%s\"", RelationGetRelationName(rel))));
        }
        UBTreePostingUnpackTuple(&layout, firstright, 0, (IndexTuple)unpacked_buf);
        pivot = UBTreeIndexTruncateTuple(itupdesc, (IndexTuple)unpacked_buf, Min(keepnatts, nkeyatts), false);
    } else {
        pivot = UBTreeIndexTruncateTuple(itupdesc, firstright, Min(keepnatts, nkeyatts), itup_extended);
    }

    /*
     * If there is a distinguishing key attribute within pivot tuple, we're
     * done
     */
    if (keepnatts <= nkeyatts) {
        UBTreeTupleSetNAtts(pivot, keepnatts, false);
        return pivot;
    }

    /*
     * We have to store a heap TID in the new pivot tuple, since no non-TID
     * key attribute value in firstright distinguishes the right side of the
     * split from the left side.  nbtree conceptualizes this case as an
     * inability to truncate away any key attributes, since heap TID is
     * treated as just another key attribute (despite lacking a pg_attribute
     * entry).
     *
     * Use enlarged space that holds a copy of pivot.  We need the extra space
     * to store a heap TID at the end (using the special pivot tuple
     * representation).
     */
    newsize = MAXALIGN(IndexTupleSize(pivot)) + MAXALIGN(sizeof(ItemPointerData));
    tidpivot = (IndexTuple) palloc0(newsize);
    errno_t rc = memcpy_s(tidpivot, newsize, pivot, MAXALIGN(IndexTupleSize(pivot)));
    securec_check(rc, "\0", "\0");
    /* Cannot leak memory here */
    pfree(pivot);

    /*
     * Store all of firstright's key attribute values plus a tiebreaker heap
     * TID value in enlarged pivot tuple
     */
    tidpivot->t_info &= ~INDEX_SIZE_MASK;
    tidpivot->t_info |= newsize;
    UBTreeTupleSetNAtts(tidpivot, nkeyatts, true);
    pivotheaptid = UBTreeTupleGetHeapTID(tidpivot);

    /*
     * Lehman & Yao use lastleft as the leaf high key in all cases, but don't
     * consider suffix truncation.  It seems like a good idea to follow that
     * example in cases where no truncation takes place -- use lastleft's heap
     * TID.  (This is also the closest value to negative infinity that's
     * legally usable.)
     */
    ItemPointerCopy(UBTreeTupleGetMaxHeapTID(lastleft), pivotheaptid);

    /*
     * We're done.  Assert() that heap TID invariants hold before returning.
     *
     * Lehman and Yao require that the downlink to the right page, which is to
     * be inserted into the parent page in the second phase of a page split be
     * a strict lower bound on items on the right page, and a non-strict upper
     * bound for items on the left page.  Assert that heap TIDs follow these
     * invariants, since a heap TID value is apparently needed as a
     * tiebreaker.
     *
     * With multi-version index, several index tuples may indicate to the same
     * heap tuple. In this case, even TID can be equal.
     */
#ifndef DEBUG_NO_TRUNCATE
    Assert(ItemPointerCompare(UBTreeTupleGetMaxHeapTID(lastleft), UBTreeTupleGetHeapTID(firstright)) <= 0);
    Assert(ItemPointerCompare(pivotheaptid, UBTreeTupleGetHeapTID(lastleft)) >= 0);
    Assert(ItemPointerCompare(pivotheaptid, UBTreeTupleGetHeapTID(firstright)) <= 0);
#else
    /*
     * Those invariants aren't guaranteed to hold for lastleft + firstright
     * heap TID attribute values when they're considered here only because
     * DEBUG_NO_TRUNCATE is defined (a heap TID is probably not actually
     * needed as a tiebreaker).  DEBUG_NO_TRUNCATE must therefore use a heap
     * TID value that always works as a strict lower bound for items to the
     * right.  In particular, it must avoid using firstright's leading key
     * attribute values along with lastleft's heap TID value when lastleft's
     * TID happens to be greater than firstright's TID.
     */
    ItemPointerCopy(UBTreeTupleGetHeapTID(firstright), pivotheaptid);

    /*
     * Pivot heap TID should never be fully equal to firstright.  Note that
     * the pivot heap TID will still end up equal to lastleft's heap TID when
     * that's the only usable value.
     */
    ItemPointerSetOffsetNumber(pivotheaptid, OffsetNumberPrev(ItemPointerGetOffsetNumber(pivotheaptid)));
    Assert(ItemPointerCompare(pivotheaptid, UBTreeTupleGetHeapTID(firstright)) < 0);
#endif

    return tidpivot;
}

bool UBTreeItupEquals(IndexTuple itup1, IndexTuple itup2)
{
    if (itup1 == NULL || itup2 == NULL) {
        return false;
    }
    if (IndexTupleSize(itup1) == 0 || IndexTupleSize(itup2) == 0 ||
        IndexTupleSize(itup1) != IndexTupleSize(itup2) ||
        UBTreeTupleIsPosting(itup1) || UBTreeTupleIsPosting(itup2)) {
        return false;
    }
    /*
     * compare the binary directly. If these index tuples are formed from the
     * same uheap tuple, they should be exactly the same.
     */
    return memcmp(itup1, itup2, IndexTupleSize(itup1)) == 0;
}

bool UBTreeIncludeItupEquals(Relation rel, IndexTuple itup1, IndexTuple itup2)
{
    if (itup1 == NULL || itup2 == NULL) {
        return false;
    }
    if (IndexTupleSize(itup1) == 0 || IndexTupleSize(itup2) == 0 ||
        UBTreeTupleIsPosting(itup1) || UBTreeTupleIsPosting(itup2)) {
        return false;
    }

    /* Step2, check wheather ctids of itup1 and itup2 are equal. */
    ItemPointer ctid1 = &itup1->t_tid;
    ItemPointer ctid2 = &itup2->t_tid;
    if (ItemPointerCompare(ctid1, ctid2) != 0) {
        return false;
    }

    /* Step3, check wheather keys of itup1 and itup2 are equal. */
    TupleDesc itupdesc = RelationGetDescr(rel);
    BTScanInsert itupKey = UBTreeMakeScanKey(rel, itup1);
    int keysz = itupKey->keysz;
    ScanKey scankey = itupKey->scankeys;
    for (int i = 1; i <= keysz; i++, scankey++) {
        AttrNumber attno = scankey->sk_attno;
        Assert(attno == i);
        bool datumIsNull = false;
        bool skeyIsNull = ((scankey->sk_flags & SK_ISNULL) ? true : false);
        Datum datum = index_getattr(itup2, attno, itupdesc, &datumIsNull);

        if (datumIsNull && skeyIsNull) {
            continue; /* NULL equal NULL */
        }
        if (datumIsNull != skeyIsNull) {
            return false; /* NOT_NULL not equal NULL */
        }

        if (DatumGetInt32(FunctionCall2Coll(&scankey->sk_func,
                                            scankey->sk_collation, datum, scankey->sk_argument)) != 0) {
            return false;
        }
    }

    /* If we get here, the ctids and keys are equal. */
    return true;
}

static bool UBTreeVisibilityCheckCid(IndexScanDesc scan, IndexTuple itup, bool *needRecheck)
{
    BTScanOpaque so = (BTScanOpaque)scan->opaque;

    Relation relation = scan->indexRelation;
    bool isIncludeRelation =
        IndexRelationGetNumberOfAttributes(relation) != IndexRelationGetNumberOfKeyAttributes(relation);
    if ((!isIncludeRelation && UBTreeItupEquals((IndexTuple)so->lastSelfModifiedItup, itup)) ||
        (isIncludeRelation && UBTreeIncludeItupEquals(relation, (IndexTuple)so->lastSelfModifiedItup, itup))) {
        *needRecheck = false;
        return false; /* tuples with same key and TID will only returned once */
    }

    /* save this index tuple as lastSelfModifiedItup */
    /* Step1: Check that the buffer space is large enough. */
    uint newSize = 0;
    if (so->lastSelfModifiedItup == NULL) {
        newSize = IndexTupleSize(itup);
    } else if (so->lastSelfModifiedItupBufferSize < IndexTupleSize(itup)) {
        newSize = MAX(so->lastSelfModifiedItupBufferSize * 2, IndexTupleSize(itup));
        newSize = MIN(newSize, UBTDefaultMaxItemSize);
        pfree(so->lastSelfModifiedItup);
    }
    /* Step2: Extend when necessary. */
    if (newSize != 0) {
        so->lastSelfModifiedItup = (char*)palloc(newSize);
        so->lastSelfModifiedItupBufferSize = newSize;
    }
    /* Step3: Save the current IndexTuple. */
    errno_t rc = memcpy_s(so->lastSelfModifiedItup, UBTDefaultMaxItemSize, itup, IndexTupleSize(itup));
    securec_check(rc, "", "");

    *needRecheck = true;
    return true; /* treat as visible, but need recheck */
}

/*
 *  BtVisibilityCheck() -- check visibility
 *
 *      xmin/xmax come from _bt_itup_get_xmin_xmax(), in-progress or committed, won't be aborted at that moment.
 *
 *      xminCommitted && xmaxCommitted are just hint: true means committed, but false may also be committed.
 */
static bool UBTreeVisibilityCheckXid(TransactionId xmin, TransactionId xmax, bool xminCommitted, bool xmaxCommitted,
    Snapshot snapshot, Buffer buffer, bool isUpsert)
{
    if (snapshot->satisfies == SNAPSHOT_DIRTY && isUpsert) {
        bool xmaxVisible = xmaxCommitted || TransactionIdIsCurrentTransactionId(xmax);
        if (xmaxVisible) {
            return false;
        }
        return true;
    }

    /* only support MVCC and NOW, ereport used to locate bug */
    if (snapshot->satisfies != SNAPSHOT_VERSION_MVCC && 
        snapshot->satisfies != SNAPSHOT_MVCC && snapshot->satisfies != SNAPSHOT_NOW) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                errmsg("unsupported snapshot type %u for UBTree index.", snapshot->satisfies),
                errhint("This kind of operation may not supported.")));
    }

    /* handle snapshot MVCC */
    if (snapshot->satisfies == SNAPSHOT_VERSION_MVCC || snapshot->satisfies == SNAPSHOT_MVCC) {
        if (UBTreeXidSatisfiesMVCC(xmax, xmaxCommitted, snapshot, buffer)) {
            return false; /* already deleted */
        }
        if (!UBTreeXidSatisfiesMVCC(xmin, xminCommitted, snapshot, buffer)) {
            return false; /* have not inserted yet */
        }
    }

    /* handle snapshot NOW */
    if (snapshot->satisfies == SNAPSHOT_NOW) {
        return xminCommitted && !xmaxCommitted;
    }

    return true;
}

/*
 * BtXidSatisfiesMvcc() -- Check whether the xid is visible for the given MVCC snapshot.
 */
static bool UBTreeXidSatisfiesMVCC(TransactionId xid, bool committed, Snapshot snapshot, Buffer buffer)
{
    TransactionIdStatus ignore;

    if (!TransactionIdIsValid(xid))
        return false; /* invisible */
    if (xid == FrozenTransactionId)
        return true; /* frozen */

    /*
     * We can use snapshot's xmin/xmax as fast bypass after they become valid again.
     * Currently, snapshot's csn and xmin/xmax may be inconsistent. The reason is
     * that there is a problem with the cooperation of committing and subtransaction.
     */

    /* we can't tell visibility by snapshot's xmin/xmax alone, check snapshot */
    return XidVisibleInSnapshot(xid, snapshot, &ignore, (RecoveryInProgress() ? buffer : InvalidBuffer), NULL);
}

/*
 * BtKeepNatts - how many key attributes to keep when truncating.
 *
 * Caller provides two tuples that enclose a split point.  Caller's insertion
 * scankey is used to compare the tuples; the scankey's argument values are
 * not considered here.
 *
 * This can return a number of attributes that is one greater than the
 * number of key attributes for the index relation.  This indicates that the
 * caller must use a heap TID as a unique-ifier in new pivot tuple.
 */
static int UBTreeKeepNatts(Relation rel, IndexTuple lastleft, IndexTuple firstright, BTScanInsert itupKey)
{
    int nkeyatts = IndexRelationGetNumberOfKeyAttributes(rel);
    TupleDesc itupdesc = RelationGetDescr(rel);
    int	keepnatts;
    ScanKey	scankey;

    /*
     * _bt_compare() treats truncated key attributes as having the value minus
     * infinity, which would break searches within !heapkeyspace indexes.  We
     * must still truncate away non-key attribute values, though.
     */
    if (!itupKey->heapkeyspace)
        return nkeyatts;

    scankey = itupKey->scankeys;
    keepnatts = 1;
    for (int attnum = 1; attnum <= nkeyatts; attnum++, scankey++) {
        Datum datum1, datum2;
        bool isNull1 = false;
        bool isNull2 = false;

        datum1 = index_getattr(lastleft, attnum, itupdesc, &isNull1);
        datum2 = index_getattr(firstright, attnum, itupdesc, &isNull2);

        if (isNull1 != isNull2) {
            break;
        }

        if (!isNull1 && DatumGetInt32(FunctionCall2Coll(&scankey->sk_func, scankey->sk_collation, datum1, datum2)) != 0)
            break;

        keepnatts++;
    }

    return keepnatts;
}

/*
 * BtKeepNattsFast - fast bitwise variant of BtKeepNatts.
 *
 * This is exported so that a candidate split point can have its effect on
 * suffix truncation inexpensively evaluated ahead of time when finding a
 * split location.  A naive bitwise approach to datum comparisons is used to
 * save cycles.
 *
 * The approach taken here usually provides the same answer as BtKeepNatts
 * will (for the same pair of tuples from a heapkeyspace index), since the
 * majority of btree opclasses can never indicate that two datums are equal
 * unless they're bitwise equal after detoasting.
 *
 * These issues must be acceptable to callers, typically because they're only
 * concerned about making suffix truncation as effective as possible without
 * leaving excessive amounts of free space on either side of page split.
 * Callers can rely on the fact that attributes considered equal here are
 * definitely also equal according to BtKeepNatts.
 */
int UBTreeKeepNattsFast(Relation rel, IndexTuple lastleft, IndexTuple firstright)
{
    TupleDesc itupdesc = RelationGetDescr(rel);
    int keysz = (UBTreeTupleIsPosting(lastleft) || UBTreeTupleIsPosting(firstright))
        ? IndexRelationGetNumberOfKeyAttributes(rel)
        : (rel->rd_rel->relnatts);
    int keepnatts;

    keepnatts = 1;
    for (int attnum = 1; attnum <= keysz; attnum++) {
        Datum datum1, datum2;
        bool isNull1 = false;
        bool isNull2 = false;
        Form_pg_attribute att;

        datum1 = index_getattr(lastleft, attnum, itupdesc, &isNull1);
        datum2 = index_getattr(firstright, attnum, itupdesc, &isNull2);
        att = TupleDescAttr(itupdesc, attnum - 1);

        if (isNull1 != isNull2) {
            break;
        }

        if (!isNull1 && !DatumImageEq(datum1, datum2, att->attbyval, att->attlen))
            break;

        keepnatts++;
    }

    return keepnatts;
}

/*
 * Check if index tuple have appropriate number of attributes.
 */
bool UBTreeCheckNatts(const Relation index, bool heapkeyspace, Page page, OffsetNumber offnum)
{
    int16 natts = IndexRelationGetNumberOfAttributes(index);
    int16 nkeyatts = IndexRelationGetNumberOfKeyAttributes(index);
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    IndexTuple itup;
    int tupnatts;

    /*
     * We cannot reliably test a deleted or half-dead page, since they have
     * dummy high keys
     */
    if (P_IGNORE(opaque)) {
        return true;
    }

    Assert(offnum >= FirstOffsetNumber && offnum <= PageGetMaxOffsetNumber(page));

    itup = (IndexTuple) PageGetItem(page, PageGetItemId(page, offnum));

    if (P_ISLEAF(opaque) && offnum >= P_FIRSTDATAKEY(opaque)) {
        /*
         * Regular leaf tuples have as every index attributes
         */
        return (UBTreeTupleGetNAtts(itup, index) == natts);
    } else if (!P_ISLEAF(opaque) && offnum == P_FIRSTDATAKEY(opaque)) {
        /*
         * Leftmost tuples on non-leaf pages have no attributes, or haven't
         * INDEX_ALT_TID_MASK set in pg_upgraded indexes.
         */
        return (UBTreeTupleGetNAtts(itup, index) == 0 || ((itup->t_info & INDEX_ALT_TID_MASK) == 0));
    } else {
        /*
         * Pivot tuples stored in non-leaf pages and hikeys of leaf pages
         * contain only key attributes
         */
        if (!heapkeyspace) {
            return (UBTreeTupleGetNAtts(itup, index) <= nkeyatts);
        }
    }

    /* Handle heapkeyspace pivot tuples (excluding minus infinity items) */
    Assert(heapkeyspace);

    /*
     * Explicit representation of the number of attributes is mandatory with
     * heapkeyspace index pivot tuples, regardless of whether or not there are
     * non-key attributes.
     */
    if (!UBTreeTupleIsPivot(itup))
        return false;

    tupnatts = UBTreeTupleGetNAtts(itup, index);
    /*
     * Heap TID is a tiebreaker key attribute, so it cannot be untruncated
     * when any other key attribute is truncated
     */
    if (UBTreeTupleGetHeapTID(itup) != NULL && tupnatts != nkeyatts) {
        return false;
    }

    /*
     * Pivot tuple must have at least one untruncated key attribute (minus
     * infinity pivot tuples are the only exception).  Pivot tuples can never
     * represent that there is a value present for a key attribute that
     * exceeds pg_index.indnkeyatts for the index.
     */
    return tupnatts > 0 && tupnatts <= nkeyatts;
}

/*
 *  BtCheckThirdPage() -- check whether tuple fits on a btree page at all.
 *
 * We actually need to be able to fit three items on every page, so restrict
 * any one item to 1/3 the per-page available space.  Note that itemsz should
 * not include the ItemId overhead.
 *
 * It might be useful to apply TOAST methods rather than throw an error here.
 * Using out of line storage would break assumptions made by suffix truncation
 * and by contrib/amcheck, though.
 */
template void UBTreeCheckThirdPage<UBTPageOpaqueInternal>(Relation rel, Relation heap, 
    bool needheaptidspace, Page page, IndexTuple newtup);
template void UBTreeCheckThirdPage<UBTPCRPageOpaque>(Relation rel, Relation heap, 
    bool needheaptidspace, Page page, IndexTuple newtup);

template<typename Opaque>
void UBTreeCheckThirdPage(Relation rel, Relation heap, bool needheaptidspace, Page page, IndexTuple newtup)
{
    Size itemsz;
    Opaque opaque;

    itemsz = MAXALIGN(IndexTupleSize(newtup));
    /* Double check item size against limit */
    if (itemsz <= UBTMaxItemSize(page)) {
        return;
    }

    /*
     * Internal page insertions cannot fail here, because that would mean that
     * an earlier leaf level insertion that should have failed didn't
     */
    opaque = (Opaque) PageGetSpecialPointer(page);
    if (!P_ISLEAF(opaque))
        elog(ERROR, "cannot insert oversized tuple of size %zu on internal page of index \"%s\"",
             itemsz, RelationGetRelationName(rel));

    ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("index row size %lu exceeds maximum %lu for index \"%s\"", (unsigned long)itemsz,
                   (unsigned long)(UBTMaxItemSize(page)),
                   RelationGetRelationName(rel)),
            errdetail("Index row references tuple (%u,%u) in relation \"%s\".",
                      ItemPointerGetBlockNumber(&newtup->t_tid),
                      ItemPointerGetOffsetNumber(&newtup->t_tid),
                      heap ? RelationGetRelationName(heap) : "unknown"),
            errhint("Values larger than 1/3 of a buffer page cannot be indexed.\n"
                    "Consider a function index of an MD5 hash of the value, "
                    "or use full text indexing.")));
}

/*
 * UBTreeIsEqual() -- used in _bt_doinsert in check for duplicates.
 *
 * This is very similar to _bt_compare, except for NULL and negative infinity
 * handling. Rule is simple: NOT_NULL not equal NULL, NULL equal NULL.
 */
template bool UBTreeIsEqual<UBTPageOpaqueInternal>(Relation idxrel, Page page, 
    OffsetNumber offnum, int keysz, ScanKey scankey);
template bool UBTreeIsEqual<UBTPCRPageOpaque>(Relation idxrel, Page page, 
    OffsetNumber offnum, int keysz, ScanKey scankey);

template<typename Opaque>
bool UBTreeIsEqual(Relation idxrel, Page page, OffsetNumber offnum, int keysz, ScanKey scankey)
{
    TupleDesc itupdesc = RelationGetDescr(idxrel);
    IndexTuple itup;
    int i;

    /* Better be comparing to a leaf item */
    Assert(P_ISLEAF((Opaque)PageGetSpecialPointer(page)));
    Assert(offnum >= P_FIRSTDATAKEY((Opaque) PageGetSpecialPointer(page)));

    itup = (IndexTuple)PageGetItem(page, PageGetItemId(page, offnum));
    /* The first, non-null bigint is stored immediately after the
     * aligned header for plain and posting tuples. Only use bitwise
     * equality with the native comparator, never with a custom opclass. */
    if (keysz == 1 && scankey->sk_attno == 1 && !(scankey->sk_flags & SK_ISNULL) &&
        scankey->sk_func.fn_oid == F_BTINT8CMP &&
        TupleDescAttr(itupdesc, 0)->atttypid == INT8OID && !IndexTupleHasNulls(itup)) {
        int64 value;
        memcpy(&value, (char *)itup + IndexInfoFindDataOffset(0), sizeof(value));
        return value == DatumGetInt64(scankey->sk_argument);
    }
    /*
     * Index tuple shouldn't be truncated.	Despite we technically could
     * compare truncated tuple as well, this function should be only called
     * for regular non-truncated leaf tuples and P_HIKEY tuple on
     * rightmost leaf page.
     */
    for (i = 1; i <= keysz; i++, scankey++) {
        AttrNumber attno = scankey->sk_attno;
        Assert(attno == i);
        bool datumIsNull = false;
        bool skeyIsNull = ((scankey->sk_flags & SK_ISNULL) ? true : false);
        Datum datum = index_getattr(itup, attno, itupdesc, &datumIsNull);

        if (datumIsNull && skeyIsNull)
            continue; /* NULL equal NULL */
        if (datumIsNull != skeyIsNull)
            return false; /* NOT_NULL not equal NULL */

        if (DatumGetInt32(FunctionCall2Coll(&scankey->sk_func,
                                            scankey->sk_collation, datum, scankey->sk_argument)) != 0) {
            return false;
        }
    }

    /* if we get here, the keys are equal */
    return true;
}

static inline bool
ubt_posting_key_type_safe(Oid typid)
{
    switch (typid) {
        case BOOLOID:
        case CHAROID:
        case INT2OID:
        case INT4OID:
        case INT8OID:
        case OIDOID:
        case DATEOID:
        case TIMESTAMPOID:
        case TIMESTAMPTZOID:
        case UUIDOID:
            return true;
        default:
            return false;
    }
}

/*
 * Determine whether a non-unique RCR UBTree relation is eligible for
 * general-purpose key-prefix posting-list compression (all key columns
 * binary-equal fixed-width, all INCLUDE payload columns fixed-width).
 */
bool UBTreeGetPostingLayout(Relation rel, UBTreePostingLayout *layout)
{
    MemSet(layout, 0, sizeof(*layout));
    if (rel == NULL || rel->rd_index == NULL || rel->rd_rel == NULL ||
        !RelationIsUBTree(rel) || UBTreeIndexIsPCRType(rel) ||
        rel->rd_index->indisunique || RelationIsGlobalIndex(rel) ||
        RelationGetNamespace(rel) == PG_CATALOG_NAMESPACE ||
        RelationGetNamespace(rel) == PG_TOAST_NAMESPACE ||
        rel->rd_rel->relisshared) {
        return false;
    }

    TupleDesc tupdesc = RelationGetDescr(rel);
    int nkeyatts = IndexRelationGetNumberOfKeyAttributes(rel);
    int natts = IndexRelationGetNumberOfAttributes(rel);
    if (nkeyatts < 1 || natts < nkeyatts || natts > INDEX_MAX_KEYS || tupdesc->natts < natts) {
        return false;
    }

    uint32 off = 0;
    for (int k = 0; k < nkeyatts; k++) {
        Form_pg_attribute att = TupleDescAttr(tupdesc, k);
        if (att->attlen <= 0 || !ubt_posting_key_type_safe(att->atttypid)) {
            return false;
        }
        off = att_align_nominal(off, att->attalign) + (uint32)att->attlen;
    }
    uint32 key_data_len = off;

    uint32 include_data_off = off;
    if (natts > nkeyatts) {
        Form_pg_attribute first_inc = TupleDescAttr(tupdesc, nkeyatts);
        if (first_inc->attlen <= 0) {
            return false;
        }
        include_data_off = att_align_nominal(off, first_inc->attalign);
        off = include_data_off;
        for (int k = nkeyatts; k < natts; k++) {
            Form_pg_attribute att = TupleDescAttr(tupdesc, k);
            if (att->attlen <= 0) {
                return false;
            }
            off = att_align_nominal(off, att->attalign) + (uint32)att->attlen;
        }
    }

    uint32 payload_len = off - include_data_off;
    uint32 posting_off = MAXALIGN(sizeof(IndexTupleData) + include_data_off);
    uint32 entry_size = (uint32)sizeof(ItemPointerData) + payload_len;
    uint32 normal_itupsz = MAXALIGN(sizeof(IndexTupleData) + off);

    if (posting_off > 4096 || entry_size > 2048 || normal_itupsz > UBTDefaultMaxItemSize) {
        return false;
    }
    /* Only enable when a 2-item posting tuple strictly saves space over 2 normal tuples. */
    Size two_normal = 2 * (MAXALIGN(normal_itupsz) + TXNINFOSIZE + sizeof(ItemIdData));
    Size one_posting_2 = MAXALIGN(posting_off + 2 * entry_size) + TXNINFOSIZE + sizeof(ItemIdData);
    if (one_posting_2 >= two_normal) {
        return false;
    }
    if (posting_off + 2 * entry_size > UBT_MAX_POSTING_SIZE) {
        return false;
    }

    uint32 max_items = (UBT_MAX_POSTING_SIZE - posting_off) / entry_size;
    if (max_items > UBT_OFFSET_MASK) {
        max_items = UBT_OFFSET_MASK;
    }
    if (max_items < 2) {
        return false;
    }

    layout->eligible = true;
    layout->nkeyatts = (uint16)nkeyatts;
    layout->natts = (uint16)natts;
    layout->key_data_len = (uint16)key_data_len;
    layout->include_data_off = (uint16)include_data_off;
    layout->payload_len = (uint16)payload_len;
    layout->posting_off = (uint16)posting_off;
    layout->entry_size = (uint16)entry_size;
    layout->normal_itupsz = (uint16)normal_itupsz;
    layout->max_items = (uint16)max_items;
    return true;
}

IndexTuple UBTreeBuildPostingTuple(const UBTreePostingLayout *layout, IndexTuple base,
    IndexTuple *items, uint16 nitems)
{
    Assert(layout->eligible && nitems >= 2 && nitems <= layout->max_items);
    Size ptup_sz = MAXALIGN(layout->posting_off + (Size)nitems * layout->entry_size);
    IndexTuple ptup = (IndexTuple)palloc0(ptup_sz + TXNINFOSIZE);

    ptup->t_info = (unsigned short)ptup_sz;
    UBTreeTupleSetPosting(ptup, nitems, layout->posting_off, layout->entry_size);
    memcpy((char *)ptup + MAXALIGN(sizeof(IndexTupleData)),
           (char *)base + MAXALIGN(sizeof(IndexTupleData)),
           layout->include_data_off);
    char *dst = (char *)ptup + layout->posting_off;
    for (uint16 i = 0; i < nitems; i++) {
        IndexTuple src = items[i];
        memcpy(dst, &src->t_tid, sizeof(ItemPointerData));
        if (layout->payload_len > 0) {
            memcpy(dst + sizeof(ItemPointerData),
                   (char *)src + MAXALIGN(sizeof(IndexTupleData)) + layout->include_data_off,
                   layout->payload_len);
        }
        dst += layout->entry_size;
    }
    return ptup;
}

/* Binary search a posting tuple's strictly sorted heap TID array. Returns index or -1. */
int UBTreePostingFindTID(IndexTuple posting, ItemPointer target)
{
    uint16 n = UBTreeTupleGetNPosting(posting);
    uint16 esz = UBTreeTupleGetPostingEntrySize(posting);
    char *base = UBTreeTupleGetPostingBase(posting);
    int lo = 0;
    int hi = (int)n - 1;

    while (lo <= hi) {
        int mid = (lo + hi) >> 1;
        ItemPointer mtid = (ItemPointer)(base + (Size)mid * esz);
        int cmp = ItemPointerCompare(target, mtid);
        if (cmp == 0) {
            return mid;
        }
        if (cmp > 0) {
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }
    return -1;
}

static inline void ubt_posting_make_sub_selfdesc(IndexTuple orig, uint16 include_data_off,
    uint16 normal_itupsz, const UstoreIndexXidData *uxid, uint16 from, uint16 cnt,
    char *outbuf, uint16 *outlen)
{
    uint16 posting_off = UBTreeTupleGetPostingOff(orig);
    uint16 entry_size = UBTreeTupleGetPostingEntrySize(orig);
    uint16 payload_len = (uint16)(entry_size - sizeof(ItemPointerData));

    Assert(cnt >= 1);
    if (cnt == 1) {
        const char *entry = UBTreeTupleGetPostingEntry(orig, from);
        IndexTuple single = (IndexTuple)outbuf;
        memcpy(&single->t_tid, entry, sizeof(ItemPointerData));
        single->t_info = normal_itupsz;
        memcpy(outbuf + MAXALIGN(sizeof(IndexTupleData)),
               (char *)orig + MAXALIGN(sizeof(IndexTupleData)),
               include_data_off);
        if (payload_len > 0) {
            memcpy(outbuf + MAXALIGN(sizeof(IndexTupleData)) + include_data_off,
                   entry + sizeof(ItemPointerData),
                   payload_len);
        }
        memcpy(outbuf + normal_itupsz, uxid, TXNINFOSIZE);
        *outlen = (uint16)(normal_itupsz + TXNINFOSIZE);
    } else {
        Size ptup_sz = MAXALIGN(posting_off + (Size)cnt * entry_size);
        memset(outbuf, 0, ptup_sz);
        IndexTuple ptup = (IndexTuple)outbuf;
        ptup->t_info = (unsigned short)ptup_sz;
        UBTreeTupleSetPosting(ptup, cnt, posting_off, entry_size);
        memcpy(outbuf + MAXALIGN(sizeof(IndexTupleData)),
               (char *)orig + MAXALIGN(sizeof(IndexTupleData)),
               include_data_off);
        memcpy(outbuf + posting_off,
               UBTreeTupleGetPostingEntry(orig, from),
               (Size)cnt * entry_size);
        memcpy(outbuf + ptup_sz, uxid, TXNINFOSIZE);
        *outlen = (uint16)(ptup_sz + TXNINFOSIZE);
    }
}

/*
 * Self-describing deterministic page mutation for posting-entry delete, shared
 * identically by primary (UBTreeDeleteFromPosting) and WAL redo.
 * Uses fast in-place shrink + PageAddItem when PageGetExactFreeSpace suffices,
 * avoiding full-page PageRepairFragmentation on hot concurrent deletes.
 */
void UBTreePostingApplyDeleteOnPage(Page page, OffsetNumber offset, uint16 posting_idx,
    uint16 include_data_off, uint16 normal_itupsz, TransactionId xid, TransactionId last_delete_xid,
    bool isRollbackIndex)
{
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    ItemId iid = PageGetItemId(page, offset);
    uint16 orig_len = ItemIdGetLength(iid);
    IndexTuple orig = (IndexTuple)PageGetItem(page, iid);
    Assert(UBTreeTupleIsPosting(orig));

    uint16 n = UBTreeTupleGetNPosting(orig);
    Assert(n >= 2 && posting_idx < n);

    UstoreIndexXidData orig_uxid;
    memcpy(&orig_uxid, UstoreIndexTupleGetXid(orig), TXNINFOSIZE);
    bool orig_frozen = IndexItemIdIsFrozen(iid);

    UstoreIndexXidData del_uxid = orig_uxid;
    del_uxid.xmax = NormalTransactionIdToShort(opaque->xid_base, xid);

    char bufs[3][UBT_MAX_POSTING_SIZE + TXNINFOSIZE + 32];
    uint16 lens[3];
    bool is_del[3] = {false, false, false};
    uint16 nnew = 0;
    int16 active_new = 0;

    if (posting_idx > 0) {
        ubt_posting_make_sub_selfdesc(orig, include_data_off, normal_itupsz, &orig_uxid,
                                      0, posting_idx, bufs[nnew], &lens[nnew]);
        nnew++;
        active_new++;
    }
    ubt_posting_make_sub_selfdesc(orig, include_data_off, normal_itupsz, &del_uxid,
                                  posting_idx, 1, bufs[nnew], &lens[nnew]);
    is_del[nnew] = true;
    nnew++;
    if (posting_idx + 1 < n) {
        ubt_posting_make_sub_selfdesc(orig, include_data_off, normal_itupsz, &orig_uxid,
                                      (uint16)(posting_idx + 1), (uint16)(n - 1 - posting_idx),
                                      bufs[nnew], &lens[nnew]);
        nnew++;
        active_new++;
    }

    /*
     * Fast in-place path: overwrite orig in place with one active subrange
     * (guaranteed <= orig_len) and PageAddItem only the remaining 1 or 2 items,
     * skipping PageIndexMultiDelete / PageRepairFragmentation whenever exact
     * contiguous free space suffices.
     */
    bool done_inplace = false;
    Size exact_free = PageGetExactFreeSpace(page);
    if (posting_idx == n - 1 && lens[0] <= orig_len &&
        exact_free >= MAXALIGN(lens[1]) + sizeof(ItemIdData)) {
        /* [left (in-place at offset), del (added at offset+1)] */
        memcpy((char *)orig, bufs[0], lens[0]);
        iid->lp_len = lens[0];
        OffsetNumber del_off = OffsetNumberNext(offset);
        if (PageAddItem(page, (Item)bufs[1], lens[1], del_off, false, false) == InvalidOffsetNumber) {
            ereport(PANIC, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("UBTreePostingApplyDeleteOnPage: inplace tail add failed at off %u", del_off)));
        }
        ItemId diid = PageGetItemId(page, del_off);
        if (orig_frozen) {
            IndexItemIdSetFrozen(diid);
        }
        if (isRollbackIndex) {
            ItemIdMarkDead(diid);
        }
        done_inplace = true;
    } else if (posting_idx == 0 && lens[1] <= orig_len &&
               exact_free >= MAXALIGN(lens[0]) + sizeof(ItemIdData)) {
        /* [del (added at offset), right (in-place, shifted to offset+1)] */
        memcpy((char *)orig, bufs[1], lens[1]);
        iid->lp_len = lens[1];
        if (PageAddItem(page, (Item)bufs[0], lens[0], offset, false, false) == InvalidOffsetNumber) {
            ereport(PANIC, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("UBTreePostingApplyDeleteOnPage: inplace head add failed at off %u", offset)));
        }
        ItemId diid = PageGetItemId(page, offset);
        if (orig_frozen) {
            IndexItemIdSetFrozen(diid);
        }
        if (isRollbackIndex) {
            ItemIdMarkDead(diid);
        }
        done_inplace = true;
    } else if (posting_idx > 0 && posting_idx + 1 < n && lens[0] <= orig_len &&
               exact_free >= MAXALIGN(lens[1]) + MAXALIGN(lens[2]) + 2 * sizeof(ItemIdData)) {
        /* [left (in-place at offset), del (offset+1), right (offset+2)] */
        memcpy((char *)orig, bufs[0], lens[0]);
        iid->lp_len = lens[0];
        OffsetNumber del_off = OffsetNumberNext(offset);
        OffsetNumber right_off = (OffsetNumber)(offset + 2);
        if (PageAddItem(page, (Item)bufs[1], lens[1], del_off, false, false) == InvalidOffsetNumber ||
            PageAddItem(page, (Item)bufs[2], lens[2], right_off, false, false) == InvalidOffsetNumber) {
            ereport(PANIC, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("UBTreePostingApplyDeleteOnPage: inplace mid add failed at off %u", offset)));
        }
        ItemId diid = PageGetItemId(page, del_off);
        ItemId riid = PageGetItemId(page, right_off);
        if (orig_frozen) {
            IndexItemIdSetFrozen(diid);
            IndexItemIdSetFrozen(riid);
        }
        if (isRollbackIndex) {
            ItemIdMarkDead(diid);
        }
        done_inplace = true;
    }

    if (!done_inplace) {
        OffsetNumber deloff = offset;
        PageIndexMultiDelete(page, &deloff, 1);
        for (uint16 k = 0; k < nnew; k++) {
            OffsetNumber off = (OffsetNumber)(offset + k);
            if (PageAddItem(page, (Item)bufs[k], lens[k], off, false, false) == InvalidOffsetNumber) {
                ereport(PANIC, (errcode(ERRCODE_INDEX_CORRUPTED),
                    errmsg("UBTreePostingApplyDeleteOnPage: add item %u/%u (len %u) failed at off %u",
                           k, nnew, lens[k], off)));
            }
            ItemId niid = PageGetItemId(page, off);
            if (orig_frozen) {
                IndexItemIdSetFrozen(niid);
            }
            if (is_del[k] && isRollbackIndex) {
                ItemIdMarkDead(niid);
            }
        }
    }

    opaque->activeTupleCount += (active_new - 1);
    if (TransactionIdIsValid(last_delete_xid) &&
        TransactionIdPrecedes(opaque->last_delete_xid, last_delete_xid)) {
        opaque->last_delete_xid = last_delete_xid;
    }
    opaque->btpo_flags &= ~UBTP_ALL_FROZEN;
}

/*
 * Self-describing deterministic page mutation for splitting a posting tuple in
 * two at split_idx (for an interior heap-TID insert), shared by primary and redo.
 */
void UBTreePostingApplySplitOnPage(Page page, OffsetNumber offset, uint16 split_idx,
    uint16 include_data_off, uint16 normal_itupsz)
{
    UBTPageOpaqueInternal opaque = (UBTPageOpaqueInternal)PageGetSpecialPointer(page);
    ItemId iid = PageGetItemId(page, offset);
    uint16 orig_len = ItemIdGetLength(iid);
    IndexTuple orig = (IndexTuple)PageGetItem(page, iid);
    Assert(UBTreeTupleIsPosting(orig));

    uint16 n = UBTreeTupleGetNPosting(orig);
    Assert(split_idx >= 1 && split_idx < n);

    UstoreIndexXidData orig_uxid;
    memcpy(&orig_uxid, UstoreIndexTupleGetXid(orig), TXNINFOSIZE);
    bool orig_frozen = IndexItemIdIsFrozen(iid);

    char left_buf[UBT_MAX_POSTING_SIZE + TXNINFOSIZE + 32];
    char right_buf[UBT_MAX_POSTING_SIZE + TXNINFOSIZE + 32];
    uint16 left_len = 0, right_len = 0;
    ubt_posting_make_sub_selfdesc(orig, include_data_off, normal_itupsz, &orig_uxid,
                                  0, split_idx, left_buf, &left_len);
    ubt_posting_make_sub_selfdesc(orig, include_data_off, normal_itupsz, &orig_uxid,
                                  split_idx, (uint16)(n - split_idx), right_buf, &right_len);

    if (left_len <= orig_len && PageGetExactFreeSpace(page) >= MAXALIGN(right_len) + sizeof(ItemIdData)) {
        memcpy((char *)orig, left_buf, left_len);
        iid->lp_len = left_len;
        OffsetNumber right_off = OffsetNumberNext(offset);
        if (PageAddItem(page, (Item)right_buf, right_len, right_off, false, false) == InvalidOffsetNumber) {
            ereport(PANIC, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("UBTreePostingApplySplitOnPage: inplace add failed at off %u", right_off)));
        }
        if (orig_frozen) {
            IndexItemIdSetFrozen(PageGetItemId(page, right_off));
        }
    } else {
        OffsetNumber deloff = offset;
        PageIndexMultiDelete(page, &deloff, 1);
        if (PageAddItem(page, (Item)left_buf, left_len, offset, false, false) == InvalidOffsetNumber ||
            PageAddItem(page, (Item)right_buf, right_len, OffsetNumberNext(offset), false, false) == InvalidOffsetNumber) {
            ereport(PANIC, (errcode(ERRCODE_INDEX_CORRUPTED),
                errmsg("UBTreePostingApplySplitOnPage: fallback add failed at off %u", offset)));
        }
        if (orig_frozen) {
            IndexItemIdSetFrozen(PageGetItemId(page, offset));
            IndexItemIdSetFrozen(PageGetItemId(page, OffsetNumberNext(offset)));
        }
    }

    opaque->activeTupleCount += 1;
    opaque->btpo_flags &= ~UBTP_ALL_FROZEN;
}

static inline Oid ubt_eq_func_to_typid(Oid funcid)
{
    switch (funcid) {
        case F_INT8EQ: return INT8OID;
        case F_INT4EQ: return INT4OID;
        case F_INT2EQ: return INT2OID;
        case F_OIDEQ:  return OIDOID;
        case F_BOOLEQ: return BOOLOID;
        default:       return InvalidOid;
    }
}

/*
 * General-purpose extraction of simple fixed-width equality filter clauses
 * ("Var = Param/Const") from a scan's plan->qual onto columns present in a
 * non-PCR RCR UBTree index (including INCLUDE columns).
 */
bool UBTreeExtractIdxFilterKeys(Relation index, List *qual, ParamListInfo params,
    UBTreeIdxFilterKey *out_keys, int *out_param_ids, AttrNumber *out_table_attnos,
    int *out_nkeys, bool *all_covered)
{
    *out_nkeys = 0;
    *all_covered = false;
    if (index == NULL || index->rd_index == NULL || qual == NIL ||
        !RelationIsUBTree(index) || UBTreeIndexIsPCRType(index) ||
        RelationIsGlobalIndex(index)) {
        return false;
    }

    TupleDesc tupdesc = RelationGetDescr(index);
    int natts = IndexRelationGetNumberOfAttributes(index);
    if (natts <= 0 || natts > INDEX_MAX_KEYS || tupdesc->natts < natts) {
        return false;
    }

    /* Precompute exact byte offsets of fixed-width attributes in non-null IndexTuple data. */
    int16 att_offs[INDEX_MAX_KEYS];
    uint32 off = 0;
    bool fixed_prefix_ok = true;
    for (int k = 0; k < natts; k++) {
        Form_pg_attribute att = TupleDescAttr(tupdesc, k);
        if (!fixed_prefix_ok || att->attlen <= 0) {
            fixed_prefix_ok = false;
            att_offs[k] = -1;
        } else {
            off = att_align_nominal(off, att->attalign);
            att_offs[k] = (int16)off;
            off += (uint32)att->attlen;
        }
    }

    int n = 0;
    bool covered = true;
    ListCell *lc = NULL;
    foreach (lc, qual) {
        Expr *clause = (Expr *)lfirst(lc);
        if (!IsA(clause, OpExpr)) {
            covered = false;
            continue;
        }
        OpExpr *op = (OpExpr *)clause;
        if (list_length(op->args) != 2) {
            covered = false;
            continue;
        }
        Oid typid = ubt_eq_func_to_typid(op->opfuncid);
        if (typid == InvalidOid) {
            covered = false;
            continue;
        }

        Expr *lhs = (Expr *)linitial(op->args);
        Expr *rhs = (Expr *)lsecond(op->args);
        while (lhs != NULL && IsA(lhs, RelabelType)) {
            lhs = ((RelabelType *)lhs)->arg;
        }
        while (rhs != NULL && IsA(rhs, RelabelType)) {
            rhs = ((RelabelType *)rhs)->arg;
        }
        if (lhs == NULL || rhs == NULL) {
            covered = false;
            continue;
        }
        if (!IsA(lhs, Var) && IsA(rhs, Var)) {
            Expr *tmp = lhs;
            lhs = rhs;
            rhs = tmp;
        }
        if (!IsA(lhs, Var) || (!IsA(rhs, Param) && !IsA(rhs, Const))) {
            covered = false;
            continue;
        }
        Var *var = (Var *)lhs;
        if (var->varattno <= 0 || var->vartype != typid) {
            covered = false;
            continue;
        }

        /* Find matching column in index's indkey[0..natts-1] (including INCLUDE cols). */
        int idx_col = -1;
        for (int k = 0; k < natts; k++) {
            if (index->rd_index->indkey.values[k] == var->varattno &&
                att_offs[k] >= 0 && TupleDescAttr(tupdesc, k)->atttypid == typid) {
                idx_col = k;
                break;
            }
        }
        if (idx_col < 0) {
            covered = false;
            continue;
        }

        if (n >= UBT_MAX_IDX_FILTER_KEYS) {
            covered = false;
            continue;
        }

        UBTreeIdxFilterKey fk;
        fk.attno = (AttrNumber)(idx_col + 1);
        fk.typid = typid;
        fk.data_off = (uint16)att_offs[idx_col];
        int param_id = 0;
        if (IsA(rhs, Const)) {
            Const *c = (Const *)rhs;
            if (c->consttype != typid) {
                covered = false;
                continue;
            }
            fk.is_null = c->constisnull;
            fk.value = c->constvalue;
        } else {
            Param *p = (Param *)rhs;
            if (p->paramkind != PARAM_EXTERN || p->paramid <= 0 || p->paramtype != typid) {
                covered = false;
                continue;
            }
            param_id = p->paramid;
            if (params != NULL && p->paramid <= params->numParams) {
                fk.is_null = params->params[p->paramid - 1].isnull;
                fk.value = params->params[p->paramid - 1].value;
            } else {
                fk.is_null = false;
                fk.value = (Datum)0;
            }
        }

        out_keys[n] = fk;
        if (out_param_ids != NULL) {
            out_param_ids[n] = param_id;
        }
        if (out_table_attnos != NULL) {
            out_table_attnos[n] = var->varattno;
        }
        n++;
    }

    *out_nkeys = n;
    *all_covered = (covered && n > 0);
    return (n > 0);
}
