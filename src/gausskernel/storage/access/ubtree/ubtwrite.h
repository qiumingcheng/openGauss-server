/* Private helpers shared by the UBTree writers. */
#ifndef UBTWRITE_H
#define UBTWRITE_H

#include "access/ubtree.h"
#include "access/genam.h"
#include "catalog/pg_type.h"
#include "utils/fmgroids.h"

/*
 * Keep an ordinary one-column insertion scan key on the stack. A full
 * BTScanInsertData would reserve INDEX_MAX_KEYS entries even for one key.
 * The comparator and flags are exactly those of UBTreeMakeScanKey. Never
 * set graphint8 here, since writes need heap TID and posting comparisons.
 */
union UBTreeWriteKey {
    uint64 align;
    char data[offsetof(BTScanInsertData, scankeys) + sizeof(ScanKeyData)];
};

static inline BTScanInsert UBTreeMakeWriteKey(Relation rel, IndexTuple itup, UBTreeWriteKey *storage)
{
    if (IndexRelationGetNumberOfKeyAttributes(rel) != 1 || IndexTupleHasNulls(itup) ||
        UBTreeTupleIsPivot(itup) || UBTreeTupleIsPosting(itup) ||
        TupleDescAttr(RelationGetDescr(rel), 0)->atttypid != INT8OID) {
        return UBTreeMakeScanKey(rel, itup);
    }

    BTScanInsert key = (BTScanInsert)storage->data;
    key->heapkeyspace = true;
    key->allequalimage = false;
    key->anynullkeys = false;
    key->nextkey = false;
    key->pivotsearch = false;
    key->graphint8 = false;
    key->keysz = 1;
    key->scantid = &itup->t_tid;
    bool isnull = false;
    Datum value = index_getattr(itup, 1, RelationGetDescr(rel), &isnull);
    Assert(!isnull);
    uint32 flags = ((uint16)rel->rd_indoption[0]) << SK_BT_INDOPTION_SHIFT;
    FmgrInfo *proc = index_getprocinfo(rel, 1, (uint16)BTORDER_PROC);
    ScanKeyEntryInitializeWithInfo(&key->scankeys[0], flags, 1, InvalidStrategy, InvalidOid,
                                   rel->rd_indcollation[0], proc, value);
    return key;
}

static inline void UBTreeReleaseWriteKey(BTScanInsert key, UBTreeWriteKey *storage)
{
    if (key != (BTScanInsert)storage->data) {
        pfree(key);
    }
}

/* A relation-size lower bound is valid only inside one locked batch. */
extern bool UBTreeTryBatchLeafWrite(Relation rel, BTScanInsert key, Buffer *bufP,
    Size itemsz, BlockNumber *batchBlocks, BTGraphL1Cache *batchDir);
#endif
