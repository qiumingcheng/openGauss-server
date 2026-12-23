/* Integer B-tree AM for DStore row relations. PostgreSQL owns SQL index
 * metadata, DStore owns both key and row changes in the same transaction. */
static int64 integerKey(Datum datum, Oid type)
{
    switch (type) {
        case INT8OID: return DatumGetInt64(datum);
        case INT4OID: return DatumGetInt32(datum);
        case INT2OID: return DatumGetInt16(datum);
        default:
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DStore requires an integer key")));
    }
    return 0;
}

static void indexCommand(Relation index, RowOp op, ItemPointer tid, int64 value, uint32 flags)
{
    rowConnect();
    if (state.fresh)
        flags |= 0x80000000U;
    if (index->rd_index->indisunique)
        flags |= 0x100;
    RowCommand q = {tid ? rowGetTid(tid) : 0, op, index->rd_node.dbNode, index->rd_node.relNode,
                    GetCurrentCommandId(true), sizeof(value), flags};
    rowCheck(rowIO(&q, sizeof(q), true) && rowIO(&value, sizeof(value), true));
}

static void keyChange(Relation index, Relation heap, HeapTuple t, RowOp op)
{
    int attr = index->rd_index->indkey.values[0];
    bool isNull;
    Datum key = heap_getattr(t, attr, RelationGetDescr(heap), &isNull);
    Oid type = TupleDescAttr(RelationGetDescr(heap), attr - 1)->atttypid;
    indexCommand(index, op, &t->t_self, isNull ? 0 : integerKey(key, type), isNull ? 0x200 : 0);
    RowReply r;
    rowCheck(rowIO(&r, sizeof(r), false) && !r.bytes);
    if (r.code == 1)
        ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
                        errmsg("duplicate key violates DStore index \"%s\"", RelationGetRelationName(index))));
    rowCheck(!r.code);
}

static void rowIndexes(Relation heap, HeapTuple oldTuple, HeapTuple newTuple)
{
    List *indexes = RelationGetIndexList(heap);
    ListCell *it = NULL;
    foreach (it, indexes) {
        Relation index = index_open(lfirst_oid(it), RowExclusiveLock);
        if (index->rd_index->indisready) {
            if (oldTuple)
                keyChange(index, heap, oldTuple, INDEX_REMOVE);
            if (newTuple)
                keyChange(index, heap, newTuple, INDEX_ADD);
        }
        index_close(index, RowExclusiveLock);
    }
    list_free(indexes);
}

IndexBuildResult *rowBuild(Relation heap, Relation index)
{
    IndexBuildResult *result = (IndexBuildResult *)palloc0(sizeof(IndexBuildResult));
    TableScanDesc scan = heap_beginscan(heap, GetLatestSnapshot(), 0, NULL);
    HeapTuple tup;
    while ((tup = heap_getnext(scan, ForwardScanDirection)) != NULL) {
        state.dirty = true;
        keyChange(index, heap, tup, INDEX_ADD);
        result->heap_tuples++;
        result->index_tuples++;
    }
    heap_endscan(scan);
    return result;
}

struct IndexRows {
    MemoryContext memory;
    List *tids;
    ListCell *next;
    ListCell *mark;
    bool started;
};

void rowIndexBegin(IndexScanDesc scan)
{
    IndexRows *data = (IndexRows *)palloc0(sizeof(IndexRows));
    data->memory = AllocSetContextCreate(CurrentMemoryContext, "DStore index scan", ALLOCSET_DEFAULT_SIZES);
    scan->opaque = data;
}

void rowIndexReset(IndexScanDesc scan, ScanKey key, int nkeys, bool end)
{
    IndexRows *data = (IndexRows *)scan->opaque;
    if (end) {
        MemoryContextDelete(data->memory);
        pfree(data);
        scan->opaque = NULL;
        return;
    }
    MemoryContextReset(data->memory);
    data->tids = NIL;
    data->next = data->mark = NULL;
    data->started = false;
    if (key && nkeys > 0) {
        errno_t rc = memcpy_s(scan->keyData, sizeof(ScanKeyData)*scan->numberOfKeys, key, sizeof(ScanKeyData)*nkeys);
        securec_check(rc, "", "");
    }
}

void rowIndexMark(IndexScanDesc scan, bool restore)
{
    IndexRows *data = (IndexRows *)scan->opaque;
    if (restore)
        data->next = data->mark;
    else
        data->mark = data->next;
}

bool rowIndexNext(IndexScanDesc scan, ScanDirection dir)
{
    IndexRows *data = (IndexRows *)scan->opaque;
    if (!data->started) {
        Relation index = scan->indexRelation;
        int64 value = 0;
        uint32 flags = 0;
        if (scan->numberOfKeys) {
            ScanKey k = scan->keyData;
            if (k->sk_attno != 1 || k->sk_flags || k->sk_strategy < 1 || k->sk_strategy > 5)
                ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported DStore index condition")));
            Oid type = k->sk_subtype ? k->sk_subtype : index->rd_opcintype[0];
            value = integerKey(k->sk_argument, type);
            flags = k->sk_strategy;
        }
        if (ScanDirectionIsBackward(dir))
            flags |= 0x10;
        indexCommand(index, INDEX_LOOKUP, NULL, value, flags);
        MemoryContext old = MemoryContextSwitchTo(data->memory);
        for (;;) {
            RowReply r;
            rowCheck(rowIO(&r, sizeof(r), false) && !r.bytes && !r.code);
            if (!r.tid)
                break;
            ItemPointer tid = (ItemPointer)palloc(sizeof(ItemPointerData));
            rowSetTid(tid, r.tid);
            data->tids = lappend(data->tids, tid);
        }
        data->next = list_head(data->tids);
        data->started = true;
        MemoryContextSwitchTo(old);
    }
    if (!data->next)
        return false;
    scan->xs_ctup.t_self = *(ItemPointer)lfirst(data->next);
    data->next = lnext(data->next);
    scan->xs_recheck = scan->numberOfKeys > 1;
    return true;
}
