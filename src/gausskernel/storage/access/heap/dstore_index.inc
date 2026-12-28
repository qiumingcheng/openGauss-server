/* High-performance integer B-tree AM for DStore row relations (Wave 1).
 * Features:
 * - Dual-bound multi-key pushdown (eliminates range scan full-tail fetch!)
 * - Fused INDEX_LOOKUP_ROWS (1 SHM RTT returns index match + heap tuple!)
 * - Zero-alloc inline 4KB buffer for point lookups
 * - Batched sorted INDEX_ADD_BATCH for CREATE INDEX
 */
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

IndexBuildResult *rowBuild(Relation heap, Relation index)
{
    flushWrites();
    IndexBuildResult *result = (IndexBuildResult *)palloc0(sizeof(IndexBuildResult));
    int attr = index->rd_index->indkey.values[0];
    TupleDesc desc = RelationGetDescr(heap);
    Form_pg_attribute att = TupleDescAttr(desc, attr - 1);
    Oid type = att->atttypid;
    if (type != INT8OID && type != INT4OID && type != INT2OID)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DStore requires an integer key")));

    // Wave 2 Fast Path: native bottom-up DStore BtreeBuild directly on dedicated table heap!
    // Compute fixed byte offset if all preceding columns are fixed-width.
    int32_t fixedOff = att->attcacheoff;
    if (fixedOff < 0) {
        int32_t off = 0;
        bool allFixed = true;
        for (int c = 0; c < attr - 1; ++c) {
            Form_pg_attribute pa = TupleDescAttr(desc, c);
            if (pa->attlen <= 0) { allFixed = false; break; }
            off = att_align_nominal(off, pa->attalign);
            off += pa->attlen;
        }
        if (allFixed)
            fixedOff = att_align_nominal(off, att->attalign);
    }

    if (fixedOff >= 0) {
        CommandId cid = GetCurrentCommandId(true);
        uint32_t flags = prepareTxnFlags(cid, true);
        reapAsyncIfPending();
        IndexBuildFastHdr hdr = {};
        hdr.heap_rel = heap->rd_node.relNode;
        hdr.is_unique = index->rd_index->indisunique ? 1u : 0u;
        hdr.attno = attr;
        hdr.attcacheoff = fixedOff;
        hdr.atttypid = type;
        hdr.off_infomask = (uint32_t)offsetof(HeapTupleHeaderData, t_infomask);
        hdr.off_hoff = (uint32_t)offsetof(HeapTupleHeaderData, t_hoff);
        hdr.off_bits = (uint32_t)offsetof(HeapTupleHeaderData, t_bits);
        memcpy(state.shm->data, &hdr, sizeof(hdr));
        RowCommand q = {0, INDEX_BUILD_FAST, index->rd_node.dbNode, index->rd_node.relNode,
                        cid, sizeof(hdr), flags};
        rowCheck(shmCallNoThrow(q, sizeof(hdr)));
        if (state.shm->reply.code == 0) {
            result->heap_tuples = (double)state.shm->reply.tid;
            result->index_tuples = (double)state.shm->reply.tid;
            return result;
        }
        if (state.shm->reply.code == 1)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
                            errmsg("duplicate key violates DStore index \"%s\"", RelationGetRelationName(index))));
        // reply.code == 2 -> fallback to INDEX_ADD_BATCH cleanly!
    }

    uint32_t baseFlags = index->rd_index->indisunique ? 0x100u : 0u;
    const uint32_t maxEntries = (SHM_DATA_BYTES - 4096u) / sizeof(BatchIndexEntry);
    BatchIndexEntry *entries = (BatchIndexEntry *)palloc(maxEntries * sizeof(BatchIndexEntry));
    uint32_t count = 0;

    auto sendBatch = [&]() {
        if (count == 0)
            return;
        CommandId cid = GetCurrentCommandId(true);
        uint32_t flags = prepareTxnFlags(cid, true);
        reapAsyncIfPending();
        uint32_t bytes = count * sizeof(BatchIndexEntry);
        memcpy(state.shm->data, entries, bytes);
        RowCommand q = {0, INDEX_ADD_BATCH, index->rd_node.dbNode, index->rd_node.relNode, cid, bytes, flags};
        rowCheck(shmCallNoThrow(q, bytes));
        if (state.shm->reply.code == 1) {
            pfree(entries);
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
                            errmsg("duplicate key violates DStore index \"%s\"", RelationGetRelationName(index))));
        }
        rowCheck(state.shm->reply.code == 0);
        count = 0;
    };

    TableScanDesc scan = heap_beginscan(heap, GetLatestSnapshot(), 0, NULL);
    HeapTuple tup;
    while ((tup = heap_getnext(scan, ForwardScanDirection)) != NULL) {
        bool isNull = false;
        Datum key = heap_getattr(tup, attr, RelationGetDescr(heap), &isNull);
        entries[count].tid = rowGetTid(&tup->t_self);
        entries[count].key = isNull ? 0 : integerKey(key, type);
        entries[count].flags = baseFlags | (isNull ? 0x200u : 0u);
        entries[count].pad = 0;
        ++count;
        result->heap_tuples++;
        result->index_tuples++;
        if (count >= maxEntries)
            sendBatch();
    }
    heap_endscan(scan);
    sendBatch();
    pfree(entries);
    return result;
}

struct IndexRows {
    MemoryContext cxt;
    uint8_t inlineBuf[4096];
    uint8_t *dynBuf;
    uint32_t dynCap;
    uint8_t *activeBuf;
    uint32_t chunkLen;
    uint32_t chunkPos;
    uint32_t markPos;
    bool started;
    bool remoteMore;
};

void rowIndexBegin(IndexScanDesc scan)
{
    IndexRows *data = (IndexRows *)palloc(sizeof(IndexRows));
    data->cxt = CurrentMemoryContext;
    data->dynBuf = NULL;
    data->dynCap = 0;
    data->activeBuf = data->inlineBuf;
    data->chunkLen = 0;
    data->chunkPos = 0;
    data->markPos = 0;
    data->started = false;
    data->remoteMore = false;
    scan->opaque = data;
}

void rowIndexReset(IndexScanDesc scan, ScanKey key, int nkeys, bool end)
{
    IndexRows *data = (IndexRows *)scan->opaque;
    if (data->remoteMore && state.shm && !state.failed) {
        RowCommand q = {0, INDEX_LOOKUP_CLOSE, 0, 0, 0, 0, 0};
        (void)shmCallNoThrow(q, 0);
    }
    data->remoteMore = false;
    data->started = false;
    data->chunkLen = 0;
    data->chunkPos = 0;
    data->markPos = 0;
    state.prefPtr = NULL;
    state.lastScanExhausted = false;
    if (state.lastRefPtr != NULL) {
        state.lastRefPtr = NULL;
        state.lastTid = 0;
    }
    if (end) {
        if (data->dynBuf) pfree(data->dynBuf);
        pfree(data);
        scan->opaque = NULL;
        return;
    }
    if (key && nkeys > 0) {
        errno_t rc = memcpy_s(scan->keyData, sizeof(ScanKeyData) * scan->numberOfKeys, key, sizeof(ScanKeyData) * nkeys);
        securec_check(rc, "", "");
    }
}

void rowIndexMark(IndexScanDesc scan, bool restore)
{
    IndexRows *data = (IndexRows *)scan->opaque;
    if (restore)
        data->chunkPos = data->markPos;
    else
        data->markPos = data->chunkPos;
}

bool rowIndexNext(IndexScanDesc scan, ScanDirection dir)
{
    IndexRows *data = (IndexRows *)scan->opaque;
    if (!data->started || data->chunkPos >= data->chunkLen) {
        if (data->started && !data->remoteMore) {
            state.prefPtr = NULL;
            return false;
        }
        flushWrites();
        Relation index = scan->indexRelation;
        CommandId cid = GetCurrentCommandId(false);
        uint32_t flags = prepareTxnFlags(cid, false);
        reapAsyncIfPending();

        if (!data->started) {
            LookupRowsHdr hdr = {};
            hdr.heap_rel = scan->heapRelation->rd_node.relNode;
            hdr.backward = ScanDirectionIsBackward(dir) ? 1u : 0u;
            int nkeys = scan->numberOfKeys;
            if (nkeys > 4)
                nkeys = 4;
            hdr.nkeys = (uint32_t)nkeys;
            for (int i = 0; i < nkeys; ++i) {
                ScanKey k = &scan->keyData[i];
                if (k->sk_attno != 1 || k->sk_flags || k->sk_strategy < 1 || k->sk_strategy > 5)
                    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported DStore index condition")));
                Oid type = k->sk_subtype ? k->sk_subtype : index->rd_opcintype[0];
                hdr.keys[i].strategy = k->sk_strategy;
                hdr.keys[i].flags = 0;
                hdr.keys[i].value = integerKey(k->sk_argument, type);
            }
            memcpy(state.shm->data, &hdr, sizeof(hdr));
            RowCommand q = {0, INDEX_LOOKUP_ROWS, index->rd_node.dbNode, index->rd_node.relNode,
                            cid, sizeof(hdr), flags};
            rowCheck(shmCallNoThrow(q, sizeof(hdr)) && state.shm->reply.code == 0);
            data->started = true;
        } else {
            RowCommand q = {0, INDEX_LOOKUP_MORE, index->rd_node.dbNode, index->rd_node.relNode, cid, 0, flags};
            rowCheck(shmCallNoThrow(q, 0) && state.shm->reply.code == 0);
        }

        data->remoteMore = (state.shm->resp_more != 0);
        uint32_t len = state.shm->resp_len;
        data->chunkLen = len;
        data->chunkPos = 0;
        if (len == 0) {
            state.prefPtr = NULL;
            return false;
        }
        if (len <= sizeof(data->inlineBuf)) {
            data->activeBuf = data->inlineBuf;
        } else {
            if (len > data->dynCap) {
                if (data->dynBuf) pfree(data->dynBuf);
                data->dynCap = len;
                data->dynBuf = (uint8_t *)MemoryContextAlloc(data->cxt, data->dynCap);
            }
            data->activeBuf = data->dynBuf;
        }
        memcpy(data->activeBuf, state.shm->data, len);
    }

    if (data->chunkPos + sizeof(PackedRowHdr) > data->chunkLen) {
        state.prefPtr = NULL;
        return false;
    }
    const PackedRowHdr *hdr = (const PackedRowHdr *)(data->activeBuf + data->chunkPos);
    uint8_t *raw = data->activeBuf + data->chunkPos + sizeof(PackedRowHdr);
    uint32_t step = sizeof(PackedRowHdr) + align8(hdr->len);
    rowCheck(data->chunkPos + step <= data->chunkLen);
    data->chunkPos += step;

    rowSetTid(&scan->xs_ctup.t_self, hdr->tid);
    // Prime zero-IPC, zero-copy prefetch slot for immediate heap_fetch() call!
    state.prefTid = hdr->tid;
    state.prefRel = scan->heapRelation->rd_node.relNode;
    state.prefPtr = raw;
    state.prefLen = hdr->len;
    state.lastScanExhausted = (!data->remoteMore && data->chunkPos >= data->chunkLen);
    scan->xs_recheck = scan->numberOfKeys > 4;
    return true;
}
