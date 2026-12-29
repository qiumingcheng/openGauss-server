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
        IndexBuildFastHdr hdr = {};
        hdr.heap_rel = heap->rd_node.relNode;
        hdr.is_unique = index->rd_index->indisunique ? 1u : 0u;
        hdr.attno = attr;
        hdr.attcacheoff = fixedOff;
        hdr.atttypid = type;
        hdr.off_infomask = (uint32_t)offsetof(HeapTupleHeaderData, t_infomask);
        hdr.off_hoff = (uint32_t)offsetof(HeapTupleHeaderData, t_hoff);
        hdr.off_bits = (uint32_t)offsetof(HeapTupleHeaderData, t_bits);
        RowCommand q = {0, INDEX_BUILD_FAST, index->rd_node.dbNode, index->rd_node.relNode,
                        cid, sizeof(hdr), flags};
        RowReply rep = {};
        rowCheck(rowExecNoThrow(q, &hdr, sizeof(hdr), NULL, 0, &rep));
        if (rep.code == 0) {
            result->heap_tuples = (double)rep.tid;
            result->index_tuples = (double)rep.tid;
            return result;
        }
        if (rep.code == 1)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
                            errmsg("duplicate key violates DStore index \"%s\"", RelationGetRelationName(index))));
        // rep.code == 2 -> fallback to INDEX_ADD_BATCH cleanly!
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
        uint32_t bytes = count * sizeof(BatchIndexEntry);
        RowCommand q = {0, INDEX_ADD_BATCH, index->rd_node.dbNode, index->rd_node.relNode, cid, bytes, flags};
        RowReply rep = {};
        rowCheck(rowExecNoThrow(q, entries, bytes, NULL, 0, &rep));
        if (rep.code == ROW_ERR_UNIQUE) {
            pfree(entries);
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
                            errmsg("duplicate key violates DStore index \"%s\"", RelationGetRelationName(index))));
        }
        rowCheck(rep.code == 0);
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
    uint64_t scanId;
    bool isCachedObj;
    uint8_t inlineBuf[32768];
    uint8_t *dynBuf;
    uint32_t dynCap;
    bool usingSharedIdxBuf;
    uint8_t *activeBuf;
    uint32_t chunkLen;
    uint32_t chunkPos;
    uint32_t markPos;
    bool started;
    bool remoteMore;
    bool needRecheck;
};

void rowIndexBegin(IndexScanDesc scan)
{
    IndexRows *data = NULL;
    if (likely(!state.cachedIdxRowsInUse)) {
        if (unlikely(state.cachedIdxRows == NULL)) {
            state.cachedIdxRows = malloc(sizeof(IndexRows));
            rowCheck(state.cachedIdxRows != NULL);
        }
        state.cachedIdxRowsInUse = true;
        data = (IndexRows *)state.cachedIdxRows;
        data->isCachedObj = true;
    } else {
        data = (IndexRows *)palloc(sizeof(IndexRows));
        data->isCachedObj = false;
    }
    data->cxt = CurrentMemoryContext;
    data->scanId = 0;
    data->dynBuf = NULL;
    data->dynCap = 0;
    data->usingSharedIdxBuf = false;
    data->activeBuf = data->inlineBuf;
    data->chunkLen = 0;
    data->chunkPos = 0;
    data->markPos = 0;
    data->started = false;
    data->remoteMore = false;
    data->needRecheck = false;
    scan->opaque = data;
}

void rowIndexReset(IndexScanDesc scan, ScanKey key, int nkeys, bool end)
{
    IndexRows *data = (IndexRows *)scan->opaque;
    if (unlikely(data->remoteMore && rowIsConnected() && !state.failed)) {
        RowCommand q = {data->scanId, INDEX_LOOKUP_CLOSE, 0, 0, 0, 0, 0};
        RowReply rep = {};
        (void)rowExecNoThrow(q, NULL, 0, NULL, 0, &rep);
    }
    data->scanId = 0;
    data->remoteMore = false;
    data->started = false;
    data->needRecheck = false;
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
        if (data->usingSharedIdxBuf) {
            state.idxBufInUse = false;
            data->usingSharedIdxBuf = false;
            data->dynBuf = NULL;
        } else if (data->dynBuf) {
            pfree(data->dynBuf);
        }
        if (data->isCachedObj) {
            state.cachedIdxRowsInUse = false;
        } else {
            pfree(data);
        }
        scan->opaque = NULL;
        return;
    }
    if (key && nkeys > 0) {
        rowCheck(nkeys <= scan->numberOfKeys);
        memcpy(scan->keyData, key, sizeof(ScanKeyData) * (size_t)nkeys);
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
        if (unlikely(state.batchCount || state.bulkDeferActive || state.asyncIsWriteBatch))
            flushWrites();
        Relation index = scan->indexRelation;
        CommandId cid = GetCurrentCommandId(false);
        uint32_t flags = prepareTxnFlags(cid, false);

        if (state.inprocMode) {
            RowReply rep = {};
            uint32_t len = 0, rmore = 0;
            if (!data->started) {
                data->scanId = ++state.nextScanId;
                int nkeys = scan->numberOfKeys;
                if (likely(nkeys == 1 && !ScanDirectionIsBackward(dir) &&
                           scan->keyData[0].sk_attno == 1 && !scan->keyData[0].sk_flags &&
                           scan->keyData[0].sk_strategy == BTEqualStrategyNumber &&
                           g_inprocApi && state.inprocSess)) {
                    ScanKey k = &scan->keyData[0];
                    Oid type = k->sk_subtype ? k->sk_subtype : index->rd_opcintype[0];
                    int64 kval = integerKey(k->sk_argument, type);
                    data->activeBuf = data->inlineBuf;
                    int frc = g_inprocApi->lookup_int8_eq_fast(
                        state.inprocSess,
                        index->rd_node.dbNode, index->rd_node.relNode,
                        scan->heapRelation->rd_node.relNode,
                        kval, cid, flags | (index->rd_index->indisunique ? FLAG_UNIQUE_IDX : 0u),
                        data->scanId,
                        data->inlineBuf, sizeof(data->inlineBuf), &len, &rmore);
                    rowCheck(frc == 0);
                } else {
                    LookupRowsHdr hdr = {};
                    hdr.heap_rel = scan->heapRelation->rd_node.relNode;
                    hdr.backward = ScanDirectionIsBackward(dir) ? 1u : 0u;
                    if (nkeys > 4)
                        nkeys = 4;
                    hdr.nkeys = (uint32_t)nkeys;
                    bool anyNullArg = false;
                    bool needRecheck = (scan->numberOfKeys > 4);
                    uint32_t outIdx = 0;
                    for (int i = 0; i < nkeys; ++i) {
                        ScanKey k = &scan->keyData[i];
                        uint32 sysFlags = k->sk_flags & 0xFFFFu;
                        if (sysFlags == SK_ISNULL) {
                            anyNullArg = true;
                            break;
                        }
                        if (sysFlags == (SK_ISNULL | SK_SEARCHNOTNULL) || sysFlags == SK_SEARCHNOTNULL) {
                            needRecheck = true;
                            continue;
                        }
                        if (sysFlags == (SK_ISNULL | SK_SEARCHNULL) || sysFlags == SK_SEARCHNULL) {
                            hdr.keys[outIdx].strategy = BTEqualStrategyNumber;
                            hdr.keys[outIdx].flags = 0x200u;
                            hdr.keys[outIdx].value = 0;
                            ++outIdx;
                            continue;
                        }
                        if (k->sk_attno != 1 || sysFlags != 0 || k->sk_strategy < 1 || k->sk_strategy > 5)
                            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                                            errmsg("unsupported DStore index condition (attno=%d flags=0x%x strat=%d nkeys=%d)",
                                                   (int)k->sk_attno, k->sk_flags, (int)k->sk_strategy, nkeys)));
                        Oid type = k->sk_subtype ? k->sk_subtype : index->rd_opcintype[0];
                        hdr.keys[outIdx].strategy = k->sk_strategy;
                        hdr.keys[outIdx].flags = 0;
                        hdr.keys[outIdx].value = integerKey(k->sk_argument, type);
                        ++outIdx;
                    }
                    hdr.nkeys = outIdx;
                    if (needRecheck && outIdx == 0)
                        hdr.max_rows = 1u;
                    data->needRecheck = needRecheck;
                    if (anyNullArg) {
                        data->started = true;
                        data->remoteMore = false;
                        data->chunkLen = 0;
                        data->chunkPos = 0;
                        state.prefPtr = NULL;
                        return false;
                    }
                    RowCommand q = {data->scanId, INDEX_LOOKUP_ROWS, index->rd_node.dbNode, index->rd_node.relNode,
                                    cid, sizeof(hdr), flags | (index->rd_index->indisunique ? FLAG_UNIQUE_IDX : 0u)};
                    // For range scans (nkeys >= 2, e.g. W6/W9), pass the reusable 768KB idxBuf directly
                    // so fastLookupInt8Range returns all 5,000 rows in ONE single zero-copy call!
                    uint8_t *dstBuf = data->inlineBuf;
                    uint32_t dstCap = sizeof(data->inlineBuf);
                    if (hdr.nkeys >= 2 && hdr.max_rows == 0 && !state.idxBufInUse) {
                        uint32_t wantCap = 768u * 1024u;
                        if (!state.idxBuf) {
                            state.idxBuf = (uint8_t *)malloc(wantCap);
                            rowCheck(state.idxBuf != NULL);
                        }
                        if (data->dynBuf && !data->usingSharedIdxBuf) {
                            pfree(data->dynBuf);
                            data->dynBuf = NULL;
                        }
                        state.idxBufInUse = true;
                        data->usingSharedIdxBuf = true;
                        data->dynBuf = state.idxBuf;
                        data->dynCap = wantCap;
                        dstBuf = state.idxBuf;
                        dstCap = wantCap;
                    }
                    data->activeBuf = dstBuf;
                    rowCheck(rowExecNoThrow(q, &hdr, sizeof(hdr), dstBuf, dstCap,
                                            &rep, &len, &rmore) && rep.code == 0);
                }
                data->started = true;
                data->remoteMore = (rmore != 0);
                // If single row exceeded 16KB inlineBuf, grow dynBuf and fetch overflow immediately
                if (len == 0 && data->remoteMore) {
                    if (data->usingSharedIdxBuf) {
                        state.idxBufInUse = false;
                        data->usingSharedIdxBuf = false;
                        data->dynBuf = NULL;
                        data->dynCap = 0;
                    }
                    if (data->dynCap < SHM_DATA_BYTES) {
                        if (data->dynBuf) pfree(data->dynBuf);
                        data->dynCap = SHM_DATA_BYTES;
                        data->dynBuf = (uint8_t *)MemoryContextAlloc(data->cxt, data->dynCap);
                    }
                    data->activeBuf = data->dynBuf;
                    RowCommand q2 = {data->scanId, INDEX_LOOKUP_MORE, index->rd_node.dbNode, index->rd_node.relNode,
                                     cid, 0, flags & ~FLAG_BEGIN_TX};
                    rowCheck(rowExecNoThrow(q2, NULL, 0, data->dynBuf, data->dynCap, &rep, &len, &rmore) && rep.code == 0);
                    data->remoteMore = (rmore != 0);
                }
            } else {
                uint32_t wantCap = 768u * 1024u;
                if (data->dynCap < wantCap) {
                    if (!state.idxBufInUse && !data->usingSharedIdxBuf) {
                        if (!state.idxBuf) {
                            state.idxBuf = (uint8_t *)malloc(wantCap);
                            rowCheck(state.idxBuf != NULL);
                        }
                        if (data->dynBuf) pfree(data->dynBuf);
                        state.idxBufInUse = true;
                        data->usingSharedIdxBuf = true;
                        data->dynBuf = state.idxBuf;
                        data->dynCap = wantCap;
                    } else {
                        if (data->dynBuf && !data->usingSharedIdxBuf) pfree(data->dynBuf);
                        data->usingSharedIdxBuf = false;
                        data->dynCap = wantCap;
                        data->dynBuf = (uint8_t *)MemoryContextAlloc(data->cxt, data->dynCap);
                    }
                }
                data->activeBuf = data->dynBuf;
                RowCommand q = {data->scanId, INDEX_LOOKUP_MORE, index->rd_node.dbNode, index->rd_node.relNode,
                                cid, 0, flags & ~FLAG_BEGIN_TX};
                rowCheck(rowExecNoThrow(q, NULL, 0, data->dynBuf, data->dynCap, &rep, &len, &rmore) && rep.code == 0);
                data->remoteMore = (rmore != 0);
                if (len == 0 && data->remoteMore && data->dynCap < SHM_DATA_BYTES) {
                    if (data->usingSharedIdxBuf) {
                        state.idxBufInUse = false;
                        data->usingSharedIdxBuf = false;
                    } else {
                        pfree(data->dynBuf);
                    }
                    data->dynCap = SHM_DATA_BYTES;
                    data->dynBuf = (uint8_t *)MemoryContextAlloc(data->cxt, data->dynCap);
                    data->activeBuf = data->dynBuf;
                    rowCheck(rowExecNoThrow(q, NULL, 0, data->dynBuf, data->dynCap, &rep, &len, &rmore) && rep.code == 0);
                    data->remoteMore = (rmore != 0);
                }
            }
            data->chunkLen = len;
            data->chunkPos = 0;
            if (len == 0) {
                state.prefPtr = NULL;
                return false;
            }
        } else {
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
                data->scanId = ++state.nextScanId;
                RowCommand q = {data->scanId, INDEX_LOOKUP_ROWS, index->rd_node.dbNode, index->rd_node.relNode,
                                cid, sizeof(hdr), flags};
                rowCheck(shmCallNoThrow(q, sizeof(hdr)) && state.shm->reply.code == 0);
                data->started = true;
            } else {
                RowCommand q = {data->scanId, INDEX_LOOKUP_MORE, index->rd_node.dbNode, index->rd_node.relNode, cid, 0, flags};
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
    scan->xs_recheck = data->needRecheck || (scan->numberOfKeys > 4);
    return true;
}
