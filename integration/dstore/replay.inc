// Mixed-transaction crash recovery replay using dedicated table heaps,
// dedicated 1-column index B-trees, and dedicated markers heap.
static void replayChange(const Change &change)
{
    auto req = change.op;
    auto remap = journal->tids.find(req.tid);
    if (remap != journal->tids.end())
        req.tid = remap->second;
    const char *bytesPtr = change.len ? (journal->payload.data() + change.offset) : "";
    if (req.op == ds::INDEX_BUILD_FAST) {
        ds::IndexBuildFastHdr hdr;
        require(change.len == sizeof(hdr), "replay index build fast hdr");
        memcpy(&hdr, bytesPtr, sizeof(hdr));
        uint64_t tuples = 0;
        int rc = execIndexBuildFast(req.db, req.rel, hdr, false, tuples);
        require(rc == 0, "replay index build fast failed");
        return;
    }
    if (req.op == ds::INDEX_ADD || req.op == ds::INDEX_REMOVE) {
        int64_t key = 0;
        require(change.len == sizeof(key), "replay index key");
        memcpy(&key, bytesPtr, sizeof(key));
        int rc = applyIndexOp(req.db, req.rel, req.op, req.tid, key, req.param, false);
        require(rc == 0, "replay index failed");
        return;
    }
    TableHeapEntry *he = getTableHeap(req.db, req.rel, req.op == ds::INSERT_ROW);
    require(he != nullptr, "replay table heap");
    ItemPointerData tid(req.tid);
    auto snap = thrd->GetActiveTransaction()->GetSnapshot();
    if (req.op == ds::INSERT_ROW) {
        CHECK_DS(heap::Insert(&he->relData, formRaw(bytesPtr, change.len), tid, tx::GetCurCid()));
        journal->tids[change.result] = tid.m_placeHolder;
    } else if (req.op == ds::UPDATE_ROW) {
        HeapUpdateContext ctx;
        ctx.oldCtid = tid;
        ctx.newTuple = formRaw(bytesPtr, change.len);
        ctx.hasIndex = false;
        ctx.executedEpq = false;
        ctx.snapshot = *snap;
        ctx.cid = tx::GetCurCid();
        CHECK_DS(heap::Update(&he->relData, &ctx));
        journal->tids[change.result] = ctx.newCtid.m_placeHolder;
    } else if (req.op == ds::DELETE_ROW) {
        HeapDeleteContext ctx;
        ctx.ctid = tid;
        ctx.executedEpq = false;
        ctx.snapshot = *snap;
        ctx.cid = tx::GetCurCid();
        CHECK_DS(heap::Delete(&he->relData, &ctx));
    } else {
        require(false, "unexpected replay command");
    }
}

#ifndef OG_DSTORE_INPROC
static void resolve(int fd)
{
    if (!pending())
        return;
    uint64_t xid = readDecision();
    ds::RowReply rr{xid, 0, 0};
    require(transfer(fd, &rr, sizeof(rr), true), "resolve send xid");
    ds::RowCommand q;
    require(transfer(fd, &q, sizeof(q), false) && q.tid == xid &&
            (q.op == ds::RECOVER_COMMIT || q.op == ds::RECOVER_ABORT), "openGauss must decide pending XID");
    begin();
    bool applied = hasMarker(xid);
    CHECK_DS(tx::CommitTrxCommand());
    require(!applied || q.op == ds::RECOVER_COMMIT, "inconsistent commit decision");
    if (!applied && q.op == ds::RECOVER_COMMIT) {
        begin();
        for (const auto &change : journal->changes) {
            AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
            journal->redo = &change;
            replayChange(change);
            tx::IncreaseCommandCounter();
        }
        journal->redo = nullptr;
        addMarker(xid);
        CHECK_DS(tx::CommitTrxCommand());
    }
    fprintf(stderr, "RowResolve xid=%lu commit=%d already_applied=%d operations=%zu\n",
            xid, q.op == ds::RECOVER_COMMIT, applied, journal->changes.size());
    endDecision();
    journal->changes.clear();
    journal->payload.clear();
    journal->tids.clear();
    ds::RowReply ok{0, 0, 0};
    require(transfer(fd, &ok, sizeof(ok), true), "resolve reply");
}
#endif
