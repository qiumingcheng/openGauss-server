static void resolve(int fd)
{
    if (!pending()) return;
    uint64_t xid = readDecision();
    reply(fd,xid);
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
            auto req = change.op;
            auto remap = journal->tids.find(req.tid);
            if (remap != journal->tids.end()) req.tid = remap->second;
            if (req.op == ds::INDEX_ADD || req.op == ds::INDEX_REMOVE)
                treeAction(-1,req);
            else {
                require(req.op == ds::INSERT_ROW || req.op == ds::UPDATE_ROW || req.op == ds::DELETE_ROW,
                        "unexpected replay command");
                req.param = 0;
                writeRow(-1, req);
            }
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
    journal->tids.clear();
}
