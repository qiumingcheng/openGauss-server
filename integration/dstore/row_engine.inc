// Each SQL transaction owns a DStore session and an exclusive socket. A
// disconnected backend must never leave a reusable, partially open transaction.
#include "row_protocol.h"
#include <set>
static std::mutex sessionsMutex;
static std::condition_variable drained;
static std::set<int> clients;
static std::atomic<uint64_t> serial{2};

#include "journal.inc"

static void reply(int fd, uint64_t tid = 0, const char *data = nullptr, uint32_t len = 0, int code = 0)
{
    if (fd < 0) {
        require(code == 0 && journal->redo, "decision replay failed");
        return;
    }
    ds::RowReply r{tid, len, code};
    require(transfer(fd, &r, sizeof(r), true) &&
            (!len || transfer(fd, const_cast<char *>(data), len, true)), "row reply");
}

#include "index_engine.inc"

static std::string rowKey(const ds::RowCommand &q)
{
    uint32_t key[] = {ds::ROW_MAGIC, q.db, q.rel};
    return std::string(reinterpret_cast<const char *>(key), sizeof(key));
}

static bool sendValue(int fd, HeapTuple *tuple, const std::string &key)
{
    if (!tuple) return false;
    auto record = decode(tuple);
    if (record.compare(0, key.size(), key) != 0) return false;
    require(record.size() > key.size() && record.size() <= key.size() + ds::MAX_ROW, "invalid row size");
    reply(fd, TupleInterface::GetCtid(tuple).m_placeHolder,
          record.data() + key.size(), record.size() - key.size());
    return true;
}

static void scanRows(int fd, const ds::RowCommand &q)
{
    auto scan = heap::CreateHeapScanHandler(&rows);
    require(scan != nullptr, "row scan");
    auto key = rowKey(q);
    CHECK_DS(heap::BeginScan(scan, thrd->GetActiveTransaction()->GetSnapshot()));
    FailureInfo failure;
    unsigned count = 0;
    if (q.op == ds::FETCH) {
        ItemPointerData tid(q.tid);
        count = sendValue(fd, heap::FetchTuple(scan, tid), key);
    } else {
        while (auto tuple = heap::SeqScan(scan, &failure))
            count += sendValue(fd, tuple, key);
    }
    heap::EndScan(scan);
    heap::DestroyHeapScanHandler(scan);
    require(failure.reason == HeapHandlerFailureReason::UNKNOWN, "SeqScan row failure");
    fprintf(stderr, "%s db=%u rel=%u cid=%u rows=%u\n",
            q.op == ds::FETCH ? "RowFetch" : "RowSeqScan", q.db, q.rel, q.cid, count);
    reply(fd);
}

static void writeRow(int fd, const ds::RowCommand &q)
{
    auto snapshot = thrd->GetActiveTransaction()->GetSnapshot();
    auto record = rowKey(q);
    size_t header = record.size();
    record.resize(header + q.bytes);
    if (q.bytes) inputBytes(fd, &record[header], q.bytes);
    ItemPointerData tid(q.tid);
    FailureInfo failure;
    const char *action;
    RetStatus result = DSTORE_SUCC;
    if (q.op == ds::INSERT_ROW) {
        action = "RowInsert";
        CHECK_DS(heap::Insert(&rows, form(record), tid, tx::GetCurCid()));
    } else if (q.op == ds::UPDATE_ROW) {
        action = "RowUpdate";
        HeapUpdateContext ctx;
        ctx.oldCtid = tid;
        ctx.newTuple = form(record);
        ctx.hasIndex = false;
        ctx.executedEpq = q.param != 0;
        ctx.snapshot = *snapshot;
        ctx.cid = tx::GetCurCid();
        result = heap::Update(&rows, &ctx);
        if (result == DSTORE_SUCC) tid = ctx.newCtid;
        else failure = ctx.failureInfo;
    } else if (q.op == ds::DELETE_ROW) {
        action = "RowDelete";
        HeapDeleteContext ctx;
        ctx.ctid = tid;
        ctx.executedEpq = q.param != 0;
        ctx.snapshot = *snapshot;
        ctx.cid = tx::GetCurCid();
        result = heap::Delete(&rows, &ctx);
        if (result != DSTORE_SUCC) failure = ctx.failureInfo;
    } else {
        require(q.op == ds::LOCK_ROW, "unknown row command");
        action = "RowLock";
        HeapLockTupleContext ctx;
        ctx.ctid = tid;
        ctx.allowLockSelf = true;
        ctx.needWait = !q.param;
        ctx.snapshot = *snapshot;
        result = heap::LockUnchangedTuple(&rows, &ctx);
        if (result != DSTORE_SUCC) failure = ctx.failureInfo;
    }
    int code = result == DSTORE_SUCC ? 0 : static_cast<int>(failure.reason);
    if (result != DSTORE_SUCC && !code) code = -1;
    fprintf(stderr, "%s db=%u rel=%u cid=%u dscid=%u tid=%lu code=%d\n",
            action, q.db, q.rel, q.cid, tx::GetCurCid(), tid.m_placeHolder, code);
    if (code == 0 && q.op != ds::LOCK_ROW)
        journal->capture(q, tid.m_placeHolder, record.data()+header);
    reply(fd, code ? failure.ctid.m_placeHolder : tid.m_placeHolder, nullptr, 0, code);
}

#include "replay.inc"

static void rowLoop(int fd, uint32_t isolation, uint64_t id)
{
    std::unique_lock<std::mutex> fence(decision);
    resolve(fd);
    fence.unlock();
    require(isolation == 1 || isolation == 2, "row isolation");
    CHECK_DS(tx::StartTrxCommand());
    tx::SetIsolationLevel(isolation);
    CHECK_DS(tx::BeginTrxBlock());
    CHECK_DS(tx::CommitTrxCommand());
    CHECK_DS(tx::StartTrxCommand());
    fprintf(stderr, "RowBegin session=%lu iso=%u\n", id, isolation);
    reply(fd);
    uint32_t cid = UINT32_MAX;
    ds::RowCommand q;
    while (transfer(fd, &q, sizeof(q), false)) {
        if (q.op == ds::STAGE) {
            fence.lock();
            stage(q.tid);
            reply(fd);
            continue;
        }
        if (q.op == ds::COMMIT_TX || q.op == ds::ABORT_TX) {
            if (q.op == ds::COMMIT_TX) CHECK_DS(tx::EndTrxBlock());
            else CHECK_DS(tx::UserAbortTrxBlock());
            CHECK_DS(tx::CommitTrxCommand());
            if (journal->xid) {
                endDecision();
                fence.unlock();
            }
            fprintf(stderr, "%s session=%lu\n", q.op == ds::COMMIT_TX ? "RowCommit" : "RowAbort", id);
            reply(fd);
            return;
        }
        require(!journal->xid, "transaction already staged");
        if (q.op == ds::SAVE || q.op == ds::ROLLBACK_TO || q.op == ds::RELEASE_SAVE) {
            if (cid != UINT32_MAX) {
                CHECK_DS(tx::CommitTrxCommand());
                CHECK_DS(tx::StartTrxCommand());
            }
            if (q.op == ds::SAVE)
                journal->savepoints[q.param] = journal->changes.size();
            if (q.op == ds::ROLLBACK_TO)
                journal->changes.resize(journal->savepoints.at(q.param));
            auto name = std::string("og_") + std::to_string(q.param);
            if (q.op == ds::SAVE) CHECK_DS(tx::CreateSavepoint(name.c_str()));
            if (q.op == ds::ROLLBACK_TO) CHECK_DS(tx::RollbackToSavepoint(name.c_str()));
            if (q.op != ds::SAVE) CHECK_DS(tx::ReleaseSavepoint(name.c_str()));
            fprintf(stderr, "RowSavepoint session=%lu level=%u op=%u\n", id, q.param, unsigned(q.op));
            cid = UINT32_MAX;
            reply(fd);
            continue;
        }
        require(q.bytes <= ds::MAX_ROW && (q.bytes != 0) == (q.op == ds::INSERT_ROW || q.op == ds::UPDATE_ROW || q.op >= ds::INDEX_ADD),
                "invalid row payload");
        if (cid != q.cid) {
            if (cid != UINT32_MAX) {
                CHECK_DS(tx::CommitTrxCommand());
                CHECK_DS(tx::StartTrxCommand());
            }
            std::lock_guard<std::mutex> gate(decision);
            require(!pending(), "DStore recovery required");
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            cid = q.cid;
        }
        // The OPEN acknowledgement fences the SQL snapshot check against
        // concurrent commits, including transactions that delete a row.
        if (q.op == ds::OPEN) {
            reply(fd);
            continue;
        }
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        auto active = thrd->GetActiveTransaction()->GetSnapshot();
        auto saved = *active;
        if (q.param & 0x80000000U) {
            q.param &= ~0x80000000U;
            active->SetCsn(tx::GetLatestSnapshotCsn());
        }
        if (q.op >= ds::INDEX_ADD && q.op <= ds::INDEX_LOOKUP) {
            treeAction(fd, q);
        } else if (q.op == ds::NEWEST) {
            HeapLockTupleContext ctx;
            ctx.ctid = ItemPointerData(q.tid);
            ctx.needRetTup = true;
            ctx.allowLockSelf = true;
            ctx.snapshot = *thrd->GetActiveTransaction()->GetSnapshot();
            RetStatus ret = heap::LockNewestTuple(&rows, &ctx);
            fprintf(stderr, "RowEPQ db=%u rel=%u tid=%lu result=%d reason=%u\n",
                q.db, q.rel, q.tid, (int)ret, (unsigned)ctx.failureInfo.reason);
            if (ret == DSTORE_SUCC)
                require(sendValue(fd, ctx.retTup, rowKey(q)), "wrong EPQ row");
            else if (ctx.failureInfo.reason == HeapHandlerFailureReason::DELETED)
                reply(fd);
            else
                throw std::runtime_error("cannot lock newest row");
        } else if (q.op == ds::SCAN || q.op == ds::FETCH) scanRows(fd, q);
        else writeRow(fd, q);
        *active = saved;
    }
    throw std::runtime_error("row session closed before commit");
}

static void rowSession(int fd, uint32_t isolation)
{
    uint64_t id = serial++;
    StorageSession *s = nullptr;
    bool runtime = false;
    try {
        CHECK_DS(instance->CreateThreadAndRegister(g_defaultPdbId, false, "SQLRow"));
        s = CreateStorageSession(id);
        require(s != nullptr, "row session");
        thrd->AttachSessionToThread(s);
        CHECK_DS(thrd->InitTransactionRuntime(g_defaultPdbId, nullptr, nullptr));
        runtime = true;
        RowJournal local;
        journal = &local;
        rowLoop(fd, isolation, id);
        journal = nullptr;
    } catch (const std::exception &error) {
        fprintf(stderr, "RowFailure session=%lu %s\n", id, error.what());
        if (runtime && !tx::TrxIsDefault()) (void)tx::AbortTrx(true);
    }
    if (s) thrd->DetachSessionFromThread();
    if (thrd) instance->UnregisterThread();
    if (s) CleanUpSession(s);
    std::lock_guard<std::mutex> lock(sessionsMutex);
    clients.erase(fd);
    close(fd);
    drained.notify_all();
}

static void startRowSession(int fd, uint32_t isolation)
{
    std::lock_guard<std::mutex> lock(sessionsMutex);
    if (clients.size() >= 48) return;
    int copy = fcntl(fd, F_DUPFD_CLOEXEC, 0);
    if (copy < 0) return;
    timeval timeout{600, 0};
    setsockopt(copy, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    clients.insert(copy);
    try {
        std::thread(rowSession, copy, isolation).detach();
    } catch (...) {
        clients.erase(copy);
        close(copy);
    }
}

static void stopRowSessions()
{
    std::unique_lock<std::mutex> lock(sessionsMutex);
    for (int fd : clients) shutdown(fd, SHUT_RDWR);
    drained.wait(lock, [] { return clients.empty(); });
}
