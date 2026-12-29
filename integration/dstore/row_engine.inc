// Persistent SHM (memfd + hybrid spin/futex) row sessions.
// Each openGauss backend keeps 1 long-lived worker thread, StorageSession,
// and anonymous 1MiB shared-memory ring across transactions (zero per-txn
// socket/connect/thread/session creation, ~1us RTT).
#include "row_protocol.h"
#include <emmintrin.h>
#include <linux/futex.h>
#include <set>
#include <sys/mman.h>
#include <sys/syscall.h>

static std::mutex sessionsMutex;
static std::condition_variable drained;
static std::set<int> clients;
static std::atomic<uint64_t> serial{2};
static std::atomic<int> g_syncOnInFlight{0};
static std::atomic<int> g_activeSessions{0};
static std::atomic<uint64_t> g_writeCommitGen{1};

#include "journal.inc"
#include "index_engine.inc"
#include "replay.inc"

static inline long futexWait(uint32_t *addr, uint32_t expected, long timeoutMs)
{
    struct timespec ts;
    ts.tv_sec = timeoutMs / 1000;
    ts.tv_nsec = (timeoutMs % 1000) * 1000000L;
    return syscall(SYS_futex, addr, FUTEX_WAIT, expected, &ts, nullptr, 0);
}

static inline void futexWake(uint32_t *addr)
{
    syscall(SYS_futex, addr, FUTEX_WAKE, 1, nullptr, nullptr, 0);
}

static bool shmWaitRequest(ds::ShmChannel *shm, int sockFd, uint32_t expectedSeq,
                           const std::function<void()> &onIdleTimeout = nullptr)
{
    // Adaptive spin: 6000 (~25us) for 1-2 sessions, 2500 (~10us) for 3-4 sessions,
    // 800 (~3us) for 5+ sessions. Never tear down Lazy-RO before true 20ms idle!
    int nAct = g_activeSessions.load(std::memory_order_relaxed);
    uint32_t spinLimit = (nAct <= 2) ? 6000u : ((nAct <= 4) ? 2500u : 800u);
    __atomic_store_n(&shm->spin_limit, spinLimit, __ATOMIC_RELAXED);
    for (uint32_t spin = 0; spin < spinLimit; ++spin) {
        if (__atomic_load_n(&shm->req_seq, __ATOMIC_ACQUIRE) != expectedSeq)
            return true;
        if (__atomic_load_n(&shm->closed, __ATOMIC_ACQUIRE))
            return false;
        _mm_pause();
    }
    while (!exiting) {
        __atomic_store_n(&shm->worker_sleeping, 1u, __ATOMIC_SEQ_CST);
        if (__atomic_load_n(&shm->req_seq, __ATOMIC_ACQUIRE) != expectedSeq) {
            __atomic_store_n(&shm->worker_sleeping, 0u, __ATOMIC_RELEASE);
            return true;
        }
        if (__atomic_load_n(&shm->closed, __ATOMIC_ACQUIRE)) {
            __atomic_store_n(&shm->worker_sleeping, 0u, __ATOMIC_RELEASE);
            return false;
        }
        pollfd pfd{sockFd, POLLIN | POLLHUP | POLLERR, 0};
        if (poll(&pfd, 1, 0) > 0 && (pfd.revents & (POLLHUP | POLLERR))) {
            __atomic_store_n(&shm->worker_sleeping, 0u, __ATOMIC_RELEASE);
            return false;
        }
        long rc = futexWait(&shm->req_seq, expectedSeq, 20);
        int savedErr = errno;
        __atomic_store_n(&shm->worker_sleeping, 0u, __ATOMIC_RELEASE);
        if (__atomic_load_n(&shm->req_seq, __ATOMIC_ACQUIRE) != expectedSeq)
            return true;
        if (rc < 0 && savedErr == ETIMEDOUT && onIdleTimeout)
            onIdleTimeout();
    }
    return false;
}

static inline void shmPostReply(ds::ShmChannel *shm, uint32_t seq)
{
    __atomic_store_n(&shm->resp_seq, seq, __ATOMIC_RELEASE);
    if (__atomic_load_n(&shm->client_sleeping, __ATOMIC_SEQ_CST))
        futexWake(&shm->resp_seq);
}

// Active streaming SeqScan state per persistent worker thread
struct ActiveSeqScan {
    uint64_t scanId = 0;
    HeapScanHandler *scan = nullptr;
    bool owned = false;
    bool begun = false;
    std::vector<uint8_t> overflow;
    inline bool isOpen() const { return begun || !overflow.empty(); }
    void close()
    {
        scanId = 0;
        overflow.clear();
        if (begun && scan) {
            heap::EndScan(scan);
            begun = false;
        }
        if (owned && scan)
            heap::DestroyHeapScanHandler(scan);
        scan = nullptr;
        owned = false;
    }
};

static void runSeqScanChunk(ds::ShmChannel *shm, ActiveSeqScan &active, bool first, const ds::RowCommand &q)
{
    if (first) {
        uint64_t savedScanId = active.scanId;
        active.close();
        active.scanId = savedScanId;
        HeapScanHandler *hscan = nullptr;
        TableHeapEntry *he = getTableHeap(q.db, q.rel, false, &hscan);
        if (!he) {
            shm->resp_len = 0;
            shm->resp_more = 0;
            shm->reply = {0, 0, 0};
            return;
        }
        active.scan = hscan;
        active.owned = true;
        CHECK_DS(heap::BeginScan(active.scan, thrd->GetActiveTransaction()->GetSnapshot()));
        active.begun = true;
    }
    if (!active.begun && active.overflow.empty()) {
        shm->resp_len = 0;
        shm->resp_more = 0;
        shm->reply = {0, 0, 0};
        return;
    }
    uint32_t pos = 0;
    uint32_t maxChunk = ds::SHM_DATA_BYTES;
    if (!active.overflow.empty()) {
        require(active.overflow.size() <= maxChunk, "seq overflow exceeds shm");
        memcpy(shm->data, active.overflow.data(), active.overflow.size());
        pos = static_cast<uint32_t>(active.overflow.size());
        active.overflow.clear();
    }
    bool more = false;
    FailureInfo failure;
    while (active.begun) {
        auto tuple = heap::SeqScan(active.scan, &failure);
        if (!tuple)
            break;
        if (!packHeapTupleIntoBuf(tuple, shm->data, maxChunk, pos, &active.overflow)) {
            more = true;
            break;
        }
        if (pos >= 256 * 1024) {
            more = true;
            break;
        }
    }
    require(failure.reason == HeapHandlerFailureReason::UNKNOWN, "SeqScan row failure");
    if (!more)
        active.close();
    shm->resp_len = pos;
    shm->resp_more = more ? 1u : 0u;
    shm->reply = {0, pos, 0};
}

static void runFetchSingle(ds::ShmChannel *shm, const ds::RowCommand &q)
{
    HeapScanHandler *hscan = nullptr;
    TableHeapEntry *he = getTableHeap(q.db, q.rel, false, &hscan);
    if (!he) {
        shm->resp_len = 0;
        shm->reply = {0, 0, 0};
        return;
    }
    CHECK_DS(heap::BeginScan(hscan, thrd->GetActiveTransaction()->GetSnapshot()));
    ItemPointerData tid(q.tid);
    HeapTuple *tup = heap::FetchTuple(hscan, tid);
    uint32_t pos = 0;
    if (tup)
        packHeapTupleIntoBuf(tup, shm->data, ds::SHM_DATA_BYTES, pos);
    heap::EndScan(hscan);
    heap::DestroyHeapScanHandler(hscan);
    shm->resp_len = pos;
    shm->resp_more = 0;
    shm->reply = {tup ? tid.m_placeHolder : 0, pos, 0};
}

static void runInsertFused(ds::ShmChannel *shm, const ds::RowCommand &q)
{
    uint32_t nidx = q.param & 0xFFFFu;
    uint32_t hdrBytes = nidx * sizeof(ds::IndexKeySpec);
    require(shm->req_len >= hdrBytes, "insert_fused hdr");
    const auto *specs = reinterpret_cast<const ds::IndexKeySpec *>(shm->data);
    const char *tupData = reinterpret_cast<const char *>(shm->data + hdrBytes);
    uint32_t tupLen = shm->req_len - hdrBytes;

    TableHeapEntry *he = getTableHeap(q.db, q.rel, true);
    ItemPointerData tid;
    CHECK_DS(heap::Insert(&he->relData, formRaw(tupData, tupLen), tid, tx::GetCurCid()));
    {
        ds::RowCommand jc{0, ds::INSERT_ROW, q.db, q.rel, q.cid, tupLen, 0};
        journal->capture(jc, tid.m_placeHolder, tupData, tupLen);
    }
    for (uint32_t i = 0; i < nidx; ++i) {
        int rc = applyIndexOp(q.db, specs[i].idx_rel, ds::INDEX_ADD, tid.m_placeHolder, specs[i].key, specs[i].flags,
                              true);
        if (rc != 0) {
            shm->resp_len = 0;
            shm->reply = {0, 0, rc};
            return;
        }
    }
    shm->resp_len = 0;
    shm->reply = {tid.m_placeHolder, 0, 0};
}

static void runInsertBatch(ds::ShmChannel *shm, TxScanCache &txCache, const ds::RowCommand &q)
{
    uint32_t nrows = q.param & 0xFFFFu;
    if (nrows == 0) {
        shm->resp_len = 0;
        shm->reply = {0, 0, 0};
        return;
    }
    TableHeapEntry *he = getTableHeap(q.db, q.rel, true);
    CommandId curCid = tx::GetCurCid();
    const uint8_t *p = shm->data;
    const uint8_t *end = shm->data + shm->req_len;

    // Decode batch pointers & form DStore HeapTuples for native HeapInterface::BatchInsert!
    struct BatchItem {
        const char *tupData;
        uint32_t tupLen;
        uint32_t nidx;
        const ds::IndexKeySpec *specs;
        HeapTuple *dstoreTup;
    };
    BatchItem items[256];
    HeapTuple *tupPtrs[256];
    require(nrows <= 256, "insert_batch limit");

    for (uint32_t i = 0; i < nrows; ++i) {
        require(p + sizeof(ds::BatchInsertRowHdr) <= end, "batch row hdr");
        ds::BatchInsertRowHdr rh;
        memcpy(&rh, p, sizeof(rh));
        p += sizeof(rh);
        uint32_t idxBytes = rh.nidx * sizeof(ds::IndexKeySpec);
        require(p + idxBytes + rh.tup_len <= end, "batch row payload");
        items[i].specs = reinterpret_cast<const ds::IndexKeySpec *>(p);
        p += idxBytes;
        items[i].tupData = reinterpret_cast<const char *>(p);
        items[i].tupLen = rh.tup_len;
        items[i].nidx = rh.nidx;
        p += align8(rh.tup_len);
        items[i].dstoreTup = formRaw(items[i].tupData, items[i].tupLen);
        tupPtrs[i] = items[i].dstoreTup;
    }

    // Use native DStore BatchInsert with cached HeapInsertHandler (preserves target page hint!)
    bool usedBatch = false;
    if (nrows >= 4) {
        auto ih = txCache.getInsertHandler();
        if (ih) {
            CHECK_DS(heap::BatchInsert(ih, &he->relData, tupPtrs, static_cast<uint16_t>(nrows), curCid));
            if (TupleInterface::GetCtid(tupPtrs[0]).m_placeHolder != 0)
                usedBatch = true;
        }
    }

    uint64_t lastTid = 0;
    uint64_t rowTids[256];
    bool cap = !journal->skipCapture;
    if (cap && nrows >= 16) {
        if (journal->changes.capacity() < journal->changes.size() + nrows * 3)
            journal->changes.reserve(std::max<size_t>(4096, journal->changes.size() * 2 + nrows * 3));
        if (journal->payload.capacity() < journal->payload.size() + shm->req_len)
            journal->payload.reserve(std::max<size_t>(512 * 1024, journal->payload.size() * 2 + shm->req_len));
    }
    for (uint32_t i = 0; i < nrows; ++i) {
        ItemPointerData tid;
        if (usedBatch) {
            tid = TupleInterface::GetCtid(tupPtrs[i]);
        } else {
            CHECK_DS(heap::Insert(&he->relData, tupPtrs[i], tid, curCid));
        }
        lastTid = tid.m_placeHolder;
        rowTids[i] = lastTid;
        if (cap) {
            ds::RowCommand jc{0, ds::INSERT_ROW, q.db, q.rel, q.cid, items[i].tupLen, 0};
            journal->capture(jc, lastTid, items[i].tupData, items[i].tupLen);
        }
    }

    // Group index inserts by index slot (lookup IndexTreeEntry & cmpKey ONCE per batch per index!)
    uint32_t maxIdx = items[0].nidx;
    bool uniformIdx = (maxIdx > 0);
    if (uniformIdx) {
        for (uint32_t i = 1; i < nrows; ++i) {
            if (items[i].nidx != maxIdx) { uniformIdx = false; break; }
        }
    }
    if (uniformIdx) {
        for (uint32_t j = 0; j < maxIdx; ++j) {
            uint32_t idxRel = items[0].specs[j].idx_rel;
            IndexTreeEntry *e = getIndexTree(q.db, idxRel, true);
            auto base = e->buildInfo.baseInfo;
            base.isUnique = (items[0].specs[j].flags & 0x100u) != 0;
            ScanKeyData cmp[1] = {e->cmpKey};
            cmp[0].skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
            for (uint32_t i = 0; i < nrows; ++i) {
                const auto &sp = items[i].specs[j];
                Datum values[1] = {static_cast<Datum>(sp.key)};
                bool nulls[1] = {(sp.flags & 0x200u) != 0};
                ItemPointerData tid(rowTids[i]);
                BtreeInsertAndDeleteCommonData common{&e->tree, &base, cmp, values, nulls, &tid, curCid};
                bool unique = true;
                auto res = IndexInterface::Insert(common, false, true, &unique);
                if (!unique) {
                    shm->resp_len = 0;
                    shm->reply = {0, 0, ds::ROW_ERR_UNIQUE};
                    return;
                }
                CHECK_DS(res);
                if (cap) {
                    ds::RowCommand jc{rowTids[i], ds::INDEX_ADD, q.db, idxRel, 0, sizeof(sp.key), sp.flags};
                    journal->capture(jc, rowTids[i], reinterpret_cast<const char *>(&sp.key), sizeof(sp.key));
                }
            }
        }
    } else {
        for (uint32_t i = 0; i < nrows; ++i) {
            for (uint32_t j = 0; j < items[i].nidx; ++j) {
                int rc = applyIndexOp(q.db, items[i].specs[j].idx_rel, ds::INDEX_ADD, rowTids[i],
                                      items[i].specs[j].key, items[i].specs[j].flags, cap);
                if (rc != 0) {
                    shm->resp_len = 0;
                    shm->reply = {0, 0, rc};
                    return;
                }
            }
        }
    }
    shm->resp_len = 0;
    shm->reply = {lastTid, 0, 0};
}

static void runUpdateFused(ds::ShmChannel *shm, const ds::RowCommand &q)
{
    uint32_t nidx = q.param & 0xFFFFu;
    bool epq = (q.param & 0x10000u) != 0;
    uint32_t hdrBytes = nidx * sizeof(ds::IndexUpdateSpec);
    require(shm->req_len >= hdrBytes, "update_fused hdr");
    const auto *specs = reinterpret_cast<const ds::IndexUpdateSpec *>(shm->data);
    const char *tupData = reinterpret_cast<const char *>(shm->data + hdrBytes);
    uint32_t tupLen = shm->req_len - hdrBytes;

    TableHeapEntry *he = getTableHeap(q.db, q.rel, false);
    require(he != nullptr, "update missing heap");
    auto snap = thrd->GetActiveTransaction()->GetSnapshot();

    HeapUpdateContext ctx;
    ctx.oldCtid = ItemPointerData(q.tid);
    ctx.newTuple = formRaw(tupData, tupLen);
    ctx.hasIndex = false;
    ctx.executedEpq = epq;
    ctx.snapshot = *snap;
    ctx.cid = tx::GetCurCid();

    RetStatus result = heap::Update(&he->relData, &ctx);
    if (result != DSTORE_SUCC) {
        int code = static_cast<int>(ctx.failureInfo.reason);
        if (!code) code = -1;
        shm->resp_len = 0;
        shm->reply = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
        return;
    }

    uint64_t newRawTid = ctx.newCtid.m_placeHolder;
    bool moved = (newRawTid != q.tid);
    {
        ds::RowCommand jc{q.tid, ds::UPDATE_ROW, q.db, q.rel, q.cid, tupLen, 0};
        journal->capture(jc, newRawTid, tupData, tupLen);
    }

    // Fast path: when updated in-place (!moved) and indexed key unchanged, ZERO index work!
    for (uint32_t i = 0; i < nidx; ++i) {
        bool keyChanged = (specs[i].flags & 0x800u) != 0;
        if (!moved && !keyChanged)
            continue;
        uint32_t oldFlags = (specs[i].flags & 0x100u) | ((specs[i].flags & 0x200u) ? 0x200u : 0u);
        uint32_t newFlags = (specs[i].flags & 0x100u) | ((specs[i].flags & 0x400u) ? 0x200u : 0u);
        applyIndexOp(q.db, specs[i].idx_rel, ds::INDEX_REMOVE, q.tid, specs[i].old_key, oldFlags, true);
        int rc = applyIndexOp(q.db, specs[i].idx_rel, ds::INDEX_ADD, newRawTid, specs[i].new_key, newFlags, true);
        if (rc != 0) {
            shm->resp_len = 0;
            shm->reply = {0, 0, rc};
            return;
        }
    }
    shm->resp_len = 0;
    shm->reply = {newRawTid, 0, 0};
}

static void runDeleteFused(ds::ShmChannel *shm, const ds::RowCommand &q)
{
    uint32_t nidx = q.param & 0xFFFFu;
    bool epq = (q.param & 0x10000u) != 0;
    uint32_t hdrBytes = nidx * sizeof(ds::IndexKeySpec);
    require(shm->req_len >= hdrBytes, "delete_fused hdr");
    const auto *specs = reinterpret_cast<const ds::IndexKeySpec *>(shm->data);

    TableHeapEntry *he = getTableHeap(q.db, q.rel, false);
    require(he != nullptr, "delete missing heap");
    auto snap = thrd->GetActiveTransaction()->GetSnapshot();

    HeapDeleteContext ctx;
    ctx.ctid = ItemPointerData(q.tid);
    ctx.executedEpq = epq;
    ctx.snapshot = *snap;
    ctx.cid = tx::GetCurCid();

    RetStatus result = heap::Delete(&he->relData, &ctx);
    if (result != DSTORE_SUCC) {
        int code = static_cast<int>(ctx.failureInfo.reason);
        if (!code) code = -1;
        shm->resp_len = 0;
        shm->reply = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
        return;
    }
    {
        ds::RowCommand jc{q.tid, ds::DELETE_ROW, q.db, q.rel, q.cid, 0, 0};
        journal->capture(jc, q.tid, "", 0);
    }
    for (uint32_t i = 0; i < nidx; ++i) {
        applyIndexOp(q.db, specs[i].idx_rel, ds::INDEX_REMOVE, q.tid, specs[i].key, specs[i].flags, true);
    }
    shm->resp_len = 0;
    shm->reply = {q.tid, 0, 0};
}

static void runLockOrNewest(ds::ShmChannel *shm, const ds::RowCommand &q)
{
    TableHeapEntry *he = getTableHeap(q.db, q.rel, false);
    require(he != nullptr, "lock/newest missing heap");
    auto snap = thrd->GetActiveTransaction()->GetSnapshot();
    HeapLockTupleContext ctx;
    ctx.ctid = ItemPointerData(q.tid);
    ctx.allowLockSelf = true;
    ctx.snapshot = *snap;

    if (q.op == ds::LOCK_ROW) {
        ctx.needWait = (q.param & 0xFFFFu) == 0;
        ctx.needRetTup = true; // return locked tuple directly to avoid extra FETCH RTT!
        RetStatus ret = heap::LockUnchangedTuple(&he->relData, &ctx);
        if (ret != DSTORE_SUCC) {
            int code = static_cast<int>(ctx.failureInfo.reason);
            if (!code) code = -1;
            shm->resp_len = 0;
            shm->reply = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
            return;
        }
        uint32_t pos = 0;
        if (ctx.retTup)
            packHeapTupleIntoBuf(ctx.retTup, shm->data, ds::SHM_DATA_BYTES, pos);
        shm->resp_len = pos;
        shm->reply = {q.tid, pos, 0};
    } else {
        ctx.needRetTup = true;
        RetStatus ret = heap::LockNewestTuple(&he->relData, &ctx);
        if (ret == DSTORE_SUCC && ctx.retTup) {
            uint32_t pos = 0;
            packHeapTupleIntoBuf(ctx.retTup, shm->data, ds::SHM_DATA_BYTES, pos);
            shm->resp_len = pos;
            shm->reply = {TupleInterface::GetCtid(ctx.retTup).m_placeHolder, pos, 0};
        } else if (ctx.failureInfo.reason == HeapHandlerFailureReason::DELETED) {
            shm->resp_len = 0;
            shm->reply = {0, 0, 0};
        } else {
            throw std::runtime_error("cannot lock newest row");
        }
    }
}

static void shmRowLoop(int sockFd, ds::ShmChannel *shm, uint64_t id)
{
    // Initial crash-recovery check once when backend connects
    {
        std::unique_lock<std::mutex> fence(decision);
        resolve(sockFd);
        fence.unlock();
    }
    ds::RowReply readyReply{0, 0, 0};
    require(transfer(sockFd, &readyReply, sizeof(readyReply), true), "shm ready reply");

    static constexpr uint32_t MAX_WSCANS = 8;
    ActiveSeqScan seqSlots[MAX_WSCANS];
    std::vector<std::unique_ptr<ActiveSeqScan>> extraSeqScans;
    ActiveIdxScan idxSlots[MAX_WSCANS];
    std::vector<std::unique_ptr<ActiveIdxScan>> extraIdxScans;
    TxScanCache txScanCache;
    bool txOpen = false;
    bool txBlock = false;
    bool txPureRO = false;
    uint32_t roReuseCount = 0;
    uint64_t roSnapWriteGen = 0;
    uint64_t lastSnapWriteGen = 0;
    uint32_t cid = UINT32_MAX;
    uint32_t lastSeq = 0;
    std::unique_lock<std::mutex> stageFence(decision, std::defer_lock);

    auto hasOpenSeq = [&]() -> bool {
        for (uint32_t i = 0; i < MAX_WSCANS; ++i) if (seqSlots[i].isOpen()) return true;
        for (const auto &p : extraSeqScans) if (p && p->isOpen()) return true;
        return false;
    };
    auto hasOpenIdx = [&]() -> bool {
        for (uint32_t i = 0; i < MAX_WSCANS; ++i) if (idxSlots[i].isOpen()) return true;
        for (const auto &p : extraIdxScans) if (p && p->isOpen()) return true;
        return false;
    };
    auto findSeq = [&](uint64_t sid) -> ActiveSeqScan * {
        if (sid == 0) return &seqSlots[0];
        for (uint32_t i = 0; i < MAX_WSCANS; ++i) if (seqSlots[i].scanId == sid) return &seqSlots[i];
        for (auto &p : extraSeqScans) if (p && p->scanId == sid) return p.get();
        return nullptr;
    };
    auto acquireSeq = [&](uint64_t sid) -> ActiveSeqScan & {
        if (sid == 0) { seqSlots[0].scanId = 0; return seqSlots[0]; }
        if (ActiveSeqScan *e = findSeq(sid)) return *e;
        for (uint32_t i = 0; i < MAX_WSCANS; ++i) if (!seqSlots[i].isOpen()) { seqSlots[i].scanId = sid; return seqSlots[i]; }
        for (auto &p : extraSeqScans) if (p && !p->isOpen()) { p->scanId = sid; return *p; }
        extraSeqScans.emplace_back(new ActiveSeqScan());
        extraSeqScans.back()->scanId = sid;
        return *extraSeqScans.back();
    };
    auto findIdx = [&](uint64_t sid) -> ActiveIdxScan * {
        if (sid == 0) return &idxSlots[0];
        for (uint32_t i = 0; i < MAX_WSCANS; ++i) if (idxSlots[i].scanId == sid) return &idxSlots[i];
        for (auto &p : extraIdxScans) if (p && p->scanId == sid) return p.get();
        return nullptr;
    };
    auto acquireIdx = [&](uint64_t sid) -> ActiveIdxScan & {
        if (sid == 0) { idxSlots[0].scanId = 0; return idxSlots[0]; }
        if (ActiveIdxScan *e = findIdx(sid)) return *e;
        for (uint32_t i = 0; i < MAX_WSCANS; ++i) if (!idxSlots[i].isOpen()) { idxSlots[i].scanId = sid; return idxSlots[i]; }
        for (auto &p : extraIdxScans) if (p && !p->isOpen()) { p->scanId = sid; return *p; }
        extraIdxScans.emplace_back(new ActiveIdxScan());
        extraIdxScans.back()->scanId = sid;
        return *extraIdxScans.back();
    };
    auto closeAllScans = [&]() {
        for (uint32_t i = 0; i < MAX_WSCANS; ++i) { seqSlots[i].close(); idxSlots[i].close(); }
        for (auto &p : extraSeqScans) if (p) p->close();
        for (auto &p : extraIdxScans) if (p) p->close();
    };

    auto closeActiveScans = [&]() {
        if (txOpen) {
            AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
            closeAllScans();
            txScanCache.destroy();
        } else {
            closeAllScans();
        }
    };

    auto startTx = [&](uint32_t flags, bool isRO) {
        bool rr = (flags & ds::FLAG_ISO_RR) != 0;
        bool pureAuto = (flags & ds::FLAG_PURE_AUTO) != 0;
        journal->reset();
        tx::SetIsolationLevel(rr ? 2 : 1);
        if (pureAuto && !rr) {
            // Fast 1-step single-statement transaction (no TrxBlock overhead!)
            CHECK_DS(tx::StartTrxCommand());
            txBlock = false;
            txPureRO = isRO;
            roReuseCount = 0;
        } else {
            CHECK_DS(tx::StartTrxCommand());
            CHECK_DS(tx::BeginTrxBlock());
            CHECK_DS(tx::CommitTrxCommand());
            CHECK_DS(tx::StartTrxCommand());
            txBlock = true;
            txPureRO = false;
            roReuseCount = 0;
        }
        roSnapWriteGen = g_writeCommitGen.load(std::memory_order_acquire);
        lastSnapWriteGen = roSnapWriteGen;
        tx::ResetSnapshotCsn();
        CHECK_DS(tx::SetSnapShot());
        txOpen = true;
        cid = UINT32_MAX;
    };

    auto endTx = [&](bool commit, bool syncOff) {
        bool wasWrite = !txPureRO;
        closeActiveScans();
        if (!txOpen)
            return;
        if (commit) {
            bool wantSync = !syncOff;
            if (wantSync) {
                g_syncOnInFlight.fetch_add(1, std::memory_order_acq_rel);
                g_storageInstance->GetGuc()->synchronousCommit = true;
            } else if (g_syncOnInFlight.load(std::memory_order_acquire) == 0) {
                g_storageInstance->GetGuc()->synchronousCommit = false;
            }
            if (txBlock)
                CHECK_DS(tx::EndTrxBlock());
            CHECK_DS(tx::CommitTrxCommand());
            if (wantSync)
                g_syncOnInFlight.fetch_sub(1, std::memory_order_acq_rel);
            else
                g_storageInstance->GetGuc()->synchronousCommit = true;
            if (wasWrite)
                g_writeCommitGen.fetch_add(1, std::memory_order_release);
        } else {
            if (txBlock) {
                CHECK_DS(tx::UserAbortTrxBlock());
                CHECK_DS(tx::CommitTrxCommand());
            } else {
                (void)tx::AbortTrx(true);
            }
        }
        txOpen = false;
        txBlock = false;
        txPureRO = false;
        roReuseCount = 0;
        cid = UINT32_MAX;
        journal->reset();
    };

    auto releaseIdlePureRO = [&]() {
        // Release any lazy read-only snapshot before going to sleep so idle
        // sessions NEVER hold an old snapshot CSN or block vacuum/DDL!
        if (txOpen && txPureRO && !hasOpenSeq() && !hasOpenIdx())
            endTx(true, true);
    };

    while (shmWaitRequest(shm, sockFd, lastSeq, releaseIdlePureRO)) {
        uint32_t curSeq = __atomic_load_n(&shm->req_seq, __ATOMIC_ACQUIRE);
        lastSeq = curSeq;
        ds::RowCommand q = shm->cmd;
        uint32_t hiFlags = q.param & ds::FLAG_MASK_HIGH;

        if (q.op == ds::COMMIT_RO) {
            endTx(true, true);
            shm->resp_len = 0;
            shm->resp_more = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            continue;
        }
        if (q.op == ds::COMMIT_PURE) {
            endTx(true, (hiFlags & ds::FLAG_SYNC_OFF) != 0);
            shm->resp_len = 0;
            shm->resp_more = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            continue;
        }
        if (q.op == ds::STAGE) {
            closeActiveScans();
            stageFence.lock();
            stage(q.tid);
            shm->resp_len = 0;
            shm->resp_more = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            continue;
        }
        if (q.op == ds::COMMIT_TX || q.op == ds::ABORT_TX || q.op == ds::ABORT_KEEP) {
            endTx(q.op == ds::COMMIT_TX, false);
            if (stageFence.owns_lock()) {
                endDecision();
                stageFence.unlock();
            }
            shm->resp_len = 0;
            shm->resp_more = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            if (q.op == ds::ABORT_TX)
                return;
            continue;
        }
        if (q.op == ds::SCAN_CLOSE) {
            if (txOpen) {
                AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                if (ActiveSeqScan *s = findSeq(q.tid)) s->close();
            } else {
                if (ActiveSeqScan *s = findSeq(q.tid)) s->close();
            }
            shm->resp_len = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            continue;
        }
        if (q.op == ds::INDEX_LOOKUP_CLOSE) {
            if (txOpen) {
                AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                if (ActiveIdxScan *s = findIdx(q.tid)) s->close();
            } else {
                if (ActiveIdxScan *s = findIdx(q.tid)) s->close();
            }
            shm->resp_len = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            continue;
        }

        bool isReadOp = (q.op == ds::INDEX_LOOKUP_ROWS || q.op == ds::INDEX_LOOKUP_MORE ||
                         q.op == ds::SCAN || q.op == ds::SCAN_MORE || q.op == ds::FETCH);
        if (!isReadOp)
            txPureRO = false;

        // Start transaction on-the-fly if fused FLAG_BEGIN_TX is set.
        // Fast path: reuse an active pure-RO transaction across back-to-back autocommit
        // reads (refreshing snapshot CSN via ResetSnapshotCsn+SetSnapShot, keeping
        // TxScanCache hot for up to 256 queries -> eliminates Start/Commit/ScanBegin/ScanEnd!).
        if (!txOpen || (hiFlags & ds::FLAG_BEGIN_TX)) {
            bool wantPureRO = isReadOp && (hiFlags & ds::FLAG_PURE_AUTO) && !(hiFlags & ds::FLAG_ISO_RR);
            if (txOpen && txPureRO && wantPureRO && roReuseCount < 4096) {
                if (hasOpenSeq() || hasOpenIdx()) {
                    AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                    closeAllScans();
                }
                uint64_t curWriteGen = g_writeCommitGen.load(std::memory_order_acquire);
                if (curWriteGen != roSnapWriteGen) {
                    roSnapWriteGen = curWriteGen;
                    lastSnapWriteGen = curWriteGen;
                    tx::ResetSnapshotCsn();
                    CHECK_DS(tx::SetSnapShot());
                    txScanCache.bumpSnapshot();
                }
                ++roReuseCount;
                cid = q.cid;
            } else {
                if (txOpen)
                    endTx(true, true);
                startTx(hiFlags, wantPureRO);
                cid = q.cid;
            }
        }

        if (q.op == ds::SAVE || q.op == ds::ROLLBACK_TO || q.op == ds::RELEASE_SAVE) {
            if (!txBlock) {
                require(txBlock, "savepoint requires tx block");
            }
            if (cid != UINT32_MAX) {
                CHECK_DS(tx::CommitTrxCommand());
                CHECK_DS(tx::StartTrxCommand());
                txScanCache.bumpSnapshot();
            }
            uint32_t lvl = q.param & 0xFFFFu;
            if (q.op == ds::SAVE)
                journal->savepoints[lvl] = {journal->changes.size(), journal->payload.size()};
            if (q.op == ds::ROLLBACK_TO) {
                auto sp = journal->savepoints.at(lvl);
                journal->changes.resize(sp.first);
                journal->payload.resize(sp.second);
            }
            auto name = std::string("og_") + std::to_string(lvl);
            if (q.op == ds::SAVE) CHECK_DS(tx::CreateSavepoint(name.c_str()));
            if (q.op == ds::ROLLBACK_TO) CHECK_DS(tx::RollbackToSavepoint(name.c_str()));
            if (q.op != ds::SAVE) CHECK_DS(tx::ReleaseSavepoint(name.c_str()));
            cid = UINT32_MAX;
            shm->resp_len = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            continue;
        }

        // Advance command ID inside multi-command transaction blocks
        if (cid != q.cid) {
            if (cid != UINT32_MAX) {
                if (txBlock) {
                    CHECK_DS(tx::CommitTrxCommand());
                    CHECK_DS(tx::StartTrxCommand());
                } else {
                    tx::IncreaseCommandCounter();
                }
                txScanCache.bumpSnapshot();
            }
            lastSnapWriteGen = g_writeCommitGen.load(std::memory_order_acquire);
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            cid = q.cid;
        } else if ((q.param & ds::FLAG_REFRESH_SNAP) != 0) {
            uint64_t curWriteGen = g_writeCommitGen.load(std::memory_order_acquire);
            if (curWriteGen != lastSnapWriteGen) {
                lastSnapWriteGen = curWriteGen;
                tx::ResetSnapshotCsn();
                CHECK_DS(tx::SetSnapShot());
                txScanCache.bumpSnapshot();
            }
        }

        if (q.op == ds::PING_BIND || q.op == ds::OPEN) {
            shm->resp_len = 0;
            shm->reply = {0, 0, 0};
            shmPostReply(shm, curSeq);
            continue;
        }

        {
            AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
            auto active = thrd->GetActiveTransaction()->GetSnapshot();
            auto saved = *active;
            bool isFresh = (hiFlags & ds::FLAG_FRESH) != 0;
            if (isFresh)
                active->SetCsn(tx::GetLatestSnapshotCsn());

            if (hiFlags & ds::FLAG_SKIP_JOURNAL)
                journal->skipCapture = true;

            switch (q.op) {
                case ds::INDEX_LOOKUP_ROWS: {
                    ActiveIdxScan &ia = acquireIdx(q.tid);
                    runIndexLookupRows(shm, ia, txScanCache, q, false);
                    if (shm->resp_more == 0) ia.scanId = 0;
                    break;
                }
                case ds::INDEX_LOOKUP_MORE: {
                    if (ActiveIdxScan *ip = findIdx(q.tid)) {
                        runIndexLookupMore(shm, *ip);
                        if (shm->resp_more == 0) ip->scanId = 0;
                    } else {
                        shm->resp_len = 0; shm->resp_more = 0; shm->reply = {0, 0, 0};
                    }
                    break;
                }
                case ds::SCAN: {
                    ActiveSeqScan &sa = acquireSeq(q.tid);
                    runSeqScanChunk(shm, sa, true, q);
                    if (shm->resp_more == 0) sa.scanId = 0;
                    break;
                }
                case ds::SCAN_MORE: {
                    if (ActiveSeqScan *sp = findSeq(q.tid)) {
                        runSeqScanChunk(shm, *sp, false, q);
                        if (shm->resp_more == 0) sp->scanId = 0;
                    } else {
                        shm->resp_len = 0; shm->resp_more = 0; shm->reply = {0, 0, 0};
                    }
                    break;
                }
                case ds::FETCH:
                    runFetchSingle(shm, q);
                    break;
                case ds::INSERT_FUSED:
                    runInsertFused(shm, q);
                    break;
                case ds::INSERT_BATCH:
                    runInsertBatch(shm, txScanCache, q);
                    break;
                case ds::UPDATE_FUSED:
                    runUpdateFused(shm, q);
                    break;
                case ds::DELETE_FUSED:
                    runDeleteFused(shm, q);
                    break;
                case ds::INDEX_ADD_BATCH:
                    runIndexAddBatch(shm, q);
                    break;
                case ds::INDEX_BUILD_FAST:
                    runIndexBuildFast(shm, q);
                    break;
                case ds::LOCK_ROW:
                case ds::NEWEST:
                    runLockOrNewest(shm, q);
                    break;
                default:
                    throw std::runtime_error("unsupported shm row op");
            }
            *active = saved;
        }
        // Fused 1-RTT pure-DStore autocommit: commit right after op if requested & succeeded!
        if ((hiFlags & ds::FLAG_AND_COMMIT_PURE) && shm->reply.code == 0) {
            endTx(true, (hiFlags & ds::FLAG_SYNC_OFF) != 0);
        }
        shmPostReply(shm, curSeq);
    }

    closeActiveScans();
    if (txOpen)
        endTx(false, false);
    if (stageFence.owns_lock())
        stageFence.unlock();
}

static void shmRowSession(int sockFd, int shmFd)
{
    uint64_t id = serial++;
    StorageSession *s = nullptr;
    bool runtime = false;
    void *mapped = mmap(nullptr, sizeof(ds::ShmChannel), PROT_READ | PROT_WRITE, MAP_SHARED, shmFd, 0);
    close(shmFd);
    if (mapped == MAP_FAILED) {
        close(sockFd);
        std::lock_guard<std::mutex> lock(sessionsMutex);
        clients.erase(sockFd);
        drained.notify_all();
        return;
    }
    auto *shm = static_cast<ds::ShmChannel *>(mapped);
    g_activeSessions.fetch_add(1, std::memory_order_relaxed);
    ThreadCaches caches;
    try {
        CHECK_DS(instance->CreateThreadAndRegister(g_defaultPdbId, false, "SQLRow"));
        s = CreateStorageSession(id);
        require(s != nullptr, "row session");
        thrd->AttachSessionToThread(s);
        CHECK_DS(thrd->InitTransactionRuntime(g_defaultPdbId, nullptr, nullptr));
        runtime = true;
        tl_cache = &caches;
        RowJournal local;
        journal = &local;
        shmRowLoop(sockFd, shm, id);
        journal = nullptr;
        caches.destroy();
        tl_cache = nullptr;
    } catch (const std::exception &error) {
        fprintf(stderr, "RowFailure session=%lu %s\n", id, error.what());
        caches.destroy();
        tl_cache = nullptr;
        journal = nullptr;
        if (runtime && !tx::TrxIsDefault())
            (void)tx::AbortTrx(true);
    }
    g_activeSessions.fetch_sub(1, std::memory_order_relaxed);
    __atomic_store_n(&shm->closed, 1u, __ATOMIC_RELEASE);
    futexWake(&shm->resp_seq);
    munmap(mapped, sizeof(ds::ShmChannel));
    if (s) thrd->DetachSessionFromThread();
    if (thrd) instance->UnregisterThread();
    if (s) CleanUpSession(s);
    std::lock_guard<std::mutex> lock(sessionsMutex);
    clients.erase(sockFd);
    close(sockFd);
    drained.notify_all();
}

static void startShmRowSession(int sockFd, int shmFd)
{
    std::lock_guard<std::mutex> lock(sessionsMutex);
    if (clients.size() >= 64) {
        close(shmFd);
        return;
    }
    int copy = fcntl(sockFd, F_DUPFD_CLOEXEC, 0);
    if (copy < 0) {
        close(shmFd);
        return;
    }
    clients.insert(copy);
    try {
        std::thread(shmRowSession, copy, shmFd).detach();
    } catch (...) {
        clients.erase(copy);
        close(copy);
        close(shmFd);
    }
}

static void stopRowSessions()
{
    std::unique_lock<std::mutex> lock(sessionsMutex);
    for (int fd : clients)
        shutdown(fd, SHUT_RDWR);
    drained.wait(lock, [] { return clients.empty(); });
}
