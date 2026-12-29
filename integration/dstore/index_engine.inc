// Per-table dedicated DStore heap segments + per-index dedicated 1-column INT8
// DStore B-trees. Eliminates shared-heap scan pollution, 2-column prefix overhead,
// cross-index split contention, and supports dual-bound fused index+heap lookup.
#include <algorithm>
#include <unordered_map>
#include <pthread.h>

struct CatRecord {
    uint32_t db;
    uint32_t rel;
    uint32_t dstoreRelId;
    uint32_t fileId;
    uint32_t blockId;
};

struct TableHeapEntry {
    uint64_t key;
    uint32_t dstoreRelId;
    PageId segment;
    bool isFreshEmpty{false};
    StorageRelationData relData{};
    SysClassTupDef meta{};
    TupleDescData desc{};
    SysAttributeTupDef attr{};
    SysAttributeTupDef *attrs[1]{};
};

struct IndexTreeEntry {
    uint64_t key;
    uint32_t dstoreRelId;
    PageId segment;
    StorageRelationData tree{};
    IndexBuildInfo buildInfo{};
    SysAttributeTupDef attr{};
    SysAttributeTupDef *attrs[1]{};
    TupleDescData desc{};
    Oid type{INT8OID};
    int16_t option{0};
    ScanKeyData cmpKey{};
};

struct CatMeta {
    uint64_t key;
    uint32_t dstoreRelId;
    PageId segment;
    bool hasCommittedData{true};
};

static pthread_rwlock_t g_catRwLock = PTHREAD_RWLOCK_INITIALIZER;
static std::mutex g_allocMutex;
static std::unordered_map<uint64_t, CatMeta> g_tableHeapMeta;
static std::unordered_map<uint64_t, CatMeta> g_indexTreeMeta;
static uint32_t g_nextRelId = 20000;

static inline uint64_t makeRelKey(uint32_t db, uint32_t rel)
{
    return (static_cast<uint64_t>(db) << 32) | rel;
}

static ScanKeyData g_int8StratKeys[6]{};
static bool g_int8StratInit = false;

static void initTreeFunc(ScanKeyData &k, uint16 strategy)
{
    if (g_int8StratInit && strategy >= 1 && strategy <= 5) {
        k.skFunc = g_int8StratKeys[strategy].skFunc;
        k.skCollation = DEFAULT_COLLATION_OID;
        k.skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
        return;
    }
    auto cache = g_storageInstance->GetCacheHashMgr()->GetFuncCacheFromArgType(INT8OID, INT8OID, strategy);
    k.skFunc.fnAddr = cache.fnAddr;
    k.skFunc.fnOid = cache.fnOid;
    k.skFunc.fnNargs = 2;
    k.skFunc.fnStrict = true;
    k.skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
    k.skCollation = DEFAULT_COLLATION_OID;
}

static void initInt8StrategyCache()
{
    for (uint16 s = 1; s <= 5; ++s) {
        auto cache = g_storageInstance->GetCacheHashMgr()->GetFuncCacheFromArgType(INT8OID, INT8OID, s);
        g_int8StratKeys[s].skFunc.fnAddr = cache.fnAddr;
        g_int8StratKeys[s].skFunc.fnOid = cache.fnOid;
        g_int8StratKeys[s].skFunc.fnNargs = 2;
        g_int8StratKeys[s].skFunc.fnStrict = true;
        g_int8StratKeys[s].skCollation = DEFAULT_COLLATION_OID;
    }
    g_int8StratInit = true;
}

// Dedicated background allocator thread owns a clean StorageSession with no
// open user transaction, so segment creation is durable & independent of user
// transaction rollbacks/savepoints.
struct AllocReq {
    bool isTree;
    bool skipEmptyBuild;
    uint32_t db;
    uint32_t rel;
    uint32_t dstoreRelId;
    PageId segment;
    bool done;
    bool ok;
};
static std::mutex g_allocQueueMtx;
static std::condition_variable g_allocQueueCv;
static AllocReq *g_pendingAlloc = nullptr;
static bool g_allocStop = false;
static std::thread g_allocThread;

static void initTableHeapEntry(TableHeapEntry *e)
{
    AutoMemCxtSwitch smgrScope(thrd->GetSessionMemoryCtx());
    auto space = static_cast<TablespaceId>(TBS_ID::DEFAULT_TABLE_SPACE_ID);
    e->meta.relnamespace = 11;
    e->meta.reltablespace = space;
    e->meta.relowner = 10;
    e->meta.relpersistence = SYS_RELPERSISTENCE_PERMANENT;
    e->meta.relkind = SYS_RELKIND_RELATION;
    e->meta.relnatts = 1;
    e->meta.parttype = SYS_PARTTYPE_NON_PARTITIONED_RELATION;
    e->meta.relfileid = e->segment.m_fileId;
    e->meta.relblknum = e->segment.m_blockId;
    e->meta.rellobfileid = INVALID_VFS_FILE_ID;
    e->meta.rellobblknum = DSTORE_INVALID_BLOCK_NUMBER;
    snprintf(e->meta.relname.data, sizeof(e->meta.relname.data), "rt_%u", e->dstoreRelId);
    e->attrs[0] = &e->attr;
    e->desc.natts = 1;
    e->desc.attrs = e->attrs;
    e->desc.tdtypeid = RECORDOID;
    e->desc.tdtypmod = -1;
    e->desc.tdrefcount = -1;
    e->attr.attrelid = e->dstoreRelId;
    strcpy(e->attr.attname.data, "record");
    e->attr.atttypid = BYTEAOID;
    e->attr.attnotnull = true;
    e->attr.attlen = -1;
    e->attr.attalign = 'i';
    e->attr.attcacheoff = 0;
    e->attr.atttypmod = -1;
    e->attr.attstorage = 'p';
    CHECK_DS(e->relData.Construct(g_defaultPdbId, e->dstoreRelId, &e->meta, &e->desc, DEFAULT_HEAP_FILLFACTOR, space));
    e->relData.rel = &e->meta;
}

static void initIndexTreeEntry(IndexTreeEntry *e)
{
    AutoMemCxtSwitch smgrScope(thrd->GetSessionMemoryCtx());
    auto space = static_cast<TablespaceId>(TBS_ID::DEFAULT_TABLE_SPACE_ID);
    e->tree.m_pdbId = g_defaultPdbId;
    e->tree.btreeSmgr = StorageTableInterface::CreateBtreeSmgr(g_defaultPdbId, space, e->segment, 90);
    require(e->tree.btreeSmgr != nullptr, "open dedicated B-tree");
    e->attrs[0] = &e->attr;
    e->desc.natts = 1;
    e->desc.attrs = e->attrs;
    e->desc.tdtypeid = RECORDOID;
    e->desc.tdtypmod = e->desc.tdrefcount = -1;
    auto &base = e->buildInfo.baseInfo;
    base.indexAttrsNum = base.indexKeyAttrsNum = 1;
    base.indexOption = &e->option;
    base.attributes = &e->desc;
    base.opcinType = &e->type;
    base.relKind = SYS_RELKIND_INDEX;
    base.indexRelId = e->dstoreRelId;
    snprintf(base.indexRelName, sizeof(base.indexRelName), "ri_%u", e->dstoreRelId);
    e->attr.attrelid = e->dstoreRelId;
    e->attr.atttypid = INT8OID;
    e->attr.attbyval = true;
    e->attr.attlen = 8;
    e->attr.attnum = 1;
    e->attr.attalign = 'd';
    e->attr.attcacheoff = 0;
    e->attr.atttypmod = -1;
    e->attr.attstorage = 'p';
    e->buildInfo.indexAttrOffset[0] = 1;
    e->cmpKey.skAttno = 1;
    initTreeFunc(e->cmpKey, MAINTAIN_ORDER);
}

static void allocatorWorkerMain()
{
    StorageSession *s = nullptr;
    try {
        CHECK_DS(instance->CreateThreadAndRegister(g_defaultPdbId, false, "CatAlloc"));
        s = CreateStorageSession(serial++);
        require(s != nullptr, "alloc session");
        thrd->AttachSessionToThread(s);
        CHECK_DS(thrd->InitTransactionRuntime(g_defaultPdbId, nullptr, nullptr));

        // Pre-open empty heap for initializing fresh B-trees
        StorageRelationData emptyHeap{};
        SysClassTupDef emptyMeta{};
        openHeap(access(storePath("empty_idx").c_str(), F_OK) != 0, emptyHeap, emptyMeta, "empty_idx", 16505);
        StorageRelation heaps[] = {&emptyHeap};

        auto space = static_cast<TablespaceId>(TBS_ID::DEFAULT_TABLE_SPACE_ID);
        std::unique_lock<std::mutex> lk(g_allocQueueMtx);
        while (!g_allocStop) {
            g_allocQueueCv.wait(lk, [] { return g_allocStop || g_pendingAlloc != nullptr; });
            if (g_allocStop)
                break;
            AllocReq *req = g_pendingAlloc;
            g_pendingAlloc = nullptr;
            lk.unlock();

            bool ok = true;
            try {
                if (!req->isTree) {
                    begin();
                    req->segment = TableSpace_Interface::AllocSegment(g_defaultPdbId, space, SegmentType::HEAP_SEGMENT_TYPE);
                    require(req->segment.m_fileId != INVALID_VFS_FILE_ID, "alloc table heap");
                    CHECK_DS(tx::CommitTrxCommand());
                } else {
                    begin();
                    req->segment = TableSpace_Interface::AllocSegment(g_defaultPdbId, space, SegmentType::INDEX_SEGMENT_TYPE);
                    require(req->segment.m_fileId != INVALID_VFS_FILE_ID, "alloc index tree");
                    CHECK_DS(tx::CommitTrxCommand());

                    if (!req->skipEmptyBuild) {
                        // Initialize B-tree meta page
                        IndexTreeEntry tmp{};
                        tmp.dstoreRelId = req->dstoreRelId;
                        tmp.segment = req->segment;
                        initIndexTreeEntry(&tmp);
                        tmp.buildInfo.heapRels = heaps;
                        tmp.buildInfo.heapRelNum = 1;
                        tmp.buildInfo.heapAttributes = &tmp.desc;
                        begin();
                        CHECK_DS(IndexInterface::Build(&tmp.tree, &tmp.cmpKey, &tmp.buildInfo));
                        CHECK_DS(tx::CommitTrxCommand());
                        StorageTableInterface::DestroyBtreeSmgr(tmp.tree.btreeSmgr);
                    }
                }
            } catch (const std::exception &ex) {
                fprintf(stderr, "CatAlloc error: %s\n", ex.what());
                ok = false;
            }

            lk.lock();
            req->ok = ok;
            req->done = true;
            g_allocQueueCv.notify_all();
        }
        emptyHeap.Destroy();
    } catch (const std::exception &ex) {
        fprintf(stderr, "CatAlloc fatal: %s\n", ex.what());
    }
    if (s) thrd->DetachSessionFromThread();
    if (thrd) instance->UnregisterThread();
    if (s) CleanUpSession(s);
}

static void startCatalogAllocator()
{
    g_allocStop = false;
    g_allocThread = std::thread(allocatorWorkerMain);
}

static void stopCatalogAllocator()
{
    {
        std::lock_guard<std::mutex> lk(g_allocQueueMtx);
        g_allocStop = true;
        g_allocQueueCv.notify_all();
    }
    if (g_allocThread.joinable())
        g_allocThread.join();
}

static PageId allocateSegmentSafe(bool isTree, uint32_t db, uint32_t rel, uint32_t dstoreRelId,
                                  bool skipEmptyBuild = false)
{
    AllocReq req{isTree, skipEmptyBuild, db, rel, dstoreRelId, {}, false, false};
    std::unique_lock<std::mutex> lk(g_allocQueueMtx);
    g_allocQueueCv.wait(lk, [] { return g_pendingAlloc == nullptr; });
    g_pendingAlloc = &req;
    g_allocQueueCv.notify_all();
    g_allocQueueCv.wait(lk, [&] { return req.done; });
    require(req.ok, "allocate segment failed");
    return req.segment;
}

static void appendCatalogFile(const char *name, const CatRecord &rec)
{
    std::string p = storePath(name);
    int fd = open(p.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    require(fd >= 0 && write(fd, &rec, sizeof(rec)) == sizeof(rec) && fsync(fd) == 0 && close(fd) == 0,
            "persist catalog record");
}

static void loadRowCatalogs()
{
    initInt8StrategyCache();
    // Load immutable POD metadata for dedicated table heaps
    int fd = open(storePath("row_heaps.cat").c_str(), O_RDONLY | O_CLOEXEC);
    if (fd >= 0) {
        CatRecord rec;
        while (read(fd, &rec, sizeof(rec)) == sizeof(rec)) {
            uint64_t k = makeRelKey(rec.db, rec.rel);
            if (g_tableHeapMeta.count(k)) continue;
            g_tableHeapMeta[k] = {k, rec.dstoreRelId, PageId{static_cast<FileId>(rec.fileId), rec.blockId}, true};
            if (rec.dstoreRelId >= g_nextRelId)
                g_nextRelId = rec.dstoreRelId + 1;
        }
        close(fd);
    }
    // Load immutable POD metadata for dedicated 1-column INT8 index B-trees
    fd = open(storePath("row_trees.cat").c_str(), O_RDONLY | O_CLOEXEC);
    if (fd >= 0) {
        CatRecord rec;
        while (read(fd, &rec, sizeof(rec)) == sizeof(rec)) {
            uint64_t k = makeRelKey(rec.db, rec.rel);
            if (g_indexTreeMeta.count(k)) continue;
            g_indexTreeMeta[k] = {k, rec.dstoreRelId, PageId{static_cast<FileId>(rec.fileId), rec.blockId}, true};
            if (rec.dstoreRelId >= g_nextRelId)
                g_nextRelId = rec.dstoreRelId + 1;
        }
        close(fd);
    }
}

static void destroyRowCatalogs()
{
    g_indexTreeMeta.clear();
    g_tableHeapMeta.clear();
}

// Per-thread owned SMGR handles (allocated in this thread's SessionMemoryCtx and
// destroyed before DetachSessionFromThread -> zero cross-session UAF and zero
// cross-thread BtreeStorageMgr::m_btrMetaCache data races!)
struct ThreadCaches {
    struct HeapSlot { uint64_t key = 0; TableHeapEntry *entry = nullptr; };
    struct TreeSlot { uint64_t key = 0; IndexTreeEntry *entry = nullptr; };
    static constexpr int N = 16;
    HeapSlot heaps[N];
    TreeSlot trees[N];
    std::unordered_map<uint64_t, TableHeapEntry *> allHeaps;
    std::unordered_map<uint64_t, IndexTreeEntry *> allTrees;

    TableHeapEntry *openHeapLocal(const CatMeta &m)
    {
        auto it = allHeaps.find(m.key);
        if (it != allHeaps.end())
            return it->second;
        auto *e = new TableHeapEntry();
        e->key = m.key;
        e->dstoreRelId = m.dstoreRelId;
        e->segment = m.segment;
        e->isFreshEmpty = !m.hasCommittedData;
        initTableHeapEntry(e);
        allHeaps[m.key] = e;
        return e;
    }

    IndexTreeEntry *openTreeLocal(const CatMeta &m)
    {
        auto it = allTrees.find(m.key);
        if (it != allTrees.end())
            return it->second;
        auto *e = new IndexTreeEntry();
        e->key = m.key;
        e->dstoreRelId = m.dstoreRelId;
        e->segment = m.segment;
        initIndexTreeEntry(e);
        allTrees[m.key] = e;
        return e;
    }

    void destroy()
    {
        for (int i = 0; i < N; ++i) {
            heaps[i] = {0, nullptr};
            trees[i] = {0, nullptr};
        }
        for (auto &kv : allTrees) {
            StorageTableInterface::DestroyBtreeSmgr(kv.second->tree.btreeSmgr);
            delete kv.second;
        }
        allTrees.clear();
        for (auto &kv : allHeaps) {
            kv.second->relData.Destroy();
            delete kv.second;
        }
        allHeaps.clear();
    }
};
static thread_local ThreadCaches *tl_cache = nullptr;

static TableHeapEntry *getTableHeap(uint32_t db, uint32_t rel, bool createIfMissing, HeapScanHandler **outScan = nullptr)
{
    uint64_t k = makeRelKey(db, rel);
    int slot = (rel ^ (rel >> 4)) & (ThreadCaches::N - 1);
    if (tl_cache && tl_cache->heaps[slot].key == k && tl_cache->heaps[slot].entry) {
        if (outScan)
            *outScan = heap::CreateHeapScanHandler(&tl_cache->heaps[slot].entry->relData);
        return tl_cache->heaps[slot].entry;
    }

    bool haveMeta = false;
    CatMeta meta{};
    pthread_rwlock_rdlock(&g_catRwLock);
    auto it = g_tableHeapMeta.find(k);
    if (it != g_tableHeapMeta.end()) {
        meta = it->second;
        haveMeta = true;
    }
    pthread_rwlock_unlock(&g_catRwLock);

    if (!haveMeta && createIfMissing) {
        std::lock_guard<std::mutex> alk(g_allocMutex);
        pthread_rwlock_rdlock(&g_catRwLock);
        auto it2 = g_tableHeapMeta.find(k);
        if (it2 != g_tableHeapMeta.end()) {
            meta = it2->second;
            haveMeta = true;
        }
        pthread_rwlock_unlock(&g_catRwLock);
        if (!haveMeta) {
            uint32_t relId = g_nextRelId++;
            PageId seg = allocateSegmentSafe(false, db, rel, relId);
            meta = {k, relId, seg, false};
            CatRecord rec{db, rel, relId, seg.m_fileId, seg.m_blockId};
            appendCatalogFile("row_heaps.cat", rec);
            pthread_rwlock_wrlock(&g_catRwLock);
            g_tableHeapMeta[k] = meta;
            pthread_rwlock_unlock(&g_catRwLock);
            haveMeta = true;
        }
    }
    if (!haveMeta)
        return nullptr;
    require(tl_cache != nullptr, "tl_cache required");
    TableHeapEntry *found = tl_cache->openHeapLocal(meta);
    tl_cache->heaps[slot] = {k, found};
    if (outScan)
        *outScan = heap::CreateHeapScanHandler(&found->relData);
    return found;
}

static IndexTreeEntry *getIndexTree(uint32_t db, uint32_t idxRel, bool createIfMissing)
{
    uint64_t k = makeRelKey(db, idxRel);
    int slot = (idxRel ^ (idxRel >> 4)) & (ThreadCaches::N - 1);
    if (tl_cache && tl_cache->trees[slot].key == k && tl_cache->trees[slot].entry)
        return tl_cache->trees[slot].entry;

    bool haveMeta = false;
    CatMeta meta{};
    pthread_rwlock_rdlock(&g_catRwLock);
    auto it = g_indexTreeMeta.find(k);
    if (it != g_indexTreeMeta.end()) {
        meta = it->second;
        haveMeta = true;
    }
    pthread_rwlock_unlock(&g_catRwLock);

    if (!haveMeta && createIfMissing) {
        std::lock_guard<std::mutex> alk(g_allocMutex);
        pthread_rwlock_rdlock(&g_catRwLock);
        auto it2 = g_indexTreeMeta.find(k);
        if (it2 != g_indexTreeMeta.end()) {
            meta = it2->second;
            haveMeta = true;
        }
        pthread_rwlock_unlock(&g_catRwLock);
        if (!haveMeta) {
            uint32_t relId = g_nextRelId++;
            PageId seg = allocateSegmentSafe(true, db, idxRel, relId);
            meta = {k, relId, seg, false};
            CatRecord rec{db, idxRel, relId, seg.m_fileId, seg.m_blockId};
            appendCatalogFile("row_trees.cat", rec);
            pthread_rwlock_wrlock(&g_catRwLock);
            g_indexTreeMeta[k] = meta;
            pthread_rwlock_unlock(&g_catRwLock);
            haveMeta = true;
        }
    }
    if (!haveMeta)
        return nullptr;
    require(tl_cache != nullptr, "tl_cache required");
    IndexTreeEntry *found = tl_cache->openTreeLocal(meta);
    tl_cache->trees[slot] = {k, found};
    return found;
}

static int applyIndexOp(uint32_t db, uint32_t idxRel, ds::RowOp op, uint64_t rawTid, int64_t key, uint32_t flags,
                        bool captureJournal)
{
    IndexTreeEntry *e = getIndexTree(db, idxRel, op == ds::INDEX_ADD);
    if (!e)
        return 0;
    Datum values[1] = {static_cast<Datum>(key)};
    bool nulls[1] = {(flags & 0x200) != 0};
    auto base = e->buildInfo.baseInfo;
    base.isUnique = (flags & 0x100) != 0;
    ItemPointerData tid(rawTid);
    ScanKeyData cmp[1] = {e->cmpKey};
    cmp[0].skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
    BtreeInsertAndDeleteCommonData common{&e->tree, &base, cmp, values, nulls, &tid, tx::GetCurCid()};
    if (op == ds::INDEX_ADD) {
        bool unique = true;
        auto res = IndexInterface::Insert(common, false, true, &unique);
        if (!unique)
            return ds::ROW_ERR_UNIQUE;
        CHECK_DS(res);
    } else {
        CHECK_DS(IndexInterface::Delete(common));
    }
    if (captureJournal) {
        ds::RowCommand jc{rawTid, op, db, idxRel, 0, sizeof(key), flags};
        journal->capture(jc, rawTid, reinterpret_cast<const char *>(&key), sizeof(key));
    }
    return 0;
}

#ifdef OG_DSTORE_INPROC
struct FastBtreeInsert : public BtreeInsert {
    FastBtreeInsert(StorageRelation indexRel, IndexInfo *indexInfo, ScanKey scanKey)
        : BtreeInsert(indexRel, indexInfo, scanKey, false)
    {}
    void resetForNext(bool isUnique) noexcept
    {
        m_indexInfo->isUnique = isUnique;
        Init();
        m_retryCount = 0;
        m_needRetrySearchBtree = false;
        m_splitBuf = INVALID_BUFFER_DESC;
        m_newRightBuf = INVALID_BUFFER_DESC;
        m_oldRightBuf = INVALID_BUFFER_DESC;
        m_needTruncateHikey = false;
        m_scanKeyValues.scankeys[0].skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
    }
};

struct FastBtreeDelete : public BtreeDelete {
    FastBtreeDelete(StorageRelation indexRel, IndexInfo *indexInfo, ScanKey scanKey)
        : BtreeDelete(indexRel, indexInfo, scanKey)
    {}
    void resetForNext() noexcept
    {
        m_searchingTarget = nullptr;
        m_delTuple = nullptr;
        m_pagePayload = BtreePagePayload();
        m_delOffset = INVALID_ITEM_OFFSET_NUMBER;
        m_needRetry = false;
        m_retryCount = 0;
        m_needRetrySearchBtree = false;
        m_splitBuf = INVALID_BUFFER_DESC;
        m_newRightBuf = INVALID_BUFFER_DESC;
        m_oldRightBuf = INVALID_BUFFER_DESC;
        m_needTruncateHikey = false;
        m_scanKeyValues.scankeys[0].skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
    }
};
#endif

// Within-transaction reusable scan handlers (destroyed before CommitTrxCommand / cid change)
struct TxScanCache {
    struct IdxSlot {
        uint64_t idxKey = 0;
        uint32_t nkeys = 0;
        IndexScanHandler *scan = nullptr;
        uint64_t snapGen = 0;
        CommitSeqNo snapCsn = 0;
        CommandId snapCid = 0;
        bool isUnique = false;
    };
    struct HeapSlot {
        uint64_t heapKey = 0;
        HeapScanHandler *scan = nullptr;
        uint64_t snapGen = 0;
        CommitSeqNo snapCsn = 0;
        CommandId snapCid = 0;
        bool begun = false;
#ifdef OG_DSTORE_INPROC
        alignas(HeapScanHandler) unsigned char storage[sizeof(HeapScanHandler)];
#endif
    };
#ifdef OG_DSTORE_INPROC
    struct UpdSlot {
        uint64_t heapKey = 0;
        HeapUpdateHandler *handler = nullptr;
        alignas(HeapUpdateHandler) unsigned char storage[sizeof(HeapUpdateHandler)];
    };
    struct BtrInsSlot {
        uint64_t idxKey = 0;
        IndexInfo info{};
        FastBtreeInsert *handler = nullptr;
        alignas(FastBtreeInsert) unsigned char storage[sizeof(FastBtreeInsert)];
    };
    struct BtrDelSlot {
        uint64_t idxKey = 0;
        IndexInfo info{};
        FastBtreeDelete *handler = nullptr;
        alignas(FastBtreeDelete) unsigned char storage[sizeof(FastBtreeDelete)];
    };
#endif
    static constexpr int N = 4;
    IdxSlot idxs[N]{};
    HeapSlot heaps[N]{};
#ifdef OG_DSTORE_INPROC
    UpdSlot upds[N]{};
    BtrInsSlot btrIns[N]{};
    BtrDelSlot btrDel[N]{};
#endif
    HeapInsertHandler *insertHandler = nullptr;
#ifdef OG_DSTORE_INPROC
    alignas(HeapInsertHandler) unsigned char insStorage[sizeof(HeapInsertHandler)];
#endif
    uint64_t curSnapGen = 1;

    HeapInsertHandler *getInsertHandler()
    {
        if (!insertHandler)
            insertHandler = heap::CreateHeapInsertHandler(false);
        return insertHandler;
    }

#ifdef OG_DSTORE_INPROC
    // Persistent session-level insert/update/delete handlers: placement-new in session memory
    // (never allocated in TopTransactionMemoryContext, so 100% safe across commits!)
    HeapInsertHandler *getPersistInsertHandler()
    {
        if (!insertHandler) {
            insertHandler = new (static_cast<void *>(insStorage), __FILE__, __LINE__, std::nothrow)
                HeapInsertHandler(g_storageInstance, thrd, nullptr, false, false);
        }
        return insertHandler;
    }

    HeapUpdateHandler *getUpdateHandler(TableHeapEntry *he)
    {
        for (int i = 0; i < N; ++i) {
            if (upds[i].handler && upds[i].heapKey == he->key)
                return upds[i].handler;
        }
        int slot = static_cast<int>(he->key & (N - 1));
        if (upds[slot].handler) {
            upds[slot].handler->~HeapUpdateHandler();
            upds[slot].handler = nullptr;
        }
        auto *uh = new (static_cast<void *>(upds[slot].storage), __FILE__, __LINE__, std::nothrow)
            HeapUpdateHandler(g_storageInstance, thrd, &he->relData, false);
        upds[slot].heapKey = he->key;
        upds[slot].handler = uh;
        return uh;
    }

    inline bool hasOpenHeapScan() const
    {
        for (int i = 0; i < N; ++i) {
            if (heaps[i].scan && heaps[i].begun)
                return true;
        }
        return false;
    }

    void releaseForTxEnd()
    {
        for (int i = 0; i < N; ++i) {
            if (heaps[i].scan && heaps[i].begun) {
                heap::EndScan(heaps[i].scan);
                heaps[i].begun = false;
            }
        }
        ++curSnapGen;
    }

    void destroyPersistHandlers()
    {
        AutoMemCxtSwitch smgrScope(thrd->GetSessionMemoryCtx());
        for (int i = 0; i < N; ++i) {
            if (idxs[i].scan) {
                (void)IndexInterface::ScanEnd(idxs[i].scan);
                idxs[i].scan = nullptr;
                idxs[i].idxKey = 0;
            }
            if (heaps[i].scan) {
                if (heaps[i].begun) {
                    heap::EndScan(heaps[i].scan);
                    heaps[i].begun = false;
                }
                heaps[i].scan->~HeapScanHandler();
                heaps[i].scan = nullptr;
                heaps[i].heapKey = 0;
            }
        }
        if (insertHandler) {
            insertHandler->~HeapInsertHandler();
            insertHandler = nullptr;
        }
        for (int i = 0; i < N; ++i) {
            if (upds[i].handler) {
                upds[i].handler->~HeapUpdateHandler();
                upds[i].handler = nullptr;
                upds[i].heapKey = 0;
            }
            if (btrIns[i].handler) {
                btrIns[i].handler->~FastBtreeInsert();
                btrIns[i].handler = nullptr;
                btrIns[i].idxKey = 0;
            }
            if (btrDel[i].handler) {
                btrDel[i].handler->~FastBtreeDelete();
                btrDel[i].handler = nullptr;
                btrDel[i].idxKey = 0;
            }
        }
    }

    FastBtreeInsert *getBtreeInsert(IndexTreeEntry *e, bool isUnique)
    {
        for (int i = 0; i < N; ++i) {
            if (btrIns[i].handler && btrIns[i].idxKey == e->key) {
                btrIns[i].handler->resetForNext(isUnique);
                return btrIns[i].handler;
            }
        }
        int slot = static_cast<int>(e->key & (N - 1));
        if (btrIns[slot].handler) {
            btrIns[slot].handler->~FastBtreeInsert();
            btrIns[slot].handler = nullptr;
        }
        AutoMemCxtSwitch smgrScope(thrd->GetSessionMemoryCtx());
        btrIns[slot].info = e->buildInfo.baseInfo;
        btrIns[slot].info.isUnique = isUnique;
        ScanKeyData cmp[1] = {e->cmpKey};
        cmp[0].skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
        auto *bi = new (static_cast<void *>(btrIns[slot].storage), __FILE__, __LINE__, std::nothrow)
            FastBtreeInsert(&e->tree, &btrIns[slot].info, cmp);
        require(bi != nullptr, "cached btree insert create");
        btrIns[slot].idxKey = e->key;
        btrIns[slot].handler = bi;
        return bi;
    }

    void execBtreeDeleteFast(IndexTreeEntry *e, int64_t key, bool isNull, uint64_t rawTid, CommandId curCid)
    {
        FastBtreeDelete *bd = nullptr;
        for (int i = 0; i < N; ++i) {
            if (btrDel[i].handler && btrDel[i].idxKey == e->key) {
                bd = btrDel[i].handler;
                bd->resetForNext();
                break;
            }
        }
        if (!bd) {
            int slot = static_cast<int>(e->key & (N - 1));
            if (btrDel[slot].handler) {
                btrDel[slot].handler->~FastBtreeDelete();
                btrDel[slot].handler = nullptr;
            }
            AutoMemCxtSwitch smgrScope(thrd->GetSessionMemoryCtx());
            btrDel[slot].info = e->buildInfo.baseInfo;
            ScanKeyData cmp[1] = {e->cmpKey};
            cmp[0].skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
            bd = new (static_cast<void *>(btrDel[slot].storage), __FILE__, __LINE__, std::nothrow)
                FastBtreeDelete(&e->tree, &btrDel[slot].info, cmp);
            require(bd != nullptr, "cached btree delete create");
            btrDel[slot].idxKey = e->key;
            btrDel[slot].handler = bd;
        }
        Datum values[1] = {static_cast<Datum>(key)};
        bool nulls[1] = {isNull};
        ItemPointerData tid(rawTid);
        RetStatus res = bd->DeleteTuple(values, nulls, &tid, curCid);
        CHECK_DS(res);
    }
#endif

    void bumpSnapshot()
    {
        ++curSnapGen;
    }

    IndexScanHandler *getIdx(IndexTreeEntry *te, uint32_t nkeys, Snapshot snap)
    {
        bool wantUniq = te->buildInfo.baseInfo.isUnique;
        CommitSeqNo wantCsn = snap->GetCsn();
        CommandId wantCid = snap->GetCid();
        for (int i = 0; i < N; ++i) {
            if (idxs[i].scan && idxs[i].idxKey == te->key && idxs[i].nkeys == nkeys && idxs[i].isUnique == wantUniq) {
                if (idxs[i].snapGen != curSnapGen || idxs[i].snapCsn != wantCsn || idxs[i].snapCid != wantCid) {
                    IndexInterface::IndexScanSetSnapshot(idxs[i].scan, snap);
                    idxs[i].snapGen = curSnapGen;
                    idxs[i].snapCsn = wantCsn;
                    idxs[i].snapCid = wantCid;
                }
                return idxs[i].scan;
            }
        }
        int slot = static_cast<int>((te->key ^ nkeys) & (N - 1));
#ifdef OG_DSTORE_INPROC
        AutoMemCxtSwitch smgrScope(thrd->GetSessionMemoryCtx());
        if (idxs[slot].scan) {
            (void)IndexInterface::ScanEnd(idxs[slot].scan);
            idxs[slot].scan = nullptr;
        }
        IndexScanHandler *sc = IndexScanHandler::Create(&te->tree, &te->buildInfo.baseInfo,
                                                        static_cast<int>(nkeys), 0, false, false);
        require(sc != nullptr, "cached index scan create");
        sc->SetStorageRelOid(te->dstoreRelId);
        CHECK_DS(sc->BeginScan());
#else
        if (idxs[slot].scan) {
            (void)IndexInterface::ScanEnd(idxs[slot].scan);
            idxs[slot].scan = nullptr;
        }
        IndexScanHandler *sc = IndexInterface::ScanBegin(&te->tree, &te->buildInfo.baseInfo, static_cast<int>(nkeys), 0);
        require(sc != nullptr, "cached index scan begin");
#endif
        IndexInterface::IndexScanSetSnapshot(sc, snap);
        idxs[slot] = {te->key, nkeys, sc, curSnapGen, wantCsn, wantCid, wantUniq};
        return sc;
    }

    HeapScanHandler *getHeap(TableHeapEntry *he, Snapshot snap)
    {
        CommitSeqNo wantCsn = snap->GetCsn();
        CommandId wantCid = snap->GetCid();
        for (int i = 0; i < N; ++i) {
            if (heaps[i].scan && heaps[i].heapKey == he->key) {
                if (!heaps[i].begun || heaps[i].snapGen != curSnapGen ||
                    heaps[i].snapCsn != wantCsn || heaps[i].snapCid != wantCid) {
                    if (heaps[i].begun)
                        heap::EndScan(heaps[i].scan);
                    CHECK_DS(heap::BeginScan(heaps[i].scan, snap));
                    heaps[i].begun = true;
                    heaps[i].snapGen = curSnapGen;
                    heaps[i].snapCsn = wantCsn;
                    heaps[i].snapCid = wantCid;
                }
                return heaps[i].scan;
            }
        }
        int slot = static_cast<int>(he->key & (N - 1));
#ifdef OG_DSTORE_INPROC
        if (heaps[slot].scan) {
            if (heaps[slot].begun) {
                heap::EndScan(heaps[slot].scan);
                heaps[slot].begun = false;
            }
            heaps[slot].scan->~HeapScanHandler();
            heaps[slot].scan = nullptr;
        }
        AutoMemCxtSwitch smgrScope(thrd->GetSessionMemoryCtx());
        auto *sc = new (static_cast<void *>(heaps[slot].storage), __FILE__, __LINE__, std::nothrow)
            HeapScanHandler(g_storageInstance, thrd, &he->relData, false, false);
        require(sc != nullptr, "cached heap scan placement-new");
        CHECK_DS(heap::BeginScan(sc, snap));
        heaps[slot].heapKey = he->key;
        heaps[slot].scan = sc;
        heaps[slot].snapGen = curSnapGen;
        heaps[slot].snapCsn = wantCsn;
        heaps[slot].snapCid = wantCid;
        heaps[slot].begun = true;
        return sc;
#else
        if (heaps[slot].scan) {
            if (heaps[slot].begun)
                heap::EndScan(heaps[slot].scan);
            heap::DestroyHeapScanHandler(heaps[slot].scan);
            heaps[slot].scan = nullptr;
            heaps[slot].begun = false;
        }
        HeapScanHandler *sc = heap::CreateHeapScanHandler(&he->relData);
        require(sc != nullptr, "cached heap scan create");
        CHECK_DS(heap::BeginScan(sc, snap));
        heaps[slot] = {he->key, sc, curSnapGen, wantCsn, wantCid, true};
        return sc;
#endif
    }

    void destroy()
    {
#ifdef OG_DSTORE_INPROC
        releaseForTxEnd();
#else
        if (insertHandler) {
            heap::DestroyHeapInsertHandler(insertHandler);
            insertHandler = nullptr;
        }
        for (int i = 0; i < N; ++i) {
            if (idxs[i].scan) {
                (void)IndexInterface::ScanEnd(idxs[i].scan);
                idxs[i].scan = nullptr;
                idxs[i].idxKey = 0;
            }
            if (heaps[i].scan) {
                if (heaps[i].begun) {
                    heap::EndScan(heaps[i].scan);
                    heaps[i].begun = false;
                }
                heaps[i].scan->~HeapScanHandler();
                heaps[i].scan = nullptr;
                heaps[i].heapKey = 0;
            }
        }
#endif
    }
};

// Active streaming index-lookup state per worker thread
struct ActiveIdxScan {
    uint64_t scanId = 0;
    IndexScanHandler *idxScan = nullptr;
    HeapScanHandler *heapScan = nullptr;
    bool idxScanOwned = false;
    bool heapScanOwned = false;
    bool heapScanBegun = false;
    ScanDirection dir = ScanDirection::FORWARD_SCAN_DIRECTION;
    ScanKeyData keys[4]{};
    std::vector<uint8_t> overflow;
    inline bool isOpen() const { return idxScan != nullptr || heapScan != nullptr || !overflow.empty(); }
    void close()
    {
        scanId = 0;
        overflow.clear();
        if (heapScanOwned && heapScanBegun && heapScan) {
            heap::EndScan(heapScan);
        }
        heapScanBegun = false;
        if (heapScanOwned && heapScan) {
            heap::DestroyHeapScanHandler(heapScan);
        }
        heapScan = nullptr;
        heapScanOwned = false;
        if (idxScanOwned && idxScan) {
            (void)IndexInterface::ScanEnd(idxScan);
        }
        idxScan = nullptr;
        idxScanOwned = false;
    }
};

static inline uint32_t align8(uint32_t n) { return (n + 7u) & ~7u; }

static inline bool extractCol1Fast(HeapTuple *tuple, const char *&outRaw, uint32_t &outLen)
{
#ifdef OG_DSTORE_INPROC
    HeapDiskTuple *dt = tuple->m_diskTuple;
    if (__builtin_expect(dt != nullptr &&
                         !dt->HasNull() && !dt->HasOid() && !dt->IsLinked() &&
                         dt->m_info.val.m_hasVarwidth &&
                         !dt->m_info.val.m_hasExternal &&
                         !dt->m_info.val.m_HasInlineLobValue &&
                         !dt->m_info.val.m_hasLobOffsetDir, 1)) {
        // Fast path: 1-col NOT NULL inline varwidth bytea directly at aligned values offset
        void *val = static_cast<void *>(dt->GetValues());
        outRaw = static_cast<const char *>(VarDataAny(val));
        outLen = static_cast<uint32_t>(DSTORE_VARSIZE_ANY_EXHDR(val));
        return true;
    }
#endif
    bool absent = false;
    void *val = reinterpret_cast<void *>(TupleInterface::GetHeapAttr(tuple, 1, relation.attr, &absent));
    if (absent || !val)
        return false;
    outRaw = static_cast<const char *>(VarDataAny(val));
    outLen = static_cast<uint32_t>(DSTORE_VARSIZE_ANY_EXHDR(val));
    return true;
}

static bool packHeapTupleIntoBuf(HeapTuple *tuple, uint8_t *buf, uint32_t cap, uint32_t &pos,
                                 std::vector<uint8_t> *overflow = nullptr)
{
    if (!tuple)
        return true;
    const char *raw = nullptr;
    uint32_t len = 0;
    if (!extractCol1Fast(tuple, raw, len))
        return true;
    uint32_t need = sizeof(ds::PackedRowHdr) + align8(len);
    if (pos + need > cap) {
        if (overflow) {
            overflow->resize(need);
            ds::PackedRowHdr hdr{TupleInterface::GetCtid(tuple).m_placeHolder, len, 0};
            memcpy(overflow->data(), &hdr, sizeof(hdr));
            memcpy(overflow->data() + sizeof(hdr), raw, len);
        }
        return false; // chunk full
    }
    ds::PackedRowHdr hdr{TupleInterface::GetCtid(tuple).m_placeHolder, len, 0};
    memcpy(buf + pos, &hdr, sizeof(hdr));
    memcpy(buf + pos + sizeof(hdr), raw, len);
    pos += need;
    return true;
}

struct RowIOBuf {
    const uint8_t *req_data;
    uint32_t req_len;
    uint8_t *resp_data;
    uint32_t resp_cap;
    uint32_t resp_len;
    uint32_t resp_more;
    ds::RowReply reply;
};

static void runIndexLookupRowsIO(RowIOBuf &io, ActiveIdxScan &active, TxScanCache &txCache,
                                 const ds::RowCommand &q, bool allowCache,
                                 DstoreMemoryContext scratchCtx = nullptr)
{
    uint64_t savedScanId = active.scanId;
    active.close();
    active.scanId = savedScanId;
    require(io.req_len >= sizeof(ds::LookupRowsHdr), "lookup hdr");
    ds::LookupRowsHdr hdr;
    memcpy(&hdr, io.req_data, sizeof(hdr));
    require(hdr.nkeys <= 4, "lookup nkeys");

    IndexTreeEntry *te = getIndexTree(q.db, q.rel, false);
    TableHeapEntry *he = getTableHeap(q.db, hdr.heap_rel, false, nullptr);
    if (!te || !he) {
        io.resp_len = 0;
        io.resp_more = 0;
        io.reply = {0, 0, 0};
        return;
    }
    if ((q.param & ds::FLAG_UNIQUE_IDX) != 0)
        te->buildInfo.baseInfo.isUnique = true;

    for (uint32_t i = 0; i < hdr.nkeys; ++i) {
        active.keys[i].skFlags = (hdr.keys[i].flags & 0x200) ? (SCAN_KEY_ISNULL | SCAN_KEY_SEARCHNULL) : 0;
        active.keys[i].skAttno = 1;
        active.keys[i].skStrategy = static_cast<uint16_t>(hdr.keys[i].strategy);
        active.keys[i].skArgument = static_cast<Datum>(hdr.keys[i].value);
        initTreeFunc(active.keys[i], active.keys[i].skStrategy);
        if (scratchCtx)
            active.keys[i].skFunc.fnMcxt = scratchCtx;
    }

    auto snap = thrd->GetActiveTransaction()->GetSnapshot();
    if (allowCache) {
        active.idxScan = txCache.getIdx(te, hdr.nkeys, snap);
        active.idxScanOwned = false;
        active.heapScan = txCache.getHeap(he, snap);
        active.heapScanOwned = false;
        active.heapScanBegun = true;
    } else {
        active.idxScan = IndexInterface::ScanBegin(&te->tree, &te->buildInfo.baseInfo, static_cast<int>(hdr.nkeys), 0);
        require(active.idxScan != nullptr, "index scan begin");
        active.idxScanOwned = true;
        IndexInterface::IndexScanSetSnapshot(active.idxScan, snap);
        active.heapScan = heap::CreateHeapScanHandler(&he->relData);
        require(active.heapScan != nullptr, "heap scan create");
        active.heapScanOwned = true;
        CHECK_DS(heap::BeginScan(active.heapScan, snap));
        active.heapScanBegun = true;
    }
    CHECK_DS(IndexInterface::ScanRescan(active.idxScan, hdr.nkeys ? active.keys : nullptr));
    active.dir = hdr.backward ? ScanDirection::BACKWARD_SCAN_DIRECTION : ScanDirection::FORWARD_SCAN_DIRECTION;

    uint32_t pos = 0;
    uint32_t maxChunk = io.resp_cap;
    uint32_t rowCount = 0;
    bool more = false;
    for (;;) {
        bool found = false, recheck = false;
        CHECK_DS(IndexInterface::ScanNext(active.idxScan, active.dir, &found, &recheck));
        if (!found)
            break;
        ItemPointerData tid = *IndexInterface::GetResultHeapCtid(active.idxScan);
        HeapTuple *tup = heap::FetchTuple(active.heapScan, tid);
        if (!tup)
            continue;
        if (!packHeapTupleIntoBuf(tup, io.resp_data, maxChunk, pos, &active.overflow)) {
            more = true;
            break;
        }
        ++rowCount;
        if (scratchCtx && (rowCount & 63u) == 0u)
            DstoreMemoryContextReset(scratchCtx);
        if (hdr.max_rows > 0 && rowCount >= hdr.max_rows) {
            more = true;
            break;
        }
        if (maxChunk > 32768u && pos >= maxChunk - 16384u) {
            more = true;
            break;
        }
    }
    if (!more)
        active.close();
    io.resp_len = pos;
    io.resp_more = more ? 1u : 0u;
    io.reply = {0, pos, 0};
}

static void runIndexLookupMoreIO(RowIOBuf &io, ActiveIdxScan &active,
                                 DstoreMemoryContext scratchCtx = nullptr)
{
    if (!active.idxScan && active.overflow.empty()) {
        io.resp_len = 0;
        io.resp_more = 0;
        io.reply = {0, 0, 0};
        return;
    }
    uint32_t pos = 0;
    uint32_t maxChunk = io.resp_cap;
    if (!active.overflow.empty()) {
        require(active.overflow.size() <= maxChunk, "overflow exceeds resp buffer");
        memcpy(io.resp_data, active.overflow.data(), active.overflow.size());
        pos = static_cast<uint32_t>(active.overflow.size());
        active.overflow.clear();
    }
    bool more = false;
    uint32_t rowCount = 0;
    while (active.idxScan) {
        bool found = false, recheck = false;
        CHECK_DS(IndexInterface::ScanNext(active.idxScan, active.dir, &found, &recheck));
        if (!found)
            break;
        ItemPointerData tid = *IndexInterface::GetResultHeapCtid(active.idxScan);
        HeapTuple *tup = heap::FetchTuple(active.heapScan, tid);
        if (!tup)
            continue;
        if (!packHeapTupleIntoBuf(tup, io.resp_data, maxChunk, pos, &active.overflow)) {
            more = true;
            break;
        }
        ++rowCount;
        if (scratchCtx && (rowCount & 63u) == 0u)
            DstoreMemoryContextReset(scratchCtx);
        if (maxChunk > 32768u && pos >= maxChunk - 16384u) {
            more = true;
            break;
        }
    }
    if (!more)
        active.close();
    io.resp_len = pos;
    io.resp_more = more ? 1u : 0u;
    io.reply = {0, pos, 0};
}

static void runIndexAddBatchIO(RowIOBuf &io, const ds::RowCommand &q)
{
    uint32_t n = io.req_len / sizeof(ds::BatchIndexEntry);
    if (n == 0) {
        io.resp_len = 0;
        io.reply = {0, 0, 0};
        return;
    }
    const auto *entries = reinterpret_cast<const ds::BatchIndexEntry *>(io.req_data);
    // Copy & sort by key in RAM so B-tree inserts hit sequential rightmost leaf pages!
    std::vector<ds::BatchIndexEntry> sorted(entries, entries + n);
    std::sort(sorted.begin(), sorted.end(), [](const ds::BatchIndexEntry &a, const ds::BatchIndexEntry &b) {
        bool an = (a.flags & 0x200) != 0;
        bool bn = (b.flags & 0x200) != 0;
        if (an != bn) return !an;
        if (a.key != b.key) return a.key < b.key;
        return a.tid < b.tid;
    });

    IndexTreeEntry *e = getIndexTree(q.db, q.rel, true);
    auto base = e->buildInfo.baseInfo;
    base.isUnique = (sorted[0].flags & 0x100) != 0;
    ScanKeyData cmp[1] = {e->cmpKey};
    cmp[0].skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
    CommandId curCid = tx::GetCurCid();

    for (const auto &ent : sorted) {
        Datum values[1] = {static_cast<Datum>(ent.key)};
        bool nulls[1] = {(ent.flags & 0x200) != 0};
        ItemPointerData tid(ent.tid);
        BtreeInsertAndDeleteCommonData common{&e->tree, &base, cmp, values, nulls, &tid, curCid};
        bool unique = true;
        auto res = IndexInterface::Insert(common, false, true, &unique);
        if (!unique) {
            io.resp_len = 0;
            io.reply = {0, 0, ds::ROW_ERR_UNIQUE};
            return;
        }
        CHECK_DS(res);
        {
            ds::RowCommand jc{ent.tid, ds::INDEX_ADD, q.db, q.rel, 0, sizeof(ent.key), ent.flags};
            journal->capture(jc, ent.tid, reinterpret_cast<const char *>(&ent.key), sizeof(ent.key));
        }
    }
    io.resp_len = 0;
    io.reply = {0, 0, 0};
}

// Native bottom-up DStore BtreeBuild directly scanning the dedicated table heap.
// Avoids sending 50k rows over SHM and avoids 50k individual B-tree inserts/WAL records!
static int execIndexBuildFast(uint32_t db, uint32_t idxRel, const ds::IndexBuildFastHdr &hdr,
                              bool captureJournal, uint64_t &outTuples)
{
    outTuples = 0;
    TableHeapEntry *he = getTableHeap(db, hdr.heap_rel, false);
    if (!he) {
        // Empty table (e.g. CREATE TABLE ... PRIMARY KEY): defer segment creation so
        // subsequent bulk-load FLAG_DEFER_IDX -> INDEX_BUILD_FAST sees a clean !haveMeta!
        return 0;
    }
    if (hdr.attcacheoff < 0)
        return 2; // ask client to fall back to INDEX_ADD_BATCH

    // Always allocate a brand-new uninitialized INDEX_SEGMENT_TYPE for native bottom-up BtreeBuild.
    // Publish into g_indexTreeMeta + row_trees.cat ONLY after build succeeds so fallback stays spotless!
    uint64_t k = makeRelKey(db, idxRel);
    CatMeta meta{};
    IndexTreeEntry *e = nullptr;
    {
        std::lock_guard<std::mutex> alk(g_allocMutex);
        uint32_t relId = g_nextRelId++;
        PageId seg = allocateSegmentSafe(true, db, idxRel, relId, true);
        meta = {k, relId, seg, true};
        e = new IndexTreeEntry();
        e->key = k;
        e->dstoreRelId = relId;
        e->segment = seg;
        initIndexTreeEntry(e);
    }

    std::atomic<bool> needFallback{false};
    IndexBuildInfo binfo = e->buildInfo;
    binfo.indexAttrOffset[0] = 0; // Use exprCallback values[0]/isNulls[0] directly!
    binfo.baseInfo.isUnique = (hdr.is_unique != 0);
    StorageRelation heaps[] = {&he->relData};
    binfo.heapRels = heaps;
    binfo.heapRelNum = 1;
    binfo.heapAttributes = &he->desc;
    binfo.heapTuples = 0;
    binfo.indexTuples = 0;
    binfo.duplicateTuple = nullptr;
    binfo.baseInfo.exprCallback = [&](FunctionCallInfo fc) -> Datum {
        auto *tup = reinterpret_cast<HeapTuple *>(fc->prealloc_arg[0]);
        auto *vals = reinterpret_cast<Datum *>(fc->prealloc_arg[1]);
        auto *nulls = reinterpret_cast<bool *>(fc->prealloc_arg[2]);
        const char *rawPtr = nullptr;
        uint32_t len = 0;
        if (!extractCol1Fast(tup, rawPtr, len)) {
            nulls[0] = true;
            vals[0] = 0;
            return static_cast<Datum>(DSTORE_SUCC);
        }
        const uint8_t *raw = reinterpret_cast<const uint8_t *>(rawPtr);
        uint16_t infomask = 0;
        memcpy(&infomask, raw + hdr.off_infomask, sizeof(infomask));
        uint8_t hoff = raw[hdr.off_hoff];
        int attIdx = hdr.attno - 1;
        if (infomask & 0x0001u) { // HEAP_HASNULL
            const uint8_t *bits = raw + hdr.off_bits;
            for (int c = 0; c < attIdx; ++c) {
                if ((bits[c >> 3] & (1u << (c & 7))) == 0) {
                    needFallback.store(true, std::memory_order_relaxed);
                    return static_cast<Datum>(DSTORE_FAIL);
                }
            }
            if ((bits[attIdx >> 3] & (1u << (attIdx & 7))) == 0) {
                nulls[0] = true;
                vals[0] = 0;
                return static_cast<Datum>(DSTORE_SUCC);
            }
        }
        uint32_t pos = static_cast<uint32_t>(hoff) + static_cast<uint32_t>(hdr.attcacheoff);
        int64_t key = 0;
        if (hdr.atttypid == 20u) { // INT8OID
            if (pos + 8 > len) { needFallback.store(true, std::memory_order_relaxed); return static_cast<Datum>(DSTORE_FAIL); }
            memcpy(&key, raw + pos, 8);
        } else if (hdr.atttypid == 23u) { // INT4OID
            if (pos + 4 > len) { needFallback.store(true, std::memory_order_relaxed); return static_cast<Datum>(DSTORE_FAIL); }
            int32_t v32 = 0;
            memcpy(&v32, raw + pos, 4);
            key = v32;
        } else if (hdr.atttypid == 21u) { // INT2OID
            if (pos + 2 > len) { needFallback.store(true, std::memory_order_relaxed); return static_cast<Datum>(DSTORE_FAIL); }
            int16_t v16 = 0;
            memcpy(&v16, raw + pos, 2);
            key = v16;
        } else {
            needFallback.store(true, std::memory_order_relaxed);
            return static_cast<Datum>(DSTORE_FAIL);
        }
        nulls[0] = false;
        vals[0] = static_cast<Datum>(key);
        return static_cast<Datum>(DSTORE_SUCC);
    };

    ScanKeyData cmp = e->cmpKey;
    cmp.skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
#ifdef OG_DSTORE_INPROC
    static const int kBuildWorkers = []() {
        const char *env = getenv("OG_DSTORE_BUILD_WORKERS");
        return env ? atoi(env) : 4;
    }();
    RetStatus res = (kBuildWorkers >= 2)
                        ? IndexInterface::BuildParallel(&e->tree, &cmp, &binfo, kBuildWorkers)
                        : IndexInterface::Build(&e->tree, &cmp, &binfo);
#else
    RetStatus res = IndexInterface::Build(&e->tree, &cmp, &binfo);
#endif
    if (needFallback.load(std::memory_order_relaxed) || binfo.duplicateTuple != nullptr || res != DSTORE_SUCC) {
        StorageTableInterface::DestroyBtreeSmgr(e->tree.btreeSmgr);
        delete e;
        if (needFallback.load(std::memory_order_relaxed))
            return 2;
        return 1;
    }
    {
        std::lock_guard<std::mutex> alk(g_allocMutex);
        CatRecord rec{db, idxRel, meta.dstoreRelId, meta.segment.m_fileId, meta.segment.m_blockId};
        appendCatalogFile("row_trees.cat", rec);
        pthread_rwlock_wrlock(&g_catRwLock);
        g_indexTreeMeta[k] = meta;
        auto hit = g_tableHeapMeta.find(he->key);
        if (hit != g_tableHeapMeta.end())
            hit->second.hasCommittedData = true;
        pthread_rwlock_unlock(&g_catRwLock);
        he->isFreshEmpty = false;
        auto oldIt = tl_cache->allTrees.find(k);
        if (oldIt != tl_cache->allTrees.end() && oldIt->second != nullptr) {
            StorageTableInterface::DestroyBtreeSmgr(oldIt->second->tree.btreeSmgr);
            delete oldIt->second;
        }
        tl_cache->allTrees[k] = e;
        int slot = (idxRel ^ (idxRel >> 4)) & (ThreadCaches::N - 1);
        tl_cache->trees[slot] = {k, e};
    }
    outTuples = binfo.indexTuples;
    if (captureJournal) {
        ds::RowCommand jc{0, ds::INDEX_BUILD_FAST, db, idxRel, 0, sizeof(hdr), 0};
        journal->capture(jc, outTuples, reinterpret_cast<const char *>(&hdr), sizeof(hdr));
    }
    return 0;
}

static void runIndexBuildFastIO(RowIOBuf &io, const ds::RowCommand &q)
{
    require(io.req_len == sizeof(ds::IndexBuildFastHdr), "index build fast hdr");
    ds::IndexBuildFastHdr hdr;
    memcpy(&hdr, io.req_data, sizeof(hdr));
    uint64_t tuples = 0;
    int rc = execIndexBuildFast(q.db, q.rel, hdr, true, tuples);
    io.resp_len = 0;
    io.resp_more = 0;
    io.reply = {tuples, 0, rc};
}

#ifndef OG_DSTORE_INPROC
static void runIndexLookupRows(ds::ShmChannel *shm, ActiveIdxScan &active, TxScanCache &txCache,
                               const ds::RowCommand &q, bool allowCache)
{
    RowIOBuf io{shm->data, shm->req_len, shm->data, ds::SHM_DATA_BYTES, 0, 0, {0, 0, 0}};
    runIndexLookupRowsIO(io, active, txCache, q, allowCache);
    shm->resp_len = io.resp_len;
    shm->resp_more = io.resp_more;
    shm->reply = io.reply;
}

static void runIndexLookupMore(ds::ShmChannel *shm, ActiveIdxScan &active)
{
    RowIOBuf io{shm->data, shm->req_len, shm->data, ds::SHM_DATA_BYTES, 0, 0, {0, 0, 0}};
    runIndexLookupMoreIO(io, active);
    shm->resp_len = io.resp_len;
    shm->resp_more = io.resp_more;
    shm->reply = io.reply;
}

static void runIndexAddBatch(ds::ShmChannel *shm, const ds::RowCommand &q)
{
    RowIOBuf io{shm->data, shm->req_len, shm->data, ds::SHM_DATA_BYTES, 0, 0, {0, 0, 0}};
    runIndexAddBatchIO(io, q);
    shm->resp_len = io.resp_len;
    shm->reply = io.reply;
}

static void runIndexBuildFast(ds::ShmChannel *shm, const ds::RowCommand &q)
{
    RowIOBuf io{shm->data, shm->req_len, shm->data, ds::SHM_DATA_BYTES, 0, 0, {0, 0, 0}};
    runIndexBuildFastIO(io, q);
    shm->resp_len = io.resp_len;
    shm->reply = io.reply;
}
#endif
