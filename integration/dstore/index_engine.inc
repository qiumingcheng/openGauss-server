// One physical DStore B-tree. Prefix each signed integer key with its
// database and the index generation, allowing DDL to retire an entire range.
static StorageRelationData tree{};
static IndexBuildInfo treeBuild{};
static ScanKeyData treeKeys[2]{};
static void treeFunc(ScanKeyData &k, uint16 strategy)
{
    auto cache = g_storageInstance->GetCacheHashMgr()->GetFuncCacheFromArgType(INT8OID, INT8OID, strategy);
    k.skFunc.fnAddr = cache.fnAddr;
    k.skFunc.fnOid = cache.fnOid;
    k.skFunc.fnNargs = 2;
    k.skFunc.fnStrict = true;
    k.skFunc.fnMcxt = thrd->GetTransactionMemoryContext();
    k.skCollation = DEFAULT_COLLATION_OID;
}

static void openTree()
{
    auto space = static_cast<TablespaceId>(TBS_ID::DEFAULT_TABLE_SPACE_ID);
    PageId segment;
    int fd = open("btree", O_RDONLY);
    bool fresh = fd < 0 && errno == ENOENT;
    if (fresh) {
        begin();
        segment = TableSpace_Interface::AllocSegment(g_defaultPdbId, space, SegmentType::INDEX_SEGMENT_TYPE);
        require(segment.m_fileId != INVALID_VFS_FILE_ID, "allocate B-tree");
        CHECK_DS(tx::CommitTrxCommand());
    } else {
        require(fd >= 0 && read(fd, &segment, sizeof(segment)) == sizeof(segment) && close(fd)==0, "read B-tree root");
    }
    tree.m_pdbId = g_defaultPdbId;
    tree.btreeSmgr = StorageTableInterface::CreateBtreeSmgr(g_defaultPdbId, space, segment, 90);
    require(tree.btreeSmgr != nullptr, "open B-tree");
    static SysAttributeTupDef a[2]{};
    static SysAttributeTupDef *attrs[] = {a,a+1};
    static TupleDescData desc{};
    static Oid types[2] = {INT8OID, INT8OID};
    static int16_t options[2]{};
    desc.natts = 2;
    desc.attrs = attrs;
    desc.tdtypeid = RECORDOID;
    desc.tdtypmod = desc.tdrefcount = -1;
    auto &base = treeBuild.baseInfo;
    base.indexAttrsNum = base.indexKeyAttrsNum = 2;
    base.indexOption = options;
    base.attributes = &desc;
    base.opcinType = types;
    base.relKind = SYS_RELKIND_INDEX;
    base.indexRelId = 16503;
    strcpy(base.indexRelName, "og_integer_keys");
    for (int i=0; i<2; ++i) {
        a[i].attrelid = base.indexRelId;
        a[i].atttypid = INT8OID;
        a[i].attbyval = true;
        a[i].attlen = 8;
        a[i].attnum = i+1;
        a[i].attalign = 'd';
        a[i].attcacheoff = -1;
        a[i].atttypmod = -1;
        a[i].attstorage = 'p';
        treeBuild.indexAttrOffset[i] = i+1;
        treeKeys[i].skAttno = i+1;
        treeFunc(treeKeys[i], MAINTAIN_ORDER);
    }
    if (fresh) {
        // Build an empty index before admitting the first client. Later SQL
        // CREATE INDEX uses the row scan under its DDL lock to populate it.
        static StorageRelationData empty{};
        static SysClassTupDef emptyMeta{};
        openHeap(access("empty", F_OK) != 0, empty, emptyMeta, "empty", 16502);
        static StorageRelation heaps[] = {&empty};
        treeBuild.heapRels = heaps;
        treeBuild.heapRelNum = 1;
        treeBuild.heapAttributes = &desc;
        begin();
        CHECK_DS(IndexInterface::Build(&tree, treeKeys, &treeBuild));
        CHECK_DS(tx::CommitTrxCommand());
        empty.Destroy();
        fd = open("btree", O_WRONLY | O_CREAT | O_EXCL, 0600);
        require(fd >= 0 && write(fd, &segment, sizeof(segment)) == sizeof(segment) &&
                fsync(fd) == 0 && close(fd)==0, "save B-tree root");
    }
    fprintf(stderr, "DStore B-tree segment %u/%u\n", segment.m_fileId, segment.m_blockId);
}

static void treeAction(int fd, const ds::RowCommand &q)
{
    int64_t key;
    require(q.bytes == sizeof(key), "index key");
    inputBytes(fd, &key, sizeof(key));
    Datum values[] = {static_cast<Datum>((uint64_t(q.db)<<32) | q.rel), static_cast<Datum>(key)};
    bool nulls[] = {false, (q.param & 0x200) != 0};
    auto base = treeBuild.baseInfo;
    base.isUnique = (q.param & 0x100) != 0;
    ItemPointerData tid(q.tid);
    if (q.op == ds::INDEX_LOOKUP) {
        int nkeys = (q.param & 7) ? 2 : 1;
        ScanKeyData keys[2]{};
        for (int i=0; i<nkeys; ++i) {
            keys[i].skAttno = i+1;
            keys[i].skArgument = values[i];
            keys[i].skStrategy = i ? (q.param & 7) : SCAN_ORDER_EQUAL;
            treeFunc(keys[i], keys[i].skStrategy);
        }
        auto scan = IndexInterface::ScanBegin(&tree, &base, nkeys, 0);
        require(scan != nullptr, "index scan");
        IndexInterface::IndexScanSetSnapshot(scan, thrd->GetActiveTransaction()->GetSnapshot());
        CHECK_DS(IndexInterface::ScanRescan(scan, keys));
        int count = 0;
        auto direction = q.param & 0x10 ? ScanDirection::BACKWARD_SCAN_DIRECTION : ScanDirection::FORWARD_SCAN_DIRECTION;
        for (;;) {
            bool found = false, recheck = false;
            CHECK_DS(IndexInterface::ScanNext(scan, direction, &found, &recheck));
            if (!found) break;
            require(!recheck, "unexpected index recheck");
            reply(fd, IndexInterface::GetResultHeapCtid(scan)->m_placeHolder);
            ++count;
        }
        CHECK_DS(IndexInterface::ScanEnd(scan));
        fprintf(stderr,"IndexScan db=%u index=%u strategy=%u rows=%d\n",q.db,q.rel,q.param&7,count);
    } else {
        ScanKeyData cmp[2] = {treeKeys[0], treeKeys[1]};
        BtreeInsertAndDeleteCommonData common{&tree, &base, cmp, values, nulls, &tid, tx::GetCurCid()};
        if (q.op == ds::INDEX_ADD) {
            bool unique = true;
            auto result = IndexInterface::Insert(common, false, true, &unique);
            if (!unique) {
                reply(fd, 0, nullptr, 0, 1);
                return;
            }
            CHECK_DS(result);
        } else CHECK_DS(IndexInterface::Delete(common));
        journal->capture(q, tid.m_placeHolder, reinterpret_cast<const char *>(&key));
        fprintf(stderr,"%s db=%u index=%u tid=%lu\n", q.op==ds::INDEX_ADD ? "IndexInsert" : "IndexDelete",
                q.db, q.rel, q.tid);
    }
    reply(fd);
}
