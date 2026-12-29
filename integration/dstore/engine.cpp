#include <memory>
// Single-node DStore backend for openGauss (Wave 1 High-Performance Engine).
// Owns DStore's working directory, buffer pool, WAL, per-table heaps, and
// per-index 1-column INT8 B-trees; serves openGauss backends over persistent
// memfd shared-memory channels (~1us RTT) and persistent page sockets.
#include <atomic>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>
#include <map>
#include <stdexcept>
#include <sys/stat.h>
#include <sys/file.h>
#include <fcntl.h>
#include <unistd.h>
#include "framework/dstore_instance_interface.h"
#include "framework/dstore_thread_interface.h"
#include "framework/dstore_vfs_interface.h"
#include "framework/dstore_config_interface.h"
#include "framework/dstore_session_interface.h"
#include "log/dstore_log_interface.h"
#include "config/dstore_vfs_config.h"
#include "pdb/dstore_pdb_interface.h"
#include "common/dstore_datatype.h"
#include "heap/dstore_heap_interface.h"
#include "tuple/dstore_tuple_interface.h"
#include "transaction/dstore_transaction_interface.h"
#include "tablespace/dstore_tablespace_interface.h"
#include "catalog/dstore_fake_type.h"
#include "catalog/dstore_fake_attribute.h"
#include "framework/dstore_thread.h"
#include "framework/dstore_instance.h"
#include "catalog/dstore_typecache.h"
#include "index/dstore_index_interface.h"
#include "table/dstore_table_interface.h"
#include "transaction/dstore_transaction.h"
#include "tuple/dstore_heap_tuple.h"
#include "heap/dstore_heap_update.h"
#include "heap/dstore_heap_scan.h"
#include "index/dstore_index_handler.h"
using namespace DSTORE;
namespace tx = TransactionInterface;
namespace heap = HeapInterface;

static bool g_trace = false;
static std::string g_storeDir = ".";

static std::string storePath(const char *name)
{
    return g_storeDir + "/" + name;
}

static void require(bool test, const char *message)
{
    if (!test) throw std::runtime_error(message);
}
#define CHECK_DS(call) require((call) == DSTORE_SUCC, #call)

static std::atomic<unsigned long> reportedBuffers{0};
static StorageGUC guc{};
static TenantConfig tenant{};
static StorageInstanceInterface *instance;
static ThreadContextInterface *sessionThread;
static StorageSession *session;
static const uint32_t version = 97039;
static char root[4096];
static char protocol[] = "TCP_TYPE";
static char bindPolicy[] = "nobind";

static void startEngine(bool bootstrap, const char *config)
{
    g_trace = (getenv("OG_DSTORE_TRACE") != nullptr && getenv("OG_DSTORE_TRACE")[0] == '1');
    require(getcwd(root, sizeof(root)) != nullptr, "getcwd");
    CHECK_DS(TenantConfigInterface::GetTenantConfig(config, &tenant));
    SetDefaultPdbId(PDB_TEMPLATE1_ID);
    guc.dataDir = root;
    guc.tenantConfig = &tenant;
    guc.selfNodeId = 1;
    // Match openGauss shared_buffers=256MB fairly (32768 * 8KB = 256MB)
    guc.buffer = 32768;
    guc.bufferLruPartition = 16;
    guc.checkpointTimeout = 600;
    guc.maintenanceWorkMem = 65536;
    guc.ncores = 128;
    guc.logMinMessages = 3;
    guc.foldPeriod = 20;
    guc.foldThreshold = 10;
    guc.foldLevel = 5;
    guc.csnAssignmentIncrement = 1000000ULL;
    guc.lockHashTableSize = 256;
    guc.lockTablePartitionNum = 256;
    guc.enableLazyLock = (getenv("OG_DSTORE_LAZY_LOCK") != nullptr && getenv("OG_DSTORE_LAZY_LOCK")[0] == '1');
    guc.updateCsnMinInterval = 500000;
    guc.numObjSpaceMgrWorkers = 1;
    guc.recoveryWorkerNum = 1;
    guc.synchronousCommit = true;
    guc.walStreamCount = 1;
    guc.walFileNumber = 1;
    guc.walFileSize = 512LL << 20;
    guc.walBuffers = 16384;
    guc.walReadBufferSize = 512 << 20;
    guc.walRedoBufferSize = 256 << 20;
    guc.walwriterCpuBind = -1;
    guc.csnThreadBindCpu = -1;
    guc.redoBindCpuAttr = bindPolicy;
    guc.numaNodeNum = 1;
    guc.deadlockTimeInterval = 20000;
    guc.recycleFsmTimeInterval = 1440;
    guc.probOfUpdateFsmTimestamp = 10;
    guc.distLockMaxRingSize = 1024;
    guc.ctrlPlanePort = 11830;
    guc.pdReadAuthResetPeriod = 30;
    guc.commThreadMin = 4;
    guc.commThreadMax = 8;
    guc.clusterId = 1;
    guc.commProtocolTypeStr = protocol;
    guc.globalClockAdjustWaitTimeUs = 250;
    guc.globalClockSyncIntervalMs = 5;
    guc.gclockOverlapWaitTimeOptimization = true;
    guc.enableQuickStartUp = true;
    guc.enableHeapCrFastSkip = true;
    guc.enableWalFlushPipeline = (getenv("OG_DSTORE_WAL_PIPE") == nullptr || getenv("OG_DSTORE_WAL_PIPE")[0] != '0');
    guc.defaultHeartbeatTimeoutInterval = 1;
    guc.defaultWalSizeThreshold = 1;
    guc.bgDiskWriterSlaveNum = 1;
    guc.bgPageWriterSleepMilliSecond = 2000;
    guc.walThrottlingSize = 1048576;
    guc.maxIoCapacityKb = 512000;
    guc.bgWalWriterMinBytes = getenv("OG_DSTORE_WAL_MIN") ? std::stoull(getenv("OG_DSTORE_WAL_MIN")) : 4096ULL;
    guc.walFlushTimeout = getenv("OG_DSTORE_WAL_TIMEOUT") ? std::stoi(getenv("OG_DSTORE_WAL_TIMEOUT")) : 0;
    guc.walEachWriteLenghthLimit = 524288;

    require(VfsInterface::ModuleInitialize(), "vfs init");
    if (bootstrap) {
        std::string path = std::string(root) + "/" + BASE_DIR + "/";
        require(mkdir(path.c_str(), 0700) == 0, "create new DStore base");
        require(mkdir("dstore_wal", 0700) == 0, "create WAL directory");
        VfsInterface::SetupTenantIsoland(&tenant, path.c_str());
        CHECK_DS(VfsInterface::CreateTenantDefaultVfs(&tenant));
    } else {
        InitVfsClientHandles();
    }
    static std::string log = std::string(root) + "/engine.log";
    InitLogAdapterInstance(guc.logMinMessages, log.c_str(), guc.foldPeriod, guc.foldThreshold, guc.foldLevel);
    instance = StorageInstanceInterface::Create(StorageInstanceType::SINGLE);
    require(instance != nullptr, "create instance");
    instance->InitWorkingVersionNum(&version);
    instance->RegisterDstoreInternalThreadCallback([](SQLThrdInitCtx *ctx) {
        if (!ctx || !ctx->sqlThrd) return false;
        *ctx->sqlThrd = nullptr;
        return true;
    }, [](SQLThrdInitCtx *) {});
    instance->RegisterReportSendBgwriterCallback([](GsStatMsgBgWriter *report) {
        if (report != nullptr) reportedBuffers.fetch_add(report->m_bufWrittenCheckpoints);
    });
    static IndexGetFuncCb g_idxCb{};
    g_idxCb.commonCb = [](CallbackFunc fn, FunctionCallInfo fcinfo, Datum *result) -> RetStatus {
        *result = fn(fcinfo);
        return DSTORE_SUCC;
    };
    instance->RegisterIndexCallbacks(&g_idxCb);
    sessionThread = ThreadContextInterface::Create();
    require(sessionThread != nullptr, "create thread");
    CHECK_DS(sessionThread->InitializeBasic());
    session = CreateStorageSession(1ULL);
    require(session != nullptr, "create session");
    sessionThread->AttachSessionToThread(session);
    if (bootstrap) {
        CHECK_DS(instance->Bootstrap(&guc));
        CHECK_DS(sessionThread->InitTransactionRuntime(g_defaultPdbId, nullptr, nullptr));
        CHECK_DS(sessionThread->InitStorageContext(g_defaultPdbId));
        instance->AddVisibleThread(sessionThread, g_defaultPdbId);
        CreateTemplateTablespace(g_defaultPdbId);
        CreateUndoMapSegment(g_defaultPdbId);
        InitVfsClientHandles();
        StoragePdbInterface::FlushAllDirtyPages(g_defaultPdbId);
        instance->UnregisterThread();
        instance->BootstrapDestroy();
        instance->BootstrapResDestroy();
    } else {
        CHECK_DS(instance->StartupInstance(&guc));
        if (DSTORE::CsnMgr *cm = DSTORE::g_storageInstance ? DSTORE::g_storageInstance->GetCsnMgr() : nullptr) {
            DSTORE::CommitSeqNo curCsn = 0;
            if (cm->GetNextCsn(curCsn, false) == DSTORE::DSTORE_SUCC)
                (void)cm->UpdateMaxReservedCsnIfNecessary(curCsn);
        }
        CHECK_DS(sessionThread->InitStorageContext(g_defaultPdbId));
        CHECK_DS(sessionThread->InitTransactionRuntime(g_defaultPdbId, nullptr, nullptr));
    }
}

static void stopEngine(bool bootstrap)
{
    if (!bootstrap) {
        StorageLogInterface::StopLogAdapterInstance();
        sessionThread->DetachSessionFromThread();
        instance->ShutdownInstance();
    }
    StorageInstanceInterface::DestoryInstance();
    CleanUpSession(session);
    StopLogAdapterInstance();
    fprintf(stderr, "DStore shutdown: %lu buffers written at checkpoints\n", reportedBuffers.load());
}

static StorageRelationData relation{};
static SysClassTupDef sys{};
static void openHeap(bool create, StorageRelationData &target, SysClassTupDef &meta, const char *name, Oid relid)
{
    auto space = static_cast<TablespaceId>(TBS_ID::DEFAULT_TABLE_SPACE_ID);
    PageId segment;
    std::string path = storePath(name);
    if (create) {
        CHECK_DS(tx::StartTrxCommand());
        CHECK_DS(tx::SetSnapShot());
        segment = TableSpace_Interface::AllocSegment(g_defaultPdbId, space, SegmentType::HEAP_SEGMENT_TYPE);
        require(segment.m_fileId != INVALID_VFS_FILE_ID, "allocate DStore heap segment");
        CHECK_DS(tx::CommitTrxCommand());
        int fd = open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
        require(fd >= 0 && write(fd, &segment, sizeof(segment)) == sizeof(segment) &&
                fsync(fd) == 0 && close(fd) == 0, "save heap root");
    } else {
        int fd = open(path.c_str(), O_RDONLY);
        require(fd >= 0 && read(fd, &segment, sizeof(segment)) == sizeof(segment) && close(fd) == 0,
                "load heap root");
    }

    meta.relnamespace = 11;
    meta.reltablespace = space;
    meta.relowner = 10;
    meta.relpersistence = SYS_RELPERSISTENCE_PERMANENT;
    meta.relkind = SYS_RELKIND_RELATION;
    meta.relnatts = 1;
    meta.parttype = SYS_PARTTYPE_NON_PARTITIONED_RELATION;
    meta.relfileid = segment.m_fileId;
    meta.relblknum = segment.m_blockId;
    meta.rellobfileid = INVALID_VFS_FILE_ID;
    meta.rellobblknum = DSTORE_INVALID_BLOCK_NUMBER;
    strcpy(meta.relname.data, name);
    int idx = static_cast<int>(relid) - 16500;
    require(idx >= 0 && idx < 8, "openHeap static relid range");
    static TupleDescData descs[8]{};
    auto &desc = descs[idx];
    static SysAttributeTupDef attributes[8]{};
    auto &attr = attributes[idx];
    static SysAttributeTupDef *attrs[8]{};
    attrs[idx] = &attr;
    desc.natts = 1;
    desc.attrs = &attrs[idx];
    desc.tdtypeid = RECORDOID;
    desc.tdtypmod = -1;
    desc.tdrefcount = -1;
    attr.attrelid = relid;
    strcpy(attr.attname.data, "record");
    attr.atttypid = BYTEAOID;
    attr.attnotnull = true;
    attr.attlen = -1;
    attr.attalign = 'i';
    attr.attcacheoff = -1;
    attr.atttypmod = -1;
    attr.attstorage = 'p';
    CHECK_DS(target.Construct(g_defaultPdbId, relid, &meta, &desc, DEFAULT_HEAP_FILLFACTOR, space));
    target.rel = &meta;
    if (g_trace || relid == 16500)
        fprintf(stderr, "DStore session ready, heap segment %u/%u\n", meta.relfileid, meta.relblknum);
}

static void begin()
{
    CHECK_DS(tx::StartTrxCommand());
    CHECK_DS(tx::SetSnapShot());
}

// Fast stack-buffered varlena tuple formation (avoids heap std::vector alloc for rows <= 4KB!)
static HeapTuple *formRaw(const char *data, size_t len)
{
    alignas(8) char stackBuf[4096];
    std::vector<char> dynBuf;
    char *buf = stackBuf;
    size_t total = VARHDRSZ + len;
    if (total > sizeof(stackBuf)) {
        dynBuf.resize(total);
        buf = dynBuf.data();
    }
    DstoreSetVarSize(buf, total);
    if (len)
        memcpy(buf + VARHDRSZ, data, len);
    Datum cells[] = {reinterpret_cast<Datum>(buf)};
    bool nulls[] = {false};
    auto tuple = TupleInterface::FormHeapTuple(relation.attr, cells, nulls, nullptr);
    require(tuple != nullptr, "form tuple");
    return tuple;
}

static HeapTuple *form(const std::string &record)
{
    return formRaw(record.data(), record.size());
}

static std::string decode(HeapTuple *tuple)
{
    bool absent = false;
    void *value = reinterpret_cast<void *>(TupleInterface::GetHeapAttr(tuple, 1, relation.attr, &absent));
    require(!absent && value != nullptr, "null DStore record");
    return std::string(VarDataAny(value), DSTORE_VARSIZE_ANY_EXHDR(value));
}

static ItemPointerData appendRecord(const std::string &record)
{
    ItemPointerData tid;
    CHECK_DS(heap::Insert(&relation, form(record), tid, tx::GetCurCid()));
    return tid;
}

static void smoke()
{
    begin();
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        auto tid = appendRecord("durable");
        fprintf(stderr, "Insert tid=%lu xid=%lu\n", tid.m_placeHolder, tx::GetCurrentXid());
    }
    CHECK_DS(tx::CommitTrxCommand());
    begin();
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        appendRecord("rollback");
    }
    CHECK_DS(tx::AbortTrx(true));
}

static void inspect()
{
    begin();
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        auto scan = heap::CreateHeapScanHandler(&relation);
        require(scan != nullptr, "scan");
        CHECK_DS(heap::BeginScan(scan, thrd->GetActiveTransaction()->GetSnapshot()));
        while (auto tuple = heap::SeqScan(scan)) {
            printf("SeqScan tid=%lu value=%s\n", TupleInterface::GetCtid(tuple).m_placeHolder, decode(tuple).c_str());
        }
        heap::EndScan(scan);
        heap::DestroyHeapScanHandler(scan);
    }
    CHECK_DS(tx::CommitTrxCommand());
}

#include "storage.inc"

int main(int argc, char **argv)
{
    try {
        umask(0077);
        require(argc >= 4 && argv[1][0] == '/' && argv[2][0] == '/', "usage: dstore_worker ROOT CONFIG init|create|smoke|scan");
        std::string op(argv[3]);
        bool init = op == "init";
        if (init) require(mkdir(argv[1], 0700) == 0, "new directory required");
        require(chdir(argv[1]) == 0, "open directory");
        int lock = open(".", O_RDONLY | O_DIRECTORY);
        require(lock >= 0 && flock(lock, LOCK_EX | LOCK_NB) == 0, "engine already running");
        require(init || op == "create" || op == "scan" || op == "smoke" || op == "serve", "unknown operation");
        if (op == "scan" || op == "smoke" || op == "create")
            require(access("system", F_OK) != 0 && errno == ENOENT, "SQL storage is not a test fixture");
        if (op == "create")
            require(access("segment", F_OK) != 0 && errno == ENOENT, "existing segment");
        if (op == "serve") {
            require(argc == 5 && argv[4][0] == '/', "PGDATA required");
            int id = open("system", O_RDONLY);
            require(id >= 0 && read(id, &systemId, sizeof(systemId)) == sizeof(systemId) &&
                    close(id) == 0 && systemId != 0, "invalid system identifier");
        }
        if (op == "create" && argc == 5) {
            systemId = std::stoull(argv[4]);
            int id = open("system", O_WRONLY | O_CREAT | O_EXCL, 0600);
            require(systemId != 0 && id >= 0 && write(id, &systemId, sizeof(systemId)) == sizeof(systemId) &&
                    fsync(id) == 0 && close(id) == 0, "save system identifier");
        }
        startEngine(init, argv[2]);
        if (!init) {
            openHeap(op == "create", relation, sys, "segment", 16500);
            if (op == "serve") {
                openHeap(access("markers", F_OK) != 0 && errno == ENOENT, markersHeap, markersSys, "markers", 16504);
                serve(argv[4]);
                markersHeap.Destroy();
            }
            if (op == "smoke") smoke();
            if (op == "scan" || op == "smoke") inspect();
            relation.Destroy();
        }
        stopEngine(init);
        return 0;
    } catch (const std::exception &err) {
        fprintf(stderr, "DStore failure: %s (%s)\n", err.what(), strerror(errno));
        _exit(1);
    }
}
