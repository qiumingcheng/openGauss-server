// In-process single-node DStore library for openGauss (libog_dstore_inproc.so).
// Loaded via dlopen(..., RTLD_NOW | RTLD_LOCAL) directly inside single-process
// multi-threaded gaussdb:
//   - ZERO IPC, ZERO SHM memcpy, ZERO sockets, ZERO futex/spin, ZERO worker threads!
//   - 100% symbol/ABI isolated (-fvisibility=hidden -Wl,--exclude-libs,ALL -Wl,-Bsymbolic)
//   - ZERO chdir(): all paths resolved relative to store_dir
//   - Eliminates DStore's 3x redundant WAL disk syncs -> 1 buffered pwrite + 1 fdatasync
//     (exact parity with openGauss pg_xlog wal_sync_method=fdatasync, 100% crash durable!)
#define OG_DSTORE_INPROC 1

#include <atomic>
#include <array>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <sys/file.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <memory>
#include <vector>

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
#include "transaction/dstore_transaction_mgr.h"
#include "tuple/dstore_heap_tuple.h"
#include "heap/dstore_heap_update.h"
#include "heap/dstore_heap_scan.h"
#include "index/dstore_index_handler.h"
#include "index/dstore_btree_insert.h"
#include "index/dstore_btree_delete.h"

#include "framework/dstore_fast_path.h"
#include "framework/dstore_fast_row_api.h"
#include "inproc_api.h"

using namespace DSTORE;
namespace tx = TransactionInterface;
namespace heap = HeapInterface;
namespace ds = OgDstore;

static bool g_trace = false;
static bool g_prof = false;
static std::string g_storeDir;

struct InprocProf {
    std::atomic<uint64_t> batchCalls{0}, batchRows{0}, batchUsed{0}, batchDefer{0};
    std::atomic<uint64_t> nsFormRaw{0}, nsBatchIns{0}, nsHeapIns{0}, nsIdxIns{0};
    std::atomic<uint64_t> updCalls{0}, nsUpdForm{0}, nsUpdExec{0}, nsUpdIdx{0};
    std::atomic<uint64_t> insFastCalls{0}, nsInsStart{0}, nsInsSlot{0}, nsInsHeap{0}, nsInsIdx{0}, nsInsEnd{0};
    std::atomic<uint64_t> delFastCalls{0}, nsDelSlot{0}, nsDelHeap{0}, nsDelIdx{0}, nsDelEnd{0};
    std::atomic<uint64_t> lkpCalls{0}, nsLkpScan{0}, nsLkpFetch{0};
    std::atomic<uint64_t> startTxCalls{0}, nsStartTx{0}, endTxCalls{0}, nsCloseScans{0}, nsCommitCmd{0};
    std::atomic<uint64_t> buildCalls{0}, nsBuild{0};
};
static InprocProf g_profData;
extern "C" __attribute__((weak)) void og_dump_internal_prof();
static inline uint64_t profNowNs()
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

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
static StorageInstanceInterface *instance = nullptr;
static ThreadContextInterface *sessionThread = nullptr;
static StorageSession *session = nullptr;
static const uint32_t version = 97039;
static char root[4096];
static char protocol[] = "TCP_TYPE";
static char bindPolicy[] = "nobind";
static uint64_t systemId = 0;
static int g_storeLockFd = -1;

static StorageRelationData relation{};
static SysClassTupDef sys{};
alignas(64) static std::atomic<uint64_t> serial{2};

static void startEngineInproc(const char *storeDir, const char *config)
{
    g_trace = (getenv("OG_DSTORE_TRACE") != nullptr && getenv("OG_DSTORE_TRACE")[0] == '1');
    g_prof = (getenv("OG_DSTORE_PROF") != nullptr && getenv("OG_DSTORE_PROF")[0] == '1');
    g_storeDir = storeDir;
    require(g_storeDir.size() < sizeof(root), "store_dir too long");
    memcpy(root, g_storeDir.c_str(), g_storeDir.size() + 1);

    CHECK_DS(TenantConfigInterface::GetTenantConfig(config, &tenant));
    SetDefaultPdbId(PDB_TEMPLATE1_ID);
    guc.dataDir = root;
    guc.tenantConfig = &tenant;
    guc.selfNodeId = 1;
    // Fairly match openGauss shared_buffers=256MB (32768 * 8KB = 256MB)
    guc.buffer = 32768;
    guc.bufferLruPartition = 16;
    guc.checkpointTimeout = 600;
    guc.checkpointIntervalTime = 10000;
    guc.maxWalBytesAfterCheckpoint = 512ULL << 20;
    guc.perfCounterLevel = static_cast<PerfLevel>(255); // OFF
    guc.maintenanceWorkMem = 65536;
    guc.ncores = 128;
    // Note: utils/err_log.h IS_LOG_LEVEL_OUTPUT passes LOG(2) whenever logMinLevel <= ERROR(6);
    // use FATAL(7) unless OG_DSTORE_TRACE=1 so routine [SEGMENT]/[WAL] LOG spam does not hit disk.
    guc.logMinMessages = g_trace ? 2 : 7;
    tenant.logConfig.logLevel = guc.logMinMessages;
    guc.foldPeriod = 20;
    guc.foldThreshold = 10;
    guc.foldLevel = 5;
    guc.csnAssignmentIncrement = getenv("OG_DSTORE_CSN_INC") ? std::stoull(getenv("OG_DSTORE_CSN_INC")) : 1000000ULL;
    const char *lamEnv = getenv("OG_DSTORE_LAST_ACCESS_INSERT");
    if (!lamEnv || lamEnv[0] != '0')
        guc.lastAccessMode = LastAccessMode::INSERT;
    const char *sarssmEnv = getenv("OG_DSTORE_SARSSM");
    if (sarssmEnv && sarssmEnv[0] == '1')
        guc.enableHeapSarssm = true;
    const char *noAioEnv = getenv("OG_DSTORE_NO_AIO");
    if (noAioEnv && noAioEnv[0] == '1')
        guc.enableAio = false;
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
    guc.probOfUpdateFsmTimestamp = 0;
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
    guc.enableWalFlushPipeline = (getenv("OG_DSTORE_WAL_PIPE") != nullptr && getenv("OG_DSTORE_WAL_PIPE")[0] == '1');
    guc.defaultHeartbeatTimeoutInterval = 1;
    guc.defaultWalSizeThreshold = 512;
    guc.bgDiskWriterSlaveNum = 1;
    // Match openGauss incremental_checkpoint_timeout = 60s (avoids FsyncAllDataFiles + control fsync storms;
    // disable dynamicFlush's idle-RO plsnRate==0 emergency-loop override; shutdown/CHECKPOINT still flush full-speed)
    guc.bgPageWriterSleepMilliSecond = 60000;
    guc.enableDynamicFlush = false;
    guc.walThrottlingSize = 512U << 20;
    guc.maxIoCapacityKb = 512000;
    guc.bgWalWriterMinBytes = getenv("OG_DSTORE_WAL_MIN") ? std::stoull(getenv("OG_DSTORE_WAL_MIN")) : 4096ULL;
    guc.walFlushTimeout = getenv("OG_DSTORE_WAL_TIMEOUT") ? std::stoi(getenv("OG_DSTORE_WAL_TIMEOUT")) : 0;
    guc.walMaxGroupFlushBytes = 4ULL << 20;
    guc.walEachWriteLenghthLimit = 2ULL << 20;

    (void)dlopen("libgsutils.so", RTLD_NOW | RTLD_GLOBAL | RTLD_NOLOAD);
    require(VfsInterface::ModuleInitialize(), "vfs init");
    InitVfsClientHandles();

    static std::string logPath;
    logPath = storePath("engine.log");
    InitLogAdapterInstance(guc.logMinMessages, logPath.c_str(), guc.foldPeriod, guc.foldThreshold, guc.foldLevel);
    instance = StorageInstanceInterface::Create(StorageInstanceType::SINGLE);
    require(instance != nullptr, "create instance");
    instance->InitWorkingVersionNum(&version);
    instance->RegisterDstoreInternalThreadCallback([](SQLThrdInitCtx *ctx) {
        if (!ctx || !ctx->sqlThrd) return false;
        *ctx->sqlThrd = nullptr;
        if (ctx->type == InternalThreadType::THREAD_INDEX_PARALLEL_BUILD) {
            bool createdThrd = false;
            if (thrd == nullptr) {
                const char *tname = ctx->threadName ? ctx->threadName : "ParallelBuilder";
                if (instance->CreateThreadAndRegister(ctx->pdbId, false, tname) != DSTORE_SUCC || thrd == nullptr)
                    return false;
                createdThrd = true;
            }
            StorageSession *ps = CreateStorageSession(serial++);
            if (!ps) {
                if (createdThrd) instance->UnregisterThread();
                return false;
            }
            thrd->AttachSessionToThread(ps);
            if (thrd->InitTransactionRuntime(ctx->pdbId, nullptr, nullptr) != DSTORE_SUCC ||
                tx::StartTrxCommand() != DSTORE_SUCC) {
                thrd->DetachSessionFromThread();
                if (createdThrd) instance->UnregisterThread();
                CleanUpSession(ps);
                return false;
            }
            *ctx->sqlThrd = ps;
        }
        return true;
    }, [](SQLThrdInitCtx *ctx) {
        if (ctx && ctx->type == InternalThreadType::THREAD_INDEX_PARALLEL_BUILD &&
            ctx->sqlThrd && *ctx->sqlThrd) {
            auto *ps = static_cast<StorageSession *>(*ctx->sqlThrd);
            if (ctx->isCommit)
                (void)tx::CommitTrxCommand();
            else
                (void)tx::AbortTrx(true);
            if (thrd != nullptr) {
                thrd->DetachSessionFromThread();
                instance->UnregisterThread();
            }
            CleanUpSession(ps);
            *ctx->sqlThrd = nullptr;
        }
    });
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
    FastPath::SetEnabled(true);
    CHECK_DS(instance->StartupInstance(&guc));
    if (DSTORE::CsnMgr *cm = DSTORE::g_storageInstance ? DSTORE::g_storageInstance->GetCsnMgr() : nullptr) {
        DSTORE::CommitSeqNo curCsn = 0;
        if (cm->GetNextCsn(curCsn, false) == DSTORE::DSTORE_SUCC)
            (void)cm->UpdateMaxReservedCsnIfNecessary(curCsn);
    }
    FastPath::OnStartup(storePath("gs_pdb").c_str());
    CHECK_DS(sessionThread->InitStorageContext(g_defaultPdbId));
    CHECK_DS(sessionThread->InitTransactionRuntime(g_defaultPdbId, nullptr, nullptr));
}

static void stopEngineInproc()
{
    FastPath::OnShutdown();
    StorageLogInterface::StopLogAdapterInstance();
    sessionThread->DetachSessionFromThread();
    instance->ShutdownInstance();
    StorageInstanceInterface::DestoryInstance();
    CleanUpSession(session);
    StopLogAdapterInstance();
    instance = nullptr;
    sessionThread = nullptr;
    session = nullptr;
    FastPath::WalStats wst = FastPath::GetWalStats();
    fprintf(stderr, "DStore inproc shutdown: buffers=%lu pwrites=%lu async_pwrites=%lu wal_bytes=%lu fdatasyncs=%lu group_hits=%lu caller_flushes=%lu\n",
            reportedBuffers.load(), wst.pwrites, wst.asyncPwrites,
            wst.walBytes, wst.fdatasyncs, wst.groupHits, wst.callerFlushes);
    fflush(stderr);
    if (g_prof) {
        auto &p = g_profData;
        fprintf(stderr,
                "DStore PROF: batch=%lu(rows=%lu used=%lu defer=%lu) formRaw=%.2fms batchIns=%.2fms heapIns=%.2fms idxIns=%.2fms | "
                "upd=%lu form=%.2fms exec=%.2fms idx=%.2fms | "
                "insF=%lu(st=%.2fms slot=%.2fms hp=%.2fms idx=%.2fms end=%.2fms) | "
                "delF=%lu(slot=%.2fms hp=%.2fms idx=%.2fms end=%.2fms) | "
                "lkp=%lu scan=%.2fms fetch=%.2fms | "
                "startTx=%lu(%.2fms) endTx=%lu(close=%.2fms commit=%.2fms) | build=%lu(%.2fms)\n",
                p.batchCalls.load(), p.batchRows.load(), p.batchUsed.load(), p.batchDefer.load(),
                p.nsFormRaw.load() / 1e6, p.nsBatchIns.load() / 1e6, p.nsHeapIns.load() / 1e6, p.nsIdxIns.load() / 1e6,
                p.updCalls.load(), p.nsUpdForm.load() / 1e6, p.nsUpdExec.load() / 1e6, p.nsUpdIdx.load() / 1e6,
                p.insFastCalls.load(), p.nsInsStart.load() / 1e6, p.nsInsSlot.load() / 1e6, p.nsInsHeap.load() / 1e6, p.nsInsIdx.load() / 1e6, p.nsInsEnd.load() / 1e6,
                p.delFastCalls.load(), p.nsDelSlot.load() / 1e6, p.nsDelHeap.load() / 1e6, p.nsDelIdx.load() / 1e6, p.nsDelEnd.load() / 1e6,
                p.lkpCalls.load(), p.nsLkpScan.load() / 1e6, p.nsLkpFetch.load() / 1e6,
                p.startTxCalls.load(), p.nsStartTx.load() / 1e6,
                p.endTxCalls.load(), p.nsCloseScans.load() / 1e6, p.nsCommitCmd.load() / 1e6,
                p.buildCalls.load(), p.nsBuild.load() / 1e6);
        if (og_dump_internal_prof) og_dump_internal_prof();
    }
}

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
        int fd = open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600);
        require(fd >= 0 && write(fd, &segment, sizeof(segment)) == sizeof(segment) &&
                fsync(fd) == 0 && close(fd) == 0, "save heap root");
    } else {
        int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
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
}

static void begin()
{
    CHECK_DS(tx::StartTrxCommand());
    CHECK_DS(tx::SetSnapShot());
}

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

// Zero-alloc single-copy stack HeapTuple builder for 1-col NOT NULL bytea <= 3800B
struct StackHeapTuple {
    HeapTuple tup;
    alignas(8) char raw[4096];

    HeapTuple *init(const char *data, size_t len)
    {
        const uint32_t hdrOff = HeapDiskTuple::GetValuesOffset(1, false, false, false);
        const uint32_t varLen = static_cast<uint32_t>(VARHDRSZ + len);
        const uint32_t diskSize = hdrOff + varLen;
        if (__builtin_expect(diskSize > sizeof(raw), 0))
            return formRaw(data, len);
        memset(raw, 0, hdrOff);
        auto *dt = reinterpret_cast<HeapDiskTuple *>(raw);
        dt->m_ext_info.m_tuple_info.m_size = static_cast<uint16_t>(diskSize);
        dt->m_info.m_info = 0;
        dt->m_info.val.m_hasVarwidth = 1;
        dt->m_info.val.m_numColumn = 1;
        char *valDst = raw + hdrOff;
        DstoreSetVarSize(valDst, varLen);
        if (len)
            memcpy(valDst + VARHDRSZ, data, len);
        tup.InitTupleRef(dt, diskSize);
        tup.m_head.datumTypeid = RECORDOID;
        tup.m_head.datumTypmod = -1;
        return &tup;
    }

    HeapTuple *initPgTuple(const void *pgData, size_t len, uint64_t writerXid)
    {
        const uint32_t hdrOff = HeapDiskTuple::GetValuesOffset(1, false, false, false);
        const uint32_t varLen = static_cast<uint32_t>(VARHDRSZ + len);
        const uint32_t diskSize = hdrOff + varLen;
        if (__builtin_expect(diskSize > sizeof(raw) || len < 16, 0)) {
            std::string tmp(static_cast<const char *>(pgData), len);
            if (len >= 16) {
                memcpy(&tmp[0], &writerXid, 8);
                uint32_t magic = ds::ROW_MAGIC;
                memcpy(&tmp[8], &magic, 4);
            }
            return formRaw(tmp.data(), tmp.size());
        }
        memset(raw, 0, hdrOff);
        auto *dt = reinterpret_cast<HeapDiskTuple *>(raw);
        dt->m_ext_info.m_tuple_info.m_size = static_cast<uint16_t>(diskSize);
        dt->m_info.m_info = 0;
        dt->m_info.val.m_hasVarwidth = 1;
        dt->m_info.val.m_numColumn = 1;
        char *valDst = raw + hdrOff;
        DstoreSetVarSize(valDst, varLen);
        char *pgDst = valDst + VARHDRSZ;
        memcpy(pgDst, pgData, len);
        memcpy(pgDst, &writerXid, 8);
        uint32_t magic = ds::ROW_MAGIC;
        memcpy(pgDst + 8, &magic, 4);
        tup.InitTupleRef(dt, diskSize);
        tup.m_head.datumTypeid = RECORDOID;
        tup.m_head.datumTypmod = -1;
        return &tup;
    }
};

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

alignas(64) static std::atomic<int> g_syncOnInFlight{0};

#include "journal.inc"
#include "index_engine.inc"
#include "replay.inc"

static_assert(sizeof(FastPath::PackedRowHdr) == sizeof(ds::PackedRowHdr), "PackedRowHdr ABI mismatch");

struct FallbackHeapFetchCtx {
    TxScanCache *txCache;
    TableHeapEntry *he;
    Snapshot snap;
    HeapScanHandler *scan;
};

static HeapTuple *inprocFallbackFetchTuple(void *ctx, ItemPointerData tid)
{
    auto *fc = static_cast<FallbackHeapFetchCtx *>(ctx);
    if (!fc->scan)
        fc->scan = fc->txCache->getHeap(fc->he, fc->snap);
    return heap::FetchTuple(fc->scan, tid);
}

// ==================== Page-mode engine (og_dstore) ====================
struct RecordKey {
    uint32_t magic;
    ds::File file;
    uint32_t block;
    uint32_t part;
};
using Pair = std::array<ItemPointerData, 2>;
struct Fork {
    ItemPointerData descriptor{};
    std::map<uint32_t, Pair> pages;
    uint32_t size() const { return pages.empty() ? 0 : pages.rbegin()->first + 1; }
};
static std::map<ds::File, Fork> directory;
static bool pageTxOpen = false;
static uint32_t pageDirtyCount = 0;
static std::set<std::pair<ds::File, uint32_t>> pageDirtyBlocks;
constexpr size_t HALF = ds::PAGE_BYTES / 2;

static std::string encodePageHalf(ds::File file, uint32_t block, uint32_t part, const char *bytes)
{
    RecordKey key{ds::MAGIC, file, block, part};
    std::string data(reinterpret_cast<const char *>(&key), sizeof(key));
    if (bytes) data.append(bytes, HALF);
    return data;
}

static void loadDirectory()
{
    begin();
    size_t count = 0;
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        auto scan = heap::CreateHeapScanHandler(&relation);
        require(scan != nullptr, "create scan");
        CHECK_DS(heap::BeginScan(scan, thrd->GetActiveTransaction()->GetSnapshot()));
        FailureInfo failure;
        while (auto tuple = heap::SeqScan(scan, &failure)) {
            auto data = decode(tuple);
            RecordKey key;
            require(data.size() >= sizeof(key), "short record");
            memcpy(&key, data.data(), sizeof(key));
            require(key.magic == ds::MAGIC && key.part < 2, "invalid key");
            auto &file = directory[key.file];
            bool descriptor = key.block == UINT32_MAX;
            require(data.size() == sizeof(key) + (descriptor ? 0 : HALF), "invalid record length");
            auto &tid = descriptor ? file.descriptor : file.pages[key.block][key.part];
            require(!tid.m_placeHolder, "duplicate record");
            tid = TupleInterface::GetCtid(tuple);
            ++count;
        }
        require(failure.reason == HeapHandlerFailureReason::UNKNOWN, "DStore SeqScan failed");
        heap::EndScan(scan);
        heap::DestroyHeapScanHandler(scan);
    }
    CHECK_DS(tx::CommitTrxCommand());
    for (const auto &file : directory) {
        require(file.second.descriptor.m_placeHolder, "missing fork descriptor");
        for (const auto &block : file.second.pages)
            require(block.second[0].m_placeHolder && block.second[1].m_placeHolder, "incomplete page");
    }
    fprintf(stderr, "DStore inproc ready: system=%lu page_tuples=%zu forks=%zu\n",
            systemId, count, directory.size());
}

static void flushPageTx()
{
    if (pageTxOpen) {
        CHECK_DS(tx::CommitTrxCommand());
        pageTxOpen = false;
        pageDirtyCount = 0;
        pageDirtyBlocks.clear();
    }
}

static void ensurePageTx()
{
    if (!pageTxOpen) {
        begin();
        pageTxOpen = true;
    }
}

static void readBlock(ds::File key, uint32_t block, Pair pair, char *buf)
{
    auto scan = heap::CreateHeapScanHandler(&relation);
    require(scan != nullptr, "create fetch");
    CHECK_DS(heap::BeginScan(scan, thrd->GetActiveTransaction()->GetSnapshot()));
    for (uint32_t i = 0; i < 2; ++i) {
        HeapTuple *tuple = heap::FetchTuple(scan, pair[i]);
        require(tuple != nullptr, "DStore FetchTuple");
        auto record = decode(tuple);
        auto prefix = encodePageHalf(key, block, i, nullptr);
        require(record.size() == prefix.size() + HALF && record.compare(0, prefix.size(), prefix) == 0,
                "DStore TID does not match block key");
        memcpy(buf + HALF * i, record.data() + prefix.size(), HALF);
    }
    heap::EndScan(scan);
    heap::DestroyHeapScanHandler(scan);
}

static ItemPointerData replaceRecord(ItemPointerData old, const std::string &value)
{
    HeapUpdateContext ctx;
    ctx.oldCtid = old;
    ctx.newTuple = form(value);
    ctx.needReturnOldTup = false;
    ctx.snapshot = *thrd->GetActiveTransaction()->GetSnapshot();
    ctx.cid = tx::GetCurCid();
    CHECK_DS(heap::Update(&relation, &ctx));
    return ctx.newCtid;
}

static void eraseRecord(ItemPointerData tid)
{
    HeapDeleteContext ctx;
    ctx.ctid = tid;
    ctx.needReturnTup = false;
    ctx.snapshot = *thrd->GetActiveTransaction()->GetSnapshot();
    ctx.cid = tx::GetCurCid();
    CHECK_DS(heap::Delete(&relation, &ctx));
}

static void truncateFork(Fork &file, uint32_t size)
{
    auto first = file.pages.lower_bound(size);
    for (auto pos = first; pos != file.pages.end(); ++pos)
        for (auto tid : pos->second) eraseRecord(tid);
    file.pages.erase(first, file.pages.end());
}

static ds::Response processPage(const ds::Request &q, char *buffer)
{
    ds::Response result{ds::MAGIC, 0, 0};
    auto pos = directory.find(q.file);
    bool found = pos != directory.end();
    if (q.op == ds::EXISTS) { result.value = found; return result; }
    if (q.op == ds::SIZE) {
        if (found) result.value = pos->second.size();
        else result.error = ENOENT;
        return result;
    }
    if (q.op == ds::SYNC) {
        flushPageTx();
        if (found) result.value = pos->second.size();
        else result.error = ENOENT;
        return result;
    }
    if (q.op == ds::CREATE || q.op == ds::REDO_CREATE) {
        if (found) {
            if (q.op == ds::CREATE) result.error = EEXIST;
            return result;
        }
    } else if (q.op != ds::UNLINK && !found) {
        result.error = ENOENT;
        return result;
    }
    if (q.op == ds::READ && q.block >= pos->second.size()) {
        result.error = ENODATA;
        return result;
    }
    if ((q.op == ds::EXTEND || q.op == ds::WRITE) && q.block == UINT32_MAX) {
        result.error = EFBIG;
        return result;
    }
    if (pageDirtyCount > 0) {
        bool needPreFlush = (q.op == ds::READ || q.op == ds::TRUNCATE || q.op == ds::UNLINK);
        if (!needPreFlush && (q.op == ds::WRITE || q.op == ds::EXTEND)) {
            if (pageDirtyBlocks.count({q.file, q.block}) != 0)
                needPreFlush = true;
        }
        if (needPreFlush)
            flushPageTx();
    }
    ensurePageTx();
    bool mustFlush = false;
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        if (q.op == ds::CREATE || q.op == ds::REDO_CREATE) {
            directory[q.file].descriptor = appendRecord(encodePageHalf(q.file, UINT32_MAX, 0, nullptr));
            mustFlush = true;
        } else if (q.op == ds::UNLINK) {
            auto it = directory.lower_bound({q.file.db, q.file.rel, -1});
            while (it != directory.end() && it->first.db == q.file.db && it->first.rel == q.file.rel) {
                if (q.file.fork == -1 || it->first.fork == q.file.fork) {
                    truncateFork(it->second, 0);
                    eraseRecord(it->second.descriptor);
                    it = directory.erase(it);
                } else ++it;
            }
            mustFlush = true;
        } else if (q.op == ds::TRUNCATE) {
            truncateFork(pos->second, q.block);
            mustFlush = true;
        } else if (q.op == ds::READ) {
            auto &pages = pos->second.pages;
            auto page = pages.find(q.block);
            if (page == pages.end()) memset(buffer, 0, ds::PAGE_BYTES);
            else readBlock(q.file, q.block, page->second, buffer);
            if (pageDirtyCount == 0)
                mustFlush = true;
        } else if (q.op == ds::WRITE || q.op == ds::EXTEND) {
            auto &pages = pos->second.pages;
            bool update = pages.count(q.block) != 0;
            auto &pair = pages[q.block];
            for (uint32_t i = 0; i < 2; ++i) {
                auto data = encodePageHalf(q.file, q.block, i, buffer + HALF * i);
                pair[i] = update ? replaceRecord(pair[i], data) : appendRecord(data);
            }
            tx::IncreaseCommandCounter();
            pageDirtyBlocks.insert({q.file, q.block});
            ++pageDirtyCount;
            if (pageDirtyCount >= 64)
                mustFlush = true;
        } else {
            throw std::runtime_error("unsupported page op");
        }
    }
    if (mustFlush)
        flushPageTx();
    return result;
}

// ==================== Dedicated Engine Owner Thread ====================
struct PageCall {
    const ds::Request *req;
    char *buf;
    ds::Response resp;
    bool done;
    bool ok;
};

static std::mutex g_ownerMtx;
static std::condition_variable g_ownerCv;
static std::thread g_ownerThread;
static bool g_engineStarted = false;
static bool g_engineInitDone = false;
static int g_engineInitRc = -1;
static bool g_ownerStop = false;
static PageCall *g_pendingPage = nullptr;
static std::mutex g_pageCallerMtx;
static std::atomic<int> g_attachedSessions{0};

static void ownerThreadMain(std::string storeDir, std::string tenantJson, uint64_t expectedSysId)
{
    bool started = false;
    bool catStarted = false;
    bool relOpen = false;
    bool markersOpen = false;
    try {
        int lockFd = open(storeDir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        require(lockFd >= 0 && flock(lockFd, LOCK_EX | LOCK_NB) == 0, "DStore directory locked by another process");
        g_storeLockFd = lockFd;

        std::string sysPath = storeDir + "/system";
        int idFd = open(sysPath.c_str(), O_RDONLY | O_CLOEXEC);
        require(idFd >= 0 && read(idFd, &systemId, sizeof(systemId)) == sizeof(systemId) &&
                close(idFd) == 0 && systemId != 0, "invalid DStore system identifier");
        if (expectedSysId != 0)
            require(systemId == expectedSysId, "DStore system identifier mismatch");

        startEngineInproc(storeDir.c_str(), tenantJson.c_str());
        started = true;
        openHeap(false, relation, sys, "segment", 16500);
        relOpen = true;
        openHeap(access(storePath("markers").c_str(), F_OK) != 0 && errno == ENOENT,
                 markersHeap, markersSys, "markers", 16504);
        markersOpen = true;
        loadDirectory();
        loadRowCatalogs();
        startCatalogAllocator();
        catStarted = true;

        {
            std::lock_guard<std::mutex> lk(g_ownerMtx);
            g_engineInitRc = 0;
            g_engineInitDone = true;
            g_ownerCv.notify_all();
        }

        // Serve page-mode requests (og_dstore) until shutdown_engine().
        // Flush any batched page-mode write transaction after 2ms of idle so it never
        // leaves an active writer XID (blocking seqlock readers) or pins CsnMgr recycleCsn!
        std::unique_lock<std::mutex> lk(g_ownerMtx);
        while (!g_ownerStop) {
            if (pageTxOpen) {
                g_ownerCv.wait_for(lk, std::chrono::milliseconds(2),
                                   [] { return g_ownerStop || g_pendingPage != nullptr; });
            } else {
                g_ownerCv.wait(lk, [] { return g_ownerStop || g_pendingPage != nullptr; });
            }
            if (g_pendingPage != nullptr) {
                PageCall *pc = g_pendingPage;
                g_pendingPage = nullptr;
                lk.unlock();
                bool ok = true;
                try {
                    pc->resp = processPage(*pc->req, pc->buf);
                } catch (const std::exception &ex) {
                    fprintf(stderr, "DStore inproc page error: %s\n", ex.what());
                    ok = false;
                }
                lk.lock();
                pc->ok = ok;
                pc->done = true;
                g_ownerCv.notify_all();
            } else if (!g_ownerStop && pageTxOpen) {
                lk.unlock();
                try {
                    flushPageTx();
                } catch (const std::exception &ex) {
                    fprintf(stderr, "DStore inproc idle page flush error: %s\n", ex.what());
                }
                lk.lock();
            }
        }
        lk.unlock();

        // Clean shutdown on the exact same thread that ran StartupInstance
        flushPageTx();
        stopCatalogAllocator();
        catStarted = false;
        destroyRowCatalogs();
        directory.clear();
        markersHeap.Destroy();
        markersOpen = false;
        relation.Destroy();
        relOpen = false;
        stopEngineInproc();
        started = false;
        if (g_storeLockFd >= 0) {
            close(g_storeLockFd);
            g_storeLockFd = -1;
        }
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc owner failure: %s (%s)\n", ex.what(), strerror(errno));
        if (catStarted) stopCatalogAllocator();
        if (markersOpen) markersHeap.Destroy();
        if (relOpen) relation.Destroy();
        if (started) stopEngineInproc();
        if (g_storeLockFd >= 0) {
            close(g_storeLockFd);
            g_storeLockFd = -1;
        }
        std::lock_guard<std::mutex> lk(g_ownerMtx);
        g_engineInitRc = -1;
        g_engineInitDone = true;
        g_ownerCv.notify_all();
    }
}

// ==================== Per-Backend Direct In-Process Row Session ====================
struct ActiveSeqScan {
    uint64_t scanId = 0;
    HeapScanHandler *scan = nullptr;
    bool owned = false;
    bool begun = false;
    bool hasOrigSnap = false;
    SnapshotData origSnap{};
    FastPath::FastHeapSeqState fast;
    std::vector<uint8_t> overflow;
    inline bool isOpen() const { return begun || fast.active || !overflow.empty(); }
    void close()
    {
        scanId = 0;
        hasOrigSnap = false;
        fast.Close();
        overflow.clear();
        if (owned && begun && scan) {
            heap::EndScan(scan);
        }
        begun = false;
        if (owned && scan)
            heap::DestroyHeapScanHandler(scan);
        scan = nullptr;
        owned = false;
    }
};

struct InprocSession {
    static constexpr uint32_t MAX_INLINE_SCANS = 8;
    uint64_t id = 0;
    ThreadContext *ownerThrd = nullptr;
    StorageSession *storageSess = nullptr;
    DstoreMemoryContext scratchCtx = nullptr;
    bool runtimeInit = false;
    ThreadCaches caches;
    RowJournal localJournal;
    ActiveSeqScan seqSlots[MAX_INLINE_SCANS];
    std::vector<std::unique_ptr<ActiveSeqScan>> extraSeqScans;
    ActiveIdxScan idxSlots[MAX_INLINE_SCANS];
    std::vector<std::unique_ptr<ActiveIdxScan>> extraIdxScans;
    TxScanCache txScanCache;
    FastPath::VisXidCache visCache;
    FastPath::FastRootCache rootCache;
    FastPath::HeapDescCache heapDescCache;
    FastPath::FastHeapInsertCache heapInsertCache;
    FastPath::FastSmallSeqCache smallSeqCache;
    // 1-slot MRU lookup cache (eliminates TLS + hash lookup on W4/W4b/W5/W11 RO!)
    uint32_t lastLkpDb = 0;
    uint32_t lastLkpIdxRel = 0;
    uint32_t lastLkpHeapRel = 0;
    IndexTreeEntry *lastLkpTe = nullptr;
    TableHeapEntry *lastLkpHe = nullptr;
    FastPath::FastRootCache::Slot *lastLkpRslot = nullptr;
    // 1-slot MRU insert cache (eliminates TLS + hash lookups on W3a/W3b!)
    uint32_t lastInsDb = 0;
    uint32_t lastInsRel = 0;
    uint32_t lastInsNidx = 0;
    TableHeapEntry *lastInsHe = nullptr;
    uint32_t lastInsIdxRels[4]{};
    IndexTreeEntry *lastInsIdxEntries[4]{};
    // 1-slot MRU update cache (eliminates TLS + hash lookup on W8a/W8b/W9/W11 RW!)
    uint32_t lastUpdDb = 0;
    uint32_t lastUpdRel = 0;
    TableHeapEntry *lastUpdHe = nullptr;
    int lastIsoLevel = 0;
    bool txOpen = false;
    bool txBlock = false;
    bool txPureRO = false;
    bool hasPendingSeq = false;
    bool hasPendingIdx = false;
    uint32_t roReuseCount = 0;
    uint32_t scratchOps = 0;
    uint64_t roSnapWriteGen = 0;
    uint64_t lastSnapWriteGen = 0;
    uint32_t cid = UINT32_MAX;
    bool ownsDecisionLock = false;

    bool hasOpenSeqScanRaw() const
    {
        for (uint32_t i = 0; i < MAX_INLINE_SCANS; ++i)
            if (seqSlots[i].isOpen())
                return true;
        for (const auto &p : extraSeqScans)
            if (p && p->isOpen())
                return true;
        return false;
    }

    inline bool hasOpenSeqScan() const
    {
        return __builtin_expect(hasPendingSeq, 0) && hasOpenSeqScanRaw();
    }

    bool hasOtherOpenSeqScan(const ActiveSeqScan *self) const
    {
        if (__builtin_expect(!hasPendingSeq, 1))
            return false;
        for (uint32_t i = 0; i < MAX_INLINE_SCANS; ++i)
            if (&seqSlots[i] != self && seqSlots[i].isOpen())
                return true;
        for (const auto &p : extraSeqScans)
            if (p.get() != self && p && p->isOpen())
                return true;
        return false;
    }

    bool hasOpenIdxScanRaw() const
    {
        for (uint32_t i = 0; i < MAX_INLINE_SCANS; ++i)
            if (idxSlots[i].isOpen())
                return true;
        for (const auto &p : extraIdxScans)
            if (p && p->isOpen())
                return true;
        return false;
    }

    inline bool hasOpenIdxScan() const
    {
        return __builtin_expect(hasPendingIdx, 0) && hasOpenIdxScanRaw();
    }

    bool hasOtherOpenIdxScan(const ActiveIdxScan *self) const
    {
        if (__builtin_expect(!hasPendingIdx, 1))
            return false;
        for (uint32_t i = 0; i < MAX_INLINE_SCANS; ++i)
            if (&idxSlots[i] != self && idxSlots[i].isOpen())
                return true;
        for (const auto &p : extraIdxScans)
            if (p.get() != self && p && p->isOpen())
                return true;
        return false;
    }

    ActiveSeqScan *findSeqScan(uint64_t sid)
    {
        if (sid == 0)
            return &seqSlots[0];
        if (likely(seqSlots[0].scanId == sid))
            return &seqSlots[0];
        for (uint32_t i = 1; i < MAX_INLINE_SCANS; ++i)
            if (seqSlots[i].scanId == sid)
                return &seqSlots[i];
        for (auto &p : extraSeqScans)
            if (p && p->scanId == sid)
                return p.get();
        return nullptr;
    }

    ActiveSeqScan &acquireSeqScan(uint64_t sid)
    {
        if (sid == 0) {
            seqSlots[0].scanId = 0;
            return seqSlots[0];
        }
        if (ActiveSeqScan *existing = findSeqScan(sid))
            return *existing;
        for (uint32_t i = 0; i < MAX_INLINE_SCANS; ++i) {
            if (!seqSlots[i].isOpen()) {
                seqSlots[i].scanId = sid;
                return seqSlots[i];
            }
        }
        for (auto &p : extraSeqScans) {
            if (p && !p->isOpen()) {
                p->scanId = sid;
                return *p;
            }
        }
        extraSeqScans.emplace_back(new ActiveSeqScan());
        extraSeqScans.back()->scanId = sid;
        return *extraSeqScans.back();
    }

    void closeSeqScan(uint64_t sid)
    {
        if (ActiveSeqScan *s = findSeqScan(sid))
            s->close();
        if (hasPendingSeq)
            hasPendingSeq = hasOpenSeqScanRaw();
    }

    ActiveIdxScan *findIdxScan(uint64_t sid)
    {
        if (sid == 0)
            return &idxSlots[0];
        if (likely(idxSlots[0].scanId == sid))
            return &idxSlots[0];
        for (uint32_t i = 1; i < MAX_INLINE_SCANS; ++i)
            if (idxSlots[i].scanId == sid)
                return &idxSlots[i];
        for (auto &p : extraIdxScans)
            if (p && p->scanId == sid)
                return p.get();
        return nullptr;
    }

    ActiveIdxScan &acquireIdxScan(uint64_t sid)
    {
        if (sid == 0) {
            idxSlots[0].scanId = 0;
            return idxSlots[0];
        }
        if (ActiveIdxScan *existing = findIdxScan(sid))
            return *existing;
        for (uint32_t i = 0; i < MAX_INLINE_SCANS; ++i) {
            if (!idxSlots[i].isOpen()) {
                idxSlots[i].scanId = sid;
                return idxSlots[i];
            }
        }
        for (auto &p : extraIdxScans) {
            if (p && !p->isOpen()) {
                p->scanId = sid;
                return *p;
            }
        }
        extraIdxScans.emplace_back(new ActiveIdxScan());
        extraIdxScans.back()->scanId = sid;
        return *extraIdxScans.back();
    }

    void closeIdxScan(uint64_t sid)
    {
        if (ActiveIdxScan *s = findIdxScan(sid))
            s->close();
        if (hasPendingIdx)
            hasPendingIdx = hasOpenIdxScanRaw();
    }

    void closeAllScansRaw()
    {
        for (uint32_t i = 0; i < MAX_INLINE_SCANS; ++i) {
            seqSlots[i].close();
            idxSlots[i].close();
        }
        for (auto &p : extraSeqScans)
            if (p) p->close();
        for (auto &p : extraIdxScans)
            if (p) p->close();
        hasPendingSeq = false;
        hasPendingIdx = false;
    }

    void closeActiveScans()
    {
        bool needScope = hasOpenSeqScan() || hasOpenIdxScan() || txScanCache.hasOpenHeapScan();
        if (__builtin_expect(needScope, 0)) {
            if (txOpen) {
                AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                closeAllScansRaw();
                txScanCache.destroy();
            } else {
                closeAllScansRaw();
            }
        } else if (txOpen) {
            txScanCache.bumpSnapshot();
        }
    }

    void startTx(uint32_t flags, bool isRO)
    {
        uint64_t t0 = g_prof ? profNowNs() : 0;
        bool rr = (flags & ds::FLAG_ISO_RR) != 0;
        bool pureAuto = (flags & ds::FLAG_PURE_AUTO) != 0;
        if (__builtin_expect(!localJournal.changes.empty() || !localJournal.payload.empty() ||
                             !localJournal.savepoints.empty() || localJournal.skipCapture ||
                             localJournal.redo != nullptr, 0)) {
            localJournal.reset();
        }
        int wantIso = rr ? 2 : 1;
        if (__builtin_expect(lastIsoLevel != wantIso, 0)) {
            tx::SetIsolationLevel(wantIso);
            lastIsoLevel = wantIso;
        }
        if (pureAuto && !rr) {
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
        uint64_t curWriteGen = FastPath::GetWriteCommitGen();
        if (isRO)
            roSnapWriteGen = curWriteGen;
        lastSnapWriteGen = curWriteGen;
        tx::ResetSnapshotCsn();
        CHECK_DS(tx::SetSnapShot());
        txOpen = true;
        cid = UINT32_MAX;
        if (g_prof) {
            g_profData.startTxCalls.fetch_add(1, std::memory_order_relaxed);
            g_profData.nsStartTx.fetch_add(profNowNs() - t0, std::memory_order_relaxed);
        }
    }

    void endTx(bool commit, bool syncOff)
    {
        uint64_t t0 = g_prof ? profNowNs() : 0;
        bool wasWrite = !txPureRO;
        closeActiveScans();
        uint64_t t1 = g_prof ? profNowNs() : 0;
        if (!txOpen)
            return;
        if (commit) {
            bool wantSync = !syncOff;
            bool fastWal = FastPath::IsEnabled();
            if (wantSync) {
                FastPath::SetThreadSyncOffCommit(false);
                if (!fastWal) {
                    g_syncOnInFlight.fetch_add(1, std::memory_order_acq_rel);
                    g_storageInstance->GetGuc()->synchronousCommit = true;
                }
            } else {
                FastPath::SetThreadSyncOffCommit(true);
                if (!fastWal && g_syncOnInFlight.load(std::memory_order_acquire) == 0)
                    g_storageInstance->GetGuc()->synchronousCommit = false;
            }
            if (txBlock)
                CHECK_DS(tx::EndTrxBlock());
            FastPath::ClearLastCommittedXid();
            RetStatus commitRc = tx::CommitTrxCommand();
            CHECK_DS(commitRc);
            uint64_t committedXid = UINT64_MAX;
            CommitSeqNo committedCsn = 0;
            if (FastPath::ConsumeLastCommittedXid(committedXid, committedCsn)) {
                visCache.RecordCommitted(committedXid, committedCsn);
            }
            if (g_prof) {
                uint64_t t2 = profNowNs();
                g_profData.endTxCalls.fetch_add(1, std::memory_order_relaxed);
                g_profData.nsCloseScans.fetch_add(t1 - t0, std::memory_order_relaxed);
                g_profData.nsCommitCmd.fetch_add(t2 - t1, std::memory_order_relaxed);
            }
            FastPath::SetThreadSyncOffCommit(false);
            if (!fastWal) {
                if (wantSync)
                    g_syncOnInFlight.fetch_sub(1, std::memory_order_acq_rel);
                else
                    g_storageInstance->GetGuc()->synchronousCommit = true;
            }
            if (wasWrite)
                FastPath::BumpWriteCommitGen();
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
        if (__builtin_expect(!localJournal.changes.empty() || !localJournal.payload.empty() ||
                             !localJournal.savepoints.empty() || localJournal.skipCapture ||
                             localJournal.redo != nullptr, 0)) {
            localJournal.reset();
        }
    }
};

static void runSeqScanChunkIO(RowIOBuf &io, ActiveSeqScan &active, TxScanCache &txCache,
                              bool first, bool allowCache, const ds::RowCommand &q)
{
    if (first) {
        uint64_t savedScanId = active.scanId;
        active.close();
        active.scanId = savedScanId;
        TableHeapEntry *he = getTableHeap(q.db, q.rel, false);
        if (!he) {
            io.resp_len = 0;
            io.resp_more = 0;
            io.reply = {0, 0, 0};
            return;
        }
        auto snap = thrd->GetActiveTransaction()->GetSnapshot();
        if (allowCache) {
            active.scan = txCache.getHeap(he, snap);
            active.owned = false;
            heap::ReScan(active.scan);
            active.begun = true;
        } else {
            active.scan = heap::CreateHeapScanHandler(&he->relData);
            require(active.scan != nullptr, "seq scan create");
            active.owned = true;
            CHECK_DS(heap::BeginScan(active.scan, snap));
            active.begun = true;
        }
    }
    if (!active.begun && active.overflow.empty()) {
        io.resp_len = 0;
        io.resp_more = 0;
        io.reply = {0, 0, 0};
        return;
    }
    uint32_t pos = 0;
    uint32_t maxChunk = io.resp_cap;
    if (!active.overflow.empty()) {
        require(active.overflow.size() <= maxChunk, "seq overflow exceeds resp");
        memcpy(io.resp_data, active.overflow.data(), active.overflow.size());
        pos = static_cast<uint32_t>(active.overflow.size());
        active.overflow.clear();
    }
    bool more = false;
    FailureInfo failure;
    uint32_t targetChunk = (maxChunk < 256 * 1024u) ? maxChunk : (256 * 1024u);
    while (active.begun) {
        auto tuple = heap::SeqScan(active.scan, &failure);
        if (!tuple)
            break;
        if (!packHeapTupleIntoBuf(tuple, io.resp_data, maxChunk, pos, &active.overflow)) {
            more = true;
            break;
        }
        if (pos >= targetChunk) {
            more = true;
            break;
        }
    }
    require(failure.reason == HeapHandlerFailureReason::UNKNOWN, "SeqScan row failure");
    if (!more)
        active.close();
    io.resp_len = pos;
    io.resp_more = more ? 1u : 0u;
    io.reply = {0, pos, 0};
}

static void runFetchSingleIO(RowIOBuf &io, TxScanCache &txCache, const ds::RowCommand &q)
{
    TableHeapEntry *he = getTableHeap(q.db, q.rel, false);
    if (!he) {
        io.resp_len = 0;
        io.reply = {0, 0, 0};
        return;
    }
    HeapScanHandler *hscan = txCache.getHeap(he, thrd->GetActiveTransaction()->GetSnapshot());
    ItemPointerData tid(q.tid);
    HeapTuple *tup = heap::FetchTuple(hscan, tid);
    uint32_t pos = 0;
    if (tup)
        packHeapTupleIntoBuf(tup, io.resp_data, io.resp_cap, pos);
    io.resp_len = pos;
    io.resp_more = 0;
    io.reply = {tup ? tid.m_placeHolder : 0, pos, 0};
}

static void runInsertFusedIO(RowIOBuf &io, const ds::RowCommand &q)
{
    uint32_t nidx = q.param & 0xFFFFu;
    uint32_t hdrBytes = nidx * sizeof(ds::IndexKeySpec);
    require(io.req_len >= hdrBytes, "insert_fused hdr");
    const auto *specs = reinterpret_cast<const ds::IndexKeySpec *>(io.req_data);
    const char *tupData = reinterpret_cast<const char *>(io.req_data + hdrBytes);
    uint32_t tupLen = io.req_len - hdrBytes;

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
            io.resp_len = 0;
            io.reply = {0, 0, rc};
            return;
        }
    }
    io.resp_len = 0;
    io.reply = {tid.m_placeHolder, 0, 0};
}

static void runInsertBatchIO(RowIOBuf &io, TxScanCache &txCache, const ds::RowCommand &q)
{
    uint32_t nrows = q.param & 0xFFFFu;
    if (nrows == 0) {
        io.resp_len = 0;
        io.reply = {0, 0, 0};
        return;
    }
    TableHeapEntry *he = getTableHeap(q.db, q.rel, true);
    bool deferIdx = false;
    if ((q.param & ds::FLAG_DEFER_IDX) != 0 && he->isFreshEmpty) {
        deferIdx = true;
    } else if (he->isFreshEmpty) {
        he->isFreshEmpty = false;
        pthread_rwlock_wrlock(&g_catRwLock);
        auto it = g_tableHeapMeta.find(he->key);
        if (it != g_tableHeapMeta.end())
            it->second.hasCommittedData = true;
        pthread_rwlock_unlock(&g_catRwLock);
    }
    CommandId curCid = tx::GetCurCid();
    const uint8_t *p = io.req_data;
    const uint8_t *end = io.req_data + io.req_len;

    struct BatchItem {
        const char *tupData;
        uint32_t tupLen;
        uint32_t nidx;
        const ds::IndexKeySpec *specs;
        HeapTuple *dstoreTup;
    };
    BatchItem items[512];
    HeapTuple *tupPtrs[512];
    require(nrows <= 512, "insert_batch limit");

    uint64_t tp0 = g_prof ? profNowNs() : 0;
    StackHeapTuple singleStack;
    if (nrows == 1) {
        require(p + sizeof(ds::BatchInsertRowHdr) <= end, "batch row hdr");
        ds::BatchInsertRowHdr rh;
        memcpy(&rh, p, sizeof(rh));
        p += sizeof(rh);
        uint32_t idxBytes = rh.nidx * sizeof(ds::IndexKeySpec);
        require(p + idxBytes + rh.tup_len <= end, "batch row payload");
        items[0].specs = reinterpret_cast<const ds::IndexKeySpec *>(p);
        p += idxBytes;
        items[0].tupData = reinterpret_cast<const char *>(p);
        items[0].tupLen = rh.tup_len;
        items[0].nidx = rh.nidx;
        items[0].dstoreTup = singleStack.init(items[0].tupData, items[0].tupLen);
        tupPtrs[0] = items[0].dstoreTup;
    } else {
        // Zero-alloc contiguous slab for multi-row batch HeapTuples (eliminates 50k FormHeapTuple allocs!)
        static thread_local std::vector<uint8_t> tl_batchSlab;
        const uint32_t hdrOff = HeapDiskTuple::GetValuesOffset(1, false, false, false);
        uint32_t slabNeed = 0;
        const uint8_t *scanP = p;
        for (uint32_t i = 0; i < nrows; ++i) {
            require(scanP + sizeof(ds::BatchInsertRowHdr) <= end, "batch row hdr");
            ds::BatchInsertRowHdr rh;
            memcpy(&rh, scanP, sizeof(rh));
            scanP += sizeof(rh);
            uint32_t idxBytes = rh.nidx * sizeof(ds::IndexKeySpec);
            require(scanP + idxBytes + rh.tup_len <= end, "batch row payload");
            items[i].specs = reinterpret_cast<const ds::IndexKeySpec *>(scanP);
            scanP += idxBytes;
            items[i].tupData = reinterpret_cast<const char *>(scanP);
            items[i].tupLen = rh.tup_len;
            items[i].nidx = rh.nidx;
            scanP += align8(rh.tup_len);
            slabNeed += align8(static_cast<uint32_t>(sizeof(HeapTuple))) + align8(hdrOff + static_cast<uint32_t>(VARHDRSZ) + rh.tup_len);
        }
        if (tl_batchSlab.size() < slabNeed)
            tl_batchSlab.resize(std::max<size_t>(slabNeed, 128u * 1024u));
        uint8_t *slabPtr = tl_batchSlab.data();
        const uint32_t htStride = align8(static_cast<uint32_t>(sizeof(HeapTuple)));
        for (uint32_t i = 0; i < nrows; ++i) {
            uint32_t len = items[i].tupLen;
            uint32_t varLen = static_cast<uint32_t>(VARHDRSZ + len);
            uint32_t diskSize = hdrOff + varLen;
            auto *ht = reinterpret_cast<HeapTuple *>(slabPtr);
            uint8_t *dtMem = slabPtr + htStride;
            memset(dtMem, 0, hdrOff);
            auto *dt = reinterpret_cast<HeapDiskTuple *>(dtMem);
            dt->m_ext_info.m_tuple_info.m_size = static_cast<uint16_t>(diskSize);
            dt->m_info.m_info = 0;
            dt->m_info.val.m_hasVarwidth = 1;
            dt->m_info.val.m_numColumn = 1;
            char *valDst = reinterpret_cast<char *>(dtMem) + hdrOff;
            DstoreSetVarSize(valDst, varLen);
            if (len)
                memcpy(valDst + VARHDRSZ, items[i].tupData, len);
            ht->InitTupleRef(dt, diskSize);
            ht->m_head.datumTypeid = RECORDOID;
            ht->m_head.datumTypmod = -1;
            items[i].dstoreTup = ht;
            tupPtrs[i] = ht;
            slabPtr += htStride + align8(diskSize);
        }
    }
    uint64_t tp1 = g_prof ? profNowNs() : 0;

    bool usedBatch = false;
    auto ih = txCache.getPersistInsertHandler();
    if (nrows >= 2 && ih) {
        // Feed page-sized sub-batches (<= 7300B disk bytes) to heap::BatchInsert so
        // GetBuffer() hits on retry=0 (W1 = 0.075s, 1.60x faster than Ustore!)
        usedBatch = true;
        uint32_t start = 0;
        while (start < nrows) {
            uint32_t chunkDisk = 0;
            uint32_t endIdx = start;
            while (endIdx < nrows) {
                uint32_t need = align8(items[endIdx].tupLen + 36u);
                if (endIdx > start && chunkDisk + need > 7300u)
                    break;
                chunkDisk += need;
                ++endIdx;
                if (chunkDisk >= 7300u)
                    break;
            }
            uint32_t cnt = endIdx - start;
            if (cnt >= 2 && chunkDisk <= 7500u) {
                CHECK_DS(heap::BatchInsert(ih, &he->relData, &tupPtrs[start], static_cast<uint16_t>(cnt), curCid));
                if (TupleInterface::GetCtid(tupPtrs[start]).m_placeHolder == 0) {
                    usedBatch = false;
                    break;
                }
            } else {
                for (uint32_t k = start; k < endIdx; ++k) {
                    HeapInsertContext ictx{};
                    ictx.heapTuple = tupPtrs[k];
                    ictx.cid = curCid;
                    ih->SetHeapRelAndBufMgr(&he->relData);
                    CHECK_DS(ih->Insert(&ictx));
                    tupPtrs[k]->m_head.ctid = ictx.ctid;
                }
            }
            start = endIdx;
        }
    }
    uint64_t tp2 = g_prof ? profNowNs() : 0;

    uint64_t lastTid = 0;
    uint64_t rowTids[512];
    bool cap = !journal->skipCapture;
    if (deferIdx && usedBatch && !cap) {
        lastTid = TupleInterface::GetCtid(tupPtrs[nrows - 1]).m_placeHolder;
    } else {
        if (cap && nrows >= 16) {
            if (journal->changes.capacity() < journal->changes.size() + nrows * 3)
                journal->changes.reserve(std::max<size_t>(4096, journal->changes.size() * 2 + nrows * 3));
            if (journal->payload.capacity() < journal->payload.size() + io.req_len)
                journal->payload.reserve(std::max<size_t>(512 * 1024, journal->payload.size() * 2 + io.req_len));
        }
        for (uint32_t i = 0; i < nrows; ++i) {
            ItemPointerData tid;
            if (usedBatch) {
                tid = TupleInterface::GetCtid(tupPtrs[i]);
            } else if (ih) {
                HeapInsertContext ictx{};
                ictx.heapTuple = tupPtrs[i];
                ictx.cid = curCid;
                ih->SetHeapRelAndBufMgr(&he->relData);
                CHECK_DS(ih->Insert(&ictx));
                tid = ictx.ctid;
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
    }
    uint64_t tp3 = g_prof ? profNowNs() : 0;

    uint32_t maxIdx = deferIdx ? 0u : items[0].nidx;
    bool uniformIdx = (maxIdx > 0);
    if (!deferIdx && uniformIdx) {
        for (uint32_t i = 1; i < nrows; ++i) {
            if (items[i].nidx != maxIdx) { uniformIdx = false; break; }
        }
    }
    if (!deferIdx && uniformIdx) {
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
                auto res = IndexInterface::Insert(common, false, base.isUnique, &unique);
                if (!unique) {
                    io.resp_len = 0;
                    io.reply = {0, 0, ds::ROW_ERR_UNIQUE};
                    return;
                }
                CHECK_DS(res);
                if (cap) {
                    ds::RowCommand jc{rowTids[i], ds::INDEX_ADD, q.db, idxRel, 0, sizeof(sp.key), sp.flags};
                    journal->capture(jc, rowTids[i], reinterpret_cast<const char *>(&sp.key), sizeof(sp.key));
                }
            }
        }
    } else if (!deferIdx) {
        for (uint32_t i = 0; i < nrows; ++i) {
            for (uint32_t j = 0; j < items[i].nidx; ++j) {
                int rc = applyIndexOp(q.db, items[i].specs[j].idx_rel, ds::INDEX_ADD, rowTids[i],
                                      items[i].specs[j].key, items[i].specs[j].flags, cap);
                if (rc != 0) {
                    io.resp_len = 0;
                    io.reply = {0, 0, rc};
                    return;
                }
            }
        }
    }
    if (g_prof) {
        uint64_t tp4 = profNowNs();
        g_profData.batchCalls.fetch_add(1, std::memory_order_relaxed);
        g_profData.batchRows.fetch_add(nrows, std::memory_order_relaxed);
        if (usedBatch) g_profData.batchUsed.fetch_add(1, std::memory_order_relaxed);
        if (deferIdx) g_profData.batchDefer.fetch_add(1, std::memory_order_relaxed);
        g_profData.nsFormRaw.fetch_add(tp1 - tp0, std::memory_order_relaxed);
        g_profData.nsBatchIns.fetch_add(tp2 - tp1, std::memory_order_relaxed);
        g_profData.nsHeapIns.fetch_add(tp3 - tp2, std::memory_order_relaxed);
        g_profData.nsIdxIns.fetch_add(tp4 - tp3, std::memory_order_relaxed);
    }
    io.resp_len = 0;
    io.reply = {lastTid, deferIdx ? 1u : 0u, 0};
}

static void runUpdateFusedIO(RowIOBuf &io, TxScanCache &txCache, const ds::RowCommand &q)
{
    uint64_t tu0 = g_prof ? profNowNs() : 0;
    uint32_t nidx = q.param & 0xFFFFu;
    bool epq = (q.param & 0x10000u) != 0;
    uint32_t hdrBytes = nidx * sizeof(ds::IndexUpdateSpec);
    require(io.req_len >= hdrBytes, "update_fused hdr");
    const auto *specs = reinterpret_cast<const ds::IndexUpdateSpec *>(io.req_data);
    const char *tupData = reinterpret_cast<const char *>(io.req_data + hdrBytes);
    uint32_t tupLen = io.req_len - hdrBytes;

    TableHeapEntry *he = getTableHeap(q.db, q.rel, false);
    require(he != nullptr, "update missing heap");
    auto snap = thrd->GetActiveTransaction()->GetSnapshot();

    StackHeapTuple stackTup;
    HeapUpdateContext ctx;
    ctx.oldCtid = ItemPointerData(q.tid);
    ctx.newTuple = stackTup.init(tupData, tupLen);
    ctx.hasIndex = false;
    ctx.executedEpq = epq;
    ctx.snapshot = *snap;
    ctx.cid = tx::GetCurCid();
    uint64_t tu1 = g_prof ? profNowNs() : 0;

    HeapUpdateHandler *uh = txCache.getUpdateHandler(he);
    RetStatus result = uh->Update(&ctx);
    uint64_t tu2 = g_prof ? profNowNs() : 0;
    if (result != DSTORE_SUCC) {
        int code = static_cast<int>(ctx.failureInfo.reason);
        if (!code) code = -1;
        io.resp_len = 0;
        io.reply = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
        return;
    }

    uint64_t newRawTid = ctx.newCtid.m_placeHolder;
    bool moved = (newRawTid != q.tid);
    {
        ds::RowCommand jc{q.tid, ds::UPDATE_ROW, q.db, q.rel, q.cid, tupLen, 0};
        journal->capture(jc, newRawTid, tupData, tupLen);
    }

    for (uint32_t i = 0; i < nidx; ++i) {
        bool keyChanged = (specs[i].flags & 0x800u) != 0;
        if (!moved && !keyChanged)
            continue;
        uint32_t oldFlags = (specs[i].flags & 0x100u) | ((specs[i].flags & 0x200u) ? 0x200u : 0u);
        uint32_t newFlags = (specs[i].flags & 0x100u) | ((specs[i].flags & 0x400u) ? 0x200u : 0u);
        applyIndexOp(q.db, specs[i].idx_rel, ds::INDEX_REMOVE, q.tid, specs[i].old_key, oldFlags, true);
        int rc = applyIndexOp(q.db, specs[i].idx_rel, ds::INDEX_ADD, newRawTid, specs[i].new_key, newFlags, true);
        if (rc != 0) {
            io.resp_len = 0;
            io.reply = {0, 0, rc};
            return;
        }
    }
    if (g_prof) {
        uint64_t tu3 = profNowNs();
        g_profData.updCalls.fetch_add(1, std::memory_order_relaxed);
        g_profData.nsUpdForm.fetch_add(tu1 - tu0, std::memory_order_relaxed);
        g_profData.nsUpdExec.fetch_add(tu2 - tu1, std::memory_order_relaxed);
        g_profData.nsUpdIdx.fetch_add(tu3 - tu2, std::memory_order_relaxed);
    }
    io.resp_len = 0;
    io.reply = {newRawTid, 0, 0};
}

static void runDeleteFusedIO(RowIOBuf &io, TxScanCache &txCache, const ds::RowCommand &q)
{
    uint32_t nidx = q.param & 0xFFFFu;
    bool epq = (q.param & 0x10000u) != 0;
    uint32_t hdrBytes = nidx * sizeof(ds::IndexKeySpec);
    require(io.req_len >= hdrBytes, "delete_fused hdr");
    const auto *specs = reinterpret_cast<const ds::IndexKeySpec *>(io.req_data);

    TableHeapEntry *he = getTableHeap(q.db, q.rel, false);
    require(he != nullptr, "delete missing heap");
    auto snap = thrd->GetActiveTransaction()->GetSnapshot();

    HeapDeleteContext ctx;
    ctx.ctid = ItemPointerData(q.tid);
    ctx.executedEpq = epq;
    ctx.snapshot = *snap;
    ctx.cid = tx::GetCurCid();

    HeapUpdateHandler *dh = txCache.getUpdateHandler(he);
    RetStatus result = dh->Delete(&ctx);
    if (result != DSTORE_SUCC) {
        int code = static_cast<int>(ctx.failureInfo.reason);
        if (!code) code = -1;
        io.resp_len = 0;
        io.reply = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
        return;
    }
    {
        ds::RowCommand jc{q.tid, ds::DELETE_ROW, q.db, q.rel, q.cid, 0, 0};
        journal->capture(jc, q.tid, "", 0);
    }
    for (uint32_t i = 0; i < nidx; ++i) {
        applyIndexOp(q.db, specs[i].idx_rel, ds::INDEX_REMOVE, q.tid, specs[i].key, specs[i].flags, true);
    }
    io.resp_len = 0;
    io.reply = {q.tid, 0, 0};
}

static void runLockOrNewestIO(RowIOBuf &io, const ds::RowCommand &q)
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
        ctx.needRetTup = true;
        RetStatus ret = heap::LockUnchangedTuple(&he->relData, &ctx);
        if (ret != DSTORE_SUCC) {
            int code = static_cast<int>(ctx.failureInfo.reason);
            if (!code) code = -1;
            io.resp_len = 0;
            io.reply = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
            return;
        }
        uint32_t pos = 0;
        if (ctx.retTup)
            packHeapTupleIntoBuf(ctx.retTup, io.resp_data, io.resp_cap, pos);
        io.resp_len = pos;
        io.reply = {q.tid, pos, 0};
    } else {
        ctx.needRetTup = true;
        RetStatus ret = heap::LockNewestTuple(&he->relData, &ctx);
        if (ret == DSTORE_SUCC && ctx.retTup) {
            uint32_t pos = 0;
            packHeapTupleIntoBuf(ctx.retTup, io.resp_data, io.resp_cap, pos);
            io.resp_len = pos;
            io.reply = {TupleInterface::GetCtid(ctx.retTup).m_placeHolder, pos, 0};
        } else if (ctx.failureInfo.reason == HeapHandlerFailureReason::DELETED) {
            io.resp_len = 0;
            io.reply = {0, 0, 0};
        } else {
            throw std::runtime_error("cannot lock newest row");
        }
    }
}

// ==================== C-ABI API Implementation ====================
extern "C" {

static int api_init_engine(const char *store_dir, const char *tenant_json, uint64_t expected_system_id)
{
    if (!store_dir || !tenant_json)
        return -1;
    std::unique_lock<std::mutex> lk(g_ownerMtx);
    if (g_engineStarted) {
        g_ownerCv.wait(lk, [] { return g_engineInitDone; });
        return g_engineInitRc;
    }
    g_engineStarted = true;
    g_engineInitDone = false;
    g_engineInitRc = -1;
    g_ownerStop = false;
    g_ownerThread = std::thread(ownerThreadMain, std::string(store_dir), std::string(tenant_json), expected_system_id);
    g_ownerCv.wait(lk, [] { return g_engineInitDone; });
    int rc = g_engineInitRc;
    if (rc != 0) {
        lk.unlock();
        if (g_ownerThread.joinable()) g_ownerThread.join();
        lk.lock();
        g_engineStarted = false;
        g_engineInitDone = false;
    }
    return rc;
}

static void api_shutdown_engine(void)
{
    std::unique_lock<std::mutex> lk(g_ownerMtx);
    if (!g_engineStarted || g_ownerStop)
        return;
    g_ownerStop = true;
    g_ownerCv.notify_all();
    lk.unlock();
    if (g_ownerThread.joinable())
        g_ownerThread.join();
    lk.lock();
    g_engineStarted = false;
    g_engineInitDone = false;
}

static void *api_attach_session(void)
{
    auto *sess = new InprocSession();
    sess->id = serial++;
    try {
        CHECK_DS(instance->CreateThreadAndRegister(g_defaultPdbId, false, "OgBackend"));
        sess->ownerThrd = thrd;
        sess->storageSess = CreateStorageSession(sess->id);
        require(sess->storageSess != nullptr, "inproc create storage session");
        thrd->AttachSessionToThread(sess->storageSess);
        CHECK_DS(thrd->InitTransactionRuntime(g_defaultPdbId, nullptr, nullptr));
        sess->runtimeInit = true;
        sess->scratchCtx = DstoreAllocSetContextCreate(
            thrd->GetSessionMemoryCtx(), "OgScratch", 8192, 8192, 65536);
        tl_cache = &sess->caches;
        journal = &sess->localJournal;
        g_attachedSessions.fetch_add(1, std::memory_order_relaxed);
        return sess;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc attach failed: %s\n", ex.what());
        tl_cache = nullptr;
        journal = nullptr;
        if (sess->storageSess) thrd->DetachSessionFromThread();
        if (thrd) instance->UnregisterThread();
        if (sess->storageSess) CleanUpSession(sess->storageSess);
        delete sess;
        return nullptr;
    }
}

static void api_detach_session(void *handle)
{
    if (!handle)
        return;
    auto *sess = static_cast<InprocSession *>(handle);
    tl_cache = &sess->caches;
    journal = &sess->localJournal;
    try {
        sess->closeActiveScans();
        if (sess->txOpen)
            sess->endTx(false, false);
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc detach cleanup warning: %s\n", ex.what());
        if (sess->runtimeInit && !tx::TrxIsDefault())
            (void)tx::AbortTrx(true);
    }
    if (sess->ownsDecisionLock) {
        sess->ownsDecisionLock = false;
        decision.unlock();
    }
    sess->txScanCache.destroyPersistHandlers();
    if (sess->scratchCtx) {
        DstoreMemoryContextDelete(sess->scratchCtx);
        sess->scratchCtx = nullptr;
    }
    sess->caches.destroy();
    tl_cache = nullptr;
    journal = nullptr;
    if (sess->storageSess) thrd->DetachSessionFromThread();
    if (thrd) instance->UnregisterThread();
    if (sess->storageSess) CleanUpSession(sess->storageSess);
    delete sess;
    g_attachedSessions.fetch_sub(1, std::memory_order_relaxed);
}

static int api_check_pending_xid(void *handle, uint64_t *out_xid)
{
    if (!handle || !out_xid)
        return -1;
    *out_xid = 0;
    auto *sess = static_cast<InprocSession *>(handle);
    tl_cache = &sess->caches;
    journal = &sess->localJournal;
    try {
        std::lock_guard<std::mutex> fence(decision);
        if (!pending())
            return 0;
        *out_xid = readDecision();
        return 1;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc check_pending error: %s\n", ex.what());
        return -1;
    }
}

static int api_resolve_pending_xid(void *handle, uint64_t xid, int commit)
{
    if (!handle)
        return -1;
    auto *sess = static_cast<InprocSession *>(handle);
    tl_cache = &sess->caches;
    journal = &sess->localJournal;
    try {
        std::lock_guard<std::mutex> fence(decision);
        if (!pending())
            return 0;
        uint64_t fileXid = readDecision();
        require(fileXid == xid, "pending XID mismatch");
        begin();
        bool applied = hasMarker(xid);
        CHECK_DS(tx::CommitTrxCommand());
        require(!applied || commit != 0, "inconsistent commit decision");
        if (!applied && commit != 0) {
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
        fprintf(stderr, "RowResolve(inproc) xid=%lu commit=%d already_applied=%d operations=%zu\n",
                xid, commit != 0, applied, journal->changes.size());
        endDecision();
        journal->reset();
        return 0;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc resolve error: %s\n", ex.what());
        return -1;
    }
}

static int api_insert_row_fast(void *handle,
                               uint32_t db, uint32_t rel, uint32_t cid, uint32_t flags,
                               const ds::IndexKeySpec *specs, uint32_t nidx,
                               const void *encoded_tup, uint32_t tup_len,
                               ds::RowReply *out_reply);

static int api_exec_row(void *handle,
                        const ds::RowCommand *cmd,
                        const void *req_buf, uint32_t req_len,
                        void *resp_buf, uint32_t resp_cap,
                        ds::RowReply *out_reply,
                        uint32_t *out_resp_len,
                        uint32_t *out_resp_more)
{
    if (!handle || !cmd || !out_reply)
        return -1;
    auto *sess = static_cast<InprocSession *>(handle);
    tl_cache = &sess->caches;
    journal = &sess->localJournal;

    RowIOBuf io{
        static_cast<const uint8_t *>(req_buf),
        req_len,
        static_cast<uint8_t *>(resp_buf),
        resp_cap,
        0,
        0,
        {0, 0, 0}
    };
    const ds::RowCommand &q = *cmd;
    uint32_t hiFlags = q.param & ds::FLAG_MASK_HIGH;

    try {
        if (q.op == ds::COMMIT_RO) {
            sess->endTx(true, true);
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }
        if (q.op == ds::COMMIT_PURE) {
            sess->endTx(true, (hiFlags & ds::FLAG_SYNC_OFF) != 0);
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }
        if (q.op == ds::STAGE) {
            sess->closeActiveScans();
            decision.lock();
            sess->ownsDecisionLock = true;
            stage(q.tid);
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }
        if (q.op == ds::COMMIT_TX || q.op == ds::ABORT_TX || q.op == ds::ABORT_KEEP) {
            sess->endTx(q.op == ds::COMMIT_TX, false);
            if (sess->ownsDecisionLock) {
                endDecision();
                sess->ownsDecisionLock = false;
                decision.unlock();
            }
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }
        if (q.op == ds::SCAN_CLOSE) {
            if (sess->txOpen) {
                AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                sess->closeSeqScan(q.tid);
            } else {
                sess->closeSeqScan(q.tid);
            }
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }
        if (q.op == ds::INDEX_LOOKUP_CLOSE) {
            if (sess->txOpen) {
                AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                sess->closeIdxScan(q.tid);
            } else {
                sess->closeIdxScan(q.tid);
            }
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }

        // Single-row INSERT_BATCH fast path (covers explicit-txn single inserts too!)
        if (q.op == ds::INSERT_BATCH && (q.param & ~ds::FLAG_MASK_HIGH) == 1u &&
            (hiFlags & ds::FLAG_DEFER_IDX) == 0u && io.req_data != nullptr &&
            io.req_len >= sizeof(ds::BatchInsertRowHdr)) {
            ds::BatchInsertRowHdr rh;
            memcpy(&rh, io.req_data, sizeof(rh));
            size_t specsBytes = static_cast<size_t>(rh.nidx) * sizeof(ds::IndexKeySpec);
            if (sizeof(rh) + specsBytes + rh.tup_len <= io.req_len) {
                const auto *specs = reinterpret_cast<const ds::IndexKeySpec *>(
                    static_cast<const uint8_t *>(io.req_data) + sizeof(rh));
                const void *encTup = static_cast<const uint8_t *>(io.req_data) + sizeof(rh) + specsBytes;
                if (out_resp_len) *out_resp_len = 0;
                if (out_resp_more) *out_resp_more = 0;
                return api_insert_row_fast(handle, q.db, q.rel, q.cid, hiFlags,
                                           specs, rh.nidx, encTup, rh.tup_len, out_reply);
            }
        }

        bool isReadOp = (q.op == ds::INDEX_LOOKUP_ROWS || q.op == ds::INDEX_LOOKUP_MORE ||
                         q.op == ds::SCAN || q.op == ds::SCAN_MORE || q.op == ds::FETCH);
        if (!isReadOp)
            sess->txPureRO = false;

        if (!sess->txOpen || (hiFlags & ds::FLAG_BEGIN_TX)) {
            bool wantPureRO = isReadOp && (hiFlags & ds::FLAG_PURE_AUTO) && !(hiFlags & ds::FLAG_ISO_RR);
            if (sess->txOpen && sess->txPureRO && wantPureRO && sess->roReuseCount < 65536) {
                if (sess->hasOpenSeqScan() || sess->hasOpenIdxScan()) {
                    AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                    sess->closeAllScansRaw();
                }
                uint64_t curWriteGen = FastPath::GetWriteCommitGen();
                if (curWriteGen != sess->roSnapWriteGen) {
                    sess->roSnapWriteGen = curWriteGen;
                    sess->lastSnapWriteGen = curWriteGen;
                    tx::ResetSnapshotCsn();
                    CHECK_DS(tx::SetSnapShot());
                    sess->txScanCache.bumpSnapshot();
                }
                ++sess->roReuseCount;
                sess->cid = q.cid;
            } else {
                if (sess->txOpen)
                    sess->endTx(true, true);
                sess->startTx(hiFlags, wantPureRO);
                sess->cid = q.cid;
            }
        }

        if (q.op == ds::SAVE || q.op == ds::ROLLBACK_TO || q.op == ds::RELEASE_SAVE) {
            require(sess->txBlock, "savepoint requires tx block");
            if (sess->cid != UINT32_MAX) {
                CHECK_DS(tx::CommitTrxCommand());
                CHECK_DS(tx::StartTrxCommand());
                sess->txScanCache.bumpSnapshot();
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
            sess->cid = UINT32_MAX;
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }

        if (sess->cid != q.cid) {
            if (sess->cid != UINT32_MAX) {
                if (sess->txBlock) {
                    CHECK_DS(tx::CommitTrxCommand());
                    CHECK_DS(tx::StartTrxCommand());
                } else {
                    tx::IncreaseCommandCounter();
                }
                sess->txScanCache.bumpSnapshot();
            }
            sess->lastSnapWriteGen = FastPath::GetWriteCommitGen();
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            sess->cid = q.cid;
        } else if ((q.param & ds::FLAG_REFRESH_SNAP) != 0) {
            uint64_t curWriteGen = FastPath::GetWriteCommitGen();
            if (curWriteGen != sess->lastSnapWriteGen) {
                sess->lastSnapWriteGen = curWriteGen;
                tx::ResetSnapshotCsn();
                CHECK_DS(tx::SetSnapShot());
                sess->txScanCache.bumpSnapshot();
            }
        }

        if (q.op == ds::PING_BIND || q.op == ds::OPEN) {
            *out_reply = {0, 0, 0};
            if (out_resp_len) *out_resp_len = 0;
            if (out_resp_more) *out_resp_more = 0;
            return 0;
        }

        // Wave 12B/13B: direct zero-copy INDEX_LOOKUP_ROWS fast path BEFORE AutoMemCxtSwitch & Snapshot copy!
        if (q.op == ds::INDEX_LOOKUP_ROWS && !(hiFlags & ds::FLAG_FRESH) &&
            io.req_len >= sizeof(ds::LookupRowsHdr)) {
            ds::LookupRowsHdr lhdr;
            memcpy(&lhdr, io.req_data, sizeof(lhdr));
            if (lhdr.nkeys == 0 && lhdr.max_rows == 1) {
                IndexTreeEntry *te = getIndexTree(q.db, q.rel, false);
                TableHeapEntry *he = getTableHeap(q.db, lhdr.heap_rel, false, nullptr);
                if (!te || !he) {
                    *out_reply = {0, 0, 0};
                    if (out_resp_len) *out_resp_len = 0;
                    if (out_resp_more) *out_resp_more = 0;
                    return 0;
                }
                uint32_t flen = 0;
                auto activeSnap = sess->ownerThrd->GetActiveTransaction()->GetSnapshot();
                if (FastPath::LookupInt8Extreme(&te->tree, activeSnap, sess->visCache, sess->heapDescCache,
                                                lhdr.backward != 0, io.resp_data, io.resp_cap, flen) == 0) {
                    *out_reply = {0, flen, 0};
                    if (out_resp_len) *out_resp_len = flen;
                    if (out_resp_more) *out_resp_more = 0;
                    return 0;
                }
            } else if (!lhdr.backward && lhdr.max_rows == 0 && lhdr.nkeys >= 1 && lhdr.nkeys <= 2) {
                bool ok = true;
                bool hasLo = false, loIncl = true, hasHi = false, hiIncl = true;
                int64_t loKey = 0, hiKey = 0;
                for (uint32_t i = 0; i < lhdr.nkeys; ++i) {
                    if ((lhdr.keys[i].flags & 0x200u) != 0) { ok = false; break; }
                    int64_t v = lhdr.keys[i].value;
                    switch (lhdr.keys[i].strategy) {
                        case 1:
                            if (!hasHi || v < hiKey || (v == hiKey && hiIncl)) { hasHi = true; hiKey = v; hiIncl = false; }
                            break;
                        case 2:
                            if (!hasHi || v < hiKey) { hasHi = true; hiKey = v; hiIncl = true; }
                            break;
                        case 3:
                            if (!hasLo || v > loKey) { hasLo = true; loKey = v; loIncl = true; }
                            if (!hasHi || v < hiKey) { hasHi = true; hiKey = v; hiIncl = true; }
                            break;
                        case 4:
                            if (!hasLo || v > loKey) { hasLo = true; loKey = v; loIncl = true; }
                            break;
                        case 5:
                            if (!hasLo || v > loKey || (v == loKey && loIncl)) { hasLo = true; loKey = v; loIncl = false; }
                            break;
                        default:
                            ok = false;
                            break;
                    }
                }
                if (ok && (hasLo || hasHi)) {
                    IndexTreeEntry *te = getIndexTree(q.db, q.rel, false);
                    TableHeapEntry *he = getTableHeap(q.db, lhdr.heap_rel, false, nullptr);
                    if (!te || !he) {
                        *out_reply = {0, 0, 0};
                        if (out_resp_len) *out_resp_len = 0;
                        if (out_resp_more) *out_resp_more = 0;
                        return 0;
                    }
                    uint32_t flen = 0;
                    bool isUniq = (q.param & ds::FLAG_UNIQUE_IDX) != 0;
                    auto activeSnap = sess->ownerThrd->GetActiveTransaction()->GetSnapshot();
                    FallbackHeapFetchCtx fbCtx{&sess->txScanCache, he, activeSnap, nullptr};
                    if (FastPath::LookupInt8Range(&te->tree, te->key, &he->relData, activeSnap,
                                                  sess->visCache, sess->rootCache, sess->heapDescCache,
                                                  inprocFallbackFetchTuple, &fbCtx,
                                                  hasLo, loKey, loIncl, hasHi, hiKey, hiIncl, isUniq,
                                                  io.resp_data, io.resp_cap, flen) == 0) {
                        *out_reply = {0, flen, 0};
                        if (out_resp_len) *out_resp_len = flen;
                        if (out_resp_more) *out_resp_more = 0;
                        return 0;
                    }
                }
            }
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
                    ActiveIdxScan &idxActive = sess->acquireIdxScan(q.tid);
                    runIndexLookupRowsIO(io, idxActive, sess->txScanCache, q, false, nullptr);
                    if (io.resp_more == 0) {
                        idxActive.scanId = 0;
                        if (sess->hasPendingIdx) sess->hasPendingIdx = sess->hasOpenIdxScanRaw();
                    } else {
                        sess->hasPendingIdx = true;
                    }
                    break;
                }
                case ds::INDEX_LOOKUP_MORE: {
                    ActiveIdxScan *idxPtr = sess->findIdxScan(q.tid);
                    if (!idxPtr) {
                        io.resp_len = 0;
                        io.resp_more = 0;
                        io.reply = {0, 0, 0};
                        break;
                    }
                    bool useScr = (!idxPtr->idxScanOwned && sess->scratchCtx != nullptr);
                    DstoreMemoryContext prevMcxt = useScr ? DstoreMemoryContextSwitchTo(sess->scratchCtx) : nullptr;
                    runIndexLookupMoreIO(io, *idxPtr, useScr ? sess->scratchCtx : nullptr);
                    if (io.resp_more == 0) {
                        idxPtr->scanId = 0;
                        if (sess->hasPendingIdx) sess->hasPendingIdx = sess->hasOpenIdxScanRaw();
                    }
                    if (useScr) {
                        DstoreMemoryContextSwitchTo(prevMcxt);
                        if (io.resp_more == 0 && !sess->hasOpenIdxScan()) {
                            DstoreMemoryContextReset(sess->scratchCtx);
                            sess->scratchOps = 0;
                        }
                    }
                    break;
                }
                case ds::SCAN: {
                    ActiveSeqScan &seqActive = sess->acquireSeqScan(q.tid);
                    runSeqScanChunkIO(io, seqActive, sess->txScanCache, true, false, q);
                    if (io.resp_more == 0) {
                        seqActive.scanId = 0;
                        if (sess->hasPendingSeq) sess->hasPendingSeq = sess->hasOpenSeqScanRaw();
                    } else {
                        sess->hasPendingSeq = true;
                    }
                    break;
                }
                case ds::SCAN_MORE: {
                    ActiveSeqScan *seqPtr = sess->findSeqScan(q.tid);
                    if (!seqPtr) {
                        io.resp_len = 0;
                        io.resp_more = 0;
                        io.reply = {0, 0, 0};
                        break;
                    }
                    runSeqScanChunkIO(io, *seqPtr, sess->txScanCache, false, false, q);
                    if (io.resp_more == 0) {
                        seqPtr->scanId = 0;
                        if (sess->hasPendingSeq) sess->hasPendingSeq = sess->hasOpenSeqScanRaw();
                    }
                    break;
                }
                case ds::FETCH:
                    runFetchSingleIO(io, sess->txScanCache, q);
                    break;
                case ds::INSERT_FUSED:
                    runInsertFusedIO(io, q);
                    break;
                case ds::INSERT_BATCH:
                    runInsertBatchIO(io, sess->txScanCache, q);
                    break;
                case ds::UPDATE_FUSED:
                    runUpdateFusedIO(io, sess->txScanCache, q);
                    break;
                case ds::DELETE_FUSED:
                    runDeleteFusedIO(io, sess->txScanCache, q);
                    break;
                case ds::INDEX_ADD_BATCH:
                    runIndexAddBatchIO(io, q);
                    break;
                case ds::INDEX_BUILD_FAST:
                    runIndexBuildFastIO(io, q);
                    break;
                case ds::LOCK_ROW:
                case ds::NEWEST:
                    runLockOrNewestIO(io, q);
                    break;
                default:
                    throw std::runtime_error("unsupported inproc row op");
            }
            *active = saved;
        }

        if ((hiFlags & ds::FLAG_AND_COMMIT_PURE) && io.reply.code == 0) {
            sess->endTx(true, (hiFlags & ds::FLAG_SYNC_OFF) != 0);
        }

        *out_reply = io.reply;
        if (out_resp_len) *out_resp_len = io.resp_len;
        if (out_resp_more) *out_resp_more = io.resp_more;
        return 0;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc exec_row op=%u error: %s\n", (unsigned)q.op, ex.what());
        if (sess->ownsDecisionLock) {
            sess->ownsDecisionLock = false;
            decision.unlock();
        }
        return -1;
    }
}

static int api_exec_page(const ds::Request *req, void *page_buf, ds::Response *out_resp)
{
    if (!req || !out_resp)
        return -1;
    std::lock_guard<std::mutex> callGuard(g_pageCallerMtx);
    PageCall pc{req, static_cast<char *>(page_buf), {ds::MAGIC, 0, 0}, false, false};
    {
        std::unique_lock<std::mutex> lk(g_ownerMtx);
        if (!g_engineStarted || g_ownerStop)
            return -1;
        g_pendingPage = &pc;
        g_ownerCv.notify_all();
        g_ownerCv.wait(lk, [&] { return pc.done || g_ownerStop; });
    }
    if (!pc.done || !pc.ok)
        return -1;
    *out_resp = pc.resp;
    return 0;
}

static int api_lookup_int8_eq_fast(void *handle,
                                   uint32_t db, uint32_t idx_rel, uint32_t heap_rel,
                                   int64_t key, uint32_t cid, uint32_t flags,
                                   uint64_t scan_id,
                                   void *resp_buf, uint32_t resp_cap,
                                   uint32_t *out_resp_len, uint32_t *out_resp_more)
{
    if (__builtin_expect(!handle, 0))
        return -1;
    auto *sess = static_cast<InprocSession *>(handle);
    uint32_t hiFlags = flags & ds::FLAG_MASK_HIGH;

    // Wave 18 Ultra-Fast Zero-TLS Hot Path for steady-state unique INT8 point lookups!
    // Handles both autocommit pure-RO (W4/W11 RO 4t/8t) and explicit in-txn reads (W4b)
    // with ZERO __tls_get_addr() calls, ZERO hash lookups, and ONE single seqlock bracket!
    if (__builtin_expect(sess->txOpen && !(hiFlags & ds::FLAG_FRESH) && (flags & ds::FLAG_UNIQUE_IDX) &&
                         sess->lastLkpIdxRel == idx_rel && sess->lastLkpHeapRel == heap_rel &&
                         sess->lastLkpDb == db && sess->lastLkpTe != nullptr && sess->lastLkpRslot != nullptr &&
                         sess->lastLkpRslot->idxKey == sess->lastLkpTe->key &&
                         !sess->idxSlots[0].idxScanOwned && !sess->idxSlots[0].heapScanOwned &&
                         sess->idxSlots[0].overflow.empty(), 1)) {
        bool isReusedRo = false;
        bool ready = false;
        if (!(hiFlags & ds::FLAG_BEGIN_TX)) {
            ready = (sess->cid == cid) &&
                    (!(flags & ds::FLAG_REFRESH_SNAP) ||
                     FastPath::GetWriteCommitGen() == sess->lastSnapWriteGen);
        } else if (sess->txPureRO && (hiFlags & ds::FLAG_PURE_AUTO) && !(hiFlags & ds::FLAG_ISO_RR) &&
                   sess->roReuseCount < 262144 && !sess->hasOpenSeqScan() && !sess->hasOpenIdxScan() &&
                   FastPath::GetWriteCommitGen() == sess->roSnapWriteGen) {
            isReusedRo = true;
            ready = true;
        }
        if (__builtin_expect(ready, 1)) {
            auto activeSnap = sess->ownerThrd->GetActiveTransaction()->GetSnapshot();
            uint32_t fastLen = 0;
            if (__builtin_expect(
                    FastPath::LookupInt8UniqueEqSeqlock(&sess->lastLkpTe->tree, activeSnap, sess->visCache,
                                                        *sess->lastLkpRslot, sess->heapDescCache,
                                                        key, static_cast<uint8_t *>(resp_buf), resp_cap, fastLen,
                                                        isReusedRo ? sess->roSnapWriteGen : 0ULL) == 0, 1)) {
                if (isReusedRo) {
                    ++sess->roReuseCount;
                    sess->cid = cid;
                }
                if (__builtin_expect(sess->idxSlots[0].heapScan != nullptr && sess->idxSlots[0].scanId == scan_id, 0)) {
                    sess->idxSlots[0].idxScan = nullptr;
                    sess->idxSlots[0].heapScan = nullptr;
                    sess->idxSlots[0].heapScanBegun = false;
                    sess->idxSlots[0].scanId = 0;
                }
                *out_resp_len = fastLen;
                *out_resp_more = 0;
                return 0;
            }
        }
    }

    tl_cache = &sess->caches;
    journal = &sess->localJournal;
    try {
        if (!sess->txOpen || (hiFlags & ds::FLAG_BEGIN_TX)) {
            bool wantPureRO = (hiFlags & ds::FLAG_PURE_AUTO) && !(hiFlags & ds::FLAG_ISO_RR);
            if (__builtin_expect(sess->txOpen && sess->txPureRO && wantPureRO && sess->roReuseCount < 262144, 1)) {
                if (__builtin_expect(sess->hasOpenSeqScan() || sess->hasOpenIdxScan(), 0)) {
                    AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                    sess->closeAllScansRaw();
                }
                uint64_t curWriteGen = FastPath::GetWriteCommitGen();
                if (__builtin_expect(curWriteGen != sess->roSnapWriteGen, 0)) {
                    sess->roSnapWriteGen = curWriteGen;
                    sess->lastSnapWriteGen = curWriteGen;
                    tx::ResetSnapshotCsn();
                    CHECK_DS(tx::SetSnapShot());
                    sess->txScanCache.bumpSnapshot();
                }
                ++sess->roReuseCount;
                sess->cid = cid;
            } else {
                if (sess->txOpen)
                    sess->endTx(true, true);
                sess->startTx(hiFlags, wantPureRO);
                sess->cid = cid;
            }
        }
        if (__builtin_expect(sess->cid != cid, 0)) {
            if (sess->cid != UINT32_MAX) {
                if (sess->txBlock) {
                    CHECK_DS(tx::CommitTrxCommand());
                    CHECK_DS(tx::StartTrxCommand());
                } else {
                    tx::IncreaseCommandCounter();
                }
                sess->txScanCache.bumpSnapshot();
            }
            sess->lastSnapWriteGen = FastPath::GetWriteCommitGen();
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            sess->cid = cid;
        } else if (__builtin_expect((flags & ds::FLAG_REFRESH_SNAP) != 0, 0)) {
            uint64_t curWriteGen = FastPath::GetWriteCommitGen();
            if (curWriteGen != sess->lastSnapWriteGen) {
                sess->lastSnapWriteGen = curWriteGen;
                tx::ResetSnapshotCsn();
                CHECK_DS(tx::SetSnapShot());
                sess->txScanCache.bumpSnapshot();
            }
        }

        auto activeSnap = sess->ownerThrd->GetActiveTransaction()->GetSnapshot();
        SnapshotData saved{};
        bool isFresh = (hiFlags & ds::FLAG_FRESH) != 0;
        bool isUnique = (flags & ds::FLAG_UNIQUE_IDX) != 0;

        ActiveIdxScan &active = sess->acquireIdxScan(scan_id);
        if (__builtin_expect(active.idxScanOwned || active.heapScanOwned || !active.overflow.empty(), 0)) {
            AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
            active.close();
            active.scanId = scan_id;
        } else {
            active.idxScan = nullptr;
            active.heapScan = nullptr;
            active.heapScanBegun = false;
        }
        IndexTreeEntry *te = nullptr;
        TableHeapEntry *he = nullptr;
        if (__builtin_expect(sess->lastLkpDb == db && sess->lastLkpIdxRel == idx_rel &&
                             sess->lastLkpHeapRel == heap_rel &&
                             sess->lastLkpTe != nullptr && sess->lastLkpHe != nullptr, 1)) {
            te = sess->lastLkpTe;
            he = sess->lastLkpHe;
        } else {
            te = getIndexTree(db, idx_rel, false);
            he = getTableHeap(db, heap_rel, false, nullptr);
            if (__builtin_expect(!te || !he, 0)) {
                *out_resp_len = 0;
                *out_resp_more = 0;
                return 0;
            }
            if (isUnique && !te->buildInfo.baseInfo.isUnique)
                te->buildInfo.baseInfo.isUnique = true;
            sess->lastLkpDb = db;
            sess->lastLkpIdxRel = idx_rel;
            sess->lastLkpHeapRel = heap_rel;
            sess->lastLkpTe = te;
            sess->lastLkpHe = he;
            sess->lastLkpRslot = &sess->rootCache.SlotFor(te->key);
        }

        // Wave 21: Try single-seqlock unique PK lookup even right after startTx() (W8a/W8b/W10/W11 RW)!
        if (__builtin_expect(!isFresh && isUnique && sess->lastLkpRslot != nullptr &&
                             sess->lastLkpRslot->idxKey == te->key, 1)) {
            uint32_t fastLen = 0;
            if (__builtin_expect(
                    FastPath::LookupInt8UniqueEqSeqlock(&te->tree, activeSnap, sess->visCache,
                                                        *sess->lastLkpRslot, sess->heapDescCache,
                                                        key, static_cast<uint8_t *>(resp_buf), resp_cap, fastLen, 0ULL) == 0, 1)) {
                active.scanId = 0;
                *out_resp_len = fastLen;
                *out_resp_more = 0;
                return 0;
            }
        }

        // Wave 12A ultra-fast zero-copy direct-buffer path (ZERO MemCxtSwitch, ZERO ScanKey, 100% MVCC-exact!)
        if (__builtin_expect(!isFresh, 1)) {
            uint32_t fastLen = 0;
            FallbackHeapFetchCtx fbCtx{&sess->txScanCache, he, activeSnap, nullptr};
            if (__builtin_expect(
                    FastPath::LookupInt8Range(&te->tree, te->key, &he->relData, activeSnap,
                                              sess->visCache, sess->rootCache, sess->heapDescCache,
                                              inprocFallbackFetchTuple, &fbCtx,
                                              true, key, true, true, key, true, isUnique,
                                              static_cast<uint8_t *>(resp_buf), resp_cap, fastLen) == 0, 1)) {
                active.scanId = 0;
                *out_resp_len = fastLen;
                *out_resp_more = 0;
                return 0;
            }
        }

        bool allowCache = (isUnique && !isFresh && !sess->hasOtherOpenIdxScan(&active) && !sess->hasOpenSeqScan());
        bool useScratch = (allowCache && sess->scratchCtx != nullptr);
        DstoreMemoryContext targetMcxt = useScratch ? sess->scratchCtx : thrd->GetTransactionMemoryContext();
        AutoMemCxtSwitch scope(targetMcxt);
        if (__builtin_expect(isFresh, 0)) {
            saved = *activeSnap;
            activeSnap->SetCsn(tx::GetLatestSnapshotCsn());
        }

        active.keys[0].skFlags = 0;
        active.keys[0].skAttno = 1;
        active.keys[0].skStrategy = 3; // BTEqualStrategyNumber
        active.keys[0].skArgument = static_cast<Datum>(key);
        initTreeFunc(active.keys[0], 3);
        active.keys[0].skFunc.fnMcxt = targetMcxt;

        if (__builtin_expect(allowCache, 1)) {
            active.idxScan = sess->txScanCache.getIdx(te, 1, activeSnap);
            active.idxScanOwned = false;
            active.heapScan = sess->txScanCache.getHeap(he, activeSnap);
            active.heapScanOwned = false;
            active.heapScanBegun = true;
        } else {
            active.idxScan = IndexInterface::ScanBegin(&te->tree, &te->buildInfo.baseInfo, 1, 0);
            require(active.idxScan != nullptr, "fast index scan begin");
            active.idxScanOwned = true;
            IndexInterface::IndexScanSetSnapshot(active.idxScan, activeSnap);
            active.heapScan = heap::CreateHeapScanHandler(&he->relData);
            require(active.heapScan != nullptr, "fast heap scan create");
            active.heapScanOwned = true;
            CHECK_DS(heap::BeginScan(active.heapScan, activeSnap));
            active.heapScanBegun = true;
        }

        CHECK_DS(IndexInterface::ScanRescan(active.idxScan, active.keys));
        active.dir = ScanDirection::FORWARD_SCAN_DIRECTION;

        uint8_t *dst = static_cast<uint8_t *>(resp_buf);
        uint32_t pos = 0;
        bool more = false;
        uint64_t nsScanAcc = 0, nsFetchAcc = 0;
        for (;;) {
            bool found = false, recheck = false;
            uint64_t ts0 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            CHECK_DS(IndexInterface::ScanNext(active.idxScan, active.dir, &found, &recheck));
            uint64_t ts1 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            if (__builtin_expect(g_prof, 0)) nsScanAcc += (ts1 - ts0);
            if (!found)
                break;
            ItemPointerData tid = *IndexInterface::GetResultHeapCtid(active.idxScan);
            HeapTuple *tup = heap::FetchTuple(active.heapScan, tid);
            if (__builtin_expect(g_prof, 0)) nsFetchAcc += (profNowNs() - ts1);
            if (!tup)
                continue;
            if (!packHeapTupleIntoBuf(tup, dst, resp_cap, pos, &active.overflow)) {
                more = true;
                if (isUnique) {
                    if (active.heapScanOwned && active.heapScanBegun && active.heapScan)
                        heap::EndScan(active.heapScan);
                    active.heapScanBegun = false;
                    if (active.heapScanOwned && active.heapScan)
                        heap::DestroyHeapScanHandler(active.heapScan);
                    active.heapScan = nullptr;
                    active.heapScanOwned = false;
                    if (active.idxScanOwned && active.idxScan)
                        (void)IndexInterface::ScanEnd(active.idxScan);
                    active.idxScan = nullptr;
                    active.idxScanOwned = false;
                }
                break;
            }
            if (isUnique)
                break;
            if (resp_cap > 32768u && pos >= resp_cap - 16384u) {
                more = true;
                break;
            }
        }
        if (!more) {
            if (__builtin_expect(active.idxScanOwned || active.heapScanOwned || !active.overflow.empty(), 0))
                active.close();
            else {
                active.idxScan = nullptr;
                active.heapScan = nullptr;
                active.heapScanBegun = false;
                active.scanId = 0;
            }
            if (sess->hasPendingIdx) sess->hasPendingIdx = sess->hasOpenIdxScanRaw();
        } else {
            sess->hasPendingIdx = true;
        }
        if (useScratch && !more && !sess->hasOpenIdxScan()) {
            if (++sess->scratchOps >= 16u || pos >= 1024u) {
                DstoreMemoryContextReset(sess->scratchCtx);
                sess->scratchOps = 0;
            }
        }
        if (__builtin_expect(isFresh, 0))
            *activeSnap = saved;
        *out_resp_len = pos;
        *out_resp_more = more ? 1u : 0u;
        return 0;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc lookup_int8_eq_fast error: %s\n", ex.what());
        return -1;
    }
}

static int api_update_row_fast(void *handle,
                               uint32_t db, uint32_t rel, uint64_t tid,
                               uint32_t cid, uint32_t flags,
                               const ds::IndexUpdateSpec *specs, uint32_t nidx,
                               const void *pg_tup_data, uint32_t tup_len, uint64_t writer_xid,
                               ds::RowReply *out_reply)
{
    if (!handle || !out_reply)
        return -1;
    auto *sess = static_cast<InprocSession *>(handle);
    uint32_t hiFlags = flags & ds::FLAG_MASK_HIGH;
    bool epq = (flags & 0x10000u) != 0;
    try {
        sess->txPureRO = false;
        if (!sess->txOpen || (hiFlags & ds::FLAG_BEGIN_TX)) {
            if (sess->txOpen)
                sess->endTx(true, true);
            sess->startTx(hiFlags, false);
            sess->cid = cid;
        }
        if (__builtin_expect(sess->cid != cid, 0)) {
            if (sess->cid != UINT32_MAX) {
                if (sess->txBlock) {
                    CHECK_DS(tx::CommitTrxCommand());
                    CHECK_DS(tx::StartTrxCommand());
                } else {
                    tx::IncreaseCommandCounter();
                }
                sess->txScanCache.bumpSnapshot();
            }
            sess->lastSnapWriteGen = FastPath::GetWriteCommitGen();
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            sess->cid = cid;
        } else if (__builtin_expect((flags & ds::FLAG_REFRESH_SNAP) != 0, 0)) {
            uint64_t curWriteGen = FastPath::GetWriteCommitGen();
            if (curWriteGen != sess->lastSnapWriteGen) {
                sess->lastSnapWriteGen = curWriteGen;
                tx::ResetSnapshotCsn();
                CHECK_DS(tx::SetSnapShot());
                sess->txScanCache.bumpSnapshot();
            }
        }

        ds::RowReply rep = {0, 0, 0};
        {
            auto activeSnap = sess->ownerThrd->GetActiveTransaction()->GetSnapshot();
            SnapshotData saved{};
            bool isFresh = (hiFlags & ds::FLAG_FRESH) != 0;
            if (__builtin_expect(isFresh, 0)) {
                saved = *activeSnap;
                activeSnap->SetCsn(tx::GetLatestSnapshotCsn());
            }
            if (hiFlags & ds::FLAG_SKIP_JOURNAL)
                sess->localJournal.skipCapture = true;

            uint64_t tu0 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            TableHeapEntry *he = nullptr;
            if (__builtin_expect(sess->lastUpdDb == db && sess->lastUpdRel == rel && sess->lastUpdHe != nullptr, 1)) {
                he = sess->lastUpdHe;
            } else {
                tl_cache = &sess->caches;
                journal = &sess->localJournal;
                he = getTableHeap(db, rel, false);
                require(he != nullptr, "update_fast missing heap");
                sess->lastUpdDb = db;
                sess->lastUpdRel = rel;
                sess->lastUpdHe = he;
            }
            StackHeapTuple stackTup;
            HeapUpdateContext ctx;
            ctx.oldCtid = ItemPointerData(tid);
            if (__builtin_expect(tup_len <= 3800u && tup_len >= 16u, 1)) {
                ctx.newTuple = stackTup.initPgTuple(pg_tup_data, tup_len, writer_xid);
            } else {
                AutoMemCxtSwitch formScope(sess->ownerThrd->GetTransactionMemoryContext());
                ctx.newTuple = stackTup.initPgTuple(pg_tup_data, tup_len, writer_xid);
            }
            ctx.hasIndex = false;
            ctx.executedEpq = epq;
            ctx.snapshot = *activeSnap;
            ctx.cid = tx::GetCurCid();
            uint64_t tu1 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;

            RetStatus result = DSTORE_FAIL;
            if (__builtin_expect(!epq && !isFresh && tup_len <= 2000u && tup_len >= 16u &&
                                 FastPath::UpdateRowInplace(&he->relData, sess->heapDescCache, sess->visCache,
                                                            ctx.oldCtid, reinterpret_cast<HeapDiskTuple *>(stackTup.raw), activeSnap, ctx.cid,
                                                            sess->ownerThrd) == 0, 1)) {
                ctx.newCtid = ctx.oldCtid;
                result = DSTORE_SUCC;
            } else {
                tl_cache = &sess->caches;
                journal = &sess->localJournal;
                HeapUpdateHandler *uh = sess->txScanCache.getUpdateHandler(he);
                result = uh->Update(&ctx);
            }
            uint64_t tu2 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;

            if (result != DSTORE_SUCC) {
                int code = static_cast<int>(ctx.failureInfo.reason);
                if (!code) code = -1;
                rep = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
            } else {
                uint64_t newRawTid = ctx.newCtid.m_placeHolder;
                bool moved = (newRawTid != tid);
                if (__builtin_expect(!sess->localJournal.skipCapture, 0)) {
                    const char *encPtr = nullptr;
                    uint32_t encLen = 0;
                    extractCol1Fast(ctx.newTuple, encPtr, encLen);
                    ds::RowCommand jc{tid, ds::UPDATE_ROW, db, rel, cid, encLen, 0};
                    sess->localJournal.capture(jc, newRawTid, encPtr, encLen);
                }
                int idxRc = 0;
                for (uint32_t i = 0; i < nidx; ++i) {
                    bool keyChanged = (specs[i].flags & 0x800u) != 0;
                    if (!moved && !keyChanged)
                        continue;
                    tl_cache = &sess->caches;
                    journal = &sess->localJournal;
                    AutoMemCxtSwitch idxScope(sess->ownerThrd->GetTransactionMemoryContext());
                    uint32_t oldFlags = (specs[i].flags & 0x100u) | ((specs[i].flags & 0x200u) ? 0x200u : 0u);
                    uint32_t newFlags = (specs[i].flags & 0x100u) | ((specs[i].flags & 0x400u) ? 0x200u : 0u);
                    applyIndexOp(db, specs[i].idx_rel, ds::INDEX_REMOVE, tid, specs[i].old_key, oldFlags, !sess->localJournal.skipCapture);
                    idxRc = applyIndexOp(db, specs[i].idx_rel, ds::INDEX_ADD, newRawTid, specs[i].new_key, newFlags, !sess->localJournal.skipCapture);
                    if (idxRc != 0)
                        break;
                }
                if (__builtin_expect(g_prof, 0)) {
                    uint64_t tu3 = profNowNs();
                    g_profData.updCalls.fetch_add(1, std::memory_order_relaxed);
                    g_profData.nsUpdForm.fetch_add(tu1 - tu0, std::memory_order_relaxed);
                    g_profData.nsUpdExec.fetch_add(tu2 - tu1, std::memory_order_relaxed);
                    g_profData.nsUpdIdx.fetch_add(tu3 - tu2, std::memory_order_relaxed);
                }
                rep = idxRc ? ds::RowReply{0, 0, idxRc} : ds::RowReply{newRawTid, 0, 0};
            }
            if (__builtin_expect(isFresh, 0))
                *activeSnap = saved;
        }
        if (hiFlags & ds::FLAG_AND_COMMIT_PURE) {
            if (rep.code == 0)
                sess->endTx(true, (hiFlags & ds::FLAG_SYNC_OFF) != 0);
            else if (sess->txOpen)
                sess->endTx(false, true);
        }
        *out_reply = rep;
        return 0;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc update_row_fast error: %s\n", ex.what());
        sess->txScanCache.destroyPersistHandlers();
        if (sess->ownsDecisionLock) {
            sess->ownsDecisionLock = false;
            decision.unlock();
        }
        return -1;
    }
}

static int api_insert_row_fast(void *handle,
                               uint32_t db, uint32_t rel, uint32_t cid, uint32_t flags,
                               const ds::IndexKeySpec *specs, uint32_t nidx,
                               const void *encoded_tup, uint32_t tup_len,
                               ds::RowReply *out_reply)
{
    if (!handle || !out_reply)
        return -1;
    auto *sess = static_cast<InprocSession *>(handle);
    uint32_t hiFlags = flags & ds::FLAG_MASK_HIGH;
    bool syncOffFast = ((hiFlags & ds::FLAG_AND_COMMIT_PURE) != 0) && ((hiFlags & ds::FLAG_SYNC_OFF) != 0);
    if (syncOffFast)
        FastPath::SetThreadSyncOffCommit(true);
    try {
        uint64_t ti0 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
        sess->txPureRO = false;
        if (!sess->txOpen || (hiFlags & ds::FLAG_BEGIN_TX)) {
            if (__builtin_expect(sess->txOpen, 0))
                sess->endTx(true, true);
            sess->startTx(hiFlags, false);
            sess->cid = cid;
        }
        if (__builtin_expect(sess->cid != cid, 0)) {
            if (sess->cid != UINT32_MAX) {
                if (sess->txBlock) {
                    CHECK_DS(tx::CommitTrxCommand());
                    CHECK_DS(tx::StartTrxCommand());
                } else {
                    tx::IncreaseCommandCounter();
                }
                sess->txScanCache.bumpSnapshot();
            }
            sess->lastSnapWriteGen = FastPath::GetWriteCommitGen();
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            sess->cid = cid;
        } else if (__builtin_expect((flags & ds::FLAG_REFRESH_SNAP) != 0, 0)) {
            uint64_t curWriteGen = FastPath::GetWriteCommitGen();
            if (curWriteGen != sess->lastSnapWriteGen) {
                sess->lastSnapWriteGen = curWriteGen;
                tx::ResetSnapshotCsn();
                CHECK_DS(tx::SetSnapShot());
                sess->txScanCache.bumpSnapshot();
            }
        }
        uint64_t ti1 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
        uint64_t ti1b = ti1, ti2 = 0, ti3 = 0;

        ds::RowReply rep = {0, 0, 0};
        {
            if (__builtin_expect(g_prof, 0)) {
                (void)sess->ownerThrd->GetActiveTransaction()->AllocTransactionSlot();
                ti1b = profNowNs();
            }
            bool skipJ = (hiFlags & ds::FLAG_SKIP_JOURNAL) != 0;
            if (skipJ)
                sess->localJournal.skipCapture = true;

            bool insCacheHit = (sess->lastInsDb == db && sess->lastInsRel == rel &&
                                sess->lastInsHe != nullptr && nidx <= 4u && sess->lastInsNidx == nidx);
            if (__builtin_expect(insCacheHit, 1)) {
                for (uint32_t j = 0; j < nidx; ++j) {
                    if (sess->lastInsIdxRels[j] != specs[j].idx_rel || sess->lastInsIdxEntries[j] == nullptr) {
                        insCacheHit = false;
                        break;
                    }
                }
            }
            TableHeapEntry *he = nullptr;
            if (__builtin_expect(insCacheHit, 1)) {
                he = sess->lastInsHe;
            } else {
                tl_cache = &sess->caches;
                journal = &sess->localJournal;
                he = getTableHeap(db, rel, true);
            }
            if (__builtin_expect(he->isFreshEmpty, 0)) {
                he->isFreshEmpty = false;
                pthread_rwlock_wrlock(&g_catRwLock);
                auto it = g_tableHeapMeta.find(he->key);
                if (it != g_tableHeapMeta.end())
                    it->second.hasCommittedData = true;
                pthread_rwlock_unlock(&g_catRwLock);
            }
            CommandId curCid = tx::GetCurCid();
            bool undoPreExt = false;
            if (Transaction *insTrx = sess->ownerThrd->GetActiveTransaction()) {
                if (!insTrx->GetCurrentXid().IsValid())
                    (void)insTrx->AllocTransactionSlot();
                Xid insXid = insTrx->GetCurrentXid();
                if (insXid.IsValid()) {
                    TransactionMgr *tm = g_storageInstance->GetPdb(g_defaultPdbId)->GetTransactionMgr();
                    if (tm->ExtendUndoSpaceIfNeeded(insXid, 96u * (1u + nidx)) == DSTORE_SUCC)
                        undoPreExt = true;
                }
            }
            ItemPointerData insertedTid = INVALID_ITEM_POINTER;
            int hpRc = FastPath::InsertRowHeap(&he->relData, he->key, sess->heapInsertCache, sess->heapDescCache, sess->visCache,
                                               static_cast<const char *>(encoded_tup), tup_len, curCid, insertedTid,
                                               sess->ownerThrd, undoPreExt);
            if (__builtin_expect(hpRc != 0, 0)) {
                tl_cache = &sess->caches;
                journal = &sess->localJournal;
                AutoMemCxtSwitch hpScope(sess->ownerThrd->GetTransactionMemoryContext());
                StackHeapTuple stackTup;
                HeapInsertContext ictx{};
                ictx.heapTuple = stackTup.init(static_cast<const char *>(encoded_tup), tup_len);
                ictx.cid = curCid;
                auto *ih = sess->txScanCache.getPersistInsertHandler();
                ih->SetHeapRelAndBufMgr(&he->relData);
                CHECK_DS(ih->Insert(&ictx));
                insertedTid = ictx.ctid;
                PageId insPid = insertedTid.GetPageId();
                sess->heapInsertCache.Record(he->key, insPid, FastPath::LookupHeapDescHint(sess->heapDescCache, insPid));
            }
            ti2 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            uint64_t rawTid = insertedTid.m_placeHolder;
            bool cap = !sess->localJournal.skipCapture;
            if (__builtin_expect(cap, 0)) {
                ds::RowCommand jc{0, ds::INSERT_ROW, db, rel, cid, tup_len, 0};
                sess->localJournal.capture(jc, rawTid, static_cast<const char *>(encoded_tup), tup_len);
            }
            int idxRc = 0;
            bool populateInsCache = (!insCacheHit && nidx <= 4u);
            for (uint32_t j = 0; j < nidx; ++j) {
                IndexTreeEntry *e = nullptr;
                if (__builtin_expect(insCacheHit, 1)) {
                    e = sess->lastInsIdxEntries[j];
                } else {
                    tl_cache = &sess->caches;
                    journal = &sess->localJournal;
                    e = getIndexTree(db, specs[j].idx_rel, true);
                    if (populateInsCache) {
                        sess->lastInsIdxRels[j] = specs[j].idx_rel;
                        sess->lastInsIdxEntries[j] = e;
                    }
                }
                bool isUniq = (specs[j].flags & 0x100u) != 0;
                bool isNull = (specs[j].flags & 0x200u) != 0;
                if (isUniq && !e->buildInfo.baseInfo.isUnique)
                    e->buildInfo.baseInfo.isUnique = true;
                int btrRc = isNull ? -99 : FastPath::InsertInt8Btree(&e->tree, e->key, &e->buildInfo.baseInfo,
                                                                     sess->rootCache, sess->visCache,
                                                                     specs[j].key, insertedTid, isUniq, curCid,
                                                                     sess->ownerThrd, undoPreExt);
                if (__builtin_expect(btrRc != 0, 0)) {
                    tl_cache = &sess->caches;
                    journal = &sess->localJournal;
                    AutoMemCxtSwitch idxScope(sess->ownerThrd->GetTransactionMemoryContext());
                    Datum values[1] = {static_cast<Datum>(specs[j].key)};
                    bool nulls[1] = {isNull};
                    ItemPointerData tid(rawTid);
                    bool unique = true;
                    FastBtreeInsert *bi = sess->txScanCache.getBtreeInsert(e, isUniq);
                    auto res = bi->InsertTuple(values, nulls, &tid, &unique, curCid);
                    if (!unique) {
                        idxRc = ds::ROW_ERR_UNIQUE;
                        break;
                    }
                    CHECK_DS(res);
                }
                if (__builtin_expect(cap, 0)) {
                    ds::RowCommand jc{rawTid, ds::INDEX_ADD, db, specs[j].idx_rel, 0, sizeof(specs[j].key), specs[j].flags};
                    sess->localJournal.capture(jc, rawTid, reinterpret_cast<const char *>(&specs[j].key), sizeof(specs[j].key));
                }
            }
            if (__builtin_expect(populateInsCache && idxRc == 0, 0)) {
                sess->lastInsDb = db;
                sess->lastInsRel = rel;
                sess->lastInsHe = he;
                sess->lastInsNidx = nidx;
            }
            ti3 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            rep = idxRc ? ds::RowReply{0, 0, idxRc} : ds::RowReply{rawTid, 0, 0};
        }
        if (hiFlags & ds::FLAG_AND_COMMIT_PURE) {
            if (rep.code == 0)
                sess->endTx(true, (hiFlags & ds::FLAG_SYNC_OFF) != 0);
            else if (sess->txOpen)
                sess->endTx(false, true);
        }
        FastPath::SetThreadSyncOffCommit(false);
        if (__builtin_expect(g_prof, 0)) {
            uint64_t ti4 = profNowNs();
            g_profData.insFastCalls.fetch_add(1, std::memory_order_relaxed);
            g_profData.nsInsStart.fetch_add(ti1 - ti0, std::memory_order_relaxed);
            g_profData.nsInsSlot.fetch_add(ti1b - ti1, std::memory_order_relaxed);
            g_profData.nsInsHeap.fetch_add(ti2 - ti1b, std::memory_order_relaxed);
            g_profData.nsInsIdx.fetch_add(ti3 - ti2, std::memory_order_relaxed);
            g_profData.nsInsEnd.fetch_add(ti4 - ti3, std::memory_order_relaxed);
        }
        *out_reply = rep;
        return 0;
    } catch (const std::exception &ex) {
        FastPath::SetThreadSyncOffCommit(false);
        fprintf(stderr, "DStore inproc insert_row_fast error: %s\n", ex.what());
        sess->txScanCache.destroyPersistHandlers();
        if (sess->ownsDecisionLock) {
            sess->ownsDecisionLock = false;
            decision.unlock();
        }
        return -1;
    }
}

static int api_delete_row_fast(void *handle,
                               uint32_t db, uint32_t rel, uint64_t tid,
                               uint32_t cid, uint32_t flags,
                               const ds::IndexKeySpec *specs, uint32_t nidx,
                               ds::RowReply *out_reply)
{
    if (!handle || !out_reply)
        return -1;
    auto *sess = static_cast<InprocSession *>(handle);
    tl_cache = &sess->caches;
    journal = &sess->localJournal;
    uint32_t hiFlags = flags & ds::FLAG_MASK_HIGH;
    bool epq = (flags & 0x10000u) != 0;
    try {
        sess->txPureRO = false;
        if (!sess->txOpen || (hiFlags & ds::FLAG_BEGIN_TX)) {
            if (sess->txOpen)
                sess->endTx(true, true);
            sess->startTx(hiFlags, false);
            sess->cid = cid;
        }
        if (__builtin_expect(sess->cid != cid, 0)) {
            if (sess->cid != UINT32_MAX) {
                if (sess->txBlock) {
                    CHECK_DS(tx::CommitTrxCommand());
                    CHECK_DS(tx::StartTrxCommand());
                } else {
                    tx::IncreaseCommandCounter();
                }
                sess->txScanCache.bumpSnapshot();
            }
            sess->lastSnapWriteGen = FastPath::GetWriteCommitGen();
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            sess->cid = cid;
        } else if (__builtin_expect((flags & ds::FLAG_REFRESH_SNAP) != 0, 0)) {
            uint64_t curWriteGen = FastPath::GetWriteCommitGen();
            if (curWriteGen != sess->lastSnapWriteGen) {
                sess->lastSnapWriteGen = curWriteGen;
                tx::ResetSnapshotCsn();
                CHECK_DS(tx::SetSnapShot());
                sess->txScanCache.bumpSnapshot();
            }
        }

        ds::RowReply rep = {0, 0, 0};
        {
            AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
            auto activeSnap = sess->ownerThrd->GetActiveTransaction()->GetSnapshot();
            SnapshotData saved{};
            bool isFresh = (hiFlags & ds::FLAG_FRESH) != 0;
            if (__builtin_expect(isFresh, 0)) {
                saved = *activeSnap;
                activeSnap->SetCsn(tx::GetLatestSnapshotCsn());
            }
            if (hiFlags & ds::FLAG_SKIP_JOURNAL)
                journal->skipCapture = true;
            TableHeapEntry *he = getTableHeap(db, rel, false);
            require(he != nullptr, "delete_fast missing heap");
            HeapDeleteContext ctx;
            ctx.ctid = ItemPointerData(tid);
            ctx.executedEpq = epq;
            ctx.snapshot = *activeSnap;
            ctx.cid = tx::GetCurCid();
            uint64_t td0 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            uint64_t td0b = td0;
            if (__builtin_expect(g_prof, 0)) {
                (void)thrd->GetActiveTransaction()->AllocTransactionSlot();
                td0b = profNowNs();
            }
            HeapUpdateHandler *dh = sess->txScanCache.getUpdateHandler(he);
            RetStatus result = dh->Delete(&ctx);
            uint64_t td1 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            if (result != DSTORE_SUCC) {
                int code = static_cast<int>(ctx.failureInfo.reason);
                if (!code) code = -1;
                rep = {ctx.failureInfo.ctid.m_placeHolder, 0, code};
            } else {
                bool cap = !journal->skipCapture;
                if (cap) {
                    ds::RowCommand jc{tid, ds::DELETE_ROW, db, rel, cid, 0, 0};
                    journal->capture(jc, tid, "", 0);
                }
                for (uint32_t i = 0; i < nidx; ++i) {
                    IndexTreeEntry *e = getIndexTree(db, specs[i].idx_rel, false);
                    if (e) {
                        sess->txScanCache.execBtreeDeleteFast(
                            e, specs[i].key, (specs[i].flags & 0x200u) != 0, tid, ctx.cid);
                        if (cap) {
                            ds::RowCommand jc{tid, ds::INDEX_REMOVE, db, specs[i].idx_rel, 0, sizeof(specs[i].key), specs[i].flags};
                            journal->capture(jc, tid, reinterpret_cast<const char *>(&specs[i].key), sizeof(specs[i].key));
                        }
                    }
                }
                rep = {tid, 0, 0};
            }
            uint64_t td2 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
            if (__builtin_expect(isFresh, 0))
                *activeSnap = saved;
            if (__builtin_expect(g_prof, 0)) {
                g_profData.delFastCalls.fetch_add(1, std::memory_order_relaxed);
                g_profData.nsDelSlot.fetch_add(td0b - td0, std::memory_order_relaxed);
                g_profData.nsDelHeap.fetch_add(td1 - td0b, std::memory_order_relaxed);
                g_profData.nsDelIdx.fetch_add(td2 - td1, std::memory_order_relaxed);
            }
        }
        uint64_t td3 = __builtin_expect(g_prof, 0) ? profNowNs() : 0;
        if (hiFlags & ds::FLAG_AND_COMMIT_PURE) {
            if (rep.code == 0)
                sess->endTx(true, (hiFlags & ds::FLAG_SYNC_OFF) != 0);
            else if (sess->txOpen)
                sess->endTx(false, true);
        }
        if (__builtin_expect(g_prof, 0)) {
            g_profData.nsDelEnd.fetch_add(profNowNs() - td3, std::memory_order_relaxed);
        }
        *out_reply = rep;
        return 0;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc delete_row_fast error: %s\n", ex.what());
        sess->txScanCache.destroyPersistHandlers();
        if (sess->ownsDecisionLock) {
            sess->ownsDecisionLock = false;
            decision.unlock();
        }
        return -1;
    }
}

static int api_seq_scan_fast(void *handle,
                             uint32_t db, uint32_t rel, uint32_t cid, uint32_t flags,
                             uint64_t scan_id, int is_first,
                             void *resp_buf, uint32_t resp_cap,
                             uint32_t *out_resp_len, uint32_t *out_resp_more)
{
    if (!handle)
        return -1;
    auto *sess = static_cast<InprocSession *>(handle);
    tl_cache = &sess->caches;
    journal = &sess->localJournal;
    uint32_t hiFlags = flags & ds::FLAG_MASK_HIGH;
    try {
        if (!sess->txOpen || (hiFlags & ds::FLAG_BEGIN_TX)) {
            bool wantPureRO = (hiFlags & ds::FLAG_PURE_AUTO) && !(hiFlags & ds::FLAG_ISO_RR);
            if (__builtin_expect(sess->txOpen && sess->txPureRO && wantPureRO && sess->roReuseCount < 65536, 1)) {
                if (__builtin_expect(sess->hasOpenSeqScan() || sess->hasOpenIdxScan(), 0)) {
                    AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
                    sess->closeAllScansRaw();
                }
                uint64_t curWriteGen = FastPath::GetWriteCommitGen();
                if (__builtin_expect(curWriteGen != sess->roSnapWriteGen, 0)) {
                    sess->roSnapWriteGen = curWriteGen;
                    sess->lastSnapWriteGen = curWriteGen;
                    tx::ResetSnapshotCsn();
                    CHECK_DS(tx::SetSnapShot());
                    sess->txScanCache.bumpSnapshot();
                }
                ++sess->roReuseCount;
                sess->cid = cid;
            } else {
                if (sess->txOpen)
                    sess->endTx(true, true);
                sess->startTx(hiFlags, wantPureRO);
                sess->cid = cid;
            }
        }
        if (__builtin_expect(sess->cid != cid, 0)) {
            if (sess->cid != UINT32_MAX) {
                if (sess->txBlock) {
                    CHECK_DS(tx::CommitTrxCommand());
                    CHECK_DS(tx::StartTrxCommand());
                } else {
                    tx::IncreaseCommandCounter();
                }
                sess->txScanCache.bumpSnapshot();
            }
            sess->lastSnapWriteGen = FastPath::GetWriteCommitGen();
            tx::ResetSnapshotCsn();
            CHECK_DS(tx::SetSnapShot());
            sess->cid = cid;
        } else if (__builtin_expect((flags & ds::FLAG_REFRESH_SNAP) != 0, 0)) {
            uint64_t curWriteGen = FastPath::GetWriteCommitGen();
            if (curWriteGen != sess->lastSnapWriteGen) {
                sess->lastSnapWriteGen = curWriteGen;
                tx::ResetSnapshotCsn();
                CHECK_DS(tx::SetSnapShot());
                sess->txScanCache.bumpSnapshot();
            }
        }

        auto activeSnap = sess->ownerThrd->GetActiveTransaction()->GetSnapshot();
        SnapshotData saved{};
        bool isFresh = (hiFlags & ds::FLAG_FRESH) != 0;
        ActiveSeqScan *activePtr = is_first ? &sess->acquireSeqScan(scan_id) : sess->findSeqScan(scan_id);
        if (!activePtr) {
            *out_resp_len = 0;
            *out_resp_more = 0;
            return 0;
        }
        ActiveSeqScan &active = *activePtr;

        // Wave 12A-fix: direct zero-copy HeapPage SeqScan (ZERO MemCxtSwitch, ZERO 16KB CR copy!)
        if (__builtin_expect(!isFresh, 1)) {
            if (is_first) {
                if (__builtin_expect(active.owned || !active.overflow.empty() || active.fast.active, 0)) {
                    active.close();
                    active.scanId = scan_id;
                } else {
                    active.scan = nullptr;
                    active.begun = false;
                }
                TableHeapEntry *he = getTableHeap(db, rel, false);
                if (__builtin_expect(!he, 0)) {
                    active.scanId = 0;
                    *out_resp_len = 0;
                    *out_resp_more = 0;
                    return 0;
                }
                uint32_t flen = 0;
                bool fmore = false;
                active.origSnap = *activeSnap;
                active.hasOrigSnap = true;
                FallbackHeapFetchCtx fbCtx{&sess->txScanCache, he, &active.origSnap, nullptr};
                if (__builtin_expect(
                        FastPath::SeqScanChunk(active.fast, &he->relData, he->key, &active.origSnap,
                                               sess->visCache, sess->smallSeqCache,
                                               inprocFallbackFetchTuple, &fbCtx,
                                               active.overflow, true,
                                               static_cast<uint8_t *>(resp_buf), resp_cap, flen, fmore) == 0, 1)) {
                    if (!fmore) {
                        active.hasOrigSnap = false;
                        active.scanId = 0;
                        if (sess->hasPendingSeq) sess->hasPendingSeq = sess->hasOpenSeqScanRaw();
                    } else {
                        sess->hasPendingSeq = true;
                    }
                    *out_resp_len = flen;
                    *out_resp_more = fmore ? 1u : 0u;
                    return 0;
                }
                active.hasOrigSnap = false;
            } else if (__builtin_expect(active.fast.active, 1)) {
                uint32_t flen = 0;
                bool fmore = false;
                TableHeapEntry *he = getTableHeap(db, rel, false);
                Snapshot scanSnap = active.hasOrigSnap ? &active.origSnap : activeSnap;
                FallbackHeapFetchCtx fbCtx{&sess->txScanCache, he, scanSnap, nullptr};
                if (FastPath::SeqScanChunk(active.fast, active.fast.heapRel, active.fast.heapKey, scanSnap,
                                           sess->visCache, sess->smallSeqCache,
                                           inprocFallbackFetchTuple, &fbCtx,
                                           active.overflow, false,
                                           static_cast<uint8_t *>(resp_buf), resp_cap, flen, fmore) == 0) {
                    if (!fmore) {
                        active.hasOrigSnap = false;
                        active.scanId = 0;
                        if (sess->hasPendingSeq) sess->hasPendingSeq = sess->hasOpenSeqScanRaw();
                    }
                    *out_resp_len = flen;
                    *out_resp_more = fmore ? 1u : 0u;
                    return 0;
                }
            }
        }

        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        if (__builtin_expect(isFresh, 0)) {
            saved = *activeSnap;
            activeSnap->SetCsn(tx::GetLatestSnapshotCsn());
        }

        if (is_first) {
            if (__builtin_expect(active.owned || !active.overflow.empty() || active.fast.active, 0)) {
                active.close();
                active.scanId = scan_id;
            } else {
                active.scan = nullptr;
                active.begun = false;
            }
            TableHeapEntry *he = getTableHeap(db, rel, false);
            if (__builtin_expect(!he, 0)) {
                active.scanId = 0;
                if (isFresh) *activeSnap = saved;
                *out_resp_len = 0;
                *out_resp_more = 0;
                return 0;
            }
            active.scan = heap::CreateHeapScanHandler(&he->relData);
            require(active.scan != nullptr, "seq scan create");
            active.owned = true;
            CHECK_DS(heap::BeginScan(active.scan, activeSnap));
            active.begun = true;
        }
        if (!active.begun && active.overflow.empty()) {
            active.scanId = 0;
            if (isFresh) *activeSnap = saved;
            *out_resp_len = 0;
            *out_resp_more = 0;
            return 0;
        }

        uint8_t *dst = static_cast<uint8_t *>(resp_buf);
        uint32_t pos = 0;
        if (__builtin_expect(!active.overflow.empty(), 0)) {
            require(active.overflow.size() <= resp_cap, "seq overflow exceeds resp");
            memcpy(dst, active.overflow.data(), active.overflow.size());
            pos = static_cast<uint32_t>(active.overflow.size());
            active.overflow.clear();
        }
        bool more = false;
        FailureInfo failure;
        uint32_t targetChunk = (resp_cap < 256 * 1024u) ? resp_cap : (256 * 1024u);
        while (active.begun) {
            auto tuple = heap::SeqScan(active.scan, &failure);
            if (!tuple)
                break;
            if (!packHeapTupleIntoBuf(tuple, dst, resp_cap, pos, &active.overflow)) {
                more = true;
                break;
            }
            if (pos >= targetChunk) {
                more = true;
                break;
            }
        }
        require(failure.reason == HeapHandlerFailureReason::UNKNOWN, "SeqScan row failure");
        if (!more) {
            if (__builtin_expect(active.owned || !active.overflow.empty(), 0))
                active.close();
            else {
                active.scan = nullptr;
                active.begun = false;
                active.scanId = 0;
            }
            if (sess->hasPendingSeq) sess->hasPendingSeq = sess->hasOpenSeqScanRaw();
        } else {
            sess->hasPendingSeq = true;
        }
        if (__builtin_expect(isFresh, 0))
            *activeSnap = saved;
        *out_resp_len = pos;
        *out_resp_more = more ? 1u : 0u;
        return 0;
    } catch (const std::exception &ex) {
        fprintf(stderr, "DStore inproc seq_scan_fast error: %s\n", ex.what());
        return -1;
    }
}

static const OgDstoreInprocApi g_api = {
    OG_DSTORE_INPROC_ABI_VERSION,
    0,
    api_init_engine,
    api_shutdown_engine,
    api_attach_session,
    api_detach_session,
    api_check_pending_xid,
    api_resolve_pending_xid,
    api_exec_row,
    api_exec_page,
    api_lookup_int8_eq_fast,
    api_update_row_fast,
    api_insert_row_fast,
    api_delete_row_fast,
    api_seq_scan_fast
};

__attribute__((visibility("default")))
const OgDstoreInprocApi *og_dstore_get_api(void)
{
    return &g_api;
}

} // extern "C"
