/* High-performance native SQL row access for DStore (Wave 1).
 * Uses a persistent per-backend anonymous memfd shared-memory channel (~1us RTT)
 * with hybrid spin/futex wakeup, fused 1-RTT index+fetch & DML, write batching,
 * per-table dedicated heaps, fast pure-DStore parallel commits, and full
 * crash-safe manifest staging for mixed (openGauss + DStore) transactions.
 */
#include "../../../../../integration/dstore/row_protocol.h"
#include "../../../../../integration/dstore/inproc_api.h"
#include "nodes/execnodes.h"
#include "nodes/plannodes.h"
#include "opfusion/opfusion.h"
#include "storage/ipc.h"
#include "tcop/pquery.h"
#include "utils/inval.h"
#include "utils/portal.h"
#include <dlfcn.h>
#include <emmintrin.h>
#include <linux/futex.h>
#include <poll.h>
#include <pthread.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>

#ifndef MFD_CLOEXEC
#define MFD_CLOEXEC 0x0001U
#endif

namespace OgDstore {

// ==================== In-Process DStore Singleton Loader ====================
static pthread_mutex_t g_inprocInitMtx = PTHREAD_MUTEX_INITIALIZER;
static const OgDstoreInprocApi *g_inprocApi = NULL;
static int g_inprocInitState = 0; // 0=uninit, 1=active, -1=disabled

const OgDstoreInprocApi *getInprocApi()
{
    int st = __atomic_load_n(&g_inprocInitState, __ATOMIC_ACQUIRE);
    if (st != 0)
        return (st == 1) ? g_inprocApi : NULL;

    pthread_mutex_lock(&g_inprocInitMtx);
    st = __atomic_load_n(&g_inprocInitState, __ATOMIC_RELAXED);
    if (st != 0) {
        const OgDstoreInprocApi *ret = (st == 1) ? g_inprocApi : NULL;
        pthread_mutex_unlock(&g_inprocInitMtx);
        return ret;
    }

    const char *libPath = getenv("OG_DSTORE_INPROC_LIB");
    const char *storeDir = getenv("OG_DSTORE_STORE_DIR");
    const char *tenantJson = getenv("OG_DSTORE_TENANT_JSON");
    if (!libPath || !libPath[0] || !storeDir || !storeDir[0] || !tenantJson || !tenantJson[0]) {
        __atomic_store_n(&g_inprocInitState, -1, __ATOMIC_RELEASE);
        pthread_mutex_unlock(&g_inprocInitMtx);
        return NULL;
    }

    void *handle = dlopen(libPath, RTLD_NOW | RTLD_LOCAL);
    if (!handle) {
        const char *err = dlerror();
        pthread_mutex_unlock(&g_inprocInitMtx);
        ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
                        errmsg("failed to dlopen DStore inproc library %s: %s", libPath, err ? err : "unknown")));
    }
    OgDstoreGetApiFn getFn = (OgDstoreGetApiFn)dlsym(handle, "og_dstore_get_api");
    const OgDstoreInprocApi *api = getFn ? getFn() : NULL;
    if (!api || api->abi_version != OG_DSTORE_INPROC_ABI_VERSION) {
        pthread_mutex_unlock(&g_inprocInitMtx);
        ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("incompatible DStore inproc ABI in %s", libPath)));
    }
    int rc = api->init_engine(storeDir, tenantJson, GetSystemIdentifier());
    if (rc != 0) {
        pthread_mutex_unlock(&g_inprocInitMtx);
        ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("failed to initialize in-process DStore engine (%d)", rc)));
    }
    g_inprocApi = api;
    __atomic_store_n(&g_inprocInitState, 1, __ATOMIC_RELEASE);
    pthread_mutex_unlock(&g_inprocInitMtx);
    return api;
}

extern "C" void og_dstore_init_inproc(void)
{
    (void)getInprocApi();
}

extern "C" void og_dstore_shutdown_inproc(void)
{
    pthread_mutex_lock(&g_inprocInitMtx);
    if (g_inprocApi != NULL) {
        g_inprocApi->shutdown_engine();
        g_inprocApi = NULL;
        __atomic_store_n(&g_inprocInitState, -1, __ATOMIC_RELEASE);
    }
    pthread_mutex_unlock(&g_inprocInitMtx);
}

static inline bool rowTable(Relation rel)
{
    return rel->rd_node.spcNode == ROW_SPACE && rel->rd_rel->relkind == RELKIND_RELATION;
}

static inline uint32_t align8(uint32_t n) { return (n + 7u) & ~7u; }

struct RowScan;

struct CachedIdxMeta {
    Oid idxRelNode;
    int16 attno;
    int32 attcacheoff;
    Oid atttypid;
    bool isUnique;
};

struct CachedRelIdxEntry {
    Oid relId;
    Oid relNode;
    uint32_t nidx;
    bool valid;
    bool allFixedOffset;
    CachedIdxMeta idxs[16];
};

struct RowState {
    int fd;
    int shm_fd;
    ShmChannel *shm;
    void *inprocSess;
    bool inprocMode;
    uint8_t *ioBuf;
    uint8_t *scanBuf;
    bool scanBufInUse;
    uint8_t *idxBuf;
    bool idxBufInUse;
    uint32_t seq;
    bool asyncPending;
    bool asyncIsWriteBatch;
    RowScan *prefetchScan;
    bool inTxn;
    bool inPureAuto;
    bool dirty;
    bool staged;
    bool failed;
    bool registered;
    bool isoRR;
    bool fresh;
    bool requireXid;
    int depth;
    CommandId boundCid;
    uint64 epqTid;
    HeapTuple epqTuple;
    // Cross-engine late-snapshot tracking (avoids false 40001 on pure-DStore txns)
    LocalTransactionId localReadLxid;
    bool localReadInXact;
    bool localReadInStmt;
    CommandId localReadCid;
    Snapshot localReadActiveSnap;
    uint64_t localReadSnapCsn;
    uint64 localReadAnyGen;
    uint64 localReadMixGen;
    // Zero-IPC prefetched row cache (set by INDEX_LOOKUP_ROWS)
    uint64 prefTid;
    Oid prefRel;
    uint8_t *prefPtr;
    uint32_t prefLen;
    bool lastScanExhausted;
    // Last fetched tuple (zero-copy pointer OR inline fallback)
    uint64 lastTid;
    Oid lastRel;
    uint32_t lastLen;
    const uint8_t *lastRefPtr;
    uint8_t lastInline[4096];
    uint8_t *lastDyn;
    uint32_t lastDynCap;
    // Multi-row INSERT batch buffer (up to 256 rows)
    uint32_t batchDb;
    uint32_t batchRel;
    uint32_t batchCid;
    uint32_t batchCount;
    uint32_t batchBytes;
    uint8_t *batchBuf;
    uint32_t batchCap;
    // Empty-table bulk load deferred bottom-up index build (W1 fast path)
    bool bulkDeferActive;
    uint32_t bulkDeferDb;
    uint32_t bulkDeferHeapRel;
    uint32_t bulkDeferCid;
    uint32_t bulkDeferNidx;
    CachedIdxMeta bulkDeferIdxs[16];
    // Reusable session-level IndexRows object (eliminates 16KB malloc/free per index scan!)
    void *cachedIdxRows;
    bool cachedIdxRowsInUse;
    // Per-statement cache for isPureSingleTargetStmt (avoids 10k walks in W9!)
    LocalTransactionId pureCacheLxid;
    CommandId pureCacheCid;
    Oid pureCacheRelId;
    bool pureCacheMulti;
    bool pureCacheSingle;
    // Per-statement cache for isDirectTargetRelation (avoids XID alloc on direct DML W1-W12 while ensuring PG XID for lake views/SPI)
    LocalTransactionId directCacheLxid;
    CommandId directCacheCid;
    Oid directCacheRelId;
    bool directCacheOk;
    // Per-backend relation->index metadata cache (invalidated by relcache callback)
    CachedRelIdxEntry idxCache[16];
    bool batchUseInline;
    uint8_t singleRowInline[512];
    // Per-backend DStore fileId <-> 8-bit slot map (256 files x 128GB = 32TB; fixes 2GB 18-bit block limit)
    uint16_t fileSlotIds[256];
    uint32_t fileSlotCount;
    uint16_t lastFileId;
    uint8_t lastFileSlot;
    uint64_t nextScanId;
    Snapshot boundActiveSnap;
    uint64_t boundSnapCsn;
};

alignas(64) static uint64 latestAnyCommitGen = 1;
alignas(64) static uint64 latestMixedCommitGen = 1;
static THR_LOCAL RowState state = {
    -1, -1, NULL, NULL, false, NULL, NULL, false, NULL, false, 0, false, false, NULL, false, false, false, false, false, false, false, false, false, 0,
    InvalidCommandId, 0, NULL, InvalidLocalTransactionId, false, false, InvalidCommandId, NULL, 0, 0, 0,
    0, InvalidOid, NULL, 0, false,
    0, InvalidOid, 0, NULL, {0}, NULL, 0,
    0, 0, 0, 0, 0, NULL, 0,
    false, 0, 0, 0, 0, {},
    NULL, false,
    InvalidLocalTransactionId, InvalidCommandId, InvalidOid, false, false,
    InvalidLocalTransactionId, InvalidCommandId, InvalidOid, false,
    {}, false, {0},
    {0}, 0, 0, 0, 0, NULL, 0
};

static inline bool rowIsConnected()
{
    return state.inprocSess != NULL || state.shm != NULL;
}

static uint8_t *ensureIoBuf()
{
    if (!state.ioBuf) {
        state.ioBuf = (uint8_t *)malloc(SHM_DATA_BYTES);
        if (!state.ioBuf)
            ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("out of memory for DStore ioBuf")));
    }
    return state.ioBuf;
}

static void rowRelcacheInvalCallback(Datum, Oid relid)
{
    if (relid == InvalidOid) {
        for (int i = 0; i < 16; ++i)
            state.idxCache[i].valid = false;
    } else {
        int slot = (int)(relid & 15u);
        if (state.idxCache[slot].relId == relid)
            state.idxCache[slot].valid = false;
    }
}

void noteLocalRead()
{
    LocalTransactionId curLxid = t_thrd.proc ? t_thrd.proc->lxid : InvalidLocalTransactionId;
    if (curLxid == InvalidLocalTransactionId)
        return;
    CommandId cur = GetCurrentCommandId(false);
    Snapshot curSnap = ActiveSnapshotSet() ? GetActiveSnapshot() : NULL;
    uint64_t curSnapCsn = curSnap ? (uint64_t)curSnap->snapshotcsn : 0ULL;
    if (!state.localReadInXact || state.localReadLxid != curLxid) {
        state.localReadLxid = curLxid;
        state.localReadInXact = true;
        state.localReadInStmt = false;
        state.localReadAnyGen = __atomic_load_n(&latestAnyCommitGen, __ATOMIC_ACQUIRE);
    }
    if (!state.localReadInStmt || state.localReadCid != cur ||
        state.localReadActiveSnap != curSnap || state.localReadSnapCsn != curSnapCsn) {
        state.localReadInStmt = true;
        state.localReadCid = cur;
        state.localReadActiveSnap = curSnap;
        state.localReadSnapCsn = curSnapCsn;
        state.localReadMixGen = __atomic_load_n(&latestMixedCommitGen, __ATOMIC_ACQUIRE);
    }
}

void rowRequireXid(bool req)
{
    state.requireXid = req;
}

static inline long ogFutexWait(uint32_t *addr, uint32_t expected, long timeoutMs)
{
    struct timespec ts;
    ts.tv_sec = timeoutMs / 1000;
    ts.tv_nsec = (timeoutMs % 1000) * 1000000L;
    return syscall(SYS_futex, addr, FUTEX_WAIT, expected, &ts, NULL, 0);
}

static inline void ogFutexWake(uint32_t *addr)
{
    syscall(SYS_futex, addr, FUTEX_WAKE, 1, NULL, NULL, 0);
}

static bool sockIO(int fd, void *ptr, Size n, bool output)
{
    char *p = (char *)ptr;
    while (n > 0) {
        ssize_t done = output ? send(fd, p, n, MSG_NOSIGNAL) : recv(fd, p, n, 0);
        if (done < 0 && errno == EINTR)
            continue;
        if (done <= 0)
            return false;
        p += done;
        n -= done;
    }
    return true;
}

static bool sendRequestWithFd(int sockFd, const Request &req, int passFd)
{
    struct iovec iov;
    iov.iov_base = const_cast<Request *>(&req);
    iov.iov_len = sizeof(req);
    alignas(struct cmsghdr) char cbuf[CMSG_SPACE(sizeof(int))];
    memset(cbuf, 0, sizeof(cbuf));
    struct msghdr msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf;
    msg.msg_controllen = sizeof(cbuf);
    struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
    cmsg->cmsg_level = SOL_SOCKET;
    cmsg->cmsg_type = SCM_RIGHTS;
    cmsg->cmsg_len = CMSG_LEN(sizeof(int));
    memcpy(CMSG_DATA(cmsg), &passFd, sizeof(int));
    ssize_t n;
    do {
        n = sendmsg(sockFd, &msg, MSG_NOSIGNAL);
    } while (n < 0 && errno == EINTR);
    if (n <= 0)
        return false;
    if ((size_t)n < sizeof(req))
        return sockIO(sockFd, (char *)&req + n, sizeof(req) - (size_t)n, true);
    return true;
}

static void resetTxnStateOnly()
{
    state.inTxn = false;
    state.inPureAuto = false;
    state.dirty = false;
    state.staged = false;
    state.depth = 0;
    state.boundCid = InvalidCommandId;
    state.epqTid = 0;
    state.epqTuple = NULL;
    state.fresh = false;
    state.localReadLxid = InvalidLocalTransactionId;
    state.localReadInXact = false;
    state.localReadInStmt = false;
    state.localReadCid = InvalidCommandId;
    state.prefTid = 0;
    state.prefRel = InvalidOid;
    state.prefPtr = NULL;
    state.prefLen = 0;
    state.lastScanExhausted = false;
    state.lastTid = 0;
    state.lastRel = InvalidOid;
    state.lastLen = 0;
    state.lastRefPtr = NULL;
    state.prefetchScan = NULL;
    state.batchCount = 0;
    state.batchBytes = 0;
    state.batchUseInline = false;
    state.bulkDeferActive = false;
    state.bulkDeferNidx = 0;
    state.pureCacheLxid = InvalidLocalTransactionId;
    state.pureCacheCid = InvalidCommandId;
    state.pureCacheRelId = InvalidOid;
    state.directCacheLxid = InvalidLocalTransactionId;
    state.directCacheCid = InvalidCommandId;
    state.directCacheRelId = InvalidOid;
    state.directCacheOk = false;
    state.boundActiveSnap = NULL;
    state.boundSnapCsn = 0;
    state.scanBufInUse = false;
    state.idxBufInUse = false;
    state.cachedIdxRowsInUse = false;
}

static void resetRowHard()
{
    if (state.inprocSess != NULL) {
        if (g_inprocApi != NULL)
            g_inprocApi->detach_session(state.inprocSess);
        state.inprocSess = NULL;
    }
    state.inprocMode = false;
    if (state.shm) {
        __atomic_store_n(&state.shm->closed, 1u, __ATOMIC_RELEASE);
        ogFutexWake(&state.shm->req_seq);
        munmap(state.shm, sizeof(ShmChannel));
        state.shm = NULL;
    }
    if (state.shm_fd >= 0) {
        close(state.shm_fd);
        state.shm_fd = -1;
    }
    if (state.fd >= 0) {
        close(state.fd);
        state.fd = -1;
    }
    state.seq = 0;
    state.asyncPending = false;
    state.asyncIsWriteBatch = false;
    state.failed = false;
    resetTxnStateOnly();
}

static void rowExitCleanup(int, Datum)
{
    resetRowHard();
    if (state.lastDyn) {
        free(state.lastDyn);
        state.lastDyn = NULL;
        state.lastDynCap = 0;
    }
    if (state.batchBuf) {
        free(state.batchBuf);
        state.batchBuf = NULL;
        state.batchCap = 0;
    }
    if (state.ioBuf) {
        free(state.ioBuf);
        state.ioBuf = NULL;
    }
    if (state.scanBuf) {
        free(state.scanBuf);
        state.scanBuf = NULL;
        state.scanBufInUse = false;
    }
    if (state.idxBuf) {
        free(state.idxBuf);
        state.idxBuf = NULL;
        state.idxBufInUse = false;
    }
    if (state.cachedIdxRows) {
        free(state.cachedIdxRows);
        state.cachedIdxRows = NULL;
        state.cachedIdxRowsInUse = false;
    }
}

static void rowCheck(bool ok)
{
    if (!ok) {
        state.failed = true;
        ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("lost DStore row transaction")));
    }
}

static bool shmWaitReply(uint32_t expectedSeq)
{
    ShmChannel *shm = state.shm;
    if (!shm)
        return false;
    uint32_t spinLimit = __atomic_load_n(&shm->spin_limit, __ATOMIC_RELAXED);
    if (spinLimit == 0 || spinLimit > 10000u)
        spinLimit = 4000u;
    for (uint32_t spin = 0; spin < spinLimit; ++spin) {
        if (__atomic_load_n(&shm->resp_seq, __ATOMIC_ACQUIRE) == expectedSeq)
            return true;
        if (__atomic_load_n(&shm->closed, __ATOMIC_ACQUIRE))
            return false;
        _mm_pause();
    }
    for (int rounds = 0; rounds < 3000; ++rounds) { // up to 60s
        __atomic_store_n(&shm->client_sleeping, 1u, __ATOMIC_SEQ_CST);
        if (__atomic_load_n(&shm->resp_seq, __ATOMIC_ACQUIRE) == expectedSeq) {
            __atomic_store_n(&shm->client_sleeping, 0u, __ATOMIC_RELEASE);
            return true;
        }
        if (__atomic_load_n(&shm->closed, __ATOMIC_ACQUIRE)) {
            __atomic_store_n(&shm->client_sleeping, 0u, __ATOMIC_RELEASE);
            return false;
        }
        pollfd pfd = {state.fd, POLLIN | POLLHUP | POLLERR, 0};
        if (poll(&pfd, 1, 0) > 0 && (pfd.revents & (POLLHUP | POLLERR))) {
            __atomic_store_n(&shm->client_sleeping, 0u, __ATOMIC_RELEASE);
            return false;
        }
        ogFutexWait(&shm->resp_seq, expectedSeq - 1u, 20);
        __atomic_store_n(&shm->client_sleeping, 0u, __ATOMIC_RELEASE);
        if (__atomic_load_n(&shm->resp_seq, __ATOMIC_ACQUIRE) == expectedSeq)
            return true;
    }
    return false;
}

static void savePrefetchScanIfAny();

static void reapAsyncIfPending()
{
    if (!state.asyncPending)
        return;
    bool wasWrite = state.asyncIsWriteBatch;
    bool ok = shmWaitReply(state.seq);
    state.asyncPending = false;
    state.asyncIsWriteBatch = false;
    if (!ok) {
        state.prefetchScan = NULL;
        resetRowHard();
        state.failed = true;
        ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("lost DStore row transaction")));
    }
    if (wasWrite) {
        int32_t code = state.shm->reply.code;
        if (code == ROW_ERR_UNIQUE)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
        rowCheck(code == 0);
    }
    if (state.prefetchScan != NULL)
        savePrefetchScanIfAny();
}

static bool shmCallNoThrow(const RowCommand &cmd, uint32_t reqLen)
{
    if (state.failed || !state.shm)
        return false;
    if (state.asyncPending) {
        bool wasWrite = state.asyncIsWriteBatch;
        if (!shmWaitReply(state.seq)) {
            state.asyncPending = false;
            state.asyncIsWriteBatch = false;
            state.prefetchScan = NULL;
            state.failed = true;
            return false;
        }
        state.asyncPending = false;
        state.asyncIsWriteBatch = false;
        if (wasWrite && state.shm->reply.code != 0) {
            if (cmd.op != ABORT_KEEP && cmd.op != ABORT_TX) {
                if (state.shm->reply.code == ROW_ERR_UNIQUE)
                    ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
                state.failed = true;
                return false;
            }
        }
        if (state.prefetchScan != NULL)
            savePrefetchScanIfAny();
    }
    ShmChannel *shm = state.shm;
    shm->cmd = cmd;
    shm->req_len = reqLen;
    uint32_t nextSeq = state.seq + 1u;
    state.seq = nextSeq;
    __atomic_store_n(&shm->req_seq, nextSeq, __ATOMIC_RELEASE);
    if (__atomic_load_n(&shm->worker_sleeping, __ATOMIC_SEQ_CST))
        ogFutexWake(&shm->req_seq);
    if (!shmWaitReply(nextSeq)) {
        state.failed = true;
        return false;
    }
    return true;
}

static bool rowExecNoThrow(const RowCommand &cmd,
                           const void *reqBuf, uint32_t reqLen,
                           void *respBuf, uint32_t respCap,
                           RowReply *outReply,
                           uint32_t *outRespLen = NULL,
                           uint32_t *outRespMore = NULL)
{
    if (state.failed)
        return false;
    if (state.inprocMode) {
        if (!state.inprocSess || !g_inprocApi)
            return false;
        RowReply rep = {};
        uint32_t rlen = 0, rmore = 0;
        int rc = g_inprocApi->exec_row(state.inprocSess, &cmd, reqBuf, reqLen, respBuf, respCap,
                                       &rep, &rlen, &rmore);
        if (rc != 0) {
            state.failed = true;
            return false;
        }
        if (outReply) *outReply = rep;
        if (outRespLen) *outRespLen = rlen;
        if (outRespMore) *outRespMore = rmore;
        return true;
    }
    if (!state.shm)
        return false;
    reapAsyncIfPending();
    if (reqLen > 0 && reqBuf != NULL && reqBuf != state.shm->data) {
        if (reqLen > SHM_DATA_BYTES) {
            state.failed = true;
            return false;
        }
        memcpy(state.shm->data, reqBuf, reqLen);
    }
    if (!shmCallNoThrow(cmd, reqLen))
        return false;
    if (outReply) *outReply = state.shm->reply;
    uint32_t rlen = state.shm->resp_len;
    if (outRespLen) *outRespLen = rlen;
    if (outRespMore) *outRespMore = state.shm->resp_more;
    if (rlen > 0 && respBuf != NULL && respBuf != state.shm->data) {
        if (rlen > respCap) {
            state.failed = true;
            return false;
        }
        memcpy(respBuf, state.shm->data, rlen);
    }
    return true;
}

static void shmPostAsync(const RowCommand &cmd, uint32_t reqLen)
{
    reapAsyncIfPending();
    ShmChannel *shm = state.shm;
    shm->cmd = cmd;
    shm->req_len = reqLen;
    uint32_t nextSeq = state.seq + 1u;
    state.seq = nextSeq;
    state.asyncPending = true;
    __atomic_store_n(&shm->req_seq, nextSeq, __ATOMIC_RELEASE);
    if (__atomic_load_n(&shm->worker_sleeping, __ATOMIC_SEQ_CST))
        ogFutexWake(&shm->req_seq);
}

static inline void rowSetTid(ItemPointer item, uint64 raw)
{
    uint16_t file = static_cast<uint16_t>(raw & 0xffffu);
    uint32_t block = static_cast<uint32_t>((raw >> 16) & 0xffffffffu);
    uint16_t offset = static_cast<uint16_t>(raw >> 48);
    if (unlikely(!offset || block >= (1U << 24)))
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("DStore TID exceeds local range")));
    uint32_t slot;
    if (likely(state.fileSlotCount > 0 && state.lastFileId == file)) {
        slot = state.lastFileSlot;
    } else {
        slot = state.fileSlotCount;
        for (uint32_t i = 0; i < state.fileSlotCount; ++i) {
            if (state.fileSlotIds[i] == file) {
                slot = i;
                break;
            }
        }
        if (slot == state.fileSlotCount) {
            if (unlikely(slot >= 256u))
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("DStore file slot table overflow")));
            state.fileSlotIds[slot] = file;
            state.fileSlotCount = slot + 1u;
        }
        state.lastFileId = file;
        state.lastFileSlot = static_cast<uint8_t>(slot);
    }
    uint32_t packed = (slot << 24) | block;
    if (unlikely(packed == InvalidBlockNumber))
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("DStore TID packed block invalid")));
    ItemPointerSet(item, packed, offset);
}

static inline uint64 rowGetTid(ItemPointer item)
{
    uint32_t packed = ItemPointerGetBlockNumber(item);
    uint32_t slot = packed >> 24;
    uint32_t block = packed & 0xffffffu;
    if (unlikely(slot >= state.fileSlotCount))
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore TID file slot %u unmapped", slot)));
    return ((uint64)ItemPointerGetOffsetNumber(item) << 48) |
           ((uint64)block << 16) | (uint64)state.fileSlotIds[slot];
}

void flushWrites();

static void ensureConnected()
{
    if (state.failed)
        resetRowHard();
    if (rowIsConnected())
        return;
    if (ENABLE_THREAD_POOL || RecoveryInProgress() || IsolationIsSerializable())
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported DStore row session")));
    if (!state.registered) {
        RegisterXactCallback([](XactEvent event, void *) {
            if (event == XACT_EVENT_ABORT) {
                state.batchCount = 0;
                state.batchBytes = 0;
                state.batchUseInline = false;
                if (rowIsConnected() && !state.failed && state.inTxn) {
                    RowCommand q = {0, ABORT_KEEP, 0, 0, 0, 0, 0};
                    RowReply rep = {};
                    if (!rowExecNoThrow(q, NULL, 0, NULL, 0, &rep))
                        resetRowHard();
                } else if (state.failed) {
                    resetRowHard();
                }
                resetTxnStateOnly();
            } else if (event == XACT_EVENT_PRE_PREPARE && state.inTxn) {
                ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DStore row transactions cannot be prepared")));
            }
        }, NULL);
        RegisterSubXactCallback([](SubXactEvent event, SubTransactionId, SubTransactionId, void *) {
            if (event == SUBXACT_EVENT_START_SUB) {
                if (state.batchCount > 0 && rowIsConnected() && !state.failed)
                    flushWrites();
                return;
            }
            if (event == SUBXACT_EVENT_ABORT_SUB) {
                state.fresh = false;
                state.epqTid = 0;
                state.epqTuple = NULL;
                state.batchCount = 0;
                state.batchBytes = 0;
                state.batchUseInline = false;
            }
            if (!rowIsConnected() || state.failed || !state.inTxn || state.depth < 2 ||
                state.depth != GetCurrentTransactionNestLevel())
                return;
            if (event == SUBXACT_EVENT_COMMIT_SUB || event == SUBXACT_EVENT_ABORT_SUB) {
                if (event == SUBXACT_EVENT_COMMIT_SUB)
                    flushWrites();
                RowCommand q = {0, event == SUBXACT_EVENT_ABORT_SUB ? ROLLBACK_TO : RELEASE_SAVE,
                                0, 0, 0, 0, (uint32)state.depth};
                RowReply rep = {};
                if (!rowExecNoThrow(q, NULL, 0, NULL, 0, &rep) || rep.code != 0)
                    state.failed = true;
                --state.depth;
            }
        }, NULL);
        on_proc_exit(rowExitCleanup, 0);
        CacheRegisterSessionRelcacheCallback(rowRelcacheInvalCallback, (Datum)0);
        state.registered = true;
    }

    // Fast in-process path: direct C-ABI call into libog_dstore_inproc.so inside gaussdb!
    const OgDstoreInprocApi *api = getInprocApi();
    if (api != NULL) {
        void *sess = api->attach_session();
        rowCheck(sess != NULL);
        uint64_t priorXid = 0;
        int prc = api->check_pending_xid(sess, &priorXid);
        if (prc < 0) {
            api->detach_session(sess);
            rowCheck(false);
        }
        if (prc > 0 && priorXid != 0) {
            TransactionId prior = (TransactionId)priorXid;
            if (TransactionIdIsInProgress(prior)) {
                api->detach_session(sess);
                ereport(ERROR, (errcode(ERRCODE_OBJECT_IN_USE), errmsg("DStore commit is still in progress")));
            }
            int rrc = api->resolve_pending_xid(sess, priorXid, TransactionIdDidCommit(prior) ? 1 : 0);
            if (rrc != 0) {
                api->detach_session(sess);
                rowCheck(false);
            }
        }
        state.inprocSess = sess;
        state.inprocMode = true;
        return;
    }

    int shmFd = (int)syscall(SYS_memfd_create, "og_dstore_shm", MFD_CLOEXEC);
    rowCheck(shmFd >= 0 && ftruncate(shmFd, sizeof(ShmChannel)) == 0);
    void *mapped = mmap(NULL, sizeof(ShmChannel), PROT_READ | PROT_WRITE, MAP_SHARED, shmFd, 0);
    if (mapped == MAP_FAILED) {
        close(shmFd);
        rowCheck(false);
    }
    memset(mapped, 0, offsetof(ShmChannel, data));

    sockaddr_un addr = {};
    addr.sun_family = AF_UNIX;
    int rc = snprintf_s(addr.sun_path, sizeof(addr.sun_path), sizeof(addr.sun_path) - 1,
                        "%s/%s", t_thrd.proc_cxt.DataDir, SOCKET_NAME);
    securec_check_ss(rc, "", "");
    struct ucred peer = {};
    socklen_t len = sizeof(peer);
    timeval timeout = {60, 0};
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    Request hello = {GetSystemIdentifier(), SHM_MAGIC, (Operation)OPEN, {}, 0};
    RowReply response = {};

    bool ok = fd >= 0 &&
              setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
              setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0 &&
              connect(fd, (sockaddr *)&addr, sizeof(addr)) == 0 &&
              getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) == 0 && peer.uid == geteuid() &&
              sendRequestWithFd(fd, hello, shmFd) &&
              sockIO(fd, &response, sizeof(response), false) && response.code == 0;
    if (!ok) {
        if (fd >= 0) close(fd);
        munmap(mapped, sizeof(ShmChannel));
        close(shmFd);
        rowCheck(false);
    }

    // Handle any pending mixed-txn crash decision before entering SHM mode
    if (response.tid) {
        TransactionId prior = response.tid;
        if (TransactionIdIsInProgress(prior)) {
            close(fd);
            munmap(mapped, sizeof(ShmChannel));
            close(shmFd);
            ereport(ERROR, (errcode(ERRCODE_OBJECT_IN_USE), errmsg("DStore commit is still in progress")));
        }
        RowCommand dec = {prior, TransactionIdDidCommit(prior) ? RECOVER_COMMIT : RECOVER_ABORT, 0, 0, 0, 0, 0};
        RowReply decReply = {};
        RowReply readyReply = {};
        bool rok = sockIO(fd, &dec, sizeof(dec), true) &&
                   sockIO(fd, &decReply, sizeof(decReply), false) && decReply.code == 0 &&
                   sockIO(fd, &readyReply, sizeof(readyReply), false) && readyReply.code == 0;
        if (!rok) {
            close(fd);
            munmap(mapped, sizeof(ShmChannel));
            close(shmFd);
            rowCheck(false);
        }
    }

    state.fd = fd;
    state.shm_fd = shmFd;
    state.shm = (ShmChannel *)mapped;
    state.seq = 0;
    state.asyncPending = false;
}

// Prepares transaction flags to fuse into the first SHM command (0 extra RTT!)
// and enforces exact cross-engine late-snapshot 40001 semantics without false aborts.
static inline Snapshot currentPgSnap(uint64_t *outCsn)
{
    Snapshot s = ActiveSnapshotSet() ? GetActiveSnapshot() : NULL;
    *outCsn = s ? (uint64_t)s->snapshotcsn : 0ULL;
    return s;
}

static uint32_t prepareTxnFlags(CommandId cid, bool isWrite)
{
    uint64_t curSnapCsn = 0;
    Snapshot curSnap = currentPgSnap(&curSnapCsn);
    if (likely(state.inTxn && state.inprocMode && !state.failed && !state.fresh &&
               state.boundCid == cid && state.depth == 1 && GetCurrentTransactionNestLevel() == 1 &&
               (state.isoRR || (curSnap == state.boundActiveSnap && curSnapCsn == state.boundSnapCsn)))) {
        if (isWrite)
            state.dirty = true;
        return 0u;
    }
    if (likely(!state.inTxn && !isWrite && state.inprocMode && state.inprocSess &&
               !state.failed && !state.fresh && !state.localReadInXact &&
               !state.requireXid && !u_sess->og_lake_precommit_callbacks &&
               u_sess->SPI_cxt._connected < 0 && !IsTransactionBlock() &&
               !IsolationUsesXactSnapshot() && GetCurrentTransactionNestLevel() <= 1 &&
               !TransactionIdIsValid(GetTopTransactionIdIfAny()))) {
        state.inTxn = true;
        state.inPureAuto = true;
        state.isoRR = false;
        state.depth = 1;
        state.boundCid = cid;
        state.boundActiveSnap = curSnap;
        state.boundSnapCsn = curSnapCsn;
        return FLAG_BEGIN_TX | FLAG_PURE_AUTO;
    }
    ensureConnected();
    uint32_t flags = 0;
    if (!state.inTxn) {
        state.isoRR = IsolationUsesXactSnapshot();
        LocalTransactionId curLxid = t_thrd.proc ? t_thrd.proc->lxid : InvalidLocalTransactionId;
        bool hadLocalInXact = state.localReadInXact && state.localReadLxid == curLxid;
        bool hadLocalInStmt = hadLocalInXact && state.localReadInStmt &&
                              state.localReadCid == cid &&
                              state.localReadActiveSnap == curSnap &&
                              state.localReadSnapCsn == curSnapCsn;
        bool pureAuto = (!IsTransactionBlock() && !state.isoRR &&
                         GetCurrentTransactionNestLevel() <= 1 &&
                         u_sess->SPI_cxt._connected < 0 &&
                         !TransactionIdIsValid(GetTopTransactionIdIfAny()) &&
                         !hadLocalInXact && !hadLocalInStmt &&
                         !u_sess->og_lake_precommit_callbacks && !state.requireXid);
        flags |= FLAG_BEGIN_TX;
        if (state.isoRR) flags |= FLAG_ISO_RR;
        if (pureAuto) flags |= FLAG_PURE_AUTO;
        state.inTxn = true;
        state.inPureAuto = pureAuto;
        state.depth = 1;
        state.boundCid = cid;
        state.boundActiveSnap = curSnap;
        state.boundSnapCsn = curSnapCsn;

        // Cross-engine late-snapshot check: only triggers when this SQL txn/stmt
        // ALREADY read an openGauss AStore/UStore table under an older snapshot!
        if (!state.fresh) {
            if (state.isoRR && hadLocalInXact) {
                uint64 curAny = __atomic_load_n(&latestAnyCommitGen, __ATOMIC_ACQUIRE);
                if (curAny != state.localReadAnyGen) {
                    state.inTxn = false;
                    state.depth = 0;
                    state.boundCid = InvalidCommandId;
                    ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                                    errmsg("DStore and SQL snapshots crossed a commit, retry transaction")));
                }
            } else if (!state.isoRR && hadLocalInStmt) {
                uint64 curMix = __atomic_load_n(&latestMixedCommitGen, __ATOMIC_ACQUIRE);
                if (curMix != state.localReadMixGen) {
                    state.inTxn = false;
                    state.depth = 0;
                    state.boundCid = InvalidCommandId;
                    ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                                    errmsg("DStore and SQL snapshots crossed a commit, retry transaction")));
                }
            }
        }
    }
    int curNest = GetCurrentTransactionNestLevel();
    if (curNest > state.depth) {
        // Ensure tx started before sending SAVE
        if (flags & FLAG_BEGIN_TX) {
            RowCommand ping = {0, PING_BIND, 0, 0, cid, 0, flags};
            RowReply rep = {};
            rowCheck(rowExecNoThrow(ping, NULL, 0, NULL, 0, &rep) && rep.code == 0);
            flags = 0;
        }
        while (state.depth < curNest) {
            ++state.depth;
            RowCommand sv = {0, SAVE, 0, 0, cid, 0, (uint32)state.depth};
            RowReply rep = {};
            rowCheck(rowExecNoThrow(sv, NULL, 0, NULL, 0, &rep) && rep.code == 0);
        }
    }
    if (!state.isoRR && !(flags & FLAG_BEGIN_TX) &&
        (curSnap != state.boundActiveSnap || curSnapCsn != state.boundSnapCsn)) {
        flags |= FLAG_REFRESH_SNAP;
        state.boundActiveSnap = curSnap;
        state.boundSnapCsn = curSnapCsn;
    }
    if (state.fresh)
        flags |= FLAG_FRESH;
    if (isWrite)
        state.dirty = true;
    state.boundCid = cid;
    return flags;
}

void rowFresh(bool fresh)
{
    state.fresh = fresh;
}

static void saveLastFetched(Oid relNode, uint64 rawTid, const uint8_t *data, uint32_t len)
{
    state.lastTid = rawTid;
    state.lastRel = relNode;
    state.lastLen = len;
    state.lastRefPtr = NULL;
    if (len <= sizeof(state.lastInline)) {
        memcpy(state.lastInline, data, len);
    } else {
        if (len > state.lastDynCap) {
            uint8_t *nb = (uint8_t *)realloc(state.lastDyn, len);
            rowCheck(nb != NULL);
            state.lastDyn = nb;
            state.lastDynCap = len;
        }
        memcpy(state.lastDyn, data, len);
    }
}

static const uint8_t *getLastFetchedPtr()
{
    if (state.lastRefPtr != NULL)
        return state.lastRefPtr;
    return (state.lastLen <= sizeof(state.lastInline)) ? state.lastInline : state.lastDyn;
}

static inline void patchTupleHeaderInPlace(Relation rel, HeapTuple t, uint64 rawTid, uint8_t *raw, uint32_t len)
{
    if (unlikely(len < SizeofHeapTupleHeader || len > MAX_ROW))
        rowCheck(false);
    HeapTupleHeader hdr = (HeapTupleHeader)raw;
    t->t_data = hdr;
    t->t_len = len;
    t->tupTableType = HEAP_TUPLE;
    t->t_tableOid = RelationGetRelid(rel);
    t->t_bucketId = RelationGetBktid(rel);
    rowSetTid(&t->t_self, rawTid);
    if (likely(HeapTupleHeaderGetRawCommandId(hdr) == ROW_MAGIC)) {
        TransactionId writer = FrozenTransactionId;
        memcpy(&writer, hdr, sizeof(writer));
        t->t_xid_base = TransactionIdIsNormal(writer) ? (writer - FirstNormalTransactionId) : 0;
        hdr->t_ctid = t->t_self;
        hdr->t_infomask = (hdr->t_infomask & ~HEAP_XACT_MASK) | HEAP_XMIN_COMMITTED | HEAP_XMAX_INVALID;
        HeapTupleSetXmin(t, writer);
        HeapTupleSetXmax(t, InvalidTransactionId);
        HeapTupleHeaderSetCmin(hdr, 0);
    } else {
        // Already patched in-place (e.g. MergeJoin mark/restore): keep xmin/t_xid_base intact!
        TransactionId writer = HeapTupleGetRawXmin(t);
        t->t_xid_base = TransactionIdIsNormal(writer) ? (writer - FirstNormalTransactionId) : 0;
        hdr->t_ctid = t->t_self;
    }
}

static void fillTupleFromRaw(Relation rel, HeapTuple t, uint64 rawTid, const uint8_t *raw, uint32_t len)
{
    rowCheck(len >= SizeofHeapTupleHeader && len <= MAX_ROW);
    memcpy(t->t_data, raw, len);
    patchTupleHeaderInPlace(rel, t, rawTid, (uint8_t *)t->t_data, len);
}

static HeapTuple allocTupleFromRaw(Relation rel, uint64 rawTid, const uint8_t *raw, uint32_t len)
{
    HeapTuple t = (HeapTuple)palloc(HEAPTUPLESIZE + len);
    t->t_data = (HeapTupleHeader)((char *)t + HEAPTUPLESIZE);
    fillTupleFromRaw(rel, t, rawTid, raw, len);
    return t;
}

static inline bool isDirectTargetRelation(Relation rel)
{
    if (unlikely(state.requireXid || u_sess->og_lake_precommit_callbacks ||
                 u_sess->SPI_cxt._connected >= 0 || rel->trigdesc != NULL))
        return false;
    LocalTransactionId curLxid = t_thrd.proc ? t_thrd.proc->lxid : InvalidLocalTransactionId;
    CommandId curCid = GetCurrentCommandId(false);
    Oid relId = RelationGetRelid(rel);
    if (likely(state.directCacheLxid == curLxid && state.directCacheCid == curCid &&
               state.directCacheRelId == relId)) {
        return state.directCacheOk;
    }
    PlannedStmt *ps = NULL;
    if (u_sess->exec_cxt.CurrentOpFusionObj != NULL &&
        u_sess->exec_cxt.CurrentOpFusionObj->m_global != NULL) {
        ps = u_sess->exec_cxt.CurrentOpFusionObj->m_global->m_planstmt;
    } else if (ActivePortal != NULL) {
        if (ActivePortal->queryDesc != NULL)
            ps = ActivePortal->queryDesc->plannedstmt;
        else if (ActivePortal->top_estate != NULL)
            ps = ActivePortal->top_estate->es_plannedstmt;
        else if (list_length(ActivePortal->stmts) == 1) {
            Node *node = (Node *)linitial(ActivePortal->stmts);
            if (node && IsA(node, PlannedStmt))
                ps = (PlannedStmt *)node;
        }
    }
    bool ok = false;
    if (ps != NULL && list_length(ps->resultRelations) == 1 && ps->rtable != NIL) {
        int rtidx = 0;
        if (IsA(ps->resultRelations, IntList)) {
            rtidx = linitial_int(ps->resultRelations);
        } else {
            Node *first = (Node *)linitial(ps->resultRelations);
            if (first != NULL && IsA(first, IntList) && list_length((List *)first) == 1)
                rtidx = linitial_int((List *)first);
        }
        if (rtidx >= 1 && rtidx <= list_length(ps->rtable)) {
            RangeTblEntry *rte = (RangeTblEntry *)list_nth(ps->rtable, rtidx - 1);
            if (rte != NULL && rte->rtekind == RTE_RELATION && rte->relid == relId)
                ok = true;
        }
    }
    state.directCacheLxid = curLxid;
    state.directCacheCid = curCid;
    state.directCacheRelId = relId;
    state.directCacheOk = ok;
    return ok;
}

static inline bool needPgXid(Relation rel)
{
    return !isDirectTargetRelation(rel);
}

static inline void encodePayload(uint8_t *dst, Relation rel, HeapTuple tuple)
{
    memcpy(dst, tuple->t_data, tuple->t_len);
    TransactionId writer = needPgXid(rel)
                               ? GetTopTransactionId()
                               : GetTopTransactionIdIfAny();
    if (!TransactionIdIsValid(writer))
        writer = FrozenTransactionId;
    memcpy(dst, &writer, sizeof(writer));
    ((HeapTupleHeader)dst)->t_choice.t_heap.t_field3.t_cid = ROW_MAGIC;
}

static bool rowFetch(Relation rel, HeapTuple target)
{
    uint64 wantTid = rowGetTid(&target->t_self);
    // Zero-IPC, zero-palloc, zero-copy fast hit from INDEX_LOOKUP_ROWS prefetch!
    if (state.prefPtr != NULL && state.prefTid == wantTid && state.prefRel == rel->rd_node.relNode) {
        uint8_t *p = state.prefPtr;
        uint32_t len = state.prefLen;
        state.prefPtr = NULL;
        patchTupleHeaderInPlace(rel, target, wantTid, p, len);
        state.lastTid = wantTid;
        state.lastRel = rel->rd_node.relNode;
        state.lastLen = len;
        state.lastRefPtr = p;
        return true;
    }
    flushWrites();
    CommandId cid = GetCurrentCommandId(false);
    uint32_t flags = prepareTxnFlags(cid, false);
    RowCommand q = {wantTid, FETCH, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags};
    RowReply rep = {};
    uint32_t rlen = 0;
    uint8_t *buf = state.inprocMode ? ensureIoBuf() : state.shm->data;
    rowCheck(rowExecNoThrow(q, NULL, 0, buf, SHM_DATA_BYTES, &rep, &rlen) && rep.code == 0);
    if (rlen < sizeof(PackedRowHdr))
        return false;
    PackedRowHdr hdr;
    memcpy(&hdr, buf, sizeof(hdr));
    const uint8_t *raw = buf + sizeof(hdr);
    saveLastFetched(rel->rd_node.relNode, hdr.tid, raw, hdr.len);
    HeapTuple t = allocTupleFromRaw(rel, hdr.tid, raw, hdr.len);
    *target = *t;
    return true;
}

#include "dstore_index.inc"

static inline bool isPureSingleTargetStmt(Relation rel, bool requireSingleRte)
{
    if (IsTransactionBlock() || state.isoRR || state.fresh ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()) || t_thrd.xlog_cxt.XactLastRecEnd != 0 ||
        state.depth > 1 || !isDirectTargetRelation(rel))
        return false;
    LocalTransactionId curLxid = t_thrd.proc ? t_thrd.proc->lxid : InvalidLocalTransactionId;
    CommandId curCid = GetCurrentCommandId(false);
    Oid relId = RelationGetRelid(rel);
    if (likely(state.pureCacheLxid == curLxid && state.pureCacheCid == curCid && state.pureCacheRelId == relId)) {
        return requireSingleRte ? state.pureCacheSingle : state.pureCacheMulti;
    }
    PlannedStmt *ps = NULL;
    if (u_sess->exec_cxt.CurrentOpFusionObj != NULL &&
        u_sess->exec_cxt.CurrentOpFusionObj->m_global != NULL) {
        ps = u_sess->exec_cxt.CurrentOpFusionObj->m_global->m_planstmt;
    } else if (ActivePortal != NULL) {
        if (ActivePortal->queryDesc != NULL)
            ps = ActivePortal->queryDesc->plannedstmt;
        else if (ActivePortal->top_estate != NULL)
            ps = ActivePortal->top_estate->es_plannedstmt;
        else if (list_length(ActivePortal->stmts) == 1) {
            Node *node = (Node *)linitial(ActivePortal->stmts);
            if (node && IsA(node, PlannedStmt))
                ps = (PlannedStmt *)node;
        }
    }
    bool multiOk = false;
    bool singleOk = false;
    if (ps != NULL && !ps->hasModifyingCTE && ps->subplans == NIL && list_length(ps->resultRelations) == 1) {
        multiOk = true;
        singleOk = (list_length(ps->rtable) == 1 && !ps->hasReturning);
    }
    state.pureCacheLxid = curLxid;
    state.pureCacheCid = curCid;
    state.pureCacheRelId = relId;
    state.pureCacheMulti = multiOk;
    state.pureCacheSingle = singleOk;
    return requireSingleRte ? singleOk : multiOk;
}

static void finishDeferredBulkIndexes()
{
    if (!state.bulkDeferActive)
        return;
    uint32_t db = state.bulkDeferDb;
    uint32_t heapRel = state.bulkDeferHeapRel;
    uint32_t cid = state.bulkDeferCid;
    uint32_t nidx = state.bulkDeferNidx;
    CachedIdxMeta idxs[16];
    memcpy(idxs, state.bulkDeferIdxs, nidx * sizeof(CachedIdxMeta));
    state.bulkDeferActive = false;
    state.bulkDeferNidx = 0;

    for (uint32_t i = 0; i < nidx; ++i) {
        IndexBuildFastHdr hdr = {};
        hdr.heap_rel = heapRel;
        hdr.is_unique = idxs[i].isUnique ? 1u : 0u;
        hdr.attno = idxs[i].attno;
        hdr.attcacheoff = idxs[i].attcacheoff;
        hdr.atttypid = idxs[i].atttypid;
        hdr.off_infomask = (uint32_t)offsetof(HeapTupleHeaderData, t_infomask);
        hdr.off_hoff = (uint32_t)offsetof(HeapTupleHeaderData, t_hoff);
        hdr.off_bits = (uint32_t)offsetof(HeapTupleHeaderData, t_bits);
        RowCommand q = {0, INDEX_BUILD_FAST, db, idxs[i].idxRelNode, cid + 1u, sizeof(hdr), FLAG_SKIP_JOURNAL};
        RowReply rep = {};
        rowCheck(rowExecNoThrow(q, &hdr, sizeof(hdr), NULL, 0, &rep));
        if (rep.code == 1)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
        rowCheck(rep.code == 0);
    }
}

static void flushWritesInternal(uint32_t extraFlags, bool asyncOk = false, bool *outDeferred = NULL)
{
    if (outDeferred)
        *outDeferred = false;
    if (state.batchCount == 0) {
        if (!asyncOk && state.asyncIsWriteBatch)
            reapAsyncIfPending();
        if (state.bulkDeferActive && (extraFlags & FLAG_DEFER_IDX) == 0u)
            finishDeferredBulkIndexes();
        return;
    }
    uint32_t count = state.batchCount;
    uint32_t bytes = state.batchBytes;
    uint32_t db = state.batchDb;
    uint32_t rel = state.batchRel;
    uint32_t cid = state.batchCid;
    const uint8_t *srcBuf = state.batchUseInline ? state.singleRowInline : state.batchBuf;
    state.batchCount = 0;
    state.batchBytes = 0;
    state.batchUseInline = false;

    // If bulk defer is active and we are finishing (commit or non-defer flush),
    // flush this last heap batch WITHOUT commit, build deferred indexes bottom-up, THEN commit!
    bool needBuildThenCommit = state.bulkDeferActive && ((extraFlags & FLAG_AND_COMMIT_PURE) != 0u);
    uint32_t sendFlags = extraFlags;
    if (needBuildThenCommit)
        sendFlags = (sendFlags & ~FLAG_AND_COMMIT_PURE) | FLAG_DEFER_IDX;
    else if (state.bulkDeferActive)
        sendFlags |= FLAG_DEFER_IDX;

    uint32_t flags = prepareTxnFlags(cid, true) | sendFlags;
    RowCommand q = {0, INSERT_BATCH, db, rel, cid, bytes, flags | count};
    if (state.inprocMode) {
        RowReply rep = {};
        rowCheck(rowExecNoThrow(q, srcBuf, bytes, NULL, 0, &rep));
        if (rep.code == ROW_ERR_UNIQUE)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
        rowCheck(rep.code == 0);
        if (outDeferred)
            *outDeferred = (rep.bytes == 1u);
        if (state.bulkDeferActive && (extraFlags & FLAG_DEFER_IDX) == 0u) {
            finishDeferredBulkIndexes();
            if (needBuildThenCommit) {
                uint32_t cflags = extraFlags & FLAG_SYNC_OFF;
                RowCommand cq = {0, COMMIT_PURE, 0, 0, 0, 0, cflags};
                RowReply crep = {};
                rowCheck(rowExecNoThrow(cq, NULL, 0, NULL, 0, &crep) && crep.code == 0);
            }
        }
        return;
    }
    reapAsyncIfPending();
    memcpy(state.shm->data, srcBuf, bytes);
    if (asyncOk && extraFlags == 0u) {
        // Pipelined async INSERT_BATCH: overlap gaussdb row generation with DStore BatchInsert!
        shmPostAsync(q, bytes);
        state.asyncIsWriteBatch = true;
        return;
    }
    rowCheck(shmCallNoThrow(q, bytes));
    if (state.shm->reply.code == ROW_ERR_UNIQUE)
        ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
    rowCheck(state.shm->reply.code == 0);
}

void flushWrites()
{
    flushWritesInternal(0u, false);
}

void flushWritesOnCci()
{
    // Pure single-row autocommit INSERT (W3a/W3b): defer to stageRows() so it executes
    // as ONE fused api_insert_row_fast(..., FLAG_AND_COMMIT_PURE | FLAG_SKIP_JOURNAL | syncFlag)
    // instead of premature INSERT_BATCH (with journal capture) + separate COMMIT_PURE.
    // Explicit tx blocks, subtransactions, and any subsequent DStore read/write still flush eagerly.
    if (likely(state.batchCount == 1 && !state.bulkDeferActive && state.inprocMode &&
               g_inprocApi && state.inprocSess && !state.failed &&
               !IsTransactionBlock() && GetCurrentTransactionNestLevel() <= 1 &&
               u_sess->SPI_cxt._connected < 0 &&
               !TransactionIdIsValid(GetTopTransactionIdIfAny()) &&
               t_thrd.xlog_cxt.XactLastRecEnd == 0)) {
        return;
    }
    flushWritesInternal(0u, false);
}

void stageRows()
{
    if (!state.registered)
        return;
    // Ultra-fast exit for pure-DStore autocommit RO queries (W4/W5/W6/W7/W11 RO 4t/8t/W12):
    // skips GetTopTransactionIdIfAny(), XactLastRecEnd, and flushWrites()!
    if (likely(state.inTxn && !state.dirty && state.inPureAuto && !state.isoRR &&
               !state.batchCount && !state.bulkDeferActive && !state.failed && !IsTransactionBlock())) {
        state.inTxn = false;
        state.inPureAuto = false;
        state.boundCid = InvalidCommandId;
        state.prefTid = 0;
        state.prefPtr = NULL;
        state.lastRefPtr = NULL;
        state.lastTid = 0;
        state.lastScanExhausted = false;
        state.localReadInXact = false;
        state.localReadInStmt = false;
        return;
    }
    bool mixed = TransactionIdIsValid(GetTopTransactionIdIfAny()) ||
                 (t_thrd.xlog_cxt.XactLastRecEnd != 0);
    // Ultra-fast 1-call fused insert+commit for pure-DStore autocommit INSERTs (W3a/W3b/last batch of W1)!
    if (!mixed && state.batchCount > 0 && !state.failed) {
        uint32_t syncFlag = (u_sess->attr.attr_storage.guc_synchronous_commit == SYNCHRONOUS_COMMIT_OFF) ? FLAG_SYNC_OFF : 0u;
        if (state.batchCount == 1 && !state.bulkDeferActive && state.inprocMode && g_inprocApi && state.inprocSess) {
            uint32_t db = state.batchDb, rel = state.batchRel, cid = state.batchCid;
            const uint8_t *srcBuf = state.batchUseInline ? state.singleRowInline : state.batchBuf;
            state.batchCount = 0;
            state.batchBytes = 0;
            state.batchUseInline = false;
            const BatchInsertRowHdr *rh = (const BatchInsertRowHdr *)srcBuf;
            const IndexKeySpec *specs = (const IndexKeySpec *)(srcBuf + sizeof(BatchInsertRowHdr));
            const void *encTup = srcBuf + sizeof(BatchInsertRowHdr) + rh->nidx * sizeof(IndexKeySpec);
            bool pureFast = (!state.inTxn && !state.fresh && !state.localReadInXact &&
                             !state.requireXid && !u_sess->og_lake_precommit_callbacks &&
                             u_sess->SPI_cxt._connected < 0 && !IsTransactionBlock() &&
                             !IsolationUsesXactSnapshot() && GetCurrentTransactionNestLevel() <= 1);
            uint32_t flags = (pureFast ? (FLAG_BEGIN_TX | FLAG_PURE_AUTO) : prepareTxnFlags(cid, true)) |
                             FLAG_AND_COMMIT_PURE | FLAG_SKIP_JOURNAL | syncFlag;
            // Mark inTxn=true BEFORE calling insert_row_fast so XACT_EVENT_ABORT always aborts
            // the DStore transaction if insert_row_fast returns unique violation (rep.code == 1)!
            if (pureFast) {
                state.inTxn = true;
                state.dirty = true;
                state.inPureAuto = true;
                state.depth = 1;
                state.boundCid = cid;
            }
            RowReply rep = {};
            int rc = g_inprocApi->insert_row_fast(state.inprocSess, db, rel, cid, flags,
                                                  specs, rh->nidx, encTup, rh->tup_len, &rep);
            if (unlikely(rc != 0)) {
                state.failed = true;
                rowCheck(false);
            }
            if (rep.code == ROW_ERR_UNIQUE)
                ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
            rowCheck(rep.code == 0);
            __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
            if (likely(pureFast)) {
                state.inTxn = false;
                state.dirty = false;
                state.inPureAuto = false;
                state.depth = 0;
                state.boundCid = InvalidCommandId;
            } else {
                resetTxnStateOnly();
            }
            return;
        }
        flushWritesInternal(FLAG_AND_COMMIT_PURE | FLAG_SKIP_JOURNAL | syncFlag, false);
        __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
        resetTxnStateOnly();
        return;
    }
    flushWrites();
    rowCheck(!state.failed);
    if (!state.inTxn || !rowIsConnected())
        return;
    if (!state.dirty) {
        if (likely(state.inPureAuto && !state.isoRR && !IsTransactionBlock())) {
            state.inTxn = false;
            state.inPureAuto = false;
            state.boundCid = InvalidCommandId;
            state.prefTid = 0;
            state.prefPtr = NULL;
            state.lastRefPtr = NULL;
            state.lastTid = 0;
            state.lastScanExhausted = false;
            state.localReadInXact = false;
            state.localReadInStmt = false;
            return;
        }
        RowCommand q = {0, COMMIT_RO, 0, 0, 0, 0, 0};
        if (state.inprocMode) {
            RowReply rep = {};
            rowCheck(rowExecNoThrow(q, NULL, 0, NULL, 0, &rep) && rep.code == 0);
        } else {
            shmPostAsync(q, 0);
        }
        resetTxnStateOnly();
        return;
    }

    // Re-check mixed after flushWrites
    mixed = TransactionIdIsValid(GetTopTransactionIdIfAny()) ||
            (t_thrd.xlog_cxt.XactLastRecEnd != 0);
    if (!mixed) {
        // Pure-DStore write transaction: commit directly in parallel via DStore WAL!
        uint32_t flags = (u_sess->attr.attr_storage.guc_synchronous_commit == SYNCHRONOUS_COMMIT_OFF) ? FLAG_SYNC_OFF : 0u;
        RowCommand q = {0, COMMIT_PURE, 0, 0, 0, 0, flags};
        RowReply rep = {};
        rowCheck(rowExecNoThrow(q, NULL, 0, NULL, 0, &rep) && rep.code == 0);
        __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
        resetTxnStateOnly();
        return;
    }

    // Mixed transaction (openGauss AStore/UStore/Catalog + DStore): full crash-safe STAGE protocol!
    ForceSyncCommit();
    RowCommand q = {GetTopTransactionId(), STAGE, 0, 0, 0, 0, 0};
    RowReply rep = {};
    rowCheck(rowExecNoThrow(q, NULL, 0, NULL, 0, &rep) && rep.code == 0);
    state.staged = true;
}

void finishRows()
{
    if (state.staged && rowIsConnected()) {
        __atomic_fetch_add(&latestMixedCommitGen, 1, __ATOMIC_RELEASE);
        __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
        RowCommand q = {0, COMMIT_TX, 0, 0, 0, 0, 0};
        RowReply rep = {};
        bool ok = rowExecNoThrow(q, NULL, 0, NULL, 0, &rep) && rep.code == 0;
        if (!ok) {
            resetRowHard();
            ereport(WARNING, (errmsg("DStore commit acknowledgment lost, recovery required on next access")));
        } else {
            resetTxnStateOnly();
        }
    } else if (!state.inTxn) {
        state.localReadInXact = false;
        state.localReadInStmt = false;
    }
}

static const CachedRelIdxEntry *getCachedRelIndexes(Relation heap)
{
    Oid relId = RelationGetRelid(heap);
    Oid relNode = heap->rd_node.relNode;
    int slot = (int)(relId & 15u);
    CachedRelIdxEntry *entry = &state.idxCache[slot];
    if (entry->valid && entry->relId == relId && entry->relNode == relNode && state.registered)
        return entry;

    List *indexes = RelationGetIndexList(heap);
    ListCell *it = NULL;
    uint32_t n = 0;
    bool allFixed = true;
    TupleDesc desc = RelationGetDescr(heap);
    foreach (it, indexes) {
        Relation index = index_open(lfirst_oid(it), RowExclusiveLock);
        if (index->rd_index->indisready && n < 16) {
            int attr = index->rd_index->indkey.values[0];
            Form_pg_attribute att = TupleDescAttr(desc, attr - 1);
            int32 fixedOff = att->attcacheoff;
            if (fixedOff < 0) {
                int32 off = 0;
                bool ok = true;
                for (int c = 0; c < attr - 1; ++c) {
                    Form_pg_attribute pa = TupleDescAttr(desc, c);
                    if (pa->attlen <= 0) { ok = false; break; }
                    off = att_align_nominal(off, pa->attalign);
                    off += pa->attlen;
                }
                if (ok)
                    fixedOff = att_align_nominal(off, att->attalign);
            }
            if (fixedOff < 0)
                allFixed = false;
            entry->idxs[n].idxRelNode = index->rd_node.relNode;
            entry->idxs[n].attno = (int16)attr;
            entry->idxs[n].attcacheoff = fixedOff;
            entry->idxs[n].atttypid = att->atttypid;
            entry->idxs[n].isUnique = index->rd_index->indisunique;
            ++n;
        }
        index_close(index, RowExclusiveLock);
    }
    list_free(indexes);
    entry->relId = relId;
    entry->relNode = relNode;
    entry->nidx = n;
    entry->allFixedOffset = allFixed;
    entry->valid = state.registered;
    return entry;
}

static inline int64 fastReadFixedInt(const uint8_t *base, int32 off, Oid typid)
{
    if (typid == INT8OID) {
        int64 v;
        memcpy(&v, base + off, 8);
        return v;
    }
    if (typid == INT4OID) {
        int32 v;
        memcpy(&v, base + off, 4);
        return v;
    }
    int16 v;
    memcpy(&v, base + off, 2);
    return v;
}

static uint32_t extractIndexKeys(Relation heap, HeapTuple tup, IndexKeySpec *out, uint32_t maxKeys)
{
    if (!heap->rd_rel->relhasindex)
        return 0;
    const CachedRelIdxEntry *meta = getCachedRelIndexes(heap);
    uint32_t n = (meta->nidx < maxKeys) ? meta->nidx : maxKeys;
    if (likely(meta->allFixedOffset && !HeapTupleHasNulls(tup))) {
        const uint8_t *data = (const uint8_t *)tup->t_data + tup->t_data->t_hoff;
        for (uint32_t i = 0; i < n; ++i) {
            out[i].idx_rel = meta->idxs[i].idxRelNode;
            out[i].flags = meta->idxs[i].isUnique ? 0x100u : 0u;
            out[i].key = fastReadFixedInt(data, meta->idxs[i].attcacheoff, meta->idxs[i].atttypid);
        }
        return n;
    }
    TupleDesc desc = RelationGetDescr(heap);
    for (uint32_t i = 0; i < n; ++i) {
        bool isNull = false;
        Datum key = heap_getattr(tup, meta->idxs[i].attno, desc, &isNull);
        out[i].idx_rel = meta->idxs[i].idxRelNode;
        out[i].flags = (meta->idxs[i].isUnique ? 0x100u : 0u) | (isNull ? 0x200u : 0u);
        out[i].key = isNull ? 0 : integerKey(key, meta->idxs[i].atttypid);
    }
    return n;
}

static uint32_t extractIndexUpdateSpecs(Relation heap, HeapTuple oldTup, HeapTuple newTup,
                                        IndexUpdateSpec *out, uint32_t maxKeys)
{
    if (!heap->rd_rel->relhasindex)
        return 0;
    const CachedRelIdxEntry *meta = getCachedRelIndexes(heap);
    uint32_t n = (meta->nidx < maxKeys) ? meta->nidx : maxKeys;
    if (likely(meta->allFixedOffset && !HeapTupleHasNulls(oldTup) && !HeapTupleHasNulls(newTup))) {
        const uint8_t *oldData = (const uint8_t *)oldTup->t_data + oldTup->t_data->t_hoff;
        const uint8_t *newData = (const uint8_t *)newTup->t_data + newTup->t_data->t_hoff;
        for (uint32_t i = 0; i < n; ++i) {
            int64 oldVal = fastReadFixedInt(oldData, meta->idxs[i].attcacheoff, meta->idxs[i].atttypid);
            int64 newVal = fastReadFixedInt(newData, meta->idxs[i].attcacheoff, meta->idxs[i].atttypid);
            out[i].idx_rel = meta->idxs[i].idxRelNode;
            out[i].flags = (meta->idxs[i].isUnique ? 0x100u : 0u) | ((oldVal != newVal) ? 0x800u : 0u);
            out[i].old_key = oldVal;
            out[i].new_key = newVal;
        }
        return n;
    }
    TupleDesc desc = RelationGetDescr(heap);
    for (uint32_t i = 0; i < n; ++i) {
        bool oldNull = false, newNull = false;
        Datum ok = heap_getattr(oldTup, meta->idxs[i].attno, desc, &oldNull);
        Datum nk = heap_getattr(newTup, meta->idxs[i].attno, desc, &newNull);
        int64 oldVal = oldNull ? 0 : integerKey(ok, meta->idxs[i].atttypid);
        int64 newVal = newNull ? 0 : integerKey(nk, meta->idxs[i].atttypid);
        bool changed = (oldNull != newNull) || (!oldNull && oldVal != newVal);
        out[i].idx_rel = meta->idxs[i].idxRelNode;
        out[i].flags = (meta->idxs[i].isUnique ? 0x100u : 0u) |
                       (oldNull ? 0x200u : 0u) | (newNull ? 0x400u : 0u) |
                       (changed ? 0x800u : 0u);
        out[i].old_key = oldVal;
        out[i].new_key = newVal;
    }
    return n;
}

static TM_Result rowModify(Relation rel, RowOp op, ItemPointer item, HeapTuple tup,
                           TM_FailureData *failure = NULL, bool noWait = false)
{
    if (op != LOCK_ROW && tup && (tup->t_len > MAX_ROW || HeapTupleHasExternal(tup)))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("DStore row requires an inline tuple of at most %u bytes", MAX_ROW)));

    CommandId cid = GetCurrentCommandId(true);

    // 1. Fast batched INSERT path (batches multi-row INSERT INTO ... SELECT into 256-row batches!)
    if (op == INSERT_ROW && !state.fresh && !needPgXid(rel) && tup->t_len <= 65536) {
        ensureConnected();
        IndexKeySpec specs[16];
        bool skipIdxExtract = (state.bulkDeferActive &&
                               state.bulkDeferDb == rel->rd_node.dbNode &&
                               state.bulkDeferHeapRel == rel->rd_node.relNode &&
                               state.bulkDeferCid == cid);
        uint32_t nidx = skipIdxExtract ? 0u : extractIndexKeys(rel, tup, specs, 16);
        uint32_t need = sizeof(BatchInsertRowHdr) + nidx * sizeof(IndexKeySpec) + align8(tup->t_len);
        uint32_t maxRows = state.inprocMode ? 512u : 128u;
        uint32_t maxBytes = state.inprocMode ? (500u * 1024u) : (220u * 1024u);
        if (state.batchCount > 0 &&
            (state.batchDb != rel->rd_node.dbNode || state.batchRel != rel->rd_node.relNode ||
             state.batchCid != cid || state.batchCount >= maxRows || state.batchBytes + need > maxBytes)) {
            bool pureStmt = isPureSingleTargetStmt(rel, false);
            uint32_t jFlag = pureStmt ? FLAG_SKIP_JOURNAL : 0u;
            const CachedRelIdxEntry *meta = (pureStmt && state.inprocMode && rel->rd_rel->relhasindex &&
                                             state.batchDb == rel->rd_node.dbNode &&
                                             state.batchRel == rel->rd_node.relNode &&
                                             state.batchCid == cid && state.batchCount >= 128)
                                                ? getCachedRelIndexes(rel)
                                                : NULL;
            if (meta && meta->nidx > 0 && meta->allFixedOffset) {
                jFlag |= FLAG_DEFER_IDX;
            }
            bool deferred = false;
            flushWritesInternal(jFlag, !state.inprocMode, &deferred);
            if (deferred && !state.bulkDeferActive && meta) {
                state.bulkDeferActive = true;
                state.bulkDeferDb = rel->rd_node.dbNode;
                state.bulkDeferHeapRel = rel->rd_node.relNode;
                state.bulkDeferCid = cid;
                state.bulkDeferNidx = meta->nidx;
                memcpy(state.bulkDeferIdxs, meta->idxs, meta->nidx * sizeof(CachedIdxMeta));
            }
        }
        uint8_t *p = NULL;
        if (state.batchCount == 0 && need <= sizeof(state.singleRowInline)) {
            state.batchDb = rel->rd_node.dbNode;
            state.batchRel = rel->rd_node.relNode;
            state.batchCid = cid;
            state.batchBytes = 0;
            state.batchUseInline = true;
            p = state.singleRowInline;
        } else {
            uint32_t wantCap = state.inprocMode ? (524u * 1024u) : (256u * 1024u);
            if (!state.batchBuf || state.batchCap < wantCap) {
                uint8_t *nb = (uint8_t *)realloc(state.batchBuf, wantCap);
                rowCheck(nb != NULL);
                state.batchBuf = nb;
                state.batchCap = wantCap;
            }
            if (state.batchCount == 0) {
                state.batchDb = rel->rd_node.dbNode;
                state.batchRel = rel->rd_node.relNode;
                state.batchCid = cid;
                state.batchBytes = 0;
                state.batchUseInline = false;
            } else if (state.batchUseInline) {
                memcpy(state.batchBuf, state.singleRowInline, state.batchBytes);
                state.batchUseInline = false;
            }
            p = state.batchBuf + state.batchBytes;
        }
        BatchInsertRowHdr rh = {tup->t_len, nidx};
        memcpy(p, &rh, sizeof(rh));
        p += sizeof(rh);
        if (nidx) {
            memcpy(p, specs, nidx * sizeof(IndexKeySpec));
            p += nidx * sizeof(IndexKeySpec);
        }
        encodePayload(p, rel, tup);
        state.batchBytes += need;
        ++state.batchCount;
        // Mark placeholder tid (callers with triggers/lake bypass batch path above)
        ItemPointerSet(&tup->t_self, 1, 1);
        tup->t_tableOid = RelationGetRelid(rel);
        tup->t_data->t_ctid = tup->t_self;
        return TM_Ok;
    }

    flushWrites();

    if (op == INSERT_ROW) {
        IndexKeySpec specs[16];
        uint32_t nidx = extractIndexKeys(rel, tup, specs, 16);
        uint32_t hdrBytes = nidx * sizeof(IndexKeySpec);
        uint32_t reqLen = hdrBytes + tup->t_len;
        uint32_t flags = prepareTxnFlags(cid, true);
        uint8_t stackReq[4096];
        uint8_t *reqDst = state.inprocMode
            ? ((reqLen <= sizeof(stackReq)) ? stackReq : ensureIoBuf())
            : (reapAsyncIfPending(), state.shm->data);
        if (nidx)
            memcpy(reqDst, specs, hdrBytes);
        encodePayload(reqDst + hdrBytes, rel, tup);
        RowCommand q = {0, INSERT_FUSED, rel->rd_node.dbNode, rel->rd_node.relNode,
                        cid, reqLen, flags | nidx};
        RowReply rep = {};
        rowCheck(rowExecNoThrow(q, reqDst, reqLen, NULL, 0, &rep));
        if (rep.code == ROW_ERR_UNIQUE)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
        rowCheck(rep.code == 0);
        rowSetTid(&tup->t_self, rep.tid);
        tup->t_tableOid = RelationGetRelid(rel);
        tup->t_data->t_ctid = tup->t_self;
        return TM_Ok;
    }

    bool epq = item && rowGetTid(item) == state.epqTid;
    HeapTupleData oldData = {};
    HeapTuple old = NULL;
    HeapTuple allocOld = NULL;
    if (item && op != LOCK_ROW && rel->rd_rel->relhasindex) {
        if (epq) {
            old = state.epqTuple;
        } else {
            uint64 wantTid = rowGetTid(item);
            if (state.lastTid == wantTid && state.lastRel == rel->rd_node.relNode && state.lastLen > 0) {
                // Zero-IPC hit from last fetched tuple!
                oldData.t_self = *item;
                oldData.t_len = state.lastLen;
                oldData.t_data = (HeapTupleHeader)getLastFetchedPtr();
                old = &oldData;
            } else {
                oldData.t_self = *item;
                if (!rowFetch(rel, &oldData))
                    ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE), errmsg("missing DStore index source")));
                old = &oldData;
                allocOld = (HeapTuple)((char *)oldData.t_data - HEAPTUPLESIZE);
            }
        }
    }

    state.epqTid = 0;
    state.epqTuple = NULL;
    if (epq)
        state.fresh = true;
    uint32_t flags = prepareTxnFlags(cid, op != LOCK_ROW);
    if (epq)
        state.fresh = false;
    if (!state.inprocMode)
        reapAsyncIfPending();

    RowCommand q = {rowGetTid(item), op, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags};
    uint32_t reqLen = 0;
    bool fusedCommit = false;
    uint8_t stackReq[4096];
    uint8_t *reqDst = NULL;
    if (op == UPDATE_ROW || op == DELETE_ROW) {
        if (!epq && isPureSingleTargetStmt(rel, false))
            flags |= FLAG_SKIP_JOURNAL;
        if (!epq && state.lastScanExhausted && isPureSingleTargetStmt(rel, true)) {
            flags |= FLAG_AND_COMMIT_PURE;
            if (u_sess->attr.attr_storage.guc_synchronous_commit == SYNCHRONOUS_COMMIT_OFF)
                flags |= FLAG_SYNC_OFF;
            fusedCommit = true;
        }
    }
    if (op == UPDATE_ROW && state.inprocMode && g_inprocApi && state.inprocSess) {
        IndexUpdateSpec specs[16];
        uint32_t nidx = old ? extractIndexUpdateSpecs(rel, old, tup, specs, 16) : 0;
        TransactionId writer = needPgXid(rel)
                                   ? GetTopTransactionId()
                                   : GetTopTransactionIdIfAny();
        if (!TransactionIdIsValid(writer))
            writer = FrozenTransactionId;
        uint32_t uflags = flags | (epq ? 0x10000u : 0u);
        RowReply r = {};
        int rc = g_inprocApi->update_row_fast(state.inprocSess,
                                              rel->rd_node.dbNode, rel->rd_node.relNode,
                                              rowGetTid(item), cid, uflags,
                                              specs, nidx, tup->t_data, tup->t_len, (uint64_t)writer, &r);
        if (allocOld)
            pfree(allocOld);
        if (epq && old)
            heap_freetuple(old);
        if (unlikely(rc != 0)) {
            state.failed = true;
            rowCheck(false);
        }
        if (r.code == ROW_ERR_UNIQUE)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
        if (r.code != 0) {
            if (failure && (r.code == 3 || r.code == 4)) {
                failure->ctid = *item;
                failure->xmax = InvalidTransactionId;
                failure->cmax = InvalidCommandId;
                return r.code == 3 ? TM_Updated : TM_Deleted;
            }
            ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE), errmsg("DStore row conflict (reason %d)", r.code)));
        }
        if (fusedCommit) {
            __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
            resetTxnStateOnly();
        }
        if (tup) {
            rowSetTid(&tup->t_self, r.tid);
            tup->t_tableOid = RelationGetRelid(rel);
            tup->t_data->t_ctid = tup->t_self;
        }
        return TM_Ok;
    }

    if (op == DELETE_ROW && state.inprocMode && g_inprocApi && state.inprocSess) {
        IndexKeySpec specs[16];
        uint32_t nidx = old ? extractIndexKeys(rel, old, specs, 16) : 0;
        uint32_t dflags = flags | (epq ? 0x10000u : 0u);
        RowReply r = {};
        int rc = g_inprocApi->delete_row_fast(state.inprocSess,
                                              rel->rd_node.dbNode, rel->rd_node.relNode,
                                              rowGetTid(item), cid, dflags,
                                              specs, nidx, &r);
        if (allocOld)
            pfree(allocOld);
        if (epq && old)
            heap_freetuple(old);
        if (unlikely(rc != 0)) {
            state.failed = true;
            rowCheck(false);
        }
        if (r.code != 0) {
            if (failure && (r.code == 3 || r.code == 4)) {
                failure->ctid = *item;
                failure->xmax = InvalidTransactionId;
                failure->cmax = InvalidCommandId;
                return r.code == 3 ? TM_Updated : TM_Deleted;
            }
            ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE), errmsg("DStore row conflict (reason %d)", r.code)));
        }
        if (fusedCommit) {
            __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
            resetTxnStateOnly();
        }
        return TM_Ok;
    }

    if (op == UPDATE_ROW) {
        IndexUpdateSpec specs[16];
        uint32_t nidx = old ? extractIndexUpdateSpecs(rel, old, tup, specs, 16) : 0;
        uint32_t hdrBytes = nidx * sizeof(IndexUpdateSpec);
        reqLen = hdrBytes + tup->t_len;
        reqDst = state.inprocMode ? ((reqLen <= sizeof(stackReq)) ? stackReq : ensureIoBuf()) : state.shm->data;
        if (nidx)
            memcpy(reqDst, specs, hdrBytes);
        encodePayload(reqDst + hdrBytes, rel, tup);
        q.op = UPDATE_FUSED;
        q.bytes = reqLen;
        q.param = flags | nidx | (epq ? 0x10000u : 0u);
    } else if (op == DELETE_ROW) {
        IndexKeySpec specs[16];
        uint32_t nidx = old ? extractIndexKeys(rel, old, specs, 16) : 0;
        uint32_t hdrBytes = nidx * sizeof(IndexKeySpec);
        reqLen = hdrBytes;
        reqDst = state.inprocMode ? stackReq : state.shm->data;
        if (nidx)
            memcpy(reqDst, specs, hdrBytes);
        q.op = DELETE_FUSED;
        q.bytes = reqLen;
        q.param = flags | nidx | (epq ? 0x10000u : 0u);
    } else { // LOCK_ROW
        q.param = flags | (noWait ? 1u : 0u);
    }

    uint8_t *respDst = (op == LOCK_ROW) ? (state.inprocMode ? ensureIoBuf() : state.shm->data) : NULL;
    uint32_t respCap = (op == LOCK_ROW) ? SHM_DATA_BYTES : 0u;
    RowReply r = {};
    uint32_t rlen = 0;
    rowCheck(rowExecNoThrow(q, reqDst, reqLen, respDst, respCap, &r, &rlen));
    if (allocOld)
        pfree(allocOld);
    if (epq && old)
        heap_freetuple(old);

    if (r.code == ROW_ERR_UNIQUE && op == UPDATE_ROW)
        ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
    if (r.code != 0) {
        if (failure && (r.code == 3 || r.code == 4)) {
            failure->ctid = *item;
            failure->xmax = InvalidTransactionId;
            failure->cmax = InvalidCommandId;
            return r.code == 3 ? TM_Updated : TM_Deleted;
        }
        if (noWait)
            ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE), errmsg("DStore row lock unavailable")));
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE), errmsg("DStore row conflict (reason %d)", r.code)));
    }
    if (fusedCommit) {
        __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
        resetTxnStateOnly();
    }
    if (op == LOCK_ROW && tup && rlen >= sizeof(PackedRowHdr)) {
        // LOCK_ROW already returned the locked tuple! Populate tup directly (0 extra FETCH IPC!)
        PackedRowHdr hdr;
        memcpy(&hdr, respDst, sizeof(hdr));
        const uint8_t *raw = respDst + sizeof(hdr);
        saveLastFetched(rel->rd_node.relNode, hdr.tid, raw, hdr.len);
        HeapTuple locked = allocTupleFromRaw(rel, hdr.tid, raw, hdr.len);
        *tup = *locked;
    } else if (tup && op == UPDATE_ROW) {
        rowSetTid(&tup->t_self, r.tid);
        tup->t_tableOid = RelationGetRelid(rel);
        tup->t_data->t_ctid = tup->t_self;
    }
    return TM_Ok;
}

static void rowRemember(HeapTuple t)
{
    MemoryContext save = MemoryContextSwitchTo(u_sess->top_transaction_mem_cxt);
    state.epqTid = rowGetTid(&t->t_self);
    if (state.epqTuple)
        heap_freetuple(state.epqTuple);
    state.epqTuple = heap_copytuple(t);
    MemoryContextSwitchTo(save);
}

HeapTuple rowNewest(Relation rel, ItemPointer tid)
{
    flushWrites();
    CommandId cid = GetCurrentCommandId(false);
    uint32_t flags = prepareTxnFlags(cid, false);
    RowCommand q = {rowGetTid(tid), NEWEST, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags};
    RowReply rep = {};
    uint32_t rlen = 0;
    uint8_t *buf = state.inprocMode ? ensureIoBuf() : state.shm->data;
    rowCheck(rowExecNoThrow(q, NULL, 0, buf, SHM_DATA_BYTES, &rep, &rlen) && rep.code == 0);
    if (rlen < sizeof(PackedRowHdr))
        return NULL;
    PackedRowHdr hdr;
    memcpy(&hdr, buf, sizeof(hdr));
    const uint8_t *raw = buf + sizeof(hdr);
    HeapTuple t = allocTupleFromRaw(rel, hdr.tid, raw, hdr.len);
    rowRemember(t);
    return t;
}

// Pipelined double-buffered streaming SeqScan (in-place zero-copy tuples + async chunk prefetch!)
struct RowScan {
    MemoryContext cxt;
    uint64_t scanId;
    uint8_t *chunkBuf;
    uint32_t chunkCap;
    uint32_t chunkLen;
    uint32_t chunkPos;
    bool usingSharedBuf;
    uint8_t *nextChunkBuf;
    uint32_t nextChunkCap;
    uint32_t nextChunkLen;
    bool nextRemoteMore;
    bool hasPrefetched;
    bool asyncInFlight;
    HeapTupleData curTup;
    bool started;
    bool remoteMore;
};

static RowScan *rowScan(TableScanDesc desc)
{
    return (RowScan *)((HeapScanDesc)desc + 1);
}

static void savePrefetchScanIfAny()
{
    RowScan *scan = state.prefetchScan;
    state.prefetchScan = NULL;
    if (!scan || !scan->asyncInFlight)
        return;
    scan->asyncInFlight = false;
    rowCheck(state.shm->reply.code == 0);
    uint32_t len = state.shm->resp_len;
    scan->nextRemoteMore = (state.shm->resp_more != 0);
    scan->nextChunkLen = len;
    if (len > 0) {
        if (len > scan->nextChunkCap) {
            if (scan->nextChunkBuf) pfree(scan->nextChunkBuf);
            scan->nextChunkCap = (len < 280 * 1024u) ? (280 * 1024u) : len;
            scan->nextChunkBuf = (uint8_t *)MemoryContextAlloc(scan->cxt, scan->nextChunkCap);
        }
        memcpy(scan->nextChunkBuf, state.shm->data, len);
    }
    scan->hasPrefetched = true;
}

static void rowScanReset(TableScanDesc desc, bool freeBufs)
{
    RowScan *scan = rowScan(desc);
    if (scan->asyncInFlight) {
        reapAsyncIfPending();
    }
    bool needRemoteClose = scan->hasPrefetched ? scan->nextRemoteMore : scan->remoteMore;
    if (needRemoteClose && rowIsConnected() && !state.failed) {
        RowCommand q = {scan->scanId, SCAN_CLOSE, 0, 0, 0, 0, 0};
        RowReply rep = {};
        (void)rowExecNoThrow(q, NULL, 0, NULL, 0, &rep);
    }
    if (state.lastRefPtr != NULL) {
        state.lastRefPtr = NULL;
        state.lastTid = 0;
    }
    scan->scanId = 0;
    scan->started = false;
    scan->remoteMore = false;
    scan->hasPrefetched = false;
    scan->nextRemoteMore = false;
    scan->asyncInFlight = false;
    scan->chunkLen = 0;
    scan->chunkPos = 0;
    scan->nextChunkLen = 0;
    if (freeBufs) {
        if (scan->usingSharedBuf) {
            state.scanBufInUse = false;
            scan->usingSharedBuf = false;
            scan->chunkBuf = NULL;
            scan->chunkCap = 0;
        } else if (scan->chunkBuf) {
            pfree(scan->chunkBuf);
            scan->chunkBuf = NULL;
            scan->chunkCap = 0;
        }
        if (scan->nextChunkBuf) { pfree(scan->nextChunkBuf); scan->nextChunkBuf = NULL; scan->nextChunkCap = 0; }
    }
}

static HeapTuple rowNext(TableScanDesc desc, ScanDirection direction)
{
    RowScan *scan = rowScan(desc);
    if (!ScanDirectionIsForward(direction))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DStore row scan requires forward direction")));

    Relation rel = desc->rs_rd;
    for (;;) {
        if (!scan->started || scan->chunkPos >= scan->chunkLen) {
            if (scan->started && !scan->remoteMore && !scan->asyncInFlight && !scan->hasPrefetched)
                return NULL;
            flushWrites();
            CommandId cid = GetCurrentCommandId(false);
            uint32_t flags = prepareTxnFlags(cid, false);

            if (state.inprocMode) {
                if (!scan->started)
                    scan->scanId = ++state.nextScanId;
                if (state.lastRefPtr != NULL && scan->chunkBuf != NULL &&
                    state.lastRefPtr >= scan->chunkBuf && state.lastRefPtr < scan->chunkBuf + scan->chunkCap) {
                    state.lastRefPtr = NULL;
                    state.lastTid = 0;
                }
                if (!scan->chunkBuf) {
                    if (!state.scanBufInUse) {
                        if (!state.scanBuf) {
                            state.scanBuf = (uint8_t *)malloc(280u * 1024u);
                            rowCheck(state.scanBuf != NULL);
                        }
                        state.scanBufInUse = true;
                        scan->usingSharedBuf = true;
                        scan->chunkBuf = state.scanBuf;
                        scan->chunkCap = 280u * 1024u;
                    } else {
                        scan->usingSharedBuf = false;
                        scan->chunkCap = 280u * 1024u;
                        scan->chunkBuf = (uint8_t *)MemoryContextAlloc(scan->cxt, scan->chunkCap);
                    }
                }
                uint32_t rlen = 0, rmore = 0;
                uint32_t sflags = scan->started ? (flags & ~FLAG_BEGIN_TX) : flags;
                int frc = g_inprocApi->seq_scan_fast(
                    state.inprocSess,
                    rel->rd_node.dbNode, rel->rd_node.relNode, cid, sflags,
                    scan->scanId, scan->started ? 0 : 1,
                    scan->chunkBuf, scan->chunkCap, &rlen, &rmore);
                if (unlikely(frc != 0)) {
                    state.failed = true;
                    rowCheck(false);
                }
                scan->started = true;
                scan->remoteMore = (rmore != 0);
                // If a single row exceeded 280KB, grow chunkBuf to SHM_DATA_BYTES and pull overflow
                if (rlen == 0 && scan->remoteMore && scan->chunkCap < SHM_DATA_BYTES) {
                    if (scan->usingSharedBuf) {
                        state.scanBufInUse = false;
                        scan->usingSharedBuf = false;
                    } else {
                        pfree(scan->chunkBuf);
                    }
                    scan->chunkCap = SHM_DATA_BYTES;
                    scan->chunkBuf = (uint8_t *)MemoryContextAlloc(scan->cxt, scan->chunkCap);
                    int frc2 = g_inprocApi->seq_scan_fast(
                        state.inprocSess,
                        rel->rd_node.dbNode, rel->rd_node.relNode, cid, flags & ~FLAG_BEGIN_TX,
                        scan->scanId, 0, scan->chunkBuf, scan->chunkCap, &rlen, &rmore);
                    if (unlikely(frc2 != 0)) {
                        state.failed = true;
                        rowCheck(false);
                    }
                    scan->remoteMore = (rmore != 0);
                }
                scan->chunkLen = rlen;
                scan->chunkPos = 0;
                if (rlen == 0)
                    return NULL;
            } else if (scan->asyncInFlight) {
                // Reap our prefetched chunk directly from SHM (0us wait if worker already finished!)
                bool ok = shmWaitReply(state.seq);
                state.asyncPending = false;
                state.prefetchScan = NULL;
                scan->asyncInFlight = false;
                if (!ok) {
                    resetRowHard();
                    state.failed = true;
                    ereport(ERROR, (errcode(ERRCODE_IO_ERROR), errmsg("lost DStore row transaction")));
                }
                rowCheck(state.shm->reply.code == 0);
                scan->remoteMore = (state.shm->resp_more != 0);
                uint32_t len = state.shm->resp_len;
                scan->chunkLen = len;
                scan->chunkPos = 0;
                if (len == 0)
                    return NULL;
                if (len > scan->chunkCap) {
                    if (scan->chunkBuf) pfree(scan->chunkBuf);
                    scan->chunkCap = (len < 280 * 1024u) ? (280 * 1024u) : len;
                    scan->chunkBuf = (uint8_t *)MemoryContextAlloc(scan->cxt, scan->chunkCap);
                }
                memcpy(scan->chunkBuf, state.shm->data, len);
                if (scan->remoteMore) {
                    RowCommand pref = {scan->scanId, SCAN_MORE, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags & ~FLAG_BEGIN_TX};
                    shmPostAsync(pref, 0);
                    scan->asyncInFlight = true;
                    state.prefetchScan = scan;
                }
            } else if (scan->hasPrefetched) {
                // Swap stashed buffer in O(1) without copying!
                uint8_t *tmpBuf = scan->chunkBuf;
                uint32_t tmpCap = scan->chunkCap;
                scan->chunkBuf = scan->nextChunkBuf;
                scan->chunkCap = scan->nextChunkCap;
                scan->chunkLen = scan->nextChunkLen;
                scan->chunkPos = 0;
                scan->remoteMore = scan->nextRemoteMore;
                scan->nextChunkBuf = tmpBuf;
                scan->nextChunkCap = tmpCap;
                scan->nextChunkLen = 0;
                scan->hasPrefetched = false;
                if (scan->chunkLen == 0)
                    return NULL;
                if (scan->remoteMore) {
                    RowCommand pref = {scan->scanId, SCAN_MORE, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags & ~FLAG_BEGIN_TX};
                    shmPostAsync(pref, 0);
                    scan->asyncInFlight = true;
                    state.prefetchScan = scan;
                }
            } else {
                if (!scan->started)
                    scan->scanId = ++state.nextScanId;
                RowCommand q = {scan->scanId, scan->started ? SCAN_MORE : SCAN, rel->rd_node.dbNode, rel->rd_node.relNode,
                                cid, 0, flags};
                rowCheck(shmCallNoThrow(q, 0) && state.shm->reply.code == 0);
                scan->started = true;
                scan->remoteMore = (state.shm->resp_more != 0);
                uint32_t len = state.shm->resp_len;
                scan->chunkLen = len;
                scan->chunkPos = 0;
                if (len == 0)
                    return NULL;
                if (len > scan->chunkCap) {
                    if (scan->chunkBuf) pfree(scan->chunkBuf);
                    scan->chunkCap = (len < 280 * 1024u) ? (280 * 1024u) : len;
                    scan->chunkBuf = (uint8_t *)MemoryContextAlloc(scan->cxt, scan->chunkCap);
                }
                memcpy(scan->chunkBuf, state.shm->data, len);
                // Immediately pipeline next chunk on worker core while gaussdb processes this chunk!
                if (scan->remoteMore) {
                    RowCommand pref = {scan->scanId, SCAN_MORE, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags & ~FLAG_BEGIN_TX};
                    shmPostAsync(pref, 0);
                    scan->asyncInFlight = true;
                    state.prefetchScan = scan;
                }
            }
        }

        while (scan->chunkPos + sizeof(PackedRowHdr) <= scan->chunkLen) {
            const PackedRowHdr *hdr = (const PackedRowHdr *)(scan->chunkBuf + scan->chunkPos);
            uint8_t *raw = scan->chunkBuf + scan->chunkPos + sizeof(PackedRowHdr);
            uint32_t step = sizeof(PackedRowHdr) + align8(hdr->len);
            rowCheck(scan->chunkPos + step <= scan->chunkLen);
            scan->chunkPos += step;

            // Patch header IN PLACE inside scan->chunkBuf (zero tupBuf memcpy, zero saveLastFetched memcpy!)
            patchTupleHeaderInPlace(rel, &scan->curTup, hdr->tid, raw, hdr->len);

            bool valid = true;
            if (desc->rs_nkeys)
                HeapKeyTest(&scan->curTup, ((HeapScanDesc)desc)->rs_tupdesc, desc->rs_nkeys, desc->rs_key, valid);
            if (valid) {
                state.lastTid = hdr->tid;
                state.lastRel = rel->rd_node.relNode;
                state.lastLen = hdr->len;
                state.lastRefPtr = raw;
                state.lastScanExhausted = (!scan->remoteMore && !scan->asyncInFlight && !scan->hasPrefetched &&
                                           scan->chunkPos >= scan->chunkLen);
                ((HeapScanDesc)desc)->rs_ctup = scan->curTup;
                return &((HeapScanDesc)desc)->rs_ctup;
            }
        }
    }
}
}
