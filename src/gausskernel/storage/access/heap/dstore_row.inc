/* High-performance native SQL row access for DStore (Wave 1).
 * Uses a persistent per-backend anonymous memfd shared-memory channel (~1us RTT)
 * with hybrid spin/futex wakeup, fused 1-RTT index+fetch & DML, write batching,
 * per-table dedicated heaps, fast pure-DStore parallel commits, and full
 * crash-safe manifest staging for mixed (openGauss + DStore) transactions.
 */
#include "../../../../../integration/dstore/row_protocol.h"
#include "nodes/execnodes.h"
#include "nodes/plannodes.h"
#include "storage/ipc.h"
#include "utils/inval.h"
#include "utils/portal.h"
#include <emmintrin.h>
#include <linux/futex.h>
#include <poll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>

#ifndef MFD_CLOEXEC
#define MFD_CLOEXEC 0x0001U
#endif

namespace OgDstore {
static inline bool rowTable(Relation rel)
{
    return rel->rd_node.spcNode == ROW_SPACE && rel->rd_rel->relkind == RELKIND_RELATION;
}

static inline uint32_t align8(uint32_t n) { return (n + 7u) & ~7u; }

struct RowScan;

struct CachedIdxMeta {
    Oid idxRelNode;
    int16 attno;
    Oid atttypid;
    bool isUnique;
};

struct CachedRelIdxEntry {
    Oid relId;
    Oid relNode;
    uint32_t nidx;
    bool valid;
    CachedIdxMeta idxs[16];
};

struct RowState {
    int fd;
    int shm_fd;
    ShmChannel *shm;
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
    // Per-backend relation->index metadata cache (invalidated by relcache callback)
    CachedRelIdxEntry idxCache[16];
};

static uint64 latestAnyCommitGen = 1;
static uint64 latestMixedCommitGen = 1;
static THR_LOCAL RowState state = {
    -1, -1, NULL, 0, false, false, NULL, false, false, false, false, false, false, false, false, false, 0,
    InvalidCommandId, 0, NULL, InvalidLocalTransactionId, false, false, InvalidCommandId, 0, 0,
    0, InvalidOid, NULL, 0, false,
    0, InvalidOid, 0, NULL, {0}, NULL, 0,
    0, 0, 0, 0, 0, NULL, 0,
    {}
};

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
    if (!state.localReadInXact || state.localReadLxid != curLxid) {
        state.localReadLxid = curLxid;
        state.localReadInXact = true;
        state.localReadInStmt = false;
        state.localReadAnyGen = __atomic_load_n(&latestAnyCommitGen, __ATOMIC_ACQUIRE);
    }
    if (!state.localReadInStmt || state.localReadCid != cur) {
        state.localReadInStmt = true;
        state.localReadCid = cur;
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
}

static void resetRowHard()
{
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
        if (code == 1)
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
                if (state.shm->reply.code == 1)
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

static void rowSetTid(ItemPointer item, uint64 raw)
{
    uint32 file = raw & 65535;
    uint32 block = (raw >> 16) & 0xffffffff;
    uint16 offset = raw >> 48;
    if (!offset || file >= 16384 || block >= (1U << 18))
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("DStore TID exceeds local range")));
    ItemPointerSet(item, (file << 18) | block, offset);
}

static uint64 rowGetTid(ItemPointer item)
{
    uint32 block = ItemPointerGetBlockNumber(item);
    return ((uint64)ItemPointerGetOffsetNumber(item) << 48) |
           ((uint64)(block & 0x3ffff) << 16) | (block >> 18);
}

void flushWrites();

static void ensureConnected()
{
    if (state.failed)
        resetRowHard();
    if (state.shm != NULL)
        return;
    if (ENABLE_THREAD_POOL || RecoveryInProgress() || IsolationIsSerializable())
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported DStore row session")));
    if (!state.registered) {
        RegisterXactCallback([](XactEvent event, void *) {
            if (event == XACT_EVENT_ABORT) {
                state.batchCount = 0;
                state.batchBytes = 0;
                if (state.shm != NULL && !state.failed && state.inTxn) {
                    RowCommand q = {0, ABORT_KEEP, 0, 0, 0, 0, 0};
                    if (!shmCallNoThrow(q, 0))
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
            if (event == SUBXACT_EVENT_ABORT_SUB) {
                state.fresh = false;
                state.epqTid = 0;
                state.epqTuple = NULL;
                state.batchCount = 0;
                state.batchBytes = 0;
            }
            if (!state.shm || state.failed || !state.inTxn || state.depth < 2 ||
                state.depth != GetCurrentTransactionNestLevel())
                return;
            if (event == SUBXACT_EVENT_COMMIT_SUB || event == SUBXACT_EVENT_ABORT_SUB) {
                if (event == SUBXACT_EVENT_COMMIT_SUB)
                    flushWrites();
                RowCommand q = {0, event == SUBXACT_EVENT_ABORT_SUB ? ROLLBACK_TO : RELEASE_SAVE,
                                0, 0, 0, 0, (uint32)state.depth};
                if (!shmCallNoThrow(q, 0) || state.shm->reply.code != 0)
                    state.failed = true;
                --state.depth;
            }
        }, NULL);
        on_proc_exit(rowExitCleanup, 0);
        CacheRegisterSessionRelcacheCallback(rowRelcacheInvalCallback, (Datum)0);
        state.registered = true;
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
static uint32_t prepareTxnFlags(CommandId cid, bool isWrite)
{
    ensureConnected();
    uint32_t flags = 0;
    if (!state.inTxn) {
        state.isoRR = IsolationUsesXactSnapshot();
        LocalTransactionId curLxid = t_thrd.proc ? t_thrd.proc->lxid : InvalidLocalTransactionId;
        bool hadLocalInXact = state.localReadInXact && state.localReadLxid == curLxid;
        bool hadLocalInStmt = hadLocalInXact && state.localReadInStmt && state.localReadCid == cid;
        bool pureAuto = (!IsTransactionBlock() && !state.isoRR &&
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
            rowCheck(shmCallNoThrow(ping, 0) && state.shm->reply.code == 0);
            flags = 0;
        }
        while (state.depth < curNest) {
            ++state.depth;
            RowCommand sv = {0, SAVE, 0, 0, cid, 0, (uint32)state.depth};
            rowCheck(shmCallNoThrow(sv, 0) && state.shm->reply.code == 0);
        }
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

static void patchTupleHeaderInPlace(Relation rel, HeapTuple t, uint64 rawTid, uint8_t *raw, uint32_t len)
{
    rowCheck(len >= SizeofHeapTupleHeader && len <= MAX_ROW);
    HeapTupleHeader hdr = (HeapTupleHeader)raw;
    t->t_data = hdr;
    t->t_len = len;
    t->tupTableType = HEAP_TUPLE;
    t->t_tableOid = RelationGetRelid(rel);
    t->t_bucketId = RelationGetBktid(rel);
    rowSetTid(&t->t_self, rawTid);
    if (HeapTupleHeaderGetRawCommandId(hdr) == ROW_MAGIC) {
        rowCheck(hdr->t_hoff <= len &&
                 HeapTupleHeaderGetNatts(hdr, RelationGetDescr(rel)) <= (uint32)RelationGetDescr(rel)->natts);
        TransactionId writer = FrozenTransactionId;
        errno_t rc = memcpy_s(&writer, sizeof(writer), hdr, sizeof(writer));
        securec_check(rc, "", "");
        t->t_xid_base = TransactionIdIsNormal(writer) ? (writer - FirstNormalTransactionId) : 0;
        hdr->t_ctid = t->t_self;
        hdr->t_infomask &= ~HEAP_XACT_MASK;
        hdr->t_infomask |= HEAP_XMIN_COMMITTED | HEAP_XMAX_INVALID;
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
    errno_t rc = memcpy_s(t->t_data, len, raw, len);
    securec_check(rc, "", "");
    patchTupleHeaderInPlace(rel, t, rawTid, (uint8_t *)t->t_data, len);
}

static HeapTuple allocTupleFromRaw(Relation rel, uint64 rawTid, const uint8_t *raw, uint32_t len)
{
    HeapTuple t = (HeapTuple)palloc(HEAPTUPLESIZE + len);
    t->t_data = (HeapTupleHeader)((char *)t + HEAPTUPLESIZE);
    fillTupleFromRaw(rel, t, rawTid, raw, len);
    return t;
}

static void encodePayload(uint8_t *dst, HeapTuple tuple)
{
    errno_t rc = memcpy_s(dst, tuple->t_len, tuple->t_data, tuple->t_len);
    securec_check(rc, "", "");
    TransactionId writer = (state.requireXid || u_sess->og_lake_precommit_callbacks)
                               ? GetTopTransactionId()
                               : GetTopTransactionIdIfAny();
    if (!TransactionIdIsValid(writer))
        writer = FrozenTransactionId;
    rc = memcpy_s(dst, tuple->t_len, &writer, sizeof(writer));
    securec_check(rc, "", "");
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
    rowCheck(shmCallNoThrow(q, 0) && state.shm->reply.code == 0);
    if (state.shm->resp_len < sizeof(PackedRowHdr))
        return false;
    PackedRowHdr hdr;
    memcpy(&hdr, state.shm->data, sizeof(hdr));
    const uint8_t *raw = state.shm->data + sizeof(hdr);
    saveLastFetched(rel->rd_node.relNode, hdr.tid, raw, hdr.len);
    HeapTuple t = allocTupleFromRaw(rel, hdr.tid, raw, hdr.len);
    *target = *t;
    return true;
}

#include "dstore_index.inc"

static inline bool isPureSingleTargetStmt(Relation rel, bool requireSingleRte)
{
    if (IsTransactionBlock() || state.isoRR || state.fresh || rel->trigdesc ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()) || t_thrd.xlog_cxt.XactLastRecEnd != 0 ||
        u_sess->og_lake_precommit_callbacks || state.requireXid || state.depth > 1)
        return false;
    Portal p = u_sess->exec_cxt.ActivePortal;
    if (!p)
        return false;
    PlannedStmt *ps = (p->top_estate != NULL) ? p->top_estate->es_plannedstmt : NULL;
    if (!ps && list_length(p->stmts) == 1) {
        Node *node = (Node *)linitial(p->stmts);
        if (node && IsA(node, PlannedStmt))
            ps = (PlannedStmt *)node;
    }
    if (!ps)
        return false;
    if (ps->hasModifyingCTE || ps->subplans != NIL || list_length(ps->resultRelations) != 1)
        return false;
    if (requireSingleRte && (list_length(ps->rtable) != 1 || ps->hasReturning))
        return false;
    return true;
}

static void flushWritesInternal(uint32_t extraFlags, bool asyncOk = false)
{
    if (state.batchCount == 0) {
        if (!asyncOk && state.asyncIsWriteBatch)
            reapAsyncIfPending();
        return;
    }
    uint32_t count = state.batchCount;
    uint32_t bytes = state.batchBytes;
    uint32_t db = state.batchDb;
    uint32_t rel = state.batchRel;
    uint32_t cid = state.batchCid;
    state.batchCount = 0;
    state.batchBytes = 0;

    uint32_t flags = prepareTxnFlags(cid, true) | extraFlags;
    reapAsyncIfPending();
    memcpy(state.shm->data, state.batchBuf, bytes);
    RowCommand q = {0, INSERT_BATCH, db, rel, cid, bytes, flags | count};
    if (asyncOk && extraFlags == 0u) {
        // Pipelined async INSERT_BATCH: overlap gaussdb row generation with DStore BatchInsert!
        shmPostAsync(q, bytes);
        state.asyncIsWriteBatch = true;
        return;
    }
    rowCheck(shmCallNoThrow(q, bytes));
    if (state.shm->reply.code == 1)
        ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
    rowCheck(state.shm->reply.code == 0);
}

void flushWrites()
{
    flushWritesInternal(0u, false);
}

void stageRows()
{
    if (!state.registered)
        return;
    bool mixed = TransactionIdIsValid(GetTopTransactionIdIfAny()) ||
                 (t_thrd.xlog_cxt.XactLastRecEnd != 0);
    // Ultra-fast 1-RTT fused batch+commit for pure-DStore autocommit INSERTs (W3a/W3b/last batch of W1)!
    if (!mixed && state.batchCount > 0 && !state.failed) {
        uint32_t syncFlag = (u_sess->attr.attr_storage.guc_synchronous_commit == SYNCHRONOUS_COMMIT_OFF) ? FLAG_SYNC_OFF : 0u;
        flushWritesInternal(FLAG_AND_COMMIT_PURE | FLAG_SKIP_JOURNAL | syncFlag, false);
        __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
        resetTxnStateOnly();
        return;
    }
    flushWrites();
    rowCheck(!state.failed);
    if (!state.inTxn || state.shm == NULL)
        return;
    if (!state.dirty) {
        if (state.inPureAuto && !state.isoRR && !IsTransactionBlock()) {
            // Zero-RTT lazy RO end: worker reuses RO tx + TxScanCache on next query
            // (and automatically commits if idle before sleeping in futexWait!).
            resetTxnStateOnly();
            return;
        }
        // Non-blocking pipelined read-only commit for explicit tx blocks / RR: 0us client wait!
        RowCommand q = {0, COMMIT_RO, 0, 0, 0, 0, 0};
        shmPostAsync(q, 0);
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
        rowCheck(shmCallNoThrow(q, 0) && state.shm->reply.code == 0);
        __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
        resetTxnStateOnly();
        return;
    }

    // Mixed transaction (openGauss AStore/UStore/Catalog + DStore): full crash-safe STAGE protocol!
    ForceSyncCommit();
    RowCommand q = {GetTopTransactionId(), STAGE, 0, 0, 0, 0, 0};
    rowCheck(shmCallNoThrow(q, 0) && state.shm->reply.code == 0);
    state.staged = true;
}

void finishRows()
{
    if (state.staged && state.shm != NULL) {
        __atomic_fetch_add(&latestMixedCommitGen, 1, __ATOMIC_RELEASE);
        __atomic_fetch_add(&latestAnyCommitGen, 1, __ATOMIC_RELEASE);
        RowCommand q = {0, COMMIT_TX, 0, 0, 0, 0, 0};
        bool ok = shmCallNoThrow(q, 0) && state.shm->reply.code == 0;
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
    foreach (it, indexes) {
        Relation index = index_open(lfirst_oid(it), RowExclusiveLock);
        if (index->rd_index->indisready && n < 16) {
            int attr = index->rd_index->indkey.values[0];
            entry->idxs[n].idxRelNode = index->rd_node.relNode;
            entry->idxs[n].attno = (int16)attr;
            entry->idxs[n].atttypid = TupleDescAttr(RelationGetDescr(heap), attr - 1)->atttypid;
            entry->idxs[n].isUnique = index->rd_index->indisunique;
            ++n;
        }
        index_close(index, RowExclusiveLock);
    }
    list_free(indexes);
    entry->relId = relId;
    entry->relNode = relNode;
    entry->nidx = n;
    entry->valid = state.registered;
    return entry;
}

static uint32_t extractIndexKeys(Relation heap, HeapTuple tup, IndexKeySpec *out, uint32_t maxKeys)
{
    if (!heap->rd_rel->relhasindex)
        return 0;
    const CachedRelIdxEntry *meta = getCachedRelIndexes(heap);
    uint32_t n = (meta->nidx < maxKeys) ? meta->nidx : maxKeys;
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

    // 1. Fast batched INSERT path (batches multi-row INSERT INTO ... SELECT into 256-row SHM batches!)
    if (op == INSERT_ROW && !state.fresh && !rel->trigdesc &&
        !u_sess->og_lake_precommit_callbacks && !state.requireXid && tup->t_len <= 65536) {
        ensureConnected();
        IndexKeySpec specs[16];
        uint32_t nidx = extractIndexKeys(rel, tup, specs, 16);
        uint32_t need = sizeof(BatchInsertRowHdr) + nidx * sizeof(IndexKeySpec) + align8(tup->t_len);
        if (state.batchCount > 0 &&
            (state.batchDb != rel->rd_node.dbNode || state.batchRel != rel->rd_node.relNode ||
             state.batchCid != cid || state.batchCount >= 128 || state.batchBytes + need > 220 * 1024)) {
            uint32_t jFlag = isPureSingleTargetStmt(rel, false) ? FLAG_SKIP_JOURNAL : 0u;
            flushWritesInternal(jFlag, true);
        }
        if (!state.batchBuf) {
            state.batchCap = 256 * 1024;
            state.batchBuf = (uint8_t *)malloc(state.batchCap);
            rowCheck(state.batchBuf != NULL);
        }
        if (state.batchCount == 0) {
            state.batchDb = rel->rd_node.dbNode;
            state.batchRel = rel->rd_node.relNode;
            state.batchCid = cid;
            state.batchBytes = 0;
        }
        uint8_t *p = state.batchBuf + state.batchBytes;
        BatchInsertRowHdr rh = {tup->t_len, nidx};
        memcpy(p, &rh, sizeof(rh));
        p += sizeof(rh);
        if (nidx) {
            memcpy(p, specs, nidx * sizeof(IndexKeySpec));
            p += nidx * sizeof(IndexKeySpec);
        }
        encodePayload(p, tup);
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
        uint32_t flags = prepareTxnFlags(cid, true);
        reapAsyncIfPending();
        if (nidx)
            memcpy(state.shm->data, specs, hdrBytes);
        encodePayload(state.shm->data + hdrBytes, tup);
        RowCommand q = {0, INSERT_FUSED, rel->rd_node.dbNode, rel->rd_node.relNode,
                        cid, hdrBytes + tup->t_len, flags | nidx};
        rowCheck(shmCallNoThrow(q, hdrBytes + tup->t_len));
        if (state.shm->reply.code == 1)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("duplicate key violates DStore index")));
        rowCheck(state.shm->reply.code == 0);
        rowSetTid(&tup->t_self, state.shm->reply.tid);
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
    reapAsyncIfPending();

    RowCommand q = {rowGetTid(item), op, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags};
    uint32_t reqLen = 0;
    bool fusedCommit = false;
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
    if (op == UPDATE_ROW) {
        IndexUpdateSpec specs[16];
        uint32_t nidx = old ? extractIndexUpdateSpecs(rel, old, tup, specs, 16) : 0;
        uint32_t hdrBytes = nidx * sizeof(IndexUpdateSpec);
        if (nidx)
            memcpy(state.shm->data, specs, hdrBytes);
        encodePayload(state.shm->data + hdrBytes, tup);
        reqLen = hdrBytes + tup->t_len;
        q.op = UPDATE_FUSED;
        q.bytes = reqLen;
        q.param = flags | nidx | (epq ? 0x10000u : 0u);
    } else if (op == DELETE_ROW) {
        IndexKeySpec specs[16];
        uint32_t nidx = old ? extractIndexKeys(rel, old, specs, 16) : 0;
        uint32_t hdrBytes = nidx * sizeof(IndexKeySpec);
        if (nidx)
            memcpy(state.shm->data, specs, hdrBytes);
        reqLen = hdrBytes;
        q.op = DELETE_FUSED;
        q.bytes = reqLen;
        q.param = flags | nidx | (epq ? 0x10000u : 0u);
    } else { // LOCK_ROW
        q.param = flags | (noWait ? 1u : 0u);
    }

    rowCheck(shmCallNoThrow(q, reqLen));
    if (allocOld)
        pfree(allocOld);
    if (epq && old)
        heap_freetuple(old);

    RowReply r = state.shm->reply;
    if (r.code == 1 && op == UPDATE_ROW)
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
    if (op == LOCK_ROW && tup && state.shm->resp_len >= sizeof(PackedRowHdr)) {
        // LOCK_ROW already returned the locked tuple! Populate tup directly (0 extra FETCH IPC!)
        PackedRowHdr hdr;
        memcpy(&hdr, state.shm->data, sizeof(hdr));
        const uint8_t *raw = state.shm->data + sizeof(hdr);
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
    rowCheck(shmCallNoThrow(q, 0) && state.shm->reply.code == 0);
    if (state.shm->resp_len < sizeof(PackedRowHdr))
        return NULL;
    PackedRowHdr hdr;
    memcpy(&hdr, state.shm->data, sizeof(hdr));
    const uint8_t *raw = state.shm->data + sizeof(hdr);
    HeapTuple t = allocTupleFromRaw(rel, hdr.tid, raw, hdr.len);
    rowRemember(t);
    return t;
}

// Pipelined double-buffered streaming SeqScan (in-place zero-copy tuples + async chunk prefetch!)
struct RowScan {
    MemoryContext cxt;
    uint8_t *chunkBuf;
    uint32_t chunkCap;
    uint32_t chunkLen;
    uint32_t chunkPos;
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
    if (needRemoteClose && state.shm && !state.failed) {
        RowCommand q = {0, SCAN_CLOSE, 0, 0, 0, 0, 0};
        (void)shmCallNoThrow(q, 0);
    }
    if (state.lastRefPtr != NULL) {
        state.lastRefPtr = NULL;
        state.lastTid = 0;
    }
    scan->started = false;
    scan->remoteMore = false;
    scan->hasPrefetched = false;
    scan->nextRemoteMore = false;
    scan->asyncInFlight = false;
    scan->chunkLen = 0;
    scan->chunkPos = 0;
    scan->nextChunkLen = 0;
    if (freeBufs) {
        if (scan->chunkBuf) { pfree(scan->chunkBuf); scan->chunkBuf = NULL; scan->chunkCap = 0; }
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

            if (scan->asyncInFlight) {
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
                    RowCommand pref = {0, SCAN_MORE, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags & ~FLAG_BEGIN_TX};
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
                    RowCommand pref = {0, SCAN_MORE, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags & ~FLAG_BEGIN_TX};
                    shmPostAsync(pref, 0);
                    scan->asyncInFlight = true;
                    state.prefetchScan = scan;
                }
            } else {
                RowCommand q = {0, scan->started ? SCAN_MORE : SCAN, rel->rd_node.dbNode, rel->rd_node.relNode,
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
                    RowCommand pref = {0, SCAN_MORE, rel->rd_node.dbNode, rel->rd_node.relNode, cid, 0, flags & ~FLAG_BEGIN_TX};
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
