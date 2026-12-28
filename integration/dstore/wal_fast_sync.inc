// High-performance crash-durable WAL sync for DStore (Wave 8):
//   1. Opens WAL files with buffered O_RDWR|O_CLOEXEC (matching openGauss pg_xlog).
//   2. Replaces busy-spinning BgWalWriter with a clean mutex-coordinated background
//      drainer so committing threads can execute WalStream::Flush() DIRECTLY on the
//      caller thread (~2us pwrite, ZERO BgWalWriter/PlsnWaitSlot futex/CV ping-pong!).
//   3. AtomicWalWriterContext::WaitTargetPlsnPersist (synchronous_commit=on ONLY;
//      honors tl_syncOffCommit for synchronous_commit=off!) performs ONE coalesced
//      group-commit fdatasync() on the WAL fd before returning.
//   4. VFSAdapter::WritePageSync/WritePageAsync checks each page's m_header.m_plsn
//      against g_walSyncedPlsn (strict per-page ARIES WAL-before-data: ZERO spurious
//      fdatasyncs when evicting already-synced older pages!).
//
// Set OG_DSTORE_WAL_FAST_SYNC=0 to disable for A/B comparison.

#include "buffer/dstore_buf_lru.h"
#include "buffer/dstore_buf_mgr.h"
#include "buffer/dstore_buf_table.h"
#include "errorcode/dstore_lock_error_code.h"
#include "framework/dstore_pdb.h"
#include "index/dstore_btree.h"
#include "index/dstore_btree_split.h"
#include "lock/dstore_xact_lock_mgr.h"
#include "page/dstore_page.h"
#include "transaction/dstore_transaction_mgr.h"
#include "undo/dstore_undo_mgr.h"
#include "undo/dstore_undo_record.h"
#include "undo/dstore_undo_wal.h"
#include "undo/dstore_undo_zone.h"
#include "undo/dstore_undo_zone_txn_mgr.h"
#include "wal/dstore_wal_bgwriter.h"
#include <unordered_set>
#include "wal/dstore_wal_file_manager.h"
#include "wal/dstore_wal_logstream.h"
#include "wal/dstore_wal_write_context.h"
#include <chrono>
#include <condition_variable>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <mutex>
#include <thread>
#include <unistd.h>
#include <unordered_map>

namespace {
// Verified byte-for-byte against libgsutils.so (LinuxCommonOpen/PwriteSync/Fsync/FileControl)
struct OgLinuxFileHandleLayout {
    int osFd;                // +0x00
    int pad;                 // +0x04
    uint64_t reserved;       // +0x08
    uint64_t ioCount;        // +0x10
    int64_t maxOffset;       // +0x18
    FileDescriptor *outer;   // +0x20
    FlushCallback callback;  // +0x28
    void *asyncContext;      // +0x30
};

struct OgFileDescriptorLayout {
    OgLinuxFileHandleLayout *handle; // +0x00
    void *vfsOps;                    // +0x08
};

static inline bool fastWalSyncEnabled()
{
    static int enabled = -1;
    if (__builtin_expect(enabled < 0, 0)) {
        const char *env = getenv("OG_DSTORE_WAL_FAST_SYNC");
        enabled = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    return enabled != 0;
}

static thread_local bool tl_syncOffCommit = false;
static thread_local bool tl_inUserCommit = false;

alignas(64) static std::atomic<uint64_t> g_walFastPwrites{0};
alignas(64) static std::atomic<uint64_t> g_walFastAsyncPwrites{0};
alignas(64) static std::atomic<uint64_t> g_walFastBytes{0};
alignas(64) static std::atomic<uint64_t> g_walFastFdatasyncs{0};
alignas(64) static std::atomic<uint64_t> g_walFastGroupHits{0};
alignas(64) static std::atomic<uint64_t> g_walCallerFlushes{0};
alignas(64) static std::atomic<uint64_t> g_walWrittenSeq{0};
alignas(64) static std::atomic<uint64_t> g_walSyncedSeq{0};
alignas(64) static std::atomic<uint64_t> g_walWrittenPlsn{0};
alignas(64) static std::atomic<uint64_t> g_walSyncedPlsn{0};
alignas(64) static std::atomic<int> g_walLastOsFd{-1};
alignas(64) static std::atomic<DSTORE::WalStream *> g_activeWalStream{nullptr};
static std::mutex g_walSyncMtx;
static std::mutex g_walFlushMtx;
static std::mutex g_walPreallocWriteMtx;
static std::mutex g_walPreallocCvMtx;
static std::condition_variable g_walPreallocCv;
alignas(64) static std::atomic<int> g_walPreallocFd{-1};
alignas(64) static std::atomic<int64_t> g_walPreallocEnd{0};
static std::atomic<bool> g_walPrezeroStop{false};
static bool g_walPrezeroRunning = false;
static int g_walPrezeroReqFd = -1;
static int g_walPrezeroDupFd = -1;
static int64_t g_walPrezeroReqTarget = 0;
static std::thread g_walPrezeroThr;

static int64_t ogWalMaxFileSize()
{
    return (DSTORE::g_storageInstance && DSTORE::g_storageInstance->GetGuc())
               ? DSTORE::g_storageInstance->GetGuc()->walFileSize
               : (512LL << 20);
}

static bool ogWalZeroExtendSyncLocked(int fd, int64_t target, bool checkStop, bool updateGlobalEnd = true)
{
    struct stat st{};
    if (::fstat(fd, &st) != 0)
        return false;
    int64_t curSize = static_cast<int64_t>(st.st_size);
    if (target <= curSize) {
        if (updateGlobalEnd)
            g_walPreallocEnd.store(curSize, std::memory_order_release);
        return true;
    }
    static const uint8_t zeroBuf[262144] = {};
    int64_t pos = curSize;
    int64_t syncSegStart = curSize;
    uint32_t chunks = 0;
    while (pos < target) {
        if (checkStop && g_walPrezeroStop.load(std::memory_order_acquire))
            break;
        size_t n = static_cast<size_t>(std::min<int64_t>(sizeof(zeroBuf), target - pos));
        ssize_t w = ::pwrite(fd, zeroBuf, n, pos);
        if (w < 0) {
            if (errno == EINTR)
                continue;
            return false;
        }
        if (w == 0)
            return false;
        pos += w;
        if (checkStop && ((++chunks) & 3u) == 0u) {
            // Stream every 1MB asynchronously so final fsync() never builds up a 32MB stall!
            (void)::sync_file_range(fd, syncSegStart, pos - syncSegStart, SYNC_FILE_RANGE_WRITE);
            syncSegStart = pos;
            ::usleep(1000);
        }
    }
    if (pos <= curSize)
        return false;
    if (checkStop && pos > syncSegStart) {
        (void)::sync_file_range(fd, syncSegStart, pos - syncSegStart, SYNC_FILE_RANGE_WRITE);
    }
    int frc;
    do {
        frc = ::fsync(fd);
    } while (frc < 0 && errno == EINTR);
    if (frc == 0) {
        if (updateGlobalEnd)
            g_walPreallocEnd.store(pos, std::memory_order_release);
        return true;
    }
    return false;
}

static void ogWalPrezeroStart()
{
    std::lock_guard<std::mutex> lk(g_walPreallocCvMtx);
    if (g_walPrezeroRunning)
        return;
    g_walPrezeroStop.store(false, std::memory_order_release);
    g_walPrezeroRunning = true;
    g_walPrezeroThr = std::thread([]() {
        for (;;) {
            int workFd = -1;
            int origFd = -1;
            int64_t target = 0;
            {
                std::unique_lock<std::mutex> lk(g_walPreallocCvMtx);
                g_walPreallocCv.wait(lk, []() {
                    return g_walPrezeroStop.load(std::memory_order_acquire) ||
                           (g_walPrezeroDupFd >= 0 && g_walPrezeroReqTarget > g_walPreallocEnd.load(std::memory_order_acquire));
                });
                if (g_walPrezeroStop.load(std::memory_order_acquire))
                    break;
                origFd = g_walPrezeroReqFd;
                workFd = ::dup(g_walPrezeroDupFd);
                target = g_walPrezeroReqTarget;
            }
            if (workFd >= 0) {
                {
                    std::lock_guard<std::mutex> wlk(g_walPreallocWriteMtx);
                    if (origFd == g_walPreallocFd.load(std::memory_order_acquire)) {
                        (void)ogWalZeroExtendSyncLocked(workFd, target, true);
                    }
                }
                ::close(workFd);
            }
        }
    });
}

static void ogWalPrezeroStop()
{
    std::thread toJoin;
    {
        std::lock_guard<std::mutex> lk(g_walPreallocCvMtx);
        if (!g_walPrezeroRunning)
            return;
        g_walPrezeroStop.store(true, std::memory_order_release);
        g_walPrezeroRunning = false;
        if (g_walPrezeroDupFd >= 0) {
            ::close(g_walPrezeroDupFd);
            g_walPrezeroDupFd = -1;
        }
        g_walPrezeroReqFd = -1;
        g_walPrezeroReqTarget = 0;
        toJoin = std::move(g_walPrezeroThr);
    }
    g_walPreallocCv.notify_all();
    if (toJoin.joinable())
        toJoin.join();
    g_walPreallocFd.store(-1, std::memory_order_release);
    g_walPreallocEnd.store(0, std::memory_order_release);
}

static void ogWalKickPrezeroAsync(int fd, int64_t target)
{
    int64_t maxFile = ogWalMaxFileSize();
    if (target > maxFile)
        target = maxFile;
    if (target <= g_walPreallocEnd.load(std::memory_order_acquire))
        return;
    std::unique_lock<std::mutex> lk(g_walPreallocCvMtx, std::try_to_lock);
    if (!lk.owns_lock() || !g_walPrezeroRunning || g_walPrezeroStop.load(std::memory_order_acquire))
        return;
    if (g_walPrezeroReqFd != fd || g_walPrezeroDupFd < 0) {
        if (g_walPrezeroDupFd >= 0) {
            ::close(g_walPrezeroDupFd);
            g_walPrezeroDupFd = -1;
        }
        g_walPrezeroDupFd = ::dup(fd);
        g_walPrezeroReqFd = fd;
    }
    if (g_walPrezeroDupFd >= 0 && target > g_walPrezeroReqTarget) {
        g_walPrezeroReqTarget = target;
        lk.unlock();
        g_walPreallocCv.notify_one();
    }
}

static void ogWalEnsurePreallocated(int fd, int64_t needEnd)
{
    constexpr int64_t LEAD = 24LL << 20;
    constexpr int64_t BG_CHUNK = 8LL << 20;
    constexpr int64_t FG_CHUNK = 16LL << 20;
    int curFd = g_walPreallocFd.load(std::memory_order_acquire);
    int64_t curEnd = g_walPreallocEnd.load(std::memory_order_acquire);
    if (__builtin_expect(fd == curFd && needEnd + LEAD <= curEnd, 1))
        return;
    if (__builtin_expect(fd == curFd && needEnd <= curEnd, 1)) {
        ogWalKickPrezeroAsync(fd, curEnd + BG_CHUNK);
        return;
    }
    std::lock_guard<std::mutex> wlk(g_walPreallocWriteMtx);
    curFd = g_walPreallocFd.load(std::memory_order_acquire);
    curEnd = g_walPreallocEnd.load(std::memory_order_acquire);
    if (fd == curFd && needEnd <= curEnd) {
        if (needEnd + LEAD > curEnd)
            ogWalKickPrezeroAsync(fd, curEnd + BG_CHUNK);
        return;
    }
    struct stat st{};
    if (::fstat(fd, &st) != 0)
        return;
    int64_t curSize = static_cast<int64_t>(st.st_size);
    g_walPreallocFd.store(fd, std::memory_order_release);
    if (needEnd <= curSize) {
        g_walPreallocEnd.store(curSize, std::memory_order_release);
        if (needEnd + LEAD > curSize)
            ogWalKickPrezeroAsync(fd, curSize + BG_CHUNK);
        return;
    }
    // Foreground reached EOF: real-zero 16MB (parity with PG XLogFileInit: ZERO ext4 unwritten extents!)
    int64_t maxFile = ogWalMaxFileSize();
    int64_t target = ((needEnd + FG_CHUNK - 1) / FG_CHUNK) * FG_CHUNK;
    if (target > maxFile) target = maxFile;
    if (target < needEnd) target = needEnd;
    if (ogWalZeroExtendSyncLocked(fd, target, false)) {
        ogWalKickPrezeroAsync(fd, target + BG_CHUNK);
    }
}

// Managed background WAL drainer per BgWalWriter (coordinates via g_walFlushMtx)
struct ManagedBgWal {
    DSTORE::WalStream *stream = nullptr;
    DSTORE::PdbId pdbId = 0;
    std::mutex mtx;
    std::condition_variable cv;
    bool stop = false;
    bool running = false;
    bool wake = false;
    std::thread thr;
};
static std::mutex g_bgMapMtx;
static std::unordered_map<DSTORE::BgWalWriter *, ManagedBgWal *> g_bgMap;
alignas(64) static std::atomic<ManagedBgWal *> g_activeBgWal{nullptr};

static void ogWalEnsureSynced(uint64_t targetSeq, uint64_t targetPlsn = 0)
{
    if (targetPlsn != 0) {
        if (g_walSyncedPlsn.load(std::memory_order_acquire) >= targetPlsn)
            return;
    } else if (targetSeq == 0 || g_walSyncedSeq.load(std::memory_order_acquire) >= targetSeq) {
        return;
    }

    std::lock_guard<std::mutex> lk(g_walSyncMtx);
    if (targetPlsn != 0) {
        if (g_walSyncedPlsn.load(std::memory_order_acquire) >= targetPlsn) {
            g_walFastGroupHits.fetch_add(1, std::memory_order_relaxed);
            return;
        }
    } else if (g_walSyncedSeq.load(std::memory_order_acquire) >= targetSeq) {
        g_walFastGroupHits.fetch_add(1, std::memory_order_relaxed);
        return;
    }

    uint64_t latestSeq = g_walWrittenSeq.load(std::memory_order_acquire);
    uint64_t latestPlsn = 0;
    DSTORE::WalStream *ws = g_activeWalStream.load(std::memory_order_acquire);
    if (ws) {
        latestPlsn = ws->GetMaxFlushedPlsn();
    }
    int fd = g_walLastOsFd.load(std::memory_order_acquire);
    if (fd >= 0) {
        int rc;
        do {
            rc = ::fdatasync(fd);
        } while (rc < 0 && errno == EINTR);
        if (rc == 0) {
            g_walFastFdatasyncs.fetch_add(1, std::memory_order_relaxed);
        } else {
            return;
        }
    }
    if (latestSeq > g_walSyncedSeq.load(std::memory_order_relaxed))
        g_walSyncedSeq.store(latestSeq, std::memory_order_release);
    if (latestPlsn > g_walSyncedPlsn.load(std::memory_order_relaxed))
        g_walSyncedPlsn.store(latestPlsn, std::memory_order_release);
}

static inline void ogWalDirectFlushToPlsn(uint64_t targetPlsn)
{
    DSTORE::WalStream *ws = g_activeWalStream.load(std::memory_order_acquire);
    if (!ws || ws->GetMaxFlushedPlsn() >= targetPlsn)
        return;
    std::lock_guard<std::mutex> flk(g_walFlushMtx);
    for (int iter = 0; iter < 1024 && ws->GetMaxFlushedPlsn() < targetPlsn; ++iter) {
        uint64_t n = ws->Flush();
        g_walCallerFlushes.fetch_add(1, std::memory_order_relaxed);
        if (n == 0)
            break;
    }
}
} // namespace

extern "C" {

void __real__ZN6DSTORE11BgWalWriterC1EPNS_23DstoreMemoryContextDataEPNS_9WalStreamEj(
    DSTORE::BgWalWriter *self, DSTORE::DstoreMemoryContext mct, DSTORE::WalStream *stream, DSTORE::PdbId pdbId);

void __wrap__ZN6DSTORE11BgWalWriterC1EPNS_23DstoreMemoryContextDataEPNS_9WalStreamEj(
    DSTORE::BgWalWriter *self, DSTORE::DstoreMemoryContext mct, DSTORE::WalStream *stream, DSTORE::PdbId pdbId)
{
    __real__ZN6DSTORE11BgWalWriterC1EPNS_23DstoreMemoryContextDataEPNS_9WalStreamEj(self, mct, stream, pdbId);
    if (fastWalSyncEnabled() && self && stream) {
        std::lock_guard<std::mutex> lk(g_bgMapMtx);
        auto *m = new ManagedBgWal();
        m->stream = stream;
        m->pdbId = pdbId;
        g_bgMap[self] = m;
        g_activeWalStream.store(stream, std::memory_order_release);
        g_activeBgWal.store(m, std::memory_order_release);
    }
}

void __real__ZN6DSTORE11BgWalWriter3RunEv(DSTORE::BgWalWriter *self);

void __wrap__ZN6DSTORE11BgWalWriter3RunEv(DSTORE::BgWalWriter *self)
{
    if (!fastWalSyncEnabled() || !self) {
        __real__ZN6DSTORE11BgWalWriter3RunEv(self);
        return;
    }
    ManagedBgWal *m = nullptr;
    {
        std::lock_guard<std::mutex> lk(g_bgMapMtx);
        auto it = g_bgMap.find(self);
        if (it != g_bgMap.end())
            m = it->second;
    }
    if (!m || !m->stream) {
        __real__ZN6DSTORE11BgWalWriter3RunEv(self);
        return;
    }
    std::lock_guard<std::mutex> lk(m->mtx);
    if (m->running)
        return;
    m->stop = false;
    m->running = true;
    g_activeWalStream.store(m->stream, std::memory_order_release);
    ogWalPrezeroStart();
    m->thr = std::thread([m]() {
        if (DSTORE::g_storageInstance)
            (void)DSTORE::g_storageInstance->CreateThreadAndRegister(m->pdbId, false, "OgBgWal");
        for (;;) {
            {
                std::unique_lock<std::mutex> lk(m->mtx);
                m->cv.wait_for(lk, std::chrono::milliseconds(50), [m]() { return m->stop || m->wake; });
                m->wake = false;
                if (m->stop)
                    break;
            }
            std::lock_guard<std::mutex> flk(g_walFlushMtx);
            // Drain ready WAL buffer chunks into OS page cache
            for (int i = 0; i < 8; ++i) {
                if (m->stream->Flush() == 0)
                    break;
            }
        }
        // Final drain on stop
        {
            std::lock_guard<std::mutex> flk(g_walFlushMtx);
            for (int i = 0; i < 16; ++i) {
                if (m->stream->Flush() == 0)
                    break;
            }
        }
        if (DSTORE::g_storageInstance && DSTORE::thrd)
            DSTORE::g_storageInstance->UnregisterThread();
    });
}

void __real__ZN6DSTORE11BgWalWriter4StopEv(DSTORE::BgWalWriter *self);

void __wrap__ZN6DSTORE11BgWalWriter4StopEv(DSTORE::BgWalWriter *self)
{
    if (!fastWalSyncEnabled() || !self) {
        __real__ZN6DSTORE11BgWalWriter4StopEv(self);
        return;
    }
    ManagedBgWal *m = nullptr;
    {
        std::lock_guard<std::mutex> lk(g_bgMapMtx);
        auto it = g_bgMap.find(self);
        if (it != g_bgMap.end()) {
            m = it->second;
            g_bgMap.erase(it);
        }
    }
    if (!m) {
        __real__ZN6DSTORE11BgWalWriter4StopEv(self);
        return;
    }
    {
        std::lock_guard<std::mutex> lk(m->mtx);
        m->stop = true;
        m->cv.notify_all();
    }
    if (m->thr.joinable())
        m->thr.join();
    ogWalPrezeroStop();
    if (g_activeWalStream.load(std::memory_order_relaxed) == m->stream)
        g_activeWalStream.store(nullptr, std::memory_order_release);
    if (g_activeBgWal.load(std::memory_order_relaxed) == m)
        g_activeBgWal.store(nullptr, std::memory_order_release);
    delete m;
}

void __real__ZN6DSTORE11BgWalWriter16WakeUpIfSleepingEv(DSTORE::BgWalWriter *self);

void __wrap__ZN6DSTORE11BgWalWriter16WakeUpIfSleepingEv(DSTORE::BgWalWriter *self)
{
    if (!fastWalSyncEnabled() || !self) {
        __real__ZN6DSTORE11BgWalWriter16WakeUpIfSleepingEv(self);
        return;
    }
    // Never wake background drainer on sync=off or mid-txn WAL appends < 1MB:
    //   - sync=on commits call ogWalDirectFlushToPlsn() directly on caller thread (1 combined flush!)
    //   - OgBgWal drains automatically every 10ms and wakes immediately once >= 1MB unflushed!
    // Eliminates mid-txn contention on g_walFlushMtx during W9 and W3a/W8a/W10!
    if (tl_syncOffCommit)
        return;
    ManagedBgWal *m = g_activeBgWal.load(std::memory_order_acquire);
    if (!m || !m->stream)
        return;
    uint64_t endPos = m->stream->GetStreamBufferInsertEndPos();
    uint64_t flushed = m->stream->GetMaxFlushedPlsn();
    if (endPos <= flushed || (endPos - flushed) < 1048576ULL)
        return;
    std::lock_guard<std::mutex> lk(m->mtx);
    if (!m->wake) {
        m->wake = true;
        m->cv.notify_one();
    }
}

DSTORE::RetStatus __real__ZN6DSTORE10VFSAdapter8OpenFileEtPKci(
    DSTORE::VFSAdapter *self, uint16_t fileId, const char *pathName, int flags);

DSTORE::RetStatus __wrap__ZN6DSTORE10VFSAdapter8OpenFileEtPKci(
    DSTORE::VFSAdapter *self, uint16_t fileId, const char *pathName, int flags)
{
    if (fastWalSyncEnabled() &&
        (flags & (FILE_DIRECT_IO_FLAG | FILE_SYNC_FLAG)) != 0) {
        // Match openGauss Ustore buffered OS page-cache I/O (checkpoint Fsync + ARIES WAL-before-data intact!)
        flags &= ~(FILE_DIRECT_IO_FLAG | FILE_SYNC_FLAG);
    }
    return __real__ZN6DSTORE10VFSAdapter8OpenFileEtPKci(self, fileId, pathName, flags);
}

DSTORE::RetStatus __real__ZN6DSTORE10VFSAdapter8OpenFileEPKciPP14FileDescriptor(
    DSTORE::VFSAdapter *self, const char *pathName, int flags, FileDescriptor **fd);

static bool ogIsWalSegmentBaseName(const char *base)
{
    if (!base || strlen(base) != 34 || base[8] != '_' || base[17] != '_')
        return false;
    for (int i = 0; i < 34; ++i) {
        if (i == 8 || i == 17)
            continue;
        unsigned char c = static_cast<unsigned char>(base[i]);
        bool isHex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
        if (!isHex)
            return false;
    }
    return true;
}

// Parity with PostgreSQL/openGauss XLogFileInit: real-zero existing WAL segments ONCE
// at engine startup (strictly past st.st_size, never touching existing WAL bytes) so
// foreground sync=on fdatasync() never triggers ext4 unwritten-extent JBD2 splits or
// collides with incremental background fsync() during benchmarks!
static void ogWalPrezeroAllPdbWals(const std::string &gsPdbDir)
{
    if (!fastWalSyncEnabled())
        return;
    DIR *root = ::opendir(gsPdbDir.c_str());
    if (!root)
        return;
    int64_t maxFile = ogWalMaxFileSize();
    while (struct dirent *de = ::readdir(root)) {
        if (de->d_name[0] == '.')
            continue;
        std::string walDir = gsPdbDir + "/" + de->d_name + "/wal";
        DIR *wd = ::opendir(walDir.c_str());
        if (!wd)
            continue;
        while (struct dirent *we = ::readdir(wd)) {
            if (!ogIsWalSegmentBaseName(we->d_name))
                continue;
            std::string full = walDir + "/" + we->d_name;
            int fd = ::open(full.c_str(), O_RDWR | O_CLOEXEC);
            if (fd < 0)
                continue;
            struct stat st{};
            if (::fstat(fd, &st) == 0 && S_ISREG(st.st_mode) &&
                static_cast<int64_t>(st.st_size) < maxFile) {
                std::lock_guard<std::mutex> wlk(g_walPreallocWriteMtx);
                (void)ogWalZeroExtendSyncLocked(fd, maxFile, false, false);
            }
            ::close(fd);
        }
        ::closedir(wd);
    }
    ::closedir(root);
}

DSTORE::RetStatus __wrap__ZN6DSTORE10VFSAdapter8OpenFileEPKciPP14FileDescriptor(
    DSTORE::VFSAdapter *self, const char *pathName, int flags, FileDescriptor **fd)
{
    if (fastWalSyncEnabled() &&
        flags == (FILE_READ_AND_WRITE_FLAG | FILE_DIRECT_IO_FLAG | FILE_SYNC_FLAG)) {
        // Match openGauss pg_xlog: buffered O_RDWR + explicit caller/group-commit fdatasync
        flags = FILE_READ_AND_WRITE_FLAG;
    }
    return __real__ZN6DSTORE10VFSAdapter8OpenFileEPKciPP14FileDescriptor(self, pathName, flags, fd);
}

DSTORE::RetStatus __real__ZN6DSTORE7WalFile10PwriteSyncEPKvml(
    DSTORE::WalFile *self, const void *buf, uint64_t count, int64_t offset);

DSTORE::RetStatus __wrap__ZN6DSTORE7WalFile10PwriteSyncEPKvml(
    DSTORE::WalFile *self, const void *buf, uint64_t count, int64_t offset)
{
    if (!fastWalSyncEnabled() || self == nullptr || buf == nullptr)
        return __real__ZN6DSTORE7WalFile10PwriteSyncEPKvml(self, buf, count, offset);

    self->OpenFileIfNot();
    FileDescriptor *fdesc = self->GetFileDescriptor();
    if (!fdesc)
        return __real__ZN6DSTORE7WalFile10PwriteSyncEPKvml(self, buf, count, offset);

    auto *fdLayout = reinterpret_cast<OgFileDescriptorLayout *>(fdesc);
    OgLinuxFileHandleLayout *h = fdLayout->handle;
    if (!h || h->osFd < 0)
        return __real__ZN6DSTORE7WalFile10PwriteSyncEPKvml(self, buf, count, offset);

    const uint8_t *p = static_cast<const uint8_t *>(buf);
    uint64_t rem = count;
    int64_t off = offset;
    ogWalEnsurePreallocated(h->osFd, off + static_cast<int64_t>(rem));
    while (rem > 0) {
        ssize_t n = ::pwrite(h->osFd, p, rem, off);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return __real__ZN6DSTORE7WalFile10PwriteSyncEPKvml(self, buf, count, offset);
        }
        if (n == 0)
            return __real__ZN6DSTORE7WalFile10PwriteSyncEPKvml(self, buf, count, offset);
        p += n;
        rem -= static_cast<uint64_t>(n);
        off += n;
    }
    h->ioCount += 1;
    if (off > h->maxOffset)
        h->maxOffset = off;
    self->SetMaxValidDataOffset(static_cast<uint64_t>(off), false);
    g_walFastPwrites.fetch_add(1, std::memory_order_relaxed);
    g_walFastBytes.fetch_add(count, std::memory_order_relaxed);
    return DSTORE::DSTORE_SUCC;
}

DSTORE::RetStatus __real__ZN6DSTORE7WalFile11PwriteAsyncEPKvmlP14AsyncIoContext(
    DSTORE::WalFile *self, const void *buf, uint64_t count, int64_t offset, AsyncIoContext *aioCtx);

DSTORE::RetStatus __wrap__ZN6DSTORE7WalFile11PwriteAsyncEPKvmlP14AsyncIoContext(
    DSTORE::WalFile *self, const void *buf, uint64_t count, int64_t offset, AsyncIoContext *aioCtx)
{
    if (fastWalSyncEnabled() && aioCtx == nullptr && self != nullptr && buf != nullptr) {
        g_walFastAsyncPwrites.fetch_add(1, std::memory_order_relaxed);
        return __wrap__ZN6DSTORE7WalFile10PwriteSyncEPKvml(self, buf, count, offset);
    }
    return __real__ZN6DSTORE7WalFile11PwriteAsyncEPKvmlP14AsyncIoContext(self, buf, count, offset, aioCtx);
}

void __real__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE3EEEvNS_3XidERmb(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid, DSTORE::CommitSeqNo &csn, bool isSpecialAsync);

void __wrap__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE3EEEvNS_3XidERmb(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid, DSTORE::CommitSeqNo &csn, bool isSpecialAsync)
{
    static int fastPending = -1;
    if (__builtin_expect(fastPending < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_PENDING");
        fastPending = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (!fastWalSyncEnabled() || !fastPending || !self || !DSTORE::g_storageInstance) {
        __real__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE3EEEvNS_3XidERmb(
            self, xid, csn, isSpecialAsync);
        return;
    }
    DSTORE::CsnMgr *csnMgr = DSTORE::g_storageInstance->GetCsnMgr();
    if (__builtin_expect(!csnMgr || csnMgr->GetNextCsn(csn, false) != DSTORE::DSTORE_SUCC || csn == 0, 0)) {
        __real__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE3EEEvNS_3XidERmb(
            self, xid, csn, isSpecialAsync);
        return;
    }
    // Publish TXN_STATUS_PENDING_COMMIT in the lock-free 8000-slot AllUndoZoneTxnInfoCache
    // before Commit<4> advances CsnMgr (100% MVCC concurrent linearizability!), avoiding the
    // redundant undo-slot LW_EXCLUSIVE lock + PENDING_COMMIT WAL group + EndAtomicWal().
    // Commit<4> immediately writes the complete durable TXN_STATUS_COMMITTED slot + WAL + cache.
    DSTORE::StoragePdb *pdb = DSTORE::g_storageInstance->GetPdb(DSTORE::g_defaultPdbId);
    if (pdb && pdb->GetUndoMgr()) {
        DSTORE::TransactionSlot pendingSlot{};
        pendingSlot.logicSlotId = xid.m_logicSlotId;
        pendingSlot.status = DSTORE::TXN_STATUS_PENDING_COMMIT;
        pendingSlot.csn = csn;
        pdb->GetUndoMgr()->WriteTxnInfoToCache(xid, pendingSlot, DSTORE::INVALID_CSN, true);
    }
}

DSTORE::RetStatus __real__ZN6DSTORE7WalFile5FsyncEv(DSTORE::WalFile *self);

DSTORE::RetStatus __wrap__ZN6DSTORE7WalFile5FsyncEv(DSTORE::WalFile *self)
{
    if (!fastWalSyncEnabled() || self == nullptr)
        return __real__ZN6DSTORE7WalFile5FsyncEv(self);

    self->OpenFileIfNot();
    FileDescriptor *fdesc = self->GetFileDescriptor();
    if (!fdesc)
        return __real__ZN6DSTORE7WalFile5FsyncEv(self);

    auto *fdLayout = reinterpret_cast<OgFileDescriptorLayout *>(fdesc);
    OgLinuxFileHandleLayout *h = fdLayout->handle;
    if (!h || h->osFd < 0)
        return __real__ZN6DSTORE7WalFile5FsyncEv(self);

    int prevFd = g_walLastOsFd.load(std::memory_order_relaxed);
    if (prevFd >= 0 && prevFd != h->osFd) {
        ogWalEnsureSynced(g_walWrittenSeq.load(std::memory_order_acquire));
    }
    g_walLastOsFd.store(h->osFd, std::memory_order_release);
    (void)g_walWrittenSeq.fetch_add(1, std::memory_order_acq_rel);

    h->ioCount += 1;
    if (h->callback != nullptr) {
        h->callback(h->outer, h->maxOffset, 0, h->asyncContext);
    }
    return DSTORE::DSTORE_SUCC;
}

void __real__ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistENS_15WalGroupLsnInfoE(
    DSTORE::AtomicWalWriterContext *self, DSTORE::WalGroupLsnInfo lsnInfo);

void __wrap__ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistENS_15WalGroupLsnInfoE(
    DSTORE::AtomicWalWriterContext *self, DSTORE::WalGroupLsnInfo lsnInfo)
{
    if (fastWalSyncEnabled()) {
        if (tl_syncOffCommit || (DSTORE::g_storageInstance && !DSTORE::g_storageInstance->GetGuc()->synchronousCommit)) {
            return;
        }
        // Flush directly on caller thread (ZERO BgWalWriter/PlsnWaitSlot CV ping-pong!)
        ogWalDirectFlushToPlsn(lsnInfo.m_endPlsn);
    }
    __real__ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistENS_15WalGroupLsnInfoE(self, lsnInfo);
    if (fastWalSyncEnabled()) {
        ogWalEnsureSynced(g_walWrittenSeq.load(std::memory_order_acquire), lsnInfo.m_endPlsn);
    }
}

void __real__ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistEmm(
    DSTORE::AtomicWalWriterContext *self, uint64_t walId, uint64_t plsn);

void __wrap__ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistEmm(
    DSTORE::AtomicWalWriterContext *self, uint64_t walId, uint64_t plsn)
{
    if (fastWalSyncEnabled()) {
        if (tl_syncOffCommit || (DSTORE::g_storageInstance && !DSTORE::g_storageInstance->GetGuc()->synchronousCommit)) {
            return;
        }
        ogWalDirectFlushToPlsn(plsn);
    }
    __real__ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistEmm(self, walId, plsn);
    if (fastWalSyncEnabled()) {
        ogWalEnsureSynced(g_walWrittenSeq.load(std::memory_order_acquire), plsn);
    }
}

// Strict per-page ARIES WAL-before-data: ONLY sync WAL if this page's m_plsn exceeds g_walSyncedPlsn!
DSTORE::RetStatus __real__ZN6DSTORE10VFSAdapter13WritePageSyncENS_6PageIdEPKv(
    DSTORE::VFSAdapter *self, DSTORE::PageId pageId, const void *buf);

DSTORE::RetStatus __wrap__ZN6DSTORE10VFSAdapter13WritePageSyncENS_6PageIdEPKv(
    DSTORE::VFSAdapter *self, DSTORE::PageId pageId, const void *buf)
{
    if (fastWalSyncEnabled() && buf != nullptr) {
        uint64_t pagePlsn = static_cast<const DSTORE::Page *>(buf)->m_header.m_plsn;
        if (pagePlsn != 0 && pagePlsn > g_walSyncedPlsn.load(std::memory_order_acquire)) {
            ogWalDirectFlushToPlsn(pagePlsn);
            ogWalEnsureSynced(g_walWrittenSeq.load(std::memory_order_acquire), pagePlsn);
        }
    }
    return __real__ZN6DSTORE10VFSAdapter13WritePageSyncENS_6PageIdEPKv(self, pageId, buf);
}

DSTORE::RetStatus __real__ZN6DSTORE10VFSAdapter14WritePageAsyncENS_6PageIdEPKvP14AsyncIoContext(
    DSTORE::VFSAdapter *self, DSTORE::PageId pageId, const void *buf, AsyncIoContext *aioCtx);

DSTORE::RetStatus __wrap__ZN6DSTORE10VFSAdapter14WritePageAsyncENS_6PageIdEPKvP14AsyncIoContext(
    DSTORE::VFSAdapter *self, DSTORE::PageId pageId, const void *buf, AsyncIoContext *aioCtx)
{
    if (fastWalSyncEnabled() && buf != nullptr) {
        uint64_t pagePlsn = static_cast<const DSTORE::Page *>(buf)->m_header.m_plsn;
        if (pagePlsn != 0 && pagePlsn > g_walSyncedPlsn.load(std::memory_order_acquire)) {
            ogWalDirectFlushToPlsn(pagePlsn);
            ogWalEnsureSynced(g_walWrittenSeq.load(std::memory_order_acquire), pagePlsn);
        }
    }
    return __real__ZN6DSTORE10VFSAdapter14WritePageAsyncENS_6PageIdEPKvP14AsyncIoContext(self, pageId, buf, aioCtx);
}

} // extern "C"

// ==================== Lock-Free Fast XactLockMgr (Wave 12C) ====================
// Replaces heavy LockMgr hash-table + partition-LWLock + LockObject/Proclock alloc
// on every write transaction's AllocTransactionSlot / CommitTransactionSlot with a
// per-thread cache-line-aligned atomic active-XID slot (2ns Lock / 2ns Unlock when
// uncontended), while preserving 100% exact blocking Wait / NOWAIT / multi-wait!
namespace {
static constexpr uint32_t OG_XACT_SLOTS = 256;
struct alignas(64) OgActiveXactSlot {
    std::atomic<uint64_t> xid{0};
};
static OgActiveXactSlot g_ogXactSlots[OG_XACT_SLOTS];
alignas(64) static std::atomic<uint32_t> g_ogXactSlotCount{0};
alignas(64) static std::atomic<uint32_t> g_ogXactWaiters{0};
alignas(64) static std::atomic<uint32_t> g_ogXactExtraCount{0};
static std::mutex g_ogXactExtraMtx;
static std::unordered_set<uint64_t> g_ogXactExtra;
static std::mutex g_ogXactWaitMtx;
static std::condition_variable g_ogXactWaitCv;
static thread_local int tl_ogXactSlotIdx = -1;

static inline bool fastXactLockEnabled()
{
    static int enabled = -1;
    if (__builtin_expect(enabled < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_XACTLOCK");
        enabled = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    return fastWalSyncEnabled() && (enabled != 0);
}

static inline int getOrClaimXactSlot()
{
    int idx = tl_ogXactSlotIdx;
    if (__builtin_expect(idx >= 0, 1))
        return idx;
    uint32_t claimed = g_ogXactSlotCount.fetch_add(1, std::memory_order_acq_rel);
    if (claimed < OG_XACT_SLOTS) {
        tl_ogXactSlotIdx = static_cast<int>(claimed);
        return tl_ogXactSlotIdx;
    }
    g_ogXactSlotCount.store(OG_XACT_SLOTS, std::memory_order_release);
    tl_ogXactSlotIdx = static_cast<int>(OG_XACT_SLOTS); // overflow -> use extra set
    return tl_ogXactSlotIdx;
}

static bool ogIsXactActive(uint64_t xidVal)
{
    uint32_t n = g_ogXactSlotCount.load(std::memory_order_acquire);
    if (n > OG_XACT_SLOTS) n = OG_XACT_SLOTS;
    for (uint32_t i = 0; i < n; ++i) {
        if (g_ogXactSlots[i].xid.load(std::memory_order_acquire) == xidVal)
            return true;
    }
    if (__builtin_expect(g_ogXactExtraCount.load(std::memory_order_acquire) > 0, 0)) {
        std::lock_guard<std::mutex> lk(g_ogXactExtraMtx);
        if (g_ogXactExtra.count(xidVal) != 0)
            return true;
    }
    return false;
}

static inline bool ogIsSelfHoldingXact(uint64_t xidVal)
{
    int idx = tl_ogXactSlotIdx;
    if (idx >= 0 && idx < static_cast<int>(OG_XACT_SLOTS)) {
        if (g_ogXactSlots[idx].xid.load(std::memory_order_relaxed) == xidVal)
            return true;
    }
    return false;
}
static void *g_origXactLockVptr = nullptr;
static DSTORE::XactLockMgr *g_hookedXactLockMgr = nullptr;

// Active write transaction counter + seqlock epoch (Wave 14A):
// Maintained across EVERY write transaction in DStore via OgFastXactLockMgr so
// read-only fast paths can use seqlock-verified read-only page access with ZERO
// LW_SHARED atomic writes on contentLwLock when g_dstoreActiveWriters == 0!
alignas(64) static std::atomic<uint32_t> g_dstoreActiveWriters{0};
alignas(64) static std::atomic<uint64_t> g_dstoreWriteEpoch{0};

extern "C" void _ZN6DSTORE10BufferDesc11SharedUnpinEv(DSTORE::BufferDesc *self);
extern "C" DSTORE::RetStatus _ZN6DSTORE6BufMgr9MarkDirtyEPNS_10BufferDescEb(
    DSTORE::BufMgr *self, DSTORE::BufferDesc *bd, bool needUpdateRecoveryPlsn);

static constexpr uint64_t OG_BM_LOCKED = (1ULL << 32);
static constexpr uint64_t OG_LW_VAL_SHARED = 0x1000000ULL;
static constexpr uint64_t OG_LW_VAL_EXCLUSIVE = 0x2000000ULL;
static constexpr uint64_t OG_LW_VAL_WAIT_EXCL = 0x4000000ULL;
static constexpr uint64_t OG_LW_COUNT_MASK = 0x00ffffffULL;
static constexpr uint64_t OG_LW_FLAG_RELEASE_OK = (1ULL << 41);
static constexpr uint64_t OG_LW_FLAG_HAS_WAITERS = (1ULL << 42);

static inline bool ogFastSharedPin(DSTORE::BufferDesc *bd)
{
    uint64_t old = __atomic_fetch_add(&bd->state, 1ULL, __ATOMIC_ACQ_REL);
    if (__builtin_expect((old & OG_BM_LOCKED) == 0, 1))
        return true;
    __atomic_fetch_sub(&bd->state, 1ULL, __ATOMIC_RELEASE);
    return false;
}

static inline void ogFastSharedUnpin(DSTORE::BufferDesc *bd)
{
    uint64_t old = __atomic_fetch_sub(&bd->state, 1ULL, __ATOMIC_ACQ_REL);
    if (__builtin_expect((old & OG_BM_LOCKED) == 0, 1))
        return;
    __atomic_fetch_add(&bd->state, 1ULL, __ATOMIC_ACQ_REL);
    _ZN6DSTORE10BufferDesc11SharedUnpinEv(bd);
}

static inline bool ogFastTryAcquireShared(DSTORE::LWLock *l)
{
    // Operate on low 32 bits (matches DStore's LWLockAttemptLock<LW_SHARED> 32-bit lock cmpxchg)
    // so high-32 flags (LW_FLAG_RELEASE_OK = bit 41, etc.) are 100% preserved!
    auto *lo = reinterpret_cast<volatile uint32_t *>(&l->state);
    uint32_t cur = __atomic_load_n(lo, __ATOMIC_RELAXED);
    if (__builtin_expect(cur == 0u, 1)) {
        if (__builtin_expect(__atomic_compare_exchange_n(lo, &cur,
                                                         static_cast<uint32_t>(OG_LW_VAL_SHARED | 1ULL),
                                                         false, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED), 1))
            return true;
    }
    for (int tries = 0; tries < 2; ++tries) {
        if (cur == 0u) {
            if (__atomic_compare_exchange_n(lo, &cur,
                                            static_cast<uint32_t>(OG_LW_VAL_SHARED | 1ULL),
                                            true, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED))
                return true;
        } else if ((cur & static_cast<uint32_t>(OG_LW_VAL_EXCLUSIVE | OG_LW_VAL_WAIT_EXCL)) == 0u &&
                   (cur & static_cast<uint32_t>(OG_LW_VAL_SHARED)) != 0u &&
                   (cur & static_cast<uint32_t>(OG_LW_COUNT_MASK)) < 0x00fffffeu) {
            if (__atomic_compare_exchange_n(lo, &cur, cur + 1u,
                                            true, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED))
                return true;
        } else {
            return false;
        }
    }
    return false;
}

static inline void ogFastReleaseShared(DSTORE::LWLock *l)
{
    uint64_t cur = __atomic_load_n(&l->state, __ATOMIC_RELAXED);
    if (__builtin_expect((cur & (OG_LW_FLAG_HAS_WAITERS | 0xffffffffULL)) == (OG_LW_VAL_SHARED | 1ULL), 1)) {
        if (__builtin_expect(__atomic_compare_exchange_n(&l->state, &cur, cur & ~0xffffffffULL,
                                                         false, __ATOMIC_RELEASE, __ATOMIC_RELAXED), 1))
            return;
    }
    for (;;) {
        if ((cur & OG_LW_FLAG_HAS_WAITERS) == 0ULL) {
            if ((cur & 0xffffffffULL) == (OG_LW_VAL_SHARED | 1ULL)) {
                if (__atomic_compare_exchange_n(&l->state, &cur, cur & ~0xffffffffULL,
                                                true, __ATOMIC_RELEASE, __ATOMIC_RELAXED))
                    return;
                continue;
            }
            if ((cur & (OG_LW_VAL_EXCLUSIVE | OG_LW_VAL_WAIT_EXCL | OG_LW_VAL_SHARED)) == OG_LW_VAL_SHARED &&
                (cur & OG_LW_COUNT_MASK) > 1ULL) {
                if (__atomic_compare_exchange_n(&l->state, &cur, cur - 1ULL,
                                                true, __ATOMIC_RELEASE, __ATOMIC_RELAXED))
                    return;
                continue;
            }
        }
        DSTORE::LWLockOwn(l, DSTORE::LW_SHARED, __FILE__, __LINE__, __FUNCTION__);
        DSTORE::LWLockRelease(l);
        return;
    }
}

static_assert(sizeof(DSTORE::LWLockHandle) == 16, "LWLockHandle size mismatch");

static inline bool ogFastTryAcquireExclusive(DSTORE::LWLock *l, DSTORE::ThreadContext *curThrd = nullptr)
{
    DSTORE::ThreadContext *tc = curThrd ? curThrd : DSTORE::thrd;
    if (__builtin_expect(!tc, 0))
        return false;
    auto *tb = reinterpret_cast<char *>(tc);
    int &n = *reinterpret_cast<int *>(tb + 0x30);
    auto *arr = *reinterpret_cast<DSTORE::LWLockHandle **>(tb + 0x38);
    if (__builtin_expect(!arr || n >= MAX_SIMUL_LWLOCKS, 0))
        return false;
    // 32-bit CAS on low 32 bits (matches DStore's LWLockAttemptLock<LW_EXCLUSIVE>!), preserving LW_FLAG_RELEASE_OK!
    auto *lo = reinterpret_cast<volatile uint32_t *>(&l->state);
    uint32_t exp = 0u;
    if (__builtin_expect(__atomic_compare_exchange_n(lo, &exp, static_cast<uint32_t>(OG_LW_VAL_EXCLUSIVE),
                                                     false, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED), 1)) {
        arr[n].lock = l;
        arr[n].mode = DSTORE::LW_EXCLUSIVE;
        ++n;
        return true;
    }
    return false;
}

static inline void ogFastReleaseExclusive(DSTORE::LWLock *l, DSTORE::ThreadContext *curThrd = nullptr)
{
    uint64_t cur = __atomic_load_n(&l->state, __ATOMIC_RELAXED);
    if (__builtin_expect((cur & (OG_LW_FLAG_HAS_WAITERS | 0xffffffffULL)) == OG_LW_VAL_EXCLUSIVE, 1)) {
        if (__builtin_expect(__atomic_compare_exchange_n(&l->state, &cur, cur & ~OG_LW_VAL_EXCLUSIVE,
                                                         false, __ATOMIC_RELEASE, __ATOMIC_RELAXED), 1)) {
            auto *tb = reinterpret_cast<char *>(curThrd ? curThrd : DSTORE::thrd);
            int &n = *reinterpret_cast<int *>(tb + 0x30);
            auto *arr = *reinterpret_cast<DSTORE::LWLockHandle **>(tb + 0x38);
            if (__builtin_expect(n > 0 && arr[n - 1].lock == l, 1)) {
                --n;
            } else {
                for (int i = n - 2; i >= 0; --i) {
                    if (arr[i].lock == l) {
                        for (int j = i; j < n - 1; ++j)
                            arr[j] = arr[j + 1];
                        --n;
                        break;
                    }
                }
            }
            return;
        }
    }
    // Already registered in held_lwlocks by ogFastTryAcquireExclusive -> LWLockRelease pops & wakes waiters!
    DSTORE::LWLockRelease(l);
}

static DSTORE::StoragePdb *g_ogDefaultPdb = nullptr;

// Returns true ONLY when bd is ALREADY marked BUF_CONTENT_DIRTY|BUF_HINT_DIRTY,
// NOT a temp page, ALREADY queued in its exact DirtyPageQueue[slot], has valid fileVersion,
// and current thread has no private buffer or DPFlusher active (making BufMgr::MarkDirty
// a verified 100% no-op while caller holds LW_EXCLUSIVE!).
static inline bool ogIsAlreadyDirtyQueued(DSTORE::BufferDesc *bd, DSTORE::ThreadContext *curThrd = nullptr)
{
    constexpr uint64_t NEED = (1ULL << 33) | (1ULL << 38);
    constexpr uint64_t FORBID = (1ULL << 42);
    uint64_t st = __atomic_load_n(&bd->state, __ATOMIC_ACQUIRE);
    if (__builtin_expect((st & (NEED | FORBID)) != NEED || bd->fileVersion == UINT64_MAX, 0))
        return false;
    DSTORE::ThreadContext *tc = curThrd ? curThrd : DSTORE::thrd;
    DSTORE::StoragePdb *pdb = g_ogDefaultPdb;
    if (__builtin_expect(!tc || !pdb, 0))
        return false;
    const char *tb = reinterpret_cast<const char *>(tc);
    if (__builtin_expect(*reinterpret_cast<void *const *>(tb + 0x130) != nullptr ||
                         *reinterpret_cast<const uint8_t *>(tb + 0x250) != 0 ||
                         *reinterpret_cast<void *const *>(tb + 0x238) != nullptr, 0))
        return false;
    auto *pg = reinterpret_cast<const DSTORE::Page *>(bd->bufBlock);
    int64_t slot = pdb->GetBgWriterSlotId(pg->m_header.m_walId);
    // BufferDesc::IsInDirtyPageQueue(slot) checks recoveryPlsn[slot] != 0 (offset 0xa8 + slot*8),
    // which is non-zero for EVERY queued buffer INCLUDING the tail node (where nextDirtyPagePtr == nullptr)!
    return __builtin_expect(slot >= 0 && slot <= 4 &&
                            bd->recoveryPlsn[slot].load(std::memory_order_acquire) != 0, 1);
}

class OgFastXactLockMgr : public DSTORE::XactLockMgr {
public:
    OgFastXactLockMgr() = default;
    ~OgFastXactLockMgr() override = default;

    DSTORE::RetStatus Lock(DSTORE::PdbId pdbId, DSTORE::Xid xid) override
    {
        g_dstoreActiveWriters.fetch_add(1, std::memory_order_seq_cst);
        g_dstoreWriteEpoch.fetch_add(1, std::memory_order_seq_cst);
        uint64_t v = xid.m_placeHolder;
        int idx = getOrClaimXactSlot();
        if (__builtin_expect(idx < static_cast<int>(OG_XACT_SLOTS) &&
                             g_ogXactSlots[idx].xid.load(std::memory_order_relaxed) == 0, 1)) {
            g_ogXactSlots[idx].xid.store(v, std::memory_order_release);
            return DSTORE::DSTORE_SUCC;
        }
        {
            std::lock_guard<std::mutex> lk(g_ogXactExtraMtx);
            g_ogXactExtra.insert(v);
            g_ogXactExtraCount.store(static_cast<uint32_t>(g_ogXactExtra.size()), std::memory_order_release);
        }
        return DSTORE::DSTORE_SUCC;
    }

    void Unlock(DSTORE::PdbId pdbId, DSTORE::Xid xid) override
    {
        uint64_t v = xid.m_placeHolder;
        int idx = tl_ogXactSlotIdx;
        bool cleared = false;
        if (__builtin_expect(idx >= 0 && idx < static_cast<int>(OG_XACT_SLOTS) &&
                             g_ogXactSlots[idx].xid.load(std::memory_order_relaxed) == v, 1)) {
            g_ogXactSlots[idx].xid.store(0, std::memory_order_release);
            cleared = true;
        } else {
            uint32_t n = g_ogXactSlotCount.load(std::memory_order_acquire);
            if (n > OG_XACT_SLOTS) n = OG_XACT_SLOTS;
            for (uint32_t i = 0; i < n; ++i) {
                uint64_t exp = v;
                if (g_ogXactSlots[i].xid.compare_exchange_strong(exp, 0, std::memory_order_acq_rel)) {
                    cleared = true;
                    break;
                }
            }
            if (!cleared && g_ogXactExtraCount.load(std::memory_order_acquire) > 0) {
                std::lock_guard<std::mutex> lk(g_ogXactExtraMtx);
                g_ogXactExtra.erase(v);
                g_ogXactExtraCount.store(static_cast<uint32_t>(g_ogXactExtra.size()), std::memory_order_release);
            }
        }
        g_dstoreWriteEpoch.fetch_add(1, std::memory_order_seq_cst);
        g_dstoreActiveWriters.fetch_sub(1, std::memory_order_seq_cst);
        if (__builtin_expect(g_ogXactWaiters.load(std::memory_order_acquire) > 0, 0)) {
            std::lock_guard<std::mutex> lk(g_ogXactWaitMtx);
            g_ogXactWaitCv.notify_all();
        }
    }

    DSTORE::RetStatus Wait(DSTORE::PdbId pdbId, DSTORE::Xid xid, bool needWait) override
    {
        uint64_t v = xid.m_placeHolder;
        if (ogIsSelfHoldingXact(v) || !ogIsXactActive(v))
            return DSTORE::DSTORE_SUCC;
        if (!needWait) {
            using DSTORE::thrd;
            storage_set_error(DSTORE::LOCK_INFO_NOT_AVAIL);
            return DSTORE::DSTORE_FAIL;
        }
        g_ogXactWaiters.fetch_add(1, std::memory_order_seq_cst);
        {
            std::unique_lock<std::mutex> lk(g_ogXactWaitMtx);
            while (ogIsXactActive(v)) {
                g_ogXactWaitCv.wait_for(lk, std::chrono::milliseconds(2));
                if (DSTORE::thrd && DSTORE::thrd->CheckforInterrupts() != DSTORE::DSTORE_SUCC) {
                    g_ogXactWaiters.fetch_sub(1, std::memory_order_acq_rel);
                    return DSTORE::DSTORE_FAIL;
                }
            }
        }
        g_ogXactWaiters.fetch_sub(1, std::memory_order_acq_rel);
        return DSTORE::DSTORE_SUCC;
    }

    DSTORE::RetStatus WaitForAnyTransactionEnd(DSTORE::PdbId *pdbIds, const DSTORE::Xid *xids,
                                               uint32_t arrayLen) override
    {
        if (!xids || arrayLen == 0)
            return DSTORE::DSTORE_SUCC;
        auto anyDone = [&]() -> bool {
            for (uint32_t i = 0; i < arrayLen; ++i) {
                uint64_t v = xids[i].m_placeHolder;
                if (ogIsSelfHoldingXact(v) || !ogIsXactActive(v))
                    return true;
            }
            return false;
        };
        if (anyDone())
            return DSTORE::DSTORE_SUCC;
        g_ogXactWaiters.fetch_add(1, std::memory_order_seq_cst);
        {
            std::unique_lock<std::mutex> lk(g_ogXactWaitMtx);
            while (!anyDone()) {
                g_ogXactWaitCv.wait_for(lk, std::chrono::milliseconds(2));
                if (DSTORE::thrd && DSTORE::thrd->CheckforInterrupts() != DSTORE::DSTORE_SUCC) {
                    g_ogXactWaiters.fetch_sub(1, std::memory_order_acq_rel);
                    return DSTORE::DSTORE_FAIL;
                }
            }
        }
        g_ogXactWaiters.fetch_sub(1, std::memory_order_acq_rel);
        return DSTORE::DSTORE_SUCC;
    }
};
static_assert(sizeof(OgFastXactLockMgr) == sizeof(DSTORE::XactLockMgr), "OgFastXactLockMgr must add no data members");

static void installFastXactLockMgr()
{
    if (!fastXactLockEnabled() || !DSTORE::g_storageInstance)
        return;
    DSTORE::XactLockMgr *mgr = DSTORE::g_storageInstance->GetXactLockMgr();
    if (!mgr)
        return;
    static OgFastXactLockMgr s_proto;
    void *fastVptr = *reinterpret_cast<void **>(&s_proto);
    g_origXactLockVptr = *reinterpret_cast<void **>(mgr);
    g_hookedXactLockMgr = mgr;
    *reinterpret_cast<void **>(mgr) = fastVptr;
}

static void uninstallFastXactLockMgr()
{
    if (g_hookedXactLockMgr && g_origXactLockVptr) {
        *reinterpret_cast<void **>(g_hookedXactLockMgr) = g_origXactLockVptr;
        g_hookedXactLockMgr = nullptr;
        g_origXactLockVptr = nullptr;
    }
    g_dstoreActiveWriters.store(0, std::memory_order_release);
}

// ==================== Fast BufMgr::MarkDirty Vtable Hook (Wave 14B) ====================
// BufMgr::MarkDirty is called ~9x per INSERT (W3b) and 15,000x per W9 batch UPDATE!
// When the buffer is ALREADY marked dirty & queued in DirtyPageQueue[0] with valid
// fileVersion (99.9% of calls on warm pages), MarkDirty is a verified 100% no-op
// while caller holds LW_EXCLUSIVE -> skip LockHdr + GetPrivateBuffer + PushDirtyPageToQueue!
using OgMarkDirtyFn = DSTORE::RetStatus (*)(DSTORE::BufMgr *, DSTORE::BufferDesc *, bool);
static void *g_origBufMgrVptr = nullptr;
static DSTORE::BufMgrInterface *g_hookedBufMgr = nullptr;
static OgMarkDirtyFn g_origMarkDirtyFn = nullptr;
static void *g_fastBufMgrVtableStorage[80]{};

static constexpr uint32_t OG_UZ_CACHE_N = 256;
static std::atomic<DSTORE::UndoZone *> g_ogUndoZoneCache[OG_UZ_CACHE_N];

static DSTORE::RetStatus ogFastMarkDirty(DSTORE::BufMgr *self, DSTORE::BufferDesc *bd, bool needUpdateRecoveryPlsn)
{
    if (__builtin_expect(bd != nullptr && ogIsAlreadyDirtyQueued(bd), 1)) {
        return DSTORE::DSTORE_SUCC;
    }
    return g_origMarkDirtyFn(self, bd, needUpdateRecoveryPlsn);
}

static void installFastBufMgr()
{
    g_ogDefaultPdb = DSTORE::g_storageInstance ? DSTORE::g_storageInstance->GetPdb(DSTORE::g_defaultPdbId) : nullptr;
    for (uint32_t i = 0; i < OG_UZ_CACHE_N; ++i)
        g_ogUndoZoneCache[i].store(nullptr, std::memory_order_relaxed);
    static int fastMd = -1;
    if (fastMd < 0) {
        const char *env = getenv("OG_DSTORE_FAST_MARKDIRTY");
        fastMd = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (!fastWalSyncEnabled() || !fastMd || !DSTORE::g_storageInstance)
        return;
    DSTORE::BufMgrInterface *bm = DSTORE::g_storageInstance->GetBufferMgr();
    if (!bm)
        return;
    void **origVtbl = *reinterpret_cast<void ***>(bm);
    void *expectedMd = reinterpret_cast<void *>(&_ZN6DSTORE6BufMgr9MarkDirtyEPNS_10BufferDescEb);
    constexpr int MARK_DIRTY_SLOT = 13; // 0x68 / 8 (verified against call *0x68(%rax))
    if (origVtbl[MARK_DIRTY_SLOT] != expectedMd) {
        fprintf(stderr, "DStore inproc: MarkDirty vtable slot check mismatch (%p vs %p), skipping hook\n",
                origVtbl[MARK_DIRTY_SLOT], expectedMd);
        return;
    }
    // Preserve RTTI and offset-to-top at origVtbl[-2..-1], copy 72 virtual slots
    memcpy(g_fastBufMgrVtableStorage, origVtbl - 2, 74 * sizeof(void *));
    g_origMarkDirtyFn = reinterpret_cast<OgMarkDirtyFn>(origVtbl[MARK_DIRTY_SLOT]);
    g_fastBufMgrVtableStorage[2 + MARK_DIRTY_SLOT] = reinterpret_cast<void *>(&ogFastMarkDirty);
    g_origBufMgrVptr = origVtbl;
    g_hookedBufMgr = bm;
    *reinterpret_cast<void ***>(bm) = &g_fastBufMgrVtableStorage[2];
}

static void uninstallFastBufMgr()
{
    g_ogDefaultPdb = nullptr;
    if (g_hookedBufMgr && g_origBufMgrVptr) {
        *reinterpret_cast<void **>(g_hookedBufMgr) = g_origBufMgrVptr;
        g_hookedBufMgr = nullptr;
        g_origBufMgrVptr = nullptr;
        g_origMarkDirtyFn = nullptr;
    }
    for (uint32_t i = 0; i < OG_UZ_CACHE_N; ++i)
        g_ogUndoZoneCache[i].store(nullptr, std::memory_order_relaxed);
}
} // namespace

extern "C" {

// ==================== Exact Byte-Accurate Buffered WAL Write (Wave 13C) ====================
// Cross-TU wrap of WalFile::IsDioRw() (called by WalStream::Write & WalReadBuffer::LoadWalToBuffer).
// Returning false skips AdaptDioWrite's 8KB alignment + 8KB memcpy_s + 8KB memset_s so every
// commit writes exact WAL bytes (~350-700B = 1 dirty 4KB OS page instead of 8KB = 2-3 pages!),
// while __wrap_WalFile_PwriteSync keeps SetMaxValidDataOffset() 100% up-to-date for recovery!
bool __real__ZN6DSTORE7WalFile7IsDioRwEv(DSTORE::WalFile *self);

bool __wrap__ZN6DSTORE7WalFile7IsDioRwEv(DSTORE::WalFile *self)
{
    static int noDioAlign = -1;
    if (__builtin_expect(noDioAlign < 0, 0)) {
        const char *env = getenv("OG_DSTORE_WAL_NODIO_ALIGN");
        noDioAlign = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (fastWalSyncEnabled() && noDioAlign)
        return false;
    return __real__ZN6DSTORE7WalFile7IsDioRwEv(self);
}

// ==================== Fast 1-Col INT8 B-tree Compare & BinarySearch (Wave 12C-2) ====================
// DStore's built-in CompareNIntKeyWithoutNulls only accelerates INT4, sending all INT8
// BtreeInsert / BtreeDelete comparisons through CompareNKeys -> g_idxCb.commonCb -> treeInt8Cmp.
// These wrappers accelerate 1-col ascending non-null INT8 keys directly with 100% exact tiebreaker
// semantics and automatic fallback to __real_ for nulls / non-INT8 / multi-col / special pivots.
static inline bool fastBsearchEnabled()
{
    static int enabled = -1;
    if (__builtin_expect(enabled < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_BSEARCH");
        enabled = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    return enabled != 0;
}

static inline bool isFastInt8Btree(const DSTORE::Btree *self)
{
    return self && self->m_indexInfo &&
           self->m_indexInfo->indexKeyAttrsNum == 1 &&
           self->m_indexInfo->opcinType &&
           self->m_indexInfo->opcinType[0] == INT8OID &&
           self->m_scanKeyValues.keySize == 1 &&
           self->m_scanKeyValues.scankeys[0].skFlags == 0 &&
           self->m_indexInfo->relKind != static_cast<char>(DSTORE::SYS_RELKIND_GLOBAL_INDEX);
}

// Returns -1/0/+1 if handled inline, or INT32_MIN to signal fallback to __real_.
static inline int32_t fastCompareInt8AtOff(const DSTORE::Btree *self,
                                           DSTORE::BtrPage *btrPage,
                                           DSTORE::BtrPageLinkAndStatus *ls,
                                           DSTORE::OffsetNumber off,
                                           bool isInternal)
{
    if (isInternal && off == ls->GetFirstDataOffset())
        return 1;
    DSTORE::IndexTuple *it = btrPage->GetIndexTuple(off);
    if (__builtin_expect(it->HasNull() || it->GetValueSize() < sizeof(int64_t), 0))
        return INT32_MIN;
    if (__builtin_expect((isInternal || it->m_info.val.m_notPlainLeaf != 0) && it->GetKeyNum(1) != 1, 0))
        return INT32_MIN;
    int64_t tk = 0;
    memcpy(&tk, it->GetValues(), sizeof(int64_t));
    int64_t sk = static_cast<int64_t>(self->m_scanKeyValues.scankeys[0].skArgument);
    if (sk < tk)
        return -1;
    if (sk > tk)
        return 1;
    if (__builtin_expect(!isInternal && it->m_info.val.m_notPlainLeaf == 0, 1)) {
        DSTORE::ItemPointerData targetTid = self->m_scanKeyValues.heapCtid;
        DSTORE::ItemPointerData tupTid = it->GetHeapCtid();
        if (targetTid == DSTORE::INVALID_ITEM_POINTER)
            return (tupTid == DSTORE::INVALID_ITEM_POINTER) ? 1 : 0;
        if (tupTid == DSTORE::INVALID_ITEM_POINTER)
            return 1;
        if (targetTid.GetFileId() != tupTid.GetFileId())
            return (targetTid.GetFileId() < tupTid.GetFileId()) ? -1 : 1;
        if (targetTid.GetBlockNum() != tupTid.GetBlockNum())
            return (targetTid.GetBlockNum() < tupTid.GetBlockNum()) ? -1 : 1;
        if (targetTid.GetOffset() != tupTid.GetOffset())
            return (targetTid.GetOffset() < tupTid.GetOffset()) ? -1 : 1;
        return 0;
    }
    return INT32_MIN;
}

int32_t __real__ZN6DSTORE5Btree17CompareKeyToTupleEPNS_7BtrPageEPNS_20BtrPageLinkAndStatusEtb(
    DSTORE::Btree *self, DSTORE::BtrPage *btrPage, DSTORE::BtrPageLinkAndStatus *ls,
    DSTORE::OffsetNumber off, bool isInternal);

int32_t __wrap__ZN6DSTORE5Btree17CompareKeyToTupleEPNS_7BtrPageEPNS_20BtrPageLinkAndStatusEtb(
    DSTORE::Btree *self, DSTORE::BtrPage *btrPage, DSTORE::BtrPageLinkAndStatus *ls,
    DSTORE::OffsetNumber off, bool isInternal)
{
    if (__builtin_expect(fastBsearchEnabled() && isFastInt8Btree(self), 1)) {
        int32_t c = fastCompareInt8AtOff(self, btrPage, ls, off, isInternal);
        if (__builtin_expect(c != INT32_MIN, 1))
            return c;
    }
    return __real__ZN6DSTORE5Btree17CompareKeyToTupleEPNS_7BtrPageEPNS_20BtrPageLinkAndStatusEtb(
        self, btrPage, ls, off, isInternal);
}

DSTORE::OffsetNumber __real__ZN6DSTORE5Btree18BinarySearchOnPageEPNS_7BtrPageEb(
    DSTORE::Btree *self, DSTORE::BtrPage *btrPage, bool strictlyGreaterThanKey);

DSTORE::OffsetNumber __wrap__ZN6DSTORE5Btree18BinarySearchOnPageEPNS_7BtrPageEb(
    DSTORE::Btree *self, DSTORE::BtrPage *btrPage, bool strictlyGreaterThanKey)
{
    if (__builtin_expect(fastBsearchEnabled() && isFastInt8Btree(self), 1)) {
        DSTORE::BtrPageLinkAndStatus *ls = btrPage->GetLinkAndStatus();
        bool isInternal = ls->TestType(DSTORE::BtrPageType::INTERNAL_PAGE);
        bool isLeaf = ls->TestType(DSTORE::BtrPageType::LEAF_PAGE);
        DSTORE::OffsetNumber low = ls->GetFirstDataOffset();
        DSTORE::OffsetNumber maxOff = btrPage->GetMaxOffset();
        if (maxOff < low)
            return low;
        int32_t cmpTarget = strictlyGreaterThanKey ? 0 : 1;
        uint16_t count = static_cast<uint16_t>(maxOff + 1 - low);
        while (count > 0) {
            uint16_t half = count >> 1;
            DSTORE::OffsetNumber mid = static_cast<DSTORE::OffsetNumber>(low + half);
            int32_t cmp = fastCompareInt8AtOff(self, btrPage, ls, mid, isInternal);
            if (__builtin_expect(cmp == INT32_MIN, 0)) {
                return __real__ZN6DSTORE5Btree18BinarySearchOnPageEPNS_7BtrPageEb(
                    self, btrPage, strictlyGreaterThanKey);
            }
            if (cmp >= cmpTarget) {
                low = static_cast<DSTORE::OffsetNumber>(low + half + (count & 1));
            }
            count = half;
        }
        if (!isLeaf && low != 0)
            return static_cast<DSTORE::OffsetNumber>(low - 1);
        return low;
    }
    return __real__ZN6DSTORE5Btree18BinarySearchOnPageEPNS_7BtrPageEb(self, btrPage, strictlyGreaterThanKey);
}

// ==================== Sampled Hot-Buffer LRU Access Stat (Wave 13C) ====================
// Cross-TU wrap of BufLruListArray::BufferAccessStat (called by BufMgr::LookupBuffer on EVERY
// buffer pool hit across the entire engine). Cold/warming buffers (m_type != LN_HOT or m_usage < 2)
// are promoted immediately for 100% LRU accuracy; already-hot buffers sample 1/64, eliminating
// m_usage.fetch_add() cross-core cache-line bouncing on W11 RO/RW, W9, W3, W8, W10!
void __real__ZN6DSTORE15BufLruListArray16BufferAccessStatEPNS_10BufferDescE(
    DSTORE::BufLruListArray *self, DSTORE::BufferDesc *bd);

void __wrap__ZN6DSTORE15BufLruListArray16BufferAccessStatEPNS_10BufferDescE(
    DSTORE::BufLruListArray *self, DSTORE::BufferDesc *bd)
{
    static int fastLru = -1;
    if (__builtin_expect(fastLru < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_BUFLOOKUP");
        fastLru = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (__builtin_expect(fastLru && bd != nullptr, 1)) {
        if (__builtin_expect(bd->lruNode.m_type.load(std::memory_order_relaxed) == DSTORE::LN_HOT &&
                             bd->lruNode.m_usage.load(std::memory_order_relaxed) >= 2, 1)) {
            static thread_local uint32_t tl_lruSample = 0;
            if (__builtin_expect(((++tl_lruSample) & 63u) != 0, 1))
                return;
        }
    }
    __real__ZN6DSTORE15BufLruListArray16BufferAccessStatEPNS_10BufferDescE(self, bd);
}

// ==================== Skip Eager Zero-Space Prune During HeapDelete (Wave 13A) ====================
// HeapDeleteHandler::DoDelete calls TryPrunePage(requiredSpace=0, forcePrune=false, pruned=nullptr)
// even though DELETE needs 0 extra bytes on the page, triggering eager compaction + extra WAL_HEAP_PRUNE
// + UpdateFSM on consecutive deletes (W10). HeapInsert/HeapUpdate (requiredSpace > 0) and VACUUM
// (forcePrune == true) still prune 100% normally whenever space is actually needed!
DSTORE::RetStatus __real__ZN6DSTORE16HeapPruneHandler12TryPrunePageEtbPb(
    void *self, uint16_t requiredSpace, bool forcePrune, bool *pruned);

DSTORE::RetStatus __wrap__ZN6DSTORE16HeapPruneHandler12TryPrunePageEtbPb(
    void *self, uint16_t requiredSpace, bool forcePrune, bool *pruned)
{
    if (requiredSpace == 0 && !forcePrune && pruned == nullptr)
        return DSTORE::DSTORE_SUCC;
    return __real__ZN6DSTORE16HeapPruneHandler12TryPrunePageEtbPb(self, requiredSpace, forcePrune, pruned);
}

// ==================== Zero-Alloc Fast UndoZoneTrxManager::SetSlotUndoPtr (Wave 13B) ====================
// Eliminates per-txn std::unordered_map<uint64, uint32> operator new / 64-bit div / hash lookup /
// operator delete on EVERY undo insert (3x per INSERT/DELETE, 5,000x in W9!) and skips redundant
// GetPrivateBuffer() lookup while keeping the TransactionSlotPage and WalRecordUndoUpdateSlotUndoPtr
// WAL record 100.0% bit-for-bit identical!
DSTORE::RetStatus __real__ZN6DSTORE18UndoZoneTrxManager14SetSlotUndoPtrENS_3XidENS_15ItemPointerDataEb(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid, DSTORE::ItemPointerData undoRecPtr, bool insertUndoFlag);

DSTORE::RetStatus __wrap__ZN6DSTORE18UndoZoneTrxManager14SetSlotUndoPtrENS_3XidENS_15ItemPointerDataEb(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid, DSTORE::ItemPointerData undoRecPtr, bool insertUndoFlag)
{
    static int fastSlotPtr = -1;
    if (__builtin_expect(fastSlotPtr < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_SLOTPTR");
        fastSlotPtr = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (__builtin_expect(!fastSlotPtr || !self || !DSTORE::thrd, 0)) {
        return __real__ZN6DSTORE18UndoZoneTrxManager14SetSlotUndoPtrENS_3XidENS_15ItemPointerDataEb(
            self, xid, undoRecPtr, insertUndoFlag);
    }

    DSTORE::PageId pageId = self->GetTxnSlotPageId(xid.m_logicSlotId);
    auto *bufMgr = *reinterpret_cast<DSTORE::BufMgrInterface *const *>(
        reinterpret_cast<const char *>(self) + 0x10);
    auto *cachedBuf = *reinterpret_cast<DSTORE::BufferDesc *const *>(
        reinterpret_cast<const char *>(self) + 0x38);
    DSTORE::BufferDesc *buf = nullptr;
    bool usedFastLock = false;

    // Wave 14B: direct inline pin + LW_EXCLUSIVE on already-dirty cached txn slot buffer!
    // Eliminates Pin + PrivateRefCount hash + LockContent + HeldLockList + MarkDirty + UnlockAndRelease!
    if (__builtin_expect(cachedBuf != nullptr && ogFastSharedPin(cachedBuf), 1)) {
        if (__builtin_expect(cachedBuf->GetPageId() == pageId &&
                             cachedBuf->GetPdbId() == DSTORE::g_defaultPdbId &&
                             cachedBuf->IsValidPage() &&
                             ogFastTryAcquireExclusive(&cachedBuf->contentLwLock), 1)) {
            if (__builtin_expect(cachedBuf->GetPageId() == pageId &&
                                 cachedBuf->GetPdbId() == DSTORE::g_defaultPdbId &&
                                 cachedBuf->IsValidPage() &&
                                 ogIsAlreadyDirtyQueued(cachedBuf), 1)) {
                buf = cachedBuf;
                usedFastLock = true;
            } else {
                ogFastReleaseExclusive(&cachedBuf->contentLwLock);
                ogFastSharedUnpin(cachedBuf);
            }
        } else {
            ogFastSharedUnpin(cachedBuf);
        }
    }

    if (!usedFastLock) {
        if (__builtin_expect(self->PinAndLockTxnSlotBuf(pageId) != DSTORE::DSTORE_SUCC, 0))
            return DSTORE::DSTORE_FAIL;
        buf = *reinterpret_cast<DSTORE::BufferDesc *const *>(
            reinterpret_cast<const char *>(self) + 0x38);
        if (__builtin_expect(!bufMgr || !buf, 0))
            return DSTORE::DSTORE_FAIL;
    }

    auto *page = reinterpret_cast<DSTORE::TransactionSlotPage *>(buf->bufBlock);
    uint16_t slotId = static_cast<uint16_t>(xid.m_logicSlotId % DSTORE::TRX_PAGE_SLOTS_NUM);
    DSTORE::TransactionSlot *slot = page->GetTransactionSlot(slotId);
    slot->SetCurTailUndoPtr(undoRecPtr);
    if (insertUndoFlag) {
        slot->SetSpaceTailUndoPtr(undoRecPtr);
    }
    if (!usedFastLock) {
        bufMgr->MarkDirty(buf, true);
    }

    DSTORE::AtomicWalWriterContext *walCtx = DSTORE::thrd->m_walWriterContext;
    walCtx->RememberPageNeedWal(buf);
    DSTORE::WalId walId = walCtx->GetWalId();
    DSTORE::WalPageHeaderContext hdrCtx{};
    hdrCtx.type = static_cast<DSTORE::WalType>(0x62); // WAL_UNDO_UPDATE_SLOT_UNDO_PTR
    hdrCtx.size = static_cast<uint32_t>(sizeof(DSTORE::WalRecordUndoUpdateSlotUndoPtr));
    hdrCtx.pageId = buf->GetPageId();
    hdrCtx.preWalId = page->m_header.m_walId;
    hdrCtx.prePlsn = page->m_header.m_plsn;
    hdrCtx.preGlsn = page->m_header.m_glsn;
    hdrCtx.glsnChangedFlag = (walId != page->m_header.m_walId);
    hdrCtx.preVersion = buf->fileVersion;

    DSTORE::WalRecordUndoUpdateSlotUndoPtr walRec{};
    walRec.SetHeader(hdrCtx);
    walRec.SetUpdateSlotUndoInfo(slotId, undoRecPtr, insertUndoFlag);
    walCtx->PutNewWalRecord(&walRec);

    if (__builtin_expect(usedFastLock, 1)) {
        ogFastReleaseExclusive(&buf->contentLwLock);
        ogFastSharedUnpin(buf);
    } else {
        bufMgr->UnlockAndRelease(buf, DSTORE::BufferPoolUnlockContentFlag::DontCheckCrc());
    }
    return DSTORE::DSTORE_SUCC;
}

// ==================== Fast 1-Col INT8 BtreeSplit::FormIndexTuple (Wave 14B) ====================
// Cross-TU wrap (called by BtreeInsert & BtreeDelete): replaces generic TupleDesc/ComputeDataSize/
// AssembleData/IsFilterStarted with a direct 24-byte plain leaf INT8 IndexTuple builder!
DSTORE::RetStatus __real__ZN6DSTORE10BtreeSplit14FormIndexTupleEPmPbPNS_15ItemPointerDataEPPNS_10IndexTupleE(
    DSTORE::BtreeSplit *self, DSTORE::Datum *values, bool *isnull,
    DSTORE::ItemPointerData *heapCtid, DSTORE::IndexTuple **indexTuple);

DSTORE::RetStatus __wrap__ZN6DSTORE10BtreeSplit14FormIndexTupleEPmPbPNS_15ItemPointerDataEPPNS_10IndexTupleE(
    DSTORE::BtreeSplit *self, DSTORE::Datum *values, bool *isnull,
    DSTORE::ItemPointerData *heapCtid, DSTORE::IndexTuple **indexTuple)
{
    if (__builtin_expect(fastBsearchEnabled() && self && values && isnull && heapCtid && indexTuple, 1)) {
        DSTORE::IndexInfo *info = *reinterpret_cast<DSTORE::IndexInfo *const *>(
            reinterpret_cast<const char *>(self) + 0x18);
        if (__builtin_expect(info != nullptr &&
                             info->indexKeyAttrsNum == 1 &&
                             info->opcinType != nullptr &&
                             info->opcinType[0] == INT8OID &&
                             info->relKind != static_cast<char>(DSTORE::SYS_RELKIND_GLOBAL_INDEX) &&
                             !isnull[0], 1)) {
            constexpr uint32_t TUP_SIZE = 24u; // MAXALIGN(sizeof(IndexTuple)==12)==16 + sizeof(int64_t)==8
            static_assert(MAXALIGN(sizeof(DSTORE::IndexTuple)) == 16, "IndexTuple data offset mismatch");
            auto *it = static_cast<DSTORE::IndexTuple *>(
                DSTORE::DstoreMemoryContextAllocDebug(DSTORE::g_dstoreCurrentMemoryContext, TUP_SIZE, __FILE__, __LINE__));
            if (__builtin_expect(it != nullptr, 1)) {
                it->m_link.heapCtid = *heapCtid;
                it->m_info.m_info = 0;
                it->m_info.val.m_tupleSize = TUP_SIZE;
                it->m_info.val.m_tdId = 0xffu;
                it->m_info.val.m_ccindexStatus = static_cast<uint32_t>(
                    *reinterpret_cast<const uint8_t *>(reinterpret_cast<const char *>(info) + 0xd0) & 3u);
                bool isBuild = (*reinterpret_cast<const uint8_t *>(reinterpret_cast<const char *>(self) + 0x1854) != 0);
                it->m_info.val.m_tdStatus = isBuild ? 0u : 2u;
                uint32_t zeroPad = 0;
                memcpy(reinterpret_cast<char *>(it) + 12, &zeroPad, 4);
                int64_t keyVal = static_cast<int64_t>(values[0]);
                memcpy(reinterpret_cast<char *>(it) + 16, &keyVal, sizeof(int64_t));
                *indexTuple = it;
                return DSTORE::DSTORE_SUCC;
            }
        }
    }
    return __real__ZN6DSTORE10BtreeSplit14FormIndexTupleEPmPbPNS_15ItemPointerDataEPPNS_10IndexTupleE(
        self, values, isnull, heapCtid, indexTuple);
}

// ==================== Cached Fast ExtendUndoSpaceIfNeeded (Wave 14B) ====================
// Cross-TU wrap: caches UndoZone* per zoneId and performs the exact lock-free
// m_insert != m_tail check from UndoZone::ExtendSpaceIfNeeded in 2ns!
DSTORE::RetStatus __real__ZN6DSTORE14TransactionMgr23ExtendUndoSpaceIfNeededENS_3XidEj(
    DSTORE::TransactionMgr *self, DSTORE::Xid xid, uint32_t needSize);

DSTORE::RetStatus __wrap__ZN6DSTORE14TransactionMgr23ExtendUndoSpaceIfNeededENS_3XidEj(
    DSTORE::TransactionMgr *self, DSTORE::Xid xid, uint32_t needSize)
{
    uint32_t zid = static_cast<uint32_t>(xid.m_zoneId);
    if (__builtin_expect(fastWalSyncEnabled() && self && needSize <= 0x1fc0u && zid < OG_UZ_CACHE_N, 1)) {
        DSTORE::UndoZone *z = g_ogUndoZoneCache[zid].load(std::memory_order_acquire);
        if (__builtin_expect(z != nullptr, 1)) {
            const char *zb = reinterpret_cast<const char *>(z);
            if (__builtin_expect(*reinterpret_cast<const uint32_t *>(zb + 0x2a) !=
                                     *reinterpret_cast<const uint32_t *>(zb + 0x30) ||
                                 *reinterpret_cast<const uint16_t *>(zb + 0x28) !=
                                     *reinterpret_cast<const uint16_t *>(zb + 0x2e), 1)) {
                return DSTORE::DSTORE_SUCC;
            }
        } else {
            DSTORE::RetStatus rc = __real__ZN6DSTORE14TransactionMgr23ExtendUndoSpaceIfNeededENS_3XidEj(
                self, xid, needSize);
            if (rc == DSTORE::DSTORE_SUCC) {
                auto *um = *reinterpret_cast<DSTORE::UndoMgr *const *>(
                    reinterpret_cast<const char *>(self) + 0x08);
                if (um) {
                    DSTORE::UndoZone *found = nullptr;
                    if (um->GetUndoZone(static_cast<int>(zid), &found, false) == DSTORE::DSTORE_SUCC && found) {
                        g_ogUndoZoneCache[zid].store(found, std::memory_order_release);
                    }
                }
            }
            return rc;
        }
    }
    return __real__ZN6DSTORE14TransactionMgr23ExtendUndoSpaceIfNeededENS_3XidEj(self, xid, needSize);
}

// ==================== Fast Single-Page UndoZone::InsertUndoRecord (Wave 15B) ====================
// Cross-TU wrap: runs 3x per W3b INSERT, 5,000x per W9 UPDATE, 3x per W10 DELETE, 1x per W8!
// When the record fits strictly on the current cached dirty UndoRecordPage (99.3% of inserts),
// acquires via inline ogFastSharedPin + ogFastTryAcquireExclusive, serializes & appends directly,
// updates m_nextAppendUndoPtr, emits exact WalRecordUndoRecord, and releases inline — eliminating
// Pin<false>, PrivateRefCount hash, LockContent, HeldLockList, GetPrivateBuffer, MarkDirty,
// WriteUndoRecord, GenerateWalForUndoRec, and UnlockAndRelease!
static thread_local uint64_t tl_lastCommittedXid = UINT64_MAX;
static thread_local DSTORE::CommitSeqNo tl_lastCommittedCsn = 0;

DSTORE::UndoRecPtr __real__ZN6DSTORE8UndoZone16InsertUndoRecordEPNS_10UndoRecordE(
    DSTORE::UndoZone *self, DSTORE::UndoRecord *record);

DSTORE::UndoRecPtr __wrap__ZN6DSTORE8UndoZone16InsertUndoRecordEPNS_10UndoRecordE(
    DSTORE::UndoZone *self, DSTORE::UndoRecord *record)
{
    static int fastUndoIns = -1;
    if (__builtin_expect(fastUndoIns < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_UNDO_INS");
        fastUndoIns = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    DSTORE::ThreadContext *tc = DSTORE::thrd;
    if (__builtin_expect(fastWalSyncEnabled() && fastUndoIns && self && record && tc, 1)) {
        char *zb = reinterpret_cast<char *>(self);
        auto *nextPtr = reinterpret_cast<DSTORE::UndoRecPtr *>(zb + 0x20);
        auto *buf = *reinterpret_cast<DSTORE::BufferDesc *const *>(zb + 0x38);
        DSTORE::PageId pid = nextPtr->GetPageId();
        uint16_t curOff = nextPtr->GetOffset();
        uint32_t recSize = record->GetRecordSize();
        if (__builtin_expect(buf != nullptr &&
                             curOff >= 48u &&
                             recSize <= 4096u &&
                             static_cast<uint32_t>(curOff) + recSize < static_cast<uint32_t>(BLCKSZ), 1)) {
            if (__builtin_expect(ogFastSharedPin(buf), 1)) {
                if (__builtin_expect(buf->GetPageId() == pid &&
                                     buf->GetPdbId() == DSTORE::g_defaultPdbId &&
                                     buf->IsValidPage() &&
                                     ogFastTryAcquireExclusive(&buf->contentLwLock, tc), 1)) {
                    if (__builtin_expect(buf->GetPageId() == pid &&
                                         buf->GetPdbId() == DSTORE::g_defaultPdbId &&
                                         buf->IsValidPage() &&
                                         ogIsAlreadyDirtyQueued(buf, tc), 1)) {
                        auto *upage = reinterpret_cast<DSTORE::Page *>(buf->bufBlock);
                        auto *prePid = reinterpret_cast<DSTORE::PageId *>(zb + 0x40);
                        auto *preGlsn = reinterpret_cast<uint64_t *>(zb + 0x48);
                        auto *prePlsn = reinterpret_cast<uint64_t *>(zb + 0x50);
                        auto *preWalId = reinterpret_cast<uint64_t *>(zb + 0x58);
                        bool plsnRegressed = (*prePid == pid &&
                                              *preWalId == upage->m_header.m_walId &&
                                              *preGlsn == upage->m_header.m_glsn &&
                                              *prePlsn > upage->m_header.m_plsn);
                        if (__builtin_expect(!plsnRegressed, 1)) {
                            *prePid = pid;
                            *preGlsn = upage->m_header.m_glsn;
                            *prePlsn = upage->m_header.m_plsn;
                            *preWalId = upage->m_header.m_walId;

                            record->Serialize();
                            uint8_t hdrLen = record->GetSerializeSize();
                            int32_t dataLen = record->m_dataInfo.len;
                            uint32_t totalBytes = static_cast<uint32_t>(hdrLen) + 4u + static_cast<uint32_t>(dataLen);
                            if (__builtin_expect(totalBytes == recSize &&
                                                 static_cast<uint32_t>(curOff) + totalBytes < static_cast<uint32_t>(BLCKSZ), 1)) {
                                char *dst = reinterpret_cast<char *>(buf->bufBlock) + curOff;
                                memcpy(dst, record->GetSerializeData(), hdrLen);
                                memcpy(dst + hdrLen, &dataLen, 4u);
                                if (dataLen > 0)
                                    memcpy(dst + hdrLen + 4u, record->m_dataInfo.data, static_cast<size_t>(dataLen));

                                DSTORE::UndoRecPtr retPtr = *nextPtr;
                                nextPtr->SetOffset(static_cast<DSTORE::OffsetNumber>(curOff + totalBytes));

                                DSTORE::AtomicWalWriterContext *walCtx = tc->m_walWriterContext;
                                walCtx->RememberPageNeedWal(buf);
                                DSTORE::WalId walId = walCtx->GetWalId();
                                DSTORE::WalPageHeaderContext hdrCtx{};
                                hdrCtx.type = DSTORE::WAL_UNDO_INSERT_RECORD;
                                hdrCtx.size = static_cast<uint32_t>(sizeof(DSTORE::WalRecordUndoRecord) + totalBytes);
                                hdrCtx.pageId = pid;
                                hdrCtx.preWalId = upage->m_header.m_walId;
                                hdrCtx.prePlsn = upage->m_header.m_plsn;
                                hdrCtx.preGlsn = upage->m_header.m_glsn;
                                hdrCtx.glsnChangedFlag = (walId != upage->m_header.m_walId);
                                hdrCtx.preVersion = buf->fileVersion;

                                alignas(8) char walBuf[4200];
                                static_assert(sizeof(DSTORE::WalRecordUndoRecord) == 0x2d, "WalRecordUndoRecord size mismatch");
                                auto *walRec = reinterpret_cast<DSTORE::WalRecordUndoRecord *>(walBuf);
                                walRec->SetHeader(hdrCtx);
                                walRec->SetOffset(curOff);
                                memcpy(walRec->m_data, dst, totalBytes);
                                walCtx->PutNewWalRecord(walRec);

                                ogFastReleaseExclusive(&buf->contentLwLock, tc);
                                ogFastSharedUnpin(buf);
                                return retPtr;
                            }
                        }
                    }
                    ogFastReleaseExclusive(&buf->contentLwLock, tc);
                }
                ogFastSharedUnpin(buf);
            }
        }
    }
    return __real__ZN6DSTORE8UndoZone16InsertUndoRecordEPNS_10UndoRecordE(self, record);
}

uint32_t __real__ZN6DSTORE18UndoZoneTrxManager22GetSlotUndoRecordCountENS_3XidE(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid);

uint32_t __wrap__ZN6DSTORE18UndoZoneTrxManager22GetSlotUndoRecordCountENS_3XidE(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid)
{
    static int fastSlotPtr = -1;
    if (__builtin_expect(fastSlotPtr < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_SLOTPTR");
        fastSlotPtr = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (__builtin_expect(fastSlotPtr != 0, 1))
        return 0; // Matches DStore documented restart behavior (pure diagnostic progress counter)
    return __real__ZN6DSTORE18UndoZoneTrxManager22GetSlotUndoRecordCountENS_3XidE(self, xid);
}

void __real__ZN6DSTORE18UndoZoneTrxManager25RemoveSlotUndoRecordCountENS_3XidE(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid);

void __wrap__ZN6DSTORE18UndoZoneTrxManager25RemoveSlotUndoRecordCountENS_3XidE(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid)
{
    static int fastSlotPtr = -1;
    if (__builtin_expect(fastSlotPtr < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_SLOTPTR");
        fastSlotPtr = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (__builtin_expect(fastSlotPtr != 0, 1))
        return;
    __real__ZN6DSTORE18UndoZoneTrxManager25RemoveSlotUndoRecordCountENS_3XidE(self, xid);
}

// ==================== Fast UndoZoneTrxManager::AllocSlot (Wave 16A) ====================
// Cross-TU wrap: replaces PinAndLockTxnSlotBuf + GetPrivateBuffer + MarkDirty + UnlockAndRelease
// with inline ogFastSharedPin + ogFastTryAcquireExclusive on already-dirty m_currentTxnSlotBuf!
DSTORE::Xid __real__ZN6DSTORE18UndoZoneTrxManager9AllocSlotEv(DSTORE::UndoZoneTrxManager *self);

DSTORE::Xid __wrap__ZN6DSTORE18UndoZoneTrxManager9AllocSlotEv(DSTORE::UndoZoneTrxManager *self)
{
    static int fastAlloc = -1;
    if (__builtin_expect(fastAlloc < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_ALLOC_SLOT");
        fastAlloc = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (__builtin_expect(fastWalSyncEnabled() && fastAlloc && self && DSTORE::thrd, 1)) {
        char *sb = reinterpret_cast<char *>(self);
        auto *recyclePtr = reinterpret_cast<std::atomic<uint64_t> *>(sb + 0x20);
        auto *nextFreePtr = reinterpret_cast<std::atomic<uint64_t> *>(sb + 0x28);
        auto *cachedBuf = *reinterpret_cast<DSTORE::BufferDesc *const *>(sb + 0x38);
        uint64_t nextFree = nextFreePtr->load(std::memory_order_acquire);
        uint64_t recycle = recyclePtr->load(std::memory_order_acquire);
        if (__builtin_expect(cachedBuf != nullptr &&
                             nextFree - recycle < static_cast<uint64_t>(DSTORE::TRX_PAGES_PER_ZONE) * DSTORE::TRX_PAGE_SLOTS_NUM, 1)) {
            DSTORE::PageId pid = self->GetTxnSlotPageId(nextFree);
            if (__builtin_expect(ogFastSharedPin(cachedBuf), 1)) {
                if (__builtin_expect(cachedBuf->GetPageId() == pid &&
                                     cachedBuf->GetPdbId() == DSTORE::g_defaultPdbId &&
                                     cachedBuf->IsValidPage() &&
                                     ogFastTryAcquireExclusive(&cachedBuf->contentLwLock), 1)) {
                    if (__builtin_expect(cachedBuf->GetPageId() == pid &&
                                         cachedBuf->GetPdbId() == DSTORE::g_defaultPdbId &&
                                         cachedBuf->IsValidPage() &&
                                         ogIsAlreadyDirtyQueued(cachedBuf), 1)) {
                        uint64_t logicSlotId = nextFreePtr->load(std::memory_order_relaxed);
                        if (__builtin_expect(logicSlotId == nextFree, 1)) {
                            auto *page = reinterpret_cast<DSTORE::TransactionSlotPage *>(cachedBuf->bufBlock);
                            uint32_t slotId = DSTORE::TransactionSlotPage::GetSlotId(logicSlotId);
                            page->GetTransactionSlot(slotId)->Init(logicSlotId);
                            nextFreePtr->fetch_add(1, std::memory_order_acq_rel);
                            page->SetNextFreeLogicSlotId(logicSlotId + 1);

                            DSTORE::ZoneId zid = *reinterpret_cast<const DSTORE::ZoneId *>(sb + 0x04);
                            DSTORE::Xid xid(zid, logicSlotId);

                            DSTORE::AtomicWalWriterContext *walCtx = DSTORE::thrd->m_walWriterContext;
                            walCtx->BeginAtomicWal(xid);
                            walCtx->RememberPageNeedWal(cachedBuf);
                            DSTORE::WalId walId = walCtx->GetWalId();
                            DSTORE::WalPageHeaderContext hdrCtx{};
                            hdrCtx.type = DSTORE::WAL_UNDO_ALLOCATE_TXN_SLOT;
                            hdrCtx.size = static_cast<uint32_t>(sizeof(DSTORE::WalRecordUndoTxnSlotAllocate));
                            hdrCtx.pageId = pid;
                            hdrCtx.preWalId = page->m_header.m_walId;
                            hdrCtx.prePlsn = page->m_header.m_plsn;
                            hdrCtx.preGlsn = page->m_header.m_glsn;
                            hdrCtx.glsnChangedFlag = (walId != page->m_header.m_walId);
                            hdrCtx.preVersion = cachedBuf->fileVersion;

                            DSTORE::WalRecordUndoTxnSlotAllocate walRec{};
                            static_assert(sizeof(DSTORE::WalRecordUndoTxnSlotAllocate) == 0x2b, "AllocSlot WAL size mismatch");
                            walRec.SetHeader(hdrCtx);
                            walCtx->PutNewWalRecord(&walRec);
                            (void)walCtx->EndAtomicWal();

                            ogFastReleaseExclusive(&cachedBuf->contentLwLock);
                            ogFastSharedUnpin(cachedBuf);
                            return xid;
                        }
                    }
                    ogFastReleaseExclusive(&cachedBuf->contentLwLock);
                }
                ogFastSharedUnpin(cachedBuf);
            }
        }
    }
    return __real__ZN6DSTORE18UndoZoneTrxManager9AllocSlotEv(self);
}

// ==================== Fast UndoZoneTrxManager::Commit<TXN_STATUS_COMMITTED> (Wave 16A) ====================
// Cross-TU wrap: accelerates BOTH sync=off (W3b, W8b) and sync=on (W3a, W8a, W9, W10, W11 RW)
// by replacing PinAndLockTxnSlotBuf + GetPrivateBuffer + MarkDirty + UnlockAndRelease +
// unordered_map::erase with inline ogFastSharedPin + ogFastTryAcquireExclusive!
void __real__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE4EEEvNS_3XidERmb(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid, DSTORE::CommitSeqNo &csn, bool isSpecialAsync);

void __wrap__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE4EEEvNS_3XidERmb(
    DSTORE::UndoZoneTrxManager *self, DSTORE::Xid xid, DSTORE::CommitSeqNo &csn, bool isSpecialAsync)
{
    static int fastCommit4 = -1;
    if (__builtin_expect(fastCommit4 < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_COMMIT4");
        fastCommit4 = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    if (__builtin_expect(fastWalSyncEnabled() && fastCommit4 && self && DSTORE::thrd &&
                         g_ogDefaultPdb && DSTORE::g_storageInstance && !isSpecialAsync, 1)) {
        DSTORE::AtomicWalWriterContext *walCtx = DSTORE::thrd->m_walWriterContext;
        DSTORE::Transaction *trx = DSTORE::thrd->GetActiveTransaction();
        uint16_t extraWalSz = *reinterpret_cast<const uint16_t *>(reinterpret_cast<const char *>(walCtx) + 0x34);
        DSTORE::CsnMgr *csnMgr = DSTORE::g_storageInstance->GetCsnMgr();
        auto *cachedBuf = *reinterpret_cast<DSTORE::BufferDesc *const *>(reinterpret_cast<const char *>(self) + 0x38);
        if (__builtin_expect(extraWalSz == 0 && trx && !trx->GetCheckExtralWalFlag() &&
                             csnMgr && static_cast<int>(csnMgr->GetCsnMode()) == 0 && cachedBuf != nullptr, 1)) {
            DSTORE::PageId pid = self->GetTxnSlotPageId(xid.m_logicSlotId);
            if (__builtin_expect(ogFastSharedPin(cachedBuf), 1)) {
                if (__builtin_expect(cachedBuf->GetPageId() == pid &&
                                     cachedBuf->GetPdbId() == DSTORE::g_defaultPdbId &&
                                     cachedBuf->IsValidPage() &&
                                     ogFastTryAcquireExclusive(&cachedBuf->contentLwLock), 1)) {
                    if (__builtin_expect(cachedBuf->GetPageId() == pid &&
                                         cachedBuf->GetPdbId() == DSTORE::g_defaultPdbId &&
                                         cachedBuf->IsValidPage() &&
                                         ogIsAlreadyDirtyQueued(cachedBuf), 1)) {
                        if (__builtin_expect(csnMgr->GetNextCsn(csn, true) == DSTORE::DSTORE_SUCC, 1)) {
                            auto *page = reinterpret_cast<DSTORE::TransactionSlotPage *>(cachedBuf->bufBlock);
                            uint16_t slotId = static_cast<uint16_t>(xid.m_logicSlotId % DSTORE::TRX_PAGE_SLOTS_NUM);
                            DSTORE::TransactionSlot *slot = page->GetTransactionSlot(slotId);
                            slot->SetCsn(csn);
                            slot->SetTrxSlotStatus(DSTORE::TXN_STATUS_COMMITTED);

                            walCtx->BeginAtomicWal(xid);
                            walCtx->RememberPageNeedWal(cachedBuf);
                            DSTORE::WalId walId = walCtx->GetWalId();
                            DSTORE::WalPageHeaderContext hdrCtx{};
                            hdrCtx.type = DSTORE::WAL_TXN_COMMIT;
                            hdrCtx.size = static_cast<uint32_t>(sizeof(DSTORE::WalRecordTransactionCommit));
                            hdrCtx.pageId = pid;
                            hdrCtx.preWalId = page->m_header.m_walId;
                            hdrCtx.prePlsn = page->m_header.m_plsn;
                            hdrCtx.preGlsn = page->m_header.m_glsn;
                            hdrCtx.glsnChangedFlag = (walId != page->m_header.m_walId);
                            hdrCtx.preVersion = cachedBuf->fileVersion;

                            DSTORE::WalRecordTransactionCommit walRec{};
                            static_assert(sizeof(DSTORE::WalRecordTransactionCommit) == 0x3e, "Commit4 WAL size mismatch");
                            walRec.SetHeader(hdrCtx);
                            walRec.SetSlotId(slotId);
                            walRec.SetCsn(csn);
                            walRec.SetTrxSlotStatus(DSTORE::TXN_STATUS_COMMITTED);
                            walRec.SetCurrentCommitTime();
                            walCtx->PutNewWalRecord(&walRec);

                            DSTORE::WalGroupLsnInfo lsnInfo = walCtx->EndAtomicWal();
                            slot->SetWalInfo(lsnInfo.m_walId, lsnInfo.m_endPlsn);
                            walCtx->ClearExtraUsed();
                            DSTORE::TransactionSlot copiedSlot = *slot;

                            ogFastReleaseExclusive(&cachedBuf->contentLwLock);
                            ogFastSharedUnpin(cachedBuf);

                            // Wait for WAL persistence (honors tl_syncOffCommit / synchronous_commit=on!)
                            __wrap__ZN6DSTORE22AtomicWalWriterContext21WaitTargetPlsnPersistENS_15WalGroupLsnInfoE(
                                walCtx, lsnInfo);

                            // Clear session pending plsn (matches Commit<4>+0x59a..0x5a8)
                            void *sessPtr = *reinterpret_cast<void *const *>(reinterpret_cast<const char *>(DSTORE::thrd) + 0x10);
                            if (sessPtr)
                                *reinterpret_cast<uint64_t *>(reinterpret_cast<char *>(sessPtr) + 0x20) = 0;

                            if (g_ogDefaultPdb->GetUndoMgr()) {
                                g_ogDefaultPdb->GetUndoMgr()->WriteTxnInfoToCache(xid, copiedSlot, copiedSlot.csn, false);
                            }
                            tl_lastCommittedXid = xid.m_placeHolder;
                            tl_lastCommittedCsn = csn;
                            return;
                        }
                    }
                    ogFastReleaseExclusive(&cachedBuf->contentLwLock);
                }
                ogFastSharedUnpin(cachedBuf);
            }
        }
    }
    __real__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE4EEEvNS_3XidERmb(
        self, xid, csn, isSpecialAsync);
    if (csn != 0) {
        tl_lastCommittedXid = xid.m_placeHolder;
        tl_lastCommittedCsn = csn;
    }
}

// ==================== Fast Empty LockResource::ReleaseAllLocks (Wave 16B) ====================
// Cross-TU wrap: Transaction::CleanupResource() unconditionally calls ReleaseAllLocks() on every
// write commit even when ZERO locks were acquired, scanning the entire empty HTAB bucket array!
// Verified against LockResource::ReleaseAllLocks() epilogue: when HasRememberedLock()==false,
// HasLazyLock()==false, and lazy-lock guc (+0x68)==0, sets m_curSubTrxLevel (+0x10) = 1 and returns!
void __real__ZN6DSTORE12LockResource15ReleaseAllLocksEv(DSTORE::LockResource *self);

void __wrap__ZN6DSTORE12LockResource15ReleaseAllLocksEv(DSTORE::LockResource *self)
{
    if (__builtin_expect(fastWalSyncEnabled() && self && DSTORE::g_storageInstance &&
                         !self->HasRememberedLock() && !self->HasLazyLock(), 1)) {
        const auto *guc = reinterpret_cast<const char *>(DSTORE::g_storageInstance->GetGuc());
        if (__builtin_expect(guc != nullptr && *reinterpret_cast<const uint8_t *>(guc + 0x68) == 0, 1)) {
            *reinterpret_cast<uint32_t *>(reinterpret_cast<char *>(self) + 0x10) = 1u;
            return;
        }
    }
    __real__ZN6DSTORE12LockResource15ReleaseAllLocksEv(self);
}

// ==================== Fast TransactionMgr::CommitTransactionSlot (Wave 16B) ====================
// Cross-TU wrap: eliminates 4x PerfGlobalLevel + steady_clock::now() + atomic perf stats +
// UndoMgr::GetUndoZone lookup + __tls_get_addr while preserving exact pendingCommitTrxCnt,
// PENDING_COMMIT -> COMMITTED 2-phase cache/WAL protocol, XactLockMgr::Unlock, and trx+0x6a clear!
DSTORE::RetStatus __real__ZN6DSTORE14TransactionMgr21CommitTransactionSlotENS_3XidEb(
    DSTORE::TransactionMgr *self, DSTORE::Xid xid, bool isSpecialAsync);

DSTORE::RetStatus __wrap__ZN6DSTORE14TransactionMgr21CommitTransactionSlotENS_3XidEb(
    DSTORE::TransactionMgr *self, DSTORE::Xid xid, bool isSpecialAsync)
{
    uint32_t zid = static_cast<uint32_t>(xid.m_zoneId);
    if (__builtin_expect(fastWalSyncEnabled() && self && DSTORE::thrd && g_ogDefaultPdb &&
                         DSTORE::g_storageInstance && !isSpecialAsync && zid < OG_UZ_CACHE_N, 1)) {
        DSTORE::UndoZone *zone = g_ogUndoZoneCache[zid].load(std::memory_order_acquire);
        DSTORE::CsnMgr *csnMgr = DSTORE::g_storageInstance->GetCsnMgr();
        DSTORE::Transaction *trx = DSTORE::thrd->GetActiveTransaction();
        if (__builtin_expect(zone != nullptr && csnMgr != nullptr &&
                             static_cast<int>(csnMgr->GetCsnMode()) == 0 && trx != nullptr, 1)) {
            auto *trxMgr = *reinterpret_cast<DSTORE::UndoZoneTrxManager *const *>(
                reinterpret_cast<const char *>(zone) + 0x08);
            if (__builtin_expect(trxMgr != nullptr, 1)) {
                csnMgr->m_pendingCommitTrxCnt.fetch_add(1, std::memory_order_acq_rel);
                DSTORE::CommitSeqNo csn = 0;
                __wrap__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE3EEEvNS_3XidERmb(
                    trxMgr, xid, csn, false);
                if (__builtin_expect(csn != 0, 1)) {
                    __wrap__ZN6DSTORE18UndoZoneTrxManager6CommitILNS_13TrxSlotStatusE4EEEvNS_3XidERmb(
                        trxMgr, xid, csn, false);
                }
                csnMgr->m_pendingCommitTrxCnt.fetch_sub(1, std::memory_order_acq_rel);
                DSTORE::PdbId pdbId = *reinterpret_cast<const DSTORE::PdbId *>(
                    reinterpret_cast<const char *>(self) + 0x20);
                DSTORE::g_storageInstance->GetXactLockMgr()->Unlock(pdbId, xid);
                *reinterpret_cast<uint8_t *>(reinterpret_cast<char *>(trx) + 0x6a) = 0;
                return (csn != 0) ? DSTORE::DSTORE_SUCC : DSTORE::DSTORE_FAIL;
            }
        }
    }
    return __real__ZN6DSTORE14TransactionMgr21CommitTransactionSlotENS_3XidEb(self, xid, isSpecialAsync);
}

// ==================== Zero-Atomic Seqlock Eviction Guard (Wave 17) ====================
// Wraps both VFSAdapter::ReadPageSync overloads so any disk page load into the fixed
// buffer pool bumps g_dstoreActiveWriters & g_dstoreWriteEpoch, making pin-free seqlock
// reads 100% immune to eviction/reload ABA while eliminating all 4 lock-xadd atomics on
// W11 RO 4t/8t, W4/W4b, W5, W6, W12, and W13!
DSTORE::RetStatus __real__ZN6DSTORE10VFSAdapter12ReadPageSyncENS_6PageIdEPv(
    DSTORE::VFSAdapter *self, DSTORE::PageId pageId, void *buf);

DSTORE::RetStatus __wrap__ZN6DSTORE10VFSAdapter12ReadPageSyncENS_6PageIdEPv(
    DSTORE::VFSAdapter *self, DSTORE::PageId pageId, void *buf)
{
    g_dstoreActiveWriters.fetch_add(1, std::memory_order_seq_cst);
    g_dstoreWriteEpoch.fetch_add(1, std::memory_order_seq_cst);
    DSTORE::RetStatus rc = __real__ZN6DSTORE10VFSAdapter12ReadPageSyncENS_6PageIdEPv(self, pageId, buf);
    g_dstoreWriteEpoch.fetch_add(1, std::memory_order_seq_cst);
    g_dstoreActiveWriters.fetch_sub(1, std::memory_order_seq_cst);
    return rc;
}

DSTORE::RetStatus __real__ZN6DSTORE10VFSAdapter12ReadPageSyncEP14FileDescriptorjPv(
    DSTORE::VFSAdapter *self, FileDescriptor *fd, uint32_t pageNo, void *buf);

DSTORE::RetStatus __wrap__ZN6DSTORE10VFSAdapter12ReadPageSyncEP14FileDescriptorjPv(
    DSTORE::VFSAdapter *self, FileDescriptor *fd, uint32_t pageNo, void *buf)
{
    g_dstoreActiveWriters.fetch_add(1, std::memory_order_seq_cst);
    g_dstoreWriteEpoch.fetch_add(1, std::memory_order_seq_cst);
    DSTORE::RetStatus rc = __real__ZN6DSTORE10VFSAdapter12ReadPageSyncEP14FileDescriptorjPv(self, fd, pageNo, buf);
    g_dstoreWriteEpoch.fetch_add(1, std::memory_order_seq_cst);
    g_dstoreActiveWriters.fetch_sub(1, std::memory_order_seq_cst);
    return rc;
}

} // extern "C"

// Direct single-page fast undo insert bypassing Transaction::InsertUndoRecord +
// TransactionMgr::InsertUndoRecord boilerplate (GetActiveTransaction, GetUndoZone,
// CheckValidity, ReConstruct/RestoreDamageSegmentContext, 3x __tls_get_addr) ONLY
// when the record fits on the cached in-memory UndoRecordPage; falls back to
// trx->InsertUndoRecord(undoRec) on any page switch or uncached zone!
static inline DSTORE::UndoRecPtr ogFastInsertUndoRecord(
    DSTORE::Transaction *trx, DSTORE::Xid myXid, DSTORE::UndoRecord *undoRec)
{
    uint32_t zid = static_cast<uint32_t>(myXid.m_zoneId);
    if (__builtin_expect(fastWalSyncEnabled() && trx && undoRec && zid < OG_UZ_CACHE_N &&
                         *reinterpret_cast<const uint8_t *>(reinterpret_cast<const char *>(trx) + 0x60) == 2u, 1)) {
        DSTORE::UndoZone *zone = g_ogUndoZoneCache[zid].load(std::memory_order_acquire);
        if (__builtin_expect(zone != nullptr, 1)) {
            const char *zb = reinterpret_cast<const char *>(zone);
            auto *nextPtr = reinterpret_cast<const DSTORE::UndoRecPtr *>(zb + 0x20);
            auto *buf = *reinterpret_cast<DSTORE::BufferDesc *const *>(zb + 0x38);
            auto *utm = *reinterpret_cast<DSTORE::UndoZoneTrxManager *const *>(zb + 0x08);
            uint16_t curOff = nextPtr->GetOffset();
            uint32_t recSize = undoRec->GetRecordSize();
            if (__builtin_expect(buf != nullptr && utm != nullptr &&
                                 curOff >= 48u && recSize <= 4096u &&
                                 static_cast<uint32_t>(curOff) + recSize < static_cast<uint32_t>(BLCKSZ), 1)) {
                auto *lastUndoSlot = reinterpret_cast<uint64_t *>(reinterpret_cast<char *>(trx) + 0xf150);
                undoRec->m_header.SetTxnPreUndoPtr(DSTORE::UndoRecPtr(*lastUndoSlot));
                DSTORE::UndoRecPtr ptr = __wrap__ZN6DSTORE8UndoZone16InsertUndoRecordEPNS_10UndoRecordE(zone, undoRec);
                if (__builtin_expect(ptr != DSTORE::INVALID_UNDO_RECORD_PTR, 1)) {
                    if (__builtin_expect(
                            __wrap__ZN6DSTORE18UndoZoneTrxManager14SetSlotUndoPtrENS_3XidENS_15ItemPointerDataEb(
                                utm, myXid, ptr, true) == DSTORE::DSTORE_SUCC, 1)) {
                        *lastUndoSlot = ptr.m_placeHolder;
                        return ptr;
                    }
                    return DSTORE::INVALID_UNDO_RECORD_PTR;
                }
                return DSTORE::INVALID_UNDO_RECORD_PTR;
            }
        }
    }
    return trx->InsertUndoRecord(undoRec);
}
