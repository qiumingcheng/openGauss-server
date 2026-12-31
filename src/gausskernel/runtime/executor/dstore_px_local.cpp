/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifdef OG_DSTORE_MULTIWRITE_V3
#include "postgres.h"
#include "access/xact.h"
#include "executor/dstore_px_local.h"
#include "knl/knl_variable.h"
#include "libpq/pqsignal.h"
#include "miscadmin.h"
#ifndef DSTORE_PX_LOCAL_TEST
#include "optimizer/streamplan.h"
#endif
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "threadpool/threadpool.h"
#include "utils/atomic.h"
#include "utils/memutils.h"
#include "../../../../integration/dstore/row_protocol.h"
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <linux/futex.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

extern bool RegisterBackgroundWorker(BgWorkerContext* bwc, int flag);

namespace DstorePxLocal {
namespace {
namespace Row = OgDstore;

/* ATTACH_BATCH is a stream of native same-process-build RowReply records.
 * A batch, header or row can straddle any number of recv calls. */
struct Reader {
    int fd;
    uint8_t* buffer;
    size_t offset;
    size_t end;
    size_t maxRecv;
    bool (*cancelled)(void*);
    void* arg;
    int64_t maxWait;

    static int64_t Millis()
    {
        timespec t;
        return clock_gettime(CLOCK_MONOTONIC, &t) == 0 ? t.tv_sec * INT64_C(1000) + t.tv_nsec / 1000000 : -1;
    }

    bool Refill()
    {
        const int64_t begin = Millis();
        if (begin < 0)
            return false;
        for (;;) {
            if (cancelled(arg))
                return false;
            const ssize_t got = recv(fd, buffer, BLOCK, MSG_DONTWAIT);
            if (got > 0) {
                offset = 0;
                end = static_cast<size_t>(got);
                if (end > maxRecv)
                    maxRecv = end;
                return true;
            }
            if (!got || (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK))
                return false;
            const int64_t now = Millis();
            if (now < begin || now - begin >= maxWait)
                return false;
            pollfd pending = {fd, POLLIN, 0};
            const int timeout = (int)Min(INT64_C(10), maxWait - (now - begin));
            if (poll(&pending, 1, timeout) < 0 && errno != EINTR)
                return false;
        }
    }

    bool Copy(void* output, size_t wanted)
    {
        auto* ptr = static_cast<uint8_t*>(output);
        while (wanted) {
            if (end == offset && !Refill())
                return false;
            const size_t n = Min(wanted, end - offset);
            memcpy(ptr, buffer + offset, n);
            offset += n;
            ptr += n;
            wanted -= n;
        }
        return true;
    }
};

void CondTimedWaitMs(pthread_cond_t* cv, pthread_mutex_t* mu, uint32_t ms)
{
    timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        return;
    ts.tv_sec += ms / 1000;
    ts.tv_nsec += static_cast<long>(ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000L;
    }
    (void)pthread_cond_timedwait(cv, mu, &ts);
}
} // namespace

bool Drain(int fd, uint8_t* scratch, size_t bytes, uint64_t upperRows, DstorePxGroups& groups,
    bool (*cancelled)(void*), void* arg, uint64_t* scanned,
    bool (*onRow)(uint64_t scannedRows, void* hookArg), void* hookArg,
    size_t* usedRecv, size_t* usedLarge)
{
    if (usedRecv)
        *usedRecv = 0;
    if (usedLarge)
        *usedLarge = 0;
    timeval t = {};
    socklen_t len = sizeof(t);
    if (!scanned || !cancelled || !scratch || bytes < BLOCK + Row::MAX_ROW || fd < 0 ||
        getsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &t, &len) || len != sizeof(t) ||
        t.tv_sec < 0 || t.tv_sec > INT32_MAX || t.tv_usec < 0 || t.tv_usec >= 1000000)
        return false;
    const int64_t timeout = t.tv_sec * INT64_C(1000) + (t.tv_usec + 999) / 1000;
    if (timeout < 1)
        return false;
    Reader stream = {fd, scratch, 0, 0, 0, cancelled, arg, timeout};
    uint8_t* largeRow = scratch + BLOCK;
    size_t maxLarge = 0;
    struct HwmGuard {
        size_t* outRecv;
        size_t* outLarge;
        const size_t& recv;
        const size_t& large;
        ~HwmGuard()
        {
            if (outRecv)
                *outRecv = recv;
            if (outLarge)
                *outLarge = large;
        }
    } hwmGuard = {usedRecv, usedLarge, stream.maxRecv, maxLarge};
    uint64_t count = 0;
    for (;;) {
        Row::RowReply header;
        if ((count % 256 == 0 && cancelled(arg)) || !stream.Copy(&header, sizeof(header)) ||
            header.code || header.bytes > Row::MAX_ROW)
            return false;
        if (!header.bytes) {
            /* No next protocol message can arrive before DETACH. */
            if (header.tid != count || stream.offset != stream.end)
                return false;
            *scanned = count;
            return true;
        }
        if (!header.tid || count >= upperRows)
            return false;
        if (header.bytes <= stream.end - stream.offset) {
            if (!groups.Add(stream.buffer + stream.offset, header.bytes))
                return false;
            stream.offset += header.bytes;
        } else {
            if (header.bytes > maxLarge)
                maxLarge = header.bytes;
            if (!stream.Copy(largeRow, header.bytes) || !groups.Add(largeRow, header.bytes))
                return false;
        }
        ++count;
        if (onRow && count == 1 && onRow(count, hookArg))
            return false;
    }
}

bool FailPhaseAtomic(uint32_t* phase, uint32_t* abortedPhase, uint32_t* published)
{
    const uint32_t prior = __atomic_exchange_n(phase, ABORTED, __ATOMIC_ACQ_REL);
    if (prior != ABORTED) {
        __atomic_store_n(abortedPhase, prior, __ATOMIC_RELEASE);
        __atomic_store_n(published, 1, __ATOMIC_RELEASE);
        return true;
    }
    return false;
}

constexpr unsigned MAX_LANES = MAX_LOCAL_LANES;
constexpr unsigned MAX_GROUPS = 65536;
constexpr size_t SCRATCH = DstorePxLocal::BLOCK + OgDstore::MAX_ROW;
constexpr uint32_t DEFAULT_LOCAL_POOL_WORKERS = 14;
constexpr uint32_t MAX_CACHED_TASKS = 8;

struct PoolLane {
    int fd;
    uint32_t slotIndex;
    uint64_t workerTid;
    uint64_t priorRuns;
    uint64_t scanned;
    uint32_t states;
    uint32_t done;
    uint32_t bufCap;
    uint32_t usedRows;
    uint32_t usedCap;
    DstorePxPartial* rows;
    uint32_t* slots;
};

struct alignas(DstorePxPartial) PoolTask {
    PoolTask* nextFree;
    DstorePxPlan plan;
    uint64_t upperRows;
    uint64_t leaderTid;
    uint64_t execId;
    uint64_t generation;
    int leaderFd;
    uint32_t workers;
    uint32_t assignedWorkers;
    uint32_t capacity;
    uint32_t initialCapacity;
    uint32_t ready;
    uint32_t exited;
    uint32_t phase;
    uint32_t abortedPhase;
    uint32_t scanningLanes;
    uint64_t scanProgress[MAX_LANES];
    PoolLane lanes[MAX_LANES - 1];
};

struct PoolSlot {
    bool online;
    bool claimed;
    bool busy;
    uint64_t workerTid;
    uint64_t completedRuns;
    PoolTask* task;
    uint64_t execId;
    uint64_t generation;
    uint32_t laneIndex;
};

struct Pool {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    uint32_t maxSlots;
    bool shuttingDown;
    uint64_t totalRuns;
    uint64_t nextGeneration;
    RunningGateFn runningGate;
    PoolTask* freeTasks;
    uint32_t freeTaskCount;
    PoolSlot slots[MAX_LOCAL_POOL];
};

static void ScrubScratch(uint8_t* scratch, size_t scratchBytes, size_t usedRecv, size_t usedLarge)
{
    if (!scratch || !scratchBytes)
        return;
    if (usedRecv > 0)
        memset(scratch, 0, Min(usedRecv, scratchBytes));
    if (usedLarge > 0 && scratchBytes > BLOCK)
        memset(scratch + BLOCK, 0, Min(usedLarge, scratchBytes - BLOCK));
}

static bool GrowPoolLane(void* ctx, uint32_t oldCap, uint32_t newCap, uint32_t size,
    DstorePxPartial** rowsInOut, uint32_t** slotsInOut)
{
    PoolLane* lane = static_cast<PoolLane*>(ctx);
    if (!lane || newCap <= oldCap)
        return false;
    if (newCap <= lane->bufCap && lane->rows && lane->slots) {
        /* Backing arena is already large enough from a previous run. */
        *rowsInOut = lane->rows;
        *slotsInOut = lane->slots;
        return true;
    }
    DstorePxPartial* newRows = static_cast<DstorePxPartial*>(malloc(sizeof(DstorePxPartial) * newCap));
    if (!newRows)
        return false;
    uint32_t* newSlots = static_cast<uint32_t*>(malloc(sizeof(uint32_t) * newCap * 2));
    if (!newSlots) {
        free(newRows);
        return false;
    }
    if (size > 0 && *rowsInOut)
        memcpy(newRows, *rowsInOut, sizeof(DstorePxPartial) * size);
    free(lane->rows);
    free(lane->slots);
    lane->rows = newRows;
    lane->slots = newSlots;
    lane->bufCap = newCap;
    *rowsInOut = newRows;
    *slotsInOut = newSlots;
    return true;
}

static void PoolTaskDestroy(PoolTask* task)
{
    if (!task)
        return;
    for (uint32_t i = 0; i < MAX_LANES - 1; ++i) {
        free(task->lanes[i].rows);
        free(task->lanes[i].slots);
    }
    free(task);
}

static void PoolTaskRelease(Pool* pool, PoolTask* task)
{
    if (!task)
        return;
    /* Scrub only the actually-used prefix of each lane's rows and slots so no
     * prior execution data survives reuse without re-zeroing unused capacity. */
    for (uint32_t i = 0; i < task->workers; ++i) {
        PoolLane& lane = task->lanes[i];
        if (lane.rows && lane.usedRows > 0) {
            const uint32_t rowsUsed = Min(lane.usedRows, lane.bufCap);
            memset(lane.rows, 0, sizeof(DstorePxPartial) * rowsUsed);
        }
        if (lane.slots && lane.usedCap > 0) {
            const uint32_t slotsUsed = Min(lane.usedCap, lane.bufCap);
            memset(lane.slots, 0, sizeof(uint32_t) * slotsUsed * 2);
        }
        lane.fd = -1;
        lane.slotIndex = 0;
        lane.workerTid = 0;
        lane.priorRuns = 0;
        lane.scanned = 0;
        lane.states = 0;
        lane.done = 0;
        lane.usedRows = 0;
        lane.usedCap = 0;
    }
    if (pool) {
        pthread_mutex_lock(&pool->mu);
        if (!pool->shuttingDown && pool->freeTaskCount < MAX_CACHED_TASKS) {
            task->nextFree = pool->freeTasks;
            pool->freeTasks = task;
            ++pool->freeTaskCount;
            pthread_mutex_unlock(&pool->mu);
            return;
        }
        pthread_mutex_unlock(&pool->mu);
    }
    PoolTaskDestroy(task);
}

uint64_t PoolTaskGeneration(const PoolTask* task)
{
    return task ? task->generation : 0;
}

uint64_t PoolTaskExecId(const PoolTask* task)
{
    return task ? task->execId : 0;
}

static void FillPoolInfo(const PoolTask* task, TeamInfo* out)
{
    if (!out || !task)
        return;
    memset(out, 0, sizeof(*out));
    out->leaderTid = task->leaderTid;
    out->workers = task->workers;
    out->abortedPhase = __atomic_load_n(&task->abortedPhase, __ATOMIC_ACQUIRE);
    out->pooled = true;
    uint32_t reused = 0;
    for (uint32_t i = 0; i < task->workers; ++i) {
        out->workerTids[i] = task->lanes[i].workerTid;
        out->workerRuns[i] = task->lanes[i].priorRuns;
        if (task->lanes[i].priorRuns > 0)
            ++reused;
    }
    out->reusedWorkers = reused;
}

Pool* PoolCreate(uint32_t maxSlots)
{
    if (!maxSlots || maxSlots > MAX_LOCAL_POOL)
        return nullptr;
    Pool* pool = static_cast<Pool*>(calloc(1, sizeof(Pool)));
    if (!pool)
        return nullptr;
    pool->maxSlots = maxSlots;
    pthread_mutex_init(&pool->mu, nullptr);
    pthread_condattr_t attr;
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(&pool->cv, &attr);
    pthread_condattr_destroy(&attr);
    return pool;
}

void PoolDestroy(Pool* pool)
{
    if (!pool)
        return;
    PoolTask* task = pool->freeTasks;
    pool->freeTasks = nullptr;
    pool->freeTaskCount = 0;
    while (task) {
        PoolTask* next = task->nextFree;
        PoolTaskDestroy(task);
        task = next;
    }
    pthread_cond_destroy(&pool->cv);
    pthread_mutex_destroy(&pool->mu);
    free(pool);
}

static void MarkTaskAbortedLocked(PoolTask* task)
{
    if (!task)
        return;
    const uint32_t prior = __atomic_load_n(&task->phase, __ATOMIC_ACQUIRE);
    if (prior != ABORTED) {
        __atomic_store_n(&task->abortedPhase, prior, __ATOMIC_RELEASE);
        __atomic_store_n(&task->phase, ABORTED, __ATOMIC_RELEASE);
    }
}

void PoolSetRunningGate(Pool* pool, RunningGateFn gate)
{
    if (!pool)
        return;
    pthread_mutex_lock(&pool->mu);
    pool->runningGate = gate;
    pthread_mutex_unlock(&pool->mu);
}

bool PoolTaskRecordScanProgress(PoolTask* task, uint32_t laneIdx, uint64_t scannedRows,
    TeamInfo* outInfo, uint64_t* outCounts, uint32_t maxLanes)
{
    if (!task || laneIdx >= task->workers + 1)
        return false;
    __atomic_store_n(&task->scanProgress[laneIdx], scannedRows, __ATOMIC_RELEASE);
    const uint32_t arrived = __atomic_add_fetch(&task->scanningLanes, 1, __ATOMIC_ACQ_REL);
    if (arrived != task->workers + 1)
        return false;
    FillPoolInfo(task, outInfo);
    if (outCounts) {
        const uint32_t total = task->workers + 1;
        for (uint32_t i = 0; i < total && i < maxLanes; ++i)
            outCounts[i] = __atomic_load_n(&task->scanProgress[i], __ATOMIC_ACQUIRE);
    }
    return true;
}

void PoolShutdown(Pool* pool)
{
    if (!pool)
        return;
    pthread_mutex_lock(&pool->mu);
    pool->shuttingDown = true;
    for (uint32_t i = 0; i < pool->maxSlots; ++i) {
        if (pool->slots[i].task)
            MarkTaskAbortedLocked(pool->slots[i].task);
    }
    pthread_cond_broadcast(&pool->cv);
    pthread_mutex_unlock(&pool->mu);
}

void PoolRegisterWorker(Pool* pool, uint32_t index, uint64_t workerTid)
{
    if (!pool || index >= pool->maxSlots)
        return;
    pthread_mutex_lock(&pool->mu);
    PoolSlot& slot = pool->slots[index];
    slot.online = true;
    slot.claimed = false;
    slot.busy = false;
    slot.task = nullptr;
    slot.execId = 0;
    slot.generation = 0;
    slot.laneIndex = 0;
    slot.workerTid = workerTid;
    /* Reuse belongs to this worker incarnation, not to its slot. */
    slot.completedRuns = 0;
    pthread_cond_broadcast(&pool->cv);
    pthread_mutex_unlock(&pool->mu);
}

void PoolUnregisterWorker(Pool* pool, uint32_t index)
{
    if (!pool || index >= pool->maxSlots)
        return;
    pthread_mutex_lock(&pool->mu);
    PoolSlot& slot = pool->slots[index];
    slot.online = false;
    if (slot.task) {
        PoolTask* task = slot.task;
        MarkTaskAbortedLocked(task);
        slot.task = nullptr;
        slot.execId = 0;
        slot.generation = 0;
        slot.laneIndex = 0;
        slot.busy = false;
        slot.claimed = false;
        __atomic_add_fetch(&task->exited, 1, __ATOMIC_RELEASE);
    }
    pthread_cond_broadcast(&pool->cv);
    pthread_mutex_unlock(&pool->mu);
}

bool PoolCancelTask(Pool* pool, uint64_t execId, uint64_t generation)
{
    if (!pool || !execId || !generation)
        return false;
    bool cancelled = false;
    pthread_mutex_lock(&pool->mu);
    for (uint32_t i = 0; i < pool->maxSlots; ++i) {
        PoolSlot& slot = pool->slots[i];
        if (slot.task != nullptr && slot.execId == execId && slot.generation == generation &&
            slot.task->execId == execId && slot.task->generation == generation) {
            if (__atomic_load_n(&slot.task->phase, __ATOMIC_ACQUIRE) != ABORTED) {
                MarkTaskAbortedLocked(slot.task);
                cancelled = true;
            }
            break;
        }
    }
    if (cancelled)
        pthread_cond_broadcast(&pool->cv);
    pthread_mutex_unlock(&pool->mu);
    return cancelled;
}

bool PoolTaskAborted(const PoolTask* task)
{
    return !task || __atomic_load_n(&task->phase, __ATOMIC_ACQUIRE) == ABORTED;
}

PoolTask* PoolWorkerAcquire(Pool* pool, uint32_t index, uint32_t* laneIndex, uint64_t* completedRuns,
    bool (*stopping)(void*), void* stopArg, uint32_t waitMs)
{
    if (!pool || index >= pool->maxSlots)
        return nullptr;
    pthread_mutex_lock(&pool->mu);
    PoolSlot& slot = pool->slots[index];
    while (!slot.task) {
        if (pool->shuttingDown || !slot.online || (stopping && stopping(stopArg))) {
            pthread_mutex_unlock(&pool->mu);
            return nullptr;
        }
        CondTimedWaitMs(&pool->cv, &pool->mu, waitMs ? waitMs : 25);
    }
    PoolTask* task = slot.task;
    if (laneIndex)
        *laneIndex = slot.laneIndex;
    if (completedRuns)
        *completedRuns = slot.completedRuns;
    pthread_mutex_unlock(&pool->mu);
    return task;
}

void PoolWorkerExecute(Pool* pool, uint32_t index, PoolTask* task, uint32_t laneIndex,
    uint8_t* scratch, size_t scratchBytes, bool (*cancelled)(void*), void* cancelArg)
{
    if (!pool || !task || index >= pool->maxSlots || laneIndex >= task->workers)
        return;
    const uint64_t generation = task->generation;
    PoolLane& lane = task->lanes[laneIndex];
    DstorePxGroups local;
    bool ok = local.InitDynamic(task->plan, lane.rows, lane.slots,
        task->initialCapacity, task->capacity, GrowPoolLane, &lane);
    bool runScan = false;

    pthread_mutex_lock(&pool->mu);
    if (!ok) {
        MarkTaskAbortedLocked(task);
        pthread_cond_broadcast(&pool->cv);
    } else {
        if (__atomic_add_fetch(&task->ready, 1, __ATOMIC_RELEASE) == task->workers)
            pthread_cond_broadcast(&pool->cv);
        while (__atomic_load_n(&task->phase, __ATOMIC_ACQUIRE) == WAITING) {
            if (pool->shuttingDown || (cancelled && cancelled(cancelArg))) {
                MarkTaskAbortedLocked(task);
                pthread_cond_broadcast(&pool->cv);
                break;
            }
            CondTimedWaitMs(&pool->cv, &pool->mu, 10);
        }
        runScan = __atomic_load_n(&task->phase, __ATOMIC_ACQUIRE) == RUNNING;
    }
    pthread_mutex_unlock(&pool->mu);

    size_t usedRecv = 0;
    size_t usedLarge = 0;
    if (runScan) {
        uint64_t scanned = 0;
        struct WorkerHookCtx {
            PoolTask* task;
            uint32_t laneIdx;
            RunningGateFn gate;
            bool (*cancelled)(void*);
            void* cancelArg;
        } hookCtx = {task, laneIndex + 1, pool->runningGate, cancelled, cancelArg};
        auto laneCancelled = [](void* raw) -> bool {
            auto* c = static_cast<WorkerHookCtx*>(raw);
            return (c->cancelled && c->cancelled(c->cancelArg)) || PoolTaskAborted(c->task);
        };
        auto onWorkerRow = [](uint64_t rows, void* raw) -> bool {
            auto* c = static_cast<WorkerHookCtx*>(raw);
            return c->gate && c->gate(c->task, c->laneIdx, rows, c->cancelled, c->cancelArg);
        };
        bool (*workerRowFn)(uint64_t, void*) = hookCtx.gate ? +onWorkerRow : nullptr;
        if (Drain(lane.fd, scratch, scratchBytes, task->upperRows, local,
                laneCancelled, &hookCtx, &scanned, workerRowFn, &hookCtx,
                &usedRecv, &usedLarge)) {
            lane.scanned = scanned;
            lane.states = local.Size();
            lane.usedRows = local.Size();
            lane.usedCap = task->plan.groupAttr ? local.Capacity() : 0;
            __atomic_store_n(&lane.done, 1, __ATOMIC_RELEASE);
        } else {
            lane.usedRows = local.Size();
            lane.usedCap = task->plan.groupAttr ? local.Capacity() : 0;
            pthread_mutex_lock(&pool->mu);
            MarkTaskAbortedLocked(task);
            pthread_cond_broadcast(&pool->cv);
            pthread_mutex_unlock(&pool->mu);
        }
    } else if (ok) {
        lane.usedRows = local.Size();
        lane.usedCap = task->plan.groupAttr ? local.Capacity() : 0;
    }

    /* Scrub all per-execution state and used scratch prefixes before returning to idle. */
    memset(&local, 0, sizeof(local));
    ScrubScratch(scratch, scratchBytes, usedRecv, usedLarge);

    pthread_mutex_lock(&pool->mu);
    PoolSlot& slot = pool->slots[index];
    if (slot.task == task && slot.generation == generation) {
        slot.task = nullptr;
        slot.execId = 0;
        slot.generation = 0;
        slot.laneIndex = 0;
        slot.busy = false;
        slot.claimed = false;
        slot.completedRuns++;
        pool->totalRuns++;
        __atomic_add_fetch(&task->exited, 1, __ATOMIC_RELEASE);
        pthread_cond_broadcast(&pool->cv);
    }
    pthread_mutex_unlock(&pool->mu);
}

bool PoolWorkerAbortSlot(Pool* pool, uint32_t index, PoolTask* task, uint64_t generation)
{
    if (!pool || !task || !generation || index >= pool->maxSlots)
        return false;
    bool aborted = false;
    pthread_mutex_lock(&pool->mu);
    PoolSlot& slot = pool->slots[index];
    if (slot.task == task && slot.generation == generation) {
        MarkTaskAbortedLocked(task);
        slot.task = nullptr;
        slot.execId = 0;
        slot.generation = 0;
        slot.laneIndex = 0;
        slot.busy = false;
        slot.claimed = false;
        slot.completedRuns++;
        pool->totalRuns++;
        __atomic_add_fetch(&task->exited, 1, __ATOMIC_RELEASE);
        pthread_cond_broadcast(&pool->cv);
        aborted = true;
    }
    pthread_mutex_unlock(&pool->mu);
    return aborted;
}

void PoolWorkerAbortSlot(Pool* pool, uint32_t index, PoolTask* task)
{
    if (!pool || !task || index >= pool->maxSlots)
        return;
    (void)PoolWorkerAbortSlot(pool, index, task, task->generation);
}

void PoolAbort(Pool* pool, PoolTask*& handle, TeamInfo* outInfo)
{
    PoolTask* task = handle;
    handle = nullptr;
    if (!task)
        return;
    if (pool && task->assignedWorkers) {
        pthread_mutex_lock(&pool->mu);
        MarkTaskAbortedLocked(task);
        pthread_cond_broadcast(&pool->cv);
        while (__atomic_load_n(&task->exited, __ATOMIC_ACQUIRE) < task->assignedWorkers)
            CondTimedWaitMs(&pool->cv, &pool->mu, 10);
        pthread_mutex_unlock(&pool->mu);
    }
    FillPoolInfo(task, outInfo);
    PoolTaskRelease(pool, task);
}

bool PoolPrepareWithExecId(Pool* pool, const DstorePxPlan& plan, const int* fds, uint32_t lanes,
    uint64_t upperRows, uint32_t capacity, uint64_t leaderTid, uint64_t execId, uint32_t timeoutMs,
    bool (*leaderCancelled)(void*), void* cancelArg, PoolTask** outTask, TeamInfo* outInfo)
{
    if (!pool || !fds || !outTask || !lanes || lanes > MAX_LANES || (lanes & (lanes - 1)) ||
        !capacity || capacity > MAX_GROUPS || (capacity & (capacity - 1)) || !DstorePxWithinBounds(plan, upperRows))
        return false;
    *outTask = nullptr;
    const uint32_t workers = lanes - 1;
    uint32_t maxCap = 1;
    while (maxCap < upperRows && maxCap < capacity && plan.groupAttr)
        maxCap *= 2;
    uint32_t initCap = 1;
    if (plan.groupAttr) {
        const uint32_t target = Min(maxCap, DstorePxGroups::INITIAL_DYNAMIC_GROUPS);
        while (initCap < target)
            initCap *= 2;
    }

    PoolTask* task = nullptr;
    pthread_mutex_lock(&pool->mu);
    if (pool->freeTasks) {
        task = pool->freeTasks;
        pool->freeTasks = task->nextFree;
        task->nextFree = nullptr;
        --pool->freeTaskCount;
    }
    pthread_mutex_unlock(&pool->mu);
    if (!task) {
        task = static_cast<PoolTask*>(calloc(1, sizeof(PoolTask)));
        if (!task)
            return false;
    }

    task->plan = plan;
    task->upperRows = upperRows;
    task->leaderTid = leaderTid;
    task->leaderFd = fds[0];
    task->workers = workers;
    task->assignedWorkers = 0;
    task->capacity = maxCap;
    task->initialCapacity = initCap;
    task->ready = 0;
    task->exited = 0;
    task->phase = WAITING;
    task->abortedPhase = WAITING;
    task->scanningLanes = 0;
    memset(task->scanProgress, 0, sizeof(task->scanProgress));
    for (uint32_t i = 0; i < workers; ++i) {
        PoolLane& lane = task->lanes[i];
        lane.fd = fds[i + 1];
        lane.slotIndex = 0;
        lane.workerTid = 0;
        lane.priorRuns = 0;
        lane.scanned = 0;
        lane.states = 0;
        lane.done = 0;
        lane.usedRows = 0;
        lane.usedCap = 0;
        if (lane.bufCap < initCap || !lane.rows || !lane.slots) {
            DstorePxPartial* newRows = static_cast<DstorePxPartial*>(malloc(sizeof(DstorePxPartial) * initCap));
            if (!newRows) {
                PoolTaskRelease(pool, task);
                return false;
            }
            uint32_t* newSlots = static_cast<uint32_t*>(malloc(sizeof(uint32_t) * initCap * 2));
            if (!newSlots) {
                free(newRows);
                PoolTaskRelease(pool, task);
                return false;
            }
            free(lane.rows);
            free(lane.slots);
            lane.rows = newRows;
            lane.slots = newSlots;
            lane.bufCap = initCap;
        }
    }

    const int64_t begin = Reader::Millis();
    const int64_t limit = timeoutMs ? static_cast<int64_t>(timeoutMs) : 5000;
    bool claimed = false;

    pthread_mutex_lock(&pool->mu);
    uint64_t generation = ++pool->nextGeneration;
    if (generation == 0)
        generation = ++pool->nextGeneration;
    task->generation = generation;
    task->execId = execId ? execId : generation;

    if (workers == 0) {
        FillPoolInfo(task, outInfo);
        pthread_mutex_unlock(&pool->mu);
        *outTask = task;
        return true;
    }

    for (;;) {
        if (pool->shuttingDown || (leaderCancelled && leaderCancelled(cancelArg)))
            break;
        uint32_t chosen[MAX_LANES - 1];
        uint32_t found = 0;
        for (uint32_t i = 0; i < pool->maxSlots && found < workers; ++i) {
            const PoolSlot& slot = pool->slots[i];
            if (slot.online && !slot.claimed && !slot.busy)
                chosen[found++] = i;
        }
        if (found == workers) {
            for (uint32_t k = 0; k < workers; ++k) {
                PoolSlot& slot = pool->slots[chosen[k]];
                slot.claimed = true;
                slot.busy = true;
                slot.task = task;
                slot.execId = task->execId;
                slot.generation = generation;
                slot.laneIndex = k;
                task->lanes[k].slotIndex = chosen[k];
                task->lanes[k].workerTid = slot.workerTid;
                task->lanes[k].priorRuns = slot.completedRuns;
            }
            task->assignedWorkers = workers;
            claimed = true;
            pthread_cond_broadcast(&pool->cv);
            break;
        }
        const int64_t now = Reader::Millis();
        if (begin < 0 || now < begin || now - begin >= limit)
            break;
        CondTimedWaitMs(&pool->cv, &pool->mu, 10);
    }

    bool readyOk = false;
    if (claimed) {
        for (;;) {
            if (__atomic_load_n(&task->phase, __ATOMIC_ACQUIRE) == ABORTED || pool->shuttingDown ||
                (leaderCancelled && leaderCancelled(cancelArg)))
                break;
            if (__atomic_load_n(&task->ready, __ATOMIC_ACQUIRE) == workers) {
                readyOk = true;
                break;
            }
            const int64_t now = Reader::Millis();
            if (begin < 0 || now < begin || now - begin >= limit)
                break;
            CondTimedWaitMs(&pool->cv, &pool->mu, 10);
        }
    }
    if (readyOk) {
        /* Copy receipt under pool->mu before unlocking so concurrent worker
         * cancellation cannot race on task->abortedPhase after READY. */
        FillPoolInfo(task, outInfo);
    }
    pthread_mutex_unlock(&pool->mu);

    if (!readyOk) {
        PoolAbort(pool, task, outInfo);
        return false;
    }
    *outTask = task;
    return true;
}

bool PoolPrepare(Pool* pool, const DstorePxPlan& plan, const int* fds, uint32_t lanes,
    uint64_t upperRows, uint32_t capacity, uint64_t leaderTid, uint32_t timeoutMs,
    bool (*leaderCancelled)(void*), void* cancelArg, PoolTask** outTask, TeamInfo* outInfo)
{
    return PoolPrepareWithExecId(pool, plan, fds, lanes, upperRows, capacity, leaderTid, 0,
        timeoutMs, leaderCancelled, cancelArg, outTask, outInfo);
}

enum class LaneMergeResult { Merged, Incomplete, Cancelled, Failed };

/* Both worker types publish lane results with a release store to done.
 * Pool cancellation must return to its owner for cleanup. A per-statement
 * team can raise an interrupt directly inside the leader's PG_TRY. */
template <typename WorkerGroup, typename CheckCancel>
static LaneMergeResult MergeLocalLanes(const WorkerGroup& team, uint64_t& scanned,
    DstorePxGroups& groups, CheckCancel cancelled)
{
    for (uint32_t i = 0; i < team.workers; ++i) {
        const auto& lane = team.lanes[i];
        if (!__atomic_load_n(&lane.done, __ATOMIC_ACQUIRE) || lane.scanned > team.upperRows - scanned ||
            lane.states > team.capacity || (!team.plan.groupAttr && lane.states != 1))
            return LaneMergeResult::Incomplete;
        scanned += lane.scanned;
        for (uint32_t j = 0; j < lane.states; ++j) {
            if (j % 256 == 0 && cancelled())
                return LaneMergeResult::Cancelled;
            if (!groups.Merge(lane.rows[j]))
                return LaneMergeResult::Failed;
        }
    }
    return LaneMergeResult::Merged;
}

bool PoolRun(Pool* pool, PoolTask*& handle, uint8_t* leaderScratch, size_t scratchBytes,
    DstorePxGroups& groups, bool (*leaderCancelled)(void*), void* cancelArg,
    uint64_t* outScanned, TeamInfo* outInfo)
{
    PoolTask* task = handle;
    handle = nullptr;
    if (!pool || !task || !leaderScratch || !outScanned) {
        PoolAbort(pool, task, outInfo);
        return false;
    }
    if (task->workers > 0) {
        pthread_mutex_lock(&pool->mu);
        uint32_t expected = WAITING;
        bool started = (__atomic_load_n(&task->ready, __ATOMIC_ACQUIRE) == task->workers) &&
            __atomic_compare_exchange_n(&task->phase, &expected, RUNNING, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE);
        if (started)
            pthread_cond_broadcast(&pool->cv);
        pthread_mutex_unlock(&pool->mu);
        if (!started) {
            PoolAbort(pool, task, outInfo);
            return false;
        }
    } else {
        uint32_t expected = WAITING;
        if (!__atomic_compare_exchange_n(&task->phase, &expected, RUNNING, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE)) {
            PoolAbort(pool, task, outInfo);
            return false;
        }
    }

    struct LeaderCancelCtx {
        PoolTask* task;
        RunningGateFn gate;
        bool (*fn)(void*);
        void* arg;
    };
    LeaderCancelCtx cancelCtx = {task, pool->runningGate, leaderCancelled, cancelArg};
    auto checkCancel = [](void* raw) -> bool {
        auto* c = static_cast<LeaderCancelCtx*>(raw);
        return (c->fn && c->fn(c->arg)) || __atomic_load_n(&c->task->phase, __ATOMIC_ACQUIRE) == ABORTED;
    };
    auto onLeaderRow = [](uint64_t rows, void* raw) -> bool {
        auto* c = static_cast<LeaderCancelCtx*>(raw);
        if (!c->gate)
            return false;
        auto cb = [](void* p) -> bool {
            auto* lc = static_cast<LeaderCancelCtx*>(p);
            return (lc->fn && lc->fn(lc->arg)) || __atomic_load_n(&lc->task->phase, __ATOMIC_ACQUIRE) == ABORTED;
        };
        return c->gate(c->task, 0, rows, cb, c);
    };

    uint64_t scanned = 0;
    size_t usedRecv = 0;
    size_t usedLarge = 0;
    bool (*leaderRowFn)(uint64_t, void*) = cancelCtx.gate ? +onLeaderRow : nullptr;
    bool leaderOk = Drain(task->leaderFd, leaderScratch, scratchBytes, task->upperRows,
        groups, checkCancel, &cancelCtx, &scanned, leaderRowFn, &cancelCtx,
        &usedRecv, &usedLarge);
    ScrubScratch(leaderScratch, scratchBytes, usedRecv, usedLarge);

    if (task->workers > 0) {
        pthread_mutex_lock(&pool->mu);
        if (!leaderOk) {
            MarkTaskAbortedLocked(task);
            pthread_cond_broadcast(&pool->cv);
        }
        while (__atomic_load_n(&task->exited, __ATOMIC_ACQUIRE) < task->assignedWorkers) {
            if (leaderCancelled && leaderCancelled(cancelArg)) {
                MarkTaskAbortedLocked(task);
                pthread_cond_broadcast(&pool->cv);
            }
            CondTimedWaitMs(&pool->cv, &pool->mu, 10);
        }
        pthread_mutex_unlock(&pool->mu);
    } else if (!leaderOk) {
        task->abortedPhase = RUNNING;
        __atomic_store_n(&task->phase, ABORTED, __ATOMIC_RELEASE);
    }

    const auto cancelled = [leaderCancelled, cancelArg]() { return leaderCancelled && leaderCancelled(cancelArg); };
    const bool ok = leaderOk && __atomic_load_n(&task->phase, __ATOMIC_ACQUIRE) != ABORTED &&
        !cancelled() && MergeLocalLanes(*task, scanned, groups, cancelled) == LaneMergeResult::Merged;
    if (!ok && __atomic_load_n(&task->phase, __ATOMIC_ACQUIRE) != ABORTED) {
        task->abortedPhase = RUNNING;
        __atomic_store_n(&task->phase, ABORTED, __ATOMIC_RELEASE);
    }
    FillPoolInfo(task, outInfo);
    PoolTaskRelease(pool, task);
    if (ok)
        *outScanned = scanned;
    return ok;
}

void PoolStats(Pool* pool, uint32_t* online, uint32_t* busy, uint64_t* totalRuns)
{
    uint32_t on = 0;
    uint32_t bs = 0;
    uint64_t runs = 0;
    if (pool) {
        pthread_mutex_lock(&pool->mu);
        for (uint32_t i = 0; i < pool->maxSlots; ++i) {
            if (pool->slots[i].online)
                ++on;
            if (pool->slots[i].busy || pool->slots[i].claimed)
                ++bs;
        }
        runs = pool->totalRuns;
        pthread_mutex_unlock(&pool->mu);
    }
    if (online)
        *online = on;
    if (busy)
        *busy = bs;
    if (totalRuns)
        *totalRuns = runs;
}

struct Lane {
    int fd;
    uint64_t scanned;
    uint64_t workerTid;
    uint32_t states;
    DstorePxPartial* rows;
    uint32_t* slots;
    uint32_t done;
};

/* The leader owns its scratch, the saved parent context and the caller's
 * DstorePxGroups. Workers have disjoint output arenas and private scratch. */
struct Team {
    bool pooled;
    PoolTask* poolTask;
    TeamInfo info;
    DstorePxPlan plan;
    uint64_t upperRows;
    void* previous;
    uint8_t* leaderScratch;
    int leaderFd;
    uint32_t workers;
    uint32_t capacity;
    uint32_t claimed;
    uint32_t ready;
    uint32_t phase;
    uint32_t abortedPhase;
    uint32_t abortedPublished;
    Lane lanes[MAX_LANES - 1];
};
} // namespace DstorePxLocal

void DstorePxFormatTids(const DstorePxLocal::TeamInfo& info, char* buffer, size_t bytes)
{
    if (!buffer || !bytes)
        return;
    if (!info.workers) {
        (void)snprintf(buffer, bytes, "none");
        return;
    }
    size_t pos = 0;
    buffer[0] = '\0';
    for (uint32_t i = 0; i < info.workers && pos + 1 < bytes; ++i) {
        int written = snprintf(buffer + pos, bytes - pos, "%s%lu",
            i ? "," : "", (unsigned long)info.workerTids[i]);
        if (written <= 0)
            break;
        pos += static_cast<size_t>(written) < (bytes - pos) ? static_cast<size_t>(written) : (bytes - pos - 1);
    }
}

#ifndef DSTORE_PX_LOCAL_TEST
namespace {
using namespace DstorePxLocal;

static Pool* localPool = nullptr;
static THR_LOCAL Team* activeLocalTeam = nullptr;
static THR_LOCAL Sockets localSockets = {};
static THR_LOCAL uint8_t* cachedLeaderScratch = nullptr;
static char runningGatePath[MAXPGPATH];
static char runningEnteredPath[MAXPGPATH];

static uint8_t* AcquireLeaderScratch()
{
    if (!cachedLeaderScratch) {
        MemoryContext cxt = t_thrd.top_mem_cxt ? t_thrd.top_mem_cxt : TopMemoryContext;
        cachedLeaderScratch = static_cast<uint8_t*>(MemoryContextAllocZero(cxt, SCRATCH));
    }
    return cachedLeaderScratch;
}

static bool LocalRunningGate(PoolTask* task, uint32_t laneIdx, uint64_t scannedRows,
    bool (*cancelled)(void*), void* cancelArg)
{
    if (runningGatePath[0] == '\0' || access(runningGatePath, F_OK) != 0)
        return false;
    TeamInfo snap = {};
    uint64_t counts[MAX_LOCAL_LANES] = {};
    if (PoolTaskRecordScanProgress(task, laneIdx, scannedRows, &snap, counts, MAX_LOCAL_LANES) &&
        runningEnteredPath[0] != '\0') {
        char tmpPath[MAXPGPATH + 8];
        (void)snprintf(tmpPath, sizeof(tmpPath), "%s.tmp", runningEnteredPath);
        char body[512];
        int pos = snprintf(body, sizeof(body), "lanes=%u leader=%lu:%lu workers=",
            snap.workers + 1, (unsigned long)snap.leaderTid, (unsigned long)counts[0]);
        for (uint32_t i = 0; i < snap.workers && pos > 0 && static_cast<size_t>(pos) < sizeof(body) - 1; ++i) {
            pos += snprintf(body + pos, sizeof(body) - static_cast<size_t>(pos), "%s%lu:%lu",
                i ? "," : "", (unsigned long)snap.workerTids[i], (unsigned long)counts[i + 1]);
        }
        if (pos > 0 && static_cast<size_t>(pos) < sizeof(body) - 1)
            body[pos++] = '\n';
        int fd = open(tmpPath, O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0600);
        if (fd >= 0) {
            if (pos > 0)
                (void)write(fd, body, static_cast<size_t>(pos));
            (void)close(fd);
            (void)rename(tmpPath, runningEnteredPath);
        }
    }
    for (;;) {
        if ((cancelled && cancelled(cancelArg)) || PoolTaskAborted(task))
            return true;
        if (access(runningGatePath, F_OK) != 0)
            return false;
        usleep(5000);
    }
}

static int DecimalPoolSetting(const char* name, int fallback)
{
    const char* value = getenv(name);
    if (value == nullptr)
        return fallback;
    if (*value == '\0' || strlen(value) > 4 || strspn(value, "0123456789") != strlen(value))
        return -1;
    return static_cast<int>(strtol(value, nullptr, 10));
}

static bool LocalPoolStopping(void*)
{
    return g_instance.status != NoShutdown || g_instance.demotion != NoDemote ||
           pmState != PM_RUN || t_thrd.int_cxt.ProcDiePending;
}

static bool PoolWorkerCancelled(void* context)
{
    if (LocalPoolStopping(nullptr) || t_thrd.int_cxt.QueryCancelPending)
        return true;
    return PoolTaskAborted(static_cast<PoolTask*>(context));
}

static bool LeaderCancelledNoThrow(void*)
{
    return t_thrd.int_cxt.QueryCancelPending || t_thrd.int_cxt.ProcDiePending ||
           g_instance.status != NoShutdown || g_instance.demotion != NoDemote;
}

static void StopLocalPoolWorker(int code, Datum arg)
{
    int index = DatumGetInt32(arg);
    if (localPool)
        PoolUnregisterWorker(localPool, static_cast<uint32_t>(index));
}

static void LocalBackendExit(int code, Datum arg)
{
    if (activeLocalTeam) {
        // Query scratch belongs to the dying transaction and may already
        // have been released during session cleanup. Workers never use it.
        activeLocalTeam->leaderScratch = nullptr;
        DstorePxAbortLocal(activeLocalTeam);
    }
    localSockets.CloseAll();
}

static void LocalSessionExit(XactEvent event, void* arg)
{
    // sess_exit invokes ShutdownPostgres/AbortOutOfAnyTransaction, but a
    // recycled thread need not run its process or shared-memory exit hooks.
    if (event == XACT_EVENT_ABORT && t_thrd.proc_cxt.sess_exit_inprogress)
        LocalBackendExit(0, 0);
}

static void LocalWorkersJoined(const BgWorkerContext* context)
{
    // proc_exit joins non-resident children BEFORE shmem_exit. The native
    // launcher frees bgshared immediately after this callback.
    if (activeLocalTeam == context->bgshared)
        activeLocalTeam = nullptr;
}

static void PoolWorkerMain(const BgWorkerContext* context)
{
    MemoryContext idle = CurrentMemoryContext;
    MemoryContext taskCtx = AllocSetContextCreate(idle, "DStore PX local task",
        ALLOCSET_DEFAULT_MINSIZE, ALLOCSET_DEFAULT_INITSIZE, ALLOCSET_DEFAULT_MAXSIZE);
    /* Allocate the worker scratch buffer once at thread startup and scrub only
     * the used prefix per execution instead of palloc0(SCRATCH) every SQL. */
    uint8_t* scratch = static_cast<uint8_t*>(MemoryContextAllocZero(idle, SCRATCH));
    int index = *static_cast<int*>(context->bgshared);
    on_shmem_exit(StopLocalPoolWorker, Int32GetDatum(index));
    pgstat_report_appname("DStore PX local worker");
    PoolRegisterWorker(localPool, static_cast<uint32_t>(index),
        static_cast<uint64_t>(t_thrd.proc_cxt.MyProcPid));
    ereport(DEBUG1, (errmsg("DStore PX local pool worker %d ready tid=%lu",
        index, (unsigned long)t_thrd.proc_cxt.MyProcPid)));
    for (;;) {
        u_sess->debug_query_id = 0;
        __atomic_signal_fence(__ATOMIC_SEQ_CST);
        t_thrd.int_cxt.QueryCancelPending = false;
        pgstat_report_queryid(0);
        pgstat_report_activity(STATE_IDLE, NULL);
        uint32_t laneIndex = 0;
        uint64_t completedRuns = 0;
        PoolTask* task = PoolWorkerAcquire(localPool, static_cast<uint32_t>(index),
            &laneIndex, &completedRuns, LocalPoolStopping, nullptr, 50);
        if (task == nullptr)
            break;
        const uint64_t generation = PoolTaskGeneration(task);
        u_sess->debug_query_id = generate_unique_id64(&gt_queryId);
        pgstat_report_queryid(u_sess->debug_query_id);
        pgstat_report_activity(STATE_RUNNING, "DStore PX local lane");
        PG_TRY();
        {
            MemoryContextSwitchTo(taskCtx);
            PoolWorkerExecute(localPool, static_cast<uint32_t>(index), task, laneIndex,
                scratch, SCRATCH, PoolWorkerCancelled, task);
        }
        PG_CATCH();
        {
            HOLD_INTERRUPTS();
            u_sess->debug_query_id = 0;
            __atomic_signal_fence(__ATOMIC_SEQ_CST);
            t_thrd.int_cxt.QueryCancelPending = false;
            memset(scratch, 0, SCRATCH);
            MemoryContextSwitchTo(idle);
            EmitErrorReport();
            (void)PoolWorkerAbortSlot(localPool, static_cast<uint32_t>(index), task, generation);
            FlushErrorState();
            gs_signal_setmask(&t_thrd.libpq_cxt.UnBlockSig, NULL);
            (void)gs_signal_unblock_sigusr2();
            RESUME_INTERRUPTS();
        }
        PG_END_TRY();
        /* Always clear both query identity and task-scoped cancel latch on both
         * normal and error exits so a delayed signal from a previous execution
         * cannot match or poison subsequent tasks on this worker. */
        u_sess->debug_query_id = 0;
        __atomic_signal_fence(__ATOMIC_SEQ_CST);
        t_thrd.int_cxt.QueryCancelPending = false;
        pgstat_report_queryid(0);
        MemoryContextSwitchTo(idle);
        MemoryContextResetAndDeleteChildren(taskCtx);
    }
    pfree(scratch);
    PoolUnregisterWorker(localPool, static_cast<uint32_t>(index));
}

/* BGWORKER ignores SIGUSR1. Sleep on the shared word itself and periodically
 * recheck interrupts even if a worker exits before reaching WorkerMain. */
void WaitForChange(uint32_t* word, uint32_t expected)
{
    const timespec interval = {0, BGWORKER_LOOP_SLEEP_TIME * 1000L};
    if (syscall(SYS_futex, word, FUTEX_WAIT_PRIVATE, expected, &interval, nullptr, 0) < 0 &&
        errno != EAGAIN && errno != EINTR && errno != ETIMEDOUT)
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore PX worker wait failed: %m")));
}

void Wake(uint32_t* word)
{
    (void)syscall(SYS_futex, word, FUTEX_WAKE_PRIVATE, MAX_LANES, nullptr, nullptr, 0);
}

void FailTeam(Team* team)
{
    (void)FailPhaseAtomic(&team->phase, &team->abortedPhase, &team->abortedPublished);
    Wake(&team->phase);
    Wake(&team->ready);
}

bool Cancelled(void* context)
{
    CHECK_FOR_INTERRUPTS();
    Team* team = static_cast<Team*>(context);
    return __atomic_load_n(&team->phase, __ATOMIC_ACQUIRE) == ABORTED;
}

uint64_t ProcessLane(int fd, uint8_t* scratch, DstorePxGroups& groups, Team* team)
{
    uint64_t scanned = 0;
    size_t usedRecv = 0;
    size_t usedLarge = 0;
    bool ok = Drain(fd, scratch, SCRATCH, team->upperRows, groups, Cancelled, team, &scanned,
        nullptr, nullptr, &usedRecv, &usedLarge);
    ScrubScratch(scratch, SCRATCH, usedRecv, usedLarge);
    if (!ok)
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("DStore PX scan or local aggregation failed")));
    return scanned;
}

void WorkerMain(const BgWorkerContext* context)
{
    Team* team = static_cast<Team*>(context->bgshared);
    PG_TRY();
    {
        const uint32_t index = __atomic_fetch_add(&team->claimed, 1, __ATOMIC_RELAXED);
        if (index >= team->workers)
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore PX worker assignment overflow")));
        Lane& lane = team->lanes[index];
        lane.workerTid = static_cast<uint64_t>(t_thrd.proc_cxt.MyProcPid);
        DstorePxGroups local;
        if (!local.Init(team->plan, lane.rows, lane.slots, team->capacity))
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore PX worker group allocation failed")));
        uint8_t* scratch = static_cast<uint8_t*>(palloc0(SCRATCH));
        if (__atomic_add_fetch(&team->ready, 1, __ATOMIC_RELEASE) == team->workers)
            Wake(&team->ready);
        while (__atomic_load_n(&team->phase, __ATOMIC_ACQUIRE) == WAITING) {
            CHECK_FOR_INTERRUPTS();
            WaitForChange(&team->phase, WAITING);
        }
        if (!Cancelled(team)) {
            lane.scanned = ProcessLane(lane.fd, scratch, local, team);
            lane.states = local.Size();
            __atomic_store_n(&lane.done, 1, __ATOMIC_RELEASE);
        }
        pfree(scratch);
    }
    PG_CATCH();
    {
        FailTeam(team);
        PG_RE_THROW();
    }
    PG_END_TRY();
}

void WaitReady(Team* team)
{
    /* Registration does not guarantee successful transaction startup.
     * Use the native worker startup limit, including failures before main. */
    const int64_t limit = BGWORKER_STATUS_DURLIMIT * BGWORKER_LOOP_SLEEP_TIME / 1000;
    const int64_t begin = Reader::Millis();
    for (;;) {
        if (Cancelled(team))
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore PX local worker initialization failed")));
        const uint32_t ready = __atomic_load_n(&team->ready, __ATOMIC_ACQUIRE);
        if (ready == team->workers)
            return;
        const int64_t now = Reader::Millis();
        if (begin < 0 || now < begin || now - begin >= limit)
            ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_RESOURCES),
                errmsg("DStore PX local worker startup timed out (%u/%u ready)", ready, team->workers)));
        WaitForChange(&team->ready, ready);
    }
}

Team* CreateTeam(const DstorePxPlan& plan, const int* fds, uint32_t workers, uint64_t upperRows, uint32_t capacity)
{
    /* A lane cannot produce more groups than there are rows in the
     * entire grant. Keep a power-of-two bound, including for zero rows. */
    uint32_t cap = 1;
    while (cap < upperRows && cap < capacity && plan.groupAttr)
        cap *= 2;
    const size_t stride = cap * (sizeof(DstorePxPartial) + 2 * sizeof(uint32_t));
    static_assert(sizeof(Team) % alignof(DstorePxPartial) == 0, "aligned lane arena");
    static_assert((sizeof(DstorePxPartial) + 2 * sizeof(uint32_t)) % alignof(DstorePxPartial) == 0, "lane stride");
    Team* team = static_cast<Team*>(MemoryContextAllocZero(INSTANCE_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE),
        sizeof(Team) + workers * stride));
    team->plan = plan;
    team->upperRows = upperRows;
    team->leaderFd = fds[0];
    team->workers = workers;
    team->capacity = cap;
    team->info.leaderTid = static_cast<uint64_t>(t_thrd.proc_cxt.MyProcPid);
    team->info.workers = workers;
    uint8_t* start = reinterpret_cast<uint8_t*>(team + 1);
    for (unsigned i = 0; i < workers; ++i) {
        Lane& lane = team->lanes[i];
        lane.fd = fds[i + 1];
        lane.rows = reinterpret_cast<DstorePxPartial*>(start + i * stride);
        lane.slots = reinterpret_cast<uint32_t*>(lane.rows + cap);
    }
    return team;
}

uint64_t Combine(Team* team, uint64_t scanned, DstorePxGroups& groups)
{
    const LaneMergeResult result = MergeLocalLanes(*team, scanned, groups, []() {
        CHECK_FOR_INTERRUPTS();
        return false;
    });
    if (result == LaneMergeResult::Incomplete)
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("DStore PX incomplete local lane")));
    if (result != LaneMergeResult::Merged)
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("DStore PX local group merge failed")));
    return scanned;
}

/* Non-individual workers are joined by the native framework, which also
 * frees bgshared and the worker context. A failure before the first worker
 * was registered leaves both allocations with the launcher. */
void ReleaseTeam(Team*& handle)
{
    Team* team = handle;
    handle = nullptr;
    if (activeLocalTeam == team)
        activeLocalTeam = nullptr;
    if (team->leaderScratch && team->leaderScratch != cachedLeaderScratch)
        pfree(team->leaderScratch);
    if (team->pooled) {
        if (team->poolTask)
            PoolAbort(localPool, team->poolTask, &team->info);
        pfree(team);
        return;
    }
    if (!team->workers) {
        pfree(team);
        return;
    }
    void* previous = team->previous;
    if (slist_is_empty(&t_thrd.bgworker_cxt.bgwlist)) {
        if (t_thrd.bgworker_cxt.bgwcontext)
            pfree(t_thrd.bgworker_cxt.bgwcontext);
        pfree(team);
    } else {
        BgworkerListSyncQuit();
    }
    t_thrd.bgworker_cxt.bgwcontext = previous;
}
} // namespace

DstorePxLocal::Sockets* DstorePxLocal::BeginSockets()
{
    // Install before the first socket(), including partial ACQUIRE/ATTACH.
    static THR_LOCAL bool registered = false;
    if (!registered) {
        on_shmem_exit(LocalBackendExit, 0);
        registered = true;
    }
    if (IS_THREAD_POOL_WORKER)
        RegisterXactCallback(LocalSessionExit, nullptr);
    if (!localSockets.Begin()) {
        if (IS_THREAD_POOL_WORKER)
            UnregisterXactCallback(LocalSessionExit, nullptr);
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX local sockets already in use")));
    }
    return &localSockets;
}

void DstorePxLocal::EndSockets(Sockets*& sockets)
{
    if (!sockets)
        return;
    Assert(sockets == &localSockets && !activeLocalTeam);
    sockets->CloseAll();
    sockets = nullptr;
    if (IS_THREAD_POOL_WORKER)
        UnregisterXactCallback(LocalSessionExit, nullptr);
}

void DstorePxStartLocalPool(const char* database, const char* user)
{
    static bool started = false;
    if (started || !database || !user || *database == '\0' || *user == '\0')
        return;
    int workers = DecimalPoolSetting("OG_DSTORE_PX_LOCAL_WORKERS", static_cast<int>(DEFAULT_LOCAL_POOL_WORKERS));
    if (workers == 0) {
        started = true;
        return;
    }
    if (workers < static_cast<int>(MAX_LANES - 1) || workers > static_cast<int>(MAX_LOCAL_POOL)) {
        ereport(FATAL, (errmsg("invalid OG_DSTORE_PX_LOCAL_WORKERS=%d (expected 0 or %u..%u)",
            workers, MAX_LANES - 1, MAX_LOCAL_POOL)));
    }
    localPool = PoolCreate(static_cast<uint32_t>(workers));
    if (!localPool)
        ereport(FATAL, (errmsg("could not allocate DStore PX local worker pool")));
    const char* testGates = getenv("OG_DSTORE_PX_TEST_GATES");
    if (testGates != nullptr && strcmp(testGates, "1") == 0 && t_thrd.proc_cxt.DataDir != nullptr) {
        (void)snprintf(runningGatePath, sizeof(runningGatePath), "%s/.dstore_px_running_gate",
            t_thrd.proc_cxt.DataDir);
        (void)snprintf(runningEnteredPath, sizeof(runningEnteredPath), "%s/.dstore_px_running_entered",
            t_thrd.proc_cxt.DataDir);
        PoolSetRunningGate(localPool, LocalRunningGate);
    }
    for (int i = 0; i < workers; ++i) {
        MemoryContext old = MemoryContextSwitchTo(INSTANCE_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE));
        BgWorkerContext* context = static_cast<BgWorkerContext*>(palloc0(sizeof(BgWorkerContext)));
        context->databaseName = pstrdup(database);
        context->userName = pstrdup(user);
        context->flag = BGWORKER_FLAG_INDIVIDUAL_THREAD;
        context->main_entry = PoolWorkerMain;
        context->bgshared = palloc(sizeof(int));
        *static_cast<int*>(context->bgshared) = i;
        MemoryContextSwitchTo(old);
        if (!RegisterBackgroundWorker(context, BGWORKER_FLAG_INDIVIDUAL_THREAD)) {
            pfree(context->databaseName);
            pfree(context->userName);
            pfree(context->bgshared);
            pfree(context);
            ereport(FATAL, (errmsg("could not register DStore PX local worker %d", i)));
        }
    }
    ereport(LOG, (errmsg("DStore PX local worker pool started workers=%d", workers)));
    started = true;
}

static void EmitLocalAbortNotice(const TeamInfo& snapshot)
{
    char tidBuf[256];
    DstorePxFormatTids(snapshot, tidBuf, sizeof(tidBuf));
    ereport(DEBUG1, (errmsg("DStore PX local abort lanes=%u workers=%u pooled=%d phase=%u leader_tid=%lu worker_tids=%s",
        snapshot.workers + 1, snapshot.workers, snapshot.pooled ? 1 : 0, snapshot.abortedPhase,
        (unsigned long)snapshot.leaderTid, tidBuf)));
}

void DstorePxAbortLocal(DstorePxLocal::Team*& team, DstorePxLocal::TeamInfo* info)
{
    if (!team)
        return;
    TeamInfo snapshot = team->info;
    if (team->pooled) {
        if (team->poolTask) {
            PoolAbort(localPool, team->poolTask, &snapshot);
            team->info = snapshot;
        }
        ReleaseTeam(team);
    } else {
        FailTeam(team);
        while (!__atomic_load_n(&team->abortedPublished, __ATOMIC_ACQUIRE))
            usleep(100);
        snapshot.abortedPhase = __atomic_load_n(&team->abortedPhase, __ATOMIC_ACQUIRE);
        ReleaseTeam(team);
    }
    if (info)
        *info = snapshot;
    if (!t_thrd.proc_cxt.proc_exit_inprogress && !t_thrd.proc_cxt.sess_exit_inprogress)
        EmitLocalAbortNotice(snapshot);
}

DstorePxLocal::Team* DstorePxPrepareLocal(const DstorePxPlan& plan, const int* fds, uint32_t lanes,
    uint64_t upperRows, uint32_t capacity, DstorePxLocal::TeamInfo* info)
{
    using namespace DstorePxLocal;
    if (!fds || !lanes || lanes > MAX_LANES || (lanes & (lanes - 1)) ||
        !capacity || capacity > MAX_GROUPS || (capacity & (capacity - 1)) || !DstorePxWithinBounds(plan, upperRows))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("DStore PX invalid local assignment")));
    for (unsigned i = 0; i < lanes; ++i) {
        if (fds[i] < 0)
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("DStore PX invalid local lane")));
        for (unsigned j = 0; j < i; ++j) {
            if (fds[i] == fds[j])
                ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("DStore PX duplicate lane")));
        }
    }

    if (localPool != nullptr) {
        if (lanes > 1 && (!t_thrd.proc || !u_sess->utils_cxt.ActiveSnapshot ||
            !u_sess->proc_cxt.MyProcPort || !u_sess->proc_cxt.MyProcPort->user_name))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("DStore PX cannot initialize the local worker group")));
        Team* team = static_cast<Team*>(MemoryContextAllocZero(
            INSTANCE_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE), sizeof(Team)));
        team->pooled = true;
        team->workers = lanes - 1;
        team->info.leaderTid = static_cast<uint64_t>(t_thrd.proc_cxt.MyProcPid);
        team->info.workers = lanes - 1;
        team->info.pooled = true;
        activeLocalTeam = team;
        PG_TRY();
        {
            CHECK_FOR_INTERRUPTS();
            team->leaderScratch = AcquireLeaderScratch();
            const uint32_t timeoutMs = BGWORKER_STATUS_DURLIMIT * BGWORKER_LOOP_SLEEP_TIME / 1000;
            const uint64_t execId = u_sess ? static_cast<uint64_t>(u_sess->debug_query_id) : 0;
            if (!PoolPrepareWithExecId(localPool, plan, fds, lanes, upperRows, capacity,
                    static_cast<uint64_t>(t_thrd.proc_cxt.MyProcPid), execId, timeoutMs,
                    LeaderCancelledNoThrow, nullptr, &team->poolTask, &team->info)) {
                CHECK_FOR_INTERRUPTS();
                ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_RESOURCES),
                    errmsg("DStore PX local worker pool preparation failed or timed out")));
            }
            if (info)
                *info = team->info;
            char tidBuf[256];
            DstorePxFormatTids(team->info, tidBuf, sizeof(tidBuf));
            ereport(DEBUG1, (errmsg("DStore PX local ready lanes=%u background workers=%u pooled=1 reused=%u leader_tid=%lu worker_tids=%s",
                lanes, team->workers, team->info.reusedWorkers, (unsigned long)team->info.leaderTid, tidBuf)));
        }
        PG_CATCH();
        {
            DstorePxAbortLocal(team);
            PG_RE_THROW();
        }
        PG_END_TRY();
        return team;
    }

    /* Fallback when resident local pool is disabled: per-statement BGWORKERs.
     * The remote receiver is itself an individual BGWORKER. Preserve its
     * context around this child group and never adopt another group's list. */
    BgWorkerContext* previous = static_cast<BgWorkerContext*>(t_thrd.bgworker_cxt.bgwcontext);
    if (lanes > 1 && (!slist_is_empty(&t_thrd.bgworker_cxt.bgwlist) ||
        (previous && !(previous->flag & BGWORKER_FLAG_INDIVIDUAL_THREAD)) ||
        (t_thrd.proc->lockGroupLeader && t_thrd.proc->lockGroupLeader != t_thrd.proc) ||
        !u_sess->utils_cxt.ActiveSnapshot || !u_sess->proc_cxt.MyProcPort || !u_sess->proc_cxt.MyProcPort->user_name))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX cannot initialize the local worker group")));

    Team* team = CreateTeam(plan, fds, lanes - 1, upperRows, capacity);
    team->previous = previous;
    activeLocalTeam = team;
    if (team->workers)
        t_thrd.bgworker_cxt.bgwcontext = nullptr;
    PG_TRY();
    {
        CHECK_FOR_INTERRUPTS();
        team->leaderScratch = AcquireLeaderScratch();
        if (team->workers) {
            /* The native launcher restores the Stream transaction context
             * and joins the leader's lock group before entering WorkerMain. */
            if (LaunchBackgroundWorkers(team->workers, team, WorkerMain, LocalWorkersJoined) != (int)team->workers)
                ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_RESOURCES),
                    errmsg("DStore PX could not launch every assigned local worker")));
            WaitReady(team);
            for (uint32_t i = 0; i < team->workers; ++i)
                team->info.workerTids[i] = team->lanes[i].workerTid;
        }
        if (info)
            *info = team->info;
        char tidBuf[256];
        DstorePxFormatTids(team->info, tidBuf, sizeof(tidBuf));
        ereport(DEBUG1, (errmsg("DStore PX local ready lanes=%u background workers=%u pooled=0 reused=0 leader_tid=%lu worker_tids=%s",
            lanes, team->workers, (unsigned long)team->info.leaderTid, tidBuf)));
    }
    PG_CATCH();
    {
        DstorePxAbortLocal(team);
        PG_RE_THROW();
    }
    PG_END_TRY();
    return team;
}

uint64_t DstorePxRunLocal(DstorePxLocal::Team*& team, DstorePxGroups& groups, DstorePxLocal::TeamInfo* info)
{
    using namespace DstorePxLocal;
    uint64_t scanned = 0;
    if (!team)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("DStore PX local team is not ready")));

    if (team->pooled) {
        TeamInfo runInfo = team->info;
        bool ok = false;
        PG_TRY();
        {
            CHECK_FOR_INTERRUPTS();
            ok = PoolRun(localPool, team->poolTask, team->leaderScratch, SCRATCH, groups,
                LeaderCancelledNoThrow, nullptr, &scanned, &runInfo);
            team->info = runInfo;
            if (info)
                *info = runInfo;
            ReleaseTeam(team);
            if (!ok) {
                EmitLocalAbortNotice(runInfo);
                CHECK_FOR_INTERRUPTS();
                ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("DStore PX local worker failed")));
            }
            char tidBuf[256];
            DstorePxFormatTids(runInfo, tidBuf, sizeof(tidBuf));
            ereport(DEBUG1, (errmsg("DStore PX local lanes=%u background workers=%u rows=%lu pooled=1 reused=%u leader_tid=%lu worker_tids=%s",
                runInfo.workers + 1, runInfo.workers, scanned, runInfo.reusedWorkers,
                (unsigned long)runInfo.leaderTid, tidBuf)));
        }
        PG_CATCH();
        {
            DstorePxAbortLocal(team);
            PG_RE_THROW();
        }
        PG_END_TRY();
        return scanned;
    }

    PG_TRY();
    {
        CHECK_FOR_INTERRUPTS();
        uint32_t expected = WAITING;
        if (__atomic_load_n(&team->ready, __ATOMIC_ACQUIRE) != team->workers ||
            !__atomic_compare_exchange_n(&team->phase, &expected, RUNNING, false, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("DStore PX local team is not ready")));
        if (team->workers)
            Wake(&team->phase);
        scanned = ProcessLane(team->leaderFd, team->leaderScratch, groups, team);
        if (team->workers) {
            int actual = team->workers;
            BgworkerListWaitFinish(&actual);
            if (actual != (int)team->workers || Cancelled(team))
                ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION), errmsg("DStore PX local worker failed")));
            scanned = Combine(team, scanned, groups);
        }
        if (info)
            *info = team->info;
        char tidBuf[256];
        DstorePxFormatTids(team->info, tidBuf, sizeof(tidBuf));
        ereport(DEBUG1, (errmsg("DStore PX local lanes=%u background workers=%u rows=%lu pooled=0 reused=0 leader_tid=%lu worker_tids=%s",
            team->workers + 1, team->workers, scanned, (unsigned long)team->info.leaderTid, tidBuf)));
    }
    PG_CATCH();
    {
        DstorePxAbortLocal(team);
        PG_RE_THROW();
    }
    PG_END_TRY();
    ReleaseTeam(team);
    return scanned;
}
#endif
#endif
