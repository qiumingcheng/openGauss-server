/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef OG_DSTORE_PX_LOCAL_H
#define OG_DSTORE_PX_LOCAL_H

#include "executor/dstore_px_plan.h"
#include <unistd.h>

namespace DstorePxLocal {
struct Team;

/* Single-reader kernel shared by the leader and parallel background
 * workers. No backend pointers or memory allocations in the parser. */
constexpr uint32_t BLOCK = 64 * 1024;
constexpr unsigned MAX_LOCAL_LANES = 8;
constexpr unsigned MAX_LOCAL_POOL = 28;
enum : uint32_t { WAITING = 0, RUNNING = 1, ABORTED = 2 };

/* One owner per executing backend. Local workers borrow lane descriptors
 * only until join. Keep the owning slots outside query memory so an exit
 * callback never needs a Run pointer or a second copy of an fd. */
struct Sockets {
    bool active;
    int owner;
    int lane[MAX_LOCAL_LANES];

    bool Begin()
    {
        if (active)
            return false;
        owner = -1;
        for (int& fd : lane)
            fd = -1;
        active = true;
        return true;
    }

    static void Close(int& fd)
    {
        if (fd >= 0) {
            const int old = fd;
            fd = -1;
            // A Linux close error does not permit retrying a reused number.
            (void)close(old);
        }
    }

    void CloseAll()
    {
        if (!active)
            return;
        for (int& fd : lane)
            Close(fd);
        Close(owner);
        active = false;
    }
};

Sockets* BeginSockets();
void EndSockets(Sockets*& sockets);

struct TeamInfo {
    uint64_t leaderTid;
    uint32_t workers;
    uint32_t reusedWorkers;
    uint32_t abortedPhase;
    bool pooled;
    uint64_t workerTids[MAX_LOCAL_LANES - 1];
    uint64_t workerRuns[MAX_LOCAL_LANES - 1];
};

bool Drain(int fd, uint8_t* scratch, size_t bytes, uint64_t upperRows, DstorePxGroups& groups,
    bool (*cancelled)(void*), void* arg, uint64_t* scanned,
    bool (*onRow)(uint64_t scannedRows, void* hookArg) = nullptr, void* hookArg = nullptr,
    size_t* usedRecv = nullptr, size_t* usedLarge = nullptr);

/* Atomically elect a unique first aborting thread and publish prior phase. */
bool FailPhaseAtomic(uint32_t* phase, uint32_t* abortedPhase, uint32_t* published);

/* Reusable local worker pool shared by the resident openGauss BGWORKER pool
 * and the standalone Release/ASan C++ test harness. */
struct Pool;
struct PoolTask;

Pool* PoolCreate(uint32_t maxSlots);
void PoolDestroy(Pool* pool);
void PoolShutdown(Pool* pool);
void PoolRegisterWorker(Pool* pool, uint32_t index, uint64_t workerTid);
void PoolUnregisterWorker(Pool* pool, uint32_t index);
bool PoolTaskAborted(const PoolTask* task);
PoolTask* PoolWorkerAcquire(Pool* pool, uint32_t index, uint32_t* laneIndex, uint64_t* completedRuns,
    bool (*stopping)(void*), void* stopArg, uint32_t waitMs);
void PoolWorkerExecute(Pool* pool, uint32_t index, PoolTask* task, uint32_t laneIndex,
    uint8_t* scratch, size_t scratchBytes, bool (*cancelled)(void*), void* cancelArg);
void PoolWorkerAbortSlot(Pool* pool, uint32_t index, PoolTask* task);
bool PoolPrepare(Pool* pool, const DstorePxPlan& plan, const int* fds, uint32_t lanes,
    uint64_t upperRows, uint32_t capacity, uint64_t leaderTid, uint32_t timeoutMs,
    bool (*leaderCancelled)(void*), void* cancelArg, PoolTask** outTask, TeamInfo* outInfo);
bool PoolRun(Pool* pool, PoolTask*& task, uint8_t* leaderScratch, size_t scratchBytes,
    DstorePxGroups& groups, bool (*leaderCancelled)(void*), void* cancelArg,
    uint64_t* outScanned, TeamInfo* outInfo);
void PoolAbort(Pool* pool, PoolTask*& task, TeamInfo* outInfo);
void PoolStats(Pool* pool, uint32_t* online, uint32_t* busy, uint64_t* totalRuns);
using RunningGateFn = bool (*)(PoolTask* task, uint32_t laneIdx, uint64_t scannedRows,
    bool (*cancelled)(void*), void* cancelArg);
void PoolSetRunningGate(Pool* pool, RunningGateFn gate);
bool PoolTaskRecordScanProgress(PoolTask* task, uint32_t laneIdx, uint64_t scannedRows,
    TeamInfo* outInfo, uint64_t* outCounts, uint32_t maxLanes);
} // namespace DstorePxLocal

void DstorePxFormatTids(const DstorePxLocal::TeamInfo& info, char* buffer, size_t bytes);
void DstorePxStartLocalPool(const char* database, const char* user);

/* Prepare after ATTACH, before advertising READY. The caller owns the
 * descriptors. Send START before Run and DETACH only after success.
 * Both Run and Abort join the team and clear the handle. On any error
 * call Abort before closing the descriptors, even between READY and START. */
DstorePxLocal::Team* DstorePxPrepareLocal(const DstorePxPlan& plan, const int* fds, uint32_t lanes,
    uint64_t upperRows, uint32_t capacity, DstorePxLocal::TeamInfo* info = nullptr);
uint64_t DstorePxRunLocal(DstorePxLocal::Team*& team, DstorePxGroups& groups,
    DstorePxLocal::TeamInfo* info = nullptr);
void DstorePxAbortLocal(DstorePxLocal::Team*& team, DstorePxLocal::TeamInfo* info = nullptr);
#endif
