/* SPDX-License-Identifier: MulanPSL-2.0
 * Socket-pair stress for the production lane reader, group kernel, and
 * reusable local SMP worker pool (thread reuse, startup-abort cleanup,
 * mid-scan cancel cleanup, and multi-team concurrency). */
#include "postgres.h"
#include "executor/dstore_px_exec.h"
#include "executor/dstore_px_local.h"
#include "../../integration/dstore/row_protocol.h"

namespace DstorePxLocal {
bool PoolPrepareWithExecId(Pool* pool, const DstorePxPlan& plan, const int* fds, uint32_t lanes,
    uint64_t upperRows, uint32_t capacity, uint64_t leaderTid, uint64_t execId, uint32_t timeoutMs,
    bool (*leaderCancelled)(void*), void* cancelArg, PoolTask** outTask, TeamInfo* outInfo);
uint64_t PoolTaskGeneration(const PoolTask* task);
uint64_t PoolTaskExecId(const PoolTask* task);
bool PoolWorkerAbortSlot(Pool* pool, uint32_t index, PoolTask* task, uint64_t generation);
bool PoolCancelTask(Pool* pool, uint64_t execId, uint64_t generation);
} // namespace DstorePxLocal
#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {
namespace Row = OgDstore;
namespace Local = DstorePxLocal;
using Op = DstorePxOp;
constexpr int GROUPS = 128;
constexpr size_t BYTES = Local::BLOCK + Row::MAX_ROW;
using Data = std::vector<uint8_t>;
std::atomic<int> checks(0);
void Check(bool ok, int line)
{
    ++checks;
    if (!ok) {
        fprintf(stderr, "DStore PX local lane test failed at line %d\n", line);
        abort();
    }
}
#define CHECK(x) Check((x), __LINE__)

DstorePxPlan Plan()
{
    DstorePxPlan p = {};
    p.dbNode = 1;
    p.relNode = 2;
    p.countStar = 1;
    p.colCount = 3;
    p.groupAttr = 1;
    p.sumAttr = 2;
    p.cols[0] = {2, 0};
    p.cols[1] = {2, 0};
    p.cols[2] = {4, 0};
    p.opCount = 1;
    p.ops[0] = {Op::Column, 3};
    return p;
}

void Push(Data& dst, const void* p, size_t n)
{
    auto* src = static_cast<const uint8_t*>(p);
    dst.insert(dst.end(), src, src + n);
}

void Record(Data& dst, int number, int offset = 0)
{
    uint8_t tuple[33] = {};
    memcpy(tuple + 8, &Row::ROW_MAGIC, 4);
    tuple[18] = 3;
    tuple[22] = 24;
    int32_t key = (number + offset) % 107;
    int32_t amount = number - 2111 + offset;
    memcpy(tuple + 24, &key, 4);
    memcpy(tuple + 28, &amount, 4);
    tuple[32] = number % 3 != 0;
    Row::RowReply header = {static_cast<uint64_t>(number) + 1, sizeof(tuple), 0};
    Push(dst, &header, sizeof(header));
    Push(dst, tuple, sizeof(tuple));
}

void End(Data& dst, uint64_t count)
{
    Row::RowReply header = {count, 0, 0};
    Push(dst, &header, sizeof(header));
}

bool Cancelled(void* p)
{
    return p && static_cast<std::atomic<bool>*>(p)->load();
}

int OpenSocket(int& slot)
{
    int pair[2];
    CHECK(slot == -1);
    CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0);
    slot = pair[0];
    return pair[1];
}

void CheckClosed(int peer)
{
    char byte;
    CHECK(recv(peer, &byte, 1, MSG_DONTWAIT) == 0);
    CHECK(close(peer) == 0);
}

void CheckLive(int fd, int peer)
{
    char byte;
    CHECK(send(fd, "x", 1, MSG_NOSIGNAL) == 1);
    CHECK(recv(peer, &byte, 1, MSG_DONTWAIT) == 1 && byte == 'x');
}

void SocketLifecycle()
{
    Local::Sockets sockets = {};
    sockets.CloseAll();
    // Partial ATTACH, before or after ACQUIRE. A remote executor has no owner.
    for (bool qc : {true, false}) {
        for (unsigned n = 0; n <= Local::MAX_LOCAL_LANES; ++n) {
            CHECK(sockets.Begin());
            int owner = qc ? OpenSocket(sockets.owner) : -1;
            int peers[Local::MAX_LOCAL_LANES];
            for (unsigned i = 0; i < n; ++i)
                peers[i] = OpenSocket(sockets.lane[i]);
            CHECK(!sockets.Begin());
            sockets.CloseAll();
            CHECK(!sockets.active && sockets.owner == -1);
            for (int fd : sockets.lane)
                CHECK(fd == -1);
            for (unsigned i = 0; i < n; ++i)
                CheckClosed(peers[i]);
            if (qc)
                CheckClosed(owner);
        }
    }

    // Detach for local handoff. Reuse the old reader number for an
    // unrelated connection *before* cleanup of the replacement reader.
    CHECK(sockets.Begin());
    int owner = OpenSocket(sockets.owner);
    int other = -1;
    int peer = OpenSocket(other);
    int before = OpenSocket(sockets.lane[0]);
    int reused = sockets.lane[0];
    Local::Sockets::Close(sockets.lane[0]);
    CHECK(dup2(other, reused) == reused);
    CheckClosed(before);
    CheckLive(sockets.owner, owner);
    int after = OpenSocket(sockets.lane[0]);
    CheckLive(sockets.lane[0], after);
    int last = sockets.lane[0];
    sockets.CloseAll();
    CHECK(dup2(other, last) == last);
    sockets.CloseAll();
    CheckClosed(after);
    CheckClosed(owner);
    CheckLive(reused, peer);
    CheckLive(last, peer);
    CHECK(close(reused) == 0 && close(last) == 0 && close(other) == 0);
    CheckClosed(peer);
    printf("PASS DStore PX local sockets: partial QC/remote attach, handoff, fd reuse, repeated cleanup\n");
}

struct Lane {
    int fds[2];
    std::atomic<bool> stop{false};
    DstorePxPartial rows[GROUPS];
    uint32_t slots[GROUPS * 2];
    DstorePxGroups groups;
    uint64_t scanned = UINT64_MAX;
    bool ok = false;

    Lane()
    {
        CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
        timeval t = {3, 0};
        CHECK(!setsockopt(fds[0], SOL_SOCKET, SO_RCVTIMEO, &t, sizeof(t)));
    }
    ~Lane()
    {
        close(fds[0]);
        close(fds[1]);
    }
    void Read(const DstorePxPlan& p, uint64_t upper)
    {
        Data buffer(BYTES);
        CHECK(groups.Init(p, rows, slots, GROUPS));
        ok = Local::Drain(fds[0], buffer.data(), buffer.size(), upper, groups, Cancelled, &stop, &scanned);
    }
    void Write(const Data& payload)
    {
        size_t offset = 0;
        while (offset < payload.size()) {
            const size_t chunk = offset < 256 ? 1 : 12271;
            ssize_t n = send(fds[1], payload.data() + offset, std::min(chunk, payload.size() - offset), MSG_NOSIGNAL);
            if (n <= 0)
                abort();
            offset += n;
        }
        shutdown(fds[1], SHUT_WR);
    }
};

void Stress(unsigned dop, unsigned total)
{
    const DstorePxPlan p = Plan();
    Lane lanes[8];
    std::thread readers[8], writers[8];
    for (unsigned i = 0; i < dop; ++i) {
        readers[i] = std::thread([&, i] { lanes[i].Read(p, total); });
        writers[i] = std::thread([&, i] {
            Data payload;
            uint64_t n = 0;
            for (unsigned j = i; j < total; j += dop, ++n)
                Record(payload, j);
            End(payload, n);
            lanes[i].Write(payload);
        });
    }
    DstorePxGroups gathered;
    DstorePxPartial output[GROUPS];
    uint32_t slots[2 * GROUPS];
    CHECK(gathered.Init(p, output, slots, GROUPS));
    uint64_t scanned = 0;
    for (unsigned i = 0; i < dop; ++i) {
        readers[i].join();
        writers[i].join();
        CHECK(lanes[i].ok);
        scanned += lanes[i].scanned;
        for (unsigned j = 0; j < lanes[i].groups.Size(); ++j)
            CHECK(gathered.Merge(lanes[i].rows[j]));
    }
    CHECK(scanned == total);
    int64_t counts[107] = {}, sums[107] = {};
    for (unsigned i = 0; i < total; ++i) {
        if (i % 3 != 0) {
            counts[i % 107]++;
            sums[i % 107] += (int64_t)i - 2111;
        }
    }
    unsigned expected = 0;
    for (int64_t n : counts)
        expected += n != 0;
    CHECK(expected == gathered.Size());
    for (unsigned i = 0; i < gathered.Size(); ++i) {
        const auto& r = output[i];
        CHECK(r.key >= 0 && r.key < 107 && !r.keyNull && r.hasSum);
        CHECK(counts[r.key] == r.count && sums[r.key] == r.sum);
        counts[r.key] = 0;
    }
}

void Faults()
{
    const DstorePxPlan p = Plan();
    Data payload;
    Record(payload, 1);
    End(payload, 1);
    auto reject = [&](const Data& body, uint64_t upper) {
        Lane lane;
        lane.Write(body);
        lane.Read(p, upper);
        CHECK(!lane.ok && lane.scanned == UINT64_MAX);
    };
    for (size_t n = 0; n < payload.size(); ++n)
        reject(Data(payload.begin(), payload.begin() + n), 1);
    reject(payload, 0);
    for (int position : {0, 8, 12, 24, 49}) {
        payload[position] ^= position ? 0x7f : 2;
        reject(payload, 1);
        payload[position] ^= position ? 0x7f : 2;
    }
    Lane blocked;
    std::thread reader([&] { blocked.Read(p, 1); });
    usleep(20000);
    blocked.stop = true;
    reader.join();
    CHECK(!blocked.ok && blocked.scanned == UINT64_MAX);
}

/* Exercise the cursor used by DstorePxNext and ExecReScanAgg on output
 * produced by PoolRun. The generation here is a sentinel, not a live DSS G. */
void Replay(DstorePxPartial* output, uint32_t count)
{
    DstorePxAggState state = {};
    CHECK(!state.Rewind() && !state.NextPartial());
    state.rows = output;
    state.count = count;
    state.evaluated = true;
    const uint64_t generation = (UINT64_C(1) << 33) + 7;
    state.generation = generation;
    const uint32_t stop = count / 2;
    for (uint32_t i = 0; i < stop; ++i)
        CHECK(state.NextPartial() == output + i);
    Bitmapset changed = {};
    state.agg.ss.ps.chgParam = &changed;
    CHECK(!state.Rewind() && state.next == stop);
    state.agg.ss.ps.chgParam = nullptr;
    for (uint32_t i = stop; i < count; ++i)
        CHECK(state.NextPartial() == output + i);
    CHECK(!state.NextPartial() && !state.NextPartial() && state.next == count);
    CHECK(state.Rewind() && state.next == 0);
    if (count > 1) {
        CHECK(state.NextPartial() == output);
        CHECK(state.Rewind());
    }
    for (uint32_t i = 0; i < count; ++i)
        CHECK(state.NextPartial() == output + i);
    CHECK(!state.NextPartial() && state.generation == generation && state.rows == output && state.evaluated);
}

struct PoolHarness {
    Local::Pool* pool;
    std::atomic<bool> stop{false};
    std::atomic<bool> workerCancel[Local::MAX_LOCAL_POOL];
    std::vector<std::thread> threads;

    explicit PoolHarness(uint32_t workers) : pool(Local::PoolCreate(workers))
    {
        CHECK(pool != nullptr);
        for (uint32_t i = 0; i < Local::MAX_LOCAL_POOL; ++i)
            workerCancel[i].store(false);
        threads.reserve(workers);
        for (uint32_t i = 0; i < workers; ++i) {
            threads.emplace_back([this, i] {
                const uint64_t tid = UINT64_C(0x700000) + i;
                Local::PoolRegisterWorker(pool, i, tid);
                Data scratch(BYTES, 0);
                for (;;) {
                    workerCancel[i].store(false);
                    uint32_t laneIdx = 0;
                    uint64_t runs = 0;
                    Local::PoolTask* task = Local::PoolWorkerAcquire(
                        pool, i, &laneIdx, &runs, Cancelled, &stop, 20);
                    if (!task)
                        break;
                    struct WorkerCancelCtx {
                        Local::PoolTask* task;
                        std::atomic<bool>* cancel;
                    } wctx = {task, &workerCancel[i]};
                    auto taskCancelled = [](void* raw) -> bool {
                        auto* c = static_cast<WorkerCancelCtx*>(raw);
                        return c->cancel->load() || Local::PoolTaskAborted(c->task);
                    };
                    Local::PoolWorkerExecute(pool, i, task, laneIdx,
                        scratch.data(), scratch.size(), taskCancelled, &wctx);
                    workerCancel[i].store(false);
                }
                Local::PoolUnregisterWorker(pool, i);
            });
        }
        uint32_t online = 0, busy = 0;
        uint64_t runs = 0;
        for (int tries = 0; tries < 200; ++tries) {
            Local::PoolStats(pool, &online, &busy, &runs);
            if (online == workers)
                break;
            usleep(5000);
        }
        CHECK(online == workers && busy == 0 && runs == 0);
    }

    ~PoolHarness()
    {
        stop.store(true);
        Local::PoolShutdown(pool);
        for (auto& th : threads)
            th.join();
        uint32_t online = 99, busy = 99;
        Local::PoolStats(pool, &online, &busy, nullptr);
        CHECK(online == 0 && busy == 0);
        Local::PoolDestroy(pool);
    }

    Local::TeamInfo RunExact(uint32_t dop, unsigned total, int offset, bool skew = false)
    {
        DstorePxPlan p = Plan();
        if (skew)
            p.opCount = 0; // Unfiltered 1:1 row identities, including empty lanes.
        Lane lanes[8];
        int fds[8];
        for (uint32_t i = 0; i < dop; ++i)
            fds[i] = lanes[i].fds[0];
        Local::PoolTask* task = nullptr;
        Local::TeamInfo prepInfo = {};
        CHECK(Local::PoolPrepare(pool, p, fds, dop, total, GROUPS, 9999, 3000, nullptr, nullptr, &task, &prepInfo));
        CHECK(task != nullptr && prepInfo.pooled && prepInfo.workers == dop - 1);

        std::thread writers[8];
        for (uint32_t i = 0; i < dop; ++i) {
            writers[i] = std::thread([&, i] {
                Data payload;
                uint64_t n = 0;
                // The final lane gets every row after the first dop-1.
                // Any extra stride applied by a reader would lose identities.
                const unsigned end = skew && i + 1 < dop ? std::min(total, i + 1) : total;
                for (unsigned j = i; j < end; j += skew ? 1 : dop, ++n)
                    Record(payload, j, offset);
                End(payload, n);
                lanes[i].Write(payload);
            });
        }
        Data leaderScratch(BYTES, 0);
        DstorePxPartial output[GROUPS];
        uint32_t slots[2 * GROUPS];
        DstorePxGroups gathered;
        CHECK(gathered.Init(p, output, slots, GROUPS));
        uint64_t scanned = 0;
        Local::TeamInfo runInfo = {};
        CHECK(Local::PoolRun(pool, task, leaderScratch.data(), leaderScratch.size(),
            gathered, nullptr, nullptr, &scanned, &runInfo));
        CHECK(task == nullptr && scanned == total);
        for (uint32_t i = 0; i < dop; ++i)
            writers[i].join();

        int64_t counts[107] = {}, sums[107] = {};
        for (unsigned i = 0; i < total; ++i) {
            if (skew || i % 3 != 0) {
                counts[(i + offset) % 107]++;
                sums[(i + offset) % 107] += (int64_t)i - 2111 + offset;
            }
        }
        unsigned expected = 0;
        for (int64_t n : counts)
            expected += n != 0;
        CHECK(expected == gathered.Size());
        for (unsigned i = 0; i < gathered.Size(); ++i) {
            const auto& r = output[i];
            CHECK(r.key >= 0 && r.key < 107 && !r.keyNull && r.hasSum);
            CHECK(counts[r.key] == r.count && sums[r.key] == r.sum);
            counts[r.key] = 0;
        }
        if (skew)
            Replay(output, gathered.Size());
        return runInfo;
    }
};

/* Abort in the worker's error path before READY, then lose its replacement
 * before READY. Neither failure may consume data, strand the claim, or credit
 * the next worker with any previous worker's runs on the same slot. */
void WorkerReplacement()
{
    Local::Pool* pool = Local::PoolCreate(1);
    CHECK(pool);
    const auto plan = Plan();
    Lane lanes[2];
    int fds[2] = {lanes[0].fds[0], lanes[1].fds[0]};
    for (int i = 0; i < 2; ++i) {
        Data payload;
        Record(payload, i + 1);
        End(payload, 1);
        lanes[i].Write(payload);
    }

    for (int step = 0; step < 3; ++step) {
        uint64_t tid = 0;
        std::thread worker([&] {
            tid = static_cast<uint64_t>(syscall(SYS_gettid));
            Local::PoolRegisterWorker(pool, 0, tid);
            uint32_t index = UINT32_MAX;
            uint64_t prior = UINT64_MAX;
            auto* job = Local::PoolWorkerAcquire(pool, 0, &index, &prior, nullptr, nullptr, 10);
            CHECK(job && index == 0);
            if (prior != 0)
                fprintf(stderr, "new worker at step %d inherited %llu runs\n", step, (unsigned long long)prior);
            CHECK(prior == 0);
            if (step == 0) {
                Local::PoolWorkerAbortSlot(pool, 0, job);
            } else if (step == 2) {
                Data scratch(BYTES);
                Local::PoolWorkerExecute(pool, 0, job, index, scratch.data(), scratch.size(), nullptr, nullptr);
            }
            Local::PoolUnregisterWorker(pool, 0);
        });

        Local::PoolTask* task = nullptr;
        Local::TeamInfo info = {};
        bool ready = Local::PoolPrepare(pool, plan, fds, 2, 2, GROUPS, 9999, 3000, nullptr, nullptr, &task, &info);
        CHECK(ready == (step == 2));
        if (ready) {
            Data scratch(BYTES);
            DstorePxPartial output[GROUPS];
            uint32_t slots[GROUPS * 2];
            DstorePxGroups groups;
            CHECK(groups.Init(plan, output, slots, GROUPS));
            uint64_t scanned = 0;
            CHECK(Local::PoolRun(pool, task, scratch.data(), scratch.size(), groups, nullptr, nullptr, &scanned, &info));
            CHECK(scanned == 2 && groups.Size() == 2);
        } else {
            CHECK(info.abortedPhase == Local::WAITING);
        }
        worker.join();
        CHECK(!task && info.workers == 1 && info.workerTids[0] == tid && !info.reusedWorkers);
        uint32_t online, busy;
        Local::PoolStats(pool, &online, &busy, nullptr);
        CHECK(!online && !busy);
    }
    Local::PoolDestroy(pool);
    printf("PASS DStore PX worker replacement: error before READY, unregister, fresh registration, no stale runs\n");
}

void PoolLifecycle()
{
    PoolHarness harness(14);

    // 1. First dop=4 run claims slots 0..2 fresh; second run with different data
    //    reuses the exact same 3 worker thread IDs with zero stale state.
    Local::TeamInfo first = harness.RunExact(4, 3001, 0);
    CHECK(first.pooled && first.workers == 3 && first.reusedWorkers == 0);
    Local::TeamInfo second = harness.RunExact(4, 1507, 37);
    CHECK(second.pooled && second.workers == 3 && second.reusedWorkers == 3);
    for (uint32_t i = 0; i < 3; ++i)
        CHECK(second.workerTids[i] == first.workerTids[i] && second.workerRuns[i] == 1);

    char formatted[128];
    DstorePxFormatTids(second, formatted, sizeof(formatted));
    CHECK(strstr(formatted, ",") != nullptr);

    // 2. Startup-abort (between Prepare/WAITING and Run/START):
    //    Abort without sending any rows, verify phase=WAITING, 0 busy slots,
    //    and immediate clean reuse of the exact same worker thread IDs.
    {
        const DstorePxPlan p = Plan();
        Local::Sockets sockets = {};
        CHECK(sockets.Begin());
        int peers[4];
        for (unsigned i = 0; i < 4; ++i)
            peers[i] = OpenSocket(sockets.lane[i]);
        Local::PoolTask* task = nullptr;
        Local::TeamInfo prepInfo = {};
        CHECK(Local::PoolPrepare(harness.pool, p, sockets.lane, 4, 100, GROUPS, 9999, 3000, nullptr, nullptr, &task, &prepInfo));
        CHECK(task != nullptr && prepInfo.reusedWorkers == 3);
        uint32_t online = 0, busy = 0;
        Local::PoolStats(harness.pool, &online, &busy, nullptr);
        CHECK(online == 14 && busy == 3);

        Local::TeamInfo abortInfo = {};
        Local::PoolAbort(harness.pool, task, &abortInfo);
        CHECK(task == nullptr && abortInfo.abortedPhase == Local::WAITING && abortInfo.workers == 3);
        for (uint32_t i = 0; i < 3; ++i)
            CHECK(abortInfo.workerTids[i] == first.workerTids[i]);
        Local::PoolStats(harness.pool, &online, &busy, nullptr);
        CHECK(online == 14 && busy == 0);

        for (unsigned i = 0; i < 4; ++i)
            CheckLive(sockets.lane[i], peers[i]);
        sockets.CloseAll();
        for (int peer : peers)
            CheckClosed(peer);
        Local::TeamInfo afterAbort = harness.RunExact(4, 2113, 53);
        CHECK(afterAbort.reusedWorkers == 3);
        for (uint32_t i = 0; i < 3; ++i)
            CHECK(afterAbort.workerTids[i] == first.workerTids[i] && afterAbort.workerRuns[i] == 3);
    }

    // 3. Mid-scan cancel while lanes are blocked waiting for data:
    //    Verify clean abort (phase=RUNNING), zero leaked slots, and immediate reuse.
    {
        const DstorePxPlan p = Plan();
        Local::Sockets sockets = {};
        CHECK(sockets.Begin());
        int peers[4];
        for (unsigned i = 0; i < 4; ++i)
            peers[i] = OpenSocket(sockets.lane[i]);
        Local::PoolTask* task = nullptr;
        CHECK(Local::PoolPrepare(harness.pool, p, sockets.lane, 4, 100, GROUPS, 9999, 3000, nullptr, nullptr, &task, nullptr));
        std::atomic<bool> cancelFlag{false};
        std::thread canceller([&] {
            usleep(25000);
            cancelFlag.store(true);
        });
        Data leaderScratch(BYTES, 0);
        DstorePxPartial output[GROUPS];
        uint32_t slots[2 * GROUPS];
        DstorePxGroups gathered;
        CHECK(gathered.Init(p, output, slots, GROUPS));
        uint64_t scanned = UINT64_MAX;
        Local::TeamInfo cancelInfo = {};
        CHECK(!Local::PoolRun(harness.pool, task, leaderScratch.data(), leaderScratch.size(),
            gathered, Cancelled, &cancelFlag, &scanned, &cancelInfo));
        canceller.join();
        CHECK(task == nullptr && scanned == UINT64_MAX && cancelInfo.abortedPhase == Local::RUNNING);
        uint32_t online = 0, busy = 0;
        Local::PoolStats(harness.pool, &online, &busy, nullptr);
        CHECK(online == 14 && busy == 0);

        for (unsigned i = 0; i < 4; ++i)
            CheckLive(sockets.lane[i], peers[i]);
        sockets.CloseAll();
        for (int peer : peers)
            CheckClosed(peer);
        Local::TeamInfo afterCancel = harness.RunExact(4, 1009, 19);
        CHECK(afterCancel.reusedWorkers == 3);
        for (uint32_t i = 0; i < 3; ++i)
            CHECK(afterCancel.workerTids[i] == first.workerTids[i]);
    }

    // 3b. Worker-side Drain failure AFTER START (truncated stream on worker lane 2):
    //     Must record abortedPhase == RUNNING (never stale WAITING), release all slots,
    //     and cleanly reuse the exact same worker threads on the next execution.
    {
        const DstorePxPlan p = Plan();
        Lane lanes[4];
        int fds[4] = {lanes[0].fds[0], lanes[1].fds[0], lanes[2].fds[0], lanes[3].fds[0]};
        Local::PoolTask* task = nullptr;
        CHECK(Local::PoolPrepare(harness.pool, p, fds, 4, 100, GROUPS, 9999, 3000, nullptr, nullptr, &task, nullptr));
        std::thread writers[4];
        for (int i = 0; i < 4; ++i) {
            writers[i] = std::thread([&, i] {
                Data payload;
                Record(payload, i);
                End(payload, 1);
                if (i == 2) {
                    // Truncate worker lane 1 (fds[2]) mid-stream after START.
                    lanes[i].Write(Data(payload.begin(), payload.begin() + 10));
                } else {
                    lanes[i].Write(payload);
                }
            });
        }
        Data leaderScratch(BYTES, 0);
        DstorePxPartial output[GROUPS];
        uint32_t slots[2 * GROUPS];
        DstorePxGroups gathered;
        CHECK(gathered.Init(p, output, slots, GROUPS));
        uint64_t scanned = UINT64_MAX;
        Local::TeamInfo failInfo = {};
        CHECK(!Local::PoolRun(harness.pool, task, leaderScratch.data(), leaderScratch.size(),
            gathered, nullptr, nullptr, &scanned, &failInfo));
        for (auto& w : writers)
            w.join();
        CHECK(task == nullptr && scanned == UINT64_MAX && failInfo.abortedPhase == Local::RUNNING);
        uint32_t online = 0, busy = 0;
        Local::PoolStats(harness.pool, &online, &busy, nullptr);
        CHECK(online == 14 && busy == 0);

        Local::TeamInfo afterWorkerFail = harness.RunExact(4, 1301, 29);
        CHECK(afterWorkerFail.reusedWorkers == 3);
        for (uint32_t i = 0; i < 3; ++i)
            CHECK(afterWorkerFail.workerTids[i] == first.workerTids[i]);
    }

    // 3c. Worker-scoped cancel latch (emulating QueryCancelPending on a single worker thread):
    //     Worker exits cleanly without poisoning subsequent tasks on the same thread.
    {
        const DstorePxPlan p = Plan();
        Lane lanes[4];
        int fds[4] = {lanes[0].fds[0], lanes[1].fds[0], lanes[2].fds[0], lanes[3].fds[0]};
        Local::PoolTask* task = nullptr;
        CHECK(Local::PoolPrepare(harness.pool, p, fds, 4, 100, GROUPS, 9999, 3000, nullptr, nullptr, &task, nullptr));
        std::thread canceller([&] {
            usleep(20000);
            harness.workerCancel[1].store(true);
        });
        Data leaderScratch(BYTES, 0);
        DstorePxPartial output[GROUPS];
        uint32_t slots[2 * GROUPS];
        DstorePxGroups gathered;
        CHECK(gathered.Init(p, output, slots, GROUPS));
        uint64_t scanned = UINT64_MAX;
        Local::TeamInfo cancelInfo = {};
        CHECK(!Local::PoolRun(harness.pool, task, leaderScratch.data(), leaderScratch.size(),
            gathered, nullptr, nullptr, &scanned, &cancelInfo));
        canceller.join();
        CHECK(task == nullptr && scanned == UINT64_MAX && cancelInfo.abortedPhase == Local::RUNNING);
        uint32_t online = 0, busy = 0;
        Local::PoolStats(harness.pool, &online, &busy, nullptr);
        CHECK(online == 14 && busy == 0);

        // Immediately reuse the exact same cancelled worker slot 1 across a new execution.
        Local::TeamInfo afterWorkerCancel = harness.RunExact(4, 1709, 41);
        CHECK(afterWorkerCancel.reusedWorkers == 3);
        for (uint32_t i = 0; i < 3; ++i)
            CHECK(afterWorkerCancel.workerTids[i] == first.workerTids[i]);
    }

    // 3d. Concurrent worker cancellation racing PoolPrepare READY boundary:
    //     Receipt copy happens under pool->mu (zero data race under ASan/UBSan),
    //     all slots return cleanly to idle, and subsequent execution succeeds.
    for (int iter = 0; iter < 16; ++iter) {
        const DstorePxPlan p = Plan();
        Lane lanes[4];
        int fds[4] = {lanes[0].fds[0], lanes[1].fds[0], lanes[2].fds[0], lanes[3].fds[0]};
        Local::PoolTask* task = nullptr;
        Local::TeamInfo prepInfo = {};
        std::atomic<bool> fire{false};
        std::thread racer([&] {
            while (!fire.load())
                usleep(100);
            harness.workerCancel[iter % 3].store(true);
        });
        fire.store(true);
        bool prepped = Local::PoolPrepare(harness.pool, p, fds, 4, 100, GROUPS, 9999, 3000,
            nullptr, nullptr, &task, &prepInfo);
        racer.join();
        if (prepped) {
            CHECK(task != nullptr && prepInfo.workers == 3 && prepInfo.abortedPhase == Local::WAITING);
            Local::TeamInfo abortInfo = {};
            Local::PoolAbort(harness.pool, task, &abortInfo);
            CHECK(task == nullptr && abortInfo.abortedPhase == Local::WAITING);
        } else {
            CHECK(task == nullptr && prepInfo.abortedPhase == Local::WAITING);
        }
        uint32_t online = 0, busy = 0;
        Local::PoolStats(harness.pool, &online, &busy, nullptr);
        CHECK(online == 14 && busy == 0);
    }
    {
        Local::TeamInfo afterRace = harness.RunExact(4, 1103, 61);
        CHECK(afterRace.reusedWorkers == 3);
        for (uint32_t i = 0; i < 3; ++i)
            CHECK(afterRace.workerTids[i] == first.workerTids[i]);
    }

    // 3e. Non-pooled FailPhaseAtomic concurrent race: 8 threads race to abort,
    //     exactly ONE thread wins and publishes the exact prior phase.
    for (int iter = 0; iter < 500; ++iter) {
        uint32_t phase = (iter % 2 == 0) ? Local::WAITING : Local::RUNNING;
        const uint32_t expect = phase;
        uint32_t abortedPhase = 99;
        uint32_t published = 0;
        std::atomic<int> winners{0};
        std::atomic<bool> go{false};
        std::thread racers[8];
        for (int r = 0; r < 8; ++r) {
            racers[r] = std::thread([&] {
                while (!go.load())
                    ;
                if (Local::FailPhaseAtomic(&phase, &abortedPhase, &published))
                    winners.fetch_add(1);
            });
        }
        go.store(true);
        for (auto& th : racers)
            th.join();
        CHECK(winners.load() == 1 && phase == Local::ABORTED && published == 1 && abortedPhase == expect);
    }

    // 3f. True mid-scan cancellation INSIDE Drain after ALL 4 lanes (leader + 3 workers)
    //     actually read & aggregated real rows (count >= 1). Deliberately delay lane 3 by 35ms
    //     to prove early-arriving threads NEVER publish prematurely (publishCount stays 0 until
    //     lane 3 arrives, then becomes exactly 1), then verify phase=RUNNING, busy == 0,
    //     and exact clean reuse without residual partial groups.
    {
        static std::atomic<bool> allScanned{false};
        static std::atomic<int> arrivedCount{0};
        static std::atomic<int> publishCount{0};
        static std::atomic<uint64_t> observedCounts[4];
        static std::atomic<uint32_t> publishedWorkers{0};
        allScanned.store(false);
        arrivedCount.store(0);
        publishCount.store(0);
        publishedWorkers.store(0);
        for (auto& c : observedCounts)
            c.store(0);
        auto midScanGate = [](Local::PoolTask* task, uint32_t laneIdx, uint64_t rows,
            bool (*cancelled)(void*), void* cancelArg) -> bool {
            Local::TeamInfo snap = {};
            uint64_t counts[Local::MAX_LOCAL_LANES] = {};
            arrivedCount.fetch_add(1);
            if (Local::PoolTaskRecordScanProgress(task, laneIdx, rows, &snap, counts, Local::MAX_LOCAL_LANES)) {
                publishedWorkers.store(snap.workers);
                for (int i = 0; i < 4; ++i)
                    observedCounts[i].store(counts[i]);
                publishCount.fetch_add(1);
                allScanned.store(true);
            }
            for (;;) {
                if ((cancelled && cancelled(cancelArg)) || Local::PoolTaskAborted(task))
                    return true;
                usleep(2000);
            }
        };
        Local::PoolSetRunningGate(harness.pool, midScanGate);
        const DstorePxPlan p = Plan();
        Lane lanes[4];
        int fds[4] = {lanes[0].fds[0], lanes[1].fds[0], lanes[2].fds[0], lanes[3].fds[0]};
        Local::PoolTask* task = nullptr;
        CHECK(Local::PoolPrepare(harness.pool, p, fds, 4, 400, GROUPS, 9999, 3000, nullptr, nullptr, &task, nullptr));
        std::thread writers[4];
        for (int i = 0; i < 4; ++i) {
            writers[i] = std::thread([&, i] {
                if (i == 3) {
                    // Wait until lanes 0..2 have arrived, verify ZERO premature publish, then release lane 3.
                    for (int tries = 0; tries < 200 && arrivedCount.load() < 3; ++tries)
                        usleep(1000);
                    CHECK(arrivedCount.load() == 3 && publishCount.load() == 0 && !allScanned.load());
                    usleep(25000);
                    CHECK(publishCount.load() == 0 && !allScanned.load());
                }
                Data payload;
                for (int j = 0; j < 20; ++j)
                    Record(payload, i * 100 + j);
                End(payload, 20);
                lanes[i].Write(payload);
            });
        }
        std::atomic<bool> cancelFlag{false};
        std::atomic<bool> timedOut{false};
        std::thread canceller([&] {
            for (int tries = 0; tries < 1500 && !allScanned.load(); ++tries)
                usleep(2000);
            if (!allScanned.load())
                timedOut.store(true);
            cancelFlag.store(true);
        });
        Data leaderScratch(BYTES, 0);
        DstorePxPartial output[GROUPS];
        uint32_t slots[2 * GROUPS];
        DstorePxGroups gathered;
        CHECK(gathered.Init(p, output, slots, GROUPS));
        uint64_t scanned = UINT64_MAX;
        Local::TeamInfo midInfo = {};
        CHECK(!Local::PoolRun(harness.pool, task, leaderScratch.data(), leaderScratch.size(),
            gathered, Cancelled, &cancelFlag, &scanned, &midInfo));
        canceller.join();
        for (auto& w : writers)
            w.join();
        Local::PoolSetRunningGate(harness.pool, nullptr);
        CHECK(!timedOut.load() && allScanned.load() && publishCount.load() == 1 && publishedWorkers.load() == 3);
        CHECK(task == nullptr && scanned == UINT64_MAX && midInfo.abortedPhase == Local::RUNNING);
        for (int i = 0; i < 4; ++i)
            CHECK(observedCounts[i].load() >= 1);
        uint32_t online = 0, busy = 0;
        Local::PoolStats(harness.pool, &online, &busy, nullptr);
        CHECK(online == 14 && busy == 0);

        Local::TeamInfo afterMid = harness.RunExact(4, 1409, 73);
        CHECK(afterMid.reusedWorkers == 3);
        for (uint32_t i = 0; i < 3; ++i)
            CHECK(afterMid.workerTids[i] == first.workerTids[i]);
    }

    for (uint32_t dop : {1U, 2U, 4U, 8U}) {
        for (unsigned total : {0U, 2U, 97U})
            harness.RunExact(dop, total, 5, true);
    }
    printf("PASS DStore PX skewed lanes + materialized cursor: DOP 1/2/4/8, 0/2/97 rows, resume/rewind/changed parameters\n");

    // 4. Three concurrent dop=8 teams on a 14-worker pool (21 workers requested > 14):
    //    All-or-nothing slot acquisition prevents deadlock and completes all 3 cleanly.
    std::thread concurrent[3];
    for (int t = 0; t < 3; ++t) {
        concurrent[t] = std::thread([&, t] {
            Local::TeamInfo info = harness.RunExact(8, 4009, t * 13);
            CHECK(info.pooled && info.workers == 7);
        });
    }
    for (auto& th : concurrent)
        th.join();
    uint32_t online = 0, busy = 0;
    uint64_t totalRuns = 0;
    Local::PoolStats(harness.pool, &online, &busy, &totalRuns);
    CHECK(online == 14 && busy == 0 && totalRuns > 20);
}

/* Deterministic regression test for delayed cancel callbacks on a reused local
 * worker thread:
 * - Single worker executes X (execId=X, gen=gX), completes or cancels X,
 *   releases resources once (busy==0, totalRuns==1).
 * - Exact same worker thread starts Y (execId=Y, gen=gY), paused mid-scan in
 *   RUNNING with identical workerTids.
 * - Fire delayed cancel callbacks for X twice (PoolCancelTask(pool, X, gX) x2),
 *   cross-mismatched (Y, gX)/(X, gY), stale PoolWorkerAbortSlot with gX on both
 *   freed taskX and active taskY (heap-pointer ABA), and duplicate abort checks
 *   while Y is RUNNING.
 * - Release Y: assert Y is NOT cancelled, returns exact rows/sums,
 *   reusedWorkers == workers, totalRuns == 2, busy == 0. */
void TestDelayedCancelCallbackOnReusedWorker()
{
    const DstorePxPlan p = Plan();

    // Verify duplicate PoolWorkerAbortSlot releases a claimed slot exactly once.
    {
        Local::Pool* pool = Local::PoolCreate(1);
        CHECK(pool != nullptr);
        Lane lanes[2];
        int fds[2] = {lanes[0].fds[0], lanes[1].fds[0]};
        std::atomic<bool> acquired{false};
        std::atomic<bool> abortedOnce{false};
        std::atomic<bool> abortedTwice{true};
        std::thread worker([&] {
            Local::PoolRegisterWorker(pool, 0, UINT64_C(0x880001));
            uint32_t laneIdx = UINT32_MAX;
            uint64_t prior = UINT64_MAX;
            Local::PoolTask* job = Local::PoolWorkerAcquire(pool, 0, &laneIdx, &prior, nullptr, nullptr, 10);
            CHECK(job != nullptr && laneIdx == 0 && prior == 0);
            const uint64_t gen = Local::PoolTaskGeneration(job);
            CHECK(gen == 1);
            acquired.store(true, std::memory_order_release);
            // Wrong generation must not abort; matching generation aborts exactly once.
            CHECK(!Local::PoolWorkerAbortSlot(pool, 0, job, gen + 1));
            abortedOnce.store(Local::PoolWorkerAbortSlot(pool, 0, job, gen), std::memory_order_release);
            abortedTwice.store(Local::PoolWorkerAbortSlot(pool, 0, job, gen), std::memory_order_release);
            Local::PoolUnregisterWorker(pool, 0);
        });
        Local::PoolTask* task = nullptr;
        Local::TeamInfo info = {};
        CHECK(!Local::PoolPrepareWithExecId(pool, p, fds, 2, 10, GROUPS, 9999, 5001, 3000,
            nullptr, nullptr, &task, &info));
        worker.join();
        CHECK(task == nullptr && acquired.load() && abortedOnce.load() && !abortedTwice.load());
        uint32_t online = 99, busy = 99;
        uint64_t totalRuns = 99;
        Local::PoolStats(pool, &online, &busy, &totalRuns);
        CHECK(online == 0 && busy == 0 && totalRuns == 1);
        Local::PoolDestroy(pool);
    }

    // Exercise both normal completion of X and mid-scan cancellation of X,
    // followed by Y on the exact same reused worker thread.
    for (bool cancelX : {false, true}) {
        PoolHarness harness(1);
        const uint64_t execX = cancelX ? UINT64_C(2001) : UINT64_C(1001);
        const uint64_t execY = cancelX ? UINT64_C(2002) : UINT64_C(1002);

        static std::atomic<bool> xEnteredRunning{false};
        static std::atomic<bool> yEnteredRunning{false};
        static std::atomic<bool> yRelease{false};
        static std::atomic<bool> yCancelledInGate{false};
        xEnteredRunning.store(false, std::memory_order_relaxed);
        yEnteredRunning.store(false, std::memory_order_relaxed);
        yRelease.store(false, std::memory_order_relaxed);
        yCancelledInGate.store(false, std::memory_order_relaxed);

        // Phase 1: Execute X on worker slot 0.
        Local::PoolTask* staleTaskX = nullptr;
        uint64_t genX = 0;
        Local::TeamInfo prepX = {};
        {
            if (cancelX) {
                auto xGate = [](Local::PoolTask* task, uint32_t laneIdx, uint64_t rows,
                    bool (*cancelled)(void*), void* cancelArg) -> bool {
                    Local::TeamInfo snap = {};
                    uint64_t counts[Local::MAX_LOCAL_LANES] = {};
                    if (Local::PoolTaskRecordScanProgress(task, laneIdx, rows, &snap, counts, Local::MAX_LOCAL_LANES)) {
                        xEnteredRunning.store(true, std::memory_order_release);
                    }
                    for (;;) {
                        if ((cancelled && cancelled(cancelArg)) || Local::PoolTaskAborted(task))
                            return true;
                        usleep(1000);
                    }
                };
                Local::PoolSetRunningGate(harness.pool, xGate);
            }

            const unsigned totalX = 40;
            const int offsetX = 7;
            Lane lanesX[2];
            int fdsX[2] = {lanesX[0].fds[0], lanesX[1].fds[0]};
            Local::PoolTask* taskX = nullptr;
            CHECK(Local::PoolPrepareWithExecId(harness.pool, p, fdsX, 2, totalX, GROUPS, 9999,
                execX, 3000, nullptr, nullptr, &taskX, &prepX));
            CHECK(taskX != nullptr && prepX.pooled && prepX.workers == 1 && prepX.reusedWorkers == 0);
            staleTaskX = taskX;
            genX = Local::PoolTaskGeneration(taskX);
            CHECK(genX == 1 && Local::PoolTaskExecId(taskX) == execX);

            std::thread writersX[2];
            for (unsigned i = 0; i < 2; ++i) {
                writersX[i] = std::thread([&, i] {
                    Data payload;
                    uint64_t n = 0;
                    for (unsigned j = i; j < totalX; j += 2, ++n)
                        Record(payload, j, offsetX);
                    End(payload, n);
                    lanesX[i].Write(payload);
                });
            }

            std::atomic<bool> xCancelMatched{false};
            std::atomic<bool> xCancelDup{true};
            std::atomic<bool> xCancelWrongId{true};
            std::atomic<bool> xCancelWrongGen{true};
            std::thread xCanceller;
            if (cancelX) {
                xCanceller = std::thread([&] {
                    for (int tries = 0; tries < 2000 && !xEnteredRunning.load(std::memory_order_acquire); ++tries)
                        usleep(1000);
                    CHECK(xEnteredRunning.load(std::memory_order_acquire));
                    xCancelWrongId.store(Local::PoolCancelTask(harness.pool, execX + 99, genX));
                    xCancelWrongGen.store(Local::PoolCancelTask(harness.pool, execX, genX + 99));
                    xCancelMatched.store(Local::PoolCancelTask(harness.pool, execX, genX));
                    xCancelDup.store(Local::PoolCancelTask(harness.pool, execX, genX));
                });
            }

            Data leaderScratchX(BYTES, 0);
            DstorePxPartial outputX[GROUPS];
            uint32_t slotsX[2 * GROUPS];
            DstorePxGroups gatheredX;
            CHECK(gatheredX.Init(p, outputX, slotsX, GROUPS));
            uint64_t scannedX = UINT64_MAX;
            Local::TeamInfo runX = {};
            bool okX = Local::PoolRun(harness.pool, taskX, leaderScratchX.data(), leaderScratchX.size(),
                gatheredX, nullptr, nullptr, &scannedX, &runX);
            if (xCanceller.joinable())
                xCanceller.join();
            for (auto& w : writersX)
                w.join();
            Local::PoolSetRunningGate(harness.pool, nullptr);

            CHECK(taskX == nullptr);
            if (cancelX) {
                CHECK(!okX && scannedX == UINT64_MAX && runX.abortedPhase == Local::RUNNING);
                CHECK(xCancelMatched.load() && !xCancelDup.load() &&
                    !xCancelWrongId.load() && !xCancelWrongGen.load());
            } else {
                CHECK(okX && scannedX == totalX);
                int64_t counts[107] = {}, sums[107] = {};
                for (unsigned i = 0; i < totalX; ++i) {
                    if (i % 3 != 0) {
                        counts[(i + offsetX) % 107]++;
                        sums[(i + offsetX) % 107] += (int64_t)i - 2111 + offsetX;
                    }
                }
                unsigned expected = 0;
                for (int64_t n : counts)
                    expected += n != 0;
                CHECK(expected == gatheredX.Size());
                for (unsigned i = 0; i < gatheredX.Size(); ++i) {
                    const auto& r = outputX[i];
                    CHECK(r.key >= 0 && r.key < 107 && !r.keyNull && r.hasSum);
                    CHECK(counts[r.key] == r.count && sums[r.key] == r.sum);
                    counts[r.key] = 0;
                }
            }

            // Resources released exactly once after X.
            uint32_t online = 99, busy = 99;
            uint64_t totalRuns = 99;
            Local::PoolStats(harness.pool, &online, &busy, &totalRuns);
            CHECK(online == 1 && busy == 0 && totalRuns == 1);
            CHECK(!Local::PoolWorkerAbortSlot(harness.pool, 0, staleTaskX, genX));
            Local::PoolStats(harness.pool, &online, &busy, &totalRuns);
            CHECK(online == 1 && busy == 0 && totalRuns == 1);
        }

        // Phase 2: Exact same worker thread executes Y, paused mid-scan in RUNNING.
        {
            auto yGate = [](Local::PoolTask* task, uint32_t laneIdx, uint64_t rows,
                bool (*cancelled)(void*), void* cancelArg) -> bool {
                Local::TeamInfo snap = {};
                uint64_t counts[Local::MAX_LOCAL_LANES] = {};
                if (Local::PoolTaskRecordScanProgress(task, laneIdx, rows, &snap, counts, Local::MAX_LOCAL_LANES)) {
                    yEnteredRunning.store(true, std::memory_order_release);
                }
                while (!yRelease.load(std::memory_order_acquire)) {
                    if ((cancelled && cancelled(cancelArg)) || Local::PoolTaskAborted(task)) {
                        yCancelledInGate.store(true, std::memory_order_release);
                        return true;
                    }
                    usleep(1000);
                }
                if ((cancelled && cancelled(cancelArg)) || Local::PoolTaskAborted(task)) {
                    yCancelledInGate.store(true, std::memory_order_release);
                    return true;
                }
                return false;
            };
            Local::PoolSetRunningGate(harness.pool, yGate);

            const unsigned totalY = 120;
            const int offsetY = 43;
            Lane lanesY[2];
            int fdsY[2] = {lanesY[0].fds[0], lanesY[1].fds[0]};
            Local::PoolTask* taskY = nullptr;
            Local::TeamInfo prepY = {};
            CHECK(Local::PoolPrepareWithExecId(harness.pool, p, fdsY, 2, totalY, GROUPS, 9999,
                execY, 3000, nullptr, nullptr, &taskY, &prepY));
            CHECK(taskY != nullptr && prepY.pooled && prepY.workers == 1 && prepY.reusedWorkers == 1);
            CHECK(prepY.workerTids[0] == prepX.workerTids[0]);
            Local::PoolTask* activeTaskY = taskY;
            const uint64_t genY = Local::PoolTaskGeneration(taskY);
            CHECK(genY == 2 && genY > genX && Local::PoolTaskExecId(taskY) == execY);

            std::thread writersY[2];
            for (unsigned i = 0; i < 2; ++i) {
                writersY[i] = std::thread([&, i] {
                    Data payload;
                    uint64_t n = 0;
                    for (unsigned j = i; j < totalY; j += 2, ++n)
                        Record(payload, j, offsetY);
                    End(payload, n);
                    lanesY[i].Write(payload);
                });
            }

            std::thread delayedCanceller([&] {
                for (int tries = 0; tries < 2000 && !yEnteredRunning.load(std::memory_order_acquire); ++tries)
                    usleep(1000);
                CHECK(yEnteredRunning.load(std::memory_order_acquire));

                uint32_t online = 0, busy = 0;
                uint64_t totalRuns = 0;
                Local::PoolStats(harness.pool, &online, &busy, &totalRuns);
                CHECK(online == 1 && busy == 1 && totalRuns == 1);

                // Delayed cancel callbacks for X fired twice while Y is RUNNING.
                CHECK(!Local::PoolCancelTask(harness.pool, execX, genX));
                CHECK(!Local::PoolCancelTask(harness.pool, execX, genX));
                // Partial mismatches (right execId + old gen, old execId + active gen).
                CHECK(!Local::PoolCancelTask(harness.pool, execY, genX));
                CHECK(!Local::PoolCancelTask(harness.pool, execX, genY));
                // Stale PoolWorkerAbortSlot with genX: dangling taskX pointer AND
                // exact heap-pointer ABA (activeTaskY address with stale genX) x2.
                CHECK(!Local::PoolWorkerAbortSlot(harness.pool, 0, staleTaskX, genX));
                CHECK(!Local::PoolWorkerAbortSlot(harness.pool, 0, activeTaskY, genX));
                CHECK(!Local::PoolWorkerAbortSlot(harness.pool, 0, activeTaskY, genX));

                // Y must remain completely unaffected and still occupy slot 0.
                CHECK(!Local::PoolTaskAborted(activeTaskY));
                Local::PoolStats(harness.pool, &online, &busy, &totalRuns);
                CHECK(online == 1 && busy == 1 && totalRuns == 1);

                yRelease.store(true, std::memory_order_release);
            });

            Data leaderScratchY(BYTES, 0);
            DstorePxPartial outputY[GROUPS];
            uint32_t slotsY[2 * GROUPS];
            DstorePxGroups gatheredY;
            CHECK(gatheredY.Init(p, outputY, slotsY, GROUPS));
            uint64_t scannedY = UINT64_MAX;
            Local::TeamInfo runY = {};
            bool okY = Local::PoolRun(harness.pool, taskY, leaderScratchY.data(), leaderScratchY.size(),
                gatheredY, nullptr, nullptr, &scannedY, &runY);
            delayedCanceller.join();
            for (auto& w : writersY)
                w.join();
            Local::PoolSetRunningGate(harness.pool, nullptr);

            CHECK(okY && taskY == nullptr && !yCancelledInGate.load() && scannedY == totalY);
            CHECK(runY.workers == 1 && runY.reusedWorkers == runY.workers);
            CHECK(runY.workerTids[0] == prepX.workerTids[0] && runY.workerRuns[0] == 1);

            int64_t counts[107] = {}, sums[107] = {};
            for (unsigned i = 0; i < totalY; ++i) {
                if (i % 3 != 0) {
                    counts[(i + offsetY) % 107]++;
                    sums[(i + offsetY) % 107] += (int64_t)i - 2111 + offsetY;
                }
            }
            unsigned expected = 0;
            for (int64_t n : counts)
                expected += n != 0;
            CHECK(expected == gatheredY.Size());
            for (unsigned i = 0; i < gatheredY.Size(); ++i) {
                const auto& r = outputY[i];
                CHECK(r.key >= 0 && r.key < 107 && !r.keyNull && r.hasSum);
                CHECK(counts[r.key] == r.count && sums[r.key] == r.sum);
                counts[r.key] = 0;
            }

            uint32_t online = 99, busy = 99;
            uint64_t totalRuns = 99;
            Local::PoolStats(harness.pool, &online, &busy, &totalRuns);
            CHECK(online == 1 && busy == 0 && totalRuns == 2);
            // Post-completion duplicate abort check must not touch totalRuns or busy.
            CHECK(!Local::PoolWorkerAbortSlot(harness.pool, 0, activeTaskY, genY));
            Local::PoolStats(harness.pool, &online, &busy, &totalRuns);
            CHECK(online == 1 && busy == 0 && totalRuns == 2);
        }
    }
    printf("PASS DStore PX delayed-cancel on reused worker: X(complete/cancel)->Y(RUNNING) gen+execId+ABA+single-release\n");
}
/* Verify dynamic per-lane group growth inside PoolWorkerExecute (64 -> 65536),
 * exact overflow rejection at MAX_SOURCE_GROUPS + 1, reusable PoolTask across
 * varying DOPs/cardinalities, and Drain high-water-mark prefix scratch scrubbing. */
void TestDynamicPoolGroupsAndScratchScrub()
{
    const DstorePxPlan p = Plan();
    auto pushKeyRow = [](Data& dst, int32_t key, int32_t amount, uint64_t seq) {
        uint8_t tuple[33] = {};
        memcpy(tuple + 8, &Row::ROW_MAGIC, 4);
        tuple[18] = 3;
        tuple[22] = 24;
        memcpy(tuple + 24, &key, 4);
        memcpy(tuple + 28, &amount, 4);
        tuple[32] = 1;
        Row::RowReply header = {seq, sizeof(tuple), 0};
        Push(dst, &header, sizeof(header));
        Push(dst, tuple, sizeof(tuple));
    };

    // 1. Drain high-water-mark tracking: small stream touches only prefix of BLOCK,
    //    never touches largeRow (unless a row straddles a recv chunk).
    {
        Lane lane;
        Data payload;
        for (int i = 0; i < 16; ++i)
            pushKeyRow(payload, i, i * 10, i + 1);
        End(payload, 16);
        // Send in one single write so no row straddles recv boundary.
        CHECK(send(lane.fds[1], payload.data(), payload.size(), MSG_NOSIGNAL) ==
            static_cast<ssize_t>(payload.size()));
        shutdown(lane.fds[1], SHUT_WR);

        Data scratch(BYTES, 0);
        DstorePxPartial rows[64];
        uint32_t slots[128];
        DstorePxGroups g;
        CHECK(g.Init(p, rows, slots, 64));
        uint64_t scanned = 0;
        size_t usedRecv = 999999;
        size_t usedLarge = 999999;
        CHECK(Local::Drain(lane.fds[0], scratch.data(), scratch.size(), 16, g,
            Cancelled, &lane.stop, &scanned, nullptr, nullptr, &usedRecv, &usedLarge));
        CHECK(scanned == 16 && g.Size() == 16);
        CHECK(usedRecv > 0 && usedRecv <= payload.size() && usedLarge == 0);
        // Bytes beyond usedRecv in BLOCK and all of largeRow remain untouched (zero).
        for (size_t i = usedRecv; i < BYTES; ++i)
            CHECK(scratch[i] == 0);
    }

    // 2. Pool dynamic lane growth up to MAX_SOURCE_GROUPS (65536) and exact
    //    overflow rejection at 65537 distinct keys on a worker lane, plus
    //    reusable PoolTask across varying DOPs (8 -> 4 -> 2 -> 1 -> 4).
    PoolHarness harness(8);
    {
        constexpr uint32_t MAX_G = DstorePxGroups::MAX_SOURCE_GROUPS;
        struct DynLeader {
            DstorePxPartial* rows;
            uint32_t* slots;
            uint32_t cap;
        };
        auto growLeader = [](void* ctx, uint32_t oldCap, uint32_t newCap, uint32_t size,
            DstorePxPartial** rowsInOut, uint32_t** slotsInOut) -> bool {
            auto* b = static_cast<DynLeader*>(ctx);
            if (!b || newCap <= oldCap)
                return false;
            auto* nr = static_cast<DstorePxPartial*>(malloc(sizeof(DstorePxPartial) * newCap));
            auto* ns = static_cast<uint32_t*>(malloc(sizeof(uint32_t) * newCap * 2));
            if (!nr || !ns) {
                free(nr);
                free(ns);
                return false;
            }
            if (size > 0)
                memcpy(nr, b->rows, sizeof(DstorePxPartial) * size);
            free(b->rows);
            free(b->slots);
            b->rows = nr;
            b->slots = ns;
            b->cap = newCap;
            *rowsInOut = nr;
            *slotsInOut = ns;
            return true;
        };

        // 2a. Exact 65,536 distinct keys on worker lane 1 (0 on leader lane 0):
        //     worker lane dynamically grows 64 -> 128 -> ... -> 65536, and leader
        //     merges all 65,536 groups via dynamic growth as well.
        {
            Lane lanes[2];
            int fds[2] = {lanes[0].fds[0], lanes[1].fds[0]};
            Local::PoolTask* task = nullptr;
            Local::TeamInfo prepInfo = {};
            CHECK(Local::PoolPrepare(harness.pool, p, fds, 2, MAX_G, MAX_G, 9999, 5000,
                nullptr, nullptr, &task, &prepInfo));
            std::thread w0([&] {
                Data empty;
                End(empty, 0);
                lanes[0].Write(empty);
            });
            std::thread w1([&] {
                Data body;
                body.reserve(static_cast<size_t>(MAX_G) * 49 + 16);
                for (uint32_t k = 0; k < MAX_G; ++k)
                    pushKeyRow(body, static_cast<int32_t>(k), 1, k + 1);
                End(body, MAX_G);
                lanes[1].Write(body);
            });
            DynLeader leaderBuf = {
                static_cast<DstorePxPartial*>(malloc(sizeof(DstorePxPartial) * 64)),
                static_cast<uint32_t*>(malloc(sizeof(uint32_t) * 128)),
                64
            };
            DstorePxGroups gathered;
            CHECK(gathered.InitDynamic(p, leaderBuf.rows, leaderBuf.slots, 64, MAX_G, growLeader, &leaderBuf));
            Data leaderScratch(BYTES, 0);
            uint64_t scanned = 0;
            Local::TeamInfo runInfo = {};
            CHECK(Local::PoolRun(harness.pool, task, leaderScratch.data(), leaderScratch.size(),
                gathered, nullptr, nullptr, &scanned, &runInfo));
            w0.join();
            w1.join();
            CHECK(scanned == MAX_G && gathered.Size() == MAX_G && gathered.Capacity() == MAX_G);
            int64_t sumAll = 0;
            for (uint32_t i = 0; i < gathered.Size(); ++i)
                sumAll += leaderBuf.rows[i].sum;
            CHECK(sumAll == static_cast<int64_t>(MAX_G));
            // Verify leaderScratch was scrubbed completely back to zero.
            for (size_t i = 0; i < BYTES; ++i)
                CHECK(leaderScratch[i] == 0);
            free(leaderBuf.rows);
            free(leaderBuf.slots);
        }

        // 2b. Overflow at MAX_SOURCE_GROUPS + 1 (65,537 distinct keys on worker lane 1):
        //     must fail cleanly, release all pool slots (busy == 0), and allow immediate reuse.
        {
            Lane lanes[2];
            int fds[2] = {lanes[0].fds[0], lanes[1].fds[0]};
            Local::PoolTask* task = nullptr;
            CHECK(Local::PoolPrepare(harness.pool, p, fds, 2, MAX_G + 1, MAX_G, 9999, 5000,
                nullptr, nullptr, &task, nullptr));
            std::thread w0([&] {
                Data empty;
                End(empty, 0);
                lanes[0].Write(empty);
            });
            std::thread w1([&] {
                Data body;
                body.reserve(static_cast<size_t>(MAX_G + 1) * 49 + 16);
                for (uint32_t k = 0; k <= MAX_G; ++k)
                    pushKeyRow(body, static_cast<int32_t>(k), 1, k + 1);
                End(body, MAX_G + 1);
                // Peer may close early upon hitting the 65,537th group; tolerate EPIPE.
                size_t offset = 0;
                while (offset < body.size()) {
                    ssize_t n = send(lanes[1].fds[1], body.data() + offset,
                        std::min<size_t>(16384, body.size() - offset), MSG_NOSIGNAL);
                    if (n <= 0)
                        break;
                    offset += static_cast<size_t>(n);
                }
                shutdown(lanes[1].fds[1], SHUT_WR);
            });
            DynLeader leaderBuf = {
                static_cast<DstorePxPartial*>(malloc(sizeof(DstorePxPartial) * 64)),
                static_cast<uint32_t*>(malloc(sizeof(uint32_t) * 128)),
                64
            };
            DstorePxGroups gathered;
            CHECK(gathered.InitDynamic(p, leaderBuf.rows, leaderBuf.slots, 64, MAX_G, growLeader, &leaderBuf));
            Data leaderScratch(BYTES, 0);
            uint64_t scanned = UINT64_MAX;
            Local::TeamInfo runInfo = {};
            CHECK(!Local::PoolRun(harness.pool, task, leaderScratch.data(), leaderScratch.size(),
                gathered, nullptr, nullptr, &scanned, &runInfo));
            w0.join();
            w1.join();
            CHECK(task == nullptr && scanned == UINT64_MAX && runInfo.abortedPhase == Local::RUNNING);
            uint32_t online = 0, busy = 99;
            Local::PoolStats(harness.pool, &online, &busy, nullptr);
            CHECK(online == 8 && busy == 0);
            free(leaderBuf.rows);
            free(leaderBuf.slots);
        }

        // 2c. Reuse the exact cached PoolTask across varying DOPs (8 -> 4 -> 2 -> 1 -> 4).
        for (uint32_t dop : {8U, 4U, 2U, 1U, 4U}) {
            Local::TeamInfo info = harness.RunExact(dop, 1500, static_cast<int>(dop * 7));
            CHECK(info.pooled && info.workers == dop - 1);
        }
    }
    printf("PASS DStore PX dynamic pool groups (64->65536 + overflow 65537), task reuse & HWM scratch scrub\n");
}
} // namespace

int main()
{
    SocketLifecycle();
    for (unsigned n : {1, 2, 4, 8}) {
        Stress(n, 0);
        Stress(n, 3);
        Stress(n, 250003);
    }
    Faults();
    WorkerReplacement();
    PoolLifecycle();
    TestDelayedCancelCallbackOnReusedWorker();
    TestDynamicPoolGroupsAndScratchScrub();
    printf("PASS DStore PX lane reader & reusable pool 1/2/4/8, 1000024 rows, reuse/startup-abort/cancel (%d checks)\n",
        checks.load());
}
