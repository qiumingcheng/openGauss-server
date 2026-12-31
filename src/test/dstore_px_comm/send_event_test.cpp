/* SPDX-License-Identifier: MulanPSL-2.0
 * From the source root:
 * c++ -std=c++11 -pthread -Isrc/include src/test/dstore_px_comm/send_event_test.cpp
 */
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "executor/dstore_px_flow.h"
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <mutex>
#include <thread>
#include <vector>

namespace wire = DstorePxWire;
using Queue = wire::SendQueue<wire::SendEvent>;

static void TestWakeRaces()
{
    wire::SendEvent source{}, slot{};
    Queue q{};
    Queue::Turn sender{}, old{}, current{};
    assert(q.Acquire(sender, &source, wire::DATA, 4096) == 4096);
    assert(!q.Acquire(old, &slot, wire::DATA, 4096));
    assert(q.Finish(4096, false) == &slot); // delay the notification
    assert(!Queue::Drop(old));
    assert(q.Acquire(sender, &source, wire::DATA, 4096) == 4096);
    assert(!q.Acquire(current, &slot, wire::DATA, 4096));
    uint32_t observed = slot.Snapshot();
    slot.Notify(); // wake for the retired writer races reuse of its slot
    assert(slot.Wait(observed, 1000) == EAGAIN);
    assert(!q.Acquire(current, &slot, wire::DATA, 4096));
    assert(slot.Wait(slot.Snapshot(), 1) == ETIMEDOUT);
    assert(!q.Acquire(current, &slot, wire::DATA, 4096));

    // An abort wakes the new holder even if it has not entered the kernel.
    slot.sequence = UINT32_MAX;
    observed = slot.Snapshot();
    auto next = Queue::Drop(sender);
    assert(next == &slot);
    next->Notify();
    assert(slot.Snapshot() == 0 && slot.Wait(observed, 1000) == EAGAIN);
    assert(q.Acquire(current, &slot, wire::DATA, 4096) == 4096);
    assert(!q.Finish(4096, false));
}

/* Exercise the actual futex handoff with every writer initially backlogged.
 * Delay the first grant until all registrations are queued. Wakeups occur
 * outside the mutex. Only the ordered queue can allocate bytes. */
static void TestHandoff()
{
    constexpr unsigned senders = 32;
    constexpr unsigned rounds = 128;
    constexpr uint32_t target = wire::SEND_QUANTUM * rounds;
    Queue q{};
    wire::SendEvent events[senders]{}, start{};
    Queue::Turn holder{};
    assert(q.Acquire(holder, &start, wire::DATA, 36) == 36);
    std::mutex lock;
    std::condition_variable ready;
    std::vector<unsigned> order;
    std::vector<unsigned> registered;
    std::vector<std::thread> workers;
    for (unsigned i = 0; i < senders; ++i) {
        workers.emplace_back([&, i] {
            Queue::Turn turn{};
            auto& wake = events[i];
            uint32_t bytes = 0;
            bool queued = false;
            while (bytes < target) {
                std::unique_lock<std::mutex> guard(lock);
                uint32_t grant = q.Acquire(turn, &wake, wire::DATA, 8192);
                if (!grant) {
                    if (!queued) {
                        queued = true;
                        registered.push_back(i);
                        ready.notify_one();
                    }
                    uint32_t observed = wake.Snapshot();
                    guard.unlock();
                    int rc = wake.Wait(observed, 5000);
                    assert(!rc || rc == EAGAIN || rc == EINTR);
                    continue;
                }
                guard.unlock();
                uint32_t actual = (bytes % wire::SEND_QUANTUM == 0) ? 3179 : grant;
                assert(actual <= grant);
                bytes += actual;
                guard.lock();
                if (bytes % wire::SEND_QUANTUM == 0)
                    order.push_back(i);
                auto next = q.Finish(actual, bytes < target);
                guard.unlock();
                if (next)
                    next->Notify();
            }
            assert(bytes == target && !turn.queue);
        });
    }
    std::unique_lock<std::mutex> guard(lock);
    assert(ready.wait_for(guard, std::chrono::seconds(5), [&] { return registered.size() == senders; }));
    auto first = q.Finish(36, false);
    guard.unlock();
    assert(first);
    first->Notify();
    for (auto& worker : workers)
        worker.join();
    assert(!q.writing && !q.head[Queue::PAYLOAD] && !q.tail[Queue::PAYLOAD]);
    assert(order.size() == rounds * senders);
    for (unsigned i = 0; i < order.size(); ++i)
        assert(order[i] == registered[i % senders]);
    std::printf("PASS offline sender handoff threads=%u rounds=%u grants=%zu quantum=%u "
        "short_writes slot_reuse pre_wait_notify timeout wrap abort\n",
        senders, rounds, order.size(), wire::SEND_QUANTUM);
}

int main()
{
    TestWakeRaces();
    TestHandoff();
}
