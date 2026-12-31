/* SPDX-License-Identifier: MulanPSL-2.0
 * Deterministic single-link regression. The send queue and application
 * windows are the production ones. Only transport writes are simulated. */
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "executor/dstore_px_flow.h"
#include <cassert>
#include <cstdio>

namespace wire = DstorePxWire;
using Queue = wire::SendQueue<int>;

struct Sender {
    Queue::Turn turn;
    int event;
    wire::Flow tx;
    wire::Flow rx;

    void Init(uint32_t window, uint32_t frame)
    {
        assert(tx.Accept(window, frame, window, frame));
        assert(rx.Negotiate(window, frame, window, frame));
    }

    void Drain(Queue& q, uint32_t left, bool more)
    {
        while (left) {
            const uint32_t grant = q.Acquire(turn, &event, wire::DATA, left > 8192 ? 8192 : left);
            assert(grant && grant <= left);
            left -= grant;
            assert(!q.Finish(grant, left || more));
        }
        assert(bool(turn.queue) == more);
    }

    void Receive(uint32_t frame, bool tail)
    {
        assert(rx.Add(frame, 1));
        if (rx.ReturnCredit(tail)) {
            assert(rx.Credit(rx.bytes) && tx.Credit(rx.bytes));
            assert(tx.Credit(rx.bytes) && !tx.Credit(rx.bytes - 1));
            assert(tx.consumed == rx.bytes);
        }
    }

    void Verify() const
    {
        uint8_t eos[wire::EOS_MAX];
        uint32_t n = tx.Finish(eos, 1, 1);
        assert(rx.Verify(eos, n, 1));
        assert(rx.bytes == rx.consumed && tx.bytes == tx.consumed && !turn.queue);
    }
};

static void CheckIdle(const Queue& q)
{
    assert(!q.writing);
    for (unsigned i = 0; i < Queue::LEVELS; ++i)
        assert(!q.head[i] && !q.tail[i]);
}

static void TestPause(uint32_t window, uint32_t frame, bool cancel)
{
    Queue q{};
    Sender slow{}, healthy{};
    slow.Init(window, frame);
    healthy.Init(wire::WINDOW, wire::BLOCK_LIMIT);

    // Lose mailbox quota in the middle of the very first DATA. The
    // reservation must survive the retry, but the ready queue must not.
    assert(slow.tx.Add(frame, 1));
    assert(q.Acquire(slow.turn, &slow.event, wire::DATA, 1024) == 1024);
    assert(!q.Finish(31, true));
    assert(q.Acquire(slow.turn, &slow.event, wire::DATA, 1024) == 1024);
    assert(healthy.tx.Add(36, 1));
    assert(!q.Acquire(healthy.turn, &healthy.event, wire::DATA, 36));
    assert(q.Finish(0, true) == &healthy.event && !slow.turn.queue);
    healthy.Drain(q, 36, false);
    healthy.Receive(36, true);
    slow.Drain(q, frame - 31, slow.tx.Available(frame));
    while (slow.tx.Available(frame)) {
        assert(slow.tx.Add(frame, 1));
        slow.Drain(q, frame, slow.tx.Available(frame));
    }
    assert(slow.tx.bytes == window && slow.tx.batches == window / frame);
    assert(!slow.tx.Add(36, 1) && !slow.tx.Credit(window + 1) && slow.tx.Credit(0));
    CheckIdle(q);

    // Repeatedly cycle the healthy window while the other flow has no
    // credit. Include both short frames and frames spanning two quanta.
    for (unsigned i = 0; i < 64; ++i) {
        const uint32_t size = i % 2 ? wire::BLOCK_LIMIT : 36;
        assert(healthy.tx.Add(size, 1));
        healthy.Drain(q, size, false);
        healthy.Receive(size, i == 63);
        assert(!slow.tx.Available(36) && !slow.tx.consumed && !slow.rx.bytes);
    }

    // The healthy stream has already issued a write. Cancellation must
    // wait for that block, then CLOSED may overtake the unfinished frame.
    assert(healthy.tx.Add(4096, 1));
    assert(q.Acquire(healthy.turn, &healthy.event, wire::DATA, 4096) == 4096);
    if (cancel) {
        constexpr uint32_t receipt = wire::HEADER + wire::CLOSED_BYTES;
        uint8_t body[wire::CLOSED_BYTES];
        wire::EncodeCancel(body, 23, 1);
        assert(wire::ValidCancel(body, wire::CANCEL_BYTES, 23));
        wire::EncodeClosed(body, 23, 1, 0);
        assert(!q.Acquire(slow.turn, &slow.event, wire::CLOSED, receipt));
        assert(q.Finish(64, true) == &slow.event);
        assert(!q.Acquire(healthy.turn, &healthy.event, wire::DATA, 4032));
        assert(q.Acquire(slow.turn, &slow.event, wire::CLOSED, receipt) == receipt);
        assert(q.Finish(receipt, false) == &healthy.event);
        assert(wire::ValidClosed(body, sizeof(body), 23, 1));
        assert(!wire::ValidClosed(body, sizeof(body), 24, 1));
        body[16] = 1;
        assert(!wire::ValidClosed(body, sizeof(body), 23, 1));
        assert(!slow.tx.consumed && !slow.rx.bytes && !Queue::Drop(slow.turn));
        healthy.Drain(q, 4032, false);
    } else {
        // The first cumulative credit can resume this flow without
        // disturbing the writing peer. A duplicate credit grants no bytes.
        do {
            slow.Receive(frame, false);
        } while (!slow.tx.Available(frame));
        const uint64_t credit = slow.tx.consumed;
        assert(slow.tx.Add(frame, 1) && slow.tx.Credit(credit));
        assert(slow.tx.bytes - slow.tx.consumed == window - credit + frame);
        assert(!q.Acquire(slow.turn, &slow.event, wire::DATA, frame));
        assert(q.Finish(4096, false) == &slow.event);
        slow.Drain(q, frame, false);
        while (slow.rx.bytes < slow.tx.bytes)
            slow.Receive(frame, slow.rx.bytes + frame == slow.tx.bytes);
        slow.Verify();
    }
    healthy.Receive(4096, true);
    healthy.Verify();
    CheckIdle(q);
}

int main()
{
    unsigned pairs = 0;
    for (uint32_t w = wire::MIN_WINDOW; w <= wire::MAX_WINDOW; w *= 2) {
        for (uint32_t f = wire::MIN_FRAME; f <= wire::BLOCK_LIMIT; f *= 2) {
            TestPause(w, f, false);
            TestPause(w, f, true);
            ++pairs;
        }
    }
    std::printf("PASS offline slow receiver window_frame_pairs=%u resume=%u cancel=%u "
        "healthy_frames_per_pause=64 quota_retry credit_replay closed_priority idle\n", pairs, pairs, pairs);
}
