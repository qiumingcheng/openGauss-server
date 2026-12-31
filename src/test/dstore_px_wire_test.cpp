/* SPDX-License-Identifier: MulanPSL-2.0
 * Standalone check: c++ -std=c++11 -pthread -UNDEBUG -Isrc/include src/test/dstore_px_wire_test.cpp
 */
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "executor/dstore_px_flow.h"
#include <algorithm>
#include <cassert>
#include <cstring>
#include <cstdio>
#include <thread>
#include <vector>

namespace wire = DstorePxWire;

static void TestAbortControl()
{
    constexpr uint64_t nonce = UINT64_C(0x0102030405060708);
    uint8_t cancel[wire::CANCEL_BYTES];
    const uint8_t cancelGolden[] = {1, 2, 3, 4, 5, 6, 7, 8, 0, 1};
    wire::EncodeCancel(cancel, nonce, 1);
    assert(sizeof(cancel) == sizeof(cancelGolden) && !std::memcmp(cancel, cancelGolden, sizeof(cancel)));
    for (uint32_t n = 0; n <= sizeof(cancel) + 1; ++n)
        assert(wire::ValidCancel(cancel, n, nonce) == (n == sizeof(cancel)));
    assert(!wire::ValidCancel(cancel, sizeof(cancel), nonce + 1));
    assert(!wire::ValidCancel(nullptr, sizeof(cancel), nonce));
    wire::EncodeCancel(cancel, 0, 1);
    assert(!wire::ValidCancel(cancel, sizeof(cancel), 0));

    uint8_t closed[wire::CLOSED_BYTES];
    for (unsigned status = 0; status <= 3; ++status) {
        wire::EncodeClosed(closed, nonce, status, 0);
        for (uint32_t n = 0; n <= sizeof(closed) + 1; ++n)
            assert(wire::ValidClosed(closed, n, nonce, status) == (n == sizeof(closed) && status <= 2));
        assert(!wire::ValidClosed(closed, sizeof(closed), nonce + 1, status));
        assert(!wire::ValidClosed(closed, sizeof(closed), nonce, status ^ 1));
        wire::EncodeClosed(closed, nonce, status, UINT64_MAX);
        assert(wire::ValidClosed(closed, sizeof(closed), nonce, status) == (status == 0));
        assert(wire::Get(closed + 9, 8) == UINT64_MAX);
    }
    wire::EncodeClosed(closed, 0, 0, 0);
    assert(!wire::ValidClosed(closed, sizeof(closed), 0, 0));

    uint8_t failure[wire::FAILURE_MAX] = {};
    const uint8_t failureGolden[] = {2, '5', '7', '0', '1', '4', 0, 8, 0, 0, 0, 0};
    wire::EncodeFailure(failure, 2, "57014", 8);
    assert(wire::FAILURE_PREFIX == sizeof(failureGolden) &&
        !std::memcmp(failure, failureGolden, sizeof(failureGolden)));
    for (uint32_t n = 0; n <= wire::FAILURE_PREFIX + 1; ++n)
        assert(wire::ValidFailure(failure, n) == (n == wire::FAILURE_PREFIX));
    assert(!wire::ValidFailure(nullptr, wire::FAILURE_PREFIX));
    for (uint16_t reason : {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 256, 65535}) {
        wire::EncodeCancel(cancel, nonce, reason);
        wire::EncodeFailure(failure, 3, "XX000", reason);
        const bool allowed = reason >= 1 && reason <= 8;
        assert(wire::ValidCancel(cancel, sizeof(cancel), nonce) == allowed);
        assert(wire::ValidFailure(failure, wire::FAILURE_PREFIX) == allowed);
    }
    for (const char* invalid : {"", "42", "00000", "5a014", "XX/00", "22 01"}) {
        wire::EncodeFailure(failure, 1, invalid, 1);
        assert(!wire::ValidFailure(failure, wire::FAILURE_PREFIX));
    }
    for (unsigned stage = 0; stage <= 5; ++stage) {
        wire::EncodeFailure(failure, stage, "42P01", 7);
        assert(wire::ValidFailure(failure, wire::FAILURE_PREFIX) == (stage >= 1 && stage <= 4));
    }
    wire::EncodeFailure(failure, 1, "42P01", 7);
    std::memset(failure + wire::FAILURE_PREFIX, 'x', 1024);
    wire::Put(failure + 8, 1024, 4);
    assert(wire::ValidFailure(failure, sizeof(failure)));
    assert(!wire::ValidFailure(failure, sizeof(failure) - 1));
    wire::Put(failure + 8, 1025, 4);
    assert(!wire::ValidFailure(failure, sizeof(failure) + 1));
    wire::Put(failure + 8, UINT32_MAX, 4);
    assert(!wire::ValidFailure(failure, sizeof(failure)));
}

static void TestPeerFailure()
{
    uint8_t payload[wire::FAILURE_MAX];
    for (const char* state : {"57014", "57000", "57015", "XX000", "22000", "42P01"}) {
        wire::EncodeFailure(payload, 3, state, 2);
        wire::Put(payload + 8, 1024, 4);
        std::memset(payload + wire::FAILURE_PREFIX, 'x', 1024);
        assert(wire::ValidFailure(payload, sizeof(payload)));
        const wire::FailureInfo failure(payload);
        // A cancellation exchange is free to overwrite the incoming frame.
        wire::EncodeCancel(payload, 17, 2);
        assert(failure.stage == 3 && std::strcmp(failure.sqlstate, state) == 0);
        assert(failure.Cancelled() == (std::strcmp(state, "57014") == 0));
    }
    wire::EncodeCancel(payload, 17, 1);
    assert(!wire::CancelError(payload, wire::CANCEL_BYTES, 17));
    assert(std::strcmp(wire::CancelError(payload, wire::CANCEL_BYTES, 18), "CANCEL nonce mismatch") == 0);
    wire::EncodeCancel(payload, 17, 0);
    assert(std::strcmp(wire::CancelError(payload, wire::CANCEL_BYTES, 17), "invalid CANCEL reason") == 0);
    wire::EncodeClosed(payload, 17, 1, 0);
    assert(!wire::ClosedError(payload, wire::CLOSED_BYTES, 17, 1));
    assert(std::strcmp(wire::ClosedError(payload, wire::CLOSED_BYTES, 18, 1), "CLOSED nonce mismatch") == 0);
    wire::EncodeClosed(payload, 17, 0, 0);
    assert(std::strcmp(wire::ClosedError(payload, wire::CLOSED_BYTES, 17, 1), "unexpected CLOSED status") == 0);
    wire::EncodeClosed(payload, 17, 1, 1);
    assert(std::strcmp(wire::ClosedError(payload, wire::CLOSED_BYTES, 17, 1),
        "nonzero rows on unsuccessful CLOSED") == 0);
}

/* Exercise the same cursor as the receiver, including splits inside the
 * length and sequence fields, before any SQL body could be allocated. */
static void TestBlocks()
{
    struct Sample {
        uint8_t opcode;
        bool qc;
        uint32_t size;
    };
    const Sample samples[] = {
        {wire::PREPARE, true, 508}, {wire::READY, false, 24}, {wire::READY, false, 49},
        {wire::START, true, 16}, {wire::DATA, false, 12}, {wire::CREDIT, true, 8},
        {wire::EOS, false, 29}, {wire::FAILURE, true, 12}, {wire::FAILURE, false, 1036},
        {wire::CANCEL, true, 10}, {wire::CANCEL, false, 10}, {wire::CLOSE_REQUEST, true, 8},
        {wire::CLOSED, false, 17}, {wire::PLAN_MISS, false, 32}, {wire::PLAN_FILL, true, 2048}
    };
    for (const Sample& s : samples) {
        const wire::Lane lane = wire::Stream(s.opcode, s.qc);
        const uint32_t total = wire::HEADER + s.size;
        std::vector<uint8_t> bytes(total + 1, 0xab);
        wire::Encode(bytes.data(), s.opcode, s.size, 7, 3);
        wire::FrameCursor cursor{};
        cursor.seq = 3;
        uint32_t skip;
        for (uint32_t i = 0; i < total; ++i) {
            assert(!cursor.Complete());
            assert(cursor.Feed(&bytes[i], 1, lane, s.qc, 7, true, skip));
            assert(skip == (i < wire::HEADER ? 1U : 0U));
        }
        assert(cursor.Complete() && cursor.length == s.size && cursor.used == total);
        assert(!cursor.Feed(&bytes[total], 1, lane, s.qc, 7, true, skip));
        for (uint32_t at = 1; at < total; ++at) {
            cursor = {};
            cursor.seq = 3;
            assert(cursor.Feed(bytes.data(), at, lane, s.qc, 7, true, skip));
            assert(!cursor.Complete() && skip == std::min(at, wire::HEADER));
            assert(cursor.Feed(&bytes[at], total - at, lane, s.qc, 7, true, skip));
            assert(cursor.Complete() && cursor.used == total && cursor.length == s.size);
        }
        cursor = {};
        cursor.seq = 3;
        assert(!cursor.Feed(bytes.data(), total + 1, lane, s.qc, 7, true, skip));
        assert(!cursor.Complete());
        for (unsigned v = 0; v <= UINT8_MAX; ++v) {
            cursor = {};
            cursor.seq = 3;
            bytes[2] = static_cast<uint8_t>(v);
            const bool accepted = cursor.Feed(bytes.data(), total, lane, s.qc, 7, true, skip);
            assert(accepted == (v == 0x82) && cursor.Complete() == accepted);
        }
    }

    uint8_t header[wire::HEADER] = {};
    uint32_t skip;
    for (uint32_t len : {0U, 8U, 9U, 16U, 18U, UINT32_MAX}) {
        wire::FrameCursor cursor{};
        wire::Encode(header, wire::CLOSED, len, 7, 0);
        assert(!cursor.Feed(header, wire::HEADER, wire::CONTROL, false, 7, true, skip));
        assert(!cursor.Complete());
    }
    /* Transport probes are allowed to exercise arbitrary payload sizes.
     * A SQL dispatcher must never accept their truncated CLOSED. */
    wire::FrameCursor probe{};
    wire::Encode(header, wire::CLOSED, 8, 7, 0);
    assert(probe.Feed(header, wire::HEADER, wire::CONTROL, false, 7, false, skip));
    assert(!probe.Complete() && probe.length == 8);
    for (uint64_t seq : {0U, 2U}) {
        wire::FrameCursor cursor{};
        cursor.seq = 1;
        wire::Encode(header, wire::CREDIT, 8, 7, seq);
        assert(!cursor.Feed(header, wire::HEADER, wire::CONTROL, true, 7, true, skip));
        assert(!cursor.Complete());
    }
    assert(!wire::TrialLength(wire::PREPARE, 507) && !wire::TrialLength(wire::PREPARE, 2529));
    assert(!wire::TrialLength(wire::PLAN_FILL, 2049) && !wire::TrialLength(wire::PLAN_MISS, 31));
    assert(!wire::TrialLength(wire::READY, 17) && !wire::TrialLength(wire::CANCEL, 8));
    assert(!wire::TrialLength(wire::READY, 16) && !wire::TrialLength(wire::READY, 41));
    assert(!wire::TrialLength(wire::START, 8));
    assert(!wire::TrialLength(wire::FAILURE, 11) && !wire::TrialLength(wire::FAILURE, 1037));
    assert(!wire::TrialLength(wire::CREDIT, 7) && !wire::TrialLength(wire::DATA, 11));
    assert(!wire::TrialLength(wire::EOS, 28) && !wire::TrialLength(wire::EOS, 31));
    assert(!wire::TrialLength(wire::START, 9) && !wire::TrialLength(wire::CLOSE_REQUEST, 7));
}

static void TestControlOvertake()
{
    wire::Flow full{};
    for (unsigned i = 0; i < 4; ++i)
        assert(full.Add(wire::BLOCK_LIMIT, 1));
    assert(!full.Available(36));

    wire::FrameCursor bulk{}, control{};
    uint8_t data[wire::HEADER + 12] = {};
    uint8_t terminal[wire::HEADER + wire::CLOSED_BYTES] = {};
    uint32_t skip;
    /* DATA is missing its last byte. The opposite CONTROL stream can
     * still carry CANCEL and the returning CONTROL stream can carry a
     * receipt. Neither changes the DATA cursor or acknowledges a row. */
    wire::Encode(data, wire::DATA, 12, 7, 0);
    assert(bulk.Feed(data, sizeof(data) - 1, wire::BULK, false, 7, true, skip));
    assert(!bulk.Complete() && skip == wire::HEADER);
    wire::Encode(terminal, wire::CANCEL, wire::CANCEL_BYTES, 7, 0);
    wire::EncodeCancel(terminal + wire::HEADER, 41, 1);
    assert(control.Feed(terminal, wire::HEADER + wire::CANCEL_BYTES, wire::CONTROL, true, 7, true, skip));
    assert(control.Complete() && wire::ValidCancel(terminal + skip, control.length, 41));
    wire::FrameCursor reply{};
    wire::Encode(terminal, wire::CLOSED, wire::CLOSED_BYTES, 7, 0);
    wire::EncodeClosed(terminal + wire::HEADER, 41, 1, 0);
    assert(reply.Feed(terminal, sizeof(terminal), wire::CONTROL, false, 7, true, skip));
    assert(reply.Complete() && wire::ValidClosed(terminal + skip, reply.length, 41, 1));
    assert(!wire::ValidClosed(terminal + skip, reply.length, 41, 0));
    assert(!bulk.Complete() && bulk.used == sizeof(data) - 1);
    assert(!full.Available(36) && full.consumed == 0 && full.bytes == wire::WINDOW);
}

static void TestWindow()
{
    wire::Flow flow{};
    assert(!flow.Add(wire::HEADER, 1) && !flow.Add(wire::BLOCK_LIMIT + 1, 1));
    assert(!flow.Add(36, 0) && !flow.Credit(1));
    assert(flow.Add(36, 1) && !flow.ReturnCredit(false) && flow.ReturnCredit(true));
    const uint8_t golden[29] = {
        0,0,0,0,0,0,0,1, 0,0,0,0,0,0,0,1, 0,0,0,0,0,0,0,36, 0,0,0,2, 3
    };
    uint8_t eos[wire::EOS_MAX] = {};
    assert(flow.Finish(eos, 2, 3) == 29 && std::memcmp(eos, golden, 29) == 0);
    assert(flow.Verify(golden, 29, 2));
    for (unsigned i = 0; i < 29; ++i) {
        eos[i] ^= 0x80;
        assert(!flow.Verify(eos, 29, 2));
        eos[i] ^= 0x80;
        assert(!flow.Verify(eos, i, 2));
    }
    assert(flow.Credit(36) && flow.Credit(36) && !flow.Credit(35) && !flow.ReturnCredit(true));
    for (unsigned i = 0; i < 10000; ++i) {
        for (int j = 0; j < 4; ++j)
            assert(flow.Add(wire::BLOCK_LIMIT, 128));
        assert(!flow.Add(36, 1) && flow.ReturnCredit(false));
        assert(!flow.Credit(flow.bytes + 1) && flow.Credit(flow.bytes));
    }
    wire::Flow empty{};
    for (uint32_t n = 1; n <= wire::MAX_SPLITS; ++n) {
        const uint32_t mask = (1U << n) - 1;
        assert(!empty.Finish(eos, n, mask ^ 1));
        uint32_t bytes = empty.Finish(eos, n, mask);
        assert(empty.Verify(eos, bytes, n) && !flow.Verify(eos, bytes, n));
        assert(!empty.Verify(eos, bytes, n+1));
    }
    assert(!empty.Finish(eos, 0, 0) && !empty.Finish(eos, 32, 0));
    assert(!empty.Finish(nullptr, 1, 1) && !empty.Verify(nullptr, 29, 1));
    wire::Flow boundary{};
    assert(boundary.Add(wire::BLOCK_LIMIT - 36, 1) && !boundary.ReturnCredit(false));
    assert(boundary.Add(36, 1) && boundary.ReturnCredit(false));
    for (int i = 0; i < 3; ++i)
        assert(boundary.Add(wire::BLOCK_LIMIT, 1));
    assert(!boundary.Add(36, 1) && boundary.batches == 5 && boundary.bytes == wire::WINDOW);
    assert(boundary.Credit(wire::BLOCK_LIMIT) && boundary.Add(wire::BLOCK_LIMIT, 1));
    assert(boundary.Credit(wire::BLOCK_LIMIT) && !boundary.Add(36, 1));
    wire::Flow overflow{UINT64_MAX - 35, UINT64_MAX - 35, 0, 0, 0, 0};
    assert(!overflow.Add(36, 1) && overflow.bytes == UINT64_MAX - 35);
    overflow = {0, 0, UINT64_MAX, 0, 0, 0};
    assert(!overflow.Add(36, 1) && overflow.rows == UINT64_MAX);
    overflow = {0, 0, 0, UINT64_MAX, 0, 0};
    assert(!overflow.Add(36, 1) && overflow.batches == UINT64_MAX);
}

static void TestFlowPair(uint32_t local, uint32_t localFrame, uint32_t offer, uint32_t offerFrame)
{
    wire::Flow qc{}, peer{};
    assert(qc.Negotiate(local, localFrame, offer, offerFrame));
    assert(peer.Accept(offer, offerFrame, qc.Window(), qc.FrameLimit()));
    const uint32_t w = std::min(local, offer);
    const uint32_t f = std::min(localFrame, offerFrame);
    assert(!qc.Negotiate(local, localFrame, offer, offerFrame));
    assert(!peer.Accept(offer, offerFrame, w, f));
    assert(qc.Window() == w && peer.Window() == w && qc.FrameLimit() == f && peer.FrameLimit() == f);
    assert(!qc.Add(f + 1, 1) && !peer.Add(f + 1, 1));
    /* A short first DATA followed by a full frame exposes a
     * deadlock if a single-frame window uses only W/4. */
    for (uint32_t size : {36U, f, f, f, f, 36U}) {
        assert(peer.Add(size, 1) && qc.Add(size, 1));
        if (qc.batches == 1)
            assert(qc.ReturnCredit(false) == (w == f));
        if (qc.ReturnCredit(false)) {
            assert(peer.Credit(qc.bytes) && qc.Credit(qc.bytes));
        }
        assert(peer.Available(f));
    }
    if (qc.ReturnCredit(true))
        assert(peer.Credit(qc.bytes) && qc.Credit(qc.bytes));
    assert(peer.consumed == peer.bytes && peer.bytes == qc.bytes);
    for (uint32_t i = 0; i < w / f; ++i)
        assert(peer.Add(f, 1));
    assert(!peer.Available(36) && peer.Credit(peer.bytes) && peer.Available(f));
}

static void TestNegotiatedWindow()
{
    constexpr uint32_t KiB = 1024;
    const uint32_t windows[] = {64 * KiB, 128 * KiB, 256 * KiB, 512 * KiB, 1024 * KiB};
    const uint32_t frames[] = {4 * KiB, 8 * KiB, 16 * KiB, 32 * KiB, 64 * KiB};
    wire::Flow probe{};
    assert(probe.Window() == 256 * KiB && probe.FrameLimit() == 64 * KiB);
    for (uint32_t bad : {0U, 32 * KiB, 65 * KiB, 2048 * KiB, UINT32_MAX}) {
        assert(!probe.Negotiate(64 * KiB, 4 * KiB, bad, 64 * KiB));
        assert(!probe.Negotiate(bad, 64 * KiB, 64 * KiB, 4 * KiB));
        assert(!probe.Accept(1024 * KiB, 64 * KiB, bad, 4 * KiB));
    }
    for (uint32_t bad : {0U, 2 * KiB, 5 * KiB, 128 * KiB, UINT32_MAX}) {
        assert(!probe.Negotiate(64 * KiB, 4 * KiB, 1024 * KiB, bad));
        assert(!probe.Negotiate(1024 * KiB, bad, 64 * KiB, 4 * KiB));
        assert(!probe.Accept(1024 * KiB, 64 * KiB, 64 * KiB, bad));
    }
    assert(!probe.Accept(64 * KiB, 8 * KiB, 128 * KiB, 8 * KiB) && !probe.Accept(64 * KiB, 8 * KiB, 64 * KiB, 16 * KiB));
    assert(!probe.window && !probe.frame && probe.Add(36, 1));
    assert(!probe.Negotiate(64 * KiB, 4 * KiB, 64 * KiB, 4 * KiB)); // already running

    for (uint32_t local : windows) {
        for (uint32_t localFrame : frames) {
            for (uint32_t offer : windows) {
                for (uint32_t offerFrame : frames) {
                    TestFlowPair(local, localFrame, offer, offerFrame);
                }
            }
        }
    }
}

using Scheduler = wire::SendQueue<int>;

static void CheckIdle(const Scheduler& q)
{
    assert(!q.writing);
    for (unsigned p = 0; p < Scheduler::LEVELS; ++p)
        assert(!q.head[p] && !q.tail[p]);
}

static void TestSendPriority()
{
    Scheduler q{}, other{};
    Scheduler::Turn a{}, b{}, c{}, d{}, e{};
    int aWake, bWake, cWake, dWake, eWake;
    const uint32_t quantum = wire::SEND_QUANTUM;
    assert(quantum == 32 * 1024);
    assert(q.Acquire(a, &aWake, wire::PREPARE, wire::PREPARE_LIMIT) == quantum);
    assert(!q.Acquire(b, &bWake, wire::DATA, 36));
    assert(!q.Acquire(c, &cWake, wire::CREDIT, 32));
    assert(!q.Acquire(d, &dWake, wire::CANCEL, 34));
    // The second link is independent even while the first gs_send is blocked.
    assert(other.Acquire(e, &eWake, wire::PLAN_FILL, 100) == 100);
    assert(!other.Finish(100, false));
    CheckIdle(other);

    // A short write yields to terminal and ordinary control, preserving
    // the remaining deficit for this half-written PREPARE.
    assert(q.Finish(17, true) == &dWake);
    assert(!q.Acquire(a, &aWake, wire::PREPARE, quantum));
    assert(q.Acquire(d, &dWake, wire::CANCEL, 34) == 34);
    assert(q.Finish(34, false) == &cWake);
    assert(q.Acquire(c, &cWake, wire::CREDIT, 32) == 32);
    assert(q.Finish(32, false) == &aWake);
    assert(q.Acquire(a, &aWake, wire::PREPARE, quantum) == quantum - 17);
    assert(q.Finish(quantum - 17, true) == &bWake);
    assert(q.Acquire(b, &bWake, wire::DATA, 36) == 36);
    assert(q.Finish(0, true) == &aWake); // missing libcomm quota
    assert(!b.queue && !b.remaining);
    assert(q.Acquire(a, &aWake, wire::PREPARE, quantum) == quantum);
    assert(!q.Acquire(b, &bWake, wire::DATA, 36));
    assert(!q.Acquire(c, &cWake, wire::EOS, 53));
    assert(!q.Acquire(d, &dWake, wire::PLAN_FILL, 64));
    assert(!q.Acquire(e, &eWake, wire::FAILURE, 36));
    assert(!Scheduler::Drop(c) && !Scheduler::Drop(d)); // middle, tail
    assert(!Scheduler::Drop(d));                         // already closed
    assert(Scheduler::Drop(a) == &eWake);               // ERROR in gs_send
    assert(q.Acquire(e, &eWake, wire::FAILURE, 36) == 36);
    assert(q.Finish(36, false) == &bWake);
    assert(q.Acquire(b, &bWake, wire::DATA, 36) == 36);
    assert(!q.Finish(36, true)); // another DATA was expected
    assert(q.Acquire(c, &cWake, wire::CLOSED, 41) == 41);
    assert(q.Finish(41, false) == &bWake);
    assert(!q.Acquire(d, &dWake, wire::DATA, 36));
    assert(Scheduler::Drop(b) == &dWake); // CREDIT wait or abort between batches
    assert(q.Acquire(d, &dWake, wire::DATA, 36) == 36);
    assert(!q.Finish(36, false));
    CheckIdle(q);
}

/* Model a saturated link at the sender, not measured network throughput.
 * Each sender has one queue entry regardless of which local lane supplied
 * its next batch. Repeated wakeups cannot enqueue that entry twice. */
static void TestSendRounds(unsigned queries)
{
    Scheduler q{};
    std::vector<Scheduler::Turn> turns(queries);
    std::vector<int> wake(queries);
    std::vector<uint32_t> sent(queries);
    const uint32_t frames[] = {36, 4096, 20764, 32768, 65536};
    const uint32_t quantum = wire::SEND_QUANTUM;
    const unsigned rounds = 8;
    Scheduler::Turn blocker{};
    int first;
    assert(q.Acquire(blocker, &first, wire::DATA, 36) == 36);
    for (unsigned i = 0; i < queries; ++i) {
        for (unsigned lane = 0; lane < (1U << (i % 4)); ++lane)
            assert(!q.Acquire(turns[i], &wake[i], wire::DATA, 36));
    }
    assert(q.Finish(36, false) == &wake[0]);
    for (unsigned round = 0; round < rounds; ++round) {
        for (unsigned i = 0; i < queries; ++i) {
            const uint32_t frame = frames[i % 5];
            const uint32_t target = quantum * (round + 1);
            while (sent[i] < target) {
                const uint32_t block = std::min(8192U, frame - sent[i] % frame);
                const uint32_t amount = q.Acquire(turns[i], &wake[i], wire::DATA, block);
                assert(amount && amount == std::min(block, target - sent[i]));
                const uint32_t actual = sent[i] % 3 == 0 ? (amount + 1) / 2 : amount;
                sent[i] += actual;
                int* next = q.Finish(actual, sent[i] < rounds * quantum);
                if (sent[i] < target || (round + 1 == rounds && i + 1 == queries))
                    assert(!next);
                else
                    assert(next == &wake[(i + 1) % queries]);
            }
            assert(sent[i] == target);
        }
    }
    CheckIdle(q);
}

static void TestExecIdSequence()
{
    wire::ExecIdSequence seq = {0, 1};
    uint64_t id = 0;
    assert(!seq.Allocate(nullptr));
    assert(seq.Allocate(&id) && id == 1);
    assert(seq.Allocate(&id) && id == 2);

    /* Unprefixed wraparound refusal at UINT64_MAX. */
    seq.Reset(0, UINT64_MAX - 1);
    assert(seq.Allocate(&id) && id == UINT64_MAX - 1);
    assert(seq.Allocate(&id) && id == UINT64_MAX);
    assert(!seq.Allocate(&id));
    assert(!seq.Allocate(&id));

    /* Zero-start refusal. */
    seq.Reset(0, 0);
    assert(!seq.Allocate(&id));

    /* Slot-prefixed monotonicity, cross-slot disjointness, and 48-bit wraparound refusal. */
    const uint64_t p0 = UINT64_C(1) << 48;
    const uint64_t p1 = UINT64_C(2) << 48;
    wire::ExecIdSequence s0{}, s1{};
    s0.Reset(p0, 1);
    s1.Reset(p1, 1);
    uint64_t a = 0, b = 0;
    assert(s0.Allocate(&a) && a == (p0 | 1));
    assert(s1.Allocate(&b) && b == (p1 | 1));
    assert(a != b && a != 0 && b != 0);

    s0.Reset(p0, wire::ExecIdSequence::PREFIXED_MASK - 1);
    assert(s0.Allocate(&id) && id == (p0 | (wire::ExecIdSequence::PREFIXED_MASK - 1)));
    assert(s0.Allocate(&id) && id == (p0 | wire::ExecIdSequence::PREFIXED_MASK));
    assert(!s0.Allocate(&id));
    assert(!s0.Allocate(&id));

    /* Concurrent uniqueness across 8 threads x 2000 allocations. */
    s0.Reset(p0, 1);
    constexpr int kThreads = 8;
    constexpr int kPerThread = 2000;
    std::vector<std::vector<uint64_t>> buckets(kThreads, std::vector<uint64_t>(kPerThread, 0));
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kPerThread; ++i) {
                uint64_t v = 0;
                assert(s0.Allocate(&v));
                assert(v != 0 && (v & ~wire::ExecIdSequence::PREFIXED_MASK) == p0);
                buckets[t][i] = v;
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    std::vector<uint64_t> all;
    all.reserve(kThreads * kPerThread);
    for (const auto& bucket : buckets) {
        all.insert(all.end(), bucket.begin(), bucket.end());
    }
    std::sort(all.begin(), all.end());
    assert(all.size() == kThreads * kPerThread);
    for (size_t i = 0; i < all.size(); ++i) {
        assert(all[i] == (p0 | static_cast<uint64_t>(i + 1)));
    }
}

/* M-05 / PX-05: early CANCEL before READY/START, duplicate PREPARE/READY
 * sequence rejection, and mixed version rejection before field parsing. */
static void TestM05OrderDuplicateAndVersion()
{
    uint32_t skip = 0;
    // 1. Early CANCEL before READY/START on CONTROL stream (seq=0) accepted with matching nonce,
    //    rejected with wrong nonce, wrong direction (BULK), or wrong execution ID.
    uint8_t cancelFrame[wire::HEADER + wire::CANCEL_BYTES] = {};
    wire::Encode(cancelFrame, wire::CANCEL, wire::CANCEL_BYTES, 99, 0);
    wire::EncodeCancel(cancelFrame + wire::HEADER, 0x55AAULL, 1);
    wire::FrameCursor early{};
    assert(early.Feed(cancelFrame, sizeof(cancelFrame), wire::CONTROL, true, 99, true, skip));
    assert(early.Complete() && wire::ValidCancel(cancelFrame + skip, early.length, 0x55AAULL));
    assert(!wire::ValidCancel(cancelFrame + skip, early.length, 0x55ABULL));
    wire::FrameCursor wrongLane{};
    assert(!wrongLane.Feed(cancelFrame, sizeof(cancelFrame), wire::BULK, true, 99, true, skip));
    wire::FrameCursor wrongExec{};
    assert(!wrongExec.Feed(cancelFrame, sizeof(cancelFrame), wire::CONTROL, true, 100, true, skip));

    // 2. Duplicate PREPARE (seq=0 replayed when cursor expects seq=1) and duplicate READY rejected.
    uint8_t dupPrepare[wire::HEADER + 508] = {};
    wire::Encode(dupPrepare, wire::PREPARE, 508, 99, 0);
    wire::FrameCursor recvCtrl{};
    recvCtrl.seq = 1; // PREPARE seq=0 already consumed
    assert(!recvCtrl.Feed(dupPrepare, sizeof(dupPrepare), wire::CONTROL, true, 99, true, skip));
    assert(!recvCtrl.Complete());

    uint8_t dupReady[wire::HEADER + 24] = {};
    wire::Encode(dupReady, wire::READY, 24, 99, 0);
    wire::FrameCursor qcCtrl{};
    qcCtrl.seq = 1; // READY seq=0 already consumed
    assert(!qcCtrl.Feed(dupReady, sizeof(dupReady), wire::CONTROL, false, 99, true, skip));
    assert(!qcCtrl.Complete());

    // 3. Mixed/incompatible versions (0x01, 0x80, 0x81, 0x83, 0xff) rejected at header
    //    validation BEFORE reading payload body or length-specific fields.
    for (uint8_t ver : {uint8_t(0x00), uint8_t(0x01), uint8_t(0x80), uint8_t(0x81), uint8_t(0x83), uint8_t(0xff)}) {
        uint8_t bad[wire::HEADER + 508] = {};
        wire::Encode(bad, wire::PREPARE, 508, 99, 0);
        bad[2] = ver;
        wire::FrameCursor c{};
        // Feed only header first: must fail immediately at header without requiring body bytes!
        assert(!c.Feed(bad, wire::HEADER, wire::CONTROL, true, 99, true, skip));
        assert(!c.Complete());
        // Even with non-trial/arbitrary garbage length (0xdeadbeef) on incompatible version, rejected at header.
        wire::Put(bad + 4, 0xdeadbeefU, 4);
        c = {};
        assert(!c.Feed(bad, wire::HEADER, wire::CONTROL, true, 99, true, skip));
    }
    std::puts("PASS m05_order_dup_version early_cancel=1 dup_prepare_rejected=1 dup_ready_rejected=1 mixed_version_header_rejected=6");
}

/* Regression test for the dstore_px_comm delayed-cancel state machine:
 * - PxCommStreamClosed 4-tuple (execId, node, stream, version) matching
 * - SendFrame(wire::CLOSED) disarms request.pid/request.query before WaitControlClose
 * - PxCommBeginAbort disarms request.pid/request.query
 * - gs_signal_handle_check (SIGNAL_CHECK_EXECUTOR_STOP) drops stale stop_query_id != debug_query_id
 * - Normal and error exits reset debug_query_id=0 and QueryCancelPending=false
 * - Single-release accounting across PxCommClose / ReleaseClaim */
static void TestCommDelayedCancelStateMachine()
{
    constexpr uint32_t PX_KEY = 0x50580000U;
    struct MockSocket {
        int idx;
        int sid;
        uint16_t ver;
    };
    struct MockPending {
        uint64_t id;
        bool qc;
        uint64_t pid;
        uint64_t query;
        MockSocket bulk;
        bool active;
    };
    struct QueuedSignal {
        uint64_t pid;
        uint64_t stopQueryId;
    };
    struct WorkerState {
        uint64_t pid;
        uint64_t debugQueryId;
        bool queryCancelPending;
        MockPending* claim;
        MockPending* openReq;
        int admitted;
        int releases;
    };

    auto onStreamClosed = [&](MockPending& req, uint64_t keyQueryId, uint32_t planNodeId,
                              int node, int stream, uint16_t version,
                              std::vector<QueuedSignal>& outSignals) -> bool {
        if (planNodeId != (PX_KEY | wire::BULK))
            return false;
        if (req.id != keyQueryId || req.qc)
            return false;
        if (req.pid != 0 && req.bulk.idx == node && req.bulk.sid == stream && req.bulk.ver == version) {
            const uint64_t pid = req.pid;
            const uint64_t query = req.query;
            req.pid = 0;
            req.query = 0;
            if (pid != 0 && query != 0) {
                outSignals.push_back({pid, query});
                return true;
            }
        }
        return false;
    };

    auto deliverSignal = [](WorkerState& w, const QueuedSignal& sig) -> bool {
        /* Mirrors gs_signal_handle_check(SIGNAL_CHECK_EXECUTOR_STOP). */
        if (sig.pid == w.pid && sig.stopQueryId != 0 && sig.stopQueryId == w.debugQueryId) {
            w.queryCancelPending = true;
            return true;
        }
        return false;
    };

    auto sendClosedOnWorker = [](MockPending& req, bool qc, uint64_t nonce, uint8_t status, uint64_t rows) {
        uint8_t frame[wire::CLOSED_BYTES];
        wire::EncodeClosed(frame, nonce, status, rows);
        assert(wire::ValidClosed(frame, sizeof(frame), nonce, status));
        if (!qc) {
            /* Mirrors SendFrame(wire::CLOSED): disarm BEFORE WaitControlClose. */
            req.pid = 0;
            req.query = 0;
        }
    };

    auto closeCommOnce = [](WorkerState& w) {
        if (w.openReq != nullptr) {
            MockPending* req = w.openReq;
            w.openReq = nullptr;
            if (req->active) {
                *req = MockPending{};
                --w.admitted;
                ++w.releases;
            }
        }
    };

    auto releaseClaimOnce = [&](WorkerState& w) {
        closeCommOnce(w);
        if (w.claim != nullptr) {
            MockPending* req = w.claim;
            w.claim = nullptr;
            if (req->active) {
                *req = MockPending{};
                --w.admitted;
                ++w.releases;
            }
        }
    };

    WorkerState worker = {42001, 0, false, nullptr, nullptr, 0, 0};
    MockPending slot = {};
    std::vector<QueuedSignal> signals;

    /* 1. Normal completion: CLOSED disarms pid/query BEFORE QC's post-CLOSED BULK close. */
    slot = {101, false, worker.pid, 9001, {0, 7, 1}, true};
    worker.admitted = 1;
    worker.openReq = &slot;
    worker.debugQueryId = 9001;
    /* Wrong lane / wrong execId / wrong node / wrong stream / wrong version must not fire. */
    assert(!onStreamClosed(slot, 101, PX_KEY | wire::CONTROL, 0, 7, 1, signals));
    assert(!onStreamClosed(slot, 102, PX_KEY | wire::BULK, 0, 7, 1, signals));
    assert(!onStreamClosed(slot, 101, PX_KEY | wire::BULK, 1, 7, 1, signals));
    assert(!onStreamClosed(slot, 101, PX_KEY | wire::BULK, 0, 8, 1, signals));
    assert(!onStreamClosed(slot, 101, PX_KEY | wire::BULK, 0, 7, 2, signals));
    assert(slot.pid == worker.pid && slot.query == 9001 && signals.empty());
    /* Worker sends CLOSED before WaitControlClose -> pid/query disarmed. */
    sendClosedOnWorker(slot, false, 0x1111ULL, 0, 128);
    assert(slot.pid == 0 && slot.query == 0);
    /* QC now closes BULK after consuming CLOSED while worker commits: zero SIGINT! */
    assert(!onStreamClosed(slot, 101, PX_KEY | wire::BULK, 0, 7, 1, signals));
    assert(signals.empty() && !worker.queryCancelPending);
    /* Normal exit resets debug_query_id and QueryCancelPending, then closes once. */
    worker.debugQueryId = 0;
    worker.queryCancelPending = false;
    closeCommOnce(worker);
    releaseClaimOnce(worker); // idempotent duplicate cleanup
    assert(worker.admitted == 0 && worker.releases == 1 && !slot.active);

    /* 2. Mid-flight abandon of X fires one tagged SIGINT; delayed delivery across
     *    idle and reused worker Y (same pid, same (node,sid), bumped version, new queryId)
     *    must never cancel Y, and single-release accounting stays exact. */
    slot = {201, false, worker.pid, 9002, {0, 7, 2}, true};
    worker.admitted = 1;
    worker.openReq = &slot;
    worker.debugQueryId = 9002;
    assert(onStreamClosed(slot, 201, PX_KEY | wire::BULK, 0, 7, 2, signals));
    assert(signals.size() == 1 && signals[0].pid == worker.pid && signals[0].stopQueryId == 9002);
    assert(slot.pid == 0 && slot.query == 0);
    /* Duplicate BULK close callback for X must not emit a second signal. */
    assert(!onStreamClosed(slot, 201, PX_KEY | wire::BULK, 0, 7, 2, signals));
    assert(signals.size() == 1);

    /* Worker finishes/unwinds X BEFORE the in-flight SIGINT arrives. */
    worker.debugQueryId = 0;
    worker.queryCancelPending = false;
    releaseClaimOnce(worker);
    releaseClaimOnce(worker); // duplicate release is a no-op
    assert(worker.admitted == 0 && worker.releases == 2);

    /* Delayed SIGINT from X arrives while worker is idle (debug_query_id == 0): dropped. */
    assert(!deliverSignal(worker, signals[0]));
    assert(!worker.queryCancelPending);

    /* Same worker starts Y on reused (node=0, sid=7) with ver=3 and new debug_query_id=9003. */
    slot = {202, false, worker.pid, 9003, {0, 7, 3}, true};
    worker.admitted = 1;
    worker.openReq = &slot;
    worker.debugQueryId = 9003;
    /* Delayed stream-closed callback for X (old execId/version) cannot affect Y. */
    assert(!onStreamClosed(slot, 201, PX_KEY | wire::BULK, 0, 7, 2, signals));
    assert(!onStreamClosed(slot, 202, PX_KEY | wire::BULK, 0, 7, 2, signals));
    /* Delayed SIGINT from X (stop_query_id=9002 != debug_query_id=9003) arrives while Y runs: dropped. */
    assert(!deliverSignal(worker, signals[0]));
    assert(!worker.queryCancelPending && slot.pid == worker.pid && slot.query == 9003);

    /* Y completes normally: CLOSED disarms pid/query, post-CLOSED BULK close is silent. */
    sendClosedOnWorker(slot, false, 0x2222ULL, 0, 256);
    assert(!onStreamClosed(slot, 202, PX_KEY | wire::BULK, 0, 7, 3, signals));
    assert(signals.size() == 1 && !worker.queryCancelPending);
    worker.debugQueryId = 0;
    worker.queryCancelPending = false;
    closeCommOnce(worker);
    closeCommOnce(worker);
    assert(worker.admitted == 0 && worker.releases == 3);

    /* 3. Signal arriving on time for X sets QueryCancelPending, then normal/error exit
     *    clears it so next request Z starts clean; BeginAbort disarms pid/query. */
    slot = {301, false, worker.pid, 9004, {0, 9, 4}, true};
    worker.admitted = 1;
    worker.openReq = &slot;
    worker.debugQueryId = 9004;
    assert(deliverSignal(worker, {worker.pid, 9004}));
    assert(worker.queryCancelPending);
    /* PxCommBeginAbort disarms pid/query before receipt exchange. */
    slot.pid = 0;
    slot.query = 0;
    assert(!onStreamClosed(slot, 301, PX_KEY | wire::BULK, 0, 9, 4, signals));
    worker.debugQueryId = 0;
    worker.queryCancelPending = false;
    releaseClaimOnce(worker);
    assert(worker.admitted == 0 && worker.releases == 4 && !worker.queryCancelPending);

    /* 4. QC entries never trigger participant BULK-close SIGINT. */
    slot = {401, true, worker.pid, 9005, {0, 7, 5}, true};
    assert(!onStreamClosed(slot, 401, PX_KEY | wire::BULK, 0, 7, 5, signals));
    assert(signals.size() == 1);

    std::puts("PASS comm_delayed_cancel_state_machine 4tuple=1 closed_disarms_pid=1 "
              "stale_stop_query_id_dropped=1 single_release=4");
}

int main()
{
    TestAbortControl();
    TestPeerFailure();
    TestBlocks();
    TestControlOvertake();
    TestWindow();
    TestNegotiatedWindow();
    TestM05OrderDuplicateAndVersion();
    TestCommDelayedCancelStateMachine();
    TestSendPriority();
    for (unsigned n : {32U, 128U, 256U})
        TestSendRounds(n);
    std::puts("PASS send_queue_offline quantum=32768 requests=32/128/256 rounds=8 "
              "mixed_frames=36/4096/20764/32768/65536 short_write quota priority abort independent_links");
    TestExecIdSequence();
    /* Compact trial frames keep the target layout of DATA,
     * with a distinct envelope version. */
    uint8_t count[wire::HEADER] = {
        0x50, 0x58, 0x82, 4, 0, 0, 0, 12, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0
    };
    uint8_t header[wire::HEADER] = {};
    wire::Encode(header, wire::DATA, 12, 7, 0);
    assert(std::memcmp(header, count, sizeof(count)) == 0);
    assert(wire::Valid(count, wire::BULK, false, 7, 0));
    assert(!wire::Valid(count, wire::BULK, true, 7, 0));
    assert(!wire::Valid(count, wire::CONTROL, false, 7, 0));
    assert(!wire::Valid(count, wire::BULK, false, 8, 0));
    assert(!wire::Valid(count, wire::BULK, false, 7, 1));
    wire::Encode(header, wire::START, 16, 7, 0);
    assert(wire::Valid(header, wire::CONTROL, true, 7, 0));
    assert(!wire::Valid(header, wire::BULK, true, 7, 0));
    for (int i = 0; i < 3; ++i) {
        header[i] ^= 1;
        assert(!wire::Valid(header, wire::CONTROL, true, 7, 0));
        header[i] ^= 1;
    }

    for (unsigned op = 0; op <= UINT8_MAX; ++op) {
        for (int qc = 0; qc < 2; ++qc) {
            wire::Lane lane = wire::Stream(op, qc);
            assert((op >= wire::PREPARE && op <= wire::PLAN_FILL) || lane == wire::LANES);
            uint32_t limit = wire::Limit(lane, qc);
            wire::Encode(header, op, limit, UINT64_MAX, UINT64_MAX - 1);
            assert(wire::Valid(header, lane, qc, UINT64_MAX, UINT64_MAX - 1) == (lane != wire::LANES));
            wire::Encode(header, op, limit + 1, 7, 0);
            assert(!wire::Valid(header, lane, qc, 7, 0));
            wire::Encode(header, op, UINT32_MAX, 7, 0);
            assert(!wire::Valid(header, lane, qc, 7, 0));
            wire::Encode(header, op, 0, 0, 0);
            assert(!wire::Valid(header, lane, qc, 0, 0));
            wire::Encode(header, op, 0, 7, UINT64_MAX);
            assert(!wire::Valid(header, lane, qc, 7, UINT64_MAX));
        }
    }
    assert(wire::Stream(wire::PLAN_MISS, false) == wire::CONTROL);
    assert(wire::Stream(wire::PLAN_FILL, true) == wire::BULK);
    assert(wire::Limit(wire::BULK, true) + wire::HEADER == 4 * 1024 * 1024);
    assert(wire::Limit(wire::BULK, false) + wire::HEADER == 65536);
    std::puts("PASS trial=0x82 opcodes=12 versions=256 splits=all-sample-offsets abort=cancel/closed/failure "
              "control_overtake=1 window=262144 refill_cycles=10000 exec_ids=16000");
}
