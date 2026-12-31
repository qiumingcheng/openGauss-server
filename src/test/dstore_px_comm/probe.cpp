/* SPDX-License-Identifier: MulanPSL-2.0
 * Test-only endpoint for two dedicated SQL sessions. Real PX framing,
 * queues and schedulers; synthetic payloads and no DStore reads. */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "libcomm/dstore_px_comm.h"
#include "libcomm/dstore_px_wire.h"
#include "../../include/executor/dstore_px_flow.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(px_bench_status);
PG_FUNCTION_INFO_V1(px_bench_exchange);
extern "C" Datum px_bench_status(PG_FUNCTION_ARGS);
extern "C" Datum px_bench_exchange(PG_FUNCTION_ARGS);

namespace wire = DstorePxWire;
namespace {
enum Mode { CONTROL_RTT, SCALAR_RTT, DATA_STREAM, CANCEL_WINDOW, PAUSE_CANCEL, PAUSE_RESUME };
constexpr uint32 TIMEOUT_MS = 15000;
constexpr uint32 WINDOW_FRAMES = wire::WINDOW / wire::BLOCK_LIMIT;
constexpr uint32 PAUSE_US = 25000;

static void CheckFixture()
{
    const char* enabled = getenv("OG_DSTORE_PX_BENCH");
    if (enabled == NULL || strcmp(enabled, "1") != 0 || !superuser() || PxCommSlot() < 0 ||
        strcmp(PxCommLocalHost(), "127.0.0.1") != 0 || getenv("OG_DSTORE_PX_DATABASE") != NULL) {
        ereport(ERROR, (errmsg("PX benchmark requires the dedicated loopback fixture")));
    }
}

static uint64 NanoTime()
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        ereport(ERROR, (errmsg("PX benchmark clock failed")));
    }
    return static_cast<uint64>(ts.tv_sec) * 1000000000 + ts.tv_nsec;
}

struct Probe {
    PxComm comm;
    wire::Flow flow;
    uint8* payload;
    uint8* buffer;
    uint32 bytes;
    uint32 count;
    int mode;
    uint64* samples;
    uint64* arrivals;
    uint64 connect;
    uint64 prepare;
    uint64 start;
    uint64 end;
    uint64 pauseStart;
    uint64 pauseEnd;
    uint64 fullAt;
    uint64 closeAt;

    bool Paused() const { return mode == PAUSE_CANCEL || mode == PAUSE_RESUME; }
    bool Streaming() const { return mode == DATA_STREAM || mode == PAUSE_RESUME; }

    void Receive(uint8 expected, uint32 size)
    {
        uint8 op;
        uint32 received;
        PxCommReceive(&comm, &op, buffer, wire::BLOCK_LIMIT, &received);
        if (op != expected || received != size || memcmp(payload, buffer, size) != 0) {
            ereport(ERROR, (errmsg("PX benchmark frame mismatch, opcode %u, length %u", op, received)));
        }
    }

    void Send(uint8 op, uint32 size)
    {
        PxCommSend(&comm, op, payload, size);
    }

    void ReceiveCredit()
    {
        uint8 op;
        uint32 size;
        uint8 ack[8];
        PxCommReceive(&comm, &op, ack, sizeof(ack), &size);
        if (op != wire::CREDIT || size != sizeof(ack) || wire::Get(ack, 8) <= flow.consumed ||
            !flow.Credit(wire::Get(ack, 8))) {
            ereport(ERROR, (errmsg("invalid PX benchmark credit")));
        }
    }

    void Account()
    {
        if (!flow.Add(bytes + wire::HEADER, 1)) {
            ereport(ERROR, (errmsg("PX benchmark window overflow")));
        }
    }

    uint32 Frames() const
    {
        return mode == CANCEL_WINDOW ? WINDOW_FRAMES : count;
    }

    // Exercise abort cleanup with an unread BULK queue. The nonce is a
    // deterministic test value, not a grant. No DStore readers are started.
    void ClosePaused(uint64 id, bool qc)
    {
        const bool cancel = mode == PAUSE_CANCEL;
        if (cancel && qc) {
            if (!PxCommBeginAbort(&comm, id, 250))
                ereport(ERROR, (errmsg("PX benchmark coordinator abort rejected")));
            wire::EncodeCancel(payload, id, 1);
            end = NanoTime();
            Send(wire::CANCEL, wire::CANCEL_BYTES);
        } else if (cancel) {
            uint8 op;
            uint32 size;
            if (!PxCommReceiveControl(&comm, &op, buffer, wire::BLOCK_LIMIT, &size, true) ||
                op != wire::CANCEL || !wire::ValidCancel(buffer, size, id) || wire::Get(buffer + 8, 2) != 1 ||
                !PxCommBeginAbort(&comm, id, 250))
                ereport(ERROR, (errmsg("PX benchmark participant abort rejected")));
        } else {
            if (flow.bytes != 2 * wire::WINDOW || flow.consumed != flow.bytes || flow.rows != count)
                ereport(ERROR, (errmsg("PX benchmark incomplete resumed stream")));
            uint32 eos = flow.Finish(payload, 1, 1);
            if (qc)
                Receive(wire::EOS, eos);
            else
                Send(wire::EOS, eos);
            wire::Put(payload, id, 8);
            if (qc)
                Send(wire::CLOSE_REQUEST, 8);
            else
                Receive(wire::CLOSE_REQUEST, 8);
        }
        const uint64 rows = cancel ? 0 : flow.rows;
        if (qc) {
            uint8 op;
            uint32 size;
            if (!PxCommReceiveControl(&comm, &op, buffer, wire::BLOCK_LIMIT, &size, true) ||
                op != wire::CLOSED || !wire::ValidClosed(buffer, size, id, cancel ? 1 : 0) ||
                wire::Get(buffer + 9, 8) != rows)
                ereport(ERROR, (errmsg("PX benchmark invalid paused stream receipt")));
            closeAt = NanoTime();
        } else {
            wire::EncodeClosed(payload, id, cancel ? 1 : 0, rows);
            Send(wire::CLOSED, wire::CLOSED_BYTES);
        }
    }

    void Coordinator(uint64 id)
    {
        uint64 t = NanoTime();
        PxCommConnect(&comm, id, TIMEOUT_MS);
        connect = NanoTime() - t;
        t = NanoTime();
        Send(wire::PREPARE, 20);
        Receive(wire::READY, 20);
        prepare = NanoTime() - t;
        start = NanoTime();
        Send(wire::START, 8);
        for (uint32 i = 0; i < Frames(); ++i) {
            wire::Put(payload, i, 4);
            t = NanoTime();
            if (mode == CONTROL_RTT || mode == SCALAR_RTT) {
                Send(wire::CREDIT, bytes);
            }
            Receive(mode == CONTROL_RTT ? wire::READY : wire::DATA, bytes);
            if (mode != CANCEL_WINDOW) {
                uint64 arrival = NanoTime();
                samples[i] = arrival - t;
                if (arrivals)
                    arrivals[i] = arrival;
            }
            if (mode == DATA_STREAM || mode == CANCEL_WINDOW || Paused()) {
                Account();
                if (Paused() && i == 0) {
                    // Prime the mailbox but withhold the first application
                    // credit. Leave the next three DATA frames unread.
                    pauseStart = NanoTime();
                    while (NanoTime() - pauseStart < PAUSE_US * 1000U) {
                        CHECK_FOR_INTERRUPTS();
                        pg_usleep(1000L);
                    }
                    pauseEnd = NanoTime();
                    if (mode == PAUSE_CANCEL)
                        break;
                }
                if (Streaming() && flow.ReturnCredit(i + 1 == count)) {
                    uint8 ack[8];
                    wire::Put(ack, flow.bytes, 8);
                    PxCommSend(&comm, wire::CREDIT, ack, sizeof(ack));
                    (void)flow.Credit(flow.bytes);
                }
            }
        }
        end = NanoTime();
        if (Paused()) {
            ClosePaused(id, true);
        } else if (mode == CANCEL_WINDOW) {
            /* Hold all four batches without returning any application credit,
             * then time cancellation on the independent control lane. */
            pg_usleep(1000L);
            t = NanoTime();
            Send(wire::CANCEL, 8);
            Receive(wire::CLOSED, 8);
            samples[0] = NanoTime() - t;
        } else {
            Send(wire::CLOSE_REQUEST, 8);
            Receive(wire::CLOSED, 8);
        }
    }

    void Participant(uint64 id)
    {
        PxCommAccept(&comm, id, TIMEOUT_MS);
        Receive(wire::PREPARE, 20);
        Send(wire::READY, 20);
        Receive(wire::START, 8);
        for (uint32 i = 0; i < Frames(); ++i) {
            wire::Put(payload, i, 4);
            if (mode == CONTROL_RTT || mode == SCALAR_RTT) {
                Receive(wire::CREDIT, bytes);
            } else {
                while (Streaming() && !flow.Available(bytes + wire::HEADER)) {
                    ReceiveCredit();
                }
                Account();
            }
            if (mode == DATA_STREAM || Paused()) {
                bool more = i + 1 < count && flow.Available(bytes + wire::HEADER);
                PxCommSendData(&comm, payload, bytes, more);
                if (Paused() && i + 1 == WINDOW_FRAMES) {
                    if (flow.bytes != wire::WINDOW || flow.consumed || flow.Available(36))
                        ereport(ERROR, (errmsg("PX benchmark expected a full uncredited window")));
                    fullAt = NanoTime();
                }
            } else {
                Send(mode == CONTROL_RTT ? wire::READY : wire::DATA, bytes);
            }
        }
        while (Streaming() && flow.bytes != flow.consumed) {
            ReceiveCredit();
        }
        if (Paused()) {
            ClosePaused(id, false);
            return;
        }
        if (mode == CANCEL_WINDOW && flow.Available(bytes + wire::HEADER)) {
            ereport(ERROR, (errmsg("PX benchmark window did not fill")));
        }
        Receive(mode == CANCEL_WINDOW ? wire::CANCEL : wire::CLOSE_REQUEST, 8);
        Send(wire::CLOSED, 8);
    }
};
} // namespace

Datum px_bench_status(PG_FUNCTION_ARGS)
{
    CheckFixture();
    PxCommMembership m = {};
    if (!PxCommGetMembership(&m) || !m.eligible) {
        ereport(ERROR, (errmsg("PX benchmark requires two ACTIVE slots")));
    }
    uint64 control, data;
    PxCommPhysicalCounts(&control, &data);
    PG_RETURN_TEXT_P(cstring_to_text(psprintf("%d %lu %lu %u %u %u %u", PxCommSlot(), control, data,
        m.coordinators, m.participants, m.pending, static_cast<unsigned>(m.senders))));
}

Datum px_bench_exchange(PG_FUNCTION_ARGS)
{
    CheckFixture();
    const bool qc = PG_GETARG_BOOL(0);
    const int64 id = PG_GETARG_INT64(1);
    const int mode = PG_GETARG_INT32(2);
    const int frame = PG_GETARG_INT32(3);
    const int count = PG_GETARG_INT32(4);
    if (id <= 0 || mode < CONTROL_RTT || mode > PAUSE_RESUME || count < 1 || count > 10000 ||
        (mode == CONTROL_RTT && frame != 256) || (mode == SCALAR_RTT && frame != 36) ||
        (mode == CANCEL_WINDOW && (count != 1 || frame != static_cast<int>(wire::BLOCK_LIMIT))) ||
        (mode >= PAUSE_CANCEL && (frame != static_cast<int>(wire::BLOCK_LIMIT) ||
            count != static_cast<int>(WINDOW_FRAMES) * (mode == PAUSE_CANCEL ? 1 : 2))) ||
        frame < 36 || frame > static_cast<int>(wire::BLOCK_LIMIT)) {
        ereport(ERROR, (errmsg("invalid PX benchmark arguments")));
    }
    Probe* p = static_cast<Probe*>(palloc0(sizeof(Probe)));
    p->payload = static_cast<uint8*>(palloc(wire::BLOCK_LIMIT));
    p->buffer = static_cast<uint8*>(palloc(wire::BLOCK_LIMIT));
    p->samples = static_cast<uint64*>(palloc(sizeof(uint64) * count));
    if (qc && mode == DATA_STREAM)
        p->arrivals = static_cast<uint64*>(palloc(sizeof(uint64) * count));
    p->mode = mode;
    p->bytes = frame - wire::HEADER;
    p->count = count;
    for (uint32 i = 0; i < p->bytes; ++i) {
        p->payload[i] = static_cast<uint8>((id + static_cast<uint64>(i)) % 251);
    }
    wire::Put(p->payload, id, 8);
    wire::Put(p->payload + 8, mode, 4);
    wire::Put(p->payload + 12, frame, 4);
    wire::Put(p->payload + 16, count, 4);
    PG_TRY();
    {
        if (qc) {
            p->Coordinator(id);
        } else {
            p->Participant(id);
        }
        PxCommClose(&p->comm);
    }
    PG_CATCH();
    {
        PxCommClose(&p->comm);
        PG_RE_THROW();
    }
    PG_END_TRY();
    StringInfoData reply;
    initStringInfo(&reply);
    appendStringInfo(&reply, "%d %ld %d", PxCommSlot(), id, qc);
    if (p->Paused()) {
        appendStringInfo(&reply, " %lu %lu", p->flow.bytes, p->flow.consumed);
        if (qc)
            appendStringInfo(&reply, " %lu %lu %lu %lu %lu", p->start, p->pauseStart, p->pauseEnd, p->end, p->closeAt);
        else
            appendStringInfo(&reply, " %lu", p->fullAt);
    } else if (qc) {
        appendStringInfo(&reply, " %lu %lu %lu %lu", p->connect, p->prepare, p->start, p->end);
        for (int i = 0; i < count; ++i) {
            appendStringInfo(&reply, " %lu", p->samples[i]);
        }
        if (p->arrivals) {
            for (int i = 0; i < count; ++i)
                appendStringInfo(&reply, " %lu", p->arrivals[i]);
        }
    }
    PG_RETURN_TEXT_P(cstring_to_text(reply.data));
}
