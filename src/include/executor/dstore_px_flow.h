/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef OG_DSTORE_PX_FLOW_H
#define OG_DSTORE_PX_FLOW_H

#include "libcomm/dstore_px_wire.h"
#include <errno.h>
#include <linux/futex.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace DstorePxWire {
/* One wait word per registration slot. The word lives past slot reuse.
 * Its sequence is only a wakeup hint: a delayed wake cannot grant a turn.
 * As for local PX workers, use process-private futexes for short handoffs. */
struct alignas(64) SendEvent {
    uint32_t sequence;

    uint32_t Snapshot() const
    {
        return __atomic_load_n(&sequence, __ATOMIC_ACQUIRE);
    }

    void Notify()
    {
        (void)__atomic_add_fetch(&sequence, 1U, __ATOMIC_RELEASE);
        (void)syscall(SYS_futex, &sequence, FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
    }

    int Wait(uint32_t observed, uint32_t milliseconds)
    {
        /* Covers a handoff between unlocking the queue and sleeping.
         * FUTEX_WAIT repeats the check atomically on entering the kernel. */
        if (Snapshot() != observed)
            return EAGAIN;
        const timespec interval = {milliseconds / 1000, (milliseconds % 1000) * 1000000L};
        return syscall(SYS_futex, &sequence, FUTEX_WAIT_PRIVATE, observed, &interval, nullptr, 0) < 0 ? errno : 0;
    }
};

/* One scheduler per outgoing libcomm link, one intrusive entry per execution,
 * independent of its DOP. The caller serializes these short operations only.
 * Neither the sender's buffer nor its memory context enters the queue. */
constexpr uint32_t SEND_QUANTUM = 32 * 1024;
template <typename EventType>
struct SendQueue {
    enum Priority { TERMINAL, NORMAL, PAYLOAD, LEVELS };
    struct Turn {
        SendQueue* queue;
        Turn* next;
        EventType* event;
        Priority priority;
        uint32_t remaining;
    };

    Turn* head[LEVELS];
    Turn* tail[LEVELS];
    Turn* writing;

    static Priority Class(uint8_t op)
    {
        if (op == CANCEL || op == FAILURE || op == CLOSED)
            return TERMINAL;
        return op == PREPARE || op == PLAN_FILL || op == DATA || op == EOS ? PAYLOAD : NORMAL;
    }

    /* No ready queue allocation, including on a terminal control path.
     * A caller waiting for its turn may retry after any event wakeup. */
    uint32_t Acquire(Turn& turn, EventType* event, uint8_t op, uint32_t block)
    {
        if (!turn.queue) {
            turn.event = event;
            turn.priority = Class(op);
            Append(turn);
        }
        if (Next() != &turn)
            return 0;
        writing = &turn;
        return block < turn.remaining ? block : turn.remaining;
    }

    /* Charge only a positive short write. A blocked mailbox leaves the
     * runnable set before sleeping. A backlogged writer keeps its balance
     * across frame boundaries but must yield at the end of each quantum. */
    EventType* Finish(uint32_t actual, bool more)
    {
        Turn& turn = *writing;
        writing = nullptr;
        if (!more || !actual)
            return Drop(turn);
        turn.remaining -= actual;
        if (!turn.remaining) {
            Unlink(turn);
            Append(turn);
        }
        return WakeOther(turn);
    }

    /* Also used on abort, including ERROR/FATAL inside gs_send or a wait.
     * Removing a sleeping entry must not release another writer's grant. */
    static EventType* Drop(Turn& turn)
    {
        SendQueue* queue = turn.queue;
        if (!queue)
            return nullptr;
        if (queue->writing == &turn)
            queue->writing = nullptr;
        queue->Unlink(turn);
        turn = {};
        return queue->WakeOther(turn);
    }

private:
    Turn* Next() const
    {
        if (writing)
            return nullptr;
        for (Turn* first : head) {
            if (first)
                return first;
        }
        return nullptr;
    }

    EventType* WakeOther(const Turn& turn) const
    {
        Turn* next = Next();
        return next && next != &turn ? next->event : nullptr;
    }

    void Append(Turn& turn)
    {
        Priority p = turn.priority;
        turn.queue = this;
        turn.remaining = SEND_QUANTUM;
        turn.next = nullptr;
        if (tail[p])
            tail[p]->next = &turn;
        else
            head[p] = &turn;
        tail[p] = &turn;
    }

    void Unlink(Turn& turn)
    {
        Priority p = turn.priority;
        Turn* prev = nullptr;
        /* The head is removed in O(1). Only a cancelled waiter scans
         * the bounded list, at most once per abandoned exchange. */
        for (Turn* item = head[p]; item != &turn; item = item->next)
            prev = item;
        if (prev)
            prev->next = turn.next;
        else
            head[p] = turn.next;
        if (tail[p] == &turn)
            tail[p] = prev;
    }
};

/* DATA-only accounting. One sender reserves an entire frame before calling
 * libcomm. Partial sends are handled inside that call. Errors retire the
 * stream and a reserved frame is never retried as a fresh batch. */
constexpr uint32_t WINDOW = 4 * BLOCK_LIMIT;
constexpr uint32_t MIN_WINDOW = 64 * 1024;
constexpr uint32_t MAX_WINDOW = 1024 * 1024;
constexpr uint32_t MIN_FRAME = 4 * 1024;
constexpr uint32_t MAX_SPLITS = 16;
constexpr uint32_t EOS_MAX = 28 + (MAX_SPLITS + 7) / 8;
struct Flow {
    uint64_t bytes;
    uint64_t consumed;
    uint64_t rows;
    uint64_t batches;
    uint32_t window;
    uint32_t frame;

    /* Limits include the DATA header. Zero-initialized transport probes
     * retain their original limits; zero is never a valid wire offer. */
    uint32_t Window() const { return window ? window : WINDOW; }
    uint32_t FrameLimit() const { return frame ? frame : BLOCK_LIMIT; }

    static bool ValidLimits(uint32_t w, uint32_t f)
    {
        return w >= MIN_WINDOW && w <= MAX_WINDOW && !(w & (w - 1)) &&
            f >= MIN_FRAME && f <= BLOCK_LIMIT && !(f & (f - 1)) && f <= w;
    }

    /* Participant: START may narrow the READY offer, never enlarge it.
     * Pin limits once, before the first DATA reservation on this stream. */
    bool Accept(uint32_t offeredWindow, uint32_t offeredFrame, uint32_t w, uint32_t f)
    {
        if (window || frame || bytes || consumed || rows || batches ||
            !ValidLimits(offeredWindow, offeredFrame) || !ValidLimits(w, f) || w > offeredWindow || f > offeredFrame)
            return false;
        window = w;
        frame = f;
        return true;
    }

    /* QC: reject a malformed READY even if taking the minima would mask it. */
    bool Negotiate(uint32_t localWindow, uint32_t localFrame, uint32_t readyWindow, uint32_t readyFrame)
    {
        return ValidLimits(readyWindow, readyFrame) &&
            Accept(localWindow, localFrame, localWindow < readyWindow ? localWindow : readyWindow,
                localFrame < readyFrame ? localFrame : readyFrame);
    }

    bool Available(uint32_t size) const
    {
        return size > HEADER && size <= FrameLimit() && size <= Window() && consumed <= bytes &&
            batches < UINT64_MAX && bytes - consumed <= Window() - size && bytes <= UINT64_MAX - size;
    }
    bool Add(uint32_t size, uint32_t n)
    {
        if (!n || rows > UINT64_MAX - n || !Available(size))
            return false;
        bytes += size;
        rows += n;
        ++batches;
        return true;
    }
    bool Credit(uint64_t value)
    {
        if (value < consumed || value > bytes)
            return false;
        consumed = value;
        return true;
    }
    bool ReturnCredit(bool tail) const
    {
        /* Never retain enough credit to block the next maximum-sized frame.
         * For a single-frame window even a short batch must be acknowledged. */
        return bytes > consumed &&
            (tail || bytes - consumed >= Window() / 4 || bytes - consumed > Window() - FrameLimit());
    }
    uint32_t Finish(uint8_t* out, uint32_t splits, uint32_t done) const
    {
        if (!out || !splits || splits > MAX_SPLITS || done != (1U << splits) - 1)
            return 0;
        Put(out, batches, 8);
        Put(out + 8, rows, 8);
        Put(out + 16, bytes, 8);
        Put(out + 24, splits, 4);
        for (uint32_t i = 0; i < (splits + 7) / 8; ++i)
            out[28 + i] = static_cast<uint8_t>(done >> (i * 8));
        return 28 + (splits + 7) / 8;
    }
    bool Verify(const uint8_t* in, uint32_t len, uint32_t splits) const
    {
        if (!in || !splits || splits > MAX_SPLITS || len != 28 + (splits + 7) / 8 ||
            Get(in, 8) != batches || Get(in + 8, 8) != rows || Get(in + 16, 8) != bytes ||
            Get(in + 24, 4) != splits)
            return false;
        const uint32_t expected = (1U << splits) - 1;
        for (uint32_t i = 0; i < len - 28; ++i) {
            if (in[28 + i] != static_cast<uint8_t>(expected >> (i * 8)))
                return false;
        }
        return true;
    }
};
} // namespace DstorePxWire
#endif
