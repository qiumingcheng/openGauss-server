/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef DSTORE_PX_WIRE_H
#define DSTORE_PX_WIRE_H

#include <stdint.h>
#include <string.h>

/* Each unidirectional stream has its own sequence space. The compact V3
 * worker token, READY and CLOSED bodies are NOT the proposed public V1
 * protocol. Do not auto-detect their layout from a received body length. */
namespace DstorePxWire {
#ifdef DSTORE_PX_TEST_WIRE_VERSION
constexpr uint8_t TRIAL_VERSION = DSTORE_PX_TEST_WIRE_VERSION;
#else
constexpr uint8_t TRIAL_VERSION = 0x82;
#endif
constexpr uint32_t HEADER = 24;
constexpr uint32_t PREPARE_LIMIT = 4 * 1024 * 1024;
constexpr uint32_t BLOCK_LIMIT = 64 * 1024;
constexpr uint32_t CANCEL_BYTES = 10;       // nonce:u64, reason:u16
constexpr uint32_t CLOSED_BYTES = 17;       // nonce:u64, status:u8, scanned:u64
constexpr uint32_t FAILURE_PREFIX = 12;     // stage:u8, SQLSTATE[5], reason:u16, text length:u32
constexpr uint32_t FAILURE_MAX = FAILURE_PREFIX + 1024;
enum Lane { CONTROL, BULK, LANES };
enum Opcode {
    PREPARE = 1, READY, START, DATA, CREDIT, EOS, FAILURE, CANCEL,
    CLOSE_REQUEST, CLOSED, PLAN_MISS, PLAN_FILL
};

inline Lane Stream(uint8_t opcode, bool fromQc)
{
    switch (opcode) {
        case PREPARE:
        case PLAN_FILL:
            return fromQc ? BULK : LANES;
        case START:
        case CREDIT:
        case CLOSE_REQUEST:
            return fromQc ? CONTROL : LANES;
        case READY:
        case CLOSED:
        case PLAN_MISS:
            return fromQc ? LANES : CONTROL;
        case DATA:
        case EOS:
            return fromQc ? LANES : BULK;
        case FAILURE:
        case CANCEL:
            return CONTROL;
        default:
            return LANES;
    }
}

inline uint32_t Limit(Lane lane, bool fromQc)
{
    return (fromQc && lane == BULK ? PREPARE_LIMIT : BLOCK_LIMIT) - HEADER;
}

inline void Put(uint8_t* ptr, uint64_t value, int bytes)
{
    while (bytes > 0) {
        ptr[--bytes] = static_cast<uint8_t>(value);
        value >>= 8;
    }
}

inline uint64_t Get(const uint8_t* ptr, int bytes)
{
    uint64_t value = 0;
    for (int i = 0; i < bytes; ++i) {
        value = (value << 8) | ptr[i];
    }
    return value;
}

inline bool ValidReason(uint64_t reason)
{
    return reason >= 1 && reason <= 8;
}

inline void EncodeCancel(uint8_t* out, uint64_t nonce, uint16_t reason)
{
    Put(out, nonce, 8);
    Put(out + 8, reason, 2);
}

inline const char* CancelError(const uint8_t* p, uint32_t len, uint64_t nonce)
{
    if (!p || len != CANCEL_BYTES)
        return "invalid CANCEL length";
    if (!nonce || Get(p, 8) != nonce)
        return "CANCEL nonce mismatch";
    return ValidReason(Get(p + 8, 2)) ? nullptr : "invalid CANCEL reason";
}

inline bool ValidCancel(const uint8_t* p, uint32_t len, uint64_t nonce)
{
    return CancelError(p, len, nonce) == nullptr;
}

inline void EncodeClosed(uint8_t* out, uint64_t nonce, uint8_t status, uint64_t rows)
{
    Put(out, nonce, 8);
    out[8] = status;
    Put(out + 9, rows, 8);
}

inline const char* ClosedError(const uint8_t* p, uint32_t len, uint64_t nonce, uint8_t expectedStatus)
{
    if (!p || len != CLOSED_BYTES)
        return "invalid CLOSED length";
    if (!nonce || Get(p, 8) != nonce)
        return "CLOSED nonce mismatch";
    if (expectedStatus > 2 || p[8] != expectedStatus)
        return "unexpected CLOSED status";
    return expectedStatus && Get(p + 9, 8) != 0 ? "nonzero rows on unsuccessful CLOSED" : nullptr;
}

inline bool ValidClosed(const uint8_t* p, uint32_t len, uint64_t nonce, uint8_t expectedStatus)
{
    return ClosedError(p, len, nonce, expectedStatus) == nullptr;
}

/* Failure stages in the compact trial: prepare, scan, send, close. Never
 * transmit a backend error string, query text or a read grant. */
inline void EncodeFailure(uint8_t* out, uint8_t stage, const char* sqlstate, uint16_t reason)
{
    out[0] = stage;
    for (unsigned i = 0; i < 5; ++i) {
        out[1 + i] = sqlstate ? static_cast<uint8_t>(*sqlstate) : 0;
        if (sqlstate && *sqlstate)
            ++sqlstate;
    }
    Put(out + 6, reason, 2);
    Put(out + 8, 0, 4);
}

inline bool ValidFailure(const uint8_t* p, uint32_t len)
{
    if (!p || len < FAILURE_PREFIX || len > FAILURE_MAX || p[0] < 1 || p[0] > 4 ||
        !ValidReason(Get(p + 6, 2)) || Get(p + 8, 4) != len - FAILURE_PREFIX)
        return false;
    bool error = false;
    for (unsigned i = 1; i <= 5; ++i) {
        if (!(p[i] >= '0' && p[i] <= '9') && !(p[i] >= 'A' && p[i] <= 'Z'))
            return false;
        error |= p[i] != '0';
    }
    return error;
}

/* ReadBlock validates the entire record, including its text encoding.
 * Keep only these fixed fields before a cancellation exchange reuses the
 * receive buffer. The peer's optional detail must never reach errmsg(). */
struct FailureInfo {
    unsigned stage;
    char sqlstate[6];

    explicit FailureInfo(const uint8_t* validated) : stage(validated[0]), sqlstate{}
    {
        for (unsigned i = 0; i < 5; ++i)
            sqlstate[i] = static_cast<char>(validated[i + 1]);
    }

    bool Cancelled() const
    {
        return strcmp(sqlstate, "57014") == 0;
    }
};

inline void Encode(uint8_t* ptr, uint8_t opcode, uint32_t size, uint64_t execId, uint64_t seq)
{
    ptr[0] = 'P';
    ptr[1] = 'X';
    ptr[2] = TRIAL_VERSION;
    ptr[3] = opcode;
    Put(ptr + 4, size, 4);
    Put(ptr + 8, execId, 8);
    Put(ptr + 16, seq, 8);
}

inline bool Valid(const uint8_t* ptr, Lane lane, bool fromQc, uint64_t execId, uint64_t seq)
{
    return ptr != nullptr && ptr[0] == 'P' && ptr[1] == 'X' && ptr[2] == TRIAL_VERSION && lane < LANES &&
        Stream(ptr[3], fromQc) == lane && Get(ptr + 4, 4) <= Limit(lane, fromQc) &&
        execId != 0 && Get(ptr + 8, 8) == execId && seq != UINT64_MAX && Get(ptr + 16, 8) == seq;
}

/* Reject impossible SQL frames before allocating space for their bodies.
 * Transport-only probes use synthetic payloads and share only the envelope.
 * The SQL decoder must still check every field and execution phase. */
inline bool TrialLength(uint8_t opcode, uint32_t length)
{
    switch (opcode) {
        case PREPARE:       // 480-byte grant, P4 (at least u16), P5 (at least REF)
            return length >= 480 + 2 + 26 && length <= 480 + 2048;
        case READY:
            return length == 24 || length == 24 + 25;
        case START:
            return length == 16;
        case CREDIT:
        case CLOSE_REQUEST:
            return length == 8;
        case DATA:
            return length >= 12 && length <= BLOCK_LIMIT - HEADER;
        case EOS:           // 28-byte counters plus the bitmap of 1..16 readers
            return length == 29 || length == 30;
        case FAILURE:
            return length >= FAILURE_PREFIX && length <= FAILURE_MAX;
        case CANCEL:
            return length == CANCEL_BYTES;
        case CLOSED:
            return length == CLOSED_BYTES;
        case PLAN_MISS:
            return length == 32;
        case PLAN_FILL:     // nonce + K, two lengths, nonempty build and plan
            return length >= 32 + 8 + 2 && length <= 2048;
        default:
            return false;
    }
}

/* gs_recv returns one block of one logical send. A frame may span blocks.
 * No body is allocated or exposed before the complete header is validated.
 * On failure the owner must close the stream, never resynchronize in place. */
struct FrameCursor {
    uint64_t seq;
    uint8_t header[HEADER];
    uint32_t used;
    uint32_t length;

    bool Complete() const
    {
        return used >= HEADER && used - HEADER == length;
    }

    bool Feed(const uint8_t* block, uint32_t size, Lane lane, bool fromQc, uint64_t execId,
        bool sql, uint32_t& skip)
    {
        skip = 0;
        if (!block || size == 0 || Complete())
            return false;
        if (used < HEADER) {
            skip = size < HEADER - used ? size : HEADER - used;
            for (uint32_t i = 0; i < skip; ++i)
                header[used + i] = block[i];
            if (used + skip < HEADER) {
                used += skip;
                return true;
            }
            if (!Valid(header, lane, fromQc, execId, seq))
                return false;
            length = static_cast<uint32_t>(Get(header + 4, 4));
            if (sql && !TrialLength(header[3], length))
                return false;
        }
        const uint32_t offset = used + skip - HEADER;
        if (offset > length || size - skip > length - offset)
            return false;
        used += size;
        return true;
    }
};

/* Strictly monotonic non-zero u64 execution-id allocator scoped to one QC
 * instance boot generation. When a non-zero 16-bit slot prefix is configured
 * (upper 16 bits), the lower 48 bits count 1..0x0000FFFFFFFFFFFFULL and fail
 * closed on exhaustion rather than wrapping around or emitting 0. */
struct ExecIdSequence {
    static constexpr uint64_t PREFIXED_MASK = UINT64_C(0x0000FFFFFFFFFFFF);
    uint64_t prefix;
    uint64_t next;

    void Reset(uint64_t slotPrefix = 0, uint64_t start = 1)
    {
        const uint64_t limit = (slotPrefix != 0) ? PREFIXED_MASK : UINT64_MAX;
        const uint64_t validStart = (start != 0 && start <= limit) ? start : 0;
        __atomic_store_n(&prefix, slotPrefix, __ATOMIC_RELAXED);
        __atomic_store_n(&next, validStart, __ATOMIC_RELAXED);
    }

    bool Allocate(uint64_t* out)
    {
        if (out == nullptr) {
            return false;
        }
        const uint64_t slotPrefix = __atomic_load_n(&prefix, __ATOMIC_RELAXED);
        const uint64_t limit = (slotPrefix != 0) ? PREFIXED_MASK : UINT64_MAX;
        uint64_t cur = __atomic_load_n(&next, __ATOMIC_RELAXED);
        while (true) {
            if (cur == 0 || cur > limit) {
                return false;
            }
            const uint64_t after = (cur == limit) ? 0 : (cur + 1);
            if (__atomic_compare_exchange_n(&next, &cur, after, false,
                                            __ATOMIC_RELAXED, __ATOMIC_RELAXED)) {
                *out = slotPrefix | cur;
                return true;
            }
        }
    }
};
} // namespace DstorePxWire
#endif
