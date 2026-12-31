/* SPDX-License-Identifier: MulanPSL-2.0
 * Extended wire framing (version 0x83) for DStore PX-10/PX-11 full-duplex
 * hash-redistribution and broadcast exchanges over real libcomm streams.
 * Strictly additive: frozen v1 (0x82) framing in dstore_px_wire.h is untouched.
 */
#ifndef DSTORE_PX_EXT_WIRE_H
#define DSTORE_PX_EXT_WIRE_H

#include <stdint.h>
#include <string.h>
#include "libcomm/dstore_px_wire.h"

namespace DstorePxExtWire {

constexpr uint8_t EXT_VERSION = 0x83;
/* Impossible v1 PREPARE nparam (> DSTORE_PX_MAX_PARAMS = 16), so any v1-only
 * peer rejects an extended PREPARE fail-closed before storage binding. */
constexpr uint16_t PREPARE_EXT_MAGIC = 0xFFFF;

constexpr uint32_t HEADER = DstorePxWire::HEADER;
constexpr uint32_t EXT_BLOCK_LIMIT = DstorePxWire::BLOCK_LIMIT;
constexpr uint32_t EXT_BODY_LIMIT = EXT_BLOCK_LIMIT - HEADER;
constexpr uint32_t EXT_XCHG_DATA_MIN = 16;   // 16-byte XCHG_DATA_HDR
constexpr uint32_t EXT_XCHG_EOS_BYTES = 36;  // inputKind:u8,src:u8,dst:u8,pad:u8 + 4*u64
constexpr uint32_t EXT_CREDIT_BYTES = 12;    // targetLane:u16, inputKind:u8, pad:u8, consumedBytes:u64

constexpr uint32_t EXT_STREAM_CHUNK_MIN = 8;   // seq:u32, totalChunks:u32 + payload
constexpr uint32_t EXT_STREAM_READY_BYTES = 16; // nonce:u64, attachedLanes:u32, flags:u32
constexpr uint32_t EXT_STREAM_DATA_MIN = 12;   // planNodeId:u32, targetSmp:u16, srcSmp:u16, flags:u16, count:u16
constexpr uint32_t EXT_STREAM_EOS_BYTES = 12;  // planNodeId:u32, srcSmp:u16, targetSmp:u16, flags:u32
constexpr uint32_t EXT_STREAM_STOP_BYTES = 12; // nonce:u64, reason:u32
constexpr uint32_t EXT_STREAM_ERROR_MIN = 10;  // stage:u32, sqlerrcode:i32, msgLen:u16
constexpr uint32_t EXT_STREAM_ERROR_MAX = 512;

enum ExtKind : uint16_t {
    EXT_SHUFFLE_AGG = 1,
    EXT_INNER_JOIN = 2,
    EXT_STREAM_PLAN = 3
};

enum ExtOpcode : uint8_t {
    EXT_XCHG_DATA = 0x11,
    EXT_XCHG_EOS = 0x12,
    EXT_XCHG_CREDIT = 0x13,
    EXT_STREAM_PLAN_CHUNK = 0x21,
    EXT_STREAM_READY = 0x22,
    EXT_STREAM_DATA = 0x23,
    EXT_STREAM_EOS = 0x24,
    EXT_STREAM_STOP = 0x25,
    EXT_STREAM_ERROR = 0x26
};

/* Symmetric across both QC and Participant for full-duplex exchange. */
inline DstorePxWire::Lane ExtStream(uint8_t op)
{
    switch (op) {
        case EXT_XCHG_DATA:
        case EXT_XCHG_EOS:
        case EXT_STREAM_PLAN_CHUNK:
        case EXT_STREAM_DATA:
        case EXT_STREAM_EOS:
            return DstorePxWire::BULK;
        case EXT_XCHG_CREDIT:
        case EXT_STREAM_READY:
        case EXT_STREAM_STOP:
        case EXT_STREAM_ERROR:
            return DstorePxWire::CONTROL;
        default:
            return DstorePxWire::LANES;
    }
}

inline uint32_t ExtLimit(DstorePxWire::Lane lane)
{
    return lane < DstorePxWire::LANES ? EXT_BODY_LIMIT : 0;
}

inline bool ExtTrialLength(uint8_t op, uint32_t length)
{
    switch (op) {
        case EXT_XCHG_DATA:
            return length >= EXT_XCHG_DATA_MIN && length <= EXT_BODY_LIMIT;
        case EXT_XCHG_EOS:
            return length == EXT_XCHG_EOS_BYTES;
        case EXT_XCHG_CREDIT:
            return length == EXT_CREDIT_BYTES;
        case EXT_STREAM_PLAN_CHUNK:
            return length >= EXT_STREAM_CHUNK_MIN && length <= EXT_BODY_LIMIT;
        case EXT_STREAM_READY:
            return length == EXT_STREAM_READY_BYTES;
        case EXT_STREAM_DATA:
            return length >= EXT_STREAM_DATA_MIN && length <= EXT_BODY_LIMIT;
        case EXT_STREAM_EOS:
            return length == EXT_STREAM_EOS_BYTES;
        case EXT_STREAM_STOP:
            return length == EXT_STREAM_STOP_BYTES;
        case EXT_STREAM_ERROR:
            return length >= EXT_STREAM_ERROR_MIN && length <= EXT_STREAM_ERROR_MAX;
        default:
            return false;
    }
}

inline void EncodeExtHeader(uint8_t* ptr, uint8_t extOp, uint32_t size, uint64_t execId, uint64_t seq)
{
    ptr[0] = 'P';
    ptr[1] = 'X';
    ptr[2] = EXT_VERSION;
    ptr[3] = extOp;
    DstorePxWire::Put(ptr + 4, size, 4);
    DstorePxWire::Put(ptr + 8, execId, 8);
    DstorePxWire::Put(ptr + 16, seq, 8);
}

inline bool ValidExtFrame(const uint8_t* ptr, DstorePxWire::Lane lane, uint64_t execId, uint64_t seq)
{
    return ptr != nullptr && ptr[0] == 'P' && ptr[1] == 'X' && ptr[2] == EXT_VERSION &&
        lane < DstorePxWire::LANES && ExtStream(ptr[3]) == lane &&
        DstorePxWire::Get(ptr + 4, 4) <= ExtLimit(lane) &&
        execId != 0 && DstorePxWire::Get(ptr + 8, 8) == execId &&
        seq != UINT64_MAX && DstorePxWire::Get(ptr + 16, 8) == seq;
}

struct ExtCredit {
    uint16_t targetLane;
    uint8_t inputKind;
    uint64_t consumedBytes;
};

inline void EncodeExtCredit(uint8_t* out, uint16_t targetLane, uint8_t inputKind, uint64_t consumedBytes)
{
    DstorePxWire::Put(out, targetLane, 2);
    out[2] = inputKind;
    out[3] = 0;
    DstorePxWire::Put(out + 4, consumedBytes, 8);
}

inline bool DecodeExtCredit(const uint8_t* p, uint32_t len, ExtCredit* out)
{
    if (!p || !out || len != EXT_CREDIT_BYTES || p[3] != 0)
        return false;
    out->targetLane = static_cast<uint16_t>(DstorePxWire::Get(p, 2));
    out->inputKind = p[2];
    out->consumedBytes = DstorePxWire::Get(p + 4, 8);
    return true;
}

/* Strictly mirrors DstorePxWire::FrameCursor for version 0x83 frames so
 * ReadBlock can validate partial blocks without exposing an unverified body. */
struct ExtFrameCursor {
    uint64_t seq;
    uint8_t header[HEADER];
    uint32_t used;
    uint32_t length;

    bool Complete() const
    {
        return used >= HEADER && used - HEADER == length;
    }

    bool Feed(const uint8_t* block, uint32_t size, DstorePxWire::Lane lane, uint64_t execId,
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
            if (!ValidExtFrame(header, lane, execId, seq))
                return false;
            length = static_cast<uint32_t>(DstorePxWire::Get(header + 4, 4));
            if (sql && !ExtTrialLength(header[3], length))
                return false;
        }
        const uint32_t offset = used + skip - HEADER;
        if (offset > length || size - skip > length - offset)
            return false;
        used += size;
        return true;
    }
};

/* Dual-version feed helper used only when opt-in extended exchange is enabled
 * on a connection. Handles 1-byte/multi-block header splits seamlessly across
 * both v1 (0x82) and extended (0x83) frames on the same libcomm lane. */
inline bool FeedDual(DstorePxWire::FrameCursor& cur, const uint8_t* block, uint32_t size,
    DstorePxWire::Lane lane, bool fromQc, uint64_t execId, bool sql, uint32_t& skip)
{
    skip = 0;
    if (!block || size == 0 || cur.Complete())
        return false;
    if (cur.used < 3 && cur.used + size < 3)
        return cur.Feed(block, size, lane, fromQc, execId, sql, skip);
    const uint8_t version = (cur.used >= 3) ? cur.header[2] : block[2 - cur.used];
    if (version == EXT_VERSION) {
        ExtFrameCursor ext{};
        ext.seq = cur.seq;
        memcpy(ext.header, cur.header, sizeof(ext.header));
        ext.used = cur.used;
        ext.length = cur.length;
        if (!ext.Feed(block, size, lane, execId, sql, skip))
            return false;
        memcpy(cur.header, ext.header, sizeof(cur.header));
        cur.used = ext.used;
        cur.length = ext.length;
        return true;
    }
    return cur.Feed(block, size, lane, fromQc, execId, sql, skip);
}

} // namespace DstorePxExtWire
#endif
