#ifdef OG_DSTORE_MULTIWRITE_V3
/*
 * Physical fragment for a single registered DStore heap.  The coordinator
 * retains the PlannedStmt and executes every expression above partial
 * aggregation. The peer never reconstructs a Query or invokes an SQL function.
 */
#include "postgres.h"
#include "access/htup.h"
#include "access/xact.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_index.h"
#include "catalog/pg_language.h"
#include "catalog/pg_opclass.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "executor/dstore_px_plan.h"
#include "executor/executor.h"
#include "executor/node/nodeAgg.h"
#include "miscadmin.h"
#include "nodes/nodeFuncs.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "libcomm/dstore_px_comm.h"
#include "libcomm/dstore_px_wire.h"
#include "utils/guc_tables.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/sec_rls_utils.h"
#include "utils/syscache.h"
#include "../../../../integration/dstore/row_protocol.h"
#include <algorithm>
#include <cmath>

namespace {
using Op = DstorePxOp;
using Fragment = DstorePxPlan;
using Partial = DstorePxPartial;

/* DStore NativeCatalog V3 column IDs. Non-integer fields may be skipped but
 * can never become inputs to an integer expression. */
enum ColumnType : uint8_t {
    PX_I2 = 1, PX_I4, PX_I8, PX_BOOL, PX_F4, PX_F8, PX_INLINE
};
constexpr uint8_t PARAM_INT = 1;
constexpr uint8_t PARAM_BOOL = 2;
constexpr uint32_t CODEC_V1 = 0x46310001; /* F1, includes state and signature version */
constexpr uint32_t DATA_MAX = DstorePxWire::BLOCK_LIMIT - DstorePxWire::HEADER;
constexpr uint64_t SAFE_SUM_ROWS = UINT64_C(1) << 32;

bool ColumnIs(const Fragment& p, int att, uint8_t type)
{
    return att > 0 && att <= p.colCount && p.cols[att - 1].type == type;
}

const DstorePxParam* Binding(const Fragment& p, int slot)
{
    for (int i = 0; i < p.paramCount; ++i) {
        if (p.params[i].slot == slot)
            return &p.params[i];
    }
    return nullptr;
}

/* Independent verifier for generated AND received programs. No jumps or
 * calls, and a fixed operand bound independent of the input tuple. */
bool Valid(const Fragment& p)
{
    if (!p.dbNode || !p.relNode || !p.colCount || p.colCount > DSTORE_PX_MAX_COLS ||
        p.countStar > 1 || (!p.countStar && !p.sumAttr) || p.opCount > DSTORE_PX_MAX_OPS ||
        p.paramCount > DSTORE_PX_MAX_PARAMS || (p.sumAttr && !ColumnIs(p, p.sumAttr, PX_I4)) ||
        (p.groupAttr && !ColumnIs(p, p.groupAttr, PX_I4)))
        return false;
    for (int i = 0; i < p.colCount; ++i) {
        if (p.cols[i].type < PX_I2 || p.cols[i].type > PX_INLINE || p.cols[i].nullable > 1)
            return false;
    }
    for (int i = 0; i < p.paramCount; ++i) {
        const DstorePxParam& b = p.params[i];
        if (!b.slot || (i && b.slot <= p.params[i - 1].slot) || b.isNull > 1 ||
            (b.kind != PARAM_INT && b.kind != PARAM_BOOL) || (b.isNull && b.value) ||
            (b.kind == PARAM_BOOL && b.value != 0 && b.value != 1))
            return false;
    }
    uint8_t stack[DSTORE_PX_MAX_OPS];
    unsigned depth = 0;
    uint32_t used = 0;
    for (int i = 0; i < p.opCount; ++i) {
        const Op op = p.ops[i].op;
        const int32_t arg = p.ops[i].arg;
        switch (op) {
            case Op::Column:
                if (!ColumnIs(p, arg, PX_I4) && !ColumnIs(p, arg, PX_BOOL))
                    return false;
                stack[depth++] = p.cols[arg - 1].type;
                break;
            case Op::ParamInt:
            case Op::ParamBool: {
                const DstorePxParam* b = Binding(p, arg);
                if (!b || b->kind != (op == Op::ParamInt ? PARAM_INT : PARAM_BOOL))
                    return false;
                used |= 1u << (b - p.params);
                stack[depth++] = b->kind == PARAM_INT ? PX_I4 : PX_BOOL;
                break;
            }
            case Op::NullInt:
            case Op::NullBool:
            case Op::Int:
            case Op::Bool:
                if ((op == Op::Bool && arg != 0 && arg != 1) ||
                    ((op == Op::NullInt || op == Op::NullBool) && arg))
                    return false;
                stack[depth++] = (op == Op::Int || op == Op::NullInt) ? PX_I4 : PX_BOOL;
                break;
            case Op::Not:
            case Op::IsNull:
            case Op::IsNotNull:
                if (arg || !depth || (op == Op::Not && stack[depth - 1] != PX_BOOL))
                    return false;
                stack[depth - 1] = PX_BOOL;
                break;
            case Op::Eq:
            case Op::Ne:
            case Op::Lt:
            case Op::Le:
            case Op::Gt:
            case Op::Ge:
            case Op::BoolEq:
            case Op::And:
            case Op::Or: {
                const uint8_t type = (op == Op::And || op == Op::Or || op == Op::BoolEq) ? PX_BOOL : PX_I4;
                if (arg || depth < 2 || stack[depth - 1] != type || stack[depth - 2] != type)
                    return false;
                stack[--depth - 1] = PX_BOOL;
                break;
            }
            default:
                return false;
        }
    }
    return used == ((1u << p.paramCount) - 1) &&
           (!p.opCount || (depth == 1 && stack[0] == PX_BOOL));
}

template<typename T>
T Raw(const uint8_t* ptr)
{
    T value;
    memcpy(&value, ptr, sizeof(value));
    return value;
}

struct Scalar {
    int32_t value;
    bool isNull;
};

/* DStore strips its own prefix. t_data is not necessarily aligned, so
 * never cast it to HeapTupleHeader or read a datum before checking its end. */
bool Unpack(const Fragment& p, const uint8_t* row, size_t len, Scalar* cols)
{
    static_assert(SizeofHeapTupleHeader == 23 && MAXIMUM_ALIGNOF == 8, "V3 heap layout");
    if (!row || len < SizeofHeapTupleHeader || len > OgDstore::MAX_ROW ||
        Raw<CommandId>(row + offsetof(HeapTupleHeaderData, t_choice.t_heap.t_field3)) != OgDstore::ROW_MAGIC)
        return false;
    const uint16_t mask2 = Raw<uint16_t>(row + offsetof(HeapTupleHeaderData, t_infomask2));
    const uint16_t mask = Raw<uint16_t>(row + offsetof(HeapTupleHeaderData, t_infomask));
    if ((mask2 & HEAP_NATTS_MASK) != p.colCount || (mask2 & HEAP_HAS_REDIS_COLUMNS) ||
        (mask & (HEAP_HASEXTERNAL | HEAP_HASOID | HEAP_COMPRESSED | HEAP_HAS_8BYTE_UID)))
        return false;
    const bool hasNull = (mask & HEAP_HASNULL) != 0;
    const size_t bitmap = hasNull ? BITMAPLEN(p.colCount) : 0;
    size_t off = row[offsetof(HeapTupleHeaderData, t_hoff)];
    if (off != MAXALIGN(SizeofHeapTupleHeader + bitmap) || off > len)
        return false;
    const uint8_t* bits = row + SizeofHeapTupleHeader;
    static const uint8_t widths[] = {0, 2, 4, 8, 1, 4, 8};
    for (int i = 0; i < p.colCount; ++i) {
        const uint8_t type = p.cols[i].type;
        if (hasNull && !(bits[i / 8] & (1u << (i % 8)))) {
            if (!p.cols[i].nullable)
                return false;
            cols[i] = {0, true};
            continue;
        }
        if (type == PX_INLINE) {
            if (off >= len)
                return false;
            /* V3 supports inline, short or 4-byte varlena only. */
            if (row[off] & 1u) {
                size_t bytes = row[off] >> 1;
                if (!bytes || bytes > len - off)
                    return false;
                off += bytes;
            } else {
                off = INTALIGN(off);
                if (off + 4 > len)
                    return false;
                const uint32_t header = Raw<uint32_t>(row + off);
                const size_t bytes = header >> 2;
                if ((header & 1u) || bytes < 4 || bytes > len - off)
                    return false;
                off += bytes;
            }
            continue;
        }
        const size_t width = widths[type];
        off = TYPEALIGN(width, off);
        if (off + width > len)
            return false;
        if (type == PX_I4) {
            cols[i] = {Raw<int32_t>(row + off), false};
        } else if (type == PX_BOOL) {
            if (row[off] > 1)
                return false;
            cols[i] = {row[off], false};
        }
        off += width;
    }
    return off == len;
}

Scalar Binary(Op op, Scalar a, Scalar b)
{
    if (op == Op::And && ((!a.isNull && !a.value) || (!b.isNull && !b.value)))
        return {0, false};
    if (op == Op::Or && ((!a.isNull && a.value) || (!b.isNull && b.value)))
        return {1, false};
    if (a.isNull || b.isNull)
        return {0, true};
    switch (op) {
        case Op::Eq:
        case Op::BoolEq: return {a.value == b.value, false};
        case Op::Ne: return {a.value != b.value, false};
        case Op::Lt: return {a.value < b.value, false};
        case Op::Le: return {a.value <= b.value, false};
        case Op::Gt: return {a.value > b.value, false};
        case Op::Ge: return {a.value >= b.value, false};
        case Op::And: return {1, false};
        case Op::Or: return {0, false};
        default: return {0, true}; /* unreachable after Valid */
    }
}

/* The only eager operations are admitted total, side-effect-free operators.
 * UNKNOWN survives NOT and comparisons and fails the final WHERE test. */
bool Matches(const Fragment& p, const Scalar* cols)
{
    Scalar stack[DSTORE_PX_MAX_OPS];
    int sp = 0;
    for (int i = 0; i < p.opCount; ++i) {
        const Op op = p.ops[i].op;
        const int32_t arg = p.ops[i].arg;
        switch (op) {
            case Op::Column: stack[sp++] = cols[arg - 1]; break;
            case Op::Int:
            case Op::Bool: stack[sp++] = {arg, false}; break;
            case Op::NullInt:
            case Op::NullBool: stack[sp++] = {0, true}; break;
            case Op::ParamInt:
            case Op::ParamBool: {
                const DstorePxParam* b = Binding(p, arg);
                stack[sp++] = {b->value, b->isNull != 0};
                break;
            }
            case Op::Not: stack[sp - 1].value = !stack[sp - 1].value; break;
            case Op::IsNull:
            case Op::IsNotNull:
                stack[sp - 1] = {stack[sp - 1].isNull == (op == Op::IsNull), false};
                break;
            default:
                sp--;
                stack[sp - 1] = Binary(op, stack[sp - 1], stack[sp]);
                break;
        }
    }
    return !sp || (!stack[0].isNull && stack[0].value);
}

bool Evaluate(const Fragment& p, const void* raw, size_t len, Partial& out, bool& matched)
{
    Scalar cols[DSTORE_PX_MAX_COLS];
    if (!Unpack(p, static_cast<const uint8_t*>(raw), len, cols))
        return false;
    matched = Matches(p, cols);
    out = {};
    if (!matched)
        return true;
    if (p.groupAttr) {
        const Scalar key = cols[p.groupAttr - 1];
        out.key = key.value;
        out.keyNull = key.isNull;
    }
    if (p.sumAttr && !cols[p.sumAttr - 1].isNull) {
        out.hasSum = true;
        out.sum = cols[p.sumAttr - 1].value;
    }
    out.count = p.countStar;
    return true;
}

bool ValidPartial(const Fragment& p, const Partial& row)
{
    if (row.count < 0 || (!p.countStar && row.count) || (!p.groupAttr && (row.keyNull || row.key)) ||
        (row.keyNull && (row.key || !p.cols[p.groupAttr - 1].nullable)) ||
        (!p.sumAttr && row.hasSum) || (!row.hasSum && row.sum))
        return false;
    if (p.countStar && !row.count && (p.groupAttr || row.hasSum))
        return false;
    if (p.sumAttr && p.countStar) {
        if ((uint64_t)row.count > SAFE_SUM_ROWS ||
            (!row.hasSum && row.count && !p.cols[p.sumAttr - 1].nullable))
            return false;
        if (row.sum < row.count * INT32_MIN || row.sum > row.count * INT32_MAX)
            return false;
    }
    return true;
}
} /* namespace */

bool DstorePxWithinBounds(const Fragment& p, uint64_t upperRows)
{
    return Valid(p) && upperRows <= INT64_MAX && (!p.sumAttr || upperRows <= SAFE_SUM_ROWS);
}

bool DstorePxAccumulate(const Fragment& p, const void* raw, size_t len, Partial* out, bool* matched)
{
    return out && matched && Valid(p) && Evaluate(p, raw, len, *out, *matched);
}

bool DstorePxMerge(const Partial& delta, Partial* dst)
{
    int64_t count, sum;
    if (!dst || delta.count < 0 || dst->count < 0 || delta.key != dst->key || delta.keyNull != dst->keyNull ||
        (delta.keyNull && delta.key) || (!delta.hasSum && delta.sum) || (!dst->hasSum && dst->sum) ||
        __builtin_add_overflow(dst->count, delta.count, &count) || __builtin_add_overflow(dst->sum, delta.sum, &sum))
        return false;
    dst->count = count;
    dst->sum = sum;
    dst->hasSum = dst->hasSum || delta.hasSum;
    return true;
}

bool DstorePxGroups::Init(const Fragment& p, Partial* rows, uint32_t* slots, uint32_t capacity)
{
    return InitDynamic(p, rows, slots, capacity, capacity, nullptr, nullptr);
}

bool DstorePxGroups::InitDynamic(const Fragment& p, Partial* rows, uint32_t* slots,
    uint32_t initialCapacity, uint32_t maxCapacity, GrowFn grow, void* growCtx)
{
    m_plan = nullptr;
    m_rows = nullptr;
    m_slots = nullptr;
    m_capacity = 0;
    m_maxCapacity = 0;
    m_size = 0;
    m_grow = nullptr;
    m_growCtx = nullptr;
    if (!Valid(p) || !rows || !slots || !initialCapacity || initialCapacity > maxCapacity ||
        maxCapacity > UINT32_MAX / 2 || (initialCapacity & (initialCapacity - 1)) ||
        (maxCapacity & (maxCapacity - 1)) || (initialCapacity < maxCapacity && !grow))
        return false;
    m_plan = &p;
    m_rows = rows;
    m_slots = slots;
    m_capacity = initialCapacity;
    m_maxCapacity = p.groupAttr ? maxCapacity : initialCapacity;
    m_grow = p.groupAttr ? grow : nullptr;
    m_growCtx = p.groupAttr ? growCtx : nullptr;
    if (!p.groupAttr) {
        m_rows[m_size++] = {};
    } else {
        std::fill_n(m_slots, 2 * initialCapacity, 0u);
    }
    return true;
}

bool DstorePxGroups::RehashGrow()
{
    if (!m_plan || !m_plan->groupAttr || !m_grow || m_capacity >= m_maxCapacity)
        return false;
    const uint32_t newCap = m_capacity * 2;
    Partial* rows = m_rows;
    uint32_t* slots = m_slots;
    if (!m_grow(m_growCtx, m_capacity, newCap, m_size, &rows, &slots) || !rows || !slots)
        return false;
    m_rows = rows;
    m_slots = slots;
    m_capacity = newCap;
    std::fill_n(m_slots, 2 * newCap, 0u);
    const uint32_t mask = 2 * newCap - 1;
    for (uint32_t i = 0; i < m_size; ++i) {
        uint32_t hash = static_cast<uint32_t>(m_rows[i].key);
        hash = (hash ^ (hash >> 16)) * 0x9e3779b1u;
        uint32_t bucket = (hash ^ (hash >> 16)) & mask;
        while (m_slots[bucket])
            bucket = (bucket + 1) & mask;
        m_slots[bucket] = i + 1;
    }
    return true;
}

bool DstorePxGroups::Add(const void* raw, size_t len)
{
    bool matched;
    Partial delta;
    return m_plan && Evaluate(*m_plan, raw, len, delta, matched) && (!matched || Merge(delta));
}

bool DstorePxGroups::Merge(const Partial& delta, SourceSeen* seen)
{
    if (!m_plan || (seen && m_maxCapacity > MAX_SOURCE_GROUPS) || !ValidPartial(*m_plan, delta))
        return false;
    uint32_t index = 0;
    uint32_t bucket = 0;
    if (m_plan->groupAttr) {
        const uint32_t mask = 2 * m_capacity - 1;
        uint32_t hash = static_cast<uint32_t>(delta.key);
        hash = (hash ^ (hash >> 16)) * 0x9e3779b1u;
        const uint32_t mixed = hash ^ (hash >> 16);
        bucket = mixed & mask;
        while (m_slots[bucket]) {
            index = m_slots[bucket] - 1;
            if (m_rows[index].key == delta.key && m_rows[index].keyNull == delta.keyNull)
                break;
            bucket = (bucket + 1) & mask;
        }
        if (!m_slots[bucket]) {
            if (m_size == m_capacity) {
                if (!RehashGrow())
                    return false;
                const uint32_t newMask = 2 * m_capacity - 1;
                bucket = mixed & newMask;
                while (m_slots[bucket])
                    bucket = (bucket + 1) & newMask;
            }
            index = m_size;
        }
    }
    /* Row indices remain stable until Finish, including for colliding keys.
     * Publish the source bit only after a successful insert or merge. */
    if (seen && ((*seen)[index / 8] & (1U << (index % 8))))
        return false;
    if (index == m_size) {
        m_rows[m_size++] = delta;
        m_slots[bucket] = m_size;
    } else {
        Partial merged = m_rows[index];
        if (!DstorePxMerge(delta, &merged) || !ValidPartial(*m_plan, merged))
            return false;
        m_rows[index] = merged;
    }
    if (seen)
        (*seen)[index / 8] |= 1U << (index % 8);
    return true;
}

namespace {
using DstorePxWire::Get;
using DstorePxWire::Put;

constexpr size_t HEADER = 18;
static_assert(HEADER + 2 * DSTORE_PX_MAX_COLS + 5 * DSTORE_PX_MAX_OPS +
    12 * DSTORE_PX_MAX_PARAMS <= DSTORE_PX_PLAN_BYTES, "encoded F1 capacity");

size_t ParamSize(const DstorePxParam& b)
{
    return b.isNull ? 0 : (b.kind == PARAM_INT ? 4 : 1);
}

struct DataLayout {
    size_t keys;
    size_t counts;
    size_t sums;
    size_t bitmap;
    size_t bytes;

    bool Set(const Fragment& p, uint32_t n)
    {
        if (!n || n > DATA_MAX / 8 || (!p.groupAttr && n != 1))
            return false;
        bitmap = (n + 7u) / 8u;
        keys = 4;
        counts = keys + (p.groupAttr ? bitmap + 4 * n : 0);
        sums = counts + (p.countStar ? 8 * n : 0);
        bytes = sums + (p.sumAttr ? bitmap + 8 * n : 0);
        return bytes <= DATA_MAX;
    }
};
} /* namespace */

bool DstorePxPlanEncode(const Fragment& p, void* bytes, size_t capacity, size_t* len)
{
    if (!bytes || !len || !Valid(p))
        return false;
    size_t size = HEADER + 2 * p.colCount + 5 * p.opCount;
    for (int i = 0; i < p.paramCount; ++i)
        size += 8 + ParamSize(p.params[i]);
    if (size > capacity)
        return false;
    uint8_t* b = static_cast<uint8_t*>(bytes);
    Put(b, CODEC_V1, 4);
    Put(b + 4, p.dbNode, 4);
    Put(b + 8, p.relNode, 4);
    b[12] = p.colCount;
    b[13] = p.countStar;
    b[14] = p.groupAttr;
    b[15] = p.sumAttr;
    b[16] = p.opCount;
    b[17] = p.paramCount;
    size_t at = HEADER;
    for (int i = 0; i < p.colCount; ++i) {
        b[at++] = p.cols[i].type;
        b[at++] = p.cols[i].nullable;
    }
    for (int i = 0; i < p.opCount; ++i) {
        b[at++] = static_cast<uint8_t>(p.ops[i].op);
        Put(b + at, p.ops[i].arg, 4);
        at += 4;
    }
    for (int i = 0; i < p.paramCount; ++i) {
        const DstorePxParam& param = p.params[i];
        const size_t n = ParamSize(param);
        Put(b + at, param.slot, 2);
        b[at + 2] = param.kind;
        b[at + 3] = param.isNull;
        Put(b + at + 4, n, 4);
        Put(b + at + 8, param.value, n);
        at += 8 + n;
    }
    *len = at;
    return true;
}

bool DstorePxPlanDecode(const void* bytes, size_t len, Fragment* out)
{
    const uint8_t* b = static_cast<const uint8_t*>(bytes);
    if (!b || !out || len < HEADER || len > DSTORE_PX_PLAN_BYTES || Get(b, 4) != CODEC_V1)
        return false;
    Fragment p = {};
    p.dbNode = Get(b + 4, 4);
    p.relNode = Get(b + 8, 4);
    p.colCount = b[12];
    p.countStar = b[13];
    p.groupAttr = b[14];
    p.sumAttr = b[15];
    p.opCount = b[16];
    p.paramCount = b[17];
    if (p.colCount > DSTORE_PX_MAX_COLS || p.opCount > DSTORE_PX_MAX_OPS ||
        p.paramCount > DSTORE_PX_MAX_PARAMS || HEADER + 2 * p.colCount + 5 * p.opCount > len)
        return false;
    size_t at = HEADER;
    for (int i = 0; i < p.colCount; ++i) {
        p.cols[i] = {b[at], b[at + 1]};
        at += 2;
    }
    for (int i = 0; i < p.opCount; ++i) {
        p.ops[i] = {static_cast<Op>(b[at]), static_cast<int32_t>(Get(b + at + 1, 4))};
        at += 5;
    }
    for (int i = 0; i < p.paramCount; ++i) {
        if (len - at < 8)
            return false;
        DstorePxParam& param = p.params[i];
        param.slot = Get(b + at, 2);
        param.kind = b[at + 2];
        param.isNull = b[at + 3];
        const size_t n = Get(b + at + 4, 4);
        at += 8;
        if (n != ParamSize(param) || len - at < n)
            return false;
        param.value = static_cast<int32_t>(Get(b + at, n));
        at += n;
    }
    if (at != len || !Valid(p))
        return false;
    *out = p;
    return true;
}

/* Reuse the encoder layout, including both nullable bitmaps. Compute once
 * per producer, before reserving any credit. Never wait on an oversized row. */
uint32_t DstorePxRowsPerBatch(const Fragment& p, size_t payloadBytes, uint32_t maximum)
{
    DataLayout layout;
    if (!maximum || !Valid(p))
        return 0;
    if (!p.groupAttr)
        maximum = 1;
    if (layout.Set(p, maximum) && layout.bytes <= payloadBytes)
        return maximum;
    uint32_t lo = 0, hi = maximum;
    while (hi - lo > 1) {
        const uint32_t mid = lo + (hi - lo) / 2;
        if (layout.Set(p, mid) && layout.bytes <= payloadBytes)
            lo = mid;
        else
            hi = mid;
    }
    return lo;
}

bool DstorePxPartialEncode(const Fragment& p, const Partial* rows, uint32_t n, void* bytes, size_t capacity,
    size_t* len)
{
    DataLayout layout;
    if (!rows || !bytes || !len || !Valid(p) || !layout.Set(p, n) || layout.bytes > capacity)
        return false;
    for (uint32_t i = 0; i < n; ++i) {
        if (!ValidPartial(p, rows[i]))
            return false;
    }
    uint8_t* b = static_cast<uint8_t*>(bytes);
    Put(b, n, 4);
    if (p.groupAttr)
        std::fill_n(b + layout.keys, layout.bitmap, 0);
    if (p.sumAttr)
        std::fill_n(b + layout.sums, layout.bitmap, 0);
    for (uint32_t i = 0; i < n; ++i) {
        const Partial& row = rows[i];
        const uint8_t bit = 1u << (i % 8);
        if (p.groupAttr) {
            if (!row.keyNull)
                b[layout.keys + i / 8] |= bit;
            Put(b + layout.keys + layout.bitmap + 4 * i, row.key, 4);
        }
        if (p.countStar)
            Put(b + layout.counts + 8 * i, row.count, 8);
        if (p.sumAttr) {
            if (row.hasSum)
                b[layout.sums + i / 8] |= bit;
            Put(b + layout.sums + layout.bitmap + 8 * i, row.sum, 8);
        }
    }
    *len = layout.bytes;
    return true;
}

bool DstorePxPartialDecode(const Fragment& p, const void* bytes, size_t len, Partial* rows, uint32_t capacity,
    uint32_t* count)
{
    const uint8_t* b = static_cast<const uint8_t*>(bytes);
    if (!b || !rows || !count || len < 4 || !Valid(p))
        return false;
    const uint32_t n = Get(b, 4);
    DataLayout layout;
    if (n > capacity || !layout.Set(p, n) || len != layout.bytes)
        return false;
    const uint8_t unused = (n % 8) ? (0xffu << (n % 8)) : 0;
    if ((p.groupAttr && (b[layout.keys + layout.bitmap - 1] & unused)) ||
        (p.sumAttr && (b[layout.sums + layout.bitmap - 1] & unused)))
        return false;
    /* Caller provides scratch rows. Publish count only on complete success. */
    for (uint32_t i = 0; i < n; ++i) {
        const uint8_t bit = 1u << (i % 8);
        Partial row = {};
        if (p.groupAttr) {
            row.keyNull = !(b[layout.keys + i / 8] & bit);
            row.key = static_cast<int32_t>(Get(b + layout.keys + layout.bitmap + 4 * i, 4));
        }
        if (p.countStar)
            row.count = static_cast<int64_t>(Get(b + layout.counts + 8 * i, 8));
        if (p.sumAttr) {
            row.hasSum = (b[layout.sums + i / 8] & bit) != 0;
            row.sum = static_cast<int64_t>(Get(b + layout.sums + layout.bitmap + 8 * i, 8));
        }
        if (!ValidPartial(p, row))
            return false;
        rows[i] = row;
    }
    *count = n;
    return true;
}

namespace {
/* Keep the dictionary in one place. Opcode implies the exact operator,
 * argument types, result type and pg_catalog implementation on both peers. */
struct Comparison {
    Op op;
    Oid oid;
    Oid fn;
    const char* implementation;
};
const Comparison comparisons[] = {
    {Op::Eq, INT4EQOID, F_INT4EQ, "int4eq"}, {Op::Ne, INT4NEOID, F_INT4NE, "int4ne"},
    {Op::Lt, INT4LTOID, F_INT4LT, "int4lt"}, {Op::Le, INT4LEOID, F_INT4LE, "int4le"},
    {Op::Gt, INT4GTOID, F_INT4GT, "int4gt"}, {Op::Ge, INT4GEOID, F_INT4GE, "int4ge"},
    {Op::BoolEq, BooleanEqualOperator, F_BOOLEQ, "booleq"}
};

bool ExactText(Datum value, const char* expected)
{
    const text* t = reinterpret_cast<const text*>(DatumGetPointer(value));
    return t && !VARATT_IS_EXTERNAL(t) && !VARATT_IS_COMPRESSED(t) &&
        VARSIZE_ANY_EXHDR(t) == strlen(expected) && memcmp(VARDATA_ANY(t), expected, strlen(expected)) == 0;
}

bool CheckProc(Oid oid, const char* implementation, Oid result, Oid a, Oid b, bool strict, bool aggregate = false)
{
    HeapTuple tuple = SearchSysCache1(PROCOID, ObjectIdGetDatum(oid));
    if (!HeapTupleIsValid(tuple))
        return false;
    const Form_pg_proc proc = (Form_pg_proc)GETSTRUCT(tuple);
    bool isNull;
    const Datum source = SysCacheGetAttr(PROCOID, tuple, Anum_pg_proc_prosrc, &isNull);
    const bool ok = proc->pronamespace == PG_CATALOG_NAMESPACE && proc->prolang == INTERNALlanguageId &&
        !proc->proretset && !proc->provariadic && !proc->prosecdef && !proc->proiswindow &&
        proc->provolatile == PROVOLATILE_IMMUTABLE && proc->proisagg == aggregate && proc->proisstrict == strict &&
        proc->prorettype == result && proc->pronargs == (b ? 2 : a ? 1 : 0) &&
        (!a || proc->proargtypes.values[0] == a) && (!b || proc->proargtypes.values[1] == b) &&
        !isNull && ExactText(source, implementation);
    ReleaseSysCache(tuple);
    return ok;
}

bool CheckComparison(const Comparison& op)
{
    HeapTuple tuple = SearchSysCache1(OPEROID, ObjectIdGetDatum(op.oid));
    if (!HeapTupleIsValid(tuple))
        return false;
    const Form_pg_operator form = (Form_pg_operator)GETSTRUCT(tuple);
    const Oid type = op.op == Op::BoolEq ? BOOLOID : INT4OID;
    const bool ok = form->oprnamespace == PG_CATALOG_NAMESPACE && form->oprcode == op.fn &&
        form->oprleft == type && form->oprright == type && form->oprresult == BOOLOID;
    ReleaseSysCache(tuple);
    return ok && CheckProc(op.fn, op.implementation, BOOLOID, type, type, true);
}

bool CheckAggregate(bool count)
{
    const Oid oid = count ? COUNTOID : INT4SUMFUNCOID;
    const Oid trans = count ? F_INT8INC : F_INT4_SUM;
    HeapTuple tuple = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(oid));
    if (!HeapTupleIsValid(tuple))
        return false;
    const Form_pg_aggregate agg = (Form_pg_aggregate)GETSTRUCT(tuple);
    bool ok = agg->aggtransfn == trans && agg->aggcollectfn == F_INT8_SUM_TO_INT8 &&
        !agg->aggfinalfn && !agg->aggsortop && agg->aggtranstype == INT8OID;
    /* These attributes follow variable-length fields in pg_aggregate. */
    bool kindNull, directNull;
    Datum kind = SysCacheGetAttr(AGGFNOID, tuple, Anum_pg_aggregate_aggkind, &kindNull);
    Datum direct = SysCacheGetAttr(AGGFNOID, tuple, Anum_pg_aggregate_aggnumdirectargs, &directNull);
    ok = ok && !kindNull && !directNull && DatumGetChar(kind) == AGGKIND_NORMAL &&
        DatumGetInt16(direct) == AGGNUMDIRECTARGS_DEFAULT;
    for (int field : {Anum_pg_aggregate_agginitval, Anum_pg_aggregate_agginitcollect}) {
        bool isNull;
        Datum value = SysCacheGetAttr(AGGFNOID, tuple, field, &isNull);
        ok = ok && (count ? !isNull && ExactText(value, "0") : isNull);
    }
    ReleaseSysCache(tuple);
    return ok && CheckProc(oid, "aggregate_dummy", INT8OID, count ? InvalidOid : INT4OID, InvalidOid, false, true) &&
        CheckProc(trans, count ? "int8inc" : "int4_sum", INT8OID, INT8OID, count ? InvalidOid : INT4OID, count);
}

bool Signatures(const Fragment& p)
{
    if ((p.countStar && !CheckAggregate(true)) || (p.sumAttr && !CheckAggregate(false)) ||
        !CheckProc(F_INT8_SUM_TO_INT8, "int8_sum_to_int8", INT8OID, INT8OID, INT8OID, false))
        return false;
    if (p.groupAttr) {
        RegProcedure left, right;
        if (!get_op_hash_functions(INT4EQOID, &left, &right) || left != F_HASHINT4 || right != F_HASHINT4 ||
            !CheckProc(F_HASHINT4, "hashint4", INT4OID, INT4OID, InvalidOid, true))
            return false;
    }
    for (const Comparison& op : comparisons) {
        bool needed = p.groupAttr && op.op == Op::Eq;
        for (int i = 0; i < p.opCount && !needed; ++i)
            needed = p.ops[i].op == op.op;
        if (needed && !CheckComparison(op))
            return false;
    }
    return true;
}

uint8_t ColumnId(Oid oid)
{
    switch (oid) {
        case INT2OID: return PX_I2;
        case INT4OID: return PX_I4;
        case INT8OID: return PX_I8;
        case BOOLOID: return PX_BOOL;
        case FLOAT4OID: return PX_F4;
        case FLOAT8OID: return PX_F8;
        case VARCHAROID:
        case BPCHAROID:
        case TEXTOID:
        case BYTEAOID: return PX_INLINE;
        default: return 0;
    }
}

bool Source(Relation rel, Fragment& p)
{
    if (!rel || !rel->rd_rel || !rel->rd_att || rel->rd_node.spcNode != OgDstore::ROW_SPACE ||
        rel->rd_node.dbNode != u_sess->proc_cxt.MyDatabaseId || !rel->rd_node.relNode ||
        rel->rd_rel->relkind != RELKIND_RELATION || rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        rel->rd_rel->relhasoids || rel->rd_rel->relhassubclass || RelationIsPartitioned(rel) ||
        rel->rd_att->tdhasuids || RelationEnableRowSecurity(rel) || RelationForceRowSecurity(rel) ||
        rel->rd_att->natts <= 0 || (size_t)rel->rd_att->natts > DSTORE_PX_MAX_COLS)
        return false;
    p.dbNode = rel->rd_node.dbNode;
    p.relNode = rel->rd_node.relNode;
    p.colCount = rel->rd_att->natts;
    for (int i = 0; i < p.colCount; ++i) {
        const Form_pg_attribute a = TupleDescAttr(rel->rd_att, i);
        const uint8_t type = ColumnId(a->atttypid);
        if (a->attisdropped || a->attnum != i + 1 || !type || (type == PX_I4 && a->attlen != 4) ||
            (type == PX_BOOL && a->attlen != 1))
            return false;
        p.cols[i] = {type, static_cast<uint8_t>(!a->attnotnull)};
    }
    return true;
}

bool SingleSource(List* rtable, Oid expected)
{
    if (list_length(rtable) != 1)
        return false;
    const RangeTblEntry* r = (RangeTblEntry*)linitial(rtable);
    return r && IsA(r, RangeTblEntry) && r->rtekind == RTE_RELATION && r->relkind == RELKIND_RELATION &&
        r->relid && (!expected || r->relid == expected) && !r->isResultRel && !r->tablesample && !r->timecapsule &&
        !r->ispartrel && !r->isContainPartition && !r->isContainSubPartition && !r->refSynOid &&
        !r->security_barrier && !r->securityQuals && !r->checkAsUser && !r->subquery && !r->lateral &&
        !r->relhasbucket && !r->isbucket && !r->is_ustore && !r->sublink_pull_up && !r->subquery_pull_up &&
        !r->pulled_from_subquery && r->requiredPerms == ACL_SELECT;
}

const Expr* Target(List* list, int slot)
{
    if (slot <= 0 || slot > list_length(list))
        return nullptr;
    const TargetEntry* entry = (TargetEntry*)list_nth(list, slot - 1);
    return entry && IsA(entry, TargetEntry) && entry->resno == slot ? entry->expr : nullptr;
}

bool PlainVar(const Var* v)
{
    return v && IsA(v, Var) && !v->varlevelsup && v->varattno > 0;
}

/* Resolve setrefs' OUTER_VAR through the actual child targetlist. Index
 * expressions, implicit casts, whole-row and system Vars never become heap
 * ordinals. An index may be replaced by a full range scan only if the
 * original table predicate is recoverable (including every index qual). */
struct Inputs {
    Fragment& p;
    ParamListInfo params;
    bool query;
    Plan* scan = nullptr;
    int indexKey = 0;
    bool originalIndexQual = false;
    bool fixedColumn[DSTORE_PX_MAX_COLS + 1] = {};

    int Column(const Expr* expr, bool outer = false) const
    {
        const Var* v = (const Var*)expr;
        if (!PlainVar(v))
            return 0;
        const Oid type = v->vartype;
        if (outer && !query) {
            if (v->varno != OUTER_VAR || !scan)
                return 0;
            v = (const Var*)Target(scan->targetlist, v->varattno);
            if (!PlainVar(v) || v->vartype != type)
                return 0;
        }
        int att = v->varattno;
        if (v->varno == INDEX_VAR && indexKey && att == 1)
            att = indexKey;
        else if (v->varno != 1)
            return 0;
        if (att <= 0 || (size_t)att > DSTORE_PX_MAX_COLS)
            return 0;
        if (query)
            return att;
        return ColumnIs(p, att, ColumnId(type)) ? att : 0;
    }

    bool Emit(Op op, int32_t arg = 0)
    {
        if (p.opCount >= DSTORE_PX_MAX_OPS)
            return false;
        p.ops[p.opCount++] = {op, arg};
        return true;
    }

    bool Parameter(const Param* param)
    {
        if (param->paramkind != PARAM_EXTERN || param->paramid < 1 || param->paramid > UINT16_MAX ||
            (param->paramtype != INT4OID && param->paramtype != BOOLOID) || param->paramcollid ||
            param->tableOfIndexType || param->recordVarTypOid || param->tableOfIndexTypeList ||
            param->is_pkg_var || param->args)
            return false;
        if (query)
            return true;
        if (!params || params->numParams < param->paramid || params->paramFetch)
            return false;
        const ParamExternData& value = params->params[param->paramid - 1];
        if (value.ptype != param->paramtype || value.tabInfo)
            return false;
        const bool isInt = value.ptype == INT4OID;
        if (!Binding(p, param->paramid)) {
            if (p.paramCount == DSTORE_PX_MAX_PARAMS)
                return false;
            int pos = p.paramCount++;
            while (pos > 0 && p.params[pos - 1].slot > param->paramid) {
                p.params[pos] = p.params[pos - 1];
                --pos;
            }
            p.params[pos] = {static_cast<uint16_t>(param->paramid), isInt ? PARAM_INT : PARAM_BOOL,
                static_cast<uint8_t>(value.isnull),
                value.isnull ? 0 : isInt ? DatumGetInt32(value.value) : DatumGetBool(value.value)};
        }
        return Emit(isInt ? Op::ParamInt : Op::ParamBool, param->paramid);
    }

    /* Check signatures before folding as well as in the physical plan.
     * Only IS [NOT] NULL accepts either scalar type. Every non-leaf
     * operation in the restricted F1 instruction set returns bool. */
    bool Filter(const Expr* expr, unsigned depth = 0, Oid expected = BOOLOID)
    {
        if (!expr || depth >= DSTORE_PX_MAX_OPS)
            return false;
        if (expected == INT4OID && !IsA(expr, Var) && !IsA(expr, Const) && !IsA(expr, Param))
            return false;
        switch (nodeTag(expr)) {
            case T_Var: {
                const Var* v = (const Var*)expr;
                const int col = Column(expr);
                return col && (!expected || v->vartype == expected) &&
                    (v->vartype == BOOLOID || v->vartype == INT4OID) && !v->varcollid &&
                    Emit(Op::Column, col);
            }
            case T_Const: {
                const Const* c = (const Const*)expr;
                const bool isInt = c->consttype == INT4OID;
                if ((expected && c->consttype != expected) || (c->consttype != BOOLOID && !isInt) ||
                    !c->constbyval || c->ismaxvalue ||
                    c->constlen != (isInt ? 4 : 1) || c->constcollid)
                    return false;
                if (c->constisnull)
                    return Emit(isInt ? Op::NullInt : Op::NullBool);
                return isInt ? Emit(Op::Int, DatumGetInt32(c->constvalue)) : Emit(Op::Bool, DatumGetBool(c->constvalue));
            }
            case T_Param: {
                const Param* param = (const Param*)expr;
                return (!expected || param->paramtype == expected) && Parameter(param);
            }
            case T_OpExpr: {
                const OpExpr* op = (const OpExpr*)expr;
                if (list_length(op->args) != 2 || op->opretset || op->opresulttype != BOOLOID ||
                    op->opcollid || op->inputcollid)
                    return false;
                for (const Comparison& cmp : comparisons) {
                    if (cmp.oid == op->opno &&
                        (cmp.fn == op->opfuncid || ((query || originalIndexQual) && !op->opfuncid))) {
                        const Oid type = cmp.op == Op::BoolEq ? BOOLOID : INT4OID;
                        return Filter((Expr*)linitial(op->args), depth + 1, type) &&
                            Filter((Expr*)lsecond(op->args), depth + 1, type) && Emit(cmp.op);
                    }
                }
                return false;
            }
            case T_NullTest: {
                const NullTest* n = (const NullTest*)expr;
                return !n->argisrow && (n->nulltesttype == IS_NULL || n->nulltesttype == IS_NOT_NULL) &&
                    Filter(n->arg, depth + 1, InvalidOid) &&
                    Emit(n->nulltesttype == IS_NULL ? Op::IsNull : Op::IsNotNull);
            }
            case T_BooleanTest: {
                // UNKNOWN is SQL NULL only for boolean inputs. The existing
                // null tests evaluate the operand once and return a non-NULL bool.
                const BooleanTest* b = (const BooleanTest*)expr;
                return (b->booltesttype == IS_UNKNOWN || b->booltesttype == IS_NOT_UNKNOWN) &&
                    Filter(b->arg, depth + 1) && Emit(b->booltesttype == IS_UNKNOWN ? Op::IsNull : Op::IsNotNull);
            }
            case T_BoolExpr: {
                const BoolExpr* b = (const BoolExpr*)expr;
                if (b->boolop == NOT_EXPR)
                    return list_length(b->args) == 1 && Filter((Expr*)linitial(b->args), depth + 1) &&
                        Emit(Op::Not);
                if ((b->boolop != AND_EXPR && b->boolop != OR_EXPR) || list_length(b->args) < 2)
                    return false;
                int count = 0;
                ListCell* cell;
                foreach (cell, b->args) {
                    if (!Filter((Expr*)lfirst(cell), depth + 1) ||
                        (count++ && !Emit(b->boolop == AND_EXPR ? Op::And : Op::Or)))
                        return false;
                }
                return true;
            }
            default:
                return false;
        }
    }

    bool Quals(List* list)
    {
        ListCell* cell;
        foreach (cell, list) {
            const unsigned start = p.opCount;
            if (!Filter((Expr*)lfirst(cell)))
                return false;
            /* The planner can omit a Sort when a group key is constant.
             * Only a whole, validated scan conjunct proves this. A matching
             * subexpression inside OR or NOT does not constrain every row. */
            const DstorePxInstruction* q = p.ops + start;
            const unsigned n = p.opCount - start;
            if (n == 2 && q[0].op == Op::Column && q[1].op == Op::IsNull)
                fixedColumn[q[0].arg] = true;
            if (n == 3 && q[2].op == Op::Eq) {
                const unsigned col = q[0].op == Op::Column ? 0 : 1;
                const Op value = q[1 - col].op;
                if (q[col].op == Op::Column && (value == Op::Int || value == Op::ParamInt))
                    fixedColumn[q[col].arg] = true;
            }
            if (start && !Emit(Op::And))
                return false;
        }
        return true;
    }
};

bool AllowedAggregate(const Aggref* a, Inputs& in)
{
    if (!a || !IsA(a, Aggref) || a->aggtype != INT8OID || a->aggcollid || a->inputcollid ||
        a->aggdirectargs || a->aggorder || a->aggdistinct || a->aggfilter || a->aggiskeep || a->aggkpfirst ||
        a->aggvariadic || a->agglevelsup || a->aggkind != AGGKIND_NORMAL || a->aggsplit ||
        (a->aggtranstype && a->aggtranstype != INT8OID))
        return false;
#ifdef PGXC
    if (a->aggtrantype != INT8OID || !a->agghas_collectfn || a->aggstage)
        return false;
#endif
#ifdef USE_SPQ
    if (a->aggsplittype != AGGSTAGE_NORMAL)
        return false;
#endif
    if (a->aggfnoid == COUNTOID && a->aggstar && !a->args && !a->aggargtypes) {
        in.p.countStar = 1;
        return true;
    }
    if (a->aggfnoid != INT4SUMFUNCOID || a->aggstar || list_length(a->args) != 1 ||
        (a->aggargtypes && (list_length(a->aggargtypes) != 1 || linitial_oid(a->aggargtypes) != INT4OID)))
        return false;
    const Var* v = (const Var*)Target(a->args, 1);
    if (!PlainVar(v) || v->vartype != INT4OID || v->varcollid || ((TargetEntry*)linitial(a->args))->resjunk)
        return false;
    const int col = in.Column((const Expr*)v, true);
    if (!col || (in.p.sumAttr && in.p.sumAttr != col))
        return false;
    in.p.sumAttr = col;
    return true;
}

/* A final QC-only expression is never serialized or evaluated here. */
bool FinalOnly(const FuncExpr* f)
{
    if (!f || !IsA(f, FuncExpr) || f->funcretset || f->funcvariadic || f->refSynOid)
        return false;
    if (f->funcid == F_SHOW_CONFIG_BY_NAME) {
        if (f->funcresulttype != TEXTOID || list_length(f->args) != 1)
            return false;
        const Const* value = (Const*)linitial(f->args);
        return value && IsA(value, Const) && !value->constisnull && value->consttype == TEXTOID &&
            !value->constbyval && !value->ismaxvalue && ExactText(value->constvalue, "TimeZone");
    }
    if (f->args)
        return false;
    switch (f->funcid) {
        case F_CLOCK_TIMESTAMP:
        case F_NOW: return f->funcresulttype == TIMESTAMPTZOID;
        case F_DRANDOM: return f->funcresulttype == FLOAT8OID;
        case F_PG_BACKEND_PID: return f->funcresulttype == INT8OID;
        case F_CURRENT_USER: return f->funcresulttype == NAMEOID;
        default: return false;
    }
}

bool FinalTargets(List* list, Inputs& in)
{
    ListCell* cell;
    int slot = 0;
    foreach (cell, list) {
        const TargetEntry* t = (TargetEntry*)lfirst(cell);
        if (!t || !IsA(t, TargetEntry) || t->resno != ++slot || !t->expr)
            return false;
        if (IsA(t->expr, Aggref)) {
            if (!AllowedAggregate((Aggref*)t->expr, in))
                return false;
        } else if (IsA(t->expr, Var)) {
            if (!in.p.groupAttr || in.Column(t->expr, true) != in.p.groupAttr)
                return false;
        } else if (!in.query && !in.p.groupAttr && IsA(t->expr, Const)) {
            /* The original whitelist admitted CURRENT_USER. The native
             * planner can fold it to NAME. It stays in the QC projection. */
            const Const* c = (const Const*)t->expr;
            if (c->consttype != NAMEOID || c->constlen != NAMEDATALEN || c->constbyval ||
                c->constisnull || c->ismaxvalue)
                return false;
        } else if (in.p.groupAttr || !FinalOnly((FuncExpr*)t->expr)) {
            return false;
        }
    }
    return in.p.countStar || in.p.sumAttr;
}

bool IsOne(const Node* n, Oid type)
{
    const Const* c = (const Const*)n;
    return c && IsA(c, Const) && c->constbyval && !c->constisnull && !c->ismaxvalue &&
        c->consttype == type && (type == INT8OID ? DatumGetInt64(c->constvalue) == 1 :
        type == INT4OID && DatumGetInt32(c->constvalue) == 1);
}

bool LimitOne(const Node* n)
{
    if (IsOne(n, INT8OID))
        return true;
    /* Before folding, LIMIT 1 may still have the parser's int4 -> int8 cast. */
    if (!n || !IsA(n, FuncExpr))
        return false;
    const FuncExpr* f = (const FuncExpr*)n;
    return f->funcid == F_INT48 && f->funcresulttype == INT8OID && !f->funcretset && !f->funcvariadic &&
        list_length(f->args) == 1 && IsOne((Node*)linitial(f->args), INT4OID);
}

bool Having(const Node* n, Inputs& in)
{
    const OpExpr* o = (const OpExpr*)n;
    if (!o || !IsA(o, OpExpr) || o->opretset || o->opresulttype != BOOLOID ||
        o->opcollid || o->inputcollid || list_length(o->args) != 2)
        return false;
    const Aggref* a = (const Aggref*)linitial(o->args);
    const Const* limit = (const Const*)lsecond(o->args);
    return limit && IsA(limit, Const) && limit->constbyval && !limit->constisnull && !limit->ismaxvalue &&
        AllowedAggregate(a, in) && a->aggfnoid == COUNTOID &&
        ((o->opno == INT84GTOID && o->opfuncid == F_INT84GT && limit->consttype == INT4OID && limit->constlen == 4) ||
         (o->opno == INT8GTOID && o->opfuncid == F_INT8GT && limit->consttype == INT8OID && limit->constlen == 8));
}

const Expr* RefTarget(List* list, Index ref)
{
    ListCell* cell;
    foreach (cell, list) {
        const TargetEntry* t = (TargetEntry*)lfirst(cell);
        if (t && IsA(t, TargetEntry) && ref && t->ressortgroupref == ref)
            return t->expr;
    }
    return nullptr;
}

bool SortKey(const Expr* e, Oid op, Inputs& in)
{
    if (in.p.groupAttr)
        return (op == INT4LTOID || op == INT4GTOID) && in.Column(e, true) == in.p.groupAttr;
    return (op == FLOAT8LTOID || op == FLOAT8GTOID) && FinalOnly((FuncExpr*)e) &&
        ((FuncExpr*)e)->funcid == F_DRANDOM;
}

bool BasicNode(const Plan* p)
{
    return p && !p->righttree && !p->initPlan && !p->extParam && !p->allParam &&
        !p->vec_output && !p->parallel_enabled && !p->hasHashFilter && !p->filterIndexList &&
        !p->ndp_pushdown_condition && !p->ndp_pushdown_optimized && !p->ispwj &&
        !p->isDeltaTable && !p->rightRefState && !p->isinherit;
}

/* Only a complete, non-expression V3 int4 B-tree can substitute a heap
 * scan. A partial index could otherwise hide a predicate elided by the
 * optimizer. Restrict the opclass so its comparison semantics are known. */
bool IndexInput(Oid index, Oid table, Inputs& in)
{
    HeapTuple tuple = SearchSysCache1(INDEXRELID, ObjectIdGetDatum(index));
    if (!HeapTupleIsValid(tuple))
        return false;
    const Form_pg_index idx = (Form_pg_index)GETSTRUCT(tuple);
    bool predNull, exprNull, classNull, optNull;
    (void)SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indpred, &predNull);
    (void)SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indexprs, &exprNull);
    Datum classes = SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indclass, &classNull);
    Datum opts = SysCacheGetAttr(INDEXRELID, tuple, Anum_pg_index_indoption, &optNull);
    const bool ok = idx->indrelid == table && idx->indisvalid && idx->indisready && idx->indnatts == 1 &&
        predNull && exprNull && !classNull && !optNull &&
        ((oidvector*)DatumGetPointer(classes))->values[0] == INT4_BTREE_OPS_OID &&
        ((int2vector*)DatumGetPointer(opts))->values[0] == 0 && ColumnIs(in.p, idx->indkey.values[0], PX_I4);
    if (ok)
        in.indexKey = idx->indkey.values[0];
    ReleaseSysCache(tuple);
    return ok;
}

bool SimpleScan(const Scan* scan)
{
    return BasicNode(&scan->plan) && scan->scanrelid == 1 && !scan->isPartTbl &&
        !scan->tablesample && !scan->bucketInfo && !scan->scan_qual_optimized &&
        !scan->predicate_pushdown_optimized && !scan->pruningInfo;
}

bool ScanInput(Plan* plan, Oid table, Inputs& in)
{
    if (!plan || !(IsA(plan, SeqScan) || IsA(plan, IndexScan) || IsA(plan, IndexOnlyScan) ||
        IsA(plan, BitmapHeapScan)) || !SimpleScan((Scan*)plan))
        return false;
    in.scan = plan;
    List* indexQual = NIL;
    List* original = NIL;
    Oid index = InvalidOid;
    if (IsA(plan, BitmapHeapScan)) {
        BitmapIndexScan* bitmap = (BitmapIndexScan*)plan->lefttree;
        if (!bitmap || !IsA(bitmap, BitmapIndexScan) || !SimpleScan(&bitmap->scan) ||
            bitmap->scan.plan.lefttree || bitmap->scan.plan.qual || bitmap->scan.plan.targetlist || bitmap->is_partial)
            return false;
        index = bitmap->indexid;
        indexQual = bitmap->indexqual;
        original = ((BitmapHeapScan*)plan)->bitmapqualorig;
        if (!equal(original, bitmap->indexqualorig))
            return false;
    } else if (plan->lefttree) {
        return false;
    } else if (IsA(plan, IndexScan)) {
        const IndexScan* i = (IndexScan*)plan;
        if (i->is_partial || i->indexorderby || i->indexorderbyorig || i->idx_cstorequal ||
            i->cstorequal || i->targetlist || i->is_ustore || i->usecstoreindex)
            return false;
        index = i->indexid;
        indexQual = i->indexqual;
        original = i->indexqualorig;
    } else if (IsA(plan, IndexOnlyScan)) {
        const IndexOnlyScan* i = (IndexOnlyScan*)plan;
        if (i->is_partial || i->indexorderby || list_length(i->indextlist) != 1)
            return false;
        index = i->indexid;
        indexQual = i->indexqual;
        original = i->indexqualorig;
    }
    if (!IsA(plan, SeqScan)) {
        if (!index || !IndexInput(index, table, in) || list_length(indexQual) != list_length(original))
            return false;
        if (IsA(plan, IndexOnlyScan) && in.Column(Target(((IndexOnlyScan*)plan)->indextlist, 1)) != in.indexKey)
            return false;
        /* Validate both representations. The fixed index quals use INDEX_VAR
         * and are authoritative for the actual executed index conditions. */
        Fragment scratch = in.p;
        /* setrefs may leave the non-executed indexqualorig unresolved. */
        Inputs check{scratch, in.params, false, plan, in.indexKey, true};
        if (!check.Quals(original) || !in.Quals(indexQual))
            return false;
    }
    if (!in.Quals(plan->qual))
        return false;
    ListCell* cell;
    int slot = 0;
    foreach (cell, plan->targetlist) {
        const TargetEntry* target = (TargetEntry*)lfirst(cell);
        if (!target || !IsA(target, TargetEntry) || target->resno != ++slot)
            return false;
        /* build_one_column_tlist() can synthesize one junk Const for COUNT(*).
         * SUM and GROUP BY still require a real column via Inputs::Column. */
        if (target->resjunk && list_length(plan->targetlist) == 1 && target->expr && IsA(target->expr, Const))
            continue;
        if (!in.Column(target->expr))
            return false;
    }
    return true;
}

bool IsPassThrough(const Plan* p)
{
    if (!BasicNode(p) || p->qual || !p->lefttree ||
        list_length(p->targetlist) != list_length(p->lefttree->targetlist))
        return false;
    int slot = 0;
    ListCell* cell;
    foreach (cell, p->targetlist) {
        const TargetEntry* target = (TargetEntry*)lfirst(cell);
        if (!target || !IsA(target, TargetEntry) || target->resno != ++slot)
            return false;
        const Var* v = (Var*)target->expr;
        if (!PlainVar(v) || v->varno != OUTER_VAR || v->varattno != slot)
            return false;
    }
    return true;
}

bool SortShape(const Sort* s)
{
    return IsPassThrough(&s->plan) && s->numCols == 1 && s->sortColIdx && s->sortOperators &&
        s->collations && !s->collations[0] && s->nullsFirst;
}

DstorePxResult Compile(PlannedStmt* stmt, ParamListInfo params, Relation rel, Fragment& p)
{
    if (!stmt || !IsA(stmt, PlannedStmt) || stmt->commandType != CMD_SELECT || stmt->hasReturning ||
        stmt->hasModifyingCTE || stmt->resultRelations || stmt->rowMarks || stmt->utilityStmt || stmt->initPlan ||
        stmt->subplans || stmt->nParamExec || stmt->num_streams || stmt->has_obsrel || stmt->in_compute_pool)
        return DstorePxResult::SHAPE;
    if (!Source(rel, p) || !SingleSource(stmt->rtable, RelationGetRelid(rel)))
        return DstorePxResult::SOURCE;
    Inputs in{p, params, false};
    Plan* root = stmt->planTree;
    const Limit* limit = nullptr;
    const Sort* sort = nullptr;
    if (root && IsA(root, Limit)) {
        limit = (Limit*)root;
        if (!IsPassThrough(root) || limit->limitOffset || !LimitOne(limit->limitCount) ||
            limit->isPercent || limit->withTies)
            return DstorePxResult::SHAPE;
        root = root->lefttree;
    }
    if (root && IsA(root, Sort)) {
        sort = (Sort*)root;
        if (!SortShape(sort))
            return DstorePxResult::SHAPE;
        root = root->lefttree;
    }
    if (!BasicNode(root) || !IsA(root, Agg))
        return DstorePxResult::SHAPE;
    /* createplan sets is_sonichash on ordinary hash aggregates too. Only
     * VecAgg executes that variant, already excluded by the tag above. */
    const Agg* agg = (Agg*)root;
    if (agg->numCols < 0 || agg->numCols > 1 || agg->chain || agg->groupingSets || agg->aggParams ||
        agg->is_dummy || agg->unique_check ||
        (!agg->numCols && agg->aggstrategy != AGG_PLAIN) ||
        (agg->numCols && agg->aggstrategy != AGG_HASHED && agg->aggstrategy != AGG_SORTED))
        return DstorePxResult::AGG;
#ifdef USE_SPQ
    if (agg->aggsplittype != AGGSTAGE_NORMAL || stmt->is_spq_optmized)
        return DstorePxResult::SHAPE;
#endif
    Plan* scan = root->lefttree;
    const Sort* inputSort = nullptr;
    if (scan && IsA(scan, Sort)) {
        inputSort = (Sort*)scan;
        if (agg->aggstrategy != AGG_SORTED || !SortShape(inputSort))
            return DstorePxResult::SHAPE;
        scan = scan->lefttree;
    }
    if (!ScanInput(scan, RelationGetRelid(rel), in))
        return DstorePxResult::EXPR;
    if (agg->numCols) {
        if (limit || !agg->grpColIdx || !agg->grpOperators || agg->grpOperators[0] != INT4EQOID ||
            (agg->grp_collations && agg->grp_collations[0]))
            return DstorePxResult::AGG;
        int key = in.Column(Target(scan->targetlist, agg->grpColIdx[0]));
        if (!ColumnIs(p, key, PX_I4))
            return DstorePxResult::AGG;
        p.groupAttr = key;
        if (inputSort && (inputSort->sortColIdx[0] != agg->grpColIdx[0] ||
            (inputSort->sortOperators[0] != INT4LTOID && inputSort->sortOperators[0] != INT4GTOID)))
            return DstorePxResult::SHAPE;
        if (agg->aggstrategy == AGG_SORTED && !inputSort && !in.fixedColumn[key] &&
            (in.indexKey != key || !(IsA(scan, IndexOnlyScan) || IsA(scan, IndexScan))))
            return DstorePxResult::SHAPE;
    }
    if ((root->qual && (list_length(root->qual) != 1 || !Having((Node*)linitial(root->qual), in))) ||
        !FinalTargets(root->targetlist, in))
        return DstorePxResult::AGG;
    if (sort && !SortKey(Target(root->targetlist, sort->sortColIdx[0]), sort->sortOperators[0], in))
        return DstorePxResult::SHAPE;
    return Valid(p) && Signatures(p) ? DstorePxResult::OK : DstorePxResult::CAPABILITY;
}
} /* namespace */

DstorePxResult DstorePxCheckQuery(const Query* q)
{
    if (!q || !IsA(q, Query) || q->commandType != CMD_SELECT || !q->hasAggs || q->utilityStmt ||
        q->resultRelation || q->resultRelations || q->hasModifyingCTE || q->returningList || q->hasWindowFuncs ||
        q->hasTargetSRFs || q->hasSubLinks || q->hasDistinctOn || q->hasRecursive || q->hasSynonyms ||
        q->cteList || q->groupingSets || q->windowClause || q->distinctClause || q->setOperations || q->limitOffset ||
        q->limitIsPercent || q->limitWithTies || q->has_uservar || q->has_rotate ||
        list_length(q->groupClause) > 1 || list_length(q->sortClause) > 1 ||
        (q->limitCount && (q->groupClause || !LimitOne(q->limitCount))))
        return DstorePxResult::SHAPE;
    if (q->hasForUpdate || q->rowMarks)
        return DstorePxResult::TXN;
    if (q->hasRowSecurity)
        return DstorePxResult::CONTEXT;
    if (!SingleSource(q->rtable, InvalidOid) || !q->jointree || !IsA(q->jointree, FromExpr) ||
        list_length(q->jointree->fromlist) != 1)
        return DstorePxResult::SOURCE;
    const RangeTblRef* ref = (RangeTblRef*)linitial(q->jointree->fromlist);
    if (!ref || !IsA(ref, RangeTblRef) || ref->rtindex != 1)
        return DstorePxResult::SOURCE;

    Fragment fragment = {};
    Inputs in{fragment, nullptr, true};
    if (q->jointree->quals && !in.Filter((Expr*)q->jointree->quals))
        return DstorePxResult::EXPR;
    if (q->groupClause) {
        const SortGroupClause* g = (SortGroupClause*)linitial(q->groupClause);
        if (!g || !IsA(g, SortGroupClause) || g->eqop != INT4EQOID)
            return DstorePxResult::AGG;
        const Expr* e = RefTarget(q->targetList, g->tleSortGroupRef);
        fragment.groupAttr = in.Column(e);
        if (!fragment.groupAttr || ((Var*)e)->vartype != INT4OID)
            return DstorePxResult::AGG;
    }
    /* The only aggregate may be in HAVING. Collect it before checking the projection. */
    if ((q->havingQual && !Having(q->havingQual, in)) || !FinalTargets(q->targetList, in))
        return DstorePxResult::AGG;
    if (q->sortClause) {
        const SortGroupClause* s = (SortGroupClause*)linitial(q->sortClause);
        if (!s || !IsA(s, SortGroupClause) || !SortKey(RefTarget(q->targetList, s->tleSortGroupRef), s->sortop, in))
            return DstorePxResult::SHAPE;
    }
    return DstorePxResult::OK;
}

DstorePxResult DstorePxBuildPlan(PlannedStmt* stmt, ParamListInfo params, Relation rel, Fragment* out)
{
    if (!out)
        return DstorePxResult::CAPABILITY;
#ifdef OG_DSTORE_MULTIWRITE_V3
    if (!stmt || stmt->dstorePxEligible != 1)
        return DstorePxResult::SHAPE;
#endif
    if (IsTransactionBlock() || GetCurrentTransactionNestLevel() != 1 ||
        u_sess->utils_cxt.XactIsoLevel != XACT_READ_COMMITTED)
        return DstorePxResult::TXN;
    Fragment p = {};
    const DstorePxResult result = Compile(stmt, params, rel, p);
    if (result == DstorePxResult::OK)
        *out = p;
    return result;
}

bool DstorePxCheckRelation(const Fragment& p, Relation rel)
{
    Fragment local = {};
    if (!Valid(p) || !Source(rel, local) || local.dbNode != p.dbNode ||
        local.relNode != p.relNode || local.colCount != p.colCount)
        return false;
    for (int i = 0; i < p.colCount; ++i) {
        if (p.cols[i].type != local.cols[i].type || p.cols[i].nullable != local.cols[i].nullable)
            return false;
    }
    return Signatures(p);
}

bool DstorePxGroups::Finish(const Agg* agg)
{
    m_plan = nullptr; /* Sorting consumes the table; bucket indices are now invalid. */
    m_grow = nullptr;
    if (!agg || agg->aggstrategy != AGG_SORTED || m_size < 2)
        return true;
    /* A sorted aggregate can satisfy ORDER BY with no Sort above it. Honor
     * the original ordering even though the received states are unordered. */
    const Plan* child = agg->plan.lefttree;
    if (!child)
        return false;
    bool descending, nullsFirst;
    if (IsA(child, Sort)) {
        const Sort* sort = (const Sort*)child;
        descending = sort->sortOperators[0] == INT4GTOID;
        nullsFirst = sort->nullsFirst[0];
    } else if (IsA(child, IndexScan) || IsA(child, IndexOnlyScan)) {
        const ScanDirection direction = IsA(child, IndexScan) ? ((IndexScan*)child)->indexorderdir :
            ((IndexOnlyScan*)child)->indexorderdir;
        descending = ScanDirectionIsBackward(direction);
        nullsFirst = descending; /* Only an ascending, NULLS LAST index was admitted. */
    } else {
        /* With no ordered input a fixed key must yield zero or one group. */
        return false;
    }
    std::sort(m_rows, m_rows + m_size, [descending, nullsFirst](const Partial& a, const Partial& b) {
        if (a.keyNull != b.keyNull)
            return a.keyNull == nullsFirst;
        return descending ? a.key > b.key : a.key < b.key;
    });
    return true;
}

/* Same output contract as nodeAgg's project_aggregates. Fill the existing
 * aggno slots (including duplicates) and provide the original group Var.
 * Never evaluate the QC expression list on a worker, or evaluate it twice. */
TupleTableSlot* DstorePxProject(AggState* state, const Partial& row)
{
    PlanState* ps = &state->ss.ps;
    Agg* agg = (Agg*)ps->plan;
    ExprContext* ctx = ps->ps_ExprContext;
    TupleTableSlot* slot = state->ss.ss_ScanTupleSlot;
    ResetExprContext(ctx);
    ExecStoreAllNullTuple(slot);
    const int natts = slot->tts_tupleDescriptor->natts;
    if (agg->numCols) {
        const int pos = agg->grpColIdx[0] - 1;
        if (pos < 0 || pos >= natts || TupleDescAttr(slot->tts_tupleDescriptor, pos)->atttypid != INT4OID)
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore PX group slot mismatch")));
        slot->tts_values[pos] = Int32GetDatum(row.key);
        slot->tts_isnull[pos] = row.keyNull;
    }
    ctx->ecxt_outertuple = slot;
    ListCell* cell;
    foreach (cell, state->aggs) {
        const AggrefExprState* item = (AggrefExprState*)lfirst(cell);
        const Aggref* expr = ps->state->es_is_flt_frame ? item->aggref : (Aggref*)item->xprstate.expr;
        const int idx = item->aggno;
        if (idx < 0 || idx >= state->numaggs || !expr ||
            (expr->aggfnoid != COUNTOID && expr->aggfnoid != INT4SUMFUNCOID))
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore PX aggregate slot mismatch")));
        const bool count = expr->aggfnoid == COUNTOID;
        ctx->ecxt_aggvalues[idx] = Int64GetDatum(count ? row.count : row.sum);
        ctx->ecxt_aggnulls[idx] = !count && !row.hasSum;
    }
    return ExecProjectAggregates(state, true);
}


#ifdef OG_DSTORE_MULTIWRITE_V3
/* This target also links pre-built backend objects. Both new eligibility
 * fields fit before existing pointer members without moving any member. */
static_assert(sizeof(PlannedStmt) == 608 && offsetof(PlannedStmt, dstorePxEligible) == 23 &&
    offsetof(PlannedStmt, planTree) == 24, "incompatible V3 PlannedStmt layout");
static_assert(sizeof(Query) == 392 && offsetof(Query, dstorePxEligible) == 55 &&
    offsetof(Query, cteList) == 56, "incompatible V3 Query layout");

namespace {
/* The SQL planner has already selected the cheapest original path. Compare
 * against that exact plan. Only credit divisible scan CPU: no speedup is
 * assumed for shared reads, the QC output or the original upper operators.
 * A selective index cost cannot stand in for a complete range scan. */
bool Estimate(PlannedStmt* stmt, DstorePxChoice& choice)
{
    const config_generic* setup = find_option("dstore_px_setup_cost", false, ERROR);
    const double fixed = setup && setup->vartype == PGC_REAL ? *((const config_real*)setup)->variable : 0.0;
    if (!(fixed > 0) || !std::isfinite(fixed)) {
        choice.reason = "LOCAL (uncalibrated setup cost)";
        return false;
    }
    Plan* root = stmt->planTree;
    Plan* node = root;
    if (IsA(node, Limit))
        node = node->lefttree;
    if (node && IsA(node, Sort))
        node = node->lefttree;
    if (!node || !IsA(node, Agg) || !node->lefttree || !IsA(node->lefttree, SeqScan)) {
        choice.reason = "LOCAL (no comparable serial scan cost)";
        return false;
    }
    const Agg* agg = (Agg*)node;
    const SeqScan* scan = (SeqScan*)node->lefttree;
    const double divisible = scan->tableRows * u_sess->attr.attr_sql.cpu_tuple_cost;
    const double groups = agg->numCols ? (double)agg->numGroups : 1.0;
    const double local = root->total_cost;
    const double rows = scan->plan.plan_rows;
    if (!(local > 0) || !std::isfinite(local) || !(divisible > 0) || !std::isfinite(divisible) ||
        !(rows > 0) || !(groups > 0) || groups > rows || !std::isfinite(rows) ||
        !std::isfinite(scan->plan.total_cost) || !std::isfinite(scan->plan.startup_cost) ||
        local >= g_instance.cost_cxt.disable_cost || scan->plan.dop > 1) {
        choice.reason = "LOCAL (insufficient statistics)";
        return false;
    }
    /* Every key reaches one QC group table, even if the input ranges are
     * evenly split. An estimate can rule out AUTO, never prove the live
     * cardinality fits: keep the independent insert/merge bounds. */
    if (groups > DstorePxGroups::MAX_SOURCE_GROUPS) {
        choice.reason = "LOCAL (estimated groups exceed PX capacity)";
        return false;
    }

    /* Both nodes combine before transmission. Use the widest approved
     * partial row and two bitmaps. Scalar states incur a single DATA frame. */
    const double frames = std::ceil(groups / 1024.0);
    const double remoteBytes = groups * (agg->numCols ? 20.0 : 16.0) +
        2 * std::ceil(groups / 8.0) + (DstorePxWire::HEADER + 4) * frames;
    const double transfer = (g_instance.cost_cxt.send_kdata_cost + g_instance.cost_cxt.receive_kdata_cost) *
        remoteBytes / 1024.0;
    const double combine = groups * (u_sess->attr.attr_sql.cpu_tuple_cost + 2 * u_sess->attr.attr_sql.cpu_operator_cost);
    const double startup = fixed + u_sess->opt_cxt.smp_thread_cost * (choice.requested - 1);
    const double scanCpu = std::min(divisible, std::max(0.0, scan->plan.total_cost - scan->plan.startup_cost));
    const double estimate = local - scanCpu + scanCpu / (2 * choice.requested) + startup + transfer + combine;
    if (!(estimate > 0) || !std::isfinite(estimate)) {
        choice.reason = "LOCAL (invalid PX cost)";
        return false;
    }
    choice.localCost = local;
    choice.pxCost = estimate;
    choice.reason = estimate < local ? "PX (lower estimated cost)" : "LOCAL (cost)";
    return estimate < local;
}
} /* namespace */

DstorePxChoice DstorePxChoose(PlannedStmt* stmt)
{
    DstorePxChoice choice = {};
    choice.reason = "LOCAL (disabled)";
    const config_generic* mode = find_option("dstore_px_mode", false, ERROR);
    if (!mode || mode->vartype != PGC_ENUM)
        return choice;
    choice.mode = *((const config_enum*)mode)->variable;
    if (choice.mode != DSTORE_PX_AUTO && choice.mode != DSTORE_PX_FORCE && choice.mode != DSTORE_PX_SMP)
        return choice;
    choice.reason = "LOCAL (query checks)";
    if (!stmt || stmt->dstorePxEligible != 1 || !stmt->planTree)
        return choice;
    /* EXPLAIN and execution must apply the same per-call identity guard.
     * A cached plan can be used long after its original planning context. */
    choice.reason = "LOCAL (context)";
    if (PxCommSlot() < 0 || !superuser() || GetSessionUserId() != GetUserId())
        return choice;
    choice.reason = "LOCAL (transaction)";
    if (IsTransactionBlock() || GetCurrentTransactionNestLevel() != 1 ||
        u_sess->utils_cxt.XactIsoLevel != XACT_READ_COMMITTED)
        return choice;
    choice.reason = "LOCAL (invalid DOP)";
    const config_generic* dop = find_option("dstore_px_dop", false, ERROR);
    if (!dop || dop->vartype != PGC_INT)
        return choice;
    const int n = *((const config_int*)dop)->variable;
    if (n != 1 && n != 2 && n != 4 && n != 8)
        return choice;
    choice.requested = n;
    if (choice.mode == DSTORE_PX_SMP) {
        choice.reason = "SMP (local DStore lanes)";
        choice.dop = n;
    } else if (choice.mode == DSTORE_PX_FORCE) {
        choice.reason = "PX (forced cost choice)";
        choice.dop = n;
    } else if (Estimate(stmt, choice)) {
        choice.dop = n;
    }
    return choice;
}

/* EXPLAIN and execution must inspect the same initialized scan, including
 * the optional sort below a GroupAggregate. ScanInput checks the plan. */
Relation DstorePxScanRelation(AggState* agg)
{
    PlanState* scan = outerPlanState(agg);
    if (scan && IsA(scan, SortState))
        scan = outerPlanState(scan);
    if (!scan || !(IsA(scan, SeqScanState) || IsA(scan, IndexScanState) ||
        IsA(scan, IndexOnlyScanState) || IsA(scan, BitmapHeapScanState)))
        return nullptr;
    return ((ScanState*)scan)->ss_currentRelation;
}
#endif
#endif /* OG_DSTORE_MULTIWRITE_V3 */
