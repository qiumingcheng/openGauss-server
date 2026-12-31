/*
 * Offline test for the DStore PX F1 module. Compile with the server's C++
 * flags and -ffunction-sections -fdata-sections; link dstore_px_plan.cpp,
 * src/common/backend/nodes/list.cpp and this file with -Wl,--gc-sections.
 * No running server. Query tests use typed OG trees, not an SQL parser.
 */
#include "postgres.h"
#include "access/xact.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_proc.h"
#include <initializer_list>
#include "catalog/pg_type.h"
#include "executor/dstore_px_plan.h"
#include "libcomm/dstore_px_comm.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "utils/fmgroids.h"
#include "utils/guc_tables.h"
#include "../../integration/dstore/row_protocol.h"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>

/* Link the production chooser, supplying only the backend state that it reads.
 * The server context embeds unrelated DB cache/lock objects. No cache or
 * thread is started in this standalone executable. */
GlobalSysDBCache::GlobalSysDBCache() {}
GlobalDBStatManager::GlobalDBStatManager() {}
DllistWithLock::DllistWithLock() {}
DllistWithLock::~DllistWithLock() {}
knl_instance_context g_instance;
static knl_session_context session;
THR_LOCAL knl_session_context* u_sess = &session;
namespace {
struct ChoiceInputs {
    int mode = DSTORE_PX_AUTO;
    int dop = 1;
    double setup = 1;
    int slot = 0;
    bool privileged = true;
    Oid current = 10;
    Oid login = 10;
    bool block = false;
    int nesting = 1;
} env;
} // namespace

int PxCommSlot() { return env.slot; }
bool superuser() { return env.privileged; }
Oid GetSessionUserId() { return env.login; }
Oid GetUserId() { return env.current; }
bool IsTransactionBlock() { return env.block; }
int GetCurrentTransactionNestLevel() { return env.nesting; }

config_generic* find_option(const char* name, bool, int)
{
    static config_enum mode = {};
    static config_real setup = {};
    static config_int dop = {};
    if (!strcmp(name, "dstore_px_mode")) {
        mode.gen.vartype = PGC_ENUM;
        mode.variable = &env.mode;
        return &mode.gen;
    }
    if (!strcmp(name, "dstore_px_setup_cost")) {
        setup.gen.vartype = PGC_REAL;
        setup.variable = &env.setup;
        return &setup.gen;
    }
    if (!strcmp(name, "dstore_px_dop")) {
        dop.gen.vartype = PGC_INT;
        dop.variable = &env.dop;
        return &dop.gen;
    }
    abort();
}

namespace {
using Op = DstorePxOp;
using Row = DstorePxPartial;
using F1 = DstorePxPlan;
unsigned checks = 0;
void Verify(bool ok, const char* check, int line)
{
    ++checks;
    if (!ok) {
        fprintf(stderr, "failed at %d: %s\n", line, check);
        abort();
    }
}
#define CHECK(x) Verify((x), #x, __LINE__)

struct HeapRow {
    uint8_t storage[64] = {};
    uint8_t* bytes = storage + 1; /* deliberately unaligned */
    size_t len = 24;
    HeapRow(int32_t id, int32_t key, int32_t cents, bool paid, bool nullKey = false, bool nullAmount = false)
    {
        memcpy(bytes + 8, &OgDstore::ROW_MAGIC, 4);
        bytes[18] = 4;
        bytes[20] = nullKey || nullAmount;
        bytes[22] = 24;
        if (bytes[20])
            bytes[23] = 9 | (nullKey ? 0 : 2) | (nullAmount ? 0 : 4);
        Int(id);
        if (!nullKey)
            Int(key);
        if (!nullAmount)
            Int(cents);
        bytes[len++] = paid;
    }
    void Int(int32_t value)
    {
        memcpy(bytes + len, &value, 4);
        len += 4;
    }
};

F1 Orders()
{
    F1 p = {};
    p.dbNode = 16385;
    p.relNode = 16402;
    p.colCount = 4;
    p.cols[0] = {2, 0}; /* id */
    p.cols[1] = {2, 1}; /* region */
    p.cols[2] = {2, 1}; /* amount */
    p.cols[3] = {4, 0}; /* paid */
    p.countStar = 1;
    return p;
}

void Predicate(F1& p, std::initializer_list<DstorePxInstruction> ops)
{
    p.opCount = 0;
    for (auto op : ops)
        p.ops[p.opCount++] = op;
}

bool Test(const F1& p, const HeapRow& row)
{
    bool matched = false;
    Row out;
    CHECK(DstorePxAccumulate(p, row.bytes, row.len, &out, &matched));
    return matched;
}

template<unsigned N>
struct Table {
    Row rows[N];
    uint32_t slots[N * 2];
    DstorePxGroups groups;
    explicit Table(const F1& p)
    {
        CHECK(groups.Init(p, rows, slots, N));
    }
    void Add(const HeapRow& r)
    {
        CHECK(groups.Add(r.bytes, r.len));
    }
    Row Find(int key, bool nullKey = false)
    {
        for (unsigned i = 0; i < groups.Size(); ++i)
            if (rows[i].key == key && rows[i].keyNull == nullKey)
                return rows[i];
        CHECK(false);
        return {};
    }
    void Transfer(const F1& p, Table& qc)
    {
        if (!groups.Size())
            return;
        uint8_t bytes[65536];
        size_t written;
        CHECK(DstorePxPartialEncode(p, rows, groups.Size(), bytes, sizeof(bytes), &written));
        Row received[N];
        uint32_t n;
        CHECK(DstorePxPartialDecode(p, bytes, written, received, N, &n) && n == groups.Size());
        for (unsigned i = 0; i < n; ++i)
            CHECK(qc.groups.Merge(received[i]));
    }
};

void SeedCases()
{
    for (int q = 1; q <= 4; ++q) {
        F1 p = Orders();
        if (q == 2 || q == 4)
            p.groupAttr = 2;
        if (q == 2 || q == 3)
            p.sumAttr = 3;
        if (q <= 2)
            Predicate(p, {{Op::Column, 4}});
        else
            Predicate(p, {{Op::Column, 1}, {Op::Int, 0}, {Op::Lt, 0}});
        Table<4> a(p), b(p), qc(p);
        a.Add({1, 17, 120, true});
        b.Add({2, 42, 35, true});
        b.Add({3, 17, 80, true});
        a.Add({4, 42, 65, true});
        a.Add({5, 99, 0, true, false, true});
        b.Add({6, 17, 300, false});
        a.Add({7, 0, 25, true, true});
        b.Add({8, 0, -5, true, true});
        b.Add({9, 99, 0, true, false, true});
        a.Transfer(p, qc);
        b.Transfer(p, qc);
        if (q == 1)
            CHECK(qc.groups.Size() == 1 && qc.Find(0).count == 8);
        if (q == 2) {
            CHECK(qc.groups.Size() == 4);
            CHECK(qc.Find(17).count == 2 && qc.Find(17).sum == 200);
            CHECK(qc.Find(42).count == 2 && qc.Find(42).sum == 100);
            CHECK(qc.Find(99).count == 2 && !qc.Find(99).hasSum);
            CHECK(qc.Find(0, true).count == 2 && qc.Find(0, true).sum == 20);
            Sort sort = {};
            sort.plan.type = T_Sort;
            Oid op = INT4GTOID;
            bool first = true;
            sort.sortOperators = &op;
            sort.nullsFirst = &first;
            Agg agg = {};
            agg.aggstrategy = AGG_SORTED;
            agg.plan.lefttree = &sort.plan;
            CHECK(qc.groups.Finish(&agg));
            CHECK(qc.rows[0].keyNull && qc.rows[1].key == 99 && qc.rows[3].key == 17);
            CHECK(!qc.groups.Merge({}));
        }
        if (q == 3)
            CHECK(qc.groups.Size() == 1 && qc.Find(0).count == 0 && !qc.Find(0).hasSum);
        if (q == 4)
            CHECK(qc.groups.Size() == 0);
    }

    F1 p = Orders();
    p.countStar = 0;
    p.sumAttr = 3;
    Table<1> sum(p);
    CHECK(!sum.Find(0).hasSum);
    sum.Add({1, 0, INT32_MIN, true});
    sum.Add({2, 0, INT32_MAX, true});
    sum.Add({3, 0, 1, true});
    CHECK(sum.Find(0).hasSum && !sum.Find(0).sum);
    CHECK(DstorePxWithinBounds(p, UINT64_C(1) << 32));
    CHECK(!DstorePxWithinBounds(p, (UINT64_C(1) << 32) + 1));
    CHECK(DstorePxWithinBounds(Orders(), INT64_MAX));
    Row max = {INT64_MAX, INT64_MAX, 0, false, true};
    CHECK(!DstorePxMerge({1, 0, 0, false, false}, &max) && max.count == INT64_MAX);
    CHECK(!DstorePxMerge({0, 1, 0, false, true}, &max) && max.sum == INT64_MAX);
    p = Orders();
    p.groupAttr = 2;
    Table<1> limited(p);
    limited.Add({1, 0, 1, true});
    HeapRow nullKey(2, 0, 1, true, true);
    CHECK(!limited.groups.Add(nullKey.bytes, nullKey.len) && limited.groups.Size() == 1);
}

void RandomGroups()
{
    F1 p = Orders();
    p.groupAttr = 2;
    p.sumAttr = 3;
    Predicate(p, {{Op::Column, 4}});
    Table<64> a(p), b(p), qc(p);
    Row expected[34] = {};
    uint32_t seed = 312137;
    for (int i = 0; i < 16000; ++i) {
        seed = seed * 1664525u + 1013904223u;
        const int key = seed % 34;
        const bool nullKey = key == 33, nullAmount = (seed & 32u) == 0, paid = seed & 64u;
        const int32_t cents = static_cast<int32_t>(seed);
        ((seed & 256u) ? a : b).Add({i, key - 16, cents, paid, nullKey, nullAmount});
        if (paid) {
            expected[key].count++;
            if (!nullAmount) {
                expected[key].sum += cents;
                expected[key].hasSum = true;
            }
        }
    }
    a.Transfer(p, qc);
    b.Transfer(p, qc);
    CHECK(qc.groups.Size() == 34);
    for (int i = 0; i < 34; ++i) {
        Row actual = qc.Find(i == 33 ? 0 : i - 16, i == 33);
        CHECK(actual.count == expected[i].count && actual.sum == expected[i].sum &&
            actual.hasSum == expected[i].hasSum);
    }
}

void Predicates()
{
    F1 p = Orders();
    for (Op op : {Op::Eq, Op::Ne, Op::Lt, Op::Le, Op::Gt, Op::Ge}) {
        Predicate(p, {{Op::Column, 2}, {Op::Int, 17}, {op, 0}});
        for (int key : {INT32_MIN, 17, INT32_MAX}) {
            bool expected = (op == Op::Eq ? key == 17 : op == Op::Ne ? key != 17 :
                op == Op::Lt ? key < 17 : op == Op::Le ? key <= 17 : op == Op::Gt ? key > 17 : key >= 17);
            CHECK(Test(p, {1, key, 0, true}) == expected);
        }
        CHECK(!Test(p, {1, 0, 0, true, true}));
    }
    Predicate(p, {{Op::Column, 2}, {Op::IsNull, 0}, {Op::Column, 4}, {Op::Bool, 1}, {Op::BoolEq, 0},
        {Op::Column, 1}, {Op::Int, 1}, {Op::Eq, 0}, {Op::Not, 0}, {Op::And, 0}, {Op::Or, 0}});
    CHECK(Test(p, {1, 0, 0, false, true}));
    CHECK(!Test(p, {1, 0, 0, true}));
    CHECK(Test(p, {2, 0, 0, true}));
    Predicate(p, {{Op::Column, 3}, {Op::IsNotNull, 0}});
    CHECK(!Test(p, {1, 0, 0, true, false, true}));
    CHECK(Test(p, {1, 0, 0, true}));
    /* Exhaustive three-valued truth table, including NOT UNKNOWN. */
    for (int a = -1; a <= 1; ++a) {
        for (int b = -1; b <= 1; ++b) {
            auto val = [](int v) { return DstorePxInstruction{v < 0 ? Op::NullBool : Op::Bool, v < 0 ? 0 : v}; };
            for (Op op : {Op::And, Op::Or}) {
                Predicate(p, {val(a), val(b), {op, 0}});
                CHECK(Test(p, {1, 2, 3, true}) == (op == Op::And ? a == 1 && b == 1 : a == 1 || b == 1));
                p.ops[p.opCount++] = {Op::Not, 0};
                CHECK(Test(p, {1, 2, 3, true}) == (op == Op::And ? a == 0 || b == 0 : a == 0 && b == 0));
            }
        }
    }
}

void BrokenInput()
{
    F1 p = Orders();
    HeapRow r(1, 2, 3, true);
    Row out;
    bool matched;
    auto accept = [&]() { return DstorePxAccumulate(p, r.bytes, r.len, &out, &matched); };
    CHECK(accept() && matched);
    for (size_t n = 0; n < r.len; ++n)
        CHECK(!DstorePxAccumulate(p, r.bytes, n, &out, &matched));
    for (int off : {8, 18, 22, 36}) {
        r.bytes[off] ^= 0xfe;
        CHECK(!accept());
        r.bytes[off] ^= 0xfe;
    }
    r.bytes[20] = 1;
    CHECK(!accept());
    r.bytes[20] = 4;
    CHECK(!accept());
    /* rac_t1 with an unreferenced short varchar following two int4s. */
    p.colCount = 3;
    p.cols[2] = {7, 1};
    r.bytes[18] = 3;
    r.bytes[20] = 2;
    r.bytes[32] = 11;
    CHECK(accept());
    r.bytes[32] = 1;
    CHECK(!accept());
    r.bytes[32] = 13;
    CHECK(!accept());
}

void BatchCapacity()
{
    F1 p = Orders();
    CHECK(DstorePxRowsPerBatch(p, 12, 1024) == 1);
    CHECK(!DstorePxRowsPerBatch(p, 11, 1024));
    CHECK(!DstorePxRowsPerBatch(p, 12, 0));
    p.groupAttr = 2;
    Row rows[1025] = {};
    uint8_t payload[65536];
    for (unsigned i = 0; i < 1025; ++i)
        rows[i] = {1, 0, (int32_t)i, false, false};
    for (uint32_t frame = 4096; frame <= sizeof(payload); frame *= 2) {
        for (unsigned columns : {1, 2, 3}) {
            p.countStar = columns & 1;
            p.sumAttr = (columns & 2) ? 3 : 0;
            for (auto& row : rows)
                row.count = p.countStar;
            const size_t cap = frame - 24;
            const uint32_t n = DstorePxRowsPerBatch(p, cap, 1024);
            size_t bytes = 0;
            CHECK(n && n <= 1024 && DstorePxPartialEncode(p, rows, n, payload, cap, &bytes));
            CHECK(bytes <= cap && DstorePxRowsPerBatch(p, bytes, 1024) == n);
            CHECK(DstorePxRowsPerBatch(p, bytes - 1, 1024) == n - 1);
            CHECK(n == 1024 || !DstorePxPartialEncode(p, rows, n + 1, payload, cap, &bytes));
        }
    }
}

void AggregateBounds()
{
    F1 p = Orders();
    CHECK(DstorePxCheckCounts(p, 0, 0, 1));
    CHECK(!DstorePxCheckCounts(p, 0, 0, 0));
    CHECK(!DstorePxCheckCounts(p, 4, 3, 1));
    CHECK(!DstorePxCheckCounts(p, 4, 5, 1));
    CHECK(DstorePxCheckCounts(p, 4, 4, 1));
    p.groupAttr = 2;
    CHECK(!DstorePxCheckCounts(p, 4, 4, 0));
    CHECK(!DstorePxCheckCounts(p, 4, 4, 5));
    CHECK(DstorePxCheckCounts(p, 4, 4, 1));
    p.opCount = 1;
    CHECK(DstorePxCheckCounts(p, 4, 0, 0));
    CHECK(DstorePxCheckCounts(p, 4, 2, 2));
    p.countStar = 0;
    p.sumAttr = 3;
    CHECK(DstorePxCheckCounts(p, 4, 0, 0));
    CHECK(!DstorePxCheckCounts(p, 4, 0, 5));
    p.opCount = 0;
    CHECK(!DstorePxCheckCounts(p, 4, 0, 0));
    CHECK(DstorePxCheckCounts(p, 4, 0, 2));
    p = Orders();
    p.groupAttr = 2;
    p.sumAttr = 3;
    // Exact Q2 payload of the V1 groups frame, after its 24-byte header.
    // A negative sum and an absent sum must survive distinct validity maps.
    const uint8_t golden[] = {
        0, 0, 0, 2, 1, 0, 0, 0, 42, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 1,
        1, 255, 255, 255, 255, 255, 255, 255, 251, 0, 0, 0, 0, 0, 0, 0, 0
    };
    const Row rows[] = {{3, -5, 42, false, true}, {1, 0, 0, true, false}};
    SeqScan scan = {};
    scan.plan.type = T_SeqScan;
    Agg sorted = {};
    sorted.aggstrategy = AGG_SORTED;
    sorted.plan.lefttree = &scan.plan;
    for (int n = 0; n <= 2; ++n) {
        Table<4> qc(p);
        for (int i = 0; i < n; ++i)
            CHECK(qc.groups.Merge(rows[i]));
        CHECK(qc.groups.Finish(&sorted) == (n <= 1));
    }
    uint8_t bytes[sizeof(golden)];
    size_t len = 0;
    CHECK(DstorePxPartialEncode(p, rows, 2, bytes, sizeof(bytes), &len));
    CHECK(len == sizeof(golden) && !memcmp(bytes, golden, len));
    Row decoded[2] = {};
    uint32_t count = 0;
    CHECK(DstorePxPartialDecode(p, golden, sizeof(golden), decoded, 2, &count) && count == 2);
    CHECK(decoded[0].key == 42 && !decoded[0].keyNull && decoded[0].count == 3 &&
        decoded[0].hasSum && decoded[0].sum == -5);
    CHECK(decoded[1].keyNull && decoded[1].count == 1 && !decoded[1].hasSum);
    bytes[29] = 0;  // first sum hidden by the validity bitmap
    CHECK(!DstorePxPartialDecode(p, bytes, len, decoded, 2, &count));

    // At 2^32 rows of INT32_MIN, -2^63 is still representable. A failed
    // merge must not publish the new count or alter the previous partial.
    constexpr int64_t half = INT64_C(1) << 31;
    Row lower = {half, half * INT32_MIN, 42, false, true};
    Row dst = lower;
    CHECK(DstorePxMerge(lower, &dst) && dst.count == 2 * half && dst.sum == INT64_MIN);
    CHECK(DstorePxPartialEncode(p, &dst, 1, bytes, sizeof(bytes), &len));
    CHECK(DstorePxPartialDecode(p, bytes, len, decoded, 2, &count) && count == 1 &&
        decoded[0].sum == INT64_MIN && decoded[0].count == 2 * half);
    CHECK(!DstorePxMerge({1, -1, 42, false, true}, &dst));
    CHECK(dst.count == 2 * half && dst.sum == INT64_MIN);
    --dst.count;
    CHECK(!DstorePxPartialEncode(p, &dst, 1, bytes, sizeof(bytes), &len));
    dst = {1, INT64_C(1) + INT32_MAX, 42, false, true};
    CHECK(!DstorePxPartialEncode(p, &dst, 1, bytes, sizeof(bytes), &len));
}

void Wire()
{
    F1 p = Orders(), copy = {};
    const uint8_t expected[] = {0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 3};
    uint8_t b[65536];
    size_t n;
    Row scalar = {3, 0, 0, false, false};
    CHECK(DstorePxPartialEncode(p, &scalar, 1, b, sizeof(b), &n));
    CHECK(n == sizeof(expected) && !memcmp(b, expected, n));
    p.groupAttr = 2;
    p.sumAttr = 3;
    Row rows[1024] = {}, received[1024];
    for (int i = 0; i < 1024; ++i)
        rows[i] = {1, -i, i, false, true};
    CHECK(DstorePxPartialEncode(p, rows, 1024, b, sizeof(b), &n) && n == 20740);
    uint32_t got;
    CHECK(DstorePxPartialDecode(p, b, n, received, 1024, &got) && got == 1024 && received[1023].sum == -1023);
    CHECK(!DstorePxPartialDecode(p, b, n, received, 1023, &got));
    CHECK(!DstorePxPartialDecode(p, b, n - 1, received, 1024, &got));
    CHECK(DstorePxPartialEncode(p, rows, 3, b, sizeof(b), &n));
    b[4] |= 0x80;
    CHECK(!DstorePxPartialDecode(p, b, n, received, 3, &got));
    b[4] = 5; /* declares NULL for nonzero key */
    CHECK(!DstorePxPartialDecode(p, b, n, received, 3, &got));

    Predicate(p, {{Op::Column, 4}, {Op::Column, 2}, {Op::ParamInt, 1}, {Op::Eq, 0}, {Op::And, 0}});
    p.paramCount = 1;
    p.params[0] = {1, 1, 0, -17};
    CHECK(DstorePxPlanEncode(p, b, sizeof(b), &n));
    CHECK(DstorePxPlanDecode(b, n, &copy) && Test(copy, {1, -17, 8, true}));
    for (size_t i = 0; i < n; ++i)
        CHECK(!DstorePxPlanDecode(b, i, &copy) && copy.params[0].value == -17);
    CHECK(!DstorePxPlanDecode(b, n + 1, &copy));
    for (int pos : {0, 3, 12, 13, 14, 15, 16, 17, 18, 19, 26, 27, 36, 41, 46, 53, 54, 58}) {
        b[pos] ^= 0xff;
        CHECK(!DstorePxPlanDecode(b, n, &copy));
        b[pos] ^= 0xff;
    }
    p.params[0] = {1, 1, 1, 0};
    CHECK(DstorePxPlanEncode(p, b, sizeof(b), &n) && DstorePxPlanDecode(b, n, &copy));
    CHECK(!Test(copy, {1, 17, 8, true}));
    p.params[0].kind = 2;
    CHECK(!DstorePxPlanEncode(p, b, sizeof(b), &n));
    p.params[0] = {1, 1, 0, 17};
    p.paramCount = 0;
    CHECK(!DstorePxPlanEncode(p, b, sizeof(b), &n));
    Predicate(p, {{Op::And, 0}});
    CHECK(!DstorePxPlanEncode(p, b, sizeof(b), &n));
    Predicate(p, {{Op::Column, 4}, {Op::Int, 0}, {Op::Eq, 0}});
    CHECK(!DstorePxPlanEncode(p, b, sizeof(b), &n));
}

struct PtrList {
    ListCell cells[2] = {};
    List list = {};
    explicit PtrList(void* first, void* second = nullptr)
    {
        list.type = T_List;
        list.length = second ? 2 : 1;
        list.head = &cells[0];
        list.tail = &cells[list.length - 1];
        cells[0].data.ptr_value = first;
        cells[0].next = second ? &cells[1] : nullptr;
        cells[1].data.ptr_value = second;
    }
};

void UnknownPredicates(Query& query)
{
    Node* saved = query.jointree->quals;
    BooleanTest test = {};
    test.xpr.type = T_BooleanTest;
    query.jointree->quals = (Node*)&test;
    auto admitted = [&]() { return DstorePxCheckQuery(&query) == DstorePxResult::OK; };
    Const value = {};
    value.xpr.type = T_Const;
    value.consttype = BOOLOID;
    value.constbyval = true;
    value.constlen = 1;
    test.arg = (Expr*)&value;
    F1 p = Orders();
    for (auto kind : {IS_UNKNOWN, IS_NOT_UNKNOWN}) {
        test.booltesttype = kind;
        const bool unknown = kind == IS_UNKNOWN;
        const Op op = unknown ? Op::IsNull : Op::IsNotNull;
        for (int v : {-1, 0, 1}) {
            value.constisnull = v < 0;
            value.constvalue = BoolGetDatum(v == 1);
            CHECK(admitted());
            Predicate(p, {{v < 0 ? Op::NullBool : Op::Bool, v == 1}, {op, 0}});
            CHECK(Test(p, {1, 17, 0, true}) == ((v < 0) == unknown));
        }
        Predicate(p, {{Op::Column, 2}, {Op::Int, 17}, {Op::Eq, 0}, {op, 0}});
        CHECK(Test(p, {1, 17, 0, true}) == !unknown);
        CHECK(Test(p, {1, 42, 0, true}) == !unknown);
        CHECK(Test(p, {1, 0, 0, true, true}) == unknown);
    }
    for (auto kind : {IS_TRUE, IS_NOT_TRUE, IS_FALSE, IS_NOT_FALSE}) {
        test.booltesttype = kind;
        CHECK(!admitted());
    }
    test.booltesttype = IS_UNKNOWN;
    value.consttype = INT4OID;
    value.constlen = 4;
    CHECK(!admitted());
    query.jointree->quals = saved;
}

/* The original query is checked before folding. A folded-away branch
 * must satisfy the same input signature as a physical F1 operation. */
void PredicateTypes(Query& query)
{
    Node* saved = query.jointree->quals;
    auto check = [&](Node* root, bool ok) {
        query.jointree->quals = root;
        CHECK(DstorePxCheckQuery(&query) == (ok ? DstorePxResult::OK : DstorePxResult::EXPR));
    };
    Const value = {};
    value.xpr.type = T_Const;
    value.consttype = INT4OID;
    value.constbyval = true;
    value.constlen = 4;
    Var var = {};
    var.xpr.type = T_Var;
    var.varno = 1;
    var.varattno = 1;
    var.vartype = INT4OID;
    Param param = {};
    param.xpr.type = T_Param;
    param.paramkind = PARAM_EXTERN;
    param.paramid = 1;
    param.paramtype = INT4OID;
    for (Node* leaf : {(Node*)&value, (Node*)&var, (Node*)&param}) {
        check(leaf, false);
        NullTest test = {};
        test.xpr.type = T_NullTest;
        test.nulltesttype = IS_NOT_NULL;
        test.arg = (Expr*)leaf;
        check((Node*)&test, true);
    }
    OpExpr cmp = {};
    cmp.xpr.type = T_OpExpr;
    cmp.opno = INT4EQOID;
    cmp.opfuncid = F_INT4EQ;
    cmp.opresulttype = BOOLOID;
    PtrList args(&var, &param);
    cmp.args = &args.list;
    BoolExpr nested = {};
    nested.xpr.type = T_BoolExpr;
    nested.boolop = NOT_EXPR;
    PtrList child(&cmp);
    nested.args = &child.list;
    for (Node* root : {(Node*)&cmp, (Node*)&nested}) {
        check(root, true);
        param.paramtype = BOOLOID;
        check(root, false);
        param.paramtype = INT4OID;
        var.vartype = BOOLOID;
        check(root, false);
        var.vartype = INT4OID;
        args.cells[1].data.ptr_value = &value;
        check(root, true);
        value.consttype = BOOLOID;
        value.constlen = 1;
        check(root, false);
        value.consttype = INT4OID;
        value.constlen = 4;
        args.cells[1].data.ptr_value = &param;
        cmp.opfuncid = F_INT4NE;
        check(root, false);
        cmp.opfuncid = F_INT4EQ;
    }
    // A boolean sub-tree is legal for booleq, never for int4eq.
    OpExpr outer = cmp;
    PtrList pair(&cmp, &cmp);
    outer.args = &pair.list;
    check((Node*)&outer, false);
    outer.opno = BooleanEqualOperator;
    outer.opfuncid = F_BOOLEQ;
    check((Node*)&outer, true);
    pair.cells[0].data.ptr_value = &var;
    check((Node*)&outer, false);
    query.jointree->quals = saved;
}

/* Re-evaluate the very same statement after each session-state change.
 * The SELECT permission mask is checked separately on the query tree. */
void ChoiceBoundaries()
{
    SeqScan scan = {};
    scan.plan.type = T_SeqScan;
    scan.plan.dop = 1;
    scan.tableRows = scan.plan.plan_rows = scan.plan.total_cost = 128;
    Agg agg = {};
    agg.plan.type = T_Agg;
    agg.plan.total_cost = 256;
    agg.plan.lefttree = &scan.plan;
    PlannedStmt stmt = {};
    stmt.type = T_PlannedStmt;
    stmt.dstorePxEligible = 1;
    stmt.planTree = &agg.plan;
    session.utils_cxt.XactIsoLevel = XACT_READ_COMMITTED;
    session.attr.attr_sql.cpu_tuple_cost = 1;
    session.attr.attr_sql.cpu_operator_cost = 0;
    session.opt_cxt.smp_thread_cost = 2;
    g_instance.cost_cxt.disable_cost = 1e10;
    g_instance.cost_cxt.send_kdata_cost = g_instance.cost_cxt.receive_kdata_cost = 0;
    auto choose = [&](int dop, const char* reason) {
        const DstorePxChoice choice = DstorePxChoose(&stmt);
        CHECK(choice.mode == env.mode && choice.dop == dop && !strcmp(choice.reason, reason));
        return choice;
    };

    // 128 divisible units, one merge unit and no transfer charge. Ties
    // retain the local plan. Thread startup changes the threshold per DOP.
    for (int n : {1, 2, 4, 8}) {
        env.dop = n;
        env.setup = 128 - 64 / n - 1 - 2 * (n - 1);
        CHECK(choose(0, "LOCAL (cost)").pxCost == 256);
        env.setup -= 0.25;
        CHECK(choose(n, "PX (lower estimated cost)").pxCost == 255.75);
        env.setup += 0.5;
        CHECK(choose(0, "LOCAL (cost)").pxCost == 256.25);
    }
    env.dop = 1;
    for (double fixed : {0.0, -1.0, std::numeric_limits<double>::quiet_NaN(),
                         std::numeric_limits<double>::infinity()}) {
        env.setup = fixed;
        CHECK(!choose(0, "LOCAL (uncalibrated setup cost)").pxCost);
    }
    env.setup = 1;
    scan.plan.total_cost = std::numeric_limits<double>::infinity();
    choose(0, "LOCAL (insufficient statistics)");
    scan.plan.total_cost = 128;
    scan.plan.startup_cost = -std::numeric_limits<double>::infinity();
    choose(0, "LOCAL (insufficient statistics)");
    scan.plan.startup_cost = 0;
    scan.plan.plan_rows = 0;
    choose(0, "LOCAL (insufficient statistics)");
    scan.plan.plan_rows = 128;
    g_instance.cost_cxt.disable_cost = agg.plan.total_cost;
    choose(0, "LOCAL (insufficient statistics)");
    g_instance.cost_cxt.disable_cost = 1e10;
    // Only the variable part of a scan may be divided between the nodes.
    scan.plan.startup_cost = 124;
    CHECK(choose(0, "LOCAL (cost)").pxCost == agg.plan.total_cost);
    scan.plan.startup_cost = 0;
    g_instance.cost_cxt.send_kdata_cost = 2048;
    choose(0, "LOCAL (cost)");
    g_instance.cost_cxt.send_kdata_cost = 0;
    scan.plan.type = T_IndexScan;
    choose(0, "LOCAL (no comparable serial scan cost)");
    scan.plan.type = T_SeqScan;
    scan.plan.dop = 2;
    choose(0, "LOCAL (insufficient statistics)");
    scan.plan.dop = 1;
    agg.numCols = 1;
    const long cap = DstorePxGroups::MAX_SOURCE_GROUPS;
    scan.tableRows = scan.plan.plan_rows = scan.plan.total_cost = 4 * cap;
    agg.plan.total_cost = 5 * cap;
    for (long n : {cap - 1, cap, cap + 1}) {
        agg.numGroups = n;
        if (n <= cap)
            CHECK(choose(1, "PX (lower estimated cost)").pxCost == 3 * cap + n + 1);
        else
            CHECK(!choose(0, "LOCAL (estimated groups exceed PX capacity)").pxCost);
    }
    env.mode = DSTORE_PX_FORCE;
    choose(1, "PX (forced cost choice)");
    env.mode = DSTORE_PX_SMP;
    choose(1, "SMP (local DStore lanes)");
    env.mode = DSTORE_PX_AUTO;
    agg.numGroups = 0;
    choose(0, "LOCAL (insufficient statistics)");
    agg.numGroups = 4 * cap + 1;
    choose(0, "LOCAL (insufficient statistics)");
    agg.numGroups = 1;
    env.mode = DSTORE_PX_OFF;
    choose(0, "LOCAL (disabled)");
    for (auto mode : {DSTORE_PX_AUTO, DSTORE_PX_FORCE, DSTORE_PX_SMP}) {
        env.mode = mode;
        for (int n : {0, 3, 5, 7, 9}) {
            env.dop = n;
            CHECK(!choose(0, "LOCAL (invalid DOP)").requested);
        }
        env.dop = 4;
        stmt.dstorePxEligible = 0;
        choose(0, "LOCAL (query checks)");
        stmt.dstorePxEligible = 1;
        env.slot = -1;
        choose(0, "LOCAL (context)");
        env.slot = 1;
        env.privileged = false;
        choose(0, "LOCAL (context)");
        env.privileged = true;
        env.current = 11;
        choose(0, "LOCAL (context)");
        env.current = env.login;
        env.block = true;
        choose(0, "LOCAL (transaction)");
        env.block = false;
        env.nesting = 2;
        choose(0, "LOCAL (transaction)");
        env.nesting = 1;
        session.utils_cxt.XactIsoLevel = XACT_REPEATABLE_READ;
        choose(0, "LOCAL (transaction)");
        session.utils_cxt.XactIsoLevel = XACT_READ_COMMITTED;
        choose(4, mode == DSTORE_PX_AUTO ? "PX (lower estimated cost)" :
            mode == DSTORE_PX_FORCE ? "PX (forced cost choice)" : "SMP (local DStore lanes)");
    }
}

void QueryGuard()
{
    RangeTblEntry rte = {};
    rte.type = T_RangeTblEntry;
    rte.rtekind = RTE_RELATION;
    rte.relid = 16390;
    rte.relkind = RELKIND_RELATION;
    rte.requiredPerms = ACL_SELECT;
    RangeTblRef ref = {};
    ref.type = T_RangeTblRef;
    ref.rtindex = 1;
    PtrList from(&ref), table(&rte);
    FromExpr join = {};
    join.type = T_FromExpr;
    join.fromlist = &from.list;
    Aggref count = {};
    count.xpr.type = T_Aggref;
    count.aggfnoid = COUNTOID;
    count.aggtype = count.aggtrantype = INT8OID;
    count.agghas_collectfn = count.aggstar = true;
    count.aggkind = AGGKIND_NORMAL;
    TargetEntry target = {};
    target.xpr.type = T_TargetEntry;
    target.expr = (Expr*)&count;
    target.resno = 1;
    PtrList targets(&target);
    Query query = {};
    query.type = T_Query;
    query.commandType = CMD_SELECT;
    query.jointree = &join;
    query.hasAggs = true;
    query.targetList = &targets.list;
    query.rtable = &table.list;
    auto admitted = [&]() { return DstorePxCheckQuery(&query) == DstorePxResult::OK; };
    CHECK(admitted());
    for (unsigned mask : {0u, (unsigned)ACL_UPDATE, (unsigned)(ACL_SELECT | ACL_INSERT)}) {
        rte.requiredPerms = mask;
        CHECK(DstorePxCheckQuery(&query) == DstorePxResult::SOURCE);
    }
    rte.requiredPerms = ACL_SELECT;
    rte.checkAsUser = 11;
    CHECK(DstorePxCheckQuery(&query) == DstorePxResult::SOURCE);
    rte.checkAsUser = InvalidOid;
    rte.securityQuals = &targets.list;
    CHECK(DstorePxCheckQuery(&query) == DstorePxResult::SOURCE);
    rte.securityQuals = nullptr;
    CHECK(admitted());
    UnknownPredicates(query);
    PredicateTypes(query);
    query.hasForUpdate = true;
    CHECK(!admitted());
    query.hasForUpdate = false;
    query.hasRowSecurity = true;
    CHECK(!admitted());
    query.hasRowSecurity = false;
    query.cteList = &table.list;
    CHECK(!admitted());
    query.cteList = nullptr;
    FuncExpr fn = {};
    fn.xpr.type = T_FuncExpr;
    fn.funcid = F_DRANDOM;
    fn.funcresulttype = FLOAT8OID;
    join.quals = (Node*)&fn;
    CHECK(!admitted());
    join.quals = nullptr;
    count.aggfilter = (Expr*)&fn;
    CHECK(!admitted());
    count.aggfilter = nullptr;
    TargetEntry extra = target;
    extra.resno = 2;
    extra.expr = (Expr*)&fn;
    PtrList projection(&target, &extra);
    query.targetList = &projection.list;
    CHECK(admitted());
    fn.funcid = F_PG_BACKEND_PID;
    fn.funcresulttype = INT8OID;
    CHECK(admitted());
    fn.funcid++;
    CHECK(!admitted());
    fn.funcid = F_DRANDOM;
    fn.funcresulttype = FLOAT8OID;
    fn.funcretset = true;
    CHECK(!admitted());
    fn.funcretset = false;
    rte.security_barrier = true;
    CHECK(!admitted());
    rte.security_barrier = false;
    count.aggfnoid = ANYCOUNTOID;
    CHECK(!admitted());

    // HAVING may contain the only aggregate. Keep the original guard on
    // aggregate type, comparison and NULL whenever the target lacks one.
    target.expr = (Expr*)&fn;
    query.targetList = &targets.list;
    Const limit = {};
    limit.xpr.type = T_Const;
    limit.consttype = INT4OID;
    limit.constlen = 4;
    limit.constbyval = true;
    limit.constvalue = Int32GetDatum(2);
    PtrList args(&count, &limit);
    OpExpr gt = {};
    gt.xpr.type = T_OpExpr;
    gt.opno = INT84GTOID;
    gt.opfuncid = F_INT84GT;
    gt.opresulttype = BOOLOID;
    gt.args = &args.list;
    query.havingQual = (Node*)&gt;
    CHECK(!admitted());
    count.aggfnoid = COUNTOID;
    CHECK(admitted());
    limit.constisnull = true;
    CHECK(!admitted());
    limit.constisnull = false;
    gt.opfuncid = InvalidOid;
    CHECK(!admitted());
    query.havingQual = nullptr;
    CHECK(!admitted());
}
}

void DynamicGroups()
{
    F1 p = Orders();
    p.groupAttr = 2;
    p.sumAttr = 3;

    // Invalid InitDynamic configurations fail closed.
    {
        Row rows[4];
        uint32_t slots[8];
        DstorePxGroups g;
        CHECK(!g.InitDynamic(p, rows, slots, 3, 8, nullptr, nullptr));
        CHECK(!g.InitDynamic(p, rows, slots, 4, 6, nullptr, nullptr));
        CHECK(!g.InitDynamic(p, rows, slots, 8, 4, nullptr, nullptr));
        CHECK(!g.InitDynamic(p, rows, slots, 4, 8, nullptr, nullptr));
        // Scalar ignores growth and initializes 1 row cleanly.
        F1 scalar = Orders();
        auto neverGrow = [](void*, uint32_t, uint32_t, uint32_t, Row**, uint32_t**) -> bool {
            CHECK(false);
            return false;
        };
        CHECK(g.InitDynamic(scalar, rows, slots, 1, 1, neverGrow, nullptr));
        CHECK(g.Size() == 1 && g.Capacity() == 1 && g.Rows() == rows);
    }

    // Grow dynamically from 4 -> 8 -> ... -> MAX_SOURCE_GROUPS (65536),
    // preserving key 0 vs NULL key collision and per-source SourceSeen bits,
    // and rejecting MAX_SOURCE_GROUPS + 1 without corrupting existing state.
    struct DynBuf {
        Row* rows;
        uint32_t* slots;
        uint32_t cap;
        uint32_t grows;
        uint32_t failAtCap;
    };
    auto growFn = [](void* ctx, uint32_t oldCap, uint32_t newCap, uint32_t size,
        Row** rowsInOut, uint32_t** slotsInOut) -> bool {
        auto* b = static_cast<DynBuf*>(ctx);
        CHECK(b && newCap == oldCap * 2 && *rowsInOut == b->rows && *slotsInOut == b->slots);
        if (b->failAtCap && newCap >= b->failAtCap)
            return false;
        Row* nr = static_cast<Row*>(malloc(sizeof(Row) * newCap));
        uint32_t* ns = static_cast<uint32_t*>(malloc(sizeof(uint32_t) * newCap * 2));
        CHECK(nr && ns);
        if (size > 0)
            memcpy(nr, b->rows, sizeof(Row) * size);
        free(b->rows);
        free(b->slots);
        b->rows = nr;
        b->slots = ns;
        b->cap = newCap;
        b->grows++;
        *rowsInOut = nr;
        *slotsInOut = ns;
        return true;
    };

    // Full 4 -> 65536 dynamic growth + NULL group + SourceSeen + exact overflow rejection.
    {
        constexpr uint32_t MAX_G = DstorePxGroups::MAX_SOURCE_GROUPS;
        DynBuf buf = {
            static_cast<Row*>(malloc(sizeof(Row) * 4)),
            static_cast<uint32_t*>(malloc(sizeof(uint32_t) * 8)),
            4, 0, 0
        };
        CHECK(buf.rows && buf.slots);
        DstorePxGroups g;
        CHECK(g.InitDynamic(p, buf.rows, buf.slots, 4, MAX_G, growFn, &buf));
        DstorePxGroups::SourceSeen seenA = {};
        DstorePxGroups::SourceSeen seenB = {};

        // Insert NULL key (index 0) and key 0 (index 1) first so they survive all 14 rehashes.
        const Row nullRow = {1, 100, 0, true, true};
        const Row zeroRow = {1, 200, 0, false, true};
        CHECK(g.Merge(nullRow, &seenA));
        CHECK(g.Merge(zeroRow, &seenA));
        CHECK(!g.Merge(nullRow, &seenA));
        CHECK(!g.Merge(zeroRow, &seenA));

        // Insert remaining 65,534 distinct positive keys (1 .. 65534) via source A.
        for (uint32_t i = 1; i <= MAX_G - 2; ++i) {
            const Row r = {1, static_cast<int64_t>(i) * 3, static_cast<int32_t>(i), false, true};
            CHECK(g.Merge(r, &seenA));
        }
        CHECK(g.Size() == MAX_G && g.Capacity() == MAX_G && buf.cap == MAX_G && buf.grows == 14);
        CHECK(g.Rows() == buf.rows);

        // Verify NULL key and key 0 stayed at stable indices 0 and 1 across all 14 rehashes,
        // and duplicate detection via seenA still catches them after rehashing.
        CHECK(buf.rows[0].keyNull && buf.rows[0].key == 0 && buf.rows[0].count == 1 && buf.rows[0].sum == 100);
        CHECK(!buf.rows[1].keyNull && buf.rows[1].key == 0 && buf.rows[1].count == 1 && buf.rows[1].sum == 200);
        CHECK(!g.Merge(nullRow, &seenA));
        CHECK(!g.Merge(zeroRow, &seenA));

        // Source B merges into existing NULL, zero, and last key after all rehashes.
        CHECK(g.Merge({2, 50, 0, true, true}, &seenB));
        CHECK(g.Merge({3, -25, 0, false, true}, &seenB));
        CHECK(g.Merge({4, 10, static_cast<int32_t>(MAX_G - 2), false, true}, &seenB));
        CHECK(buf.rows[0].count == 3 && buf.rows[0].sum == 150);
        CHECK(buf.rows[1].count == 4 && buf.rows[1].sum == 175);
        CHECK(buf.rows[MAX_G - 1].count == 5 &&
            buf.rows[MAX_G - 1].sum == static_cast<int64_t>(MAX_G - 2) * 3 + 10);

        // Exact overflow rejection at MAX_SOURCE_GROUPS + 1 (65537th distinct group).
        const Row overflowRow = {1, 999, -42, false, true};
        CHECK(!g.Merge(overflowRow));
        CHECK(!g.Merge(overflowRow, &seenB));
        CHECK(g.Size() == MAX_G && g.Capacity() == MAX_G && buf.grows == 14);
        // Existing keys can still merge after a rejected overflow attempt.
        CHECK(g.Merge({1, 5, 0, true, true}));
        CHECK(buf.rows[0].count == 4 && buf.rows[0].sum == 155);

        free(buf.rows);
        free(buf.slots);
    }

    // GrowFn returning false leaves existing rows & capacity intact.
    {
        DynBuf buf = {
            static_cast<Row*>(malloc(sizeof(Row) * 4)),
            static_cast<uint32_t*>(malloc(sizeof(uint32_t) * 8)),
            4, 0, 16
        };
        CHECK(buf.rows && buf.slots);
        DstorePxGroups g;
        CHECK(g.InitDynamic(p, buf.rows, buf.slots, 4, 64, growFn, &buf));
        for (int i = 0; i < 8; ++i)
            CHECK(g.Merge({1, i, i, false, true}));
        CHECK(g.Size() == 8 && g.Capacity() == 8 && buf.grows == 1);
        CHECK(!g.Merge({1, 8, 8, false, true}));
        CHECK(g.Size() == 8 && g.Capacity() == 8 && buf.grows == 1);
        for (int i = 0; i < 8; ++i)
            CHECK(buf.rows[i].key == i && buf.rows[i].count == 1 && buf.rows[i].sum == i);
        free(buf.rows);
        free(buf.slots);
    }
    printf("PASS DStore PX dynamic DstorePxGroups: 4->65536 rehash, NULL+zero collision, SourceSeen, overflow at 65537\n");
}

int main()
{
    SeedCases();
    RandomGroups();
    DynamicGroups();
    Predicates();
    BrokenInput();
    BatchCapacity();
    AggregateBounds();
    Wire();
    QueryGuard();
    unsigned before = checks;
    ChoiceBoundaries();
    printf("PASS PX chooser cost, capacity, per-execution identity and transaction (%u checks)\n", checks - before);
    printf("PASS DStore PX query guard, heap rows, predicates, Q1-Q4 and V1 wire (%u checks)\n", checks);
    return 0;
}
