/* SPDX-License-Identifier: MulanPSL-2.0
 * PX-06/07, synthetic partial states only. The overflowing pairs deliberately
 * exceed the bound in Bind(). No legal V3 SQL execution can emit such pairs.
 * Compile with server flags as in dstore_px_plan_test.sh, linking just
 * dstore_px_plan.cpp with -ffunction-sections -fdata-sections -Wl,--gc-sections.
 */
#include "executor/dstore_px_plan.h"
#include <cstdio>
#include <cstdlib>

namespace {
using Row = DstorePxPartial;
using Plan = DstorePxPlan;
constexpr uint64_t LIMIT = UINT64_C(1) << 32;
unsigned checks;
#define CHECK(e) do { if (!(e)) { fprintf(stderr, "line %d: %s\n", __LINE__, #e); abort(); } } while (0)

bool Same(const Row& a, const Row& b)
{
    return a.count == b.count && a.sum == b.sum && a.key == b.key &&
        a.keyNull == b.keyNull && a.hasSum == b.hasSum;
}

/* Build a valid individual partial with logarithmically many real merges
 * of a single int4 value. Independently check the result in wider arithmetic. */
Row Repeat(const Plan& p, uint64_t n, int32_t value)
{
    CHECK(DstorePxWithinBounds(p, n) && n);
    Row part = {p.countStar, p.sumAttr ? value : 0, p.groupAttr ? 17 : 0, false, p.sumAttr != 0};
    Row total = {0, 0, part.key, false, false};
    for (uint64_t bits = n; bits; bits >>= 1) {
        if (bits & 1)
            CHECK(DstorePxMerge(part, &total));
        if (bits > 1)
            CHECK(DstorePxMerge(part, &part));
    }
    CHECK(total.count == (p.countStar ? (int64_t)n : 0));
    CHECK(total.sum == (p.sumAttr ? (__int128)n * value : 0));
    return total;
}

Row RoundTrip(const Plan& p, const Row& row)
{
    uint8_t payload[64];
    size_t len = 0;
    Row received = {};
    uint32_t count = 0;
    CHECK(DstorePxPartialEncode(p, &row, 1, payload, sizeof(payload), &len));
    CHECK(DstorePxPartialDecode(p, payload, len, &received, 1, &count));
    CHECK(count == 1 && Same(row, received));
    return received;
}

void Pair(const Plan& p, const Row& a, const Row& b, bool accepted)
{
    const __int128 sum = (__int128)a.sum + b.sum;
    const __int128 count = (__int128)a.count + b.count;
    const bool fits = sum >= INT64_MIN && sum <= INT64_MAX && count <= INT64_MAX;
    for (unsigned direction = 0; direction < 2; ++direction) {
        Row state = {};
        uint32_t slots[2];
        DstorePxGroups groups;
        CHECK(groups.Init(p, &state, slots, 1));
        CHECK(groups.Merge(direction ? b : a));
        const Row before = state;
        const Row remote = RoundTrip(p, direction ? a : b);
        Row trial = before;
        CHECK(DstorePxMerge(remote, &trial) == fits);
        if (!fits)
            CHECK(Same(before, trial));
        CHECK(groups.Merge(remote) == accepted && groups.Size() == 1);
        if (accepted) {
            CHECK(fits && state.count == count && state.sum == sum && Same(state, trial));
            RoundTrip(p, state);
        } else {
            CHECK(Same(before, state)); /* No publication after either rejection. */
        }
        ++checks;
    }
}

Plan BasePlan(bool grouped)
{
    Plan p = {};
    p.dbNode = 16385;
    p.relNode = 16402;
    p.colCount = 2;
    p.cols[0] = p.cols[1] = {2, 1}; /* nullable int4 */
    p.groupAttr = grouped ? 1 : 0;
    p.countStar = 1;
    return p;
}

void Bounds(bool grouped)
{
    Plan p = BasePlan(grouped);
    CHECK(!DstorePxWithinBounds(p, UINT64_C(1) << 63));
    Pair(p, Repeat(p, INT64_MAX - 1, 0), Repeat(p, 1, 0), true);
    Pair(p, Repeat(p, INT64_MAX, 0), Repeat(p, 1, 0), false);

    /* SUM alone does not carry a count. COUNT + SUM can additionally
     * refuse an arithmetically safe merge above 2^32 rows in ValidPartial. */
    p.sumAttr = 2;
    for (int count = 0; count <= 1; ++count) {
        p.countStar = count;
        CHECK(!DstorePxWithinBounds(p, LIMIT + 1));
        const Row lo = Repeat(p, LIMIT / 2, INT32_MIN);
        const Row hi = Repeat(p, LIMIT / 2, INT32_MAX);
        Pair(p, lo, lo, true);  /* exactly INT64_MIN */
        Pair(p, hi, hi, true);
        Pair(p, lo, hi, true);  /* opposite signs */
        Pair(p, Repeat(p, LIMIT, INT32_MIN), Repeat(p, 1, -1), false); /* INT64_MIN - 1 */
        Row extra = Repeat(p, 2, INT32_MAX);
        CHECK(DstorePxMerge(Repeat(p, 1, 2), &extra));
        Pair(p, Repeat(p, LIMIT, INT32_MAX), extra, false); /* INT64_MAX + 1 */
        if (count)
            Pair(p, Repeat(p, LIMIT, INT32_MAX), Repeat(p, 1, INT32_MIN), false);
    }
}

void SourceKeys()
{
    Plan p = BasePlan(true);
    p.sumAttr = 2;
    Row rows[4];
    uint32_t slots[8];
    DstorePxGroups groups;
    CHECK(groups.Init(p, rows, slots, 4));
    DstorePxGroups::SourceSeen first{}, second{};
    /* NULL and zero collide in the hash table but represent different keys.
     * Each RoundTrip below is an independently encoded one-row DATA batch. */
    const Row zero = {1, 7, 0, false, true};
    const Row nullKey = {1, 0, 0, true, false};
    CHECK(groups.Merge(zero) && groups.Merge(zero)); /* local lanes */
    CHECK(groups.Merge(RoundTrip(p, zero), &first));
    CHECK(groups.Merge(RoundTrip(p, nullKey), &first));
    CHECK(groups.Size() == 2 && rows[0].count == 3 && rows[0].sum == 21 && Same(rows[1], nullKey));
    const Row before = rows[0];
    CHECK(!groups.Merge(RoundTrip(p, {2, -8, 0, false, true}), &first));
    CHECK(!groups.Merge(RoundTrip(p, nullKey), &first));
    CHECK(groups.Size() == 2 && Same(rows[0], before) && Same(rows[1], nullKey));
    CHECK(groups.Merge(RoundTrip(p, nullKey), &second));
    CHECK(groups.Merge(RoundTrip(p, zero), &second));
    CHECK(rows[0].count == 4 && rows[0].sum == 28 && rows[1].count == 2 && !rows[1].hasSum);

    /* The COUNT field of a SUM-only partial cannot identify duplicates. */
    p.countStar = 0;
    DstorePxGroups::SourceSeen sumSeen{};
    const Row allNull = {0, 0, -1, false, false};
    CHECK(groups.Init(p, rows, slots, 4));
    CHECK(groups.Merge(RoundTrip(p, allNull), &sumSeen));
    CHECK(!groups.Merge(RoundTrip(p, allNull), &sumSeen));
    CHECK(groups.Size() == 1 && Same(rows[0], allNull));
}

void SourceLimits()
{
    const Plan p = BasePlan(true);
    constexpr uint32_t cap = DstorePxGroups::MAX_SOURCE_GROUPS;
    static Row rows[cap];
    static uint32_t slots[2 * cap];
    DstorePxGroups groups;
    DstorePxGroups::SourceSeen seen{};
    CHECK(groups.Init(p, rows, slots, cap));
    const Row full = {INT64_MAX, 0, 0, false, false};
    CHECK(groups.Merge(full));
    CHECK(!groups.Merge({1, 0, 0, false, false}, &seen));
    CHECK(!seen[0] && Same(rows[0], full)); /* overflow cannot reserve the key */
    for (uint32_t i = 1; i < cap; ++i) {
        const Row row = {1, 0, static_cast<int32_t>(i), false, false};
        CHECK(groups.Merge(row, &seen));
        CHECK(!groups.Merge(row, &seen) && Same(rows[i], row));
    }
    CHECK(groups.Size() == cap && seen[0] == 0xfe && seen[sizeof(seen) - 1] == 0xff);
    CHECK(!groups.Merge({1, 0, -1, false, false}, &seen) && groups.Size() == cap);
}
} // namespace

int main()
{
    SourceKeys();
    SourceLimits();
    printf("PX-06 per-source duplicate keys and bitmap limits: PASS\n");
    Bounds(false);
    Bounds(true);
    printf("PX-07 synthetic merge pairs including both orders: %u PASS\n", checks);
    return 0;
}
