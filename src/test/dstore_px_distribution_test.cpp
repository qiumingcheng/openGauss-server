/* SPDX-License-Identifier: MulanPSL-2.0 */
/* Offline, linked to the actual openGauss hash, bucket/batch and equality
 * functions. No alternate SQL evaluator or hash join implementation. */
#include "postgres.h"
#include "../include/executor/dstore_px_distribution.h"
#include "executor/hashjoin.h"
#include "executor/node/nodeHash.h"
#include "utils/builtins.h"
#include "control/dstore_native_catalog_v3.h"
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <vector>

namespace {
using namespace DstorePxDistribution;
using DstorePx::Token;

#define CHECK(cond) do { if (!(cond)) { fprintf(stderr, "line %d: %s\n", __LINE__, #cond); abort(); } } while (0)

Token Grant(unsigned dop, unsigned owner, bool build)
{
    Token t = {};
    t.version = DstorePx::VERSION;
    t.execution = 19;
    t.nonce = 100 + build;
    t.slot = 12 + build;
    t.memberEpoch = 5;
    t.owner = owner;
    t.root = {1, 2, 3, 4, 5, 6, 7, 8, 9};
    t.schema.db = 16384;
    t.schema.rel = 16390 + build;
    t.schema.digest[3] = 123;
    t.schema.columns = 2;
    t.schema.attrs[0] = DSTORE_COL_INT4;
    t.schema.attrs[1] = DSTORE_COL_INT4 | (1U << 8);
    t.local = t.remote = dop;
    for (unsigned i = 1; i <= 2 * dop; ++i)
        t.cuts[i] = DstorePx::END_KEY * i / (2 * dop);
    t.cuts[1] += build;
    CHECK(DstorePx::Valid(t));
    return t;
}

uint32 NativeHash(int32 key)
{
    FunctionCallInfoData fn;
    fn.nargs = 1;
    fn.arg = fn.prealloc_arg;
    fn.arg[0] = Int32GetDatum(key);
    return DatumGetUInt32(hashint4(&fn));
}

bool NativeEqual(int32 x, int32 y)
{
    FunctionCallInfoData fn;
    fn.nargs = 2;
    fn.arg = fn.prealloc_arg;
    fn.arg[0] = Int32GetDatum(x);
    fn.arg[1] = Int32GetDatum(y);
    return DatumGetBool(int4eq(&fn));
}

void GroupCheck(uint8_t dop, unsigned owner)
{
    const Mapping spec = {INT4_V1, Policy::Group, dop, 2, 0};
    Router router;
    CHECK(router.Bind(spec, spec, Grant(dop, owner, false)));
    HashJoinTableData partition = {};
    partition.nbuckets = BUCKETDATALEN;
    partition.log2_nbuckets = 14;
    partition.nbatch = dop;
    Targets active = 0;
    for (int32 key = -32768; key < 32768; ++key) {
        int bucket, batch;
        ExecHashGetBucketAndBatch(&partition, NativeHash(key), &bucket, &batch);
        const Targets expected = 1U << (batch * 2 + (bucket & 1));
        for (unsigned src = 0; src < 2U * dop; ++src) {
            Targets mask;
            CHECK(router.Route(Input::Group, src, key, false, mask) && mask == expected);
            active |= mask;
        }
    }
    CHECK(active == (1U << (2 * dop)) - 1);
    Targets hot;
    CHECK(router.Route(Input::Group, 0, INT32_MIN, false, hot));
    for (unsigned i = 0; i < 100000; ++i) {
        Targets mask;
        const unsigned src = i % (2 * dop);
        CHECK(router.Route(Input::Group, src, INT32_MIN, false, mask) && mask == hot);
        CHECK(router.Route(Input::Group, src, i, true, mask) && mask == 1);
    }
}

/* Compare row identities, not a set of distinct keys or only a total.
 * Actual matches are indexed by destination and key. Reference matches
 * evaluate the server's strict int4 equality on the unsplit inputs. */
struct Row {
    int32 key;
    bool isNull;
    unsigned source;
};
using Rows = std::vector<Row>;
using Pairs = std::vector<std::pair<unsigned, unsigned>>;

void Compare(const Router& router, Policy policy, unsigned dop, unsigned owner, const Rows& probe, const Rows& build)
{
    Pairs expected, actual;
    const unsigned count = 2 * dop;
    std::vector<std::multimap<int32, unsigned>> parts(count);
    for (unsigned j = 0; j < build.size(); ++j) {
        const Row& row = build[j];
        Targets mask;
        CHECK(router.Route(Input::Build, row.source, row.key, row.isNull, mask));
        CHECK(row.isNull ? !mask : policy == Policy::InnerBroadcastBuild ?
            mask == (1U << count) - 1 : __builtin_popcount(mask) == 1);
        for (unsigned k = 0; k < count; ++k)
            if (mask & (1U << k))
                parts[k].emplace(row.key, j);
    }
    for (unsigned i = 0; i < probe.size(); ++i) {
        const Row& row = probe[i];
        Targets mask;
        CHECK(router.Route(Input::Probe, row.source, row.key, row.isNull, mask));
        CHECK(row.isNull ? !mask : __builtin_popcount(mask) == 1);
        if (policy == Policy::InnerBroadcastBuild && !row.isNull) {
            const unsigned channel = __builtin_ctz(mask);
            CHECK(channel % 2 == (owner ^ (row.source / dop)) && channel / 2 == row.source % dop);
        }
        for (unsigned j = 0; j < build.size(); ++j)
            if (!row.isNull && !build[j].isNull && NativeEqual(row.key, build[j].key))
                expected.emplace_back(i, j);
        for (unsigned k = 0; k < count; ++k) {
            if (!(mask & (1U << k)))
                continue;
            auto matches = parts[k].equal_range(row.key);
            for (auto it = matches.first; it != matches.second; ++it)
                actual.emplace_back(i, it->second);
        }
    }
    std::sort(actual.begin(), actual.end());
    CHECK(actual == expected);
}

void JoinCheck(uint8_t dop, unsigned owner, Policy policy)
{
    const Mapping spec = {INT4_V1, policy, dop, 2, 2};
    const Token build = Grant(dop, owner, true);
    Router router;
    CHECK(router.Bind(spec, spec, Grant(dop, owner, false), &build));
    Rows left = {{7, false, 0}, {7, false, 0}, {7, true, 0}, {0, false, 0}, {INT32_MIN, false, 0}};
    Rows right = {{7, false, dop}, {7, false, dop}, {7, true, dop}, {INT32_MIN, false, dop}, {3, false, 0}};
    Compare(router, policy, dop, owner, left, right);
    Compare(router, policy, dop, owner, {}, right);
    Compare(router, policy, dop, owner, left, {});
    Compare(router, policy, dop, owner, {}, {});
    for (unsigned i = 0; i < 128; ++i) {
        left.push_back({i % 3 ? INT32_MAX : -int32(i % 13), i % 17 == 0, i % (2 * dop)});
        right.push_back({i % 5 ? INT32_MAX : -int32(i % 11), i % 19 == 0, (dop + i) % (2 * dop)});
    }
    Compare(router, policy, dop, owner, left, right);
}

void RejectInvalid()
{
    const Token probe = Grant(2, 0, false);
    const Token build = Grant(2, 0, true);
    const Mapping spec = {INT4_V1, Policy::InnerRepartition, 2, 1, 2};
    Router router;
    Targets mask = 123;
    unsigned rejected = 0;
    auto reject = [&](const Mapping& local, const Mapping& peer, const Token& first, const Token* second) {
        CHECK(router.Bind(spec, spec, probe, &build));
        CHECK(!router.Bind(local, peer, first, second));
        CHECK(!router.Route(Input::Probe, 0, 123, false, mask) && !mask);
        ++rejected;
    };
    const Mapping group = {INT4_V1, Policy::Group, 2, 1, 0};
    reject(group, group, probe, &build);
    reject(spec, spec, probe, nullptr);
    const Mapping badDop = {INT4_V1, Policy::Group, 3, 1, 0};
    reject(badDop, badDop, Grant(3, 0, false), nullptr);
    const Mapping others[] = {
        {2, spec.policy, 2, 1, 2}, {INT4_V1, Policy::InnerBroadcastBuild, 2, 1, 2},
        {INT4_V1, spec.policy, 4, 1, 2}, {INT4_V1, spec.policy, 2, 2, 2}, {INT4_V1, spec.policy, 2, 1, 1}
    };
    for (const auto& other : others)
        reject(spec, other, probe, &build);
    reject(others[0], others[0], probe, &build);
    const Mapping badPolicy = {INT4_V1, static_cast<Policy>(255), 2, 1, 2};
    reject(badPolicy, badPolicy, probe, &build);

    Token other = build;
    for (auto field : {&other.execution, &other.owner, &other.memberEpoch, &other.schema.db, &other.schema.digest[3],
             &other.root.system, &other.root.epoch, &other.root.generation, &other.root.lastA, &other.root.lastB,
             &other.root.records, &other.root.previous, &other.root.pages, &other.root.directoryCrc}) {
        ++*field;
        reject(spec, spec, probe, &other);
        --*field;
    }
    other.schema.attrs[1] = DSTORE_COL_INT8;
    reject(spec, spec, probe, &other);
    other = build;
    other.cuts[2] = other.cuts[1];
    reject(spec, spec, probe, &other);
    other = Grant(4, 0, true);
    reject(spec, spec, probe, &other);
    CHECK(router.Bind(spec, spec, probe, &build));
    CHECK(!router.Route(Input::Group, 0, 1, true, mask) && !mask);
    CHECK(!router.Route(Input::Probe, 4, 1, true, mask) && !mask);
    CHECK(router.Bind(group, group, probe));
    CHECK(!router.Route(Input::Build, 0, 1, false, mask) && !mask);
    printf("invalid_binds=%u stale_routes=%u invalid_inputs=3 PASS\n", rejected, rejected);
}
} // namespace

int main()
{
    RejectInvalid();
    Token t = Grant(2, 0, false);
    CHECK(DstorePx::ScanComplete(t, 0, 0));
    t.upperRows = 9;
    CHECK(DstorePx::ScanComplete(t, 4, 5));
    CHECK(DstorePx::ScanComplete(t, 9, 0));
    CHECK(!DstorePx::ScanComplete(t, 4, 4));
    CHECK(!DstorePx::ScanComplete(t, 4, 6));
    CHECK(!DstorePx::ScanComplete(t, UINT64_MAX, 10));
    t.remote = 0;
    t.cuts[t.local] = DstorePx::END_KEY;
    CHECK(!DstorePx::ScanComplete(t, 4, 5));
    CHECK(DstorePx::Valid(t) && DstorePx::ScanComplete(t, 9, 0));
    --t.version;
    CHECK(!DstorePx::Valid(t) && !DstorePx::ScanComplete(t, 9, 0));
    for (unsigned owner = 0; owner < 2; ++owner) {
        for (uint8_t dop : {1, 2, 4, 8}) {
            GroupCheck(dop, owner);
            JoinCheck(dop, owner, Policy::InnerRepartition);
            JoinCheck(dop, owner, Policy::InnerBroadcastBuild);
            printf("owner=%c dop=%u group_keys=65536 hot=100000 nulls=100000 join_cases=10 PASS\n", 'A' + owner, dop);
        }
    }
    return 0;
}
