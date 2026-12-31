/* SPDX-License-Identifier: MulanPSL-2.0
 * Offline typed Portal/cache fixtures. They exercise the actual cache and
 * codecs, without claiming to run native plan selection, DDL or libcomm. */
#include "postgres.h"
#include "executor/dstore_px_cache.h"
#include "libcomm/dstore_px_wire.h"
#include "tcop/pquery.h"
#include "utils/portal.h"
#include "utils/plancache.h"
#include "utils/globalplancore.h"
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <thread>

THR_LOCAL Portal ActivePortal = nullptr;

namespace {
using namespace DstorePxCache;
using Op = DstorePxOp;
std::atomic<unsigned> checks(0);
void Check(bool ok, const char* what, int line)
{
    checks++;
    if (!ok) {
        fprintf(stderr, "failure at %d: %s\n", line, what);
        abort();
    }
}
#define CHECK(x) Check((x), #x, __LINE__)

struct Items {
    List list = {};
    ListCell cells[2] = {};
    explicit Items(void* a, void* b = nullptr)
    {
        list.type = T_List;
        list.length = b ? 2 : 1;
        list.head = cells;
        list.tail = &cells[list.length - 1];
        cells[0].data.ptr_value = a;
        cells[0].next = b ? &cells[1] : nullptr;
        cells[1].data.ptr_value = b;
    }
};

struct Fixture {
    PlannedStmt stmt = {};
    Items stmts{&stmt};
    CachedPlan plan = {};
    CachedPlanSource source = {};
    PortalData portal = {};
    DstorePxPlan f = {};
    Scope scope = {100, 200, 3, 4, 0, 1, 1, {5, 6, 7, 8}, 9, 10, 11, 11};
    ParamListInfoData params;

    Fixture()
    {
        stmt.type = T_PlannedStmt;
        stmt.dstorePxEligible = 1;
        source.magic = CACHEDPLANSOURCE_MAGIC;
        source.dstorePxSource = NewSource();
        source.is_valid = source.is_complete = source.is_saved = true;
        source.gplan = &plan;
        plan.magic = CACHEDPLAN_MAGIC;
        plan.generation = 5;
        plan.stmt_list = &stmts.list;
        plan.is_valid = plan.is_saved = true;
        portal.stmts = &stmts.list;
        portal.cplan = &plan;
        params.numParams = 1;
        portal.portalParams = &params;
        f.dbNode = scope.database;
        f.relNode = 33;
        f.colCount = 2;
        f.cols[0] = {2, 0};
        f.cols[1] = {4, 1};
        f.countStar = 1;
        f.opCount = 5;
        f.ops[0] = {Op::Column, 1};
        f.ops[1] = {Op::ParamInt, 1};
        f.ops[2] = {Op::Eq, 0};
        f.ops[3] = {Op::Column, 2};
        f.ops[4] = {Op::And, 0};
        f.paramCount = 1;
        f.params[0] = {1, 1, 0, 17};
    }
};

struct Run {
    Exchange qc = {};
    Exchange peer = {};
    uint8_t frame[MAX_BODY];
    uint8_t suffix[READY_BYTES];
    DstorePxPlan bound = {};
    size_t n, suffixLen;

    void Begin(Fixture& fixture)
    {
        ActivePortal = &fixture.portal;
        Attach(ActivePortal, &fixture.source);
        CHECK(Prepare(qc, fixture.scope, &fixture.stmt, fixture.f, frame, sizeof(frame), &n));
        ActivePortal = nullptr;
    }
    void Finish()
    {
        CHECK(Ready(peer, suffix, &suffixLen));
        CHECK(suffixLen == (qc.mode == ONCE ? 0 : READY_BYTES));
        CHECK(Confirm(qc, suffix, suffixLen));
        CHECK(!Confirm(qc, suffix, suffixLen));
        CHECK(!Ready(peer, suffix, &suffixLen));
    }
    void Execute(Fixture& fixture, Mode mode)
    {
        Begin(fixture);
        CHECK(qc.mode == mode);
        CHECK(Accept(peer, fixture.scope, frame, n, &bound) == DstorePxCache::Result::OK);
        CHECK(bound.params[0].value == fixture.f.params[0].value);
        CHECK(bound.params[0].isNull == fixture.f.params[0].isNull);
        CHECK(peer.shape.params[0].isNull && !peer.shape.params[0].value);
        if (mode == REF)
            CHECK(qc.p5Bytes == 26 && peer.status == 2 && !peer.length && !qc.fillBytes);
        Finish();
        CHECK(qc.status == (mode == REF ? 2 : mode == FULL ? 1 : 0));
    }
};

void HotAndCustom()
{
    Fixture f;
    Run cold;
    cold.Execute(f, FULL);
    CHECK(cold.qc.kind == GENERIC && cold.qc.key.id);
    for (int i = 0; i < 10000; ++i) {
        f.f.params[0].isNull = i % 4 == 1;
        f.f.params[0].value = f.f.params[0].isNull ? 0 : i - 42;
        Run hot;
        hot.Execute(f, REF);
        CHECK(hot.qc.key.id == cold.qc.key.id);
    }
    CachedPlan custom = f.plan;
    f.source.cplan = f.portal.cplan = &custom;
    Run once;
    once.Execute(f, ONCE);
    CHECK(once.qc.kind == CUSTOM);
    f.source.cplan = nullptr;
    f.portal.cplan = &f.plan;
    Run().Execute(f, REF);
    f.plan.is_oneshot = true;
    Run().Execute(f, ONCE);
    f.plan.is_oneshot = false;
    f.scope.qcBoot = f.scope.peerBoot = 0;
    Run().Execute(f, ONCE);
    Exchange peer = {};
    CHECK(Accept(peer, f.scope, cold.frame, cold.n, &cold.bound) == DstorePxCache::Result::REJECT);
}

void Shared()
{
    Fixture f;
    GPCKey key = {};
    f.source.gpc.key = &key;
    f.source.gpc.status.ShareInit();
    Run().Execute(f, ONCE); /* pending, not yet in GPC */
    f.source.gpc.status.SetLoc(GPC_SHARE_IN_SHARE_TABLE);
    f.source.gpc.status.AddRefcount();
    f.plan.is_share = true;
    f.plan.global_refcount = 2;
    PlannedStmt original = f.stmt;
    Items shared(&original);
    f.plan.stmt_list = &shared.list;
    Run first;
    first.Execute(f, FULL);
    CHECK(first.qc.kind == SHARED);
    f.f.params[0].value = -1;
    Run().Execute(f, REF);
    f.scope.user = f.scope.sessionUser = 44;
    Run().Execute(f, FULL);
    f.source.gpc.status.SetStatus(GPC_INVALID);
    Run().Execute(f, ONCE);
    f.source.gpc.status.SetStatus(GPC_VALID);
    f.source.gpc.status.SetLoc(GPC_SHARE_IN_SHARE_TABLE_INVALID_LIST);
    Run().Execute(f, ONCE);
}

void Adaptive()
{
    Fixture f;
    PlanManager mgr = {};
    f.source.planManager = &mgr;
    CachedPlan other = f.plan;
    other.generation++;
    Items list(&f.plan, &other);
    mgr.candidatePlans = &list.list;
    mgr.is_valid = true;
    CachedPlanInfo a = {}, b = {};
    a.plan = &f.plan;
    b.plan = &other;
    a.status = b.status = ADPT_PLAN_SURVIVAL;
    f.plan.is_candidate = other.is_candidate = true;
    f.plan.cpi = &a;
    other.cpi = &b;
    Run one, two, again;
    one.Execute(f, FULL);
    f.portal.cplan = &other;
    two.Execute(f, FULL);
    f.portal.cplan = &f.plan;
    again.Execute(f, REF);
    CHECK(one.qc.kind == ADAPTIVE && one.qc.key.id != two.qc.key.id && one.qc.key.id == again.qc.key.id);
    Forget(f.source.dstorePxSource, other.generation);
    f.portal.cplan = &other;
    Run rebuilt;
    rebuilt.Execute(f, FULL);
    CHECK(two.qc.key.id != rebuilt.qc.key.id);
    f.portal.cplan = &f.plan;
    Run survivor;
    survivor.Execute(f, REF);
    CHECK(one.qc.key.id == survivor.qc.key.id);
    a.status = ADPT_PLAN_KNOCKOUT;
    Run().Execute(f, ONCE);
    a.status = ADPT_PLAN_SURVIVAL;
    mgr.candidatePlans = nullptr;
    Run().Execute(f, ONCE);
    mgr.candidatePlans = &list.list;
    f.params.numParams++;
    Run().Execute(f, ONCE);
    f.params.numParams--;
    Forget(f.source.dstorePxSource);
    Run().Execute(f, FULL);
}

/* Exercise the production P4/P5 codecs. A malformed binding or template
 * cannot become a READY or be treated as an ordinary template miss. */
void Admission()
{
    Fixture f;
    unsigned sender = 0, receiver = 0;
    auto badShape = [&](DstorePxPlan plan) {
        Run bad;
        bad.n = 0;
        CHECK(!Prepare(bad.qc, f.scope, nullptr, plan, bad.frame, sizeof(bad.frame), &bad.n));
        CHECK(!bad.n);
        ++sender;
    };
    auto reject = [&](Run& run, size_t offset, uint8_t replacement) {
        CHECK(offset < run.n && run.frame[offset] != replacement);
        Exchange control = {};
        DstorePxPlan bound = {};
        CHECK(Accept(control, f.scope, run.frame, run.n, &bound) == DstorePxCache::Result::OK);
        uint8_t saved = run.frame[offset];
        run.frame[offset] = replacement;
        Exchange bad = {};
        bound = {};
        CHECK(Accept(bad, f.scope, run.frame, run.n, &bound) == DstorePxCache::Result::REJECT);
        CHECK(!bound.relNode);
        uint8_t miss[MISS_BYTES];
        CHECK(!Miss(bad, 11, miss));
        CHECK(!Ready(bad, run.suffix, &run.suffixLen));
        run.frame[offset] = saved;
        CHECK(Accept(bad, f.scope, run.frame, run.n, &bound) == DstorePxCache::Result::REJECT);
        ++receiver;
    };
    auto badBindings = [&](Run& run) {
        CHECK(run.n - run.qc.p5Bytes == 14); // count + P4 int4
        reject(run, 1, 0);  // missing binding
        reject(run, 3, 2);  // wrong slot
        reject(run, 4, 2);  // bool instead of int4
        reject(run, 5, 1);  // NULL with payload
        reject(run, 9, 1);  // wrong width
        reject(run, 15, 0); // unknown P5 mode
    };
    Run cold;
    cold.Begin(f);
    CHECK(cold.qc.mode == FULL);
    badBindings(cold);
    const size_t plan = cold.n - cold.qc.length;
    const size_t ops = plan + 18 + 2 * f.f.colCount;
    CHECK(cold.n == ops + 5 * f.f.opCount + 8); // single NULL placeholder
    reject(cold, plan + 3, 2); // wrong F1 version
    reject(cold, plan + 7, 1); // wrong database
    reject(cold, plan + 13, 0); // no partial aggregate
    reject(cold, plan + 14, 2); // bool grouping column
    reject(cold, plan + 15, 2); // bool sum column
    reject(cold, ops + 4, 2); // wrong comparison operand type
    reject(cold, ops + 9, 2); // unbound slot
    reject(cold, ops + 10, (uint8_t)Op::BoolEq);
    reject(cold, cold.n - 6, 2); // mismatched P5 placeholder type
    for (unsigned tag = 0; tag <= UINT8_MAX; ++tag) {
        if (tag >= (unsigned)Op::Column && tag <= (unsigned)Op::IsNotNull)
            continue;
        DstorePxPlan bad = f.f;
        bad.ops[2].op = (Op)tag;
        badShape(bad);
        reject(cold, ops + 10, (uint8_t)tag);
    }
    DstorePxPlan bad = f.f;
    bad.paramCount = 0;
    badShape(bad);
    bad = f.f;
    bad.params[0].kind = 2;
    badShape(bad);
    bad = f.f;
    bad.ops[2].op = Op::BoolEq;
    badShape(bad);
    CHECK(Accept(cold.peer, f.scope, cold.frame, cold.n, &cold.bound) == DstorePxCache::Result::OK);
    cold.Finish();
    Run hot;
    hot.Begin(f);
    CHECK(hot.qc.mode == REF);
    badBindings(hot);
    Run().Execute(f, REF);
    printf("PASS A-08 P4/P5 admission: %u QC refusals, %u peer refusals without READY or MISS\n",
        sender, receiver);
}

void Refill()
{
    Fixture f;
    Run cold;
    cold.Execute(f, FULL);
    /* Install distinct peer entries in the same set without touching QC. */
    for (unsigned i = 1; i <= 5; ++i) {
        uint8_t* key = cold.frame + cold.n - cold.qc.p5Bytes + 2;
        DstorePxWire::Put(key, cold.qc.key.source + 16 * i, 8);
        DstorePxWire::Put(key + 16, cold.qc.key.id + (1UL << 32) + i, 8);
        Exchange peer = {};
        CHECK(Accept(peer, f.scope, cold.frame, cold.n, &cold.bound) == DstorePxCache::Result::OK);
        CHECK(Ready(peer, cold.suffix, &cold.suffixLen));
    }
    Run run;
    f.f.params[0].value = 999;
    run.Begin(f);
    CHECK(run.qc.mode == REF);
    CHECK(Accept(run.peer, f.scope, run.frame, run.n, &run.bound) == DstorePxCache::Result::MISS);
    CHECK(!Ready(run.peer, run.suffix, &run.suffixLen));
    uint8_t miss[MISS_BYTES];
    CHECK(Miss(run.peer, 23, miss));
    CHECK(!Miss(run.peer, 23, miss));
    CHECK(DstorePxWire::Get(miss, 8) == 23 && DstorePxWire::Get(miss + 24, 8) == cold.qc.key.id);
    for (int position : {0, 8, 16, 24}) {
        Exchange bad = run.qc;
        miss[position]++;
        CHECK(!Fill(bad, 23, miss, sizeof(miss), run.frame, sizeof(run.frame), &run.n));
        miss[position]--;
        CHECK(!Fill(bad, 23, miss, sizeof(miss), run.frame, sizeof(run.frame), &run.n));
    }
    CHECK(Fill(run.qc, 23, miss, sizeof(miss), run.frame, sizeof(run.frame), &run.n));
    CHECK(run.n == cold.qc.p5Bytes + 6 && run.qc.fillBytes == run.n);
    CHECK(!Fill(run.qc, 23, miss, sizeof(miss), run.frame, sizeof(run.frame), &run.n));
    const int codec = (int)(run.n - run.qc.length);
    for (int position : {0, 8, 16, 24, 32, 36, codec, codec + 17, (int)run.n - 6}) {
        Exchange bad = run.peer;
        run.frame[position]++;
        CHECK(!AcceptFill(bad, 23, run.frame, run.n, &run.bound));
        CHECK(!Ready(bad, run.suffix, &run.suffixLen));
        run.frame[position]--;
        CHECK(!AcceptFill(bad, 23, run.frame, run.n, &run.bound));
    }
    CHECK(AcceptFill(run.peer, 23, run.frame, run.n, &run.bound));
    CHECK(run.bound.params[0].value == 999);
    CHECK(!AcceptFill(run.peer, 23, run.frame, run.n, &run.bound));
    run.Finish();
    CHECK(run.qc.status == 1);
    Run().Execute(f, REF);
}

void Changes()
{
    Fixture f;
    Run cold;
    cold.Execute(f, FULL);
    Run hot;
    hot.Execute(f, REF);
    for (size_t n = 0; n < cold.n; ++n) {
        Exchange peer = {};
        CHECK(Accept(peer, f.scope, cold.frame, n, &cold.bound) == DstorePxCache::Result::REJECT);
    }
    /* Same K, different legal program. Never overwrite an installed entry. */
    const size_t offset = cold.n - cold.qc.length + 18 + 2 * f.f.colCount + 2 * 5;
    cold.frame[offset] = (uint8_t)Op::Ne;
    Exchange conflict = {};
    CHECK(Accept(conflict, f.scope, cold.frame, cold.n, &cold.bound) == DstorePxCache::Result::REJECT);
    Run().Execute(f, REF);
    f.scope.digest[1]++;
    Exchange peer = {};
    CHECK(Accept(peer, f.scope, hot.frame, hot.n, &hot.bound) == DstorePxCache::Result::REJECT);
    Run().Execute(f, FULL);
    f.scope.peerBoot++;
    Run().Execute(f, FULL);
    f.scope.remote++;
    Run().Execute(f, FULL);
    f.scope.memberEpoch++;
    Run().Execute(f, FULL);
    f.plan.generation++;
    Run pending;
    pending.Begin(f);
    CHECK(Accept(pending.peer, f.scope, pending.frame, pending.n, &pending.bound) == DstorePxCache::Result::OK);
    Forget(f.source.dstorePxSource, f.plan.generation);
    pending.Finish(); /* retirement wins over this late receipt */
    Run fresh;
    fresh.Execute(f, FULL);
    CHECK(fresh.qc.key.id != pending.qc.key.id);
    f.source.dstorePxSource = NewSource();
    Run().Execute(f, FULL);
    f.plan.is_valid = false;
    Run().Execute(f, ONCE);
}

void Concurrent()
{
    Fixture f;
    const int workers = 8;
    std::thread threads[workers];
    uint64_t ids[workers];
    for (int i = 0; i < workers; ++i) {
        threads[i] = std::thread([&f, i, &ids]() {
            Fixture other;
            other.source.dstorePxSource = f.source.dstorePxSource;
            other.f.params[0].value = i;
            Run run;
            run.Begin(other);
            CHECK(Accept(run.peer, other.scope, run.frame, run.n, &run.bound) == DstorePxCache::Result::OK);
            CHECK(run.bound.params[0].value == i);
            ids[i] = run.qc.key.id;
            run.Finish();
        });
    }
    for (auto& t : threads)
        t.join();
    for (const auto id : ids)
        CHECK(id == ids[0]);
    Run().Execute(f, REF);
}
} // namespace

int main()
{
    HotAndCustom();
    Shared();
    Adaptive();
    Admission();
    Refill();
    Changes();
    Concurrent();
    printf("PASS DStore PX typed plan-cache fixtures, P4/P5, 10000 REF, refill, concurrency (%u checks)\n",
        checks.load());
}
