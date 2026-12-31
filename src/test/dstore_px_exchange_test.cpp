/* SPDX-License-Identifier: MulanPSL-2.0
 * Offline Release + ASan/UBSan test suite for PX-10/PX-11 full-duplex
 * redistribution & broadcast exchange engine (DstorePxExtWire + DstorePxExchange).
 */
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "postgres.h"
#include "executor/dstore_px_cache.h"
#include "executor/dstore_px_exchange.h"
#include "libcomm/dstore_px_ext_wire.h"
#include "control/dstore_native_catalog_v3.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <thread>
#include <tuple>
#include <vector>

namespace {
namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
namespace Exch = DstorePxExchange;
namespace Dist = DstorePxDistribution;
namespace Cache = DstorePxCache;
using DstorePx::Token;

#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        abort(); \
    } \
} while (0)

Token MakeGrant(unsigned dop, unsigned owner, bool secondRel, uint64_t upperRows)
{
    Token t = {};
    t.version = DstorePx::VERSION;
    t.execution = 77;
    t.nonce = 0x1000 + secondRel;
    t.slot = 3 + secondRel;
    t.memberEpoch = 9;
    t.owner = owner;
    t.root = {11, 22, 33, 44, 55, 66, 77, 88, 99};
    t.schema.db = 16384;
    t.schema.rel = 20000 + secondRel;
    t.schema.digest[0] = 0xabcdef01ULL;
    t.schema.columns = 2;
    t.schema.attrs[0] = DSTORE_COL_INT4 | (1U << 8);
    t.schema.attrs[1] = DSTORE_COL_INT4 | (1U << 8);
    t.local = t.remote = dop;
    t.upperRows = upperRows;
    for (unsigned i = 1; i <= 2 * dop; ++i)
        t.cuts[i] = DstorePx::END_KEY * i / (2 * dop);
    CHECK(DstorePx::Valid(t));
    return t;
}

DstorePxPlan MakeGroupPlan()
{
    DstorePxPlan p = {};
    p.dbNode = 16384;
    p.relNode = 20000;
    p.colCount = 2;
    p.countStar = 1;
    p.groupAttr = 1;
    p.sumAttr = 2;
    p.cols[0] = {2, 1}; // INT4 nullable
    p.cols[1] = {2, 1}; // INT4 nullable
    return p;
}

/* =========================================================================
 * Full-duplex in-memory 2-node transport using real 24-byte 0x82/0x83
 * framing, real ExtFrameCursor / FeedDual decoding, 8 KiB libcomm-sized
 * block chunking, and CONTROL-over-BULK receive priority.
 * ========================================================================= */
struct MemoryPair {
    struct Pipe {
        std::deque<std::vector<uint8_t>> chunks[Wire::LANES]; // 0=CONTROL, 1=BULK
        uint64_t sendSeq[Wire::LANES] = {0, 0};
        Wire::FrameCursor cursor[Wire::LANES] = {};
        std::vector<uint8_t> body[Wire::LANES];
        bool closed = false;
    };

    std::mutex mu;
    std::condition_variable cv;
    Pipe toPeer[2]; // toPeer[0]: A->B (read by B), toPeer[1]: B->A (read by A)
    uint64_t execId = 77;
    uint32_t chunkSize = 8192; // mimics libcomm IOV_DATA_SIZE

    void SendFrame(int side, uint8_t version, uint8_t op, Wire::Lane lane,
        const void* data, uint32_t len)
    {
        std::lock_guard<std::mutex> lk(mu);
        Pipe& p = toPeer[side];
        std::vector<uint8_t> full(Wire::HEADER + len);
        if (version == ExtWire::EXT_VERSION)
            ExtWire::EncodeExtHeader(full.data(), op, len, execId, p.sendSeq[lane]);
        else
            Wire::Encode(full.data(), op, len, execId, p.sendSeq[lane]);
        if (len > 0)
            memcpy(full.data() + Wire::HEADER, data, len);
        ++p.sendSeq[lane];

        for (size_t off = 0; off < full.size(); off += chunkSize) {
            const size_t n = std::min(static_cast<size_t>(chunkSize), full.size() - off);
            p.chunks[lane].emplace_back(full.begin() + off, full.begin() + off + n);
        }
        cv.notify_all();
    }

    bool TryPopComplete(int side, bool isQc, uint8_t* version, uint8_t* op,
        void* buf, uint32_t cap, uint32_t* size, bool* errOut)
    {
        Pipe& p = toPeer[1 - side];
        const bool fromQc = !isQc;
        /* Strictly prioritize CONTROL (0) over BULK (1). */
        for (int i = 0; i < Wire::LANES; ++i) {
            Wire::FrameCursor& cur = p.cursor[i];
            while (!cur.Complete() && !p.chunks[i].empty()) {
                std::vector<uint8_t> blk = std::move(p.chunks[i].front());
                p.chunks[i].pop_front();
                uint32_t skip = 0;
                if (!ExtWire::FeedDual(cur, blk.data(), static_cast<uint32_t>(blk.size()),
                        static_cast<Wire::Lane>(i), fromQc, execId, true, skip)) {
                    *errOut = true;
                    return false;
                }
                const uint32_t count = static_cast<uint32_t>(blk.size()) - skip;
                if (count > 0) {
                    if (p.body[i].size() != cur.length)
                        p.body[i].resize(cur.length);
                    const uint32_t offset = cur.used - Wire::HEADER - count;
                    memcpy(p.body[i].data() + offset, blk.data() + skip, count);
                }
            }
            if (cur.Complete()) {
                if (cur.length > cap) {
                    *errOut = true;
                    return false;
                }
                if (cur.length > 0)
                    memcpy(buf, p.body[i].data(), cur.length);
                *version = cur.header[2];
                *op = cur.header[3];
                *size = cur.length;
                p.body[i].clear();
                ++cur.seq;
                cur.used = 0;
                cur.length = 0;
                return true;
            }
        }
        return false;
    }

    int RecvAny(int side, bool isQc, uint8_t* version, uint8_t* op,
        void* buf, uint32_t cap, uint32_t* size, uint32_t waitMs)
    {
        std::unique_lock<std::mutex> lk(mu);
        auto pollOnce = [&]() -> int {
            bool err = false;
            if (TryPopComplete(side, isQc, version, op, buf, cap, size, &err))
                return 1;
            if (err)
                return -1;
            if (toPeer[1 - side].closed)
                return -1;
            return 0;
        };
        int rc = pollOnce();
        if (rc != 0 || waitMs == 0)
            return rc;
        auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(waitMs);
        while (true) {
            if (cv.wait_until(lk, deadline) == std::cv_status::timeout)
                return pollOnce();
            rc = pollOnce();
            if (rc != 0)
                return rc;
        }
    }

    void CloseSide(int side)
    {
        std::lock_guard<std::mutex> lk(mu);
        toPeer[side].closed = true;
        cv.notify_all();
    }
};

struct PairEndpoint {
    MemoryPair* pair;
    int side;
    bool isQc;
    std::atomic<bool>* cancelFlag;
    bool sawV1Cancel;
};

Exch::Transport MakeTransport(PairEndpoint* ep)
{
    Exch::Transport t{};
    t.ctx = ep;
    t.sendExt = [](void* ctx, uint8_t extOp, const void* body, uint32_t size, bool) -> bool {
        auto* e = static_cast<PairEndpoint*>(ctx);
        if (e->cancelFlag && e->cancelFlag->load(std::memory_order_acquire))
            return false;
        const Wire::Lane lane = ExtWire::ExtStream(extOp);
        if (lane == Wire::LANES)
            return false;
        e->pair->SendFrame(e->side, ExtWire::EXT_VERSION, extOp, lane, body, size);
        return true;
    };
    t.tryRecvAny = [](void* ctx, uint8_t* ver, uint8_t* op,
        void* buf, uint32_t cap, uint32_t* size, uint32_t waitMs) -> int {
        auto* e = static_cast<PairEndpoint*>(ctx);
        if (e->cancelFlag && e->cancelFlag->load(std::memory_order_acquire))
            return -1;
        return e->pair->RecvAny(e->side, e->isQc, ver, op, buf, cap, size, waitMs);
    };
    t.isCancelled = [](void* ctx) -> bool {
        auto* e = static_cast<PairEndpoint*>(ctx);
        return e->cancelFlag && e->cancelFlag->load(std::memory_order_acquire);
    };
    return t;
}

/* =========================================================================
 * 0. ExtWire + FeedDual + v1 PREPARE_EXT_MAGIC fail-closed verification
 * ========================================================================= */
void TestExtWire()
{
    for (unsigned op = 0; op <= 255; ++op) {
        const Wire::Lane l = ExtWire::ExtStream(static_cast<uint8_t>(op));
        if (op == ExtWire::EXT_XCHG_DATA || op == ExtWire::EXT_XCHG_EOS)
            CHECK(l == Wire::BULK);
        else if (op == ExtWire::EXT_XCHG_CREDIT)
            CHECK(l == Wire::CONTROL);
        else
            CHECK(l == Wire::LANES);
    }

    /* ExtCredit exact 12-byte golden encoding & rejection tests. */
    uint8_t crBuf[ExtWire::EXT_CREDIT_BYTES] = {};
    const uint8_t crGolden[12] = {0x00, 0x05, 0x02, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08};
    ExtWire::EncodeExtCredit(crBuf, 5, 2, UINT64_C(0x0102030405060708));
    CHECK(memcmp(crBuf, crGolden, sizeof(crGolden)) == 0);
    ExtWire::ExtCredit cr{};
    CHECK(ExtWire::DecodeExtCredit(crBuf, 12, &cr));
    CHECK(cr.targetLane == 5 && cr.inputKind == 2 && cr.consumedBytes == UINT64_C(0x0102030405060708));
    crBuf[3] = 1; // non-zero pad must fail
    CHECK(!ExtWire::DecodeExtCredit(crBuf, 12, &cr));
    crBuf[3] = 0;
    CHECK(!ExtWire::DecodeExtCredit(crBuf, 11, &cr));
    CHECK(!ExtWire::DecodeExtCredit(crBuf, 13, &cr));

    /* ExtFrameCursor & FeedDual byte-by-byte and arbitrary splits. */
    struct Case { uint8_t ver; uint8_t op; bool fromQc; uint32_t len; Wire::Lane lane; };
    const Case cases[] = {
        {ExtWire::EXT_VERSION, ExtWire::EXT_XCHG_DATA, true, 16 + 21 * 3, Wire::BULK},
        {ExtWire::EXT_VERSION, ExtWire::EXT_XCHG_EOS, false, 36, Wire::BULK},
        {ExtWire::EXT_VERSION, ExtWire::EXT_XCHG_CREDIT, true, 12, Wire::CONTROL},
        {Wire::TRIAL_VERSION, Wire::CANCEL, true, Wire::CANCEL_BYTES, Wire::CONTROL},
        {Wire::TRIAL_VERSION, Wire::DATA, false, 64, Wire::BULK},
        {Wire::TRIAL_VERSION, Wire::EOS, false, 29, Wire::BULK}
    };
    for (const Case& c : cases) {
        const uint32_t total = Wire::HEADER + c.len;
        std::vector<uint8_t> bytes(total, 0x5a);
        if (c.ver == ExtWire::EXT_VERSION)
            ExtWire::EncodeExtHeader(bytes.data(), c.op, c.len, 99, 4);
        else
            Wire::Encode(bytes.data(), c.op, c.len, 99, 4);

        /* 1-byte at a time through FeedDual. */
        Wire::FrameCursor dual{};
        dual.seq = 4;
        uint32_t skip = 0;
        for (uint32_t i = 0; i < total; ++i) {
            CHECK(!dual.Complete());
            CHECK(ExtWire::FeedDual(dual, &bytes[i], 1, c.lane, c.fromQc, 99, true, skip));
            CHECK(skip == (i < Wire::HEADER ? 1U : 0U));
        }
        CHECK(dual.Complete() && dual.header[2] == c.ver && dual.header[3] == c.op && dual.length == c.len);
        /* Extra trailing byte rejected. */
        uint8_t extra = 0;
        CHECK(!ExtWire::FeedDual(dual, &extra, 1, c.lane, c.fromQc, 99, true, skip));

        /* Split at every possible offset 1..total-1. */
        for (uint32_t cut = 1; cut < total; ++cut) {
            dual = {};
            dual.seq = 4;
            CHECK(ExtWire::FeedDual(dual, bytes.data(), cut, c.lane, c.fromQc, 99, true, skip));
            CHECK(!dual.Complete());
            CHECK(ExtWire::FeedDual(dual, bytes.data() + cut, total - cut, c.lane, c.fromQc, 99, true, skip));
            CHECK(dual.Complete() && dual.length == c.len);
        }

        /* Wrong versions rejected at header. */
        for (uint8_t badVer : {uint8_t(0x00), uint8_t(0x81), uint8_t(0x84), uint8_t(0xFF)}) {
            std::vector<uint8_t> bad = bytes;
            bad[2] = badVer;
            dual = {};
            dual.seq = 4;
            CHECK(!ExtWire::FeedDual(dual, bad.data(), Wire::HEADER, c.lane, c.fromQc, 99, true, skip));
        }
    }

    /* Verify frozen v1 DstorePxCache::Accept rejects PREPARE_EXT_MAGIC = 0xFFFF fail-closed. */
    uint8_t extPrepareTail[32] = {};
    Wire::Put(extPrepareTail, ExtWire::PREPARE_EXT_MAGIC, 2);
    Wire::Put(extPrepareTail + 2, ExtWire::EXT_SHUFFLE_AGG, 2);
    Cache::Exchange ex{};
    Cache::Scope scope = {1, 2, 1, 1, 0, 2, 2, {1, 2, 3, 4}, 16384, 20000, 10, 10};
    DstorePxPlan decoded{};
    CHECK(Cache::Accept(ex, scope, extPrepareTail, sizeof(extPrepareTail), &decoded) == Cache::Result::REJECT);

    printf("PASS test_ext_wire frames=6 splits=all bad_versions=4 v1_magic_fail_closed=1\n");
}

/* =========================================================================
 * Helper: run 2-node full-duplex GroupAgg shuffle
 * ========================================================================= */
struct GroupKey {
    bool isNull;
    int32_t key;
    bool operator<(const GroupKey& o) const
    {
        if (isNull != o.isNull)
            return isNull < o.isNull;
        return key < o.key;
    }
    bool operator==(const GroupKey& o) const
    {
        return isNull == o.isNull && key == o.key;
    }
};
struct GroupVal {
    int64_t count = 0;
    int64_t sum = 0;
    bool hasSum = false;
    bool operator==(const GroupVal& o) const
    {
        return count == o.count && sum == o.sum && hasSum == o.hasSum;
    }
};
struct InputRow {
    uint32_t globalSrc;
    DstorePxPartial partial;
};

void RunGroupShuffleCase(uint32_t dop, uint32_t owner, uint32_t windowBytes, uint32_t frameLimit,
    const std::vector<InputRow>& rows, bool usePreCombiner,
    Exch::Stats* outStatsA = nullptr, Exch::Stats* outStatsB = nullptr)
{
    const DstorePxPlan plan = MakeGroupPlan();
    const Token grant = MakeGrant(dop, owner, false, std::max<uint64_t>(rows.size(), 1));
    const Dist::Mapping map = {Dist::INT4_V1, Dist::Policy::Group, static_cast<uint8_t>(dop), 1, 0};

    /* Compute serial reference baseline. */
    std::map<GroupKey, GroupVal> expected;
    for (const auto& r : rows) {
        GroupVal& v = expected[{r.partial.keyNull, r.partial.key}];
        v.count += r.partial.count;
        if (r.partial.hasSum) {
            v.sum += r.partial.sum;
            v.hasSum = true;
        }
    }

    /* Partition input rows by node and localSrcIdx (QC gets 0..dop-1, Part gets dop..2*dop-1). */
    std::vector<std::vector<DstorePxPartial>> nodeInputs[2];
    nodeInputs[0].resize(dop);
    nodeInputs[1].resize(dop);
    for (const auto& r : rows) {
        const bool toQc = r.globalSrc < dop;
        const int side = toQc ? static_cast<int>(owner) : static_cast<int>(1 - owner);
        const uint32_t localIdx = r.globalSrc % dop;
        nodeInputs[side][localIdx].push_back(r.partial);
    }

    MemoryPair pair;
    std::atomic<bool> cancel(false);
    std::map<GroupKey, GroupVal> actualPerNode[2];
    Exch::Stats statsPerNode[2] = {};
    uint32_t localMasks[2] = {};
    bool ok[2] = {false, false};

    auto runNode = [&](int side) {
        const bool isQc = (static_cast<uint32_t>(side) == owner);
        Dist::Router router;
        CHECK(router.Bind(map, map, grant));

        Exch::PartitionAggTables tables;
        CHECK(tables.Init(plan, dop, static_cast<uint32_t>(side), grant.upperRows));

        PairEndpoint ep = {&pair, side, isQc, &cancel, false};
        Exch::Transport tr = MakeTransport(&ep);
        Exch::Consumer cons{};
        cons.ctx = &tables;
        cons.onPartial = [](void* ctx, uint8_t, uint32_t targetLane, const DstorePxPartial& row) -> bool {
            return static_cast<Exch::PartitionAggTables*>(ctx)->MergeForTarget(targetLane, row);
        };

        Exch::Config cfg{};
        cfg.policy = Dist::Policy::Group;
        cfg.input = Dist::Input::Group;
        cfg.dataFlags = Exch::FLAG_PARTIAL_AGG;
        cfg.dop = dop;
        cfg.localSlot = static_cast<uint32_t>(side);
        cfg.isQc = isQc;
        cfg.windowBytes = windowBytes;
        cfg.frameLimit = frameLimit;

        Exch::DuplexPump pump;
        CHECK(pump.Init(cfg, router, tr, cons));

        Exch::PreCombiner pre[Exch::MAX_LOCAL_SOURCES];
        if (usePreCombiner) {
            for (uint32_t i = 0; i < dop; ++i)
                CHECK(pre[i].Init());
        }

        /* Interleave pushing across all dop local sources round-robin. */
        std::vector<size_t> pos(dop, 0);
        uint32_t remainingLanes = dop;
        while (remainingLanes > 0) {
            for (uint32_t i = 0; i < dop; ++i) {
                if (pos[i] > nodeInputs[side][i].size())
                    continue;
                struct EmitCtx { Exch::DuplexPump* p; uint32_t idx; } ectx = {&pump, i};
                auto emit = [](void* ctx, const DstorePxPartial& row) -> bool {
                    auto* c = static_cast<EmitCtx*>(ctx);
                    return c->p->PushPartial(c->idx, row);
                };
                for (int step = 0; step < 32 && pos[i] < nodeInputs[side][i].size(); ++step) {
                    const DstorePxPartial& row = nodeInputs[side][i][pos[i]++];
                    if (usePreCombiner)
                        CHECK(pre[i].Add(row, emit, &ectx));
                    else
                        CHECK(pump.PushPartial(i, row));
                }
                if (pos[i] == nodeInputs[side][i].size()) {
                    if (usePreCombiner)
                        CHECK(pre[i].Flush(emit, &ectx));
                    CHECK(pump.FinishLocalSource(i, nodeInputs[side][i].size()));
                    pos[i] = nodeInputs[side][i].size() + 1;
                    --remainingLanes;
                }
            }
            CHECK(pump.PumpStep(0));
        }
        CHECK(pump.FinishAll());
        CHECK(pump.Ledger().AllComplete());
        CHECK(pump.AllOutgoingCreditAcked());
        CHECK(pump.AllIncomingCreditReturned());

        localMasks[side] = pump.Ledger().LocalMask();
        statsPerNode[side] = pump.GetStats();

        /* Verify every owned group routes uniquely to this node's target mask. */
        for (uint32_t t = 0; t < dop; ++t) {
            const uint32_t expectedTarget = static_cast<uint32_t>(side) + 2 * t;
            const DstorePxGroups& g = tables.Table(t);
            const DstorePxPartial* gr = g.Rows();
            for (uint32_t j = 0; j < g.Size(); ++j) {
                Dist::Targets mask = 0;
                CHECK(router.Route(Dist::Input::Group, 0, gr[j].key, gr[j].keyNull, mask));
                CHECK(mask == (1U << expectedTarget));
                GroupKey gk{gr[j].keyNull, gr[j].key};
                CHECK(actualPerNode[side].find(gk) == actualPerNode[side].end());
                actualPerNode[side][gk] = {gr[j].count, gr[j].sum, gr[j].hasSum};
            }
        }
        ok[side] = true;
    };

    std::thread tA(runNode, 0);
    std::thread tB(runNode, 1);
    tA.join();
    tB.join();
    CHECK(ok[0] && ok[1]);

    /* Verify strict key disjointness between Node A and Node B + exact parity with serial baseline. */
    std::map<GroupKey, GroupVal> combined = actualPerNode[0];
    for (const auto& kv : actualPerNode[1]) {
        CHECK(combined.find(kv.first) == combined.end());
        combined.emplace(kv.first, kv.second);
    }
    CHECK(combined.size() == expected.size());
    CHECK(combined == expected);
    if (outStatsA) *outStatsA = statsPerNode[0];
    if (outStatsB) *outStatsB = statsPerNode[1];
}

/* =========================================================================
 * 1. Full-duplex 2-node exchange across dop in {1,2,4,8} x owner in {A,B}
 * ========================================================================= */
void TestDopAndOwnerMatrix()
{
    for (uint32_t owner = 0; owner < 2; ++owner) {
        for (uint32_t dop : {1U, 2U, 4U, 8U}) {
            std::vector<InputRow> rows;
            rows.reserve(4096);
            const uint32_t totalLanes = 2 * dop;
            for (int i = 0; i < 4000; ++i) {
                const bool isNull = (i % 37 == 0);
                int32_t key = 0;
                if (!isNull) {
                    if (i % 41 == 0) key = INT32_MIN;
                    else if (i % 43 == 0) key = INT32_MAX;
                    else key = (i % 257) - 128;
                }
                const bool hasSum = (i % 13 != 0);
                DstorePxPartial p{};
                p.count = 1;
                p.key = key;
                p.keyNull = isNull;
                p.hasSum = hasSum;
                p.sum = hasSum ? static_cast<int64_t>((i % 97) - 48) : 0;
                rows.push_back({static_cast<uint32_t>(i % totalLanes), p});
            }
            RunGroupShuffleCase(dop, owner, 64 * 1024, 16 * 1024, rows, true);
            printf("PASS test_duplex_group owner=%c dop=%u rows=%zu\n", 'A' + owner, dop, rows.size());
        }
    }
}

/* =========================================================================
 * 2. High-cardinality: 100,000 distinct int4 keys (> 65,536 v1 cap!)
 * ========================================================================= */
void TestHighCardinality100k()
{
    for (uint32_t dop : {1U, 2U, 4U}) {
        constexpr int DISTINCT = 100000;
        const uint32_t totalLanes = 2 * dop;
        std::vector<InputRow> rows;
        rows.reserve(DISTINCT * 2);
        for (int k = 0; k < DISTINCT; ++k) {
            const int32_t key = k - 50000;
            DstorePxPartial p1{1, static_cast<int64_t>(k % 1000), key, false, true};
            DstorePxPartial p2{1, static_cast<int64_t>((k * 3) % 1000), key, false, true};
            rows.push_back({static_cast<uint32_t>(k % totalLanes), p1});
            rows.push_back({static_cast<uint32_t>((k + dop) % totalLanes), p2});
        }
        Exch::Stats stA{}, stB{};
        RunGroupShuffleCase(dop, 0, 256 * 1024, 64 * 1024, rows, true, &stA, &stB);
        CHECK(stA.sentBatches > 0 && stB.sentBatches > 0);
        printf("PASS test_high_cardinality dop=%u distinct=100000 rows=200000 "
               "A_sent=%lu/%luB B_sent=%lu/%luB\n",
            dop, static_cast<unsigned long>(stA.sentBatches), static_cast<unsigned long>(stA.sentBytes),
            static_cast<unsigned long>(stB.sentBatches), static_cast<unsigned long>(stB.sentBytes));
    }
}

/* =========================================================================
 * 3. Hotspot skew (100k INT32_MIN + 10k NULL + cold keys) under tight
 *    64 KiB credit window verifying unique ownership & DRR fairness
 * ========================================================================= */
void TestHotspotSkewAndDrrFairness()
{
    constexpr uint32_t dop = 4;
    constexpr uint32_t totalLanes = 2 * dop;
    /* Part A: GroupAgg with 100,000 hot INT32_MIN + 10,000 NULL + cold keys across all targets. */
    std::vector<InputRow> rows;
    rows.reserve(115000);
    for (int i = 0; i < 100000; ++i) {
        DstorePxPartial p{1, 1, INT32_MIN, false, true};
        rows.push_back({static_cast<uint32_t>(i % totalLanes), p});
    }
    for (int i = 0; i < 10000; ++i) {
        DstorePxPartial p{1, 2, 0, true, true};
        rows.push_back({static_cast<uint32_t>(i % totalLanes), p});
    }
    for (int i = 0; i < 5000; ++i) {
        DstorePxPartial p{1, i % 17, 1000 + i, false, true};
        rows.push_back({static_cast<uint32_t>(i % totalLanes), p});
    }
    RunGroupShuffleCase(dop, 0, 64 * 1024, 16 * 1024, rows, true);

    /* Part B: Uncombined raw-tuple hotspot storm under 64 KiB window (16 KiB/target)
     * with 4 KiB frames so the hot target fills many frames while cold targets also
     * emit batches -> verify DRR interleaves cold targets without starvation. */
    const Token probeGrant = MakeGrant(dop, 0, false, 200000);
    const Token buildGrant = MakeGrant(dop, 0, true, 200000);
    const Dist::Mapping map = {Dist::INT4_V1, Dist::Policy::InnerRepartition, dop, 1, 1};
    Dist::Router refRouter;
    CHECK(refRouter.Bind(map, map, probeGrant, &buildGrant));

    /* Find one key for each of Node B's 4 remote targets {1, 3, 5, 7}. */
    int32_t keyForTarget[8] = {};
    bool found[8] = {};
    for (int32_t k = 1; k < 100000; ++k) {
        Dist::Targets m = 0;
        CHECK(refRouter.Route(Dist::Input::Probe, 0, k, false, m));
        const uint32_t t = static_cast<uint32_t>(__builtin_ctz(m));
        if (!found[t]) {
            keyForTarget[t] = k;
            found[t] = true;
        }
    }
    for (uint32_t t = 0; t < 8; ++t)
        CHECK(found[t]);

    Dist::Targets hotMask = 0;
    CHECK(refRouter.Route(Dist::Input::Probe, 0, INT32_MIN, false, hotMask));
    const uint32_t hotTarget = static_cast<uint32_t>(__builtin_ctz(hotMask));
    /* Choose sender node as the opposite of hotTarget's owner so ALL 100k INT32_MIN go over the wire! */
    const uint32_t senderNode = 1 - (hotTarget & 1U);

    MemoryPair pair;
    std::atomic<bool> cancel(false);
    std::atomic<uint64_t> recvCounts[8];
    for (auto& c : recvCounts)
        c.store(0);
    Exch::Stats senderStats{};
    bool ok[2] = {false, false};

    auto runStorm = [&](int side) {
        const bool isQc = (side == 0);
        Dist::Router router;
        CHECK(router.Bind(map, map, probeGrant, &buildGrant));
        PairEndpoint ep = {&pair, side, isQc, &cancel, false};
        Exch::Transport tr = MakeTransport(&ep);
        Exch::Consumer cons{};
        cons.ctx = recvCounts;
        cons.onRawTuple = [](void* ctx, uint8_t, uint32_t targetLane, const Exch::RawTupleRef&) -> bool {
            auto* arr = static_cast<std::atomic<uint64_t>*>(ctx);
            arr[targetLane].fetch_add(1, std::memory_order_relaxed);
            return true;
        };
        Exch::Config cfg{};
        cfg.policy = Dist::Policy::InnerRepartition;
        cfg.input = Dist::Input::Probe;
        cfg.dataFlags = Exch::FLAG_RAW_TUPLE;
        cfg.dop = dop;
        cfg.localSlot = static_cast<uint32_t>(side);
        cfg.isQc = isQc;
        cfg.windowBytes = 64 * 1024;
        cfg.frameLimit = 4 * 1024;

        Exch::DuplexPump pump;
        CHECK(pump.Init(cfg, router, tr, cons));
        CHECK(pump.TargetWindow() == 16 * 1024);

        const uint8_t payload[24] = {0x42};
        if (static_cast<uint32_t>(side) == senderNode) {
            const uint32_t remSlot = 1 - senderNode;
            /* Push 40,000 hot INT32_MIN + 4,000 cold rows to EACH of the 3 other remote targets
             * plus 10,000 NULLs (dropped strictly) interleaved across lanes. */
            uint64_t scanned[dop] = {};
            for (int i = 0; i < 40000; ++i) {
                const uint32_t l = static_cast<uint32_t>(i % dop);
                Exch::RawTupleRef hotRow{INT32_MIN, false, sizeof(payload), payload};
                CHECK(pump.PushRawTuple(l, hotRow));
                ++scanned[l];
                if (i % 4 == 0) {
                    Exch::RawTupleRef nullRow{0, true, sizeof(payload), payload};
                    CHECK(pump.PushRawTuple(l, nullRow));
                    ++scanned[l];
                }
                if (i % 10 == 0) {
                    for (uint32_t lane = 0; lane < dop; ++lane) {
                        const uint32_t t = remSlot + 2 * lane;
                        if (t == hotTarget)
                            continue;
                        Exch::RawTupleRef coldRow{keyForTarget[t], false, sizeof(payload), payload};
                        CHECK(pump.PushRawTuple(l, coldRow));
                        ++scanned[l];
                    }
                }
            }
            for (uint32_t l = 0; l < dop; ++l)
                CHECK(pump.FinishLocalSource(l, scanned[l]));
        } else {
            for (uint32_t l = 0; l < dop; ++l)
                CHECK(pump.FinishLocalSource(l, 0));
        }
        CHECK(pump.FinishAll());
        CHECK(pump.Ledger().AllComplete());
        CHECK(pump.AllOutgoingCreditAcked());
        CHECK(pump.AllIncomingCreditReturned());
        if (static_cast<uint32_t>(side) == senderNode)
            senderStats = pump.GetStats();
        ok[side] = true;
    };

    std::thread t0(runStorm, 0);
    std::thread t1(runStorm, 1);
    t0.join();
    t1.join();
    CHECK(ok[0] && ok[1]);

    const uint32_t remSlot = 1 - senderNode;
    CHECK(recvCounts[hotTarget].load() == 40000);
    for (uint32_t lane = 0; lane < dop; ++lane) {
        const uint32_t t = remSlot + 2 * lane;
        if (t != hotTarget) {
            CHECK(recvCounts[t].load() == 4000);
            CHECK(senderStats.perTargetSentBatches[t] > 0);
        }
    }
    CHECK(senderStats.drrSwitches > 10);
    printf("PASS test_hotspot_skew_drr hot_target=%u hot_rows=40000 cold_each=4000 "
           "nulls_dropped=10000 drr_switches=%u\n",
        hotTarget, senderStats.drrSwitches);
}

/* =========================================================================
 * 4. Raw-Tuple & Broadcast Exchange Test (PX-11 InnerBroadcastBuild & InnerRepartition)
 * ========================================================================= */
struct JoinRow {
    uint32_t globalSrc;
    uint32_t id;
    int32_t key;
    bool isNull;
    std::vector<uint8_t> payload;
};

void RunJoinExchangeCase(Dist::Policy policy, uint32_t dop, uint32_t owner)
{
    const uint32_t totalLanes = 2 * dop;
    std::vector<JoinRow> buildRows, probeRows;
    for (uint32_t i = 0; i < 600; ++i) {
        const bool isNull = (i % 17 == 0);
        const int32_t key = isNull ? 0 : static_cast<int32_t>((i % 41) - 20);
        std::vector<uint8_t> payload(4 + (i % 19), static_cast<uint8_t>(i & 0xFF));
        Wire::Put(payload.data(), i, 4); // embed row ID in payload
        buildRows.push_back({i % totalLanes, i, key, isNull, std::move(payload)});
    }
    for (uint32_t i = 0; i < 900; ++i) {
        const bool isNull = (i % 19 == 0);
        const int32_t key = isNull ? 0 : static_cast<int32_t>((i % 47) - 22);
        std::vector<uint8_t> payload(4 + (i % 13), static_cast<uint8_t>((i * 3) & 0xFF));
        Wire::Put(payload.data(), i, 4);
        probeRows.push_back({(i + dop) % totalLanes, i, key, isNull, std::move(payload)});
    }

    /* Serial inner join baseline (strict NULL semantics). */
    std::vector<std::pair<uint32_t, uint32_t>> expected;
    for (const auto& p : probeRows) {
        if (p.isNull) continue;
        for (const auto& b : buildRows) {
            if (!b.isNull && p.key == b.key)
                expected.emplace_back(p.id, b.id);
        }
    }
    std::sort(expected.begin(), expected.end());

    const Token probeGrant = MakeGrant(dop, owner, false, probeRows.size());
    const Token buildGrant = MakeGrant(dop, owner, true, buildRows.size());
    const Dist::Mapping map = {Dist::INT4_V1, policy, static_cast<uint8_t>(dop), 1, 1};

    /* Per-target hash build tables across all 2*dop targets, owned by node (t & 1). */
    std::vector<std::multimap<int32_t, uint32_t>> hashTables(totalLanes);
    std::vector<std::pair<uint32_t, uint32_t>> matchesPerNode[2];
    Exch::Stats buildStats[2] = {};
    Exch::Stats probeStats[2] = {};
    MemoryPair pair;
    std::atomic<bool> cancel(false);
    bool ok[2] = {false, false};

    auto runNode = [&](int side) {
        const bool isQc = (static_cast<uint32_t>(side) == owner);
        Dist::Router router;
        CHECK(router.Bind(map, map, probeGrant, &buildGrant));
        PairEndpoint ep = {&pair, side, isQc, &cancel, false};
        Exch::Transport tr = MakeTransport(&ep);

        /* Phase 1: Exchange Build input (repartition or broadcast). */
        {
            Exch::Consumer cons{};
            cons.ctx = &hashTables;
            cons.onRawTuple = [](void* ctx, uint8_t inputKind, uint32_t targetLane,
                const Exch::RawTupleRef& row) -> bool {
                CHECK(inputKind == static_cast<uint8_t>(Dist::Input::Build));
                CHECK(!row.isNull && row.len >= 4);
                const uint32_t id = static_cast<uint32_t>(Wire::Get(row.data, 4));
                (*static_cast<std::vector<std::multimap<int32_t, uint32_t>>*>(ctx))[targetLane]
                    .emplace(row.key, id);
                return true;
            };
            Exch::Config cfg{};
            cfg.policy = policy;
            cfg.input = Dist::Input::Build;
            cfg.dataFlags = Exch::FLAG_RAW_TUPLE;
            cfg.dop = dop;
            cfg.localSlot = static_cast<uint32_t>(side);
            cfg.isQc = isQc;
            cfg.windowBytes = 64 * 1024;
            cfg.frameLimit = 4 * 1024;

            Exch::DuplexPump pump;
            CHECK(pump.Init(cfg, router, tr, cons));
            uint64_t scanned[Exch::MAX_LOCAL_SOURCES] = {};
            for (const auto& b : buildRows) {
                const bool toQc = b.globalSrc < dop;
                const int bSide = toQc ? static_cast<int>(owner) : static_cast<int>(1 - owner);
                if (bSide != side) continue;
                const uint32_t l = b.globalSrc % dop;
                Exch::RawTupleRef ref{b.key, b.isNull, static_cast<uint16_t>(b.payload.size()), b.payload.data()};
                CHECK(pump.PushRawTuple(l, ref));
                ++scanned[l];
            }
            for (uint32_t l = 0; l < dop; ++l)
                CHECK(pump.FinishLocalSource(l, scanned[l]));
            CHECK(pump.FinishAll());
            CHECK(pump.Ledger().AllComplete());
            buildStats[side] = pump.GetStats();
        }

        /* Phase 2: Exchange Probe input (local-only for Broadcast, full shuffle for Repartition). */
        {
            struct ProbeCtx {
                std::vector<std::multimap<int32_t, uint32_t>>* tables;
                std::vector<std::pair<uint32_t, uint32_t>>* out;
            } pctx = {&hashTables, &matchesPerNode[side]};
            Exch::Consumer cons{};
            cons.ctx = &pctx;
            cons.onRawTuple = [](void* ctx, uint8_t inputKind, uint32_t targetLane,
                const Exch::RawTupleRef& row) -> bool {
                CHECK(inputKind == static_cast<uint8_t>(Dist::Input::Probe));
                CHECK(!row.isNull && row.len >= 4);
                auto* c = static_cast<ProbeCtx*>(ctx);
                const uint32_t pid = static_cast<uint32_t>(Wire::Get(row.data, 4));
                auto range = (*c->tables)[targetLane].equal_range(row.key);
                for (auto it = range.first; it != range.second; ++it)
                    c->out->emplace_back(pid, it->second);
                return true;
            };
            Exch::Config cfg{};
            cfg.policy = policy;
            cfg.input = Dist::Input::Probe;
            cfg.dataFlags = Exch::FLAG_RAW_TUPLE;
            cfg.dop = dop;
            cfg.localSlot = static_cast<uint32_t>(side);
            cfg.isQc = isQc;
            cfg.windowBytes = 64 * 1024;
            cfg.frameLimit = 4 * 1024;

            Exch::DuplexPump pump;
            CHECK(pump.Init(cfg, router, tr, cons));
            uint64_t scanned[Exch::MAX_LOCAL_SOURCES] = {};
            for (const auto& p : probeRows) {
                const bool toQc = p.globalSrc < dop;
                const int pSide = toQc ? static_cast<int>(owner) : static_cast<int>(1 - owner);
                if (pSide != side) continue;
                const uint32_t l = p.globalSrc % dop;
                Exch::RawTupleRef ref{p.key, p.isNull, static_cast<uint16_t>(p.payload.size()), p.payload.data()};
                CHECK(pump.PushRawTuple(l, ref));
                ++scanned[l];
            }
            for (uint32_t l = 0; l < dop; ++l)
                CHECK(pump.FinishLocalSource(l, scanned[l]));
            CHECK(pump.FinishAll());
            CHECK(pump.Ledger().AllComplete());
            probeStats[side] = pump.GetStats();
        }
        ok[side] = true;
    };

    std::thread t0(runNode, 0);
    std::thread t1(runNode, 1);
    t0.join();
    t1.join();
    CHECK(ok[0] && ok[1]);

    if (policy == Dist::Policy::InnerBroadcastBuild) {
        /* Probe stays 100% local (zero network batches). */
        CHECK(probeStats[0].sentBatches == 0 && probeStats[1].sentBatches == 0);
        if (dop >= 2) {
            /* Build uses single remote broadcast slot, zero unicast remote batches! */
            CHECK(buildStats[0].perTargetSentBatches[Exch::BROADCAST_SLOT] > 0);
            CHECK(buildStats[1].perTargetSentBatches[Exch::BROADCAST_SLOT] > 0);
            for (uint32_t t = 0; t < Exch::MAX_TARGETS; ++t) {
                CHECK(buildStats[0].perTargetSentBatches[t] == 0);
                CHECK(buildStats[1].perTargetSentBatches[t] == 0);
            }
        }
    }

    std::vector<std::pair<uint32_t, uint32_t>> actual = matchesPerNode[0];
    actual.insert(actual.end(), matchesPerNode[1].begin(), matchesPerNode[1].end());
    std::sort(actual.begin(), actual.end());
    CHECK(actual == expected);
}

void TestRawTupleAndBroadcast()
{
    for (uint32_t owner = 0; owner < 2; ++owner) {
        for (uint32_t dop : {1U, 2U, 4U, 8U}) {
            RunJoinExchangeCase(Dist::Policy::InnerBroadcastBuild, dop, owner);
            if (dop <= 4)
                RunJoinExchangeCase(Dist::Policy::InnerRepartition, dop, owner);
        }
    }
    printf("PASS test_raw_tuple_and_broadcast broadcast_cases=8 repartition_cases=6 strict_null_drop=1\n");
}

/* =========================================================================
 * 5. Fault Injection & Mid-Flight Cancellation Cleanup (Zero ASan leaks!)
 * ========================================================================= */
void TestFaultInjectionAndCancel()
{
    /* 5A: Direct EosLedger fault injection (out-of-order batchSeq, dup EOS,
     * DATA after EOS, counter mismatches, inconsistent remote scannedRows). */
    Exch::EosLedger ledger;
    CHECK(ledger.Init(2, 0, true)); // Node A QC: local src {0,1}, remote src {2,3}, local dst {0,2}, remote dst {1,3}
    CHECK(!ledger.OnRecvData(2, 1U << 0, 1, 1, 100)); // out-of-order batchSeq (expected 0)
    CHECK(!ledger.OnRecvData(0, 1U << 0, 0, 1, 100)); // local src rejected as incoming
    CHECK(!ledger.OnRecvData(2, 1U << 1, 0, 1, 100)); // remote dst rejected as incoming
    CHECK(ledger.OnRecvData(2, 1U << 0, 0, 5, 128));
    CHECK(!ledger.OnRecvData(2, 1U << 0, 0, 5, 128)); // duplicate batchSeq 0
    CHECK(!ledger.OnRecvData(2, 1U << 0, 2, 5, 128)); // skipped batchSeq 1
    CHECK(ledger.OnRecvData(2, 1U << 0, 1, 3, 96));

    /* EOS counter mismatch rejections. */
    CHECK(!ledger.OnRecvEos(2, 0, 100, 1, 8, 224)); // wrong batches (expected 2)
    CHECK(!ledger.OnRecvEos(2, 0, 100, 2, 7, 224)); // wrong rows (expected 8)
    CHECK(!ledger.OnRecvEos(2, 0, 100, 2, 8, 225)); // wrong bytes (expected 224)
    CHECK(ledger.OnRecvEos(2, 0, 100, 2, 8, 224));
    /* Duplicate EOS rejected. */
    CHECK(!ledger.OnRecvEos(2, 0, 100, 2, 8, 224));
    /* DATA after EOS rejected. */
    CHECK(!ledger.OnRecvData(2, 1U << 0, 2, 1, 64));
    /* Inconsistent scannedRows from same remote source 2 to local target 2 rejected. */
    CHECK(!ledger.OnRecvEos(2, 2, 101, 0, 0, 0));
    CHECK(ledger.OnRecvEos(2, 2, 100, 0, 0, 0));

    /* 5B: TargetCredit fault injection. */
    Exch::TargetCredit tc{};
    tc.Init(64 * 1024, 16 * 1024);
    CHECK(tc.OnSend(16 * 1024));
    CHECK(!tc.OnCredit(16 * 1024 + 1)); // exceeds sentBytes
    CHECK(tc.OnCredit(8 * 1024));
    CHECK(!tc.OnCredit(8 * 1024 - 1));  // backwards credit

    /* 5C: Wire-level DuplexPump fault injection via scripted frames. */
    const DstorePxPlan plan = MakeGroupPlan();
    const Token grant = MakeGrant(2, 0, false, 1000);
    const Dist::Mapping map = {Dist::INT4_V1, Dist::Policy::Group, 2, 1, 0};
    Dist::Router router;
    CHECK(router.Bind(map, map, grant));

    auto runInjectedFrame = [&](uint8_t ver, uint8_t op, const std::vector<uint8_t>& body) -> bool {
        struct SingleFrameCtx {
            uint8_t ver, op;
            std::vector<uint8_t> body;
            bool delivered = false;
        } fctx{ver, op, body, false};
        Exch::PartitionAggTables tables;
        CHECK(tables.Init(plan, 2, 0, 1000));
        Exch::Transport tr{};
        tr.ctx = &fctx;
        tr.sendExt = [](void*, uint8_t, const void*, uint32_t, bool) { return true; };
        tr.tryRecvAny = [](void* ctx, uint8_t* v, uint8_t* o, void* buf, uint32_t cap, uint32_t* sz, uint32_t) -> int {
            auto* c = static_cast<SingleFrameCtx*>(ctx);
            if (c->delivered) return 0;
            c->delivered = true;
            *v = c->ver;
            *o = c->op;
            *sz = static_cast<uint32_t>(c->body.size());
            if (*sz > 0 && *sz <= cap)
                memcpy(buf, c->body.data(), *sz);
            return 1;
        };
        Exch::Consumer cons{};
        cons.ctx = &tables;
        cons.onPartial = [](void* ctx, uint8_t, uint32_t t, const DstorePxPartial& r) {
            return static_cast<Exch::PartitionAggTables*>(ctx)->MergeForTarget(t, r);
        };
        Exch::Config cfg{Dist::Policy::Group, Dist::Input::Group, Exch::FLAG_PARTIAL_AGG,
            2, 0, true, 64 * 1024, 16 * 1024};
        Exch::DuplexPump pump;
        CHECK(pump.Init(cfg, router, tr, cons));
        return pump.PumpStep(0);
    };

    /* Bad batchSeq=1 on first EXT_XCHG_DATA frame. */
    std::vector<uint8_t> badSeq(Exch::XCHG_DATA_HDR + Exch::PARTIAL_ROW_BYTES, 0);
    Exch::DataHeader dh{static_cast<uint8_t>(Dist::Input::Group), 2, Exch::FLAG_PARTIAL_AGG, 1U << 0, 1, 1};
    Exch::EncodeDataHeader(badSeq.data(), dh);
    DstorePxPartial sample{1, 10, 5, false, true};
    CHECK(Exch::EncodePartialRow(badSeq.data() + Exch::XCHG_DATA_HDR, sample));
    CHECK(!runInjectedFrame(ExtWire::EXT_VERSION, ExtWire::EXT_XCHG_DATA, badSeq));

    /* Multi-bit dstMask on Group policy rejected. */
    dh.batchSeq = 0;
    dh.dstMask = (1U << 0) | (1U << 2);
    Exch::EncodeDataHeader(badSeq.data(), dh);
    CHECK(!runInjectedFrame(ExtWire::EXT_VERSION, ExtWire::EXT_XCHG_DATA, badSeq));

    /* Corrupt partial row flag bits rejected. */
    dh.dstMask = 1U << 0;
    Exch::EncodeDataHeader(badSeq.data(), dh);
    badSeq[Exch::XCHG_DATA_HDR + 4] = 0x80; // invalid flag bit
    CHECK(!runInjectedFrame(ExtWire::EXT_VERSION, ExtWire::EXT_XCHG_DATA, badSeq));

    /* Wrong inputKind on EXT_XCHG_CREDIT rejected. */
    std::vector<uint8_t> badCr(ExtWire::EXT_CREDIT_BYTES, 0);
    ExtWire::EncodeExtCredit(badCr.data(), 1, static_cast<uint8_t>(Dist::Input::Build), 0);
    CHECK(!runInjectedFrame(ExtWire::EXT_VERSION, ExtWire::EXT_XCHG_CREDIT, badCr));

    /* 5D: Mid-flight cancellation on live 2-thread exchange (zero ASan leaks!). */
    {
        MemoryPair pair;
        std::atomic<bool> cancel(false);
        std::atomic<int> batchesSeen(0);
        bool aborted[2] = {false, false};

        auto runCancelSide = [&](int side) {
            const bool isQc = (side == 0);
            Exch::PartitionAggTables tables;
            CHECK(tables.Init(plan, 2, static_cast<uint32_t>(side), 200000));
            PairEndpoint ep = {&pair, side, isQc, &cancel, false};
            Exch::Transport tr = MakeTransport(&ep);
            Exch::Consumer cons{};
            cons.ctx = &tables;
            cons.onPartial = [](void* ctx, uint8_t, uint32_t t, const DstorePxPartial& r) {
                return static_cast<Exch::PartitionAggTables*>(ctx)->MergeForTarget(t, r);
            };
            cons.onV1Frame = [](void*, uint8_t ver, uint8_t op, const uint8_t*, uint32_t, bool) -> bool {
                return !(ver == Wire::TRIAL_VERSION && op == Wire::CANCEL);
            };
            Exch::Config cfg{Dist::Policy::Group, Dist::Input::Group, Exch::FLAG_PARTIAL_AGG,
                2, static_cast<uint32_t>(side), isQc, 64 * 1024, 4 * 1024};
            Exch::DuplexPump pump;
            CHECK(pump.Init(cfg, router, tr, cons));

            bool failed = false;
            for (int i = 0; i < 50000; ++i) {
                DstorePxPartial p{1, i, i + side * 100000, false, true};
                if (!pump.PushPartial(static_cast<uint32_t>(i & 1), p)) {
                    failed = true;
                    break;
                }
                if (side == 0 && pump.GetStats().sentBatches >= 3) {
                    /* Inject v1 CANCEL on CONTROL and flip cancel flag mid-flight. */
                    uint8_t cbuf[Wire::CANCEL_BYTES];
                    Wire::EncodeCancel(cbuf, grant.nonce, 1);
                    pair.SendFrame(0, Wire::TRIAL_VERSION, Wire::CANCEL, Wire::CONTROL, cbuf, sizeof(cbuf));
                    cancel.store(true, std::memory_order_release);
                    pair.CloseSide(0);
                    failed = true;
                    break;
                }
                if (pump.GetStats().recvBatches > 0)
                    batchesSeen.fetch_add(1, std::memory_order_relaxed);
            }
            if (!failed) {
                for (uint32_t l = 0; l < 2; ++l) {
                    if (!pump.FinishLocalSource(l, 25000)) {
                        failed = true;
                        break;
                    }
                }
                if (!failed && !pump.FinishAll())
                    failed = true;
            }
            pump.Destroy();
            tables.Destroy();
            aborted[side] = failed;
        };

        std::thread t0(runCancelSide, 0);
        std::thread t1(runCancelSide, 1);
        t0.join();
        t1.join();
        CHECK(aborted[0] && aborted[1]);
    }

    printf("PASS test_fault_injection_and_cancel ledger_checks=11 wire_faults=4 midflight_cancel=1\n");
}
} // namespace

int main()
{
    TestExtWire();
    TestDopAndOwnerMatrix();
    TestHighCardinality100k();
    TestHotspotSkewAndDrrFairness();
    TestRawTupleAndBroadcast();
    TestFaultInjectionAndCancel();
    printf("ALL PX-10 EXCHANGE TESTS PASSED\n");
    return 0;
}
