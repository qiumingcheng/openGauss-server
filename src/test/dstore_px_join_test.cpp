/* SPDX-License-Identifier: MulanPSL-2.0
 * Offline Release + ASan/UBSan test suite for PX-11 Same-Root Multi-Table
 * Equi-Inner Join (Dual-Redistribute & Small-Table Broadcast).
 */
#ifdef NDEBUG
#undef NDEBUG
#endif
#include "postgres.h"
#include "executor/dstore_px_join.h"
#include "control/dstore_native_catalog_v3.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {
namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
namespace Exch = DstorePxExchange;
namespace Dist = DstorePxDistribution;
namespace Join = DstorePxJoin;
using DstorePx::Token;

#define CHECK(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "FAIL at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        abort(); \
    } \
} while (0)

static int g_testsRun = 0;

struct TestRow {
    int32_t key;
    bool isNull;
    bool passedFilter;
    std::vector<uint8_t> payload;
};

static std::vector<uint8_t> MakePayload(char tag, int32_t key, uint32_t seq, size_t varLen)
{
    /* Simulates variable-length V3 row bytes (int4 + int8 + bool + varchar/text). */
    std::vector<uint8_t> buf(16 + varLen);
    buf[0] = static_cast<uint8_t>(tag);
    buf[1] = static_cast<uint8_t>(seq & 1U); /* simulated bool */
    Wire::Put(buf.data() + 2, static_cast<uint32_t>(key), 4);
    Wire::Put(buf.data() + 6, static_cast<uint64_t>(seq) * 0x100000001ULL + 7ULL, 8); /* simulated int8 */
    Wire::Put(buf.data() + 14, static_cast<uint16_t>(varLen), 2);
    for (size_t i = 0; i < varLen; ++i)
        buf[16 + i] = static_cast<uint8_t>('a' + ((seq + i * 7U + static_cast<uint32_t>(key)) % 26U));
    return buf;
}

static Token MakeGrant(unsigned dop, unsigned owner, bool isBuild, uint64_t upperRows, uint64_t gen = 42)
{
    Token t = {};
    t.version = DstorePx::VERSION;
    t.execution = 777;
    t.nonce = isBuild ? 0x2002ULL : 0x1001ULL;
    t.slot = isBuild ? 4U : 3U;
    t.memberEpoch = 9;
    t.owner = owner;
    t.root = {11, 22, gen, 44, 55, 66, 77, 88, 99};
    t.schema.db = 16384;
    t.schema.rel = isBuild ? 20002U : 20001U;
    t.schema.digest[0] = 0xabcdef01ULL;
    t.schema.digest[1] = 0x12345678ULL;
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

/* =========================================================================
 * Full-duplex 2-node in-memory libcomm transport with real 24-byte 0x82/0x83
 * headers, FeedDual framing, 8 KiB chunking, and CONTROL-over-BULK priority.
 * ========================================================================= */
struct MemoryPair {
    struct Pipe {
        std::deque<std::vector<uint8_t>> chunks[Wire::LANES];
        uint64_t sendSeq[Wire::LANES] = {0, 0};
        Wire::FrameCursor cursor[Wire::LANES] = {};
        std::vector<uint8_t> body[Wire::LANES];
        bool closed = false;
    };

    std::mutex mu;
    std::condition_variable cv;
    Pipe toPeer[2]; /* 0 = QC->Part, 1 = Part->QC */
    uint64_t execId = 777;
    uint32_t chunkSize = 8192;
    std::atomic<bool> failed{false};

    void CloseSide(int side)
    {
        std::lock_guard<std::mutex> lk(mu);
        toPeer[side].closed = true;
        cv.notify_all();
    }

    void AbortBoth()
    {
        failed.store(true, std::memory_order_release);
        std::lock_guard<std::mutex> lk(mu);
        toPeer[0].closed = true;
        toPeer[1].closed = true;
        cv.notify_all();
    }

    bool SendFrame(int side, bool isQc, uint8_t version, uint8_t op, const void* data, uint32_t len)
    {
        Wire::Lane lane = (version == ExtWire::EXT_VERSION)
            ? ExtWire::ExtStream(op)
            : Wire::Stream(op, isQc);
        CHECK(lane < Wire::LANES);
        std::lock_guard<std::mutex> lk(mu);
        if (failed.load(std::memory_order_acquire) || toPeer[side].closed)
            return false;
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
        return true;
    }

    bool TryPopLocked(int side, bool isQc, uint8_t* version, uint8_t* op,
        void* buf, uint32_t cap, uint32_t* size, bool* errOut)
    {
        Pipe& p = toPeer[1 - side];
        const bool fromQc = !isQc;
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
                *version = cur.header[2];
                *op = cur.header[3];
                *size = cur.length;
                if (cur.length > 0)
                    memcpy(buf, p.body[i].data(), cur.length);
                p.body[i].clear();
                ++cur.seq;
                cur.used = 0;
                cur.length = 0;
                return true;
            }
        }
        return false;
    }

    int TryRecvAny(int side, bool isQc, uint8_t* version, uint8_t* op,
        void* buf, uint32_t cap, uint32_t* size, uint32_t waitMs)
    {
        std::unique_lock<std::mutex> lk(mu);
        auto checkReady = [&]() -> int {
            bool err = false;
            if (TryPopLocked(side, isQc, version, op, buf, cap, size, &err))
                return 1;
            if (err)
                return -1;
            if (failed.load(std::memory_order_acquire) || toPeer[1 - side].closed)
                return -1;
            return 0;
        };
        int rc = checkReady();
        if (rc != 0 || waitMs == 0)
            return rc;
        cv.wait_for(lk, std::chrono::milliseconds(waitMs), [&]() {
            return failed.load(std::memory_order_acquire) || toPeer[1 - side].closed ||
                !toPeer[1 - side].chunks[Wire::CONTROL].empty() ||
                !toPeer[1 - side].chunks[Wire::BULK].empty() ||
                toPeer[1 - side].cursor[Wire::CONTROL].Complete() ||
                toPeer[1 - side].cursor[Wire::BULK].Complete();
        });
        return checkReady();
    }
};

struct VecSource {
    std::vector<std::vector<TestRow>> lanes;
    std::vector<size_t> pos;
    uint32_t delayUsPerRow = 0;
    std::atomic<bool>* cancelAfterFlag = nullptr;
    uint64_t cancelAfterRows = UINT64_MAX;
    uint64_t yielded = 0;

    void Reset(uint32_t dop)
    {
        lanes.assign(dop, {});
        pos.assign(dop, 0);
        yielded = 0;
    }

    static int Poll(void* raw, uint32_t laneIdx, bool* eof, bool* passed, Exch::RawTupleRef* outRow)
    {
        auto* s = static_cast<VecSource*>(raw);
        if (s->delayUsPerRow > 0)
            std::this_thread::sleep_for(std::chrono::microseconds(s->delayUsPerRow));
        if (s->pos[laneIdx] >= s->lanes[laneIdx].size()) {
            *eof = true;
            return 1;
        }
        const TestRow& r = s->lanes[laneIdx][s->pos[laneIdx]++];
        ++s->yielded;
        if (s->cancelAfterFlag && s->yielded >= s->cancelAfterRows)
            s->cancelAfterFlag->store(true, std::memory_order_release);
        *eof = false;
        *passed = r.passedFilter;
        if (r.passedFilter) {
            outRow->key = r.isNull ? 0 : r.key;
            outRow->isNull = r.isNull;
            outRow->len = r.isNull ? 0 : static_cast<uint16_t>(r.payload.size());
            outRow->data = (r.isNull || r.payload.empty()) ? nullptr : r.payload.data();
        }
        return 1;
    }
};

using PairMultiset = std::map<std::pair<std::string, std::string>, uint64_t>;

static PairMultiset ComputeSerialReference(const std::vector<TestRow>& probeRows,
    const std::vector<TestRow>& buildRows, uint64_t* expectedProbeNull, uint64_t* expectedBuildNull,
    uint64_t* expectedBuildNonNull)
{
    PairMultiset ref;
    uint64_t pNull = 0;
    uint64_t bNull = 0;
    uint64_t bNonNull = 0;
    std::vector<const TestRow*> validBuild;
    for (const auto& b : buildRows) {
        if (!b.passedFilter)
            continue;
        if (b.isNull) {
            ++bNull;
            continue;
        }
        ++bNonNull;
        validBuild.push_back(&b);
    }
    for (const auto& p : probeRows) {
        if (!p.passedFilter)
            continue;
        if (p.isNull) {
            ++pNull;
            continue;
        }
        std::string ps(reinterpret_cast<const char*>(p.payload.data()), p.payload.size());
        for (const TestRow* b : validBuild) {
            if (p.key == b->key) {
                std::string bs(reinterpret_cast<const char*>(b->payload.data()), b->payload.size());
                ++ref[{ps, bs}];
            }
        }
    }
    if (expectedProbeNull)
        *expectedProbeNull = pNull;
    if (expectedBuildNull)
        *expectedBuildNull = bNull;
    if (expectedBuildNonNull)
        *expectedBuildNonNull = bNonNull;
    return ref;
}

static PairMultiset ExtractStoreMultiset(const Join::MatchedPairStore& store)
{
    PairMultiset out;
    auto cur = store.Begin();
    const uint8_t* pData = nullptr;
    const uint8_t* bData = nullptr;
    uint16_t pLen = 0;
    uint16_t bLen = 0;
    uint64_t count = 0;
    while (store.Next(&cur, &pData, &pLen, &bData, &bLen)) {
        std::string ps(reinterpret_cast<const char*>(pData), pLen);
        std::string bs(reinterpret_cast<const char*>(bData), bLen);
        ++out[{ps, bs}];
        ++count;
    }
    CHECK(count == store.PairCount());
    return out;
}

struct RunResult {
    bool qcOk = false;
    bool partOk = false;
    const char* qcErr = nullptr;
    const char* partErr = nullptr;
    Join::JoinMetrics qcMetrics = {};
    Join::JoinMetrics partMetrics = {};
    PairMultiset matched;
    uint64_t matchedCount = 0;
};

static RunResult ExecuteTwoNodeJoin(Dist::Policy policy, uint32_t dop, uint32_t owner,
    const std::vector<TestRow>& probeRows, const std::vector<TestRow>& buildRows,
    uint32_t windowBytes = 128 * 1024, uint32_t frameLimit = 16 * 1024,
    size_t maxBuildBytes = Join::DEFAULT_MAX_BUILD_BYTES,
    size_t maxMatchedBytes = Join::DEFAULT_MAX_MATCHED_BYTES,
    uint32_t qcBuildDelayUs = 0, uint32_t partBuildDelayUs = 0,
    std::atomic<bool>* externalCancel = nullptr,
    uint64_t cancelBuildAt = UINT64_MAX, uint64_t cancelProbeAt = UINT64_MAX)
{
    const Token probeGrant = MakeGrant(dop, owner, false, probeRows.size(), 900 + dop);
    const Token buildGrant = MakeGrant(dop, owner, true, buildRows.size(), 900 + dop);
    const Dist::Mapping map = {Dist::INT4_V1, policy, static_cast<uint8_t>(dop), 1, 1};
    Dist::Router router;
    CHECK(router.Bind(map, map, probeGrant, &buildGrant));

    /* Partition rows across 2*dop source lanes (0..dop-1 on QC, dop..2*dop-1 on Participant).
     * Intentionally place matching rows across opposite nodes to force remote transfer. */
    VecSource qcBuild, partBuild, qcProbe, partProbe;
    qcBuild.Reset(dop);
    partBuild.Reset(dop);
    qcProbe.Reset(dop);
    partProbe.Reset(dop);
    qcBuild.delayUsPerRow = qcBuildDelayUs;
    partBuild.delayUsPerRow = partBuildDelayUs;
    if (externalCancel && cancelBuildAt != UINT64_MAX) {
        qcBuild.cancelAfterFlag = externalCancel;
        qcBuild.cancelAfterRows = cancelBuildAt;
    }
    if (externalCancel && cancelProbeAt != UINT64_MAX) {
        qcProbe.cancelAfterFlag = externalCancel;
        qcProbe.cancelAfterRows = cancelProbeAt;
    }

    for (size_t i = 0; i < buildRows.size(); ++i) {
        const uint32_t src = static_cast<uint32_t>(i % (2 * dop));
        if (src < dop)
            qcBuild.lanes[src].push_back(buildRows[i]);
        else
            partBuild.lanes[src - dop].push_back(buildRows[i]);
    }
    for (size_t i = 0; i < probeRows.size(); ++i) {
        /* Shift source lane by dop so probe rows start on opposite node from build rows! */
        const uint32_t src = static_cast<uint32_t>((i + dop) % (2 * dop));
        if (src < dop)
            qcProbe.lanes[src].push_back(probeRows[i]);
        else
            partProbe.lanes[src - dop].push_back(probeRows[i]);
    }

    MemoryPair pair;
    std::atomic<bool> localCancel{false};
    std::atomic<bool>* cancelFlag = externalCancel ? externalCancel : &localCancel;

    struct EndpointCtx {
        MemoryPair* pair;
        int side;
        bool isQc;
        std::atomic<bool>* cancelFlag;
    };
    EndpointCtx qcCtx = {&pair, 0, true, cancelFlag};
    EndpointCtx partCtx = {&pair, 1, false, cancelFlag};

    auto makeWire = [](EndpointCtx* ctx) -> Join::JoinWireIO {
        Join::JoinWireIO w{};
        w.ctx = ctx;
        w.sendExt = [](void* raw, uint8_t extOp, const void* body, uint32_t size, bool) -> bool {
            auto* c = static_cast<EndpointCtx*>(raw);
            return c->pair->SendFrame(c->side, c->isQc, ExtWire::EXT_VERSION, extOp, body, size);
        };
        w.sendV1 = [](void* raw, uint8_t op, const void* body, uint32_t size, bool) -> bool {
            auto* c = static_cast<EndpointCtx*>(raw);
            return c->pair->SendFrame(c->side, c->isQc, Wire::TRIAL_VERSION, op, body, size);
        };
        w.tryRecvAny = [](void* raw, uint8_t* ver, uint8_t* op, void* buf, uint32_t cap,
            uint32_t* size, uint32_t waitMs) -> int {
            auto* c = static_cast<EndpointCtx*>(raw);
            return c->pair->TryRecvAny(c->side, c->isQc, ver, op, buf, cap, size, waitMs);
        };
        w.isCancelled = [](void* raw) -> bool {
            auto* c = static_cast<EndpointCtx*>(raw);
            return c->cancelFlag->load(std::memory_order_acquire);
        };
        return w;
    };

    Join::JoinNodeConfig qcCfg{};
    qcCfg.policy = policy;
    qcCfg.dop = dop;
    qcCfg.localSlot = owner;
    qcCfg.isQc = true;
    qcCfg.windowBytes = windowBytes;
    qcCfg.frameLimit = frameLimit;
    qcCfg.probeGrant = probeGrant;
    qcCfg.buildGrant = buildGrant;
    qcCfg.maxBuildBytes = maxBuildBytes;
    qcCfg.maxMatchedBytes = maxMatchedBytes;

    Join::JoinNodeConfig partCfg = qcCfg;
    partCfg.localSlot = 1U - owner;
    partCfg.isQc = false;

    RunResult res;
    Join::MatchedPairStore qcStore;
    Join::MatchedPairStore partStore;

    std::thread partThread([&]() {
        Join::JoinRowSource bs = {&partBuild, VecSource::Poll, nullptr, nullptr};
        Join::JoinRowSource ps = {&partProbe, VecSource::Poll, nullptr, nullptr};
        res.partOk = Join::RunJoinNode(partCfg, router, makeWire(&partCtx), bs, ps,
            &partStore, &res.partMetrics, &res.partErr);
        if (!res.partOk)
            pair.AbortBoth();
        else
            pair.CloseSide(1);
    });

    {
        Join::JoinRowSource bs = {&qcBuild, VecSource::Poll, nullptr, nullptr};
        Join::JoinRowSource ps = {&qcProbe, VecSource::Poll, nullptr, nullptr};
        res.qcOk = Join::RunJoinNode(qcCfg, router, makeWire(&qcCtx), bs, ps,
            &qcStore, &res.qcMetrics, &res.qcErr);
        if (!res.qcOk)
            pair.AbortBoth();
        else
            pair.CloseSide(0);
    }

    partThread.join();
    if (res.qcOk) {
        res.matched = ExtractStoreMultiset(qcStore);
        res.matchedCount = qcStore.PairCount();
    }
    return res;
}

/* =========================================================================
 * Test 1: PartitionBuildTables & MatchedPairStore & Wire Codec Unit Tests
 * ========================================================================= */
static void TestUnitComponents()
{
    ++g_testsRun;
    /* Wire codecs */
    uint8_t dh[Join::JOIN_DATA_HDR_BYTES];
    Join::EncodeJoinDataHeader(dh, 42, 1024);
    uint32_t pc = 0, pb = 0;
    CHECK(Join::DecodeJoinDataHeader(dh, Join::JOIN_DATA_HDR_BYTES + 1024, &pc, &pb));
    CHECK(pc == 42 && pb == 1024);
    CHECK(!Join::DecodeJoinDataHeader(dh, Join::JOIN_DATA_HDR_BYTES + 1023, &pc, &pb));
    dh[0] ^= 0xFF;
    CHECK(!Join::DecodeJoinDataHeader(dh, Join::JOIN_DATA_HDR_BYTES + 1024, &pc, &pb));

    Join::JoinSummary s = {100, 95, 380, 5, 7, 1234, 48, 48};
    uint8_t sb[Join::JOIN_SUMMARY_BYTES];
    Join::EncodeJoinSummary(sb, s);
    Join::JoinSummary s2{};
    CHECK(Join::DecodeJoinSummary(sb, sizeof(sb), &s2));
    CHECK(s2.remoteBuildScanned == 100 && s2.remoteBuildNonNull == 95 &&
          s2.remoteBuildInserted == 380 && s2.remoteBuildNullDropped == 5 &&
          s2.remoteProbeNullDropped == 7 && s2.remoteMatchedPairs == 1234 &&
          s2.remoteBuildEosDone == 48 && s2.remoteProbeEosDone == 48);
    CHECK(!Join::DecodeJoinSummary(sb, sizeof(sb) - 1, &s2));

    /* PartitionBuildTables: duplicate keys, extremes, rehash, wrong target rejection */
    Join::PartitionBuildTables bt;
    CHECK(bt.Init(4, 0, 1024 * 1024));
    CHECK(!bt.Insert(1, 10, nullptr, 0)); /* target 1 belongs to slot 1, not slot 0 */
    const int32_t extremes[] = {INT32_MIN, INT32_MAX, 0, -1, 1, 42};
    for (int32_t k : extremes) {
        for (uint32_t rep = 0; rep < 5; ++rep) {
            auto p = MakePayload('B', k, rep, 12 + rep * 3);
            CHECK(bt.Insert(0, k, p.data(), static_cast<uint16_t>(p.size())));
        }
    }
    CHECK(bt.TotalInserted() == 30);
    for (int32_t k : extremes) {
        uint32_t hits = 0;
        CHECK(bt.Probe(0, k, [](void* ctx, const uint8_t* data, uint16_t len) -> bool {
            CHECK(data != nullptr && len >= 16);
            ++(*static_cast<uint32_t*>(ctx));
            return true;
        }, &hits));
        CHECK(hits == 5);
    }
    /* Cap rejection */
    Join::PartitionBuildTables tiny;
    CHECK(tiny.Init(1, 0, 1024));
    auto bigPayload = MakePayload('B', 1, 0, 128);
    bool hitCap = false;
    for (int i = 0; i < 100; ++i) {
        if (!tiny.Insert(0, i, bigPayload.data(), static_cast<uint16_t>(bigPayload.size()))) {
            hitCap = true;
            break;
        }
    }
    CHECK(hitCap && tiny.UsedBytes() <= 1024);

    /* MatchedPairStore: multi-slab + rewind + cap */
    Join::MatchedPairStore ms;
    CHECK(ms.Init(256 * 1024));
    for (uint32_t i = 0; i < 2000; ++i) {
        auto pp = MakePayload('P', static_cast<int32_t>(i), i, i % 37);
        auto bp = MakePayload('B', static_cast<int32_t>(i), i + 10000, (i * 3) % 41);
        CHECK(ms.Append(pp.data(), static_cast<uint16_t>(pp.size()), bp.data(), static_cast<uint16_t>(bp.size())));
    }
    CHECK(ms.PairCount() == 2000);
    for (int pass = 0; pass < 2; ++pass) {
        auto cur = ms.Begin();
        uint64_t seen = 0;
        const uint8_t* pd = nullptr;
        const uint8_t* bd = nullptr;
        uint16_t pl = 0, bl = 0;
        while (ms.Next(&cur, &pd, &pl, &bd, &bl)) {
            CHECK(pl >= 16 && bl >= 16);
            ++seen;
        }
        CHECK(seen == 2000);
    }
    Join::MatchedPairStore tinyMs;
    CHECK(tinyMs.Init(512));
    bool msCap = false;
    for (int i = 0; i < 100; ++i) {
        if (!tinyMs.Append(bigPayload.data(), static_cast<uint16_t>(bigPayload.size()),
                bigPayload.data(), static_cast<uint16_t>(bigPayload.size()))) {
            msCap = true;
            break;
        }
    }
    CHECK(msCap && tinyMs.UsedBytes() <= 512);
    printf("[PASS] TestUnitComponents\n");
}

/* =========================================================================
 * Test 2: Full Matrix dop ∈ {1,2,4,8} × owner ∈ {A,B} × policy ∈ {Repartition, Broadcast}
 * Covers non-colocated matches, m×n duplicates, NULL keys, extremes,
 * variable-length payloads, F1-filtered rows, and strict proofs!
 * ========================================================================= */
static void TestFullPolicyDopOwnerMatrix()
{
    std::vector<TestRow> probe;
    std::vector<TestRow> build;
    uint32_t seq = 1;

    /* Extreme keys with m × n duplicates (3 × 4 = 12 matches each). */
    const int32_t extremes[] = {INT32_MIN, INT32_MAX, 0, -1, 1, -42, 42};
    for (int32_t k : extremes) {
        for (int i = 0; i < 3; ++i)
            probe.push_back({k, false, true, MakePayload('P', k, seq++, 5 + (seq % 97))});
        for (int j = 0; j < 4; ++j)
            build.push_back({k, false, true, MakePayload('B', k, seq++, 7 + (seq % 113))});
    }
    /* Regular keys: some match 1:1, some m:n, some unmatched on left, some unmatched on right. */
    for (int32_t k = -60; k <= 120; ++k) {
        if (k % 3 != 0)
            probe.push_back({k, false, true, MakePayload('P', k, seq++, (seq * 13) % 180)});
        if (k % 5 == 0)
            probe.push_back({k, false, true, MakePayload('P', k, seq++, (seq * 7) % 140)});
        if (k % 2 == 0)
            build.push_back({k, false, true, MakePayload('B', k, seq++, (seq * 11) % 160)});
        if (k % 7 == 0)
            build.push_back({k, false, true, MakePayload('B', k, seq++, (seq * 5) % 90)});
    }
    /* NULL keys on probe and build (must NEVER match each other!). */
    for (int i = 0; i < 19; ++i)
        probe.push_back({0, true, true, MakePayload('P', 0, seq++, 10)});
    for (int i = 0; i < 13; ++i)
        build.push_back({0, true, true, MakePayload('B', 0, seq++, 10)});
    /* F1-filtered rows (must count toward ScanComplete but NOT join or null-drop!). */
    for (int i = 0; i < 11; ++i)
        probe.push_back({42, false, false, MakePayload('P', 42, seq++, 20)});
    for (int i = 0; i < 9; ++i)
        build.push_back({42, false, false, MakePayload('B', 42, seq++, 20)});

    uint64_t expProbeNull = 0, expBuildNull = 0, expBuildNonNull = 0;
    const PairMultiset ref = ComputeSerialReference(probe, build, &expProbeNull, &expBuildNull, &expBuildNonNull);
    CHECK(expProbeNull == 19 && expBuildNull == 13 && expBuildNonNull > 0 && !ref.empty());

    const uint32_t dops[] = {1, 2, 4, 8};
    const Dist::Policy policies[] = {Dist::Policy::InnerRepartition, Dist::Policy::InnerBroadcastBuild};
    for (Dist::Policy policy : policies) {
        for (uint32_t dop : dops) {
            for (uint32_t owner = 0; owner <= 1; ++owner) {
                ++g_testsRun;
                RunResult r = ExecuteTwoNodeJoin(policy, dop, owner, probe, build,
                    64 * 1024, 4 * 1024); /* tight 4 KiB frame / 64 KiB window exercises credit flow! */
                CHECK(r.qcOk && r.partOk);
                CHECK(r.matched == ref);

                const Join::JoinMetrics& m = r.qcMetrics;
                CHECK(m.policy == policy);
                CHECK(m.dop == dop);
                CHECK(m.readGeneration == 900 + dop);
                CHECK(m.probeLocalRows + m.probeRemoteRows == probe.size());
                CHECK(m.buildLocalRows + m.buildRemoteRows == build.size());
                CHECK(m.buildNonNullTotal == expBuildNonNull);
                CHECK(m.probeNullDropped == expProbeNull);
                CHECK(m.buildNullDropped == expBuildNull);
                CHECK(m.matchedRows == r.matchedCount);

                const uint32_t fullEos = (2 * dop) * (2 * dop);
                CHECK(m.buildEosDone == fullEos && m.buildEosTotal == fullEos);
                if (policy == Dist::Policy::InnerBroadcastBuild) {
                    /* Broadcast proofs */
                    CHECK(m.buildInsertedTotal == expBuildNonNull * 2 * dop);
                    CHECK(m.probeRemoteBytes == 0);
                    CHECK(m.probeEosDone == 0 && m.probeEosTotal == 0);
                } else {
                    /* Repartition proofs */
                    CHECK(m.buildInsertedTotal == expBuildNonNull);
                    CHECK(m.probeRemoteBytes > 0);
                    CHECK(m.probeEosDone == fullEos && m.probeEosTotal == fullEos);
                }
            }
        }
    }
    printf("[PASS] TestFullPolicyDopOwnerMatrix (16 combinations: 2 policies x 4 DOPs x 2 owners)\n");
}

/* =========================================================================
 * Test 3: Empty Left, Empty Right, Empty Both, All-NULL Keys
 * ========================================================================= */
static void TestEdgeShapes()
{
    std::vector<TestRow> nonEmpty;
    for (int i = 0; i < 40; ++i)
        nonEmpty.push_back({i % 7, false, true, MakePayload('X', i % 7, i + 1, 24)});
    std::vector<TestRow> empty;
    std::vector<TestRow> allNull;
    for (int i = 0; i < 25; ++i)
        allNull.push_back({0, true, true, MakePayload('N', 0, i + 1, 16)});

    struct Case {
        const char* name;
        const std::vector<TestRow>* p;
        const std::vector<TestRow>* b;
        uint64_t expPNull;
        uint64_t expBNull;
        uint64_t expBNonNull;
    } cases[] = {
        {"empty_left", &empty, &nonEmpty, 0, 0, nonEmpty.size()},
        {"empty_right", &nonEmpty, &empty, 0, 0, 0},
        {"empty_both", &empty, &empty, 0, 0, 0},
        {"null_probe_only", &allNull, &nonEmpty, allNull.size(), 0, nonEmpty.size()},
        {"null_build_only", &nonEmpty, &allNull, 0, allNull.size(), 0},
        {"null_both", &allNull, &allNull, allNull.size(), allNull.size(), 0},
    };

    for (const auto& c : cases) {
        for (Dist::Policy pol : {Dist::Policy::InnerRepartition, Dist::Policy::InnerBroadcastBuild}) {
            for (uint32_t dop : {1U, 4U}) {
                ++g_testsRun;
                RunResult r = ExecuteTwoNodeJoin(pol, dop, dop == 1 ? 0 : 1, *c.p, *c.b);
                CHECK(r.qcOk && r.partOk);
                CHECK(r.matchedCount == 0 && r.matched.empty());
                CHECK(r.qcMetrics.probeLocalRows + r.qcMetrics.probeRemoteRows == c.p->size());
                CHECK(r.qcMetrics.buildLocalRows + r.qcMetrics.buildRemoteRows == c.b->size());
                CHECK(r.qcMetrics.probeNullDropped == c.expPNull);
                CHECK(r.qcMetrics.buildNullDropped == c.expBNull);
                CHECK(r.qcMetrics.buildNonNullTotal == c.expBNonNull);
                if (pol == Dist::Policy::InnerBroadcastBuild) {
                    CHECK(r.qcMetrics.buildInsertedTotal == c.expBNonNull * 2 * dop);
                    CHECK(r.qcMetrics.probeRemoteBytes == 0);
                } else {
                    CHECK(r.qcMetrics.buildInsertedTotal == c.expBNonNull);
                    CHECK(r.qcMetrics.probeEosDone == (2 * dop) * (2 * dop));
                }
                CHECK(r.qcMetrics.buildEosDone == (2 * dop) * (2 * dop));
            }
        }
    }
    printf("[PASS] TestEdgeShapes (empty left/right/both + null probe/build/both)\n");
}

/* =========================================================================
 * Test 4: Phase-Boundary Race Stress (asymmetric peer speeds -> probeStash & gatherStash)
 * ========================================================================= */
static void TestPhaseBoundaryRaces()
{
    std::vector<TestRow> probe;
    std::vector<TestRow> build;
    for (int i = 0; i < 60; ++i)
        build.push_back({i % 20, false, true, MakePayload('B', i % 20, i + 1, 32)});
    for (int i = 0; i < 300; ++i)
        probe.push_back({i % 20, false, true, MakePayload('P', i % 20, i + 1000, 48)});

    const PairMultiset ref = ComputeSerialReference(probe, build, nullptr, nullptr, nullptr);
    /* Slow QC vs fast Participant and fast QC vs slow Participant for BOTH policies. */
    for (Dist::Policy pol : {Dist::Policy::InnerRepartition, Dist::Policy::InnerBroadcastBuild}) {
        for (int dir = 0; dir < 2; ++dir) {
            ++g_testsRun;
            RunResult r = ExecuteTwoNodeJoin(pol, 4, dir, probe, build,
                64 * 1024, 8 * 1024, Join::DEFAULT_MAX_BUILD_BYTES, Join::DEFAULT_MAX_MATCHED_BYTES,
                dir == 0 ? 50U : 0U, dir == 1 ? 50U : 0U);
            CHECK(r.qcOk && r.partOk);
            CHECK(r.matched == ref);
            if (pol == Dist::Policy::InnerBroadcastBuild) {
                CHECK(r.qcMetrics.probeRemoteBytes == 0);
                CHECK(r.qcMetrics.buildInsertedTotal == build.size() * 2 * 4);
            } else {
                CHECK(r.qcMetrics.buildInsertedTotal == build.size());
                CHECK(r.qcMetrics.probeEosDone == 64 && r.qcMetrics.buildEosDone == 64);
            }
        }
    }
    printf("[PASS] TestPhaseBoundaryRaces\n");
}

/* =========================================================================
 * Test 5: Memory Cap Rejection (MAX_BUILD_BYTES & MAX_MATCHED_BYTES -> fail-closed, 0 leaks)
 * ========================================================================= */
static void TestMemoryCapRejection()
{
    std::vector<TestRow> probe;
    std::vector<TestRow> build;
    for (int i = 0; i < 400; ++i) {
        build.push_back({i % 50, false, true, MakePayload('B', i % 50, i + 1, 128)});
        probe.push_back({i % 50, false, true, MakePayload('P', i % 50, i + 1000, 128)});
    }
    for (Dist::Policy pol : {Dist::Policy::InnerRepartition, Dist::Policy::InnerBroadcastBuild}) {
        ++g_testsRun;
        /* 4 KiB build cap is far below 400 * 144 B -> must fail closed cleanly with 0 leaks! */
        RunResult r = ExecuteTwoNodeJoin(pol, 2, 0, probe, build,
            64 * 1024, 8 * 1024, /*maxBuildBytes=*/4096);
        CHECK(!r.qcOk || !r.partOk);
    }
    /* Matched pair cap rejection (heavy m × n blowup exceeding tiny 8 KiB matched cap). */
    std::vector<TestRow> dupProbe;
    std::vector<TestRow> dupBuild;
    for (int i = 0; i < 60; ++i) {
        dupProbe.push_back({7, false, true, MakePayload('P', 7, i + 1, 64)});
        dupBuild.push_back({7, false, true, MakePayload('B', 7, i + 100, 64)});
    }
    for (Dist::Policy pol : {Dist::Policy::InnerRepartition, Dist::Policy::InnerBroadcastBuild}) {
        ++g_testsRun;
        RunResult r = ExecuteTwoNodeJoin(pol, 2, 1, dupProbe, dupBuild,
            64 * 1024, 8 * 1024, Join::DEFAULT_MAX_BUILD_BYTES, /*maxMatchedBytes=*/8192);
        CHECK(!r.qcOk || !r.partOk);
    }
    printf("[PASS] TestMemoryCapRejection\n");
}

/* =========================================================================
 * Test 6: Mid-Flight Cancellation During Build & During Probe (0 ASan leaks)
 * ========================================================================= */
static void TestMidFlightCancellation()
{
    std::vector<TestRow> probe;
    std::vector<TestRow> build;
    for (int i = 0; i < 600; ++i) {
        build.push_back({i % 80, false, true, MakePayload('B', i % 80, i + 1, 64)});
        probe.push_back({i % 80, false, true, MakePayload('P', i % 80, i + 2000, 64)});
    }
    for (Dist::Policy pol : {Dist::Policy::InnerRepartition, Dist::Policy::InnerBroadcastBuild}) {
        /* Cancel mid-Build */
        ++g_testsRun;
        {
            std::atomic<bool> cancelFlag{false};
            RunResult r = ExecuteTwoNodeJoin(pol, 4, 0, probe, build,
                64 * 1024, 8 * 1024, Join::DEFAULT_MAX_BUILD_BYTES, Join::DEFAULT_MAX_MATCHED_BYTES,
                0, 0, &cancelFlag, /*cancelBuildAt=*/25, UINT64_MAX);
            CHECK(!r.qcOk && !r.partOk);
        }
        /* Cancel mid-Probe */
        ++g_testsRun;
        {
            std::atomic<bool> cancelFlag{false};
            RunResult r = ExecuteTwoNodeJoin(pol, 4, 1, probe, build,
                64 * 1024, 8 * 1024, Join::DEFAULT_MAX_BUILD_BYTES, Join::DEFAULT_MAX_MATCHED_BYTES,
                0, 0, &cancelFlag, UINT64_MAX, /*cancelProbeAt=*/40);
            CHECK(!r.qcOk && !r.partOk);
        }
    }
    printf("[PASS] TestMidFlightCancellation\n");
}

} // namespace

int main()
{
    TestUnitComponents();
    TestFullPolicyDopOwnerMatrix();
    TestEdgeShapes();
    TestPhaseBoundaryRaces();
    TestMemoryCapRejection();
    TestMidFlightCancellation();
    printf("ALL %d PX-11 JOIN TESTS PASSED\n", g_testsRun);
    return 0;
}
