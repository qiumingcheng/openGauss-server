/* SPDX-License-Identifier: MulanPSL-2.0
 * Offline Release + ASan/UBSan unit tests for DStore PX Native Streaming Core:
 * - Deterministic cross-node SplitMix64 hash routing (uniformity, NULL bucket)
 * - 0x83 extended wire framing (EXT_STREAM_PLAN_CHUNK / READY / DATA / EOS / STOP / ERROR)
 * - FeedDual 1-byte split-header parsing across 0x82 and 0x83
 * - PrepareHeader / DataFrameHeader / EosFrame / Ready / Stop / Error round-trips
 * - Fail-closed corruption/bounds rejection
 */
#include "libcomm/dstore_px_ext_wire.h"
#include "executor/dstore_px_stream.h"

#include <cassert>
#include <cstdio>
#include <cstring>
#include <vector>

namespace Wire = DstorePxWire;
namespace ExtWire = DstorePxExtWire;
namespace Core = DstorePxStreamCore;

static void TestRoutingDeterminismAndUniformity()
{
    /* NULL hash (0) deterministically routes to the same (node, smp) on both nodes. */
    auto rNull0 = Core::RouteHash(0, 2, 4);
    auto rNull1 = Core::RouteHash(0, 2, 4);
    assert(rNull0.node == rNull1.node && rNull0.smp == rNull1.smp);
    assert(rNull0.node < 2 && rNull0.smp < 4);

    /* Uniformity across 2 nodes x 4 lanes = 8 buckets for 80,000 sequential hashes. */
    uint32_t counts[2][4] = {};
    for (uint64_t h = 1; h <= 80000; ++h) {
        auto r = Core::RouteHash(h, 2, 4);
        assert(r.node < 2 && r.smp < 4);
        /* Verify identical routing on repeated calls. */
        auto r2 = Core::RouteHash(h, 2, 4);
        assert(r.node == r2.node && r.smp == r2.smp);
        ++counts[r.node][r.smp];
    }
    for (int n = 0; n < 2; ++n) {
        for (int s = 0; s < 4; ++s) {
            /* Expect ~10,000 per bucket (within +/- 5%). */
            assert(counts[n][s] >= 9500 && counts[n][s] <= 10500);
        }
    }

    /* Single-node local fallback: always node 0. */
    for (uint64_t h = 0; h < 1000; ++h) {
        auto r = Core::RouteHash(h, 1, 4);
        assert(r.node == 0 && r.smp < 4);
    }

    /* Zero guard. */
    auto rz = Core::RouteHash(42, 0, 4);
    assert(rz.node == 0 && rz.smp == 0);
}

static void TestWireCodecsAndBounds()
{
    /* PrepareHeader round-trip + fail-closed corruption */
    Core::PrepareHeader ph{};
    ph.magic = Core::STREAM_PLAN_MAGIC;
    ph.numScans = 4;
    ph.pxDop = 4;
    ph.topGatherNodeId = 1;
    ph.planCompBytes = 4096;
    ph.planRawBytes = 18000;
    ph.paramBytes = 64;
    ph.scanMetaBytes = 1024;
    ph.windowBytes = 256 * 1024;
    ph.frameBytes = 64 * 1024;
    ph.totalChunks = 2;
    ph.queryId = 0x123456789ABCDEF0ULL;

    uint8_t buf[Core::STREAM_PREPARE_HDR_BYTES] = {};
    Core::EncodePrepareHeader(buf, ph);
    Core::PrepareHeader dec{};
    assert(Core::DecodePrepareHeader(buf, sizeof(buf), &dec));
    assert(dec.magic == ph.magic && dec.numScans == 4 && dec.pxDop == 4 &&
           dec.topGatherNodeId == 1 && dec.planCompBytes == 4096 &&
           dec.planRawBytes == 18000 && dec.paramBytes == 64 &&
           dec.scanMetaBytes == 1024 && dec.totalChunks == 2 && dec.queryId == ph.queryId);

    /* Reject bad magic / bad length / scan overflow / dop overflow */
    assert(!Core::DecodePrepareHeader(buf, sizeof(buf) - 1, &dec));
    buf[0] ^= 0xFF;
    assert(!Core::DecodePrepareHeader(buf, sizeof(buf), &dec));
    buf[0] ^= 0xFF;
    ph.numScans = Core::MAX_STREAM_SCANS + 1;
    Core::EncodePrepareHeader(buf, ph);
    assert(!Core::DecodePrepareHeader(buf, sizeof(buf), &dec));
    ph.numScans = 2;
    ph.pxDop = Core::MAX_STREAM_DOP + 1;
    Core::EncodePrepareHeader(buf, ph);
    assert(!Core::DecodePrepareHeader(buf, sizeof(buf), &dec));

    /* DataFrameHeader round-trip (unicast + broadcast 0xFFFF) */
    Core::DataFrameHeader dh{7, Core::BROADCAST_TARGET_SMP, 2, 0, 512};
    uint8_t dbuf[Core::STREAM_DATA_HDR_BYTES] = {};
    Core::EncodeDataHeader(dbuf, dh);
    Core::DataFrameHeader ddec{};
    assert(Core::DecodeDataHeader(dbuf, sizeof(dbuf), &ddec));
    assert(ddec.planNodeId == 7 && ddec.targetSmp == Core::BROADCAST_TARGET_SMP &&
           ddec.srcSmp == 2 && ddec.tupleCount == 512);
    dh.tupleCount = 0;
    Core::EncodeDataHeader(dbuf, dh);
    assert(!Core::DecodeDataHeader(dbuf, sizeof(dbuf), &ddec));

    /* EosFrame round-trip */
    Core::EosFrame eos{9, 3, Core::BROADCAST_TARGET_SMP, 0};
    uint8_t ebuf[Core::STREAM_EOS_BYTES] = {};
    Core::EncodeEosFrame(ebuf, eos);
    Core::EosFrame edec{};
    assert(Core::DecodeEosFrame(ebuf, sizeof(ebuf), &edec));
    assert(edec.planNodeId == 9 && edec.srcSmp == 3 && edec.targetSmp == Core::BROADCAST_TARGET_SMP);
    assert(!Core::DecodeEosFrame(ebuf, sizeof(ebuf) - 1, &edec));

    /* Ready / Stop / Error frames */
    uint8_t rbuf[Core::STREAM_READY_BYTES] = {};
    Core::EncodeReadyFrame(rbuf, 0xCAFEBABE11223344ULL, 16, 0);
    uint64_t rn = 0;
    uint32_t rl = 0, rf = 99;
    assert(Core::DecodeReadyFrame(rbuf, sizeof(rbuf), &rn, &rl, &rf));
    assert(rn == 0xCAFEBABE11223344ULL && rl == 16 && rf == 0);

    uint8_t sbuf[Core::STREAM_STOP_BYTES] = {};
    Core::EncodeStopFrame(sbuf, 0xDEADBEEF55667788ULL, 1);
    uint64_t sn = 0;
    uint32_t sr = 0;
    assert(Core::DecodeStopFrame(sbuf, sizeof(sbuf), &sn, &sr));
    assert(sn == 0xDEADBEEF55667788ULL && sr == 1);

    uint8_t errBuf[ExtWire::EXT_STREAM_ERROR_MAX] = {};
    const char* errText = "division by zero";
    uint32_t errLen = Core::EncodeErrorFrame(errBuf, sizeof(errBuf), 2, 12345, errText);
    assert(errLen == Core::STREAM_ERROR_HDR_BYTES + strlen(errText));
    uint32_t est = 0;
    int32_t ecode = 0;
    char emsg[128] = {};
    assert(Core::DecodeErrorFrame(errBuf, errLen, &est, &ecode, emsg, sizeof(emsg)));
    assert(est == 2 && ecode == 12345 && strcmp(emsg, errText) == 0);
    assert(!Core::DecodeErrorFrame(errBuf, errLen - 1, &est, &ecode, emsg, sizeof(emsg)));
}

static void TestExtWireLaneMappingAndSplitHeader()
{
    /* CRITICAL INVARIANT R3: DATA and EOS share FIFO BULK; STOP/ERROR/READY use CONTROL. */
    assert(ExtWire::ExtStream(ExtWire::EXT_STREAM_PLAN_CHUNK) == Wire::BULK);
    assert(ExtWire::ExtStream(ExtWire::EXT_STREAM_DATA) == Wire::BULK);
    assert(ExtWire::ExtStream(ExtWire::EXT_STREAM_EOS) == Wire::BULK);
    assert(ExtWire::ExtStream(ExtWire::EXT_STREAM_READY) == Wire::CONTROL);
    assert(ExtWire::ExtStream(ExtWire::EXT_STREAM_STOP) == Wire::CONTROL);
    assert(ExtWire::ExtStream(ExtWire::EXT_STREAM_ERROR) == Wire::CONTROL);

    /* Ensure frozen PX-10/PX-11 opcodes are untouched. */
    assert(ExtWire::ExtStream(ExtWire::EXT_XCHG_DATA) == Wire::BULK);
    assert(ExtWire::ExtStream(ExtWire::EXT_XCHG_EOS) == Wire::BULK);
    assert(ExtWire::ExtStream(ExtWire::EXT_XCHG_CREDIT) == Wire::CONTROL);

    /* Trial length bounds. */
    assert(ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_EOS, Core::STREAM_EOS_BYTES));
    assert(!ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_EOS, Core::STREAM_EOS_BYTES + 1));
    assert(ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_STOP, Core::STREAM_STOP_BYTES));
    assert(!ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_STOP, 4));
    assert(ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_READY, Core::STREAM_READY_BYTES));
    assert(ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_DATA, Core::STREAM_DATA_HDR_BYTES + 64));
    assert(!ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_DATA, Core::STREAM_DATA_HDR_BYTES - 1));
    assert(ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_ERROR, Core::STREAM_ERROR_HDR_BYTES + 16));
    assert(!ExtWire::ExtTrialLength(ExtWire::EXT_STREAM_ERROR, ExtWire::EXT_STREAM_ERROR_MAX + 1));

    /* 1-byte split-header FeedDual test for EXT_STREAM_DATA on BULK and EXT_STREAM_STOP on CONTROL. */
    const uint64_t execId = 999111222ULL;
    const uint32_t bodyLen = 32;
    std::vector<uint8_t> frame(ExtWire::HEADER + bodyLen, 0x5A);
    ExtWire::EncodeExtHeader(frame.data(), ExtWire::EXT_STREAM_DATA, bodyLen, execId, 7);

    Wire::FrameCursor cur{};
    cur.seq = 7;
    for (size_t i = 0; i < frame.size(); ++i) {
        uint32_t skip = 0;
        assert(ExtWire::FeedDual(cur, frame.data() + i, 1, Wire::BULK, false, execId, true, skip));
    }
    assert(cur.Complete() && cur.header[2] == ExtWire::EXT_VERSION &&
           cur.header[3] == ExtWire::EXT_STREAM_DATA && cur.length == bodyLen);

    /* Reject wrong lane (CONTROL opcode arriving on BULK). */
    std::vector<uint8_t> badFrame(ExtWire::HEADER + Core::STREAM_STOP_BYTES, 0);
    ExtWire::EncodeExtHeader(badFrame.data(), ExtWire::EXT_STREAM_STOP, Core::STREAM_STOP_BYTES, execId, 0);
    Wire::FrameCursor badCur{};
    badCur.seq = 0;
    uint32_t skip = 0;
    assert(!ExtWire::FeedDual(badCur, badFrame.data(), static_cast<uint32_t>(badFrame.size()),
        Wire::BULK, false, execId, true, skip));
}

int main()
{
    TestRoutingDeterminismAndUniformity();
    TestWireCodecsAndBounds();
    TestExtWireLaneMappingAndSplitHeader();
    std::printf("PASS dstore_px_stream_test (routing + wire codecs + 0x83 split-header + bounds)\n");
    return 0;
}
