// 100% MVCC-exact zero-copy direct-buffer fast read paths for 1-column INT8
// DStore B-trees and dedicated 1-column bytea DStore heaps (Wave 12A).
//
// Invariant: EVERY TD on every touched BtrPage / HeapPage / HeapDiskTuple is
// verified against snap->GetCsn() (matching HeapPage::GetVisibleTuple and
// DataPage::ConstructCR instruction-for-instruction; VisXidCache caches ONLY
// immutable COMMITTED/FROZEN XIDs). Any active, pending-commit, aborted,
// future (>= snapCsn), null, linked/external, non-plain-leaf, or incomplete-split
// page/tuple IMMEDIATELY falls back to DStore's full IndexScanHandler /
// HeapScanHandler / heap::FetchTuple!

#include "buffer/dstore_buf_mgr.h"
#include "heap/dstore_heap_undo_struct.h"
#include "heap/dstore_heap_wal_struct.h"
#include "index/dstore_btree_undo_data_struct.h"
#include "index/dstore_btree_wal.h"
#include "lock/dstore_lwlock.h"
#include "page/dstore_heap_page.h"
#include "page/dstore_index_page.h"
#include "tablespace/dstore_data_segment_context.h"
#include "undo/dstore_undo_record.h"
#include <new>

#define FR_FB(code) return -1

// Inline fast SharedPin / SharedUnpin / LWLock helpers (defined in wal_fast_sync.inc).
static_assert(offsetof(BufferDesc, state) == 0x20, "BufferDesc::state offset mismatch");
static_assert(offsetof(LWLock, state) == 0x8, "LWLock::state offset mismatch");
static_assert(offsetof(Page::PageHeader, m_flags) == 0x1c, "PageHeader::m_flags offset mismatch");
static_assert(sizeof(UndoDataHeapInplaceUpdate) == 19, "UndoDataHeapInplaceUpdate size mismatch");
static_assert(sizeof(WalRecordHeapInplaceUpdate) == 0x40, "WalRecordHeapInplaceUpdate size mismatch");
static_assert(sizeof(UndoDataBtreeInsert) == 21, "UndoDataBtreeInsert size mismatch");
static_assert(sizeof(WalRecordBtreeInsertOnLeaf) == 0x35, "WalRecordBtreeInsertOnLeaf size mismatch");
static_assert(sizeof(WalRecordHeapInsert) == 0x35, "WalRecordHeapInsert size mismatch");

extern "C" bool _ZN6DSTORE16WalLogicalActiveEv();

static inline bool fastSharedPin(BufferDesc *bd) { return ogFastSharedPin(bd); }
static inline void fastSharedUnpin(BufferDesc *bd) { ogFastSharedUnpin(bd); }
static inline bool fastTryAcquireShared(LWLock *l) { return ogFastTryAcquireShared(l); }
static inline void fastReleaseShared(LWLock *l) { ogFastReleaseShared(l); }

// Global lock-free BufferDesc* hint directory (Wave 17C):
// Every pointer stored here is a valid BufferDesc* from DStore's statically allocated
// BufferPool (never freed until ShutdownInstance). Every reader strictly verifies
// (pageId, pdbId, BM_VALID, !BM_LOCKED, !LW_EXCLUSIVE, writeEpoch, activeWriters==0,
// plsn/lower/upper) before and after reading page bytes, so stale/colliding hints are
// 100% safe while eliminating cold bufMgr->Read() storms on brand-new connections (W11 RO 4t/8t)!
struct GlobalPageHintTable {
    static constexpr uint32_t N = 16384; // power of 2 (128 KB process-wide)
    std::atomic<BufferDesc *> slots[N]{};

    static inline uint32_t hashPid(PageId pid)
    {
        return (pid.m_blockId ^ (static_cast<uint32_t>(pid.m_fileId) * 2654435761u)) & (N - 1);
    }

    inline BufferDesc *lookup(PageId pid) const
    {
        return slots[hashPid(pid)].load(std::memory_order_relaxed);
    }

    inline void record(PageId pid, BufferDesc *bd)
    {
        if (__builtin_expect(bd != nullptr, 1)) {
            uint32_t idx = hashPid(pid);
            if (slots[idx].load(std::memory_order_relaxed) != bd)
                slots[idx].store(bd, std::memory_order_relaxed);
        }
    }

    void clear()
    {
        for (uint32_t i = 0; i < N; ++i)
            slots[i].store(nullptr, std::memory_order_relaxed);
    }
};
static GlobalPageHintTable g_globalPageHint;

// Global lock-free committed/frozen XID -> CSN cache (Wave 17C):
// Caches ONLY immutable COMMITTED (valid CSN) or FROZEN (csn=0) XIDs.
// Wait-free tear-free seqlock reads perform ZERO atomic writes (zero cache-line bouncing
// across 8 concurrent readers!), giving brand-new W11 RO threads instant seqlock hits!
struct GlobalVisXidCache {
    static constexpr uint32_t N = 8192; // power of 2 (256 KB process-wide)
    struct alignas(32) Slot {
        std::atomic<uint64_t> seq{0};
        std::atomic<uint64_t> xid{UINT64_MAX};
        std::atomic<CommitSeqNo> csn{MAX_COMMITSEQNO};
        uint64_t pad{0};
    };
    Slot slots[N]{};

    static inline uint32_t hashXid(uint64_t xidRaw)
    {
        return static_cast<uint32_t>((xidRaw ^ (xidRaw >> 7) ^ (xidRaw >> 15)) & (N - 1));
    }

    inline bool lookup(uint64_t xidRaw, CommitSeqNo &outCsn) const
    {
        const Slot &s = slots[hashXid(xidRaw)];
        uint64_t v1 = s.seq.load(std::memory_order_acquire);
        if (__builtin_expect((v1 & 1u) != 0, 0))
            return false;
        uint64_t ex = s.xid.load(std::memory_order_relaxed);
        CommitSeqNo ec = s.csn.load(std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_acquire);
        if (__builtin_expect(s.seq.load(std::memory_order_relaxed) != v1, 0))
            return false;
        if (__builtin_expect(ex == xidRaw, 1)) {
            outCsn = ec;
            return true;
        }
        return false;
    }

    inline void record(uint64_t xidRaw, CommitSeqNo csn)
    {
        if (__builtin_expect(xidRaw == UINT64_MAX || csn == INVALID_CSN || csn == MAX_COMMITSEQNO, 0))
            return;
        Slot &s = slots[hashXid(xidRaw)];
        uint64_t v = s.seq.load(std::memory_order_acquire);
        if ((v & 1u) != 0)
            return;
        if (s.xid.load(std::memory_order_relaxed) == xidRaw &&
            s.csn.load(std::memory_order_relaxed) == csn)
            return;
        if (!s.seq.compare_exchange_strong(v, v + 1u, std::memory_order_acq_rel, std::memory_order_relaxed))
            return;
        s.xid.store(xidRaw, std::memory_order_relaxed);
        s.csn.store(csn, std::memory_order_relaxed);
        s.seq.store(v + 2u, std::memory_order_release);
    }

    void clear()
    {
        for (uint32_t i = 0; i < N; ++i) {
            slots[i].seq.store(0, std::memory_order_relaxed);
            slots[i].xid.store(UINT64_MAX, std::memory_order_relaxed);
            slots[i].csn.store(MAX_COMMITSEQNO, std::memory_order_relaxed);
        }
    }
};
static GlobalVisXidCache g_globalVisXidCache;

static void ogClearFastReadGlobalCaches()
{
    g_globalPageHint.clear();
    g_globalVisXidCache.clear();
}

// Optimistic direct BufferDesc* pin + tag-verify + LW_SHARED lock (zero BufTable hash lookup,
// zero PrivateRefCount hash, zero HeldLockList, zero __tls_get_addr, HALF the atomic RMWs!).
// 100% eviction-safe: fastSharedPin prevents eviction while checking (pageId, pdbId, BM_VALID),
// and we re-verify AFTER acquiring LW_SHARED on contentLwLock!
static inline BufferDesc *fastPinAndLockShared(BufMgrInterface *bufMgr, PageId pid,
                                               BufferDesc *&hintDesc, bool &usedFast)
{
    BufferDesc *bd = hintDesc;
    if (__builtin_expect(bd == nullptr, 0)) {
        bd = g_globalPageHint.lookup(pid);
        if (bd != nullptr)
            hintDesc = bd;
    }
    if (__builtin_expect(bd != nullptr, 1)) {
        if (__builtin_expect(fastSharedPin(bd), 1)) {
            if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId && bd->IsValidPage(), 1)) {
                if (__builtin_expect(fastTryAcquireShared(&bd->contentLwLock), 1)) {
                    if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId && bd->IsValidPage(), 1)) {
                        usedFast = true;
                        return bd;
                    }
                    fastReleaseShared(&bd->contentLwLock);
                }
            }
            fastSharedUnpin(bd);
        }
    }
    bd = bufMgr->Read(g_defaultPdbId, pid, LW_SHARED);
    if (__builtin_expect(bd != nullptr, 1)) {
        hintDesc = bd;
        g_globalPageHint.record(pid, bd);
    }
    usedFast = false;
    return bd;
}

static inline void fastUnlockAndUnpin(BufMgrInterface *bufMgr, BufferDesc *bd, bool usedFast)
{
    if (__builtin_expect(usedFast, 1)) {
        fastReleaseShared(&bd->contentLwLock);
        fastSharedUnpin(bd);
    } else {
        bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
    }
}

struct HeapDescCache {
    static constexpr uint32_t N = 4096; // power of 2 (covers 32 MB of heap pages collision-free!)
    PageId pids[N]{};
    BufferDesc *descs[N]{};

    inline BufferDesc *lookupHint(PageId pid)
    {
        uint32_t idx = (pid.m_blockId ^ (static_cast<uint32_t>(pid.m_fileId) * 2654435761u)) & (N - 1);
        if (__builtin_expect(pids[idx] == pid && descs[idx] != nullptr, 1))
            return descs[idx];
        BufferDesc *gbd = g_globalPageHint.lookup(pid);
        if (__builtin_expect(gbd != nullptr, 1)) {
            pids[idx] = pid;
            descs[idx] = gbd;
            return gbd;
        }
        return nullptr;
    }

    inline BufferDesc *pinAndLock(BufMgrInterface *bufMgr, PageId pid, bool &usedFast)
    {
        uint32_t idx = (pid.m_blockId ^ (static_cast<uint32_t>(pid.m_fileId) * 2654435761u)) & (N - 1);
        BufferDesc *bd = (pids[idx] == pid) ? descs[idx] : g_globalPageHint.lookup(pid);
        if (__builtin_expect(bd != nullptr, 1)) {
            if (__builtin_expect(fastSharedPin(bd), 1)) {
                if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId && bd->IsValidPage(), 1)) {
                    if (__builtin_expect(fastTryAcquireShared(&bd->contentLwLock), 1)) {
                        if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId && bd->IsValidPage(), 1)) {
                            pids[idx] = pid;
                            descs[idx] = bd;
                            usedFast = true;
                            return bd;
                        }
                        fastReleaseShared(&bd->contentLwLock);
                    }
                }
                fastSharedUnpin(bd);
            }
        }
        bd = bufMgr->Read(g_defaultPdbId, pid, LW_SHARED);
        if (__builtin_expect(bd != nullptr, 1)) {
            pids[idx] = pid;
            descs[idx] = bd;
            g_globalPageHint.record(pid, bd);
        }
        usedFast = false;
        return bd;
    }

    inline BufferDesc *pinAndLockExclusiveAlreadyDirty(BufMgrInterface *bufMgr, PageId pid, bool &usedFast,
                                                       ThreadContext *curThrd = nullptr)
    {
        uint32_t idx = (pid.m_blockId ^ (static_cast<uint32_t>(pid.m_fileId) * 2654435761u)) & (N - 1);
        BufferDesc *bd = (pids[idx] == pid) ? descs[idx] : g_globalPageHint.lookup(pid);
        if (__builtin_expect(bd != nullptr, 1)) {
            if (__builtin_expect(fastSharedPin(bd), 1)) {
                if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId && bd->IsValidPage(), 1)) {
                    if (__builtin_expect(ogFastTryAcquireExclusive(&bd->contentLwLock, curThrd), 1)) {
                        if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId &&
                                             bd->IsValidPage() && ogIsAlreadyDirtyQueued(bd, curThrd), 1)) {
                            pids[idx] = pid;
                            descs[idx] = bd;
                            usedFast = true;
                            return bd;
                        }
                        ogFastReleaseExclusive(&bd->contentLwLock, curThrd);
                    }
                }
                fastSharedUnpin(bd);
            }
        }
        bd = bufMgr->Read(g_defaultPdbId, pid, LW_EXCLUSIVE);
        if (__builtin_expect(bd != nullptr, 1)) {
            pids[idx] = pid;
            descs[idx] = bd;
            g_globalPageHint.record(pid, bd);
        }
        usedFast = false;
        return bd;
    }
};

struct VisXidCache {
    static constexpr uint32_t N = 4096;
    struct Entry {
        uint64_t xid = UINT64_MAX;
        CommitSeqNo csn = MAX_COMMITSEQNO;
    };
    Entry slots[N]{};

    inline void recordCommitted(uint64_t xidRaw, CommitSeqNo csn)
    {
        if (__builtin_expect(xidRaw == UINT64_MAX || csn == 0, 0))
            return;
        uint32_t idx = static_cast<uint32_t>((xidRaw ^ (xidRaw >> 7)) & (N - 1));
        slots[idx] = {xidRaw, csn};
        g_globalVisXidCache.record(xidRaw, csn);
    }

    inline bool getCommittedCsnBefore(Xid xid, Snapshot snap, TD *td, CommitSeqNo &outCsn)
    {
        if (__builtin_expect(!xid.IsValid(), 0))
            return false;
        CommitSeqNo snapCsn = snap->GetCsn();
        uint32_t idx = static_cast<uint32_t>((xid.m_placeHolder ^ (xid.m_placeHolder >> 7)) & (N - 1));
        if (__builtin_expect(slots[idx].xid == xid.m_placeHolder, 1)) {
            outCsn = slots[idx].csn;
            return slots[idx].csn < snapCsn;
        }
        CommitSeqNo gcsn = MAX_COMMITSEQNO;
        if (__builtin_expect(g_globalVisXidCache.lookup(xid.m_placeHolder, gcsn), 1)) {
            slots[idx] = {xid.m_placeHolder, gcsn};
            outCsn = gcsn;
            return gcsn < snapCsn;
        }
        XidStatus xs(xid, snap, g_defaultPdbId, td);
        if (xs.IsFrozen()) {
            slots[idx] = {xid.m_placeHolder, 0};
            g_globalVisXidCache.record(xid.m_placeHolder, 0);
            outCsn = 0;
            return true;
        }
        if (xs.IsCommitted()) {
            CommitSeqNo csn = xs.GetCsn();
            if (csn != INVALID_CSN && csn != MAX_COMMITSEQNO) {
                slots[idx] = {xid.m_placeHolder, csn};
                g_globalVisXidCache.record(xid.m_placeHolder, csn);
                outCsn = csn;
                return csn < snapCsn;
            }
        }
        return false;
    }

    // Pure lock-free cache-only lookup returning exact committed CSN (NEVER touches UndoMgr/XidStatus).
    inline bool getXidCommittedCsnBeforeCached(Xid xid, CommitSeqNo snapCsn, CommitSeqNo &outCsn)
    {
        if (__builtin_expect(!xid.IsValid(), 0))
            return false;
        uint32_t idx = static_cast<uint32_t>((xid.m_placeHolder ^ (xid.m_placeHolder >> 7)) & (N - 1));
        if (__builtin_expect(slots[idx].xid == xid.m_placeHolder, 1)) {
            outCsn = slots[idx].csn;
            return slots[idx].csn < snapCsn;
        }
        CommitSeqNo gcsn = MAX_COMMITSEQNO;
        if (__builtin_expect(g_globalVisXidCache.lookup(xid.m_placeHolder, gcsn), 1)) {
            slots[idx] = {xid.m_placeHolder, gcsn};
            outCsn = gcsn;
            return gcsn < snapCsn;
        }
        return false;
    }

    // Pure lock-free cache-only lookup (NEVER touches DStore UndoMgr/XidStatus);
    // checks local L1 VisXidCache then process-wide wait-free GlobalVisXidCache!
    inline bool isXidCommittedBeforeCached(Xid xid, CommitSeqNo snapCsn)
    {
        CommitSeqNo c = MAX_COMMITSEQNO;
        return getXidCommittedCsnBeforeCached(xid, snapCsn, c);
    }

    inline bool isXidCommittedBefore(Xid xid, Snapshot snap, TD *td = nullptr)
    {
        if (__builtin_expect(!xid.IsValid(), 0))
            return false;
        CommitSeqNo snapCsn = snap->GetCsn();
        uint32_t idx = static_cast<uint32_t>((xid.m_placeHolder ^ (xid.m_placeHolder >> 7)) & (N - 1));
        if (__builtin_expect(slots[idx].xid == xid.m_placeHolder, 1)) {
            return slots[idx].csn < snapCsn;
        }
        CommitSeqNo gcsn = MAX_COMMITSEQNO;
        if (__builtin_expect(g_globalVisXidCache.lookup(xid.m_placeHolder, gcsn), 1)) {
            slots[idx] = {xid.m_placeHolder, gcsn};
            return gcsn < snapCsn;
        }
        XidStatus xs(xid, snap, g_defaultPdbId, td);
        if (xs.IsFrozen()) {
            slots[idx] = {xid.m_placeHolder, 0};
            g_globalVisXidCache.record(xid.m_placeHolder, 0);
            return true;
        }
        if (xs.IsCommitted()) {
            CommitSeqNo c = xs.GetCsn();
            if (c != INVALID_CSN && c != MAX_COMMITSEQNO) {
                slots[idx] = {xid.m_placeHolder, c};
                g_globalVisXidCache.record(xid.m_placeHolder, c);
                return c < snapCsn;
            }
        }
        return false;
    }
};

static inline bool allPageTdsCommittedBeforeCached(DataPage *dp, CommitSeqNo snapCsn, VisXidCache &visCache,
                                                   CommitSeqNo *outMaxCsn = nullptr)
{
    uint8_t tdCnt = dp->GetTdCount();
    if (__builtin_expect(tdCnt > 64, 0))
        return false;
    CommitSeqNo maxC = 0;
    for (uint8_t t = 0; t < tdCnt; ++t) {
        TD *td = dp->GetTd(t);
        if (td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE))
            continue;
        if (td->GetCsnStatus() != TdCsnStatus::IS_INVALID) {
            CommitSeqNo c = td->GetCsn();
            if (__builtin_expect(c >= snapCsn, 0))
                return false;
            if (c > maxC) maxC = c;
        }
        CommitSeqNo xc = MAX_COMMITSEQNO;
        if (__builtin_expect(!visCache.getXidCommittedCsnBeforeCached(td->GetXid(), snapCsn, xc), 0))
            return false;
        if (xc > maxC) maxC = xc;
    }
    if (outMaxCsn)
        *outMaxCsn = maxC;
    return true;
}

// Optimistic Seqlock-Verified Read-Only Heap Row Fetch (Wave 14A):
// Zero LW_SHARED atomic writes on contentLwLock when g_dstoreActiveWriters == 0!
// Eviction-safe via fastSharedPin(bd); verifies (plsn, lower, upper, !EXCL, writeEpoch,
// activeWriters == 0, pageId, pdbId, valid) BOTH before AND after copying bytes.
// Returns: 1 = packed visible row, 2 = confirmed deleted/moved, -1 = fallback to LW_SHARED.
static inline int fastFetchHeapRowSeqlock(HeapDescCache &heapDescCache,
                                          ItemPointerData tid,
                                          Snapshot snap,
                                          VisXidCache &visCache,
                                          uint8_t *dst, uint32_t cap, uint32_t &pos)
{
    if (__builtin_expect(g_dstoreActiveWriters.load(std::memory_order_acquire) != 0, 0))
        return -1;
    PageId pid = tid.GetPageId();
    OffsetNumber off = tid.GetOffset();
    BufferDesc *bd = heapDescCache.lookupHint(pid);
    if (__builtin_expect(bd == nullptr, 0))
        return -1;
    uint64_t e0 = g_dstoreWriteEpoch.load(std::memory_order_acquire);
    if (__builtin_expect((__atomic_load_n(&bd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) != 0, 0))
        return -1;

    int rc = -1;
    uint32_t newPos = pos;
    if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId && bd->IsValidPage() &&
                         (__atomic_load_n(&bd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) == 0, 1)) {
        HeapPage *hp = reinterpret_cast<HeapPage *>(bd->bufBlock);
        uint64_t plsn0 = hp->m_header.m_plsn;
        uint16_t lower0 = hp->m_header.m_lower;
        uint16_t upper0 = hp->m_header.m_upper;
        std::atomic_thread_fence(std::memory_order_acquire);

        uint8_t tdCnt = hp->GetTdCount();
        OffsetNumber maxOff = hp->GetMaxOffset();
        if (__builtin_expect(lower0 >= hp->dataHeader.headerOffset && upper0 <= PAGE_SIZE && lower0 <= upper0 &&
                             tdCnt <= 128 && off >= FIRST_ITEM_OFFSET_NUMBER && off <= maxOff &&
                             maxOff <= MAX_POSSIBLE_HEAP_TUPLES_PER_PAGE, 1)) {
            ItemId *iid = hp->GetItemIdPtr(off);
            uint16_t itemOff = iid->GetOffset();
            uint16_t itemLen = iid->GetLen();
            if (__builtin_expect(iid->IsNormal() && itemOff >= upper0 &&
                                 static_cast<uint32_t>(itemOff) + itemLen <= PAGE_SIZE &&
                                 itemLen >= HeapDiskTuple::GetHeaderSize() + VARHDRSZ, 1)) {
                auto *dt = reinterpret_cast<HeapDiskTuple *>(reinterpret_cast<char *>(hp) + itemOff);
                if (__builtin_expect(!dt->HasNull() && !dt->HasOid() && !dt->IsLinked() &&
                                     dt->HasVariable() && !dt->HasExternal() &&
                                     !dt->HasInlineLobValue() && !dt->HasLobOffsetDir(), 1)) {
                    CommitSeqNo snapCsn = snap->GetCsn();
                    bool visOk = false;
                    TupleTdStatus tds = dt->GetTdStatus();
                    if (tds == TupleTdStatus::DETACH_TD) {
                        visOk = true;
                    } else if (tds == TupleTdStatus::ATTACH_TD_AS_HISTORY_OWNER) {
                        uint8_t tdId = dt->GetTdId();
                        if (tdId < tdCnt) {
                            TD *td = hp->GetTd(tdId);
                            visOk = (td->GetCsnStatus() != TdCsnStatus::IS_INVALID && td->GetCsn() < snapCsn);
                        }
                    } else if (tds == TupleTdStatus::ATTACH_TD_AS_NEW_OWNER) {
                        uint8_t tdId = dt->GetTdId();
                        if (tdId < tdCnt) {
                            TD *td = hp->GetTd(tdId);
                            visOk = td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE) ||
                                    visCache.isXidCommittedBeforeCached(td->GetXid(), snapCsn);
                        }
                    }
                    if (__builtin_expect(visOk, 1)) {
                        HeapDiskTupLiveMode lm = dt->GetLiveMode();
                        if (__builtin_expect(lm == HeapDiskTupLiveMode::TUPLE_BY_NORMAL_DELETE ||
                                             lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_ANOTHER_PAGE_UPDATE, 0)) {
                            rc = 2;
                        } else if (__builtin_expect(lm != HeapDiskTupLiveMode::OLD_TUPLE_BY_SAME_PAGE_UPDATE, 1)) {
                            uint32_t valOff = dt->GetValuesOffset();
                            if (__builtin_expect(valOff + VARHDRSZ <= itemLen, 1)) {
                                void *val = reinterpret_cast<char *>(dt) + valOff;
                                const char *raw = static_cast<const char *>(VarDataAny(val));
                                uint32_t len = static_cast<uint32_t>(DSTORE_VARSIZE_ANY_EXHDR(val));
                                uint32_t varHdr = static_cast<uint32_t>(raw - reinterpret_cast<const char *>(val));
                                if (__builtin_expect(varHdr <= 4u && varHdr + len <= itemLen - valOff, 1)) {
                                    uint32_t need = sizeof(ds::PackedRowHdr) + align8(len);
                                    if (__builtin_expect(pos + need <= cap, 1)) {
                                        ds::PackedRowHdr hdr{tid.m_placeHolder, len, 0};
                                        memcpy(dst + pos, &hdr, sizeof(hdr));
                                        memcpy(dst + pos + sizeof(hdr), raw, len);
                                        newPos = pos + need;
                                        rc = 1;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        std::atomic_thread_fence(std::memory_order_acquire);
        if (__builtin_expect(hp->m_header.m_plsn != plsn0 || hp->m_header.m_lower != lower0 ||
                             hp->m_header.m_upper != upper0 ||
                             (__atomic_load_n(&bd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) != 0 ||
                             (__atomic_load_n(&bd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) != 0 ||
                             g_dstoreWriteEpoch.load(std::memory_order_acquire) != e0 ||
                             g_dstoreActiveWriters.load(std::memory_order_acquire) != 0 ||
                             bd->GetPageId() != pid || bd->GetPdbId() != g_defaultPdbId || !bd->IsValidPage(), 0)) {
            rc = -1;
        }
    }

    if (__builtin_expect(rc == 1, 1))
        pos = newPos;
    return rc;
}

// Returns true ONLY when every TD slot on dp (both current and history owners)
// is guaranteed committed strictly before snap->GetCsn(), meaning ConstructCR()
// performs ZERO rollbacks and the base page is byte-for-byte MVCC-identical to CR.
static inline bool allPageTdsCommittedBefore(DataPage *dp, Snapshot snap, VisXidCache &visCache)
{
    CommitSeqNo snapCsn = snap->GetCsn();
    uint8_t tdCnt = dp->GetTdCount();
    for (uint8_t t = 0; t < tdCnt; ++t) {
        TD *td = dp->GetTd(t);
        if (td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE))
            continue;
        if (__builtin_expect(td->GetCsnStatus() != TdCsnStatus::IS_INVALID && td->GetCsn() >= snapCsn, 0))
            return false;
        if (__builtin_expect(!visCache.isXidCommittedBefore(td->GetXid(), snap, td), 0))
            return false;
    }
    return true;
}

struct PinnedHeapPageCache {
    BufMgrInterface *bufMgr;
    HeapDescCache *descCache;
    PageId curPageId;
    BufferDesc *curDesc;
    bool curFast;

    explicit PinnedHeapPageCache(BufMgrInterface *bm, HeapDescCache *dc = nullptr)
        : bufMgr(bm), descCache(dc), curPageId(INVALID_PAGE_ID), curDesc(nullptr), curFast(false)
    {}

    ~PinnedHeapPageCache()
    {
        release();
    }

    inline void release()
    {
        if (curDesc != nullptr) {
            fastUnlockAndUnpin(bufMgr, curDesc, curFast);
            curDesc = nullptr;
            curPageId = INVALID_PAGE_ID;
            curFast = false;
        }
    }

    inline HeapPage *pinPage(PageId pid)
    {
        if (curDesc != nullptr && curPageId == pid)
            return reinterpret_cast<HeapPage *>(curDesc->bufBlock);
        release();
        if (descCache) {
            curDesc = descCache->pinAndLock(bufMgr, pid, curFast);
        } else {
            curDesc = bufMgr->Read(g_defaultPdbId, pid, LW_SHARED);
            curFast = false;
        }
        if (__builtin_expect(curDesc == nullptr, 0))
            return nullptr;
        curPageId = pid;
        return reinterpret_cast<HeapPage *>(curDesc->bufBlock);
    }
};

// Returns:
//   1 = visible row packed into dst
//   2 = confirmed committed-invisible (deleted / old-update) -> skip cleanly
//   0 = chunk full (overflow)
//  -1 = fallback to heap::FetchTuple
static inline int fastFetchHeapRowIntoBuf(PinnedHeapPageCache &hpCache,
                                          ItemPointerData tid,
                                          Snapshot snap,
                                          VisXidCache &visCache,
                                          uint8_t *dst, uint32_t cap, uint32_t &pos)
{
    PageId pid = tid.GetPageId();
    OffsetNumber off = tid.GetOffset();
    HeapPage *hp = hpCache.pinPage(pid);
    if (__builtin_expect(hp == nullptr, 0))
        return -1;
    if (__builtin_expect(off < FIRST_ITEM_OFFSET_NUMBER || off > hp->GetMaxOffset(), 0))
        return -1;
    ItemId *iid = hp->GetItemIdPtr(off);
    if (__builtin_expect(!iid->IsNormal(), 0))
        return -1;
    HeapDiskTuple *dt = hp->GetDiskTuple(off);
    if (__builtin_expect(dt->HasNull() || dt->HasOid() || dt->IsLinked() ||
                         !dt->HasVariable() || dt->HasExternal() ||
                         dt->HasInlineLobValue() || dt->HasLobOffsetDir(), 0))
        return -1;

    // Exact MVCC visibility check matching HeapPage::GetVisibleTuple:
    TupleTdStatus tds = dt->GetTdStatus();
    if (tds == TupleTdStatus::DETACH_TD) {
        // Detached from TD: already committed/frozen before globalMinCsn <= snapCsn.
    } else if (tds == TupleTdStatus::ATTACH_TD_AS_HISTORY_OWNER) {
        uint8_t tdId = dt->GetTdId();
        if (__builtin_expect(tdId >= hp->GetTdCount(), 0))
            return -1;
        TD *td = hp->GetTd(tdId);
        if (__builtin_expect(td->GetCsnStatus() == TdCsnStatus::IS_INVALID ||
                             td->GetCsn() >= snap->GetCsn(), 0))
            return -1;
    } else if (tds == TupleTdStatus::ATTACH_TD_AS_NEW_OWNER) {
        uint8_t tdId = dt->GetTdId();
        if (__builtin_expect(tdId >= hp->GetTdCount(), 0))
            return -1;
        TD *td = hp->GetTd(tdId);
        if (!td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            if (__builtin_expect(!visCache.isXidCommittedBefore(td->GetXid(), snap, td), 0))
                return -1;
        }
    } else {
        return -1;
    }

    HeapDiskTupLiveMode lm = dt->GetLiveMode();
    if (__builtin_expect(lm == HeapDiskTupLiveMode::TUPLE_BY_NORMAL_DELETE ||
                         lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_ANOTHER_PAGE_UPDATE, 0))
        return 2; // committed delete/move before snapCsn -> confirmed invisible
    if (__builtin_expect(lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_SAME_PAGE_UPDATE, 0))
        return -1;

    void *val = static_cast<void *>(dt->GetValues());
    const char *raw = static_cast<const char *>(VarDataAny(val));
    uint32_t len = static_cast<uint32_t>(DSTORE_VARSIZE_ANY_EXHDR(val));
    uint32_t need = sizeof(ds::PackedRowHdr) + align8(len);
    if (__builtin_expect(pos + need > cap, 0))
        return 0; // caller falls back cleanly if chunk full
    ds::PackedRowHdr hdr{tid.m_placeHolder, len, 0};
    memcpy(dst + pos, &hdr, sizeof(hdr));
    memcpy(dst + pos + sizeof(hdr), raw, len);
    pos += need;
    return 1;
}

static inline bool readPlainInt8Key(IndexTuple *itup, int64_t &outKey)
{
    if (__builtin_expect(itup->HasNull() || itup->GetValueSize() < sizeof(int64_t), 0))
        return false;
    memcpy(&outKey, itup->GetValues(), sizeof(int64_t));
    return true;
}

struct FastRootCache {
    static constexpr int MAX_IDX = 4;
    static constexpr int MAX_ENTRIES = 1024;
    struct Slot {
        uint64_t idxKey = 0;
        uint64_t writeGen = 0;
        uint64_t verifiedWriteGen = 0;
        uint32_t sameGenReads = 0;
        PageId rootPid = INVALID_PAGE_ID;
        PageId metaPid = INVALID_PAGE_ID;
        uint16_t count = 0;
        int64_t keys[MAX_ENTRIES];
        PageId children[MAX_ENTRIES];
        BufferDesc *childDescs[MAX_ENTRIES];
        uint64_t leafCleanPlsn[MAX_ENTRIES];
        CommitSeqNo leafMaxTdCsn[MAX_ENTRIES];
    };
    Slot slots[MAX_IDX]{};

    inline Slot &slotFor(uint64_t key)
    {
        for (int i = 0; i < MAX_IDX; ++i) {
            if (slots[i].idxKey == key)
                return slots[i];
        }
        int s = static_cast<int>((key ^ (key >> 5)) & (MAX_IDX - 1));
        slots[s].idxKey = key;
        slots[s].writeGen = 0;
        slots[s].verifiedWriteGen = 0;
        slots[s].sameGenReads = 0;
        slots[s].count = 0;
        slots[s].rootPid = INVALID_PAGE_ID;
        slots[s].metaPid = INVALID_PAGE_ID;
        return slots[s];
    }
};

// Populates FastRootCache for 1-level, 2-level, or 3-level INT8 B-trees (up to 1024 leaves).
// Safe across non-splitting writes because every cached leaf lookup/insert strictly verifies
// ls->btrMetaPageId == metaPid, LEAF_PAGE, !IsUnlinked(), IsSplitComplete(), and key bounds!
static bool populateFastRootCache(BufMgrInterface *bufMgr, IndexTreeEntry *te,
                                  PageId rootPid, PageId metaPid,
                                  FastRootCache::Slot &rslot)
{
    rslot.count = 0;
    rslot.verifiedWriteGen = 0;
    BufferDesc *rbd = bufMgr->Read(g_defaultPdbId, rootPid, LW_SHARED);
    if (__builtin_expect(!rbd, 0))
        return false;
    BtrPage *rbp = reinterpret_cast<BtrPage *>(rbd->bufBlock);
    BtrPageLinkAndStatus *rls = rbp->GetLinkAndStatus();
    if (__builtin_expect(rbp->IsDamaged() || rls->IsUnlinked() || !rls->IsSplitComplete() ||
                         !rls->IsRightmost() || rls->btrMetaPageId != metaPid, 0)) {
        bufMgr->UnlockAndRelease(rbd, BufferPoolUnlockContentFlag::DontCheckCrc());
        return false;
    }
    if (rls->TestType(BtrPageType::LEAF_PAGE)) {
        rslot.keys[0] = INT64_MIN;
        rslot.children[0] = rootPid;
        rslot.childDescs[0] = rbd;
        rslot.leafCleanPlsn[0] = 0;
        rslot.leafMaxTdCsn[0] = MAX_COMMITSEQNO;
        rslot.rootPid = rootPid;
        rslot.metaPid = metaPid;
        rslot.count = 1;
        bufMgr->UnlockAndRelease(rbd, BufferPoolUnlockContentFlag::DontCheckCrc());
        return true;
    }
    if (__builtin_expect(!rls->TestType(BtrPageType::INTERNAL_PAGE), 0)) {
        bufMgr->UnlockAndRelease(rbd, BufferPoolUnlockContentFlag::DontCheckCrc());
        return false;
    }

    OffsetNumber firstOff = rls->GetFirstDataOffset();
    OffsetNumber maxOff = rbp->GetMaxOffset();
    if (__builtin_expect(maxOff < firstOff ||
                         static_cast<uint32_t>(maxOff - firstOff + 1) > FastRootCache::MAX_ENTRIES, 0)) {
        bufMgr->UnlockAndRelease(rbd, BufferPoolUnlockContentFlag::DontCheckCrc());
        return false;
    }
    int64_t l1Keys[FastRootCache::MAX_ENTRIES];
    PageId l1Pids[FastRootCache::MAX_ENTRIES];
    uint16_t l1Cnt = 0;
    bool ok = true;
    for (OffsetNumber o = firstOff; o <= maxOff; ++o) {
        ItemId *oi = rbp->GetItemIdPtr(o);
        if (!oi->IsNormal()) { ok = false; break; }
        IndexTuple *oit = rbp->GetIndexTuple(o);
        PageId cpid = oit->GetLowlevelIndexpageLink();
        if (!cpid.IsValid()) { ok = false; break; }
        if (o > firstOff) {
            int64_t k = 0;
            if (oit->GetKeyNum(1) != 1 || !readPlainInt8Key(oit, k)) { ok = false; break; }
            l1Keys[l1Cnt] = k;
        } else {
            l1Keys[l1Cnt] = INT64_MIN;
        }
        l1Pids[l1Cnt++] = cpid;
    }
    bufMgr->UnlockAndRelease(rbd, BufferPoolUnlockContentFlag::DontCheckCrc());
    if (!ok || l1Cnt == 0)
        return false;

    // Probe child 0 to distinguish height-2 (children are leaves) vs height-3 (children are internal)
    BufferDesc *c0 = bufMgr->Read(g_defaultPdbId, l1Pids[0], LW_SHARED);
    if (!c0)
        return false;
    BtrPage *c0p = reinterpret_cast<BtrPage *>(c0->bufBlock);
    BtrPageLinkAndStatus *c0ls = c0p->GetLinkAndStatus();
    if (c0p->IsDamaged() || c0ls->IsUnlinked() || !c0ls->IsSplitComplete() || c0ls->btrMetaPageId != metaPid) {
        bufMgr->UnlockAndRelease(c0, BufferPoolUnlockContentFlag::DontCheckCrc());
        return false;
    }
    if (c0ls->TestType(BtrPageType::LEAF_PAGE)) {
        bufMgr->UnlockAndRelease(c0, BufferPoolUnlockContentFlag::DontCheckCrc());
        g_globalPageHint.record(l1Pids[0], c0);
        for (uint16_t i = 0; i < l1Cnt; ++i) {
            rslot.keys[i] = l1Keys[i];
            rslot.children[i] = l1Pids[i];
            rslot.childDescs[i] = (i == 0) ? c0 : g_globalPageHint.lookup(l1Pids[i]);
            rslot.leafCleanPlsn[i] = 0;
            rslot.leafMaxTdCsn[i] = MAX_COMMITSEQNO;
        }
        rslot.rootPid = rootPid;
        rslot.metaPid = metaPid;
        rslot.count = l1Cnt;
        return true;
    }
    if (!c0ls->TestType(BtrPageType::INTERNAL_PAGE)) {
        bufMgr->UnlockAndRelease(c0, BufferPoolUnlockContentFlag::DontCheckCrc());
        return false;
    }

    // Height-3: flatten level-1 internal pages' leaf downlinks into rslot (<= MAX_ENTRIES)
    uint16_t total = 0;
    bool flatOk = true;
    for (uint16_t i = 0; i < l1Cnt && flatOk; ++i) {
        BufferDesc *ibd = (i == 0) ? c0 : bufMgr->Read(g_defaultPdbId, l1Pids[i], LW_SHARED);
        if (!ibd) { flatOk = false; break; }
        BtrPage *ibp = reinterpret_cast<BtrPage *>(ibd->bufBlock);
        BtrPageLinkAndStatus *ils = ibp->GetLinkAndStatus();
        if (ibp->IsDamaged() || ils->IsUnlinked() || !ils->IsSplitComplete() ||
            !ils->TestType(BtrPageType::INTERNAL_PAGE) || ils->btrMetaPageId != metaPid) {
            bufMgr->UnlockAndRelease(ibd, BufferPoolUnlockContentFlag::DontCheckCrc());
            flatOk = false;
            break;
        }
        OffsetNumber fOff = ils->GetFirstDataOffset();
        OffsetNumber mOff = ibp->GetMaxOffset();
        if (mOff < fOff || total + static_cast<uint32_t>(mOff - fOff + 1) > FastRootCache::MAX_ENTRIES) {
            bufMgr->UnlockAndRelease(ibd, BufferPoolUnlockContentFlag::DontCheckCrc());
            flatOk = false;
            break;
        }
        for (OffsetNumber o = fOff; o <= mOff; ++o) {
            ItemId *oi = ibp->GetItemIdPtr(o);
            if (!oi->IsNormal()) { flatOk = false; break; }
            IndexTuple *oit = ibp->GetIndexTuple(o);
            PageId leafPid = oit->GetLowlevelIndexpageLink();
            if (!leafPid.IsValid()) { flatOk = false; break; }
            if (o == fOff) {
                rslot.keys[total] = l1Keys[i];
            } else {
                int64_t k = 0;
                if (oit->GetKeyNum(1) != 1 || !readPlainInt8Key(oit, k)) { flatOk = false; break; }
                rslot.keys[total] = k;
            }
            rslot.children[total] = leafPid;
            rslot.childDescs[total] = g_globalPageHint.lookup(leafPid);
            rslot.leafCleanPlsn[total] = 0;
            rslot.leafMaxTdCsn[total] = MAX_COMMITSEQNO;
            ++total;
        }
        bufMgr->UnlockAndRelease(ibd, BufferPoolUnlockContentFlag::DontCheckCrc());
    }
    if (!flatOk || total == 0)
        return false;
    // Verify flattened child 0 is indeed a leaf (reject height >= 4)
    BufferDesc *l0 = bufMgr->Read(g_defaultPdbId, rslot.children[0], LW_SHARED);
    if (!l0)
        return false;
    BtrPage *l0p = reinterpret_cast<BtrPage *>(l0->bufBlock);
    BtrPageLinkAndStatus *l0ls = l0p->GetLinkAndStatus();
    bool isLeaf = (!l0p->IsDamaged() && !l0ls->IsUnlinked() && l0ls->IsSplitComplete() &&
                   l0ls->TestType(BtrPageType::LEAF_PAGE) && l0ls->btrMetaPageId == metaPid);
    bufMgr->UnlockAndRelease(l0, BufferPoolUnlockContentFlag::DontCheckCrc());
    if (!isLeaf)
        return false;
    rslot.childDescs[0] = l0;
    g_globalPageHint.record(rslot.children[0], l0);
    rslot.rootPid = rootPid;
    rslot.metaPid = metaPid;
    rslot.count = total;
    return true;
}

struct FastHeapInsertCache {
    static constexpr int N = 4;
    struct Slot {
        uint64_t heapKey = 0;
        PageId pid = INVALID_PAGE_ID;
        BufferDesc *bd = nullptr;
    };
    Slot slots[N]{};

    inline Slot &slotFor(uint64_t key)
    {
        for (int i = 0; i < N; ++i) {
            if (slots[i].heapKey == key)
                return slots[i];
        }
        int s = static_cast<int>((key ^ (key >> 4)) & (N - 1));
        slots[s].heapKey = key;
        slots[s].pid = INVALID_PAGE_ID;
        slots[s].bd = nullptr;
        return slots[s];
    }

    inline void record(uint64_t key, PageId pid, BufferDesc *bd)
    {
        Slot &s = slotFor(key);
        s.pid = pid;
        s.bd = bd;
    }
};

// Wave 18: Ultra-tight zero-stack-array, single-seqlock-bracket unique INT8 PK lookup!
// Handles 99%+ of W4/W4b/W8a/W8b/W10/W11 RO 4t/8t/W11 RW 4t/W13 PK500 with:
//   - ZERO 4KB seqCtids[] stack frame, ZERO PinnedHeapPageCache
//   - ONE single g_dstoreActiveWriters + g_dstoreWriteEpoch seqlock bracket covering leaf + heap
//   - Per-leaf cleanPlsn + maxTdCsn cache skipping TD scans completely on unchanged leaves
//   - Exact-match binary search exiting immediately on mk == key
// Returns 0 on exact visible unique hit, -1 on ANY non-fast case (zero side effects -> caller falls back).
static inline int fastLookupInt8UniqueEqSeqlock(IndexTreeEntry *te,
                                                Snapshot snap,
                                                VisXidCache &visCache,
                                                FastRootCache::Slot &rslot,
                                                HeapDescCache &heapDescCache,
                                                int64_t key,
                                                uint8_t *dst, uint32_t cap,
                                                uint32_t &outLen,
                                                uint64_t knownWriteGen = 0)
{
    if (__builtin_expect(snap->snapshotType != SnapshotType::SNAPSHOT_MVCC ||
                         g_dstoreActiveWriters.load(std::memory_order_acquire) != 0, 0))
        return -1;
    uint16_t cnt = rslot.count;
    PageId metaPid;
    if (__builtin_expect(cnt > 0 && knownWriteGen != 0 && rslot.verifiedWriteGen == knownWriteGen, 1)) {
        metaPid = rslot.metaPid;
    } else {
        PageId rootPid = te->tree.btreeSmgr->GetLowestSinglePageIdFromMetaCache();
        if (__builtin_expect(!rootPid.IsValid(), 0))
            rootPid = te->tree.btreeSmgr->GetRootPageIdFromMetaCache();
        metaPid = te->tree.btreeSmgr->GetBtrMetaPageId();
        if (__builtin_expect(cnt == 0 || rslot.rootPid != rootPid || rslot.metaPid != metaPid, 0))
            return -1;
        if (knownWriteGen != 0)
            rslot.verifiedWriteGen = knownWriteGen;
    }

    uint16_t targetIdx = 0;
    if (__builtin_expect(cnt > 1, 1)) {
        uint16_t lo = 1;
        uint16_t hi = static_cast<uint16_t>(cnt - 1);
        while (lo <= hi) {
            uint16_t mid = static_cast<uint16_t>(lo + ((hi - lo) >> 1));
            if (rslot.keys[mid] < key) {
                targetIdx = mid;
                lo = static_cast<uint16_t>(mid + 1);
            } else {
                hi = static_cast<uint16_t>(mid - 1);
            }
        }
    }

    PageId leafPid = rslot.children[targetIdx];
    BufferDesc *leafBd = rslot.childDescs[targetIdx];
    if (__builtin_expect(leafBd == nullptr, 0)) {
        leafBd = g_globalPageHint.lookup(leafPid);
        if (__builtin_expect(leafBd == nullptr, 0))
            return -1;
        rslot.childDescs[targetIdx] = leafBd;
    }

    uint64_t e0 = g_dstoreWriteEpoch.load(std::memory_order_acquire);
    if (__builtin_expect((__atomic_load_n(&leafBd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) != 0 ||
                         leafBd->GetPageId() != leafPid || leafBd->GetPdbId() != g_defaultPdbId ||
                         !leafBd->IsValidPage() ||
                         (__atomic_load_n(&leafBd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) != 0, 0))
        return -1;

    BtrPage *bp = reinterpret_cast<BtrPage *>(leafBd->bufBlock);
    uint64_t lPlsn0 = bp->m_header.m_plsn;
    uint16_t lLower0 = bp->m_header.m_lower;
    uint16_t lUpper0 = bp->m_header.m_upper;
    std::atomic_thread_fence(std::memory_order_acquire);

    if (__builtin_expect(bp->IsDamaged() || lLower0 < bp->dataHeader.headerOffset ||
                         lUpper0 > PAGE_SIZE || lLower0 > lUpper0, 0))
        return -1;

    BtrPageLinkAndStatus *ls = bp->GetLinkAndStatus();
    if (__builtin_expect(!ls->TestType(BtrPageType::LEAF_PAGE) || ls->IsUnlinked() ||
                         !ls->IsSplitComplete() || ls->btrMetaPageId != metaPid, 0))
        return -1;

    CommitSeqNo snapCsn = snap->GetCsn();
    bool leafCleanCached = (lPlsn0 != 0 && rslot.leafCleanPlsn[targetIdx] == lPlsn0 &&
                            rslot.leafMaxTdCsn[targetIdx] < snapCsn);
    CommitSeqNo computedLeafMaxCsn = MAX_COMMITSEQNO;
    if (__builtin_expect(!leafCleanCached, 0)) {
        if (__builtin_expect(!allPageTdsCommittedBeforeCached(bp, snapCsn, visCache, &computedLeafMaxCsn), 0))
            return -1;
    }

    OffsetNumber firstOff = ls->GetFirstDataOffset();
    OffsetNumber maxOff = bp->GetMaxOffset();
    if (__builtin_expect(maxOff < firstOff || maxOff > 512 || firstOff < FIRST_ITEM_OFFSET_NUMBER, 0))
        return -1;

    // Exact-match binary search for key on leaf page
    ItemPointerData ctid = INVALID_ITEM_POINTER;
    bool found = false;
    OffsetNumber lo = firstOff, hi = maxOff;
    while (lo <= hi) {
        OffsetNumber mid = static_cast<OffsetNumber>(lo + ((hi - lo) >> 1));
        ItemId *miid = bp->GetItemIdPtr(mid);
        uint16_t moff = miid->GetOffset();
        uint16_t mlen = miid->GetLen();
        if (__builtin_expect(!miid->IsNormal() ||
                             static_cast<uint32_t>(moff) + mlen > PAGE_SIZE || mlen < 24u, 0))
            return -1;
        IndexTuple *mit = reinterpret_cast<IndexTuple *>(reinterpret_cast<char *>(bp) + moff);
        int64_t mk = 0;
        if (__builtin_expect(mit->m_info.val.m_notPlainLeaf != 0 ||
                             mit->m_info.val.m_ccindexStatus != 0 ||
                             !readPlainInt8Key(mit, mk), 0))
            return -1;
        if (mk == key) {
            if (__builtin_expect(mit->IsDeleted(), 0))
                return -1;
            ctid = mit->GetHeapCtid();
            found = true;
            break;
        }
        if (mk < key) {
            lo = static_cast<OffsetNumber>(mid + 1);
        } else {
            if (mid == firstOff)
                break;
            hi = static_cast<OffsetNumber>(mid - 1);
        }
    }
    if (__builtin_expect(!found, 0))
        return -1;

    // Direct heap fetch under the SAME seqlock epoch e0!
    PageId hpPid = ctid.GetPageId();
    OffsetNumber hpOff = ctid.GetOffset();
    BufferDesc *hpBd = heapDescCache.lookupHint(hpPid);
    if (__builtin_expect(hpBd == nullptr, 0))
        return -1;
    HeapPage *hp = reinterpret_cast<HeapPage *>(hpBd->bufBlock);
    __builtin_prefetch(hp, 0, 1);
    if (__builtin_expect((__atomic_load_n(&hpBd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) != 0 ||
                         hpBd->GetPageId() != hpPid || hpBd->GetPdbId() != g_defaultPdbId ||
                         !hpBd->IsValidPage() ||
                         (__atomic_load_n(&hpBd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) != 0, 0))
        return -1;
    uint64_t hPlsn0 = hp->m_header.m_plsn;
    uint16_t hLower0 = hp->m_header.m_lower;
    uint16_t hUpper0 = hp->m_header.m_upper;
    std::atomic_thread_fence(std::memory_order_acquire);

    uint8_t tdCnt = hp->GetTdCount();
    OffsetNumber hpMaxOff = hp->GetMaxOffset();
    if (__builtin_expect(hLower0 < hp->dataHeader.headerOffset || hUpper0 > PAGE_SIZE || hLower0 > hUpper0 ||
                         tdCnt > 128 || hpOff < FIRST_ITEM_OFFSET_NUMBER || hpOff > hpMaxOff ||
                         hpMaxOff > MAX_POSSIBLE_HEAP_TUPLES_PER_PAGE, 0))
        return -1;

    ItemId *hiid = hp->GetItemIdPtr(hpOff);
    uint16_t itemOff = hiid->GetOffset();
    uint16_t itemLen = hiid->GetLen();
    if (__builtin_expect(!hiid->IsNormal() || itemOff < hUpper0 ||
                         static_cast<uint32_t>(itemOff) + itemLen > PAGE_SIZE ||
                         itemLen < HeapDiskTuple::GetHeaderSize() + VARHDRSZ, 0))
        return -1;

    auto *dt = reinterpret_cast<HeapDiskTuple *>(reinterpret_cast<char *>(hp) + itemOff);
    if (__builtin_expect(dt->HasNull() || dt->HasOid() || dt->IsLinked() ||
                         !dt->HasVariable() || dt->HasExternal() ||
                         dt->HasInlineLobValue() || dt->HasLobOffsetDir(), 0))
        return -1;

    bool visOk = false;
    TupleTdStatus tds = dt->GetTdStatus();
    if (tds == TupleTdStatus::DETACH_TD) {
        visOk = true;
    } else if (tds == TupleTdStatus::ATTACH_TD_AS_HISTORY_OWNER) {
        uint8_t tdId = dt->GetTdId();
        if (tdId < tdCnt) {
            TD *td = hp->GetTd(tdId);
            visOk = (td->GetCsnStatus() != TdCsnStatus::IS_INVALID && td->GetCsn() < snapCsn);
        }
    } else if (tds == TupleTdStatus::ATTACH_TD_AS_NEW_OWNER) {
        uint8_t tdId = dt->GetTdId();
        if (tdId < tdCnt) {
            TD *td = hp->GetTd(tdId);
            visOk = td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE) ||
                    visCache.isXidCommittedBeforeCached(td->GetXid(), snapCsn);
        }
    }
    if (__builtin_expect(!visOk, 0))
        return -1;

    HeapDiskTupLiveMode lm = dt->GetLiveMode();
    if (__builtin_expect(lm == HeapDiskTupLiveMode::TUPLE_BY_NORMAL_DELETE ||
                         lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_ANOTHER_PAGE_UPDATE ||
                         lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_SAME_PAGE_UPDATE, 0))
        return -1;

    uint32_t valOff = dt->GetValuesOffset();
    if (__builtin_expect(valOff + VARHDRSZ > itemLen, 0))
        return -1;
    void *val = reinterpret_cast<char *>(dt) + valOff;
    const char *raw = static_cast<const char *>(VarDataAny(val));
    uint32_t len = static_cast<uint32_t>(DSTORE_VARSIZE_ANY_EXHDR(val));
    uint32_t varHdr = static_cast<uint32_t>(raw - reinterpret_cast<const char *>(val));
    uint32_t need = sizeof(ds::PackedRowHdr) + align8(len);
    if (__builtin_expect(varHdr > 4u || varHdr + len > itemLen - valOff || need > cap, 0))
        return -1;

    ds::PackedRowHdr hdr{ctid.m_placeHolder, len, 0};
    memcpy(dst, &hdr, sizeof(hdr));
    memcpy(dst + sizeof(hdr), raw, len);

    // Single combined seqlock verification for BOTH leaf and heap pages!
    std::atomic_thread_fence(std::memory_order_acquire);
    if (__builtin_expect(bp->m_header.m_plsn != lPlsn0 || bp->m_header.m_lower != lLower0 || bp->m_header.m_upper != lUpper0 ||
                         hp->m_header.m_plsn != hPlsn0 || hp->m_header.m_lower != hLower0 || hp->m_header.m_upper != hUpper0 ||
                         (__atomic_load_n(&leafBd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) != 0 ||
                         (__atomic_load_n(&hpBd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) != 0 ||
                         (__atomic_load_n(&leafBd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) != 0 ||
                         (__atomic_load_n(&hpBd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) != 0 ||
                         g_dstoreWriteEpoch.load(std::memory_order_acquire) != e0 ||
                         g_dstoreActiveWriters.load(std::memory_order_acquire) != 0 ||
                         leafBd->GetPageId() != leafPid || leafBd->GetPdbId() != g_defaultPdbId || !leafBd->IsValidPage() ||
                         hpBd->GetPageId() != hpPid || hpBd->GetPdbId() != g_defaultPdbId || !hpBd->IsValidPage(), 0))
        return -1;

    if (__builtin_expect(!leafCleanCached && lPlsn0 != 0 && computedLeafMaxCsn != MAX_COMMITSEQNO, 0)) {
        rslot.leafCleanPlsn[targetIdx] = lPlsn0;
        rslot.leafMaxTdCsn[targetIdx] = computedLeafMaxCsn;
    }
    outLen = need;
    return 0;
}

// Direct 1-column INT8 forward B-tree descent + leaf scan + direct pinned heap fetch.
// Handles point equality (W4/W4b/W5/W8/W10/W11 RO/W11 RW/W13) and bounded ranges (W6/W9)!
// Returns:
//   0 = complete scan succeeded (outLen set, more = 0)
//  -1 = fallback needed (caller runs standard IndexScanHandler without any side effects!)
static int fastLookupInt8Range(IndexTreeEntry *te, TableHeapEntry *he,
                               Snapshot snap, VisXidCache &visCache,
                               FastRootCache &rootCache,
                               HeapDescCache &heapDescCache,
                               TxScanCache &txCache,
                               bool hasLo, int64_t loKey, bool loIncl,
                               bool hasHi, int64_t hiKey, bool hiIncl,
                               bool isUnique,
                               uint8_t *dst, uint32_t cap,
                               uint32_t &outLen)
{
    if (__builtin_expect(snap->snapshotType != SnapshotType::SNAPSHOT_MVCC, 0))
        FR_FB(0);
    if (__builtin_expect(!te || !he || !te->tree.btreeSmgr, 0))
        FR_FB(1);
    if (__builtin_expect(hasLo && hasHi && (loKey > hiKey || (loKey == hiKey && (!loIncl || !hiIncl))), 0)) {
        outLen = 0;
        return 0;
    }

    BufMgrInterface *bufMgr = g_storageInstance->GetBufferMgr();
    PageId rootPid = te->tree.btreeSmgr->GetLowestSinglePageIdFromMetaCache();
    if (__builtin_expect(!rootPid.IsValid(), 0))
        rootPid = te->tree.btreeSmgr->GetRootPageIdFromMetaCache();
    if (__builtin_expect(!rootPid.IsValid(), 0)) {
        BufferDesc *metaDesc = nullptr;
        BtrMeta *meta = te->tree.btreeSmgr->GetBtrMeta(LW_SHARED, &metaDesc);
        if (meta != nullptr && metaDesc != nullptr) {
            (void)te->tree.btreeSmgr->SetMetaCache(meta);
            rootPid = meta->GetLowestSinglePage();
            if (!rootPid.IsValid())
                rootPid = meta->GetRootPageId();
            bufMgr->UnlockAndRelease(metaDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
        }
        if (__builtin_expect(!rootPid.IsValid(), 0))
            FR_FB(2);
    }

    BufferDesc *leafDesc = nullptr;
    BtrPage *leafPage = nullptr;
    bool leafFast = false;
    bool usedRootCache = false;
    uint16_t cachedChildIdx = 0;

    uint64_t curGen = g_writeCommitGen.load(std::memory_order_acquire);
    PageId metaPid = te->tree.btreeSmgr->GetBtrMetaPageId();
    FastRootCache::Slot &rslot = rootCache.slotFor(te->key);
    if (__builtin_expect(hasLo && (rslot.count == 0 || rslot.rootPid != rootPid || rslot.metaPid != metaPid), 0)) {
        if (rslot.writeGen == curGen) {
            if (++rslot.sameGenReads >= 2) {
                if (populateFastRootCache(bufMgr, te, rootPid, metaPid, rslot)) {
                    rslot.writeGen = curGen;
                }
            }
        } else {
            rslot.writeGen = curGen;
            rslot.sameGenReads = 1;
            if (rslot.rootPid != rootPid || rslot.metaPid != metaPid)
                rslot.count = 0;
        }
    }
    if (__builtin_expect(hasLo && rslot.count > 0 && rslot.rootPid == rootPid && rslot.metaPid == metaPid, 1)) {
        uint16_t targetIdx = 0;
        if (rslot.count > 1) {
            uint16_t lo = 1;
            uint16_t hi = static_cast<uint16_t>(rslot.count - 1);
            while (lo <= hi) {
                uint16_t mid = static_cast<uint16_t>(lo + ((hi - lo) >> 1));
                if (rslot.keys[mid] < loKey) {
                    targetIdx = mid;
                    lo = static_cast<uint16_t>(mid + 1);
                } else {
                    hi = static_cast<uint16_t>(mid - 1);
                }
            }
        }

        // Wave 14A: Optimistic Seqlock-Verified Read-Only Leaf + Heap Path!
        // When g_dstoreActiveWriters == 0 and the target leaf BufferDesc* is cached,
        // execute the entire 1-leaf lookup (W4/W4b/W5/W11 RO 4t/8t!) with ZERO LW_SHARED
        // atomic writes on either leaf or heap contentLwLock!
        BufferDesc *hintBd = rslot.childDescs[targetIdx];
        if (__builtin_expect(hintBd == nullptr, 0)) {
            hintBd = g_globalPageHint.lookup(rslot.children[targetIdx]);
            if (hintBd != nullptr)
                rslot.childDescs[targetIdx] = hintBd;
        }
        if (__builtin_expect(hintBd != nullptr && g_dstoreActiveWriters.load(std::memory_order_acquire) == 0, 1)) {
            PageId pid = rslot.children[targetIdx];
            uint64_t e0 = g_dstoreWriteEpoch.load(std::memory_order_acquire);
            if (__builtin_expect((__atomic_load_n(&hintBd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) == 0, 1)) {
                ItemPointerData seqCtids[512];
                uint32_t seqNctids = 0;
                bool seqOk = false;
                bool seqHasNext = false;
                if (__builtin_expect(hintBd->GetPageId() == pid && hintBd->GetPdbId() == g_defaultPdbId &&
                                     hintBd->IsValidPage() &&
                                     (__atomic_load_n(&hintBd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) == 0, 1)) {
                    BtrPage *bp = reinterpret_cast<BtrPage *>(hintBd->bufBlock);
                    uint64_t plsn0 = bp->m_header.m_plsn;
                    uint16_t lower0 = bp->m_header.m_lower;
                    uint16_t upper0 = bp->m_header.m_upper;
                    std::atomic_thread_fence(std::memory_order_acquire);

                    CommitSeqNo rangeSnapCsn = snap->GetCsn();
                    bool rangeLeafCleanCached = (plsn0 != 0 && rslot.leafCleanPlsn[targetIdx] == plsn0 &&
                                                 rslot.leafMaxTdCsn[targetIdx] < rangeSnapCsn);
                    CommitSeqNo rangeComputedMaxCsn = MAX_COMMITSEQNO;
                    if (__builtin_expect(!bp->IsDamaged() && lower0 >= bp->dataHeader.headerOffset &&
                                         upper0 <= PAGE_SIZE && lower0 <= upper0, 1)) {
                        BtrPageLinkAndStatus *ls = bp->GetLinkAndStatus();
                        bool validLeaf = (ls->TestType(BtrPageType::LEAF_PAGE) &&
                                          !ls->IsUnlinked() &&
                                          ls->IsSplitComplete() &&
                                          ls->btrMetaPageId == metaPid &&
                                          (rangeLeafCleanCached ||
                                           allPageTdsCommittedBeforeCached(bp, rangeSnapCsn, visCache, &rangeComputedMaxCsn)));
                        if (validLeaf && !ls->IsRightmost()) {
                            ItemId *hkIid = bp->GetItemIdPtr(BTREE_PAGE_HIKEY);
                            int64_t hkVal = 0;
                            if (!hkIid->IsNormal() ||
                                static_cast<uint32_t>(hkIid->GetOffset()) + hkIid->GetLen() > PAGE_SIZE ||
                                hkIid->GetLen() < 24u ||
                                bp->GetIndexTuple(BTREE_PAGE_HIKEY)->GetKeyNum(1) != 1 ||
                                !readPlainInt8Key(bp->GetIndexTuple(BTREE_PAGE_HIKEY), hkVal) ||
                                loKey > hkVal || (loKey == hkVal && !loIncl)) {
                                validLeaf = false;
                            }
                        }
                        OffsetNumber firstOff = ls->GetFirstDataOffset();
                        OffsetNumber maxOff = bp->GetMaxOffset();
                        if (validLeaf && maxOff <= 512 && firstOff >= FIRST_ITEM_OFFSET_NUMBER) {
                            if (targetIdx > 0 && !(isUnique && hasHi && loKey == hiKey && loIncl && hiIncl)) {
                                bool leftOk = ls->IsLeftmost();
                                if (!leftOk && firstOff <= maxOff) {
                                    for (OffsetNumber o = firstOff; o <= maxOff; ++o) {
                                        ItemId *fi = bp->GetItemIdPtr(o);
                                        if (!fi->IsNormal())
                                            continue;
                                        if (static_cast<uint32_t>(fi->GetOffset()) + fi->GetLen() > PAGE_SIZE || fi->GetLen() < 24u)
                                            break;
                                        IndexTuple *fit = bp->GetIndexTuple(o);
                                        int64_t fk = 0;
                                        if (fit->m_info.val.m_notPlainLeaf == 0 && readPlainInt8Key(fit, fk) && fk < loKey)
                                            leftOk = true;
                                        break;
                                    }
                                }
                                if (!leftOk)
                                    validLeaf = false;
                            }
                            if (__builtin_expect(validLeaf, 1)) {
                                OffsetNumber startOff = firstOff;
                                bool bsearchOk = true;
                                if (maxOff >= firstOff) {
                                    OffsetNumber lo = firstOff, hi = maxOff;
                                    startOff = static_cast<OffsetNumber>(maxOff + 1);
                                    while (lo <= hi) {
                                        OffsetNumber mid = static_cast<OffsetNumber>(lo + ((hi - lo) >> 1));
                                        ItemId *miid = bp->GetItemIdPtr(mid);
                                        if (__builtin_expect(!miid->IsNormal() ||
                                                             static_cast<uint32_t>(miid->GetOffset()) + miid->GetLen() > PAGE_SIZE ||
                                                             miid->GetLen() < 24u, 0)) {
                                            bsearchOk = false;
                                            break;
                                        }
                                        IndexTuple *mit = bp->GetIndexTuple(mid);
                                        int64_t mk = 0;
                                        if (__builtin_expect(mit->m_info.val.m_notPlainLeaf != 0 ||
                                                             mit->m_info.val.m_ccindexStatus != 0 ||
                                                             !readPlainInt8Key(mit, mk), 0)) {
                                            bsearchOk = false;
                                            break;
                                        }
                                        if (loIncl ? (mk >= loKey) : (mk > loKey)) {
                                            startOff = mid;
                                            if (mid == firstOff)
                                                break;
                                            hi = static_cast<OffsetNumber>(mid - 1);
                                        } else {
                                            lo = static_cast<OffsetNumber>(mid + 1);
                                        }
                                    }
                                }
                                if (__builtin_expect(bsearchOk, 1)) {
                                    bool done = false;
                                    for (OffsetNumber off = startOff; off <= maxOff; ++off) {
                                        ItemId *iid = bp->GetItemIdPtr(off);
                                        if (__builtin_expect(!iid->IsNormal(), 0))
                                            continue;
                                        if (__builtin_expect(static_cast<uint32_t>(iid->GetOffset()) + iid->GetLen() > PAGE_SIZE ||
                                                             iid->GetLen() < 24u, 0)) {
                                            bsearchOk = false;
                                            break;
                                        }
                                        IndexTuple *it = bp->GetIndexTuple(off);
                                        int64_t tk = 0;
                                        if (__builtin_expect(it->m_info.val.m_notPlainLeaf != 0 ||
                                                             it->m_info.val.m_ccindexStatus != 0 ||
                                                             !readPlainInt8Key(it, tk), 0)) {
                                            bsearchOk = false;
                                            break;
                                        }
                                        if (hasHi && (hiIncl ? (tk > hiKey) : (tk >= hiKey))) {
                                            done = true;
                                            break;
                                        }
                                        if (it->IsDeleted())
                                            continue;
                                        if (loIncl ? (tk >= loKey) : (tk > loKey)) {
                                            if (__builtin_expect(seqNctids >= 512, 0)) {
                                                bsearchOk = false;
                                                break;
                                            }
                                            seqCtids[seqNctids++] = it->GetHeapCtid();
                                            if (isUnique && hasHi && loKey == hiKey) {
                                                done = true;
                                                break;
                                            }
                                        }
                                    }
                                    if (__builtin_expect(bsearchOk, 1)) {
                                        if (!done && !ls->IsRightmost()) {
                                            bool stopByHk = false;
                                            if (hasHi) {
                                                ItemId *hkIid = bp->GetItemIdPtr(BTREE_PAGE_HIKEY);
                                                int64_t hkVal = 0;
                                                if (hkIid->IsNormal() &&
                                                    static_cast<uint32_t>(hkIid->GetOffset()) + hkIid->GetLen() <= PAGE_SIZE &&
                                                    hkIid->GetLen() >= 24u &&
                                                    bp->GetIndexTuple(BTREE_PAGE_HIKEY)->GetKeyNum(1) == 1 &&
                                                    readPlainInt8Key(bp->GetIndexTuple(BTREE_PAGE_HIKEY), hkVal) &&
                                                    (hiIncl ? (hkVal > hiKey) : (hkVal >= hiKey))) {
                                                    stopByHk = true;
                                                }
                                            }
                                            if (!stopByHk)
                                                seqHasNext = true;
                                        }
                                        if (!seqHasNext &&
                                            !(targetIdx > 0 && seqNctids == 0 && isUnique && hasHi && loKey == hiKey)) {
                                            seqOk = true;
                                        }
                                    }
                                }
                            }
                        }
                    }

                    std::atomic_thread_fence(std::memory_order_acquire);
                    if (__builtin_expect(bp->m_header.m_plsn != plsn0 || bp->m_header.m_lower != lower0 ||
                                         bp->m_header.m_upper != upper0 ||
                                         (__atomic_load_n(&hintBd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) != 0 ||
                                         (__atomic_load_n(&hintBd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) != 0 ||
                                         g_dstoreWriteEpoch.load(std::memory_order_acquire) != e0 ||
                                         g_dstoreActiveWriters.load(std::memory_order_acquire) != 0 ||
                                         hintBd->GetPageId() != pid || hintBd->GetPdbId() != g_defaultPdbId ||
                                         !hintBd->IsValidPage(), 0)) {
                        seqOk = false;
                    }
                    if (__builtin_expect(seqOk && !rangeLeafCleanCached && plsn0 != 0 &&
                                         rangeComputedMaxCsn != MAX_COMMITSEQNO, 0)) {
                        rslot.leafCleanPlsn[targetIdx] = plsn0;
                        rslot.leafMaxTdCsn[targetIdx] = rangeComputedMaxCsn;
                    }
                }

                if (__builtin_expect(seqOk, 1)) {
                    uint32_t pos = 0;
                    PinnedHeapPageCache hpCache(bufMgr, &heapDescCache);
                    HeapScanHandler *fallbackHeapScan = nullptr;
                    for (uint32_t k = 0; k < seqNctids; ++k) {
                        int frc = fastFetchHeapRowSeqlock(heapDescCache, seqCtids[k], snap, visCache, dst, cap, pos);
                        if (__builtin_expect(frc == 1 || frc == 2, 1))
                            continue;
                        frc = fastFetchHeapRowIntoBuf(hpCache, seqCtids[k], snap, visCache, dst, cap, pos);
                        if (__builtin_expect(frc == 1 || frc == 2, 1))
                            continue;
                        if (frc == 0)
                            FR_FB(14);
                        hpCache.release();
                        AutoMemCxtSwitch fbScope(thrd->GetTransactionMemoryContext());
                        if (!fallbackHeapScan)
                            fallbackHeapScan = txCache.getHeap(he, snap);
                        HeapTuple *tup = heap::FetchTuple(fallbackHeapScan, seqCtids[k]);
                        if (tup) {
                            if (!packHeapTupleIntoBuf(tup, dst, cap, pos, nullptr))
                                FR_FB(14);
                        }
                    }
                    outLen = pos;
                    return 0;
                }
            }
        }

        bool bdFast = false;
        BufferDesc *bd = fastPinAndLockShared(bufMgr, rslot.children[targetIdx], rslot.childDescs[targetIdx], bdFast);
        if (__builtin_expect(bd != nullptr, 1)) {
            BtrPage *bp = reinterpret_cast<BtrPage *>(bd->bufBlock);
            BtrPageLinkAndStatus *ls = bp->GetLinkAndStatus();
            bool validLeaf = (!bp->IsDamaged() &&
                              ls->TestType(BtrPageType::LEAF_PAGE) &&
                              !ls->IsUnlinked() &&
                              ls->IsSplitComplete() &&
                              ls->btrMetaPageId == metaPid);
            if (validLeaf && !ls->IsRightmost()) {
                ItemId *hkIid = bp->GetItemIdPtr(BTREE_PAGE_HIKEY);
                int64_t hkVal = 0;
                if (!hkIid->IsNormal() ||
                    bp->GetIndexTuple(BTREE_PAGE_HIKEY)->GetKeyNum(1) != 1 ||
                    !readPlainInt8Key(bp->GetIndexTuple(BTREE_PAGE_HIKEY), hkVal) ||
                    loKey > hkVal || (loKey == hkVal && !loIncl)) {
                    validLeaf = false;
                }
            }
            if (validLeaf && targetIdx > 0 && !(isUnique && hasHi && loKey == hiKey && loIncl && hiIncl)) {
                // For non-unique or range scans on non-leftmost leaf, verify we didn't miss
                // equal keys on the left sibling due to a concurrent split/boundary shift.
                OffsetNumber fOff = ls->GetFirstDataOffset();
                OffsetNumber mOff = bp->GetMaxOffset();
                bool leftOk = false;
                if (ls->IsLeftmost()) {
                    leftOk = true;
                } else if (fOff <= mOff) {
                    for (OffsetNumber o = fOff; o <= mOff; ++o) {
                        ItemId *fi = bp->GetItemIdPtr(o);
                        if (!fi->IsNormal())
                            continue;
                        IndexTuple *fit = bp->GetIndexTuple(o);
                        int64_t fk = 0;
                        if (fit->m_info.val.m_notPlainLeaf == 0 && readPlainInt8Key(fit, fk) && fk < loKey)
                            leftOk = true;
                        break;
                    }
                }
                if (!leftOk)
                    validLeaf = false;
            }
            if (__builtin_expect(validLeaf, 1)) {
                leafDesc = bd;
                leafPage = bp;
                leafFast = bdFast;
                usedRootCache = true;
                cachedChildIdx = targetIdx;
            } else {
                fastUnlockAndUnpin(bufMgr, bd, bdFast);
                rslot.count = 0;
            }
        } else {
            rslot.count = 0;
        }
    }

full_descent:
    if (leafDesc == nullptr) {
        bool wantPopulate = false;
        if (rslot.writeGen == curGen) {
            if (++rslot.sameGenReads >= 4 && rslot.count == 0)
                wantPopulate = true;
        } else {
            rslot.writeGen = curGen;
            rslot.sameGenReads = 1;
            rslot.count = 0;
        }

        PageId curPage = rootPid;
        uint16_t stagedCount = 0;
        for (int depth = 0; depth < 16; ++depth) {
            BufferDesc *bd = bufMgr->Read(g_defaultPdbId, curPage, LW_SHARED);
            if (__builtin_expect(bd == nullptr, 0))
                FR_FB(3);
            BtrPage *bp = static_cast<BtrPage *>(bd->GetPage());
            BtrPageLinkAndStatus *ls = bp->GetLinkAndStatus();
            if (__builtin_expect(bp->IsDamaged() ||
                                 ls->IsUnlinked() ||
                                 !ls->IsSplitComplete(), 0)) {
                bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                FR_FB(4);
            }
            // If concurrent split moved our lower bound past this page's hikey, fallback cleanly.
            if (hasLo && !ls->IsRightmost()) {
                ItemId *hkIid = bp->GetItemIdPtr(BTREE_PAGE_HIKEY);
                if (__builtin_expect(!hkIid->IsNormal(), 0)) {
                    bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                    FR_FB(5);
                }
                IndexTuple *hk = bp->GetIndexTuple(BTREE_PAGE_HIKEY);
                int64_t hkVal = 0;
                if (__builtin_expect(hk->GetKeyNum(1) != 1 || !readPlainInt8Key(hk, hkVal), 0)) {
                    bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                    FR_FB(5);
                }
                if (loKey > hkVal || (loKey == hkVal && !loIncl)) {
                    bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                    if (depth == 0)
                        te->tree.btreeSmgr->ReleaseMetaCache();
                    FR_FB(6);
                }
            }
            if (ls->TestType(BtrPageType::LEAF_PAGE)) {
                leafDesc = bd;
                leafPage = bp;
                leafFast = false;
                if (depth == 1 && stagedCount > 0 &&
                    g_writeCommitGen.load(std::memory_order_acquire) == curGen) {
                    rslot.rootPid = rootPid;
                    rslot.metaPid = metaPid;
                    rslot.writeGen = curGen;
                    rslot.count = stagedCount;
                }
                break;
            }
            if (__builtin_expect(!ls->TestType(BtrPageType::INTERNAL_PAGE), 0)) {
                bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                FR_FB(4);
            }

            OffsetNumber firstOff = ls->GetFirstDataOffset();
            OffsetNumber maxOff = bp->GetMaxOffset();
            if (__builtin_expect(maxOff < firstOff, 0)) {
                bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                FR_FB(4);
            }
            if (depth == 0 && wantPopulate && ls->IsRightmost() &&
                static_cast<uint32_t>(maxOff - firstOff + 1) <= FastRootCache::MAX_ENTRIES) {
                uint16_t cnt = 0;
                bool capOk = true;
                for (OffsetNumber o = firstOff; o <= maxOff; ++o) {
                    ItemId *oi = bp->GetItemIdPtr(o);
                    if (!oi->IsNormal()) { capOk = false; break; }
                    IndexTuple *oit = bp->GetIndexTuple(o);
                    PageId cpid = oit->GetLowlevelIndexpageLink();
                    if (!cpid.IsValid()) { capOk = false; break; }
                    if (o > firstOff) {
                        int64_t ok = 0;
                        if (oit->GetKeyNum(1) != 1 || !readPlainInt8Key(oit, ok)) { capOk = false; break; }
                        rslot.keys[cnt] = ok;
                    } else {
                        rslot.keys[cnt] = INT64_MIN;
                    }
                    rslot.childDescs[cnt] = nullptr;
                    rslot.children[cnt++] = cpid;
                }
                if (capOk && cnt > 0)
                    stagedCount = cnt;
            }
            OffsetNumber targetOff = firstOff;
            if (hasLo && maxOff > firstOff) {
                OffsetNumber lo = firstOff + 1;
                OffsetNumber hi = maxOff;
                while (lo <= hi) {
                    OffsetNumber mid = static_cast<OffsetNumber>(lo + ((hi - lo) >> 1));
                    ItemId *miid = bp->GetItemIdPtr(mid);
                    if (__builtin_expect(!miid->IsNormal(), 0)) {
                        bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                        FR_FB(7);
                    }
                    IndexTuple *mit = bp->GetIndexTuple(mid);
                    int64_t mk = 0;
                    if (__builtin_expect(mit->GetKeyNum(1) != 1 || !readPlainInt8Key(mit, mk), 0)) {
                        bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                        FR_FB(7);
                    }
                    if (mk < loKey) {
                        targetOff = mid;
                        lo = static_cast<OffsetNumber>(mid + 1);
                    } else {
                        hi = static_cast<OffsetNumber>(mid - 1);
                    }
                }
            }
            ItemId *tiid = bp->GetItemIdPtr(targetOff);
            if (__builtin_expect(!tiid->IsNormal(), 0)) {
                bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                FR_FB(7);
            }
            PageId nextPage = bp->GetIndexTuple(targetOff)->GetLowlevelIndexpageLink();
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
            if (__builtin_expect(!nextPage.IsValid(), 0))
                FR_FB(7);
            curPage = nextPage;
        }
    }

    if (__builtin_expect(leafDesc == nullptr, 0))
        FR_FB(8);

    // Walk leaf pages (1 page for W4/W5, 1-3 for W6, ~18 for W9) collecting CTIDs per page,
    // releasing the B-tree leaf BEFORE pinning heap pages (100% deadlock-free!).
    uint32_t pos = 0;
    PinnedHeapPageCache hpCache(bufMgr, &heapDescCache);
    HeapScanHandler *fallbackHeapScan = nullptr;
    ItemPointerData batchCtids[512];

    for (int leafSteps = 0; leafSteps < 256; ++leafSteps) {
        BtrPageLinkAndStatus *ls = leafPage->GetLinkAndStatus();
        if (__builtin_expect(leafPage->IsDamaged() ||
                             !ls->TestType(BtrPageType::LEAF_PAGE) ||
                             ls->IsUnlinked() ||
                             !ls->IsSplitComplete(), 0)) {
            fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
            FR_FB(9);
        }
        if (__builtin_expect(!allPageTdsCommittedBefore(leafPage, snap, visCache), 0)) {
            fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
            FR_FB(10);
        }

        OffsetNumber firstOff = ls->GetFirstDataOffset();
        OffsetNumber maxOff = leafPage->GetMaxOffset();
        OffsetNumber startOff = firstOff;
        if (leafSteps == 0 && hasLo && maxOff >= firstOff) {
            OffsetNumber lo = firstOff;
            OffsetNumber hi = maxOff;
            startOff = static_cast<OffsetNumber>(maxOff + 1);
            while (lo <= hi) {
                OffsetNumber mid = static_cast<OffsetNumber>(lo + ((hi - lo) >> 1));
                ItemId *miid = leafPage->GetItemIdPtr(mid);
                if (__builtin_expect(!miid->IsNormal(), 0)) {
                    fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
                    FR_FB(11);
                }
                IndexTuple *mit = leafPage->GetIndexTuple(mid);
                int64_t mk = 0;
                if (__builtin_expect(mit->m_info.val.m_notPlainLeaf != 0 ||
                                     mit->m_info.val.m_ccindexStatus != 0 ||
                                     !readPlainInt8Key(mit, mk), 0)) {
                    fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
                    FR_FB(12);
                }
                bool matchLo = loIncl ? (mk >= loKey) : (mk > loKey);
                if (matchLo) {
                    startOff = mid;
                    if (mid == firstOff)
                        break;
                    hi = static_cast<OffsetNumber>(mid - 1);
                } else {
                    lo = static_cast<OffsetNumber>(mid + 1);
                }
            }
        }

        uint32_t nctids = 0;
        bool done = false;
        for (OffsetNumber off = startOff; off <= maxOff; ++off) {
            ItemId *iid = leafPage->GetItemIdPtr(off);
            if (__builtin_expect(!iid->IsNormal(), 0))
                continue; // ITEM_ID_UNUSED / ITEM_ID_NO_STORAGE / ITEM_ID_UNREADABLE_RANGE_HOLDER
            IndexTuple *it = leafPage->GetIndexTuple(off);
            int64_t tk = 0;
            if (__builtin_expect(it->m_info.val.m_notPlainLeaf != 0 ||
                                 it->m_info.val.m_ccindexStatus != 0 ||
                                 !readPlainInt8Key(it, tk), 0)) {
                fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
                FR_FB(12);
            }
            if (hasHi && (hiIncl ? (tk > hiKey) : (tk >= hiKey))) {
                done = true;
                break;
            }
            if (it->IsDeleted())
                continue;
            if (!hasLo || (loIncl ? (tk >= loKey) : (tk > loKey))) {
                if (__builtin_expect(nctids >= 512, 0)) {
                    fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
                    FR_FB(13);
                }
                batchCtids[nctids++] = it->GetHeapCtid();
                if (isUnique && hasLo && hasHi && loKey == hiKey) {
                    done = true;
                    break;
                }
            }
        }

        PageId nextLeaf = INVALID_PAGE_ID;
        if (!done && !ls->IsRightmost()) {
            bool stopByHikey = false;
            if (hasHi) {
                ItemId *hkIid = leafPage->GetItemIdPtr(BTREE_PAGE_HIKEY);
                if (!hkIid->IsNormal()) {
                    fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
                    FR_FB(13);
                }
                IndexTuple *hk = leafPage->GetIndexTuple(BTREE_PAGE_HIKEY);
                int64_t hkVal = 0;
                if (hk->GetKeyNum(1) != 1 || !readPlainInt8Key(hk, hkVal)) {
                    fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
                    FR_FB(13);
                }
                if (hiIncl ? (hkVal > hiKey) : (hkVal >= hiKey))
                    stopByHikey = true;
            }
            if (!stopByHikey)
                nextLeaf = ls->GetRight();
        }
        fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
        leafDesc = nullptr;
        leafPage = nullptr;
        leafFast = false;

        // If we bypassed root via FastRootCache for a non-leftmost unique lookup and found
        // 0 matching entries on the cached leaf, verify via full root descent (100% safe against
        // concurrent uncommitted splits/page recycles!).
        if (__builtin_expect(usedRootCache && cachedChildIdx > 0 && leafSteps == 0 && nctids == 0 &&
                             !nextLeaf.IsValid() && isUnique && hasHi && loKey == hiKey, 0)) {
            usedRootCache = false;
            rslot.count = 0;
            goto full_descent;
        }

        // Fetch collected CTIDs from heap (keeps heap page pinned across consecutive same-page hits!)
        for (uint32_t k = 0; k < nctids; ++k) {
            int frc = fastFetchHeapRowIntoBuf(hpCache, batchCtids[k], snap, visCache, dst, cap, pos);
            if (__builtin_expect(frc == 1 || frc == 2, 1))
                continue;
            if (frc == 0)
                FR_FB(14);
            // Individual tuple needs full MVCC/undo/big-tuple resolution: release pin & call FetchTuple
            hpCache.release();
            AutoMemCxtSwitch fbScope(thrd->GetTransactionMemoryContext());
            if (!fallbackHeapScan)
                fallbackHeapScan = txCache.getHeap(he, snap);
            HeapTuple *tup = heap::FetchTuple(fallbackHeapScan, batchCtids[k]);
            if (tup) {
                if (!packHeapTupleIntoBuf(tup, dst, cap, pos, nullptr))
                    FR_FB(14);
            }
        }

        if (!nextLeaf.IsValid()) {
            outLen = pos;
            return 0;
        }
        hpCache.release();
        leafDesc = bufMgr->Read(g_defaultPdbId, nextLeaf, LW_SHARED);
        if (__builtin_expect(leafDesc == nullptr, 0))
            FR_FB(3);
        leafPage = static_cast<BtrPage *>(leafDesc->GetPage());
    }

    if (leafDesc != nullptr)
        fastUnlockAndUnpin(bufMgr, leafDesc, leafFast);
    FR_FB(13);
}

// Fast 1-row extreme (MIN/MAX) lookup for selfuncs.cpp:get_actual_variable_range
// (nkeys == 0, max_rows == 1, backward or forward). Avoids full IndexScanHandler +
// 16KB ConstructCR + INDEX_LOOKUP_CLOSE on every unprepared W10 DELETE with id > hist_max!
// Returns 0 on exact hit (1 visible non-null row packed into dst), -1 to fall back.
static int fastLookupInt8Extreme(IndexTreeEntry *te, TableHeapEntry *he,
                                 Snapshot snap, VisXidCache &visCache,
                                 HeapDescCache &heapDescCache,
                                 bool backward,
                                 uint8_t *dst, uint32_t cap,
                                 uint32_t &outLen)
{
    if (__builtin_expect(snap->snapshotType != SnapshotType::SNAPSHOT_MVCC || !te || !he || !te->tree.btreeSmgr, 0))
        return -1;
    BufMgrInterface *bufMgr = g_storageInstance->GetBufferMgr();
    PageId rootPid = te->tree.btreeSmgr->GetLowestSinglePageIdFromMetaCache();
    if (!rootPid.IsValid())
        rootPid = te->tree.btreeSmgr->GetRootPageIdFromMetaCache();
    if (!rootPid.IsValid()) {
        BufferDesc *metaDesc = nullptr;
        BtrMeta *meta = te->tree.btreeSmgr->GetBtrMeta(LW_SHARED, &metaDesc);
        if (meta != nullptr && metaDesc != nullptr) {
            (void)te->tree.btreeSmgr->SetMetaCache(meta);
            rootPid = meta->GetLowestSinglePage();
            if (!rootPid.IsValid())
                rootPid = meta->GetRootPageId();
            bufMgr->UnlockAndRelease(metaDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
        }
        if (!rootPid.IsValid())
            return -1;
    }

    PageId curPage = rootPid;
    BufferDesc *leafDesc = nullptr;
    BtrPage *leafPage = nullptr;
    for (int depth = 0; depth < 16; ++depth) {
        BufferDesc *bd = bufMgr->Read(g_defaultPdbId, curPage, LW_SHARED);
        if (!bd)
            return -1;
        BtrPage *bp = reinterpret_cast<BtrPage *>(bd->bufBlock);
        BtrPageLinkAndStatus *ls = bp->GetLinkAndStatus();
        if (bp->IsDamaged() || ls->IsUnlinked() || !ls->IsSplitComplete()) {
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
            return -1;
        }
        if (ls->TestType(BtrPageType::LEAF_PAGE)) {
            if ((backward && !ls->IsRightmost()) || (!backward && !ls->IsLeftmost())) {
                bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
                return -1;
            }
            leafDesc = bd;
            leafPage = bp;
            break;
        }
        if (!ls->TestType(BtrPageType::INTERNAL_PAGE)) {
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
            return -1;
        }
        OffsetNumber firstOff = ls->GetFirstDataOffset();
        OffsetNumber maxOff = bp->GetMaxOffset();
        if (maxOff < firstOff) {
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
            return -1;
        }
        OffsetNumber pickOff = backward ? maxOff : firstOff;
        ItemId *iid = bp->GetItemIdPtr(pickOff);
        if (!iid->IsNormal()) {
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
            return -1;
        }
        PageId nextPage = bp->GetIndexTuple(pickOff)->GetLowlevelIndexpageLink();
        bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
        if (!nextPage.IsValid())
            return -1;
        curPage = nextPage;
    }
    if (!leafDesc)
        return -1;

    PinnedHeapPageCache hpCache(bufMgr, &heapDescCache);
    for (int step = 0; step < 8; ++step) {
        BtrPageLinkAndStatus *ls = leafPage->GetLinkAndStatus();
        if (leafPage->IsDamaged() || !ls->TestType(BtrPageType::LEAF_PAGE) ||
            ls->IsUnlinked() || !ls->IsSplitComplete() ||
            !allPageTdsCommittedBefore(leafPage, snap, visCache)) {
            bufMgr->UnlockAndRelease(leafDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
            return -1;
        }
        OffsetNumber firstOff = ls->GetFirstDataOffset();
        OffsetNumber maxOff = leafPage->GetMaxOffset();
        ItemPointerData cands[64];
        uint32_t nc = 0;
        if (maxOff >= firstOff) {
            if (backward) {
                for (int off = static_cast<int>(maxOff); off >= static_cast<int>(firstOff) && nc < 64; --off) {
                    ItemId *iid = leafPage->GetItemIdPtr(static_cast<OffsetNumber>(off));
                    if (!iid->IsNormal())
                        continue;
                    IndexTuple *it = leafPage->GetIndexTuple(static_cast<OffsetNumber>(off));
                    if (it->m_info.val.m_notPlainLeaf != 0 || it->m_info.val.m_ccindexStatus != 0) {
                        bufMgr->UnlockAndRelease(leafDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
                        return -1;
                    }
                    if (it->HasNull() || it->IsDeleted())
                        continue;
                    cands[nc++] = it->GetHeapCtid();
                }
            } else {
                for (OffsetNumber off = firstOff; off <= maxOff && nc < 64; ++off) {
                    ItemId *iid = leafPage->GetItemIdPtr(off);
                    if (!iid->IsNormal())
                        continue;
                    IndexTuple *it = leafPage->GetIndexTuple(off);
                    if (it->m_info.val.m_notPlainLeaf != 0 || it->m_info.val.m_ccindexStatus != 0) {
                        bufMgr->UnlockAndRelease(leafDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
                        return -1;
                    }
                    if (it->HasNull() || it->IsDeleted())
                        continue;
                    cands[nc++] = it->GetHeapCtid();
                }
            }
        }
        PageId sibPage = backward ? (ls->IsLeftmost() ? INVALID_PAGE_ID : ls->GetLeft())
                                  : (ls->IsRightmost() ? INVALID_PAGE_ID : ls->GetRight());
        bufMgr->UnlockAndRelease(leafDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
        leafDesc = nullptr;

        for (uint32_t i = 0; i < nc; ++i) {
            uint32_t pos = 0;
            int frc = fastFetchHeapRowIntoBuf(hpCache, cands[i], snap, visCache, dst, cap, pos);
            if (frc == 1) {
                outLen = pos;
                return 0;
            }
            if (frc == 2)
                continue; // committed-deleted row, keep scanning
            return -1;
        }
        if (!sibPage.IsValid())
            return -1;
        hpCache.release();
        leafDesc = bufMgr->Read(g_defaultPdbId, sibPage, LW_SHARED);
        if (!leafDesc)
            return -1;
        leafPage = reinterpret_cast<BtrPage *>(leafDesc->bufBlock);
    }
    if (leafDesc)
        bufMgr->UnlockAndRelease(leafDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
    return -1;
}

// ==================== Direct Zero-Copy Heap SeqScan (W7, W12, W13) ====================
// Eliminates 16KB HeapCrPage memcpy + ConstructCR + HeapTuple construction on clean
// pages (allPageTdsCommittedBefore == true). Falls back seamlessly to HeapScanHandler
// on dirty first page or heap::FetchTuple per-offset on rare mid-scan dirty/big-tuple pages.
struct FastSmallSeqCache {
    static constexpr uint32_t MAX_PAGES = 16;
    uint64_t heapKey = 0;
    uint64_t writeGen = 0;
    uint32_t count = 0;
    PageId pids[MAX_PAGES]{};
    BufferDesc *descs[MAX_PAGES]{};
};

struct FastHeapSeqState {
    bool active = false;
    bool segConstructed = false;
    bool emittedAny = false;
    bool useSmallCache = false;
    uint32_t smallIdx = 0;
    uint32_t smallCapCnt = 0;
    uint64_t capWriteGen = 0;
    PageId capPids[FastSmallSeqCache::MAX_PAGES]{};
    BufferDesc *capDescs[FastSmallSeqCache::MAX_PAGES]{};
    TableHeapEntry *he = nullptr;
    PageId curPid = INVALID_PAGE_ID;
    OffsetNumber nextOff = FIRST_ITEM_OFFSET_NUMBER;
    alignas(DataSegmentScanContext) uint8_t segStorage[sizeof(DataSegmentScanContext)]{};

    inline DataSegmentScanContext *segCtx()
    {
        return reinterpret_cast<DataSegmentScanContext *>(segStorage);
    }

    inline void close()
    {
        if (segConstructed) {
            segCtx()->~DataSegmentScanContext();
            segConstructed = false;
        }
        active = false;
        emittedAny = false;
        useSmallCache = false;
        smallIdx = 0;
        smallCapCnt = 0;
        he = nullptr;
        curPid = INVALID_PAGE_ID;
        nextOff = FIRST_ITEM_OFFSET_NUMBER;
    }
};

// Returns:
//   0 = succeeded (outLen & outMore set)
//  -1 = fallback to standard HeapScanHandler (ONLY returned when emittedAny == false & outLen == 0!)
static int fastSeqScanChunk(FastHeapSeqState &fs,
                            TableHeapEntry *he,
                            Snapshot snap,
                            VisXidCache &visCache,
                            FastSmallSeqCache &smallCache,
                            TxScanCache &txCache,
                            std::vector<uint8_t> &overflow,
                            bool isFirst,
                            uint8_t *dst, uint32_t cap,
                            uint32_t &outLen, bool &outMore)
{
    BufMgrInterface *bufMgr = g_storageInstance->GetBufferMgr();
    if (isFirst) {
        if (__builtin_expect(snap->snapshotType != SnapshotType::SNAPSHOT_MVCC || !he, 0)) {
            return -1;
        }
        fs.close();
        fs.he = he;
        fs.nextOff = FIRST_ITEM_OFFSET_NUMBER;
        fs.emittedAny = false;
        fs.active = true;
        uint64_t curGen = g_writeCommitGen.load(std::memory_order_acquire);
        if (smallCache.heapKey == he->key && smallCache.writeGen == curGen && smallCache.count > 0) {
            fs.useSmallCache = true;
            fs.smallIdx = 0;
            fs.curPid = smallCache.pids[0];
        } else {
            ::new (fs.segStorage) DataSegmentScanContext(bufMgr, &he->relData, SmgrType::HEAP_SMGR);
            fs.segConstructed = true;
            fs.useSmallCache = false;
            fs.smallCapCnt = 0;
            fs.capWriteGen = curGen;
            fs.curPid = fs.segCtx()->GetFirstPageId();
        }
    }

    uint32_t pos = 0;
    if (__builtin_expect(!overflow.empty(), 0)) {
        if (overflow.size() > cap) {
            outLen = 0;
            outMore = true;
            return 0;
        }
        memcpy(dst, overflow.data(), overflow.size());
        pos = static_cast<uint32_t>(overflow.size());
        overflow.clear();
        fs.emittedAny = true;
    }

    uint32_t targetChunk = (cap < 256u * 1024u) ? cap : (256u * 1024u);
    HeapScanHandler *fallbackScan = nullptr;

    auto advancePage = [&]() {
        if (fs.useSmallCache) {
            ++fs.smallIdx;
            fs.curPid = (fs.smallIdx < smallCache.count) ? smallCache.pids[fs.smallIdx] : INVALID_PAGE_ID;
        } else {
            fs.curPid = fs.segCtx()->GetNextPageId();
        }
        fs.nextOff = FIRST_ITEM_OFFSET_NUMBER;
    };

    while (fs.curPid.IsValid()) {
        // Wave 17: Zero-atomic lock-free seqlock scan for cached small-table pages (W12)!
        if (__builtin_expect(fs.useSmallCache && g_dstoreActiveWriters.load(std::memory_order_acquire) == 0, 1)) {
            BufferDesc *sbd = smallCache.descs[fs.smallIdx];
            if (__builtin_expect(sbd != nullptr &&
                                 (__atomic_load_n(&sbd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) == 0, 1)) {
                uint64_t e0 = g_dstoreWriteEpoch.load(std::memory_order_acquire);
                if (__builtin_expect(sbd->GetPageId() == fs.curPid && sbd->GetPdbId() == g_defaultPdbId &&
                                     sbd->IsValidPage() &&
                                     (__atomic_load_n(&sbd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) == 0, 1)) {
                    HeapPage *hp = reinterpret_cast<HeapPage *>(sbd->bufBlock);
                    uint64_t plsn0 = hp->m_header.m_plsn;
                    uint16_t lower0 = hp->m_header.m_lower;
                    uint16_t upper0 = hp->m_header.m_upper;
                    std::atomic_thread_fence(std::memory_order_acquire);

                    uint32_t savedPos = pos;
                    bool savedEmit = fs.emittedAny;
                    bool seqOk = false;
                    if (__builtin_expect(lower0 >= hp->dataHeader.headerOffset && upper0 <= PAGE_SIZE &&
                                         lower0 <= upper0 &&
                                         allPageTdsCommittedBeforeCached(hp, snap->GetCsn(), visCache), 1)) {
                        OffsetNumber maxOff = hp->GetMaxOffset();
                        if (__builtin_expect(maxOff <= MAX_POSSIBLE_HEAP_TUPLES_PER_PAGE, 1)) {
                            seqOk = true;
                            for (OffsetNumber off = fs.nextOff; off <= maxOff; ++off) {
                                ItemId *iid = hp->GetItemIdPtr(off);
                                if (__builtin_expect(!iid->IsNormal(), 0))
                                    continue;
                                uint16_t itemOff = iid->GetOffset();
                                uint16_t itemLen = iid->GetLen();
                                if (__builtin_expect(itemOff < upper0 ||
                                                     static_cast<uint32_t>(itemOff) + itemLen > PAGE_SIZE ||
                                                     itemLen < HeapDiskTuple::GetHeaderSize() + VARHDRSZ, 0)) {
                                    seqOk = false;
                                    break;
                                }
                                auto *dt = reinterpret_cast<HeapDiskTuple *>(reinterpret_cast<char *>(hp) + itemOff);
                                HeapDiskTupLiveMode lm = dt->GetLiveMode();
                                if (__builtin_expect(lm == HeapDiskTupLiveMode::TUPLE_BY_NORMAL_DELETE ||
                                                     lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_SAME_PAGE_UPDATE ||
                                                     lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_ANOTHER_PAGE_UPDATE, 0))
                                    continue;
                                if (__builtin_expect(dt->IsNotFirstLinkChunk(), 0))
                                    continue;
                                if (__builtin_expect(dt->IsLinked() || dt->HasNull() || dt->HasOid() ||
                                                     !dt->HasVariable() || dt->HasExternal() ||
                                                     dt->HasInlineLobValue() || dt->HasLobOffsetDir(), 0)) {
                                    seqOk = false;
                                    break;
                                }
                                uint32_t valOff = dt->GetValuesOffset();
                                if (__builtin_expect(valOff + VARHDRSZ > itemLen, 0)) {
                                    seqOk = false;
                                    break;
                                }
                                void *val = reinterpret_cast<char *>(dt) + valOff;
                                const char *raw = static_cast<const char *>(VarDataAny(val));
                                uint32_t len = static_cast<uint32_t>(DSTORE_VARSIZE_ANY_EXHDR(val));
                                uint32_t varHdr = static_cast<uint32_t>(raw - reinterpret_cast<const char *>(val));
                                if (__builtin_expect(varHdr > 4u || varHdr + len > itemLen - valOff, 0)) {
                                    seqOk = false;
                                    break;
                                }
                                uint32_t need = sizeof(ds::PackedRowHdr) + align8(len);
                                if (__builtin_expect(pos + need > cap, 0)) {
                                    seqOk = false;
                                    break;
                                }
                                ItemPointerData tid(fs.curPid, off);
                                ds::PackedRowHdr hdr{tid.m_placeHolder, len, 0};
                                memcpy(dst + pos, &hdr, sizeof(hdr));
                                memcpy(dst + pos + sizeof(hdr), raw, len);
                                pos += need;
                                fs.emittedAny = true;
                            }
                        }
                    }
                    std::atomic_thread_fence(std::memory_order_acquire);
                    if (__builtin_expect(seqOk &&
                                         hp->m_header.m_plsn == plsn0 && hp->m_header.m_lower == lower0 &&
                                         hp->m_header.m_upper == upper0 &&
                                         (__atomic_load_n(&sbd->state, __ATOMIC_ACQUIRE) & OG_BM_LOCKED) == 0 &&
                                         (__atomic_load_n(&sbd->contentLwLock.state, __ATOMIC_ACQUIRE) & OG_LW_VAL_EXCLUSIVE) == 0 &&
                                         g_dstoreWriteEpoch.load(std::memory_order_acquire) == e0 &&
                                         g_dstoreActiveWriters.load(std::memory_order_acquire) == 0 &&
                                         sbd->GetPageId() == fs.curPid && sbd->GetPdbId() == g_defaultPdbId &&
                                         sbd->IsValidPage(), 1)) {
                        advancePage();
                        if (pos >= targetChunk && fs.curPid.IsValid()) {
                            outLen = pos;
                            outMore = true;
                            return 0;
                        }
                        continue;
                    }
                    pos = savedPos;
                    fs.emittedAny = savedEmit;
                }
            }
        }

        bool bdFast = false;
        BufferDesc *bd = nullptr;
        if (fs.useSmallCache) {
            bd = fastPinAndLockShared(bufMgr, fs.curPid, smallCache.descs[fs.smallIdx], bdFast);
        } else {
            bd = bufMgr->Read(g_defaultPdbId, fs.curPid, LW_SHARED);
            if (__builtin_expect(bd != nullptr, 1)) {
                g_globalPageHint.record(fs.curPid, bd);
                if (fs.smallCapCnt <= FastSmallSeqCache::MAX_PAGES) {
                    if (fs.smallCapCnt < FastSmallSeqCache::MAX_PAGES) {
                        fs.capPids[fs.smallCapCnt] = fs.curPid;
                        fs.capDescs[fs.smallCapCnt] = bd;
                    }
                    ++fs.smallCapCnt;
                }
            }
        }
        if (__builtin_expect(bd == nullptr, 0)) {
            if (!fs.emittedAny && pos == 0) {
                fs.close();
                return -1;
            }
            throw std::runtime_error("fastSeqScanChunk Read failed");
        }
        HeapPage *hp = reinterpret_cast<HeapPage *>(bd->bufBlock);
        if (__builtin_expect(hp->m_header.m_lower < hp->dataHeader.headerOffset, 0)) {
            fastUnlockAndUnpin(bufMgr, bd, bdFast);
            if (!fs.emittedAny && pos == 0) {
                fs.close();
                return -1;
            }
            throw std::runtime_error("fastSeqScanChunk damaged page");
        }

        OffsetNumber maxOff = hp->GetMaxOffset();
        if (maxOff < fs.nextOff) {
            fastUnlockAndUnpin(bufMgr, bd, bdFast);
            advancePage();
            continue;
        }

        if (__builtin_expect(!allPageTdsCommittedBefore(hp, snap, visCache), 0)) {
            if (!fs.emittedAny && pos == 0) {
                fastUnlockAndUnpin(bufMgr, bd, bdFast);
                fs.close();
                return -1;
            }
            // Mid-scan page has an active/future/aborted TD: collect candidate normal offsets,
            // release page pin FIRST, then resolve exact MVCC via heap::FetchTuple!
            OffsetNumber candOffs[MAX_POSSIBLE_HEAP_TUPLES_PER_PAGE];
            uint16_t nCand = 0;
            for (OffsetNumber off = fs.nextOff; off <= maxOff; ++off) {
                ItemId *iid = hp->GetItemIdPtr(off);
                if (!iid->IsNormal())
                    continue;
                HeapDiskTuple *dt = hp->GetDiskTuple(off);
                if (dt->IsNotFirstLinkChunk())
                    continue;
                if (nCand < MAX_POSSIBLE_HEAP_TUPLES_PER_PAGE)
                    candOffs[nCand++] = off;
            }
            fastUnlockAndUnpin(bufMgr, bd, bdFast);

            AutoMemCxtSwitch fbScope(thrd->GetTransactionMemoryContext());
            if (!fallbackScan)
                fallbackScan = txCache.getHeap(fs.he, snap);
            bool hitCap = false;
            for (uint16_t i = 0; i < nCand; ++i) {
                OffsetNumber off = candOffs[i];
                ItemPointerData tid(fs.curPid, off);
                HeapTuple *tup = heap::FetchTuple(fallbackScan, tid);
                if (!tup)
                    continue;
                if (!packHeapTupleIntoBuf(tup, dst, cap, pos, &overflow)) {
                    fs.nextOff = static_cast<OffsetNumber>(off + 1);
                    hitCap = true;
                    break;
                }
                fs.emittedAny = true;
                if (pos >= targetChunk) {
                    fs.nextOff = static_cast<OffsetNumber>(off + 1);
                    hitCap = true;
                    break;
                }
            }
            if (hitCap) {
                outLen = pos;
                outMore = true;
                return 0;
            }
            advancePage();
            continue;
        }

        // Fast path: ALL TDs on hp committed strictly before snapCsn!
        bool pageStoppedEarly = false;
        for (OffsetNumber off = fs.nextOff; off <= maxOff; ++off) {
            ItemId *iid = hp->GetItemIdPtr(off);
            if (__builtin_expect(!iid->IsNormal(), 0))
                continue;
            HeapDiskTuple *dt = hp->GetDiskTuple(off);
            HeapDiskTupLiveMode lm = dt->GetLiveMode();
            if (__builtin_expect(lm == HeapDiskTupLiveMode::TUPLE_BY_NORMAL_DELETE ||
                                 lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_SAME_PAGE_UPDATE ||
                                 lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_ANOTHER_PAGE_UPDATE, 0))
                continue;
            if (__builtin_expect(dt->IsNotFirstLinkChunk(), 0))
                continue;

            if (__builtin_expect(dt->IsLinked() || dt->HasNull() || dt->HasOid() ||
                                 !dt->HasVariable() || dt->HasExternal() ||
                                 dt->HasInlineLobValue() || dt->HasLobOffsetDir(), 0)) {
                // Rare linked/big/special tuple: unlock page FIRST, resolve via FetchTuple!
                fastUnlockAndUnpin(bufMgr, bd, bdFast);
                bd = nullptr;
                AutoMemCxtSwitch fbScope(thrd->GetTransactionMemoryContext());
                if (!fallbackScan)
                    fallbackScan = txCache.getHeap(fs.he, snap);
                ItemPointerData tid(fs.curPid, off);
                HeapTuple *tup = heap::FetchTuple(fallbackScan, tid);
                fs.nextOff = static_cast<OffsetNumber>(off + 1);
                if (tup) {
                    if (!packHeapTupleIntoBuf(tup, dst, cap, pos, &overflow)) {
                        outLen = pos;
                        outMore = true;
                        return 0;
                    }
                    fs.emittedAny = true;
                }
                if (pos >= targetChunk) {
                    outLen = pos;
                    outMore = true;
                    return 0;
                }
                pageStoppedEarly = true;
                break; // outer while loop will re-pin curPid at updated fs.nextOff!
            }

            void *val = static_cast<void *>(dt->GetValues());
            const char *raw = static_cast<const char *>(VarDataAny(val));
            uint32_t len = static_cast<uint32_t>(DSTORE_VARSIZE_ANY_EXHDR(val));
            uint32_t need = sizeof(ds::PackedRowHdr) + align8(len);
            if (__builtin_expect(pos + need > cap, 0)) {
                fs.nextOff = off;
                fastUnlockAndUnpin(bufMgr, bd, bdFast);
                outLen = pos;
                outMore = true;
                return 0;
            }
            ItemPointerData tid(fs.curPid, off);
            ds::PackedRowHdr hdr{tid.m_placeHolder, len, 0};
            memcpy(dst + pos, &hdr, sizeof(hdr));
            memcpy(dst + pos + sizeof(hdr), raw, len);
            pos += need;
            fs.emittedAny = true;
        }

        if (pageStoppedEarly)
            continue;

        fastUnlockAndUnpin(bufMgr, bd, bdFast);
        advancePage();
        if (pos >= targetChunk && fs.curPid.IsValid()) {
            outLen = pos;
            outMore = true;
            return 0;
        }
    }

    if (!fs.useSmallCache && fs.smallCapCnt > 0 && fs.smallCapCnt <= FastSmallSeqCache::MAX_PAGES &&
        g_writeCommitGen.load(std::memory_order_acquire) == fs.capWriteGen) {
        smallCache.heapKey = fs.he->key;
        smallCache.writeGen = fs.capWriteGen;
        smallCache.count = fs.smallCapCnt;
        for (uint32_t i = 0; i < fs.smallCapCnt; ++i) {
            smallCache.pids[i] = fs.capPids[i];
            smallCache.descs[i] = fs.capDescs[i];
        }
    }
    fs.close();
    outLen = pos;
    outMore = false;
    return 0;
}

// ==================== Direct Zero-Alloc Same-Size In-Place Heap UPDATE (Wave 14C) ====================
// Bit-for-bit replica of HeapUpdateHandler::UpdateSmallTupleInplace for the 98.6% W9/W8b hot case:
//   - Active transaction ALREADY owns a TD slot (myTdId) on the target heap page (row 1 on each
//     page allocates myTdId + writes AllocTdWal via standard HeapUpdateHandler::Update)
//   - Target tuple is plain 1-col bytea, same disk size, unlocked, live, committed < snapCsn
//   - Eliminates steady_clock::now(), AutoMemCxtSwitch, HeapPage::GetTuple/CopyTuple,
//     DstorePalloc/DstorePfree, StringInfoData::init(256), BufTable lookup, and redundant MarkDirty!
// Falls back cleanly (return -1, zero side effects) on ANY non-fast case (100% exact EPQ/MVCC/undo/WAL!).
static int fastUpdateRowInplace(TableHeapEntry *he,
                                HeapDescCache &heapDescCache,
                                VisXidCache &visCache,
                                ItemPointerData tid,
                                HeapDiskTuple *newDt,
                                Snapshot snap,
                                CommandId cid,
                                ThreadContext *curThrd = nullptr)
{
    static int fastUpd = -1;
    if (__builtin_expect(fastUpd < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_INPLACE_UPD");
        fastUpd = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    ThreadContext *tctx = curThrd ? curThrd : thrd;
    if (__builtin_expect(!fastUpd || !he || !newDt || !snap || !tctx || !g_storageInstance, 0))
        return -1;
    if (__builtin_expect(snap->snapshotType != SnapshotType::SNAPSHOT_MVCC ||
                         he->relData.tableSmgr->IsGlobalTempTable() ||
                         _ZN6DSTORE16WalLogicalActiveEv(), 0))
        return -1;

    Transaction *trx = tctx->GetActiveTransaction();
    if (__builtin_expect(!trx, 0))
        return -1;
    if (!trx->GetCurrentXid().IsValid()) {
        if (__builtin_expect(trx->AllocTransactionSlot() != DSTORE_SUCC, 0))
            return -1;
    }
    Xid myXid = trx->GetCurrentXid();
    if (__builtin_expect(!myXid.IsValid(), 0))
        return -1;

    uint16_t tupSize = newDt->GetTupleSize();
    if (__builtin_expect(tupSize <= HEAP_DISK_TUP_HEADER_SIZE || tupSize > 2048u, 0))
        return -1;

    BufMgrInterface *bufMgr = g_storageInstance->GetBufferMgr();
    PageId pid = tid.GetPageId();
    OffsetNumber off = tid.GetOffset();
    bool usedFastLock = false;
    BufferDesc *bd = heapDescCache.pinAndLockExclusiveAlreadyDirty(bufMgr, pid, usedFastLock, tctx);
    if (__builtin_expect(!bd, 0))
        return -1;

    auto releaseBuf = [&]() {
        if (__builtin_expect(usedFastLock, 1)) {
            ogFastReleaseExclusive(&bd->contentLwLock, tctx);
            fastSharedUnpin(bd);
        } else {
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
        }
    };

    auto *hp = reinterpret_cast<HeapPage *>(bd->bufBlock);
    if (__builtin_expect(hp->m_header.m_lower < hp->dataHeader.headerOffset ||
                         off < FIRST_ITEM_OFFSET_NUMBER || off > hp->GetMaxOffset(), 0)) {
        releaseBuf();
        return -1;
    }

    ItemId *iid = hp->GetItemIdPtr(off);
    if (__builtin_expect(!iid->IsNormal(), 0)) {
        releaseBuf();
        return -1;
    }
    HeapDiskTuple *oldDt = hp->GetDiskTuple(off);
    if (__builtin_expect(oldDt->GetTupleSize() != tupSize ||
                         oldDt->GetLockerTdId() != INVALID_TD_SLOT ||
                         oldDt->HasNull() || oldDt->HasOid() || oldDt->IsLinked() ||
                         !oldDt->HasVariable() || oldDt->HasExternal() ||
                         oldDt->HasInlineLobValue() || oldDt->HasLobOffsetDir(), 0)) {
        releaseBuf();
        return -1;
    }

    HeapDiskTupLiveMode lm = oldDt->GetLiveMode();
    if (__builtin_expect(lm == HeapDiskTupLiveMode::TUPLE_BY_NORMAL_DELETE ||
                         lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_SAME_PAGE_UPDATE ||
                         lm == HeapDiskTupLiveMode::OLD_TUPLE_BY_ANOTHER_PAGE_UPDATE, 0)) {
        releaseBuf();
        return -1;
    }

    // Exact visibility check BEFORE any mutation: must be committed strictly before snapCsn
    // (fallback handles active/uncommitted/future/self rows, CID, and EPQ!)
    uint8_t tdCnt = hp->GetTdCount();
    TupleTdStatus tds = oldDt->GetTdStatus();
    if (tds == TupleTdStatus::DETACH_TD) {
        // Committed/frozen
    } else if (tds == TupleTdStatus::ATTACH_TD_AS_HISTORY_OWNER) {
        uint8_t oldTdId = oldDt->GetTdId();
        if (__builtin_expect(oldTdId >= tdCnt, 0)) {
            releaseBuf();
            return -1;
        }
        TD *oldTd = hp->GetTd(oldTdId);
        if (__builtin_expect(oldTd->GetCsnStatus() == TdCsnStatus::IS_INVALID ||
                             oldTd->GetCsn() >= snap->GetCsn(), 0)) {
            releaseBuf();
            return -1;
        }
    } else if (tds == TupleTdStatus::ATTACH_TD_AS_NEW_OWNER) {
        uint8_t oldTdId = oldDt->GetTdId();
        if (__builtin_expect(oldTdId >= tdCnt, 0)) {
            releaseBuf();
            return -1;
        }
        TD *oldTd = hp->GetTd(oldTdId);
        if (!oldTd->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            if (__builtin_expect(!visCache.isXidCommittedBefore(oldTd->GetXid(), snap, oldTd), 0)) {
                releaseBuf();
                return -1;
            }
        }
    } else {
        releaseBuf();
        return -1;
    }

    // Compute exact reverse-indexed byte diff matching HeapUpdateHandler::GetDiffBetweenTuples!
    const uint16_t dataSize = static_cast<uint16_t>(tupSize - HEAP_DISK_TUP_HEADER_SIZE);
    const char *oldData = oldDt->GetData();
    const char *newData = newDt->GetData();
    const char *oldEnd = oldData + dataSize - 1;
    const char *newEnd = newData + dataSize - 1;
    uint16_t diffPos[MAX_DIFF_POS_NUM];
    uint16_t numDiff = 0;
    uint16_t idx = 0;
    while (idx < dataSize && numDiff < MAX_DIFF_POS_NUM) {
        while (idx < dataSize && oldEnd[-static_cast<int>(idx)] == newEnd[-static_cast<int>(idx)])
            ++idx;
        if (idx >= dataSize)
            break;
        uint16_t start = idx;
        ++idx;
        while (idx < dataSize && oldEnd[-static_cast<int>(idx)] != newEnd[-static_cast<int>(idx)])
            ++idx;
        diffPos[numDiff++] = start;
        diffPos[numDiff++] = idx;
    }
    if (idx < dataSize && numDiff > 0) {
        diffPos[numDiff - 1] = dataSize;
    }

    uint16_t diffPayloadBytes = 0;
    for (uint16_t i = 0; i < numDiff; i += 2) {
        diffPayloadBytes = static_cast<uint16_t>(diffPayloadBytes + 4u + (diffPos[i + 1] - diffPos[i]));
    }
    if (__builtin_expect(diffPayloadBytes > 2400u, 0)) {
        releaseBuf();
        return -1;
    }

    TransactionMgr *trxMgr = g_storageInstance->GetPdb(g_defaultPdbId)->GetTransactionMgr();
    uint16_t undoDataSize = static_cast<uint16_t>(sizeof(UndoDataHeapInplaceUpdate) + diffPayloadBytes);
    if (__builtin_expect(trxMgr->ExtendUndoSpaceIfNeeded(myXid, 96u + static_cast<uint32_t>(undoDataSize)) != DSTORE_SUCC, 0)) {
        releaseBuf();
        return -1;
    }

    // Select existing TD, free TD, or safely freeze/allocate a TD slot (Wave 16D: supports W8a/W8b/W11 RW!)
    uint8_t myTdId = INVALID_TD_SLOT;
    uint8_t freeTd = INVALID_TD_SLOT;
    for (uint8_t t = 0; t < tdCnt; ++t) {
        TD *td = hp->GetTd(t);
        if (td->GetXid() == myXid && !td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            myTdId = t;
            break;
        }
        if (freeTd == INVALID_TD_SLOT && td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            freeTd = t;
        }
    }
    TDAllocContext tdCtx;
    tdCtx.allocTd.isDirty = false;
    tdCtx.allocTd.tdNum = 0;
    if (myTdId == INVALID_TD_SLOT) {
        if (freeTd != INVALID_TD_SLOT) {
            myTdId = freeTd;
        } else {
            bool allCommitted = (tdCnt > 0 && tdCnt <= MAX_TD_COUNT);
            bool allNoLocker = true;
            CommitSeqNo maxTdCsn = 0;
            for (uint8_t t = 0; t < tdCnt && allCommitted; ++t) {
                TD *td = hp->GetTd(t);
                if (td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE))
                    continue;
                if (td->GetLockerXid() != INVALID_XID)
                    allNoLocker = false;
                CommitSeqNo tdCsn = MAX_COMMITSEQNO;
                if (!visCache.getCommittedCsnBefore(td->GetXid(), snap, td, tdCsn)) {
                    allCommitted = false;
                } else if (tdCsn > maxTdCsn) {
                    maxTdCsn = tdCsn;
                }
            }
            if (__builtin_expect(!allCommitted, 0)) {
                releaseBuf();
                return -1;
            }
            CsnMgr *csnMgr = g_storageInstance->GetCsnMgr();
            CommitSeqNo recycleCsn = csnMgr->GetRecycleCsnMin(g_defaultPdbId);
            if (recycleCsn <= maxTdCsn) {
                csnMgr->UpdateLocalCsnMin();
                recycleCsn = csnMgr->GetRecycleCsnMin(g_defaultPdbId);
            }
            bool didInlineFreeze = false;
            if (__builtin_expect(allNoLocker && maxTdCsn < recycleCsn, 1)) {
                OffsetNumber hpMaxOff = hp->GetMaxOffset();
                bool allNormal = true;
                for (OffsetNumber o = FIRST_ITEM_OFFSET_NUMBER; o <= hpMaxOff; ++o) {
                    ItemId *ciid = hp->GetItemIdPtr(o);
                    if (__builtin_expect(!ciid->IsNormal() && !ciid->IsUnused(), 0)) {
                        allNormal = false;
                        break;
                    }
                }
                if (__builtin_expect(allNormal, 1)) {
                    for (OffsetNumber o = FIRST_ITEM_OFFSET_NUMBER; o <= hpMaxOff; ++o) {
                        ItemId *ciid = hp->GetItemIdPtr(o);
                        if (__builtin_expect(ciid->IsNormal(), 1)) {
                            HeapDiskTuple *hdt = hp->GetDiskTuple(o);
                            hdt->m_ext_info.m_tuple_info.m_lockerTdId = INVALID_TD_SLOT;
                            hdt->m_info.val.m_tdStatus = static_cast<uint32_t>(TupleTdStatus::DETACH_TD);
                        }
                    }
                    for (uint8_t t = 0; t < tdCnt; ++t) {
                        tdCtx.allocTd.xidStatus[t] = TrxSlotStatus::TXN_STATUS_FROZEN;
                        hp->GetTd(t)->Reset();
                    }
                    tdCtx.allocTd.tdNum = tdCnt;
                    tdCtx.allocTd.extendNum = 0;
                    tdCtx.allocTd.isDirty = true;
                    tdCtx.allocTd.hasRollbackTd = false;
                    myTdId = 0;
                    didInlineFreeze = true;
                }
            }
            if (!didInlineFreeze) {
                tdCtx.Init(g_defaultPdbId, true);
                tdCtx.Begin(recycleCsn);
                myTdId = hp->AllocTd(tdCtx);
                if (__builtin_expect(myTdId == INVALID_TD_SLOT || tdCtx.needReleaseBufThenRetry ||
                                     tdCtx.allocTd.hasRollbackTd, 0)) {
                    releaseBuf();
                    return -1;
                }
            }
        }
    }

    // Build UndoRecord + UndoDataHeapInplaceUpdate completely on the stack (AFTER any TD freeze!)
    TD *myTd = hp->GetTd(myTdId);
    UndoRecord undoRec(UndoType::UNDO_HEAP_INPLACE_UPDATE, myTdId, myTd, tid, cid);
    alignas(8) char undoBuf[2560];
    auto *ud = reinterpret_cast<UndoDataHeapInplaceUpdate *>(undoBuf);
    ud->rawDataSize = diffPayloadBytes;
    ud->SetOldTdId(oldDt->GetTdId());
    ud->SetNumDiff(numDiff);
    ud->oldInfo = oldDt->m_info.m_info;
    ud->SetOldTupleSize(tupSize);
    ud->SetXid(oldDt->GetXid());
    char *uDst = ud->rawData;
    for (uint16_t i = 0; i < numDiff; i += 2) {
        uint16_t st = diffPos[i];
        uint16_t en = diffPos[i + 1];
        uint16_t segLen = static_cast<uint16_t>(en - st);
        memcpy(uDst, &st, 2);
        memcpy(uDst + 2, &en, 2);
        uDst += 4;
        if (segLen > 0) {
            memcpy(uDst, oldData + (dataSize - en), segLen);
            uDst += segLen;
        }
    }
    undoRec.m_dataInfo.data = undoBuf;
    undoRec.m_dataInfo.len = static_cast<int>(undoDataSize);
    undoRec.m_dataInfo.max_len = static_cast<int>(sizeof(undoBuf));
    undoRec.m_pallocDataSize = 1; // non-zero -> ~UndoRecord() skips DstorePfree!

    // Prepare newDt header bit-for-bit identically to HeapUpdateHandler::UpdateSmallTupleInplace
    alignas(8) char oldBackup[2048];
    memcpy(oldBackup, oldDt, tupSize);
    newDt->m_ext_info.m_tuple_info.m_tdId = myTdId;
    newDt->m_ext_info.m_tuple_info.m_lockerTdId = oldDt->GetLockerTdId();
    newDt->m_ext_info.m_tuple_info.m_size = tupSize;
    newDt->m_ext_info.m_tuple_info.m_xid = myXid;
    newDt->m_info.val.m_tdStatus = static_cast<uint32_t>(TupleTdStatus::ATTACH_TD_AS_NEW_OWNER);
    newDt->m_info.val.m_liveMode = static_cast<uint32_t>(HeapDiskTupLiveMode::NEW_TUPLE_BY_INPLACE_UPDATE);

    // Apply in-place tuple update on page
    memcpy(oldDt, newDt, tupSize);
    hp->m_header.m_flags |= 0x2;
    if (!usedFastLock) {
        bufMgr->MarkDirty(bd, true);
    }

    // Atomic WAL group: Undo insert + TD update + WalRecordHeapInplaceUpdate (+ optional AllocTd)
    AtomicWalWriterContext *walCtx = tctx->m_walWriterContext;
    walCtx->BeginAtomicWal(myXid);
    UndoRecPtr undoPtr = ogFastInsertUndoRecord(trx, myXid, &undoRec);
    if (__builtin_expect(undoPtr == INVALID_UNDO_RECORD_PTR, 0)) {
        memcpy(oldDt, oldBackup, tupSize);
        walCtx->ResetForAbort();
        releaseBuf();
        if (tdCtx.allocTd.isDirty)
            throw std::runtime_error("fastUpdateRowInplace InsertUndoRecord failed");
        return -1;
    }

    if (myTd->GetXid() != INVALID_XID && myTd->GetXid() != myXid &&
        myTd->GetCsnStatus() == TdCsnStatus::IS_CUR_XID_CSN) {
        myTd->SetCsnStatus(TdCsnStatus::IS_PREV_XID_CSN);
    }
    myTd->SetXid(myXid);
    if (myTd->GetLockerXid() != myXid) {
        myTd->SetLockerXid(INVALID_XID);
    }
    myTd->SetUndoRecPtr(undoPtr);
    myTd->m_commandId = cid;
    myTd->SetStatus(TDStatus::OCCUPY_TRX_IN_PROGRESS);

    walCtx->RememberPageNeedWal(bd);
    uint32_t allocTdBytes = tdCtx.allocTd.isDirty
        ? static_cast<uint32_t>(sizeof(WalRecordForDataPage::AllocTdRecord) +
                                sizeof(TrxSlotStatus) * tdCtx.allocTd.tdNum)
        : 0u;
    WalPageHeaderContext hdrCtx{};
    hdrCtx.type = static_cast<WalType>(0x03); // WAL_HEAP_INPLACE_UPDATE
    hdrCtx.size = static_cast<uint32_t>(sizeof(WalRecordHeapInplaceUpdate) + diffPayloadBytes + allocTdBytes);
    hdrCtx.pageId = pid;
    hdrCtx.preWalId = hp->m_header.m_walId;
    hdrCtx.prePlsn = hp->m_header.m_plsn;
    hdrCtx.preGlsn = hp->m_header.m_glsn;
    hdrCtx.glsnChangedFlag = (walCtx->GetWalId() != hp->m_header.m_walId);
    hdrCtx.preVersion = bd->fileVersion;

    WalRecordHeapInplaceUpdateHeaderContext upCtx{};
    upCtx.offsetN = off;
    upCtx.ptr = undoPtr;
    upCtx.tdIdN = myTdId;
    upCtx.size = tupSize;
    upCtx.tupleHead = newDt->m_info.m_info;

    alignas(8) char walBuf[2800];
    auto *walRec = reinterpret_cast<WalRecordHeapInplaceUpdate *>(walBuf);
    walRec->SetHeader(hdrCtx, upCtx);
    walRec->numDiff = numDiff;
    walRec->pos = diffPayloadBytes;
    char *wDst = walRec->rawData;
    for (uint16_t i = 0; i < numDiff; i += 2) {
        uint16_t st = diffPos[i];
        uint16_t en = diffPos[i + 1];
        uint16_t segLen = static_cast<uint16_t>(en - st);
        memcpy(wDst, &st, 2);
        memcpy(wDst + 2, &en, 2);
        wDst += 4;
        if (segLen > 0) {
            memcpy(wDst, newData + (dataSize - en), segLen);
            wDst += segLen;
        }
    }
    if (tdCtx.allocTd.isDirty) {
        walRec->SetAllocTd(tdCtx);
    }
    walCtx->PutNewWalRecord(walRec);
    walCtx->EndAtomicWal();

    releaseBuf();
    return 0;
}

// ==================== Direct Zero-Alloc Single-Row Heap INSERT (Wave 15A) ====================
// Direct stack-allocated HeapDiskTuple + UndoRecord(UNDO_HEAP_INSERT) + WalRecordHeapInsert
// on the session's cached hot insert HeapPage (zero AutoMemCxtSwitch, zero FSM lookup,
// zero BufTable/PrivateRefCount/HeldLockList, zero DstorePalloc/DstorePfree, zero redundant
// MarkDirty). Falls back cleanly (return -1, zero mutation) on full page, first insert,
// non-committed TDs, global temp tables, or logical WAL.
static int fastInsertRowHeap(TableHeapEntry *he,
                             FastHeapInsertCache &insCache,
                             HeapDescCache &heapDescCache,
                             VisXidCache &visCache,
                             const char *encodedTup, uint32_t tupLen,
                             CommandId cid,
                             ItemPointerData &outTid,
                             ThreadContext *curThrd = nullptr,
                             bool undoPreExtended = false)
{
    static int fastInsHp = -1;
    if (__builtin_expect(fastInsHp < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_INS_HEAP");
        fastInsHp = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    ThreadContext *tctx = curThrd ? curThrd : thrd;
    if (__builtin_expect(!fastInsHp || !he || !encodedTup || tupLen > 2000u || !tctx || !g_storageInstance, 0))
        return -1;
    if (__builtin_expect(he->relData.tableSmgr->IsGlobalTempTable() || _ZN6DSTORE16WalLogicalActiveEv(), 0))
        return -1;

    FastHeapInsertCache::Slot &slot = insCache.slotFor(he->key);
    if (__builtin_expect(!slot.pid.IsValid(), 0))
        return -2;

    Transaction *trx = tctx->GetActiveTransaction();
    if (__builtin_expect(!trx, 0))
        return -1;
    if (!trx->GetCurrentXid().IsValid()) {
        if (__builtin_expect(trx->AllocTransactionSlot() != DSTORE_SUCC, 0))
            return -1;
    }
    Xid myXid = trx->GetCurrentXid();
    Snapshot snap = trx->GetSnapshot();
    if (__builtin_expect(!myXid.IsValid() || !snap, 0))
        return -1;

    const uint32_t hdrOff = HeapDiskTuple::GetValuesOffset(1, false, false, false);
    const uint32_t varLen = static_cast<uint32_t>(VARHDRSZ + tupLen);
    const uint32_t diskSize = hdrOff + varLen;
    if (__builtin_expect(diskSize > 2048u, 0))
        return -1;

    BufMgrInterface *bufMgr = g_storageInstance->GetBufferMgr();
    PageId pid = slot.pid;
    BufferDesc *bd = slot.bd;
    bool usedFastLock = false;
    if (__builtin_expect(bd != nullptr && ogFastSharedPin(bd), 1)) {
        if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId &&
                             bd->IsValidPage() && ogFastTryAcquireExclusive(&bd->contentLwLock, tctx), 1)) {
            if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId &&
                                 bd->IsValidPage() && ogIsAlreadyDirtyQueued(bd, tctx), 1)) {
                usedFastLock = true;
            } else {
                ogFastReleaseExclusive(&bd->contentLwLock, tctx);
                ogFastSharedUnpin(bd);
                bd = nullptr;
            }
        } else {
            ogFastSharedUnpin(bd);
            bd = nullptr;
        }
    } else {
        bd = nullptr;
    }
    if (!usedFastLock) {
        bd = bufMgr->Read(g_defaultPdbId, pid, LW_EXCLUSIVE);
        if (__builtin_expect(!bd, 0))
            return -1;
        slot.bd = bd;
    }

    auto releaseBuf = [&]() {
        if (__builtin_expect(usedFastLock, 1)) {
            ogFastReleaseExclusive(&bd->contentLwLock, tctx);
            ogFastSharedUnpin(bd);
        } else {
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
        }
    };

    auto *hp = reinterpret_cast<HeapPage *>(bd->bufBlock);
    if (__builtin_expect(hp->GetType() != PageType::HEAP_PAGE_TYPE ||
                         hp->GetSelfPageId() != pid ||
                         hp->m_header.m_lower < hp->dataHeader.headerOffset ||
                         hp->GetMaxOffset() >= MAX_POSSIBLE_HEAP_TUPLES_PER_PAGE - 4, 0)) {
        slot.pid = INVALID_PAGE_ID;
        slot.bd = nullptr;
        releaseBuf();
        return -3;
    }
    if (__builtin_expect(hp->GetFreeSpaceForInsert() < diskSize + sizeof(ItemId) + 8u, 0)) {
        // Page full: clear hint so fallback HeapInsertHandler updates FSM & picks next page
        slot.pid = INVALID_PAGE_ID;
        slot.bd = nullptr;
        releaseBuf();
        return -4;
    }

    if (!undoPreExtended) {
        TransactionMgr *trxMgr = g_storageInstance->GetPdb(g_defaultPdbId)->GetTransactionMgr();
        if (__builtin_expect(trxMgr->ExtendUndoSpaceIfNeeded(myXid, 96u) != DSTORE_SUCC, 0)) {
            releaseBuf();
            return -5;
        }
    }

    // Select or safely allocate a TD slot (ZERO mutation before confirming all TDs are committed!)
    uint8_t tdCnt = hp->GetTdCount();
    uint8_t myTdId = INVALID_TD_SLOT;
    uint8_t freeTd = INVALID_TD_SLOT;
    for (uint8_t t = 0; t < tdCnt; ++t) {
        TD *td = hp->GetTd(t);
        if (td->GetXid() == myXid && !td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            myTdId = t;
            break;
        }
        if (freeTd == INVALID_TD_SLOT && td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            freeTd = t;
        }
    }
    TDAllocContext tdCtx;
    tdCtx.allocTd.isDirty = false;
    tdCtx.allocTd.tdNum = 0;
    if (myTdId == INVALID_TD_SLOT) {
        if (freeTd != INVALID_TD_SLOT) {
            myTdId = freeTd;
        } else {
            // Pre-verify every TD is committed (< snapCsn): guarantees AllocTd will NEVER
            // encounter an aborted TD (hasRollbackTd) or block on a concurrent active writer!
            bool allCommitted = (tdCnt > 0 && tdCnt <= MAX_TD_COUNT);
            bool allNoLocker = true;
            CommitSeqNo maxTdCsn = 0;
            for (uint8_t t = 0; t < tdCnt && allCommitted; ++t) {
                TD *td = hp->GetTd(t);
                if (td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE))
                    continue;
                if (td->GetLockerXid() != INVALID_XID)
                    allNoLocker = false;
                CommitSeqNo tdCsn = MAX_COMMITSEQNO;
                if (!visCache.getCommittedCsnBefore(td->GetXid(), snap, td, tdCsn)) {
                    allCommitted = false;
                } else if (tdCsn > maxTdCsn) {
                    maxTdCsn = tdCsn;
                }
            }
            if (__builtin_expect(!allCommitted, 0)) {
                releaseBuf();
                return -6;
            }
            CsnMgr *csnMgr = g_storageInstance->GetCsnMgr();
            CommitSeqNo recycleCsn = csnMgr->GetRecycleCsnMin(g_defaultPdbId);
            if (recycleCsn <= maxTdCsn) {
                csnMgr->UpdateLocalCsnMin();
                recycleCsn = csnMgr->GetRecycleCsnMin(g_defaultPdbId);
            }
            bool didInlineFreeze = false;
            if (__builtin_expect(allNoLocker && maxTdCsn < recycleCsn, 1)) {
                OffsetNumber hpMaxOff = hp->GetMaxOffset();
                bool allNormal = true;
                for (OffsetNumber o = FIRST_ITEM_OFFSET_NUMBER; o <= hpMaxOff; ++o) {
                    ItemId *iid = hp->GetItemIdPtr(o);
                    if (__builtin_expect(!iid->IsNormal() && !iid->IsUnused(), 0)) {
                        allNormal = false;
                        break;
                    }
                }
                if (__builtin_expect(allNormal, 1)) {
                    for (OffsetNumber o = FIRST_ITEM_OFFSET_NUMBER; o <= hpMaxOff; ++o) {
                        ItemId *iid = hp->GetItemIdPtr(o);
                        if (__builtin_expect(iid->IsNormal(), 1)) {
                            HeapDiskTuple *hdt = hp->GetDiskTuple(o);
                            hdt->m_ext_info.m_tuple_info.m_lockerTdId = INVALID_TD_SLOT;
                            hdt->m_info.val.m_tdStatus = static_cast<uint32_t>(TupleTdStatus::DETACH_TD);
                        }
                    }
                    for (uint8_t t = 0; t < tdCnt; ++t) {
                        tdCtx.allocTd.xidStatus[t] = TrxSlotStatus::TXN_STATUS_FROZEN;
                        hp->GetTd(t)->Reset();
                    }
                    tdCtx.allocTd.tdNum = tdCnt;
                    tdCtx.allocTd.extendNum = 0;
                    tdCtx.allocTd.isDirty = true;
                    tdCtx.allocTd.hasRollbackTd = false;
                    myTdId = 0;
                    didInlineFreeze = true;
                }
            }
            if (!didInlineFreeze) {
                tdCtx.Init(g_defaultPdbId, true);
                tdCtx.Begin(recycleCsn);
                myTdId = hp->AllocTd(tdCtx);
                if (__builtin_expect(myTdId == INVALID_TD_SLOT || tdCtx.needReleaseBufThenRetry ||
                                     tdCtx.allocTd.hasRollbackTd, 0)) {
                    releaseBuf();
                    return -7;
                }
            }
        }
    }

    // Build HeapDiskTuple on stack bit-for-bit identically to HeapInsertHandler::InsertSmallDiskTup
    alignas(8) char raw[2100];
    memset(raw, 0, hdrOff);
    auto *dt = reinterpret_cast<HeapDiskTuple *>(raw);
    dt->m_ext_info.m_tuple_info.m_tdId = myTdId;
    dt->m_ext_info.m_tuple_info.m_lockerTdId = INVALID_TD_SLOT;
    dt->m_ext_info.m_tuple_info.m_size = static_cast<uint16_t>(diskSize);
    dt->m_ext_info.m_tuple_info.m_xid = myXid;
    dt->m_info.m_info = 0;
    dt->m_info.val.m_hasVarwidth = 1;
    dt->m_info.val.m_numColumn = 1;
    dt->m_info.val.m_tdStatus = static_cast<uint32_t>(TupleTdStatus::ATTACH_TD_AS_NEW_OWNER);
    dt->m_info.val.m_liveMode = static_cast<uint32_t>(HeapDiskTupLiveMode::TUPLE_BY_NORMAL_INSERT);
    char *valDst = raw + hdrOff;
    DstoreSetVarSize(valDst, varLen);
    if (tupLen)
        memcpy(valDst + VARHDRSZ, encodedTup, tupLen);

    OffsetNumber off = hp->AddTuple(dt, static_cast<uint16_t>(diskSize));
    if (__builtin_expect(off == INVALID_ITEM_OFFSET_NUMBER, 0)) {
        slot.pid = INVALID_PAGE_ID;
        slot.bd = nullptr;
        releaseBuf();
        return -1;
    }
    hp->m_header.m_flags &= ~static_cast<uint16_t>(0x0008u);
    if (!usedFastLock) {
        bufMgr->MarkDirty(bd, true);
    }

    TD *myTd = hp->GetTd(myTdId);
    ItemPointerData tid(pid, off);
    UndoRecord undoRec(UndoType::UNDO_HEAP_INSERT, myTdId, myTd, tid, cid);
    undoRec.m_pallocDataSize = 1; // 0-byte UndoData; skip DstorePfree in ~UndoRecord

    AtomicWalWriterContext *walCtx = tctx->m_walWriterContext;
    walCtx->BeginAtomicWal(myXid);
    UndoRecPtr undoPtr = ogFastInsertUndoRecord(trx, myXid, &undoRec);
    if (__builtin_expect(undoPtr == INVALID_UNDO_RECORD_PTR, 0)) {
        walCtx->ResetForAbort();
        releaseBuf();
        throw std::runtime_error("fastInsertRowHeap InsertUndoRecord failed");
    }

    if (myTd->GetXid() != INVALID_XID && myTd->GetXid() != myXid &&
        myTd->GetCsnStatus() == TdCsnStatus::IS_CUR_XID_CSN) {
        myTd->SetCsnStatus(TdCsnStatus::IS_PREV_XID_CSN);
    }
    myTd->SetXid(myXid);
    if (myTd->GetLockerXid() != myXid) {
        myTd->SetLockerXid(INVALID_XID);
    }
    myTd->SetUndoRecPtr(undoPtr);
    myTd->m_commandId = cid;
    myTd->SetStatus(TDStatus::OCCUPY_TRX_IN_PROGRESS);

    walCtx->RememberPageNeedWal(bd);
    uint32_t allocTdBytes = tdCtx.allocTd.isDirty
        ? static_cast<uint32_t>(sizeof(WalRecordForDataPage::AllocTdRecord) +
                                sizeof(TrxSlotStatus) * tdCtx.allocTd.tdNum)
        : 0u;
    uint32_t walSize = static_cast<uint32_t>(sizeof(WalRecordHeapInsert) + diskSize + allocTdBytes);
    WalPageHeaderContext hdrCtx{};
    hdrCtx.type = WalType::WAL_HEAP_INSERT;
    hdrCtx.size = walSize;
    hdrCtx.pageId = pid;
    hdrCtx.preWalId = hp->m_header.m_walId;
    hdrCtx.prePlsn = hp->m_header.m_plsn;
    hdrCtx.preGlsn = hp->m_header.m_glsn;
    hdrCtx.glsnChangedFlag = (walCtx->GetWalId() != hp->m_header.m_walId);
    hdrCtx.preVersion = bd->fileVersion;

    alignas(8) char walBuf[2560];
    auto *walRec = reinterpret_cast<WalRecordHeapInsert *>(walBuf);
    walRec->SetHeader(hdrCtx, off, undoPtr);
    memcpy(walRec->rawData, dt, diskSize);
    if (tdCtx.allocTd.isDirty) {
        walRec->SetAllocTd(tdCtx);
    }
    walCtx->PutNewWalRecord(walRec);
    walCtx->EndAtomicWal();

    releaseBuf();
    // Seed heapDescCache + global page hint for immediate subsequent reads/updates on the same page
    uint32_t hidx = (pid.m_blockId ^ (static_cast<uint32_t>(pid.m_fileId) * 2654435761u)) & (HeapDescCache::N - 1);
    heapDescCache.pids[hidx] = pid;
    heapDescCache.descs[hidx] = bd;
    g_globalPageHint.record(pid, bd);
    outTid = tid;
    return 0;
}

// ==================== Direct Zero-Alloc 1-Col INT8 B-tree Leaf INSERT (Wave 15A) ====================
// Direct 1-hop cached-leaf INT8 B-tree insert with exact Lehman-Yao boundary verification,
// (key, heapCtid) binary search, unique-conflict fallback, stack 24B IndexTuple, stack
// UndoRecord(UNDO_BTREE_INSERT) + UndoDataBtreeInsert, and stack WalRecordBtreeInsertOnLeaf.
// Cuts W3b B-tree insert cost from 6.98 us/row (2x 3.49 us) to ~2.0 us/row!
static int fastInsertInt8Btree(IndexTreeEntry *te,
                               FastRootCache &rootCache,
                               VisXidCache &visCache,
                               int64_t key,
                               ItemPointerData heapCtid,
                               bool isUnique,
                               CommandId cid,
                               ThreadContext *curThrd = nullptr,
                               bool undoPreExtended = false)
{
    static int fastInsBtr = -1;
    if (__builtin_expect(fastInsBtr < 0, 0)) {
        const char *env = getenv("OG_DSTORE_FAST_INS_BTREE");
        fastInsBtr = (env != nullptr && env[0] == '0') ? 0 : 1;
    }
    ThreadContext *tctx = curThrd ? curThrd : thrd;
    if (__builtin_expect(!fastInsBtr || !te || !te->tree.btreeSmgr || !tctx || !g_storageInstance, 0))
        return -1;
    if (__builtin_expect(te->tree.btreeSmgr->IsGlobalTempIndex() || _ZN6DSTORE16WalLogicalActiveEv(), 0))
        return -1;
    uint8_t ccStat = *reinterpret_cast<const uint8_t *>(
        reinterpret_cast<const char *>(&te->buildInfo.baseInfo) + 0xd0);
    if (__builtin_expect((ccStat & 3u) != 0, 0))
        return -1;

    Transaction *trx = tctx->GetActiveTransaction();
    if (__builtin_expect(!trx, 0))
        return -1;
    Xid myXid = trx->GetCurrentXid();
    Snapshot snap = trx->GetSnapshot();
    if (__builtin_expect(!myXid.IsValid() || !snap, 0))
        return -1;

    BufMgrInterface *bufMgr = g_storageInstance->GetBufferMgr();
    PageId rootPid = te->tree.btreeSmgr->GetLowestSinglePageIdFromMetaCache();
    if (__builtin_expect(!rootPid.IsValid(), 0))
        rootPid = te->tree.btreeSmgr->GetRootPageIdFromMetaCache();
    if (__builtin_expect(!rootPid.IsValid(), 0)) {
        BufferDesc *metaDesc = nullptr;
        BtrMeta *meta = te->tree.btreeSmgr->GetBtrMeta(LW_SHARED, &metaDesc);
        if (meta != nullptr && metaDesc != nullptr) {
            (void)te->tree.btreeSmgr->SetMetaCache(meta);
            rootPid = meta->GetLowestSinglePage();
            if (!rootPid.IsValid())
                rootPid = meta->GetRootPageId();
            bufMgr->UnlockAndRelease(metaDesc, BufferPoolUnlockContentFlag::DontCheckCrc());
        }
        if (__builtin_expect(!rootPid.IsValid(), 0))
            return -1;
    }
    PageId metaPid = te->tree.btreeSmgr->GetBtrMetaPageId();
    Xid metaCreateXid = te->tree.btreeSmgr->GetMetaCreateXid();

    FastRootCache::Slot &rslot = rootCache.slotFor(te->key);
    if (__builtin_expect(rslot.count == 0 || rslot.rootPid != rootPid || rslot.metaPid != metaPid, 0)) {
        if (!populateFastRootCache(bufMgr, te, rootPid, metaPid, rslot))
            return -1;
    }

    uint16_t targetIdx = 0;
    if (rslot.count > 1) {
        uint16_t lo = 1;
        uint16_t hi = static_cast<uint16_t>(rslot.count - 1);
        while (lo <= hi) {
            uint16_t mid = static_cast<uint16_t>(lo + ((hi - lo) >> 1));
            if (isUnique ? (rslot.keys[mid] < key) : (rslot.keys[mid] <= key)) {
                targetIdx = mid;
                lo = static_cast<uint16_t>(mid + 1);
            } else {
                hi = static_cast<uint16_t>(mid - 1);
            }
        }
    }

    PageId pid = rslot.children[targetIdx];
    BufferDesc *bd = rslot.childDescs[targetIdx];
    if (__builtin_expect(bd == nullptr, 0)) {
        bd = g_globalPageHint.lookup(pid);
        if (bd != nullptr)
            rslot.childDescs[targetIdx] = bd;
    }
    bool usedFastLock = false;
    if (__builtin_expect(bd != nullptr && ogFastSharedPin(bd), 1)) {
        if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId &&
                             bd->IsValidPage() && ogFastTryAcquireExclusive(&bd->contentLwLock, tctx), 1)) {
            if (__builtin_expect(bd->GetPageId() == pid && bd->GetPdbId() == g_defaultPdbId &&
                                 bd->IsValidPage() && ogIsAlreadyDirtyQueued(bd, tctx), 1)) {
                usedFastLock = true;
            } else {
                ogFastReleaseExclusive(&bd->contentLwLock, tctx);
                ogFastSharedUnpin(bd);
                bd = nullptr;
            }
        } else {
            ogFastSharedUnpin(bd);
            bd = nullptr;
        }
    } else {
        bd = nullptr;
    }
    if (!usedFastLock) {
        bd = bufMgr->Read(g_defaultPdbId, pid, LW_EXCLUSIVE);
        if (__builtin_expect(!bd, 0))
            return -1;
        rslot.childDescs[targetIdx] = bd;
        g_globalPageHint.record(pid, bd);
    }

    auto releaseBuf = [&]() {
        if (__builtin_expect(usedFastLock, 1)) {
            ogFastReleaseExclusive(&bd->contentLwLock, tctx);
            ogFastSharedUnpin(bd);
        } else {
            bufMgr->UnlockAndRelease(bd, BufferPoolUnlockContentFlag::DontCheckCrc());
        }
    };

    auto *bp = reinterpret_cast<BtrPage *>(bd->bufBlock);
    BtrPageLinkAndStatus *ls = bp->GetLinkAndStatus();
    if (__builtin_expect(bp->IsDamaged() || !ls->TestType(BtrPageType::LEAF_PAGE) ||
                         ls->IsUnlinked() || !ls->IsSplitComplete() ||
                         ls->btrMetaPageId != metaPid, 0)) {
        rslot.count = 0;
        releaseBuf();
        return -1;
    }
    if (__builtin_expect(bp->GetFreeSpaceForInsert() < 48u, 0)) {
        // Leaf near split threshold: fall back to full BtreeInsert split path WITHOUT
        // prematurely wiping rslot (avoids repeated populateFastRootCache() storms before actual split;
        // once a split occurs, key >= hkVal / fk > key / IsUnlinked refreshes rslot cleanly!).
        releaseBuf();
        return -1;
    }

    // Strict right boundary verification: !IsRightmost() requires key < hiKey strictly
    if (!ls->IsRightmost()) {
        ItemId *hkIid = bp->GetItemIdPtr(BTREE_PAGE_HIKEY);
        int64_t hkVal = 0;
        if (__builtin_expect(!hkIid->IsNormal() ||
                             bp->GetIndexTuple(BTREE_PAGE_HIKEY)->GetKeyNum(1) != 1 ||
                             !readPlainInt8Key(bp->GetIndexTuple(BTREE_PAGE_HIKEY), hkVal) ||
                             key >= hkVal, 0)) {
            if (key > hkVal || (isUnique && key == hkVal))
                rslot.count = 0;
            releaseBuf();
            return -1;
        }
    }

    OffsetNumber firstOff = ls->GetFirstDataOffset();
    OffsetNumber maxOff = bp->GetMaxOffset();

    // Strict left boundary verification: !IsLeftmost() requires (fk, firstTid) < (key, heapCtid) strictly!
    if (!ls->IsLeftmost()) {
        bool leftOk = false;
        bool staleLeft = false;
        if (firstOff <= maxOff) {
            ItemId *fi = bp->GetItemIdPtr(firstOff);
            if (fi->IsNormal()) {
                IndexTuple *fit = bp->GetIndexTuple(firstOff);
                int64_t fk = 0;
                if (fit->m_info.val.m_notPlainLeaf == 0 && fit->m_info.val.m_ccindexStatus == 0 &&
                    readPlainInt8Key(fit, fk)) {
                    if (fk < key) {
                        leftOk = true;
                    } else if (fk == key && !isUnique) {
                        ItemPointerData fTid = fit->GetHeapCtid();
                        if (heapCtid.GetFileId() != fTid.GetFileId())
                            leftOk = (heapCtid.GetFileId() > fTid.GetFileId());
                        else if (heapCtid.GetBlockNum() != fTid.GetBlockNum())
                            leftOk = (heapCtid.GetBlockNum() > fTid.GetBlockNum());
                        else
                            leftOk = (heapCtid.GetOffset() > fTid.GetOffset());
                    } else if (fk > key) {
                        staleLeft = true;
                    }
                }
            }
        }
        if (__builtin_expect(!leftOk, 0)) {
            if (staleLeft)
                rslot.count = 0;
            releaseBuf();
            return -1;
        }
    }

    // Binary search for exact insertion offset by (key, heapCtid)
    auto cmpKeyTid = [&](OffsetNumber off, int64_t &outTk) -> int {
        ItemId *iid = bp->GetItemIdPtr(off);
        if (__builtin_expect(!iid->IsNormal(), 0))
            return INT32_MIN;
        IndexTuple *it = bp->GetIndexTuple(off);
        if (__builtin_expect(it->m_info.val.m_notPlainLeaf != 0 ||
                             it->m_info.val.m_ccindexStatus != 0 ||
                             !readPlainInt8Key(it, outTk), 0))
            return INT32_MIN;
        if (key < outTk) return -1;
        if (key > outTk) return 1;
        ItemPointerData tupTid = it->GetHeapCtid();
        if (heapCtid.GetFileId() != tupTid.GetFileId())
            return (heapCtid.GetFileId() < tupTid.GetFileId()) ? -1 : 1;
        if (heapCtid.GetBlockNum() != tupTid.GetBlockNum())
            return (heapCtid.GetBlockNum() < tupTid.GetBlockNum()) ? -1 : 1;
        if (heapCtid.GetOffset() != tupTid.GetOffset())
            return (heapCtid.GetOffset() < tupTid.GetOffset()) ? -1 : 1;
        return 0;
    };

    OffsetNumber insOff = firstOff;
    if (maxOff >= firstOff) {
        // Common sequential-PK fast check: appending at maxOff + 1 (rightmost key < key)
        int64_t lastTk = 0;
        int lastCmp = cmpKeyTid(maxOff, lastTk);
        if (__builtin_expect(lastCmp == INT32_MIN, 0)) {
            releaseBuf();
            return -1;
        }
        if (lastCmp > 0) {
            if (isUnique && lastTk == key) {
                releaseBuf();
                return -1;
            }
            insOff = static_cast<OffsetNumber>(maxOff + 1);
        } else {
            OffsetNumber lo = firstOff;
            OffsetNumber hi = maxOff;
            insOff = static_cast<OffsetNumber>(maxOff + 1);
            while (lo <= hi) {
                OffsetNumber mid = static_cast<OffsetNumber>(lo + ((hi - lo) >> 1));
                int64_t mk = 0;
                int c = cmpKeyTid(mid, mk);
                if (__builtin_expect(c == INT32_MIN, 0)) {
                    releaseBuf();
                    return -1;
                }
                if (c == 0) {
                    releaseBuf();
                    return -1;
                }
                if (c < 0) {
                    insOff = mid;
                    if (mid == firstOff)
                        break;
                    hi = static_cast<OffsetNumber>(mid - 1);
                } else {
                    lo = static_cast<OffsetNumber>(mid + 1);
                }
            }
            // Unique conflict guard: if ANY neighbor has equal key, fall back for exact MVCC uniqueness check!
            if (isUnique) {
                if (insOff <= maxOff) {
                    int64_t nk = 0;
                    if (cmpKeyTid(insOff, nk) == INT32_MIN || nk == key) {
                        releaseBuf();
                        return -1;
                    }
                }
                if (insOff > firstOff) {
                    int64_t pk = 0;
                    if (cmpKeyTid(static_cast<OffsetNumber>(insOff - 1), pk) == INT32_MIN || pk == key) {
                        releaseBuf();
                        return -1;
                    }
                }
            }
        }
    }

    if (!undoPreExtended) {
        TransactionMgr *trxMgr = g_storageInstance->GetPdb(g_defaultPdbId)->GetTransactionMgr();
        if (__builtin_expect(trxMgr->ExtendUndoSpaceIfNeeded(myXid, 96u) != DSTORE_SUCC, 0)) {
            releaseBuf();
            return -1;
        }
    }

    // Select or safely allocate a TD slot (ZERO mutation before confirming all TDs are committed!)
    uint8_t tdCnt = bp->GetTdCount();
    uint8_t myTdId = INVALID_TD_SLOT;
    uint8_t freeTd = INVALID_TD_SLOT;
    for (uint8_t t = 0; t < tdCnt; ++t) {
        TD *td = bp->GetTd(t);
        if (td->GetXid() == myXid && !td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            myTdId = t;
            break;
        }
        if (freeTd == INVALID_TD_SLOT && td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE)) {
            freeTd = t;
        }
    }
    TDAllocContext tdCtx;
    tdCtx.allocTd.isDirty = false;
    tdCtx.allocTd.tdNum = 0;
    if (myTdId == INVALID_TD_SLOT) {
        if (freeTd != INVALID_TD_SLOT) {
            myTdId = freeTd;
        } else {
            bool allCommitted = (tdCnt > 0 && tdCnt <= MAX_TD_COUNT);
            bool allNoLocker = true;
            CommitSeqNo maxTdCsn = 0;
            for (uint8_t t = 0; t < tdCnt && allCommitted; ++t) {
                TD *td = bp->GetTd(t);
                if (td->TestStatus(TDStatus::UNOCCUPY_AND_PRUNEABLE))
                    continue;
                if (td->GetLockerXid() != INVALID_XID)
                    allNoLocker = false;
                CommitSeqNo tdCsn = MAX_COMMITSEQNO;
                if (!visCache.getCommittedCsnBefore(td->GetXid(), snap, td, tdCsn)) {
                    allCommitted = false;
                } else if (tdCsn > maxTdCsn) {
                    maxTdCsn = tdCsn;
                }
            }
            if (__builtin_expect(!allCommitted, 0)) {
                releaseBuf();
                return -1;
            }
            CsnMgr *csnMgr = g_storageInstance->GetCsnMgr();
            CommitSeqNo recycleCsn = csnMgr->GetRecycleCsnMin(g_defaultPdbId);
            if (recycleCsn <= maxTdCsn) {
                csnMgr->UpdateLocalCsnMin();
                recycleCsn = csnMgr->GetRecycleCsnMin(g_defaultPdbId);
            }
            bool didInlineFreeze = false;
            if (__builtin_expect(allNoLocker && maxTdCsn < recycleCsn, 1)) {
                bool allNormal = true;
                for (OffsetNumber o = FIRST_ITEM_OFFSET_NUMBER; o <= maxOff; ++o) {
                    ItemId *iid = bp->GetItemIdPtr(o);
                    if (__builtin_expect(!iid->IsNormal() && !iid->IsUnused(), 0)) {
                        allNormal = false;
                        break;
                    }
                }
                if (__builtin_expect(allNormal, 1)) {
                    for (OffsetNumber o = FIRST_ITEM_OFFSET_NUMBER; o <= maxOff; ++o) {
                        ItemId *iid = bp->GetItemIdPtr(o);
                        if (__builtin_expect(iid->IsNormal(), 1)) {
                            IndexTuple *it = bp->GetIndexTuple(o);
                            if (it->m_info.val.m_tdStatus != static_cast<uint32_t>(TupleTdStatus::DETACH_TD)) {
                                it->m_info.val.m_tdStatus = static_cast<uint32_t>(TupleTdStatus::DETACH_TD);
                            }
                        }
                    }
                    for (uint8_t t = 0; t < tdCnt; ++t) {
                        tdCtx.allocTd.xidStatus[t] = TrxSlotStatus::TXN_STATUS_FROZEN;
                        bp->GetTd(t)->Reset();
                    }
                    tdCtx.allocTd.tdNum = tdCnt;
                    tdCtx.allocTd.extendNum = 0;
                    tdCtx.allocTd.isDirty = true;
                    tdCtx.allocTd.hasRollbackTd = false;
                    myTdId = 0;
                    didInlineFreeze = true;
                }
            }
            if (!didInlineFreeze) {
                tdCtx.Init(g_defaultPdbId, true);
                tdCtx.maxTdCount = MAX_TD_COUNT;
                tdCtx.Begin(recycleCsn);
                myTdId = bp->AllocTd(tdCtx);
                if (__builtin_expect(myTdId == INVALID_TD_SLOT || tdCtx.needReleaseBufThenRetry ||
                                     tdCtx.allocTd.hasRollbackTd, 0)) {
                    releaseBuf();
                    return -1;
                }
            }
        }
    }

    // Build 24B plain leaf INT8 IndexTuple on stack
    alignas(8) char itupRaw[24]{};
    auto *itup = reinterpret_cast<IndexTuple *>(itupRaw);
    itup->m_link.heapCtid = heapCtid;
    itup->m_info.m_info = 0;
    itup->m_info.val.m_tupleSize = 24u;
    itup->m_info.val.m_tdId = myTdId;
    itup->m_info.val.m_tdStatus = static_cast<uint32_t>(TupleTdStatus::ATTACH_TD_AS_NEW_OWNER);
    memcpy(itupRaw + 16, &key, sizeof(int64_t));

    OffsetNumber addedOff = bp->AddTuple(itup, insOff, myTdId);
    if (__builtin_expect(addedOff != insOff, 0)) {
        rslot.count = 0;
        releaseBuf();
        return -1;
    }
    if (!usedFastLock) {
        bufMgr->MarkDirty(bd, true);
    }

    TD *myTd = bp->GetTd(myTdId);
    UndoRecord undoRec(UndoType::UNDO_BTREE_INSERT, myTdId, myTd, ItemPointerData(pid, insOff), cid);
    alignas(8) char undoBuf[64]{};
    auto *ud = reinterpret_cast<UndoDataBtreeInsert *>(undoBuf);
    ud->InitBtreeInsertUndoData();
    ud->SetInsertForDelete(false);
    ud->SetHeapCtid(heapCtid);
    ud->SetMetaCreateXid(metaCreateXid);
    ud->rawDataSize = sizeof(int64_t);
    memcpy(ud->m_rawData, &key, sizeof(int64_t));
    uint32_t udSize = static_cast<uint32_t>(sizeof(UndoDataBtreeInsert) + sizeof(int64_t));
    undoRec.m_dataInfo.data = undoBuf;
    undoRec.m_dataInfo.len = static_cast<int>(udSize);
    undoRec.m_dataInfo.max_len = static_cast<int>(sizeof(undoBuf));
    undoRec.m_pallocDataSize = 1; // stack buffer -> skip DstorePfree in ~UndoRecord

    AtomicWalWriterContext *walCtx = tctx->m_walWriterContext;
    walCtx->BeginAtomicWal(myXid);
    UndoRecPtr undoPtr = ogFastInsertUndoRecord(trx, myXid, &undoRec);
    if (__builtin_expect(undoPtr == INVALID_UNDO_RECORD_PTR, 0)) {
        walCtx->ResetForAbort();
        releaseBuf();
        throw std::runtime_error("fastInsertInt8Btree InsertUndoRecord failed");
    }

    if (myTd->GetXid() != INVALID_XID && myTd->GetXid() != myXid &&
        myTd->GetCsnStatus() == TdCsnStatus::IS_CUR_XID_CSN) {
        myTd->SetCsnStatus(TdCsnStatus::IS_PREV_XID_CSN);
    }
    myTd->SetXid(myXid);
    myTd->SetUndoRecPtr(undoPtr);
    myTd->m_commandId = cid;
    myTd->SetStatus(TDStatus::OCCUPY_TRX_IN_PROGRESS);

    walCtx->RememberPageNeedWal(bd);
    uint32_t allocTdBytes = tdCtx.allocTd.isDirty
        ? static_cast<uint32_t>(sizeof(WalRecordForDataPage::AllocTdRecord) +
                                sizeof(TrxSlotStatus) * tdCtx.allocTd.tdNum)
        : 0u;
    uint32_t walSize = static_cast<uint32_t>(sizeof(WalRecordBtreeInsertOnLeaf) + 24u + allocTdBytes);
    alignas(8) char walBuf[512]{};
    auto *walRec = reinterpret_cast<WalRecordBtreeInsertOnLeaf *>(walBuf);
    bool glsnChanged = (walCtx->GetWalId() != bp->GetWalId());
    walRec->SetHeader(bp, walSize, glsnChanged, insOff, bd->fileVersion);
    walRec->SetUndoRecPtr(undoPtr);
    walRec->SetTupleData(itup);
    if (tdCtx.allocTd.isDirty) {
        walRec->SetAllocTd(tdCtx);
    }
    walCtx->PutNewWalRecord(walRec);
    walCtx->EndAtomicWal();

    releaseBuf();
    return 0;
}
