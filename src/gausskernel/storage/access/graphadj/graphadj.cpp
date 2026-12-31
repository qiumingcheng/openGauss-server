/*-------------------------------------------------------------------------
 *
 * graphadj.cpp
 *    Native openGauss Ustore Graph Adjacency Index AM (graph_adj V10-Ustore).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "knl/knl_variable.h"

#include "access/genam.h"
#include "access/graphadj.h"
#include "access/nbtree.h"
#include "access/reloptions.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/ubtree.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "access/xlogproc.h"
#include "access/xlogutils.h"
#include "catalog/index.h"
#include "catalog/pg_am.h"
#include "catalog/pg_opclass.h"
#include "catalog/pg_type.h"
#include "graph/graph_compat.h"
#include "graph/graph_access.h"
#include "graph/graph_index_capabilities.h"
#include "graph/graph_provider.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "optimizer/cost.h"
#include "pgstat.h"
#include "storage/buf/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/procarray.h"
#include "storage/smgr/smgr.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/selfuncs.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"


#include "access/amapi.h"
#include "access/generic_xlog.h"
#include "access/heapam.h"
#include "access/itup.h"
#include "access/xact.h"

#define GA_MAGIC            0x6A0AU
#define GA_VERSION          10U
#define GA_NUM_STRIPES      16U
#define GA_META_BLK         0U
#define GA_FIRST_STRIPE_BLK 1U
#define GA_INIT_DIR_BLK     (GA_FIRST_STRIPE_BLK + GA_NUM_STRIPES) /* Block 17 */

#define GA_DIR_OUT          0
#define GA_DIR_IN           1

/* Page types */
#define GA_PAGE_META        1U
#define GA_PAGE_STRIPE      2U
#define GA_PAGE_DIR_INT     3U
#define GA_PAGE_DIR_LEAF    4U
#define GA_PAGE_SLOT        5U
#define GA_PAGE_SLAB        6U

/* Page opaque flags */
#define GA_FLAG_RIGHTMOST   0x0001U
#define GA_FLAG_ROOT        0x0002U

/* 24-byte special area at the end of every graph_adj V10 page */
typedef struct GraphAdjOpaqueData {
    uint16 magic;
    uint16 page_type;
    uint16 flags;
    uint16 count;
    BlockNumber right_blk;
    uint32 stripe_id;
    uint64 reserved;
} GraphAdjOpaqueData;

typedef GraphAdjOpaqueData *GraphAdjOpaque;

#define GA_DATA_START MAXALIGN(SizeOfPageHeaderData)
#define GA_DATA_END   (BLCKSZ - MAXALIGN(sizeof(GraphAdjOpaqueData)))
#define GA_USABLE     (GA_DATA_END - GA_DATA_START)

static inline GraphAdjOpaque ga_page_opaque(Page page)
{
    return (GraphAdjOpaque)PageGetSpecialPointer(page);
}

/* Block 0 payload */
typedef struct GraphAdjMetaData {
    uint32 version;
    uint32 num_stripes;
    uint64 build_generation;
    BlockNumber dir_root;
    uint16 dir_height;
    uint16 pad;
    uint64 total_vertices;
    uint64 total_edges;
} GraphAdjMetaData;

/* Blocks 1..16 payload (16 independent lock-striped allocators) */
typedef struct GraphAdjStripeData {
    BlockNumber cur_slab_blk;
    uint16 cur_slab_free_off;
    uint16 pad1;
    BlockNumber cur_slot_blk;
    uint16 cur_slot_count;
    uint16 pad2;
} GraphAdjStripeData;

/* 16-byte directory entry (509 entries/page -> height-2 holds 259k vertices) */
typedef struct GraphAdjDirEntry {
    int64 key;
    uint64 val; /* DIR_LEAF: slot_id = (blk<<16)|off; DIR_INT: child BlockNumber */
} GraphAdjDirEntry;

#define GA_DIR_MAX_ENTRIES (GA_USABLE / sizeof(GraphAdjDirEntry))

static inline uint64 ga_pack_slot_id(BlockNumber blk, uint16 off)
{
    return (((uint64)blk) << 16) | (uint64)off;
}

static inline BlockNumber ga_slot_blk(uint64 slot_id)
{
    return (BlockNumber)(slot_id >> 16);
}

static inline uint16 ga_slot_off(uint64 slot_id)
{
    return (uint16)(slot_id & 0xFFFFU);
}


/* One independently growing stream per direction. A slot never moves.
 * All offsets are aligned byte offsets. Each record is GaEdge followed
 * by an ordinary index tuple (including null bitmap, INCLUDE data and TID).
 */
#define GA_INLINE_BYTES 128U
struct GaVertexSlot {
    int64 key;
    BlockNumber head_blk[2];
    uint16 head_off[2];
    uint16 used[2];
    uint32 chunk_cnt[2];
    uint64 data[2][GA_INLINE_BYTES / sizeof(uint64)];
};
#define GA_SLOTS_PER_PAGE (GA_USABLE / sizeof(GaVertexSlot))

struct GaEdge {
    uint64 opposite;
    TransactionId xmin;
    TransactionId xmax;
    CommandId cmin;
    CommandId cmax;
};

struct GaRun {
    int64 owner;
    int64 low;
    int64 high;
    BlockNumber next;
    uint16 nextOff;
    uint16 cap;
    uint16 used;
    uint8 dir;
    uint8 packed;      /* dense prefix followed by normal insert records */
    uint16 stride;
    union {
        uint16 keyOff; /* plain homogeneous run */
        uint16 prefix; /* bytes of packed records */
    };
};
/* A bulk-loaded edge is frozen, so its xmin and cmin are implicit.
 * The page already records its owner. Store only the other key and the
 * full fixed-width payload, plus fields needed for a later MVCC delete.
 * The packed prefix never receives inserts. A plain suffix can grow in
 * the same run without rewriting or decompressing existing edges. */
struct GaBaseEdge {
    TransactionId xmax;
    CommandId cmax;
    BlockNumber oppositeBlock;
    uint16 oppositeOffset;
    ItemPointerData tid;
    int64 other;
};
static_assert(sizeof(GaBaseEdge) == 32, "unexpected packed graph edge layout");
#define GA_DIRECT_WORDS 8
#define GA_BASE_MAX (sizeof(GaBaseEdge) + (GA_DIRECT_WORDS - 2) * sizeof(Datum))

static inline uint64 ga_base_slot(const GaBaseEdge *base)
{
    return ga_pack_slot_id(base->oppositeBlock, base->oppositeOffset);
}

#define GA_RUN_BYTES (GA_USABLE - sizeof(GaRun))
static_assert(sizeof(GaEdge) % MAXIMUM_ALIGNOF == 0 && sizeof(GaRun) % MAXIMUM_ALIGNOF == 0,
              "misaligned graph adjacency layout");

static inline uint32 ga_stripe_for_key(int64 key)
{
    uint64 h = (uint64)key * 11400714819323198485ULL;
    return (uint32)((h >> 60) & (GA_NUM_STRIPES - 1U));
}

static inline uint32 ga_hash_key(int64 key)
{
    uint64 h = (uint64)key * 11400714819323198485ULL;
    return (uint32)(h ^ (h >> 32));
}

static inline void ga_init_page(Page page, uint16 page_type, uint16 flags, uint32 stripe_id)
{
    PageInit(page, BLCKSZ, MAXALIGN(sizeof(GraphAdjOpaqueData)));
    PageHeader phdr = (PageHeader)page;
    phdr->pd_lower = (uint16)GA_DATA_START;
    phdr->pd_upper = (uint16)GA_DATA_END;
    GraphAdjOpaque op = ga_page_opaque(page);
    memset(op, 0, sizeof(GraphAdjOpaqueData));
    op->magic = GA_MAGIC;
    op->page_type = page_type;
    op->flags = flags;
    op->count = 0;
    op->right_blk = InvalidBlockNumber;
    op->stripe_id = stripe_id;
    op->reserved = 0;
}

static inline GraphAdjMetaData *ga_meta_ptr(Page page)
{
    return (GraphAdjMetaData *)((char *)page + GA_DATA_START);
}

static inline GraphAdjStripeData *ga_stripe_ptr(Page page)
{
    return (GraphAdjStripeData *)((char *)page + GA_DATA_START);
}

static inline GraphAdjDirEntry *ga_dir_entries(Page page)
{
    return (GraphAdjDirEntry *)((char *)page + GA_DATA_START);
}

static inline GaVertexSlot *ga_slot_at(Page page, uint16 off)
{
    return (GaVertexSlot *)((char *)page + off);
}

/* One allocation per open relation, reclaimed by normal relcache resets.
 * Cache immutable locations only. Never cache visibility or mutable links. */
struct GaVCacheEntry {
    int64 key;
    BlockNumber slot_blk;
    uint16 slot_off;  /* zero is unused */
    /* Append hints remain valid because a published run never moves.
     * Recheck ownership and capacity under the slab lock on every hit. */
    BlockNumber append_blk[2];
    uint16 append_off[2];
};

struct GaRootCacheEntry {
    RelFileNode rnode;
    uint64 build_gen;
    BlockNumber dir_root;
    uint16 dir_height;
    uint16 nentries;
    uint32 mask;
    GraphAdjDirEntry entries[GA_DIR_MAX_ENTRIES];
    GaVCacheEntry slots[FLEXIBLE_ARRAY_MEMBER];
};

static void ga_rcache_invalidate(Relation rel)
{
    if (rel->rd_amcache != NULL) {
        pfree(rel->rd_amcache);
        rel->rd_amcache = NULL;
    }
}

static GaRootCacheEntry *ga_rcache_get(Relation rel)
{
    GaRootCacheEntry *rc = (GaRootCacheEntry *)rel->rd_amcache;
    if (rc != NULL && RelFileNodeEquals(rc->rnode, rel->rd_node))
        return rc;
    ga_rcache_invalidate(rel);
    Buffer mbuf = ReadBuffer(rel, GA_META_BLK);
    LockBuffer(mbuf, BUFFER_LOCK_SHARE);
    Page mpage = BufferGetPage(mbuf);
    if (PageIsNew(mpage) || ga_page_opaque(mpage)->magic != GA_MAGIC ||
        ga_page_opaque(mpage)->page_type != GA_PAGE_META || ga_meta_ptr(mpage)->version != GA_VERSION)
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
            errmsg("incompatible graph_adj index, rebuild using REINDEX")));
    GraphAdjMetaData meta = *ga_meta_ptr(mpage);
    UnlockReleaseBuffer(mbuf);

    uint32 entries = 1024;
    while (entries < (1U << 17) && entries < meta.total_vertices * 2)
        entries *= 2;
    rc = (GaRootCacheEntry *)MemoryContextAllocZero(rel->rd_indexcxt,
        offsetof(GaRootCacheEntry, slots) + entries * sizeof(GaVCacheEntry));
    rc->mask = entries - 1;
    rc->rnode = rel->rd_node;
    rc->build_gen = meta.build_generation;
    rc->dir_root = meta.dir_root;
    rc->dir_height = meta.dir_height;
    rc->nentries = 0;

    if (meta.dir_height == 2 && meta.dir_root != InvalidBlockNumber) {
        Buffer rbuf = ReadBuffer(rel, meta.dir_root);
        LockBuffer(rbuf, BUFFER_LOCK_SHARE);
        Page rpage = BufferGetPage(rbuf);
        GraphAdjOpaque rop = ga_page_opaque(rpage);
        if (rop->magic == GA_MAGIC && rop->page_type == GA_PAGE_DIR_INT &&
            rop->count > 0 && rop->count <= GA_DIR_MAX_ENTRIES) {
            rc->nentries = rop->count;
            memcpy(rc->entries, ga_dir_entries(rpage),
                   sizeof(GraphAdjDirEntry) * rop->count);
        }
        UnlockReleaseBuffer(rbuf);
    }
    rel->rd_amcache = rc;
    return rc;
}

/* Short probe chains avoid thrashing the vertex and append hints on
 * interleaved workloads. Cache misses always use the directory. There are
 * no deletions, so lookup may stop at the first unoccupied entry. */
static inline GaVCacheEntry *ga_entry(GaRootCacheEntry *rc, int64 key)
{
    uint32 slot = ga_hash_key(key) & rc->mask;
    for (unsigned int i = 0; i < 6; ++i) {
        GaVCacheEntry *e = &rc->slots[(slot + i) & rc->mask];
        if (!e->slot_off || e->key == key)
            return e;
    }
    return &rc->slots[slot];
}

static inline void ga_vcache_put(Relation rel, int64 key, BlockNumber blk, uint16 off)
{
    GaRootCacheEntry *rc = ga_rcache_get(rel);
    GaVCacheEntry *e = ga_entry(rc, key);
    e->append_off[0] = e->append_off[1] = 0;
    e->key = key;
    e->slot_blk = blk;
    e->slot_off = off;
}

static uint64 ga_generation(Relation rel)
{
    return ga_rcache_get(rel)->build_gen;
}

static inline void ga_log_full_image(Relation rel, Buffer buf)
{
    if (!RelationNeedsWAL(rel))
        return;
    Page page = BufferGetPage(buf);
    XLogBeginInsert();
    XLogRegisterBuffer(0, buf, REGBUF_FORCE_IMAGE | REGBUF_STANDARD);
    XLogRecPtr recptr = XLogInsert(RM_XLOG_ID, XLOG_FPI);
    PageSetLSN(page, recptr);
}

static inline void ga_log_full_image2(Relation rel, Buffer buf0, Buffer buf1)
{
    if (!RelationNeedsWAL(rel))
        return;
    XLogBeginInsert();
    XLogRegisterBuffer(0, buf0, REGBUF_FORCE_IMAGE | REGBUF_STANDARD);
    XLogRegisterBuffer(1, buf1, REGBUF_FORCE_IMAGE | REGBUF_STANDARD);
    XLogRecPtr recptr = XLogInsert(RM_XLOG_ID, XLOG_FPI | XLOG_MERGE_RECORD);
    PageSetLSN(BufferGetPage(buf0), recptr);
    PageSetLSN(BufferGetPage(buf1), recptr);
}

static inline Buffer ga_extend_page(Relation rel)
{
    LockRelationForExtension(rel, ExclusiveLock);
    Buffer buf = ReadBuffer(rel, P_NEW);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    UnlockRelationForExtension(rel, ExclusiveLock);
    return buf;
}

/* RM_GENERIC_ID fragments use the layout of writeFragment()
 * in generic_xlog.cpp. The affected ranges are known up front. */
static void ga_delta(Relation rel, Buffer b, const void *a, Size len,
                     const void *extra = NULL, Size size = 0, const void *last = NULL, Size bytes = 0)
{
    MarkBufferDirty(b);
    if (!RelationNeedsWAL(rel))
        return;
    Page page = BufferGetPage(b);
    OffsetNumber first[] = {(OffsetNumber)((const char *)a - page), (OffsetNumber)len};
    Assert(first[0] + len <= BLCKSZ);
    OffsetNumber second[2], third[2];
    XLogBeginInsert();
    XLogRegisterBuffer(0, b, REGBUF_STANDARD);
    XLogRegisterBufData(0, (char *)first, sizeof(first));
    XLogRegisterBufData(0, (char *)a, len);
    if (size) {
        second[0] = (OffsetNumber)((const char *)extra - page);
        second[1] = (OffsetNumber)size;
        Assert(second[0] + size <= BLCKSZ);
        XLogRegisterBufData(0, (char *)second, sizeof(second));
        XLogRegisterBufData(0, (char *)extra, size);
    }
    if (bytes) {
        third[0] = (OffsetNumber)((const char *)last - page);
        third[1] = (OffsetNumber)bytes;
        Assert(third[0] + bytes <= BLCKSZ);
        XLogRegisterBufData(0, (char *)third, sizeof(third));
        XLogRegisterBufData(0, (char *)last, bytes);
    }
    XLogRecPtr lsn = XLogInsert(RM_GENERIC_ID, XLOG_GENERIC_LOG);
    PageSetLSN(page, lsn);
}

/* A new slot or slab allocation changes an existing page and its stripe.
 * Log both in one generic record, in stripe -> data lock order. New pages
 * and directory splits still require full images. The row is initialized
 * in full up to "bytes"; any reserved tail is outside the live stream. */
static void ga_alloc_delta(Relation rel, Buffer stripe, Buffer data, const void *row, Size bytes)
{
    MarkBufferDirty(stripe);
    MarkBufferDirty(data);
    if (!RelationNeedsWAL(rel))
        return;
    Page header = BufferGetPage(stripe);
    Page page = BufferGetPage(data);
    OffsetNumber fragments[4][2];
    auto field = [&](int n, int id, Page base, const void *address, Size length) {
        fragments[n][0] = (OffsetNumber)((const char *)address - base);
        fragments[n][1] = (OffsetNumber)length;
        Assert(fragments[n][0] + length <= BLCKSZ);
        XLogRegisterBufData(id, (char *)fragments[n], sizeof(fragments[n]));
        XLogRegisterBufData(id, (char *)address, length);
    };
    XLogBeginInsert();
    XLogRegisterBuffer(0, stripe, REGBUF_STANDARD);
    field(0, 0, header, ga_stripe_ptr(header), sizeof(GraphAdjStripeData));
    XLogRegisterBuffer(1, data, REGBUF_STANDARD);
    field(1, 1, page, &((PageHeader)page)->pd_lower, sizeof(((PageHeader)page)->pd_lower));
    field(2, 1, page, row, bytes);
    field(3, 1, page, &ga_page_opaque(page)->count, sizeof(ga_page_opaque(page)->count));
    XLogRecPtr lsn = XLogInsert(RM_GENERIC_ID, XLOG_GENERIC_LOG);
    PageSetLSN(header, lsn);
    PageSetLSN(page, lsn);
}

/* Allocate a new immutable vertex slot from stripe s. Lock order: STRIPE -> SLOT. */
static void ga_alloc_vertex_slot(Relation rel, int64 key,
                                  BlockNumber *out_slot_blk, uint16 *out_slot_off)
{
    uint32 s = ga_stripe_for_key(key);
    Buffer sbuf = ReadBuffer(rel, GA_FIRST_STRIPE_BLK + s);
    LockBuffer(sbuf, BUFFER_LOCK_EXCLUSIVE);
    Page spage = BufferGetPage(sbuf);
    GraphAdjStripeData *sd = ga_stripe_ptr(spage);

    Buffer vbuf = InvalidBuffer;
    BlockNumber vblk = sd->cur_slot_blk;
    uint16 voff = 0;

    if (vblk == InvalidBlockNumber || sd->cur_slot_count >= GA_SLOTS_PER_PAGE) {
        vbuf = ga_extend_page(rel);
        Page vpage = BufferGetPage(vbuf);
        vblk = BufferGetBlockNumber(vbuf);
        START_CRIT_SECTION();
        ga_init_page(vpage, GA_PAGE_SLOT, 0, s);
        voff = (uint16)GA_DATA_START;
        GaVertexSlot *slot = ga_slot_at(vpage, voff);
        memset(slot, 0, sizeof(GaVertexSlot));
        slot->key = key;
        slot->head_blk[0] = InvalidBlockNumber;
        slot->head_blk[1] = InvalidBlockNumber;
        ga_page_opaque(vpage)->count = 1;
        ((PageHeader)vpage)->pd_lower = (uint16)(voff + sizeof(GaVertexSlot));
        sd->cur_slot_blk = vblk;
        sd->cur_slot_count = 1;
        MarkBufferDirty(vbuf);
        MarkBufferDirty(sbuf);
        ga_log_full_image2(rel, vbuf, sbuf);
        END_CRIT_SECTION();
    } else {
        vbuf = ReadBuffer(rel, vblk);
        LockBuffer(vbuf, BUFFER_LOCK_EXCLUSIVE);
        Page vpage = BufferGetPage(vbuf);
        START_CRIT_SECTION();
        voff = (uint16)(GA_DATA_START + sd->cur_slot_count * sizeof(GaVertexSlot));
        GaVertexSlot *slot = ga_slot_at(vpage, voff);
        memset(slot, 0, sizeof(GaVertexSlot));
        slot->key = key;
        slot->head_blk[0] = InvalidBlockNumber;
        slot->head_blk[1] = InvalidBlockNumber;
        sd->cur_slot_count++;
        ga_page_opaque(vpage)->count = sd->cur_slot_count;
        ((PageHeader)vpage)->pd_lower = (uint16)(voff + sizeof(GaVertexSlot));
        ga_alloc_delta(rel, sbuf, vbuf, slot, sizeof(*slot));
        END_CRIT_SECTION();
    }

    UnlockReleaseBuffer(vbuf);
    UnlockReleaseBuffer(sbuf);

    *out_slot_blk = vblk;
    *out_slot_off = voff;
}

static inline int ga_dir_bsearch_ge(const GraphAdjDirEntry *ents, uint16 n, int64 key)
{
    int lo = 0, hi = (int)n;
    while (lo < hi) {
        int mid = (lo + hi) >> 1;
        if (ents[mid].key < key)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

static inline int ga_dir_bsearch_child(const GraphAdjDirEntry *ents, uint16 n, int64 key)
{
    int lo = 1, hi = (int)n;
    while (lo < hi) {
        int mid = (lo + hi) >> 1;
        if (ents[mid].key <= key)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo - 1;
}

/* Read-only directory lookup: returns true and fills (slot_blk, slot_off) if key exists */
static bool ga_dir_lookup(Relation rel, int64 key,
                           BlockNumber *out_slot_blk, uint16 *out_slot_off)
{
    /* Relation-local immutable slot cache (stable until relfilenode changes). */
    GaRootCacheEntry *rc = ga_rcache_get(rel);
    GaVCacheEntry *ce = ga_entry(rc, key);
    if (likely(ce->slot_off != 0 && ce->key == key)) {
        *out_slot_blk = ce->slot_blk;
        *out_slot_off = ce->slot_off;
        return true;
    }

    BlockNumber blk = InvalidBlockNumber;

    if (rc->dir_height == 2 && rc->nentries > 0) {
        int idx = ga_dir_bsearch_child(rc->entries, rc->nentries, key);
        blk = (BlockNumber)rc->entries[idx].val;
    } else {
        blk = rc->dir_root;
    }

    /* Descend (if height != 2 or uncached) + B-link follow right on leaf */
    for (;;) {
        Buffer buf = ReadBuffer(rel, blk);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        GraphAdjOpaque op = ga_page_opaque(page);
        GraphAdjDirEntry *ents = ga_dir_entries(page);

        if (op->page_type == GA_PAGE_DIR_INT) {
            int idx = ga_dir_bsearch_child(ents, op->count, key);
            BlockNumber next = (BlockNumber)ents[idx].val;
            UnlockReleaseBuffer(buf);
            blk = next;
            continue;
        }

        if (op->page_type != GA_PAGE_DIR_LEAF || op->magic != GA_MAGIC || op->count > GA_DIR_MAX_ENTRIES)
            ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj directory")));
        /* On DIR_LEAF: follow right_blk if key exceeds our rightmost entry and right_blk exists */
        if (op->right_blk != InvalidBlockNumber && op->count > 0 &&
            key > ents[op->count - 1].key) {
            /* Search the sibling once under its own latch. A key in the
             * inter-page gap naturally misses at the sibling's lower bound. */
            blk = op->right_blk;
            UnlockReleaseBuffer(buf);
            continue;
        }

        int pos = ga_dir_bsearch_ge(ents, op->count, key);
        if (pos < (int)op->count && ents[pos].key == key) {
            uint64 sid = ents[pos].val;
            UnlockReleaseBuffer(buf);
            *out_slot_blk = ga_slot_blk(sid);
            *out_slot_off = ga_slot_off(sid);
            /* Warm vcache with slot_id (never cache mutable head pointers) */
            ga_vcache_put(rel, key, *out_slot_blk, *out_slot_off);
            return true;
        }

        UnlockReleaseBuffer(buf);
        return false;
    }
}

/* Lookup or atomically create a vertex slot in the Unified Vertex Directory */
static void ga_dir_find_or_create_slot(Relation rel, int64 key,
                                        BlockNumber *out_slot_blk, uint16 *out_slot_off)
{
    if (likely(ga_dir_lookup(rel, key, out_slot_blk, out_slot_off)))
        return;

    /* Read live dir_root from Meta (rare: brand-new vertex!) */
    Buffer mbuf = ReadBuffer(rel, GA_META_BLK);
    LockBuffer(mbuf, BUFFER_LOCK_SHARE);
    GraphAdjMetaData meta = *ga_meta_ptr(BufferGetPage(mbuf));
    UnlockReleaseBuffer(mbuf);

    BlockNumber parent_blk = InvalidBlockNumber;
    BlockNumber cur_blk = meta.dir_root;

    for (;;) {
        Buffer buf = ReadBuffer(rel, cur_blk);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        GraphAdjOpaque op = ga_page_opaque(page);
        if (op->page_type == GA_PAGE_DIR_LEAF) {
            UnlockReleaseBuffer(buf);
            break;
        }
        GraphAdjDirEntry *ents = ga_dir_entries(page);
        int idx = ga_dir_bsearch_child(ents, op->count, key);
        parent_blk = cur_blk;
        cur_blk = (BlockNumber)ents[idx].val;
        UnlockReleaseBuffer(buf);
    }

    /* Now lock leaf exclusively and follow right_blk if needed */
    Buffer lbuf = ReadBuffer(rel, cur_blk);
    LockBuffer(lbuf, BUFFER_LOCK_EXCLUSIVE);
    for (;;) {
        Page lpage = BufferGetPage(lbuf);
        GraphAdjOpaque lop = ga_page_opaque(lpage);
        GraphAdjDirEntry *ents = ga_dir_entries(lpage);

        if (lop->right_blk != InvalidBlockNumber && lop->count > 0 &&
            key > ents[lop->count - 1].key) {
            BlockNumber rblk = lop->right_blk;
            Buffer rbuf = ReadBuffer(rel, rblk);
            LockBuffer(rbuf, BUFFER_LOCK_EXCLUSIVE);
            Page rpage = BufferGetPage(rbuf);
            GraphAdjOpaque rop = ga_page_opaque(rpage);
            GraphAdjDirEntry *rents = ga_dir_entries(rpage);
            if (rop->count > 0 && key >= rents[0].key) {
                UnlockReleaseBuffer(lbuf);
                lbuf = rbuf;
                cur_blk = rblk;
                continue;
            }
            UnlockReleaseBuffer(rbuf);
        }
        break;
    }

    Page lpage = BufferGetPage(lbuf);
    GraphAdjOpaque lop = ga_page_opaque(lpage);
    GraphAdjDirEntry *ents = ga_dir_entries(lpage);
    int pos = ga_dir_bsearch_ge(ents, lop->count, key);

    if (pos < (int)lop->count && ents[pos].key == key) {
        uint64 sid = ents[pos].val;
        UnlockReleaseBuffer(lbuf);
        *out_slot_blk = ga_slot_blk(sid);
        *out_slot_off = ga_slot_off(sid);
        ga_vcache_put(rel, key, *out_slot_blk, *out_slot_off);
        return;
    }

    /* Brand-new vertex: allocate immutable slot (lock order: DIR_LEAF -> STRIPE -> SLOT) */
    BlockNumber sblk;
    uint16 soff;
    ga_alloc_vertex_slot(rel, key, &sblk, &soff);
    uint64 new_sid = ga_pack_slot_id(sblk, soff);

    if (likely(lop->count < GA_DIR_MAX_ENTRIES)) {
        START_CRIT_SECTION();
        if (pos < (int)lop->count) {
            memmove(&ents[pos + 1], &ents[pos],
                    sizeof(GraphAdjDirEntry) * (lop->count - pos));
        }
        ents[pos].key = key;
        ents[pos].val = new_sid;
        lop->count++;
        ((PageHeader)lpage)->pd_lower = (uint16)(GA_DATA_START + lop->count * sizeof(GraphAdjDirEntry));
        /* The prefix before pos is unchanged, even after a middle insert. */
        ga_delta(rel, lbuf, &((PageHeader)lpage)->pd_lower, sizeof(uint16),
                 &ents[pos], sizeof(*ents) * (lop->count - pos), &lop->count, sizeof(lop->count));
        END_CRIT_SECTION();
        UnlockReleaseBuffer(lbuf);
    } else {
        /* Split DIR_LEAF 50/50 into new right sibling */
        GraphAdjDirEntry tmp[GA_DIR_MAX_ENTRIES + 1];
        memcpy(tmp, ents, sizeof(GraphAdjDirEntry) * pos);
        tmp[pos].key = key;
        tmp[pos].val = new_sid;
        memcpy(&tmp[pos + 1], &ents[pos], sizeof(GraphAdjDirEntry) * (lop->count - pos));
        uint16 total = lop->count + 1;
        uint16 left_n = total / 2;
        uint16 right_n = total - left_n;
        int64 split_key = tmp[left_n].key;

        Buffer rbuf = ga_extend_page(rel);
        Page rpage = BufferGetPage(rbuf);
        BlockNumber rblk = BufferGetBlockNumber(rbuf);

        START_CRIT_SECTION();
        ga_init_page(rpage, GA_PAGE_DIR_LEAF, (lop->flags & GA_FLAG_RIGHTMOST), 0);
        GraphAdjOpaque rop = ga_page_opaque(rpage);
        rop->right_blk = lop->right_blk;
        rop->count = right_n;
        memcpy(ga_dir_entries(rpage), &tmp[left_n], sizeof(GraphAdjDirEntry) * right_n);
        ((PageHeader)rpage)->pd_lower = (uint16)(GA_DATA_START + right_n * sizeof(GraphAdjDirEntry));

        lop->flags &= ~(GA_FLAG_RIGHTMOST | GA_FLAG_ROOT);
        lop->right_blk = rblk;
        lop->count = left_n;
        memcpy(ents, tmp, sizeof(GraphAdjDirEntry) * left_n);
        ((PageHeader)lpage)->pd_lower = (uint16)(GA_DATA_START + left_n * sizeof(GraphAdjDirEntry));

        MarkBufferDirty(lbuf);
        MarkBufferDirty(rbuf);
        ga_log_full_image2(rel, lbuf, rbuf);
        END_CRIT_SECTION();

        UnlockReleaseBuffer(rbuf);
        UnlockReleaseBuffer(lbuf);

        /* Insert (split_key, rblk) into parent or promote new root */
        if (parent_blk == InvalidBlockNumber) {
            /* Height 1 -> Height 2 */
            Buffer m = ReadBuffer(rel, GA_META_BLK);
            LockBuffer(m, BUFFER_LOCK_EXCLUSIVE);
            GraphAdjMetaData *mp = ga_meta_ptr(BufferGetPage(m));
            if (mp->dir_height == 1 && mp->dir_root == cur_blk) {
                Buffer newroot = ga_extend_page(rel);
                Page nrp = BufferGetPage(newroot);
                BlockNumber nrblk = BufferGetBlockNumber(newroot);
                START_CRIT_SECTION();
                ga_init_page(nrp, GA_PAGE_DIR_INT, GA_FLAG_ROOT | GA_FLAG_RIGHTMOST, 0);
                GraphAdjOpaque nrop = ga_page_opaque(nrp);
                GraphAdjDirEntry *nre = ga_dir_entries(nrp);
                nre[0].key = PG_INT64_MIN;
                nre[0].val = cur_blk;
                nre[1].key = split_key;
                nre[1].val = rblk;
                nrop->count = 2;
                ((PageHeader)nrp)->pd_lower = (uint16)(GA_DATA_START + 2 * sizeof(GraphAdjDirEntry));
                mp->dir_root = nrblk;
                mp->dir_height = 2;
                MarkBufferDirty(newroot);
                MarkBufferDirty(m);
                ga_log_full_image2(rel, newroot, m);
                END_CRIT_SECTION();
                UnlockReleaseBuffer(newroot);
            } else {
                parent_blk = mp->dir_root;
            }
            UnlockReleaseBuffer(m);
        }

        if (parent_blk != InvalidBlockNumber) {
            Buffer pbuf = ReadBuffer(rel, parent_blk);
            LockBuffer(pbuf, BUFFER_LOCK_EXCLUSIVE);
            Page ppage = BufferGetPage(pbuf);
            GraphAdjOpaque pop = ga_page_opaque(ppage);
            if (pop->page_type == GA_PAGE_DIR_INT && pop->count < GA_DIR_MAX_ENTRIES) {
                GraphAdjDirEntry *pents = ga_dir_entries(ppage);
                int ppos = ga_dir_bsearch_ge(pents, pop->count, split_key);
                START_CRIT_SECTION();
                if (ppos < (int)pop->count) {
                    memmove(&pents[ppos + 1], &pents[ppos],
                            sizeof(GraphAdjDirEntry) * (pop->count - ppos));
                }
                pents[ppos].key = split_key;
                pents[ppos].val = rblk;
                pop->count++;
                ((PageHeader)ppage)->pd_lower = (uint16)(GA_DATA_START + pop->count * sizeof(GraphAdjDirEntry));
                MarkBufferDirty(pbuf);
                ga_log_full_image(rel, pbuf);
                END_CRIT_SECTION();
            }
            UnlockReleaseBuffer(pbuf);
        }
        ga_rcache_invalidate(rel);

    }

    *out_slot_blk = sblk;
    *out_slot_off = soff;
    ga_vcache_put(rel, key, sblk, soff);
}

/* Two non-null bigint keys precede any optional payload. The tuple retains
 * its native header, null bitmap, varlen data and original row identifier. */
static inline int64 ga_key(IndexTuple it, int column)
{
    int64 key;
    memcpy(&key, (char *)it + IndexInfoFindDataOffset(it->t_info) + column * sizeof(key), sizeof(key));
    return key;
}

static inline Size ga_bytes(IndexTuple it)
{
    return sizeof(GaEdge) + MAXALIGN(IndexTupleSize(it));
}

/* For a contiguous array of 64-bit by-value attributes the byte layout
 * is exactly IndexTupleData plus the Datum array. All other layouts, in
 * particular null bitmaps and varlena, use the normal index tuple builder. */
union GaTupleBuffer {
    uint64 align;
    char raw[MAXALIGN(sizeof(IndexTupleData)) + GA_DIRECT_WORDS * sizeof(Datum)];
};

static inline IndexTuple ga_direct_tuple(TupleDesc desc, Datum *values, const bool *nulls,
                                         ItemPointer tid, char *buf)
{
    if (sizeof(Datum) != sizeof(int64) || desc->natts > GA_DIRECT_WORDS)
        return NULL;
    for (int i = 0; i < desc->natts; ++i) {
        Form_pg_attribute a = TupleDescAttr(desc, i);
        if (nulls[i] || !a->attbyval || a->attlen != sizeof(Datum))
            return NULL;
    }
    const Size len = desc->natts * sizeof(Datum);
    IndexTuple it = (IndexTuple)buf;
    it->t_tid = *tid;
    it->t_info = (uint16)(IndexInfoFindDataOffset(0) + len);
    memcpy(buf + IndexInfoFindDataOffset(0), values, len);
    return it;
}

static IndexTuple ga_form(Relation index, Datum *values, const bool *nulls, ItemPointer tid)
{
    if (nulls[0] || nulls[1])
        ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION), errmsg("graph_adj requires non-null endpoints")));
    IndexTuple it = index_form_tuple(RelationGetDescr(index), values, nulls);
    it->t_tid = *tid;
    if (ga_bytes(it) > GA_RUN_BYTES)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("graph_adj index tuple exceeds one page"),
            errhint("Remove wide INCLUDE columns from this index.")));
    return it;
}

static inline void ga_put(char *where, IndexTuple it, uint64 opposite, TransactionId xid, CommandId cid)
{
    GaEdge *e = (GaEdge *)where;
    e->opposite = opposite;
    e->xmin = xid;
    e->cmin = cid;
    e->xmax = InvalidTransactionId;
    e->cmax = InvalidCommandId;
    memcpy(e + 1, it, IndexTupleSize(it));
}

static inline bool ga_visible(const GaEdge *e, Snapshot snap)
{
    if (snap == NULL || snap->satisfies == SNAPSHOT_ANY)
        return true;
    if (e->xmax == FrozenTransactionId)
        return false;
    const bool mvcc = IsMVCCSnapshot(snap);
    TransactionIdStatus status;
    if (e->xmin != FrozenTransactionId) {
        if (TransactionIdIsCurrentTransactionId(e->xmin)) {
            if (mvcc && e->cmin >= snap->curcid)
                return false;
        } else if (mvcc ? !XidVisibleInSnapshot(e->xmin, snap, &status, InvalidBuffer, NULL)
                        : !TransactionIdDidCommit(e->xmin)) {
            return false;
        }
    }
    if (!TransactionIdIsValid(e->xmax))
        return true;
    if (TransactionIdIsCurrentTransactionId(e->xmax))
        return mvcc && e->cmax >= snap->curcid;
    return mvcc ? !XidVisibleInSnapshot(e->xmax, snap, &status, InvalidBuffer, NULL)
                : !TransactionIdDidCommit(e->xmax);
}

static inline bool ga_base_visible(const GaBaseEdge *base, Snapshot snap)
{
    if (!TransactionIdIsValid(base->xmax))
        return true;
    GaEdge version = {0, FrozenTransactionId, base->xmax, 0, base->cmax};
    return ga_visible(&version, snap);
}

static inline GaVertexSlot *ga_slot(Page page, uint16 off, int64 key)
{
    if (PageIsNew(page) || ga_page_opaque(page)->magic != GA_MAGIC ||
        ga_page_opaque(page)->page_type != GA_PAGE_SLOT || off < GA_DATA_START ||
        (off - GA_DATA_START) % sizeof(GaVertexSlot) != 0 ||
        off + sizeof(GaVertexSlot) > ((PageHeader)page)->pd_lower ||
        ga_slot_at(page, off)->key != key || ga_slot_at(page, off)->used[0] > GA_INLINE_BYTES ||
        ga_slot_at(page, off)->used[1] > GA_INLINE_BYTES)
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj vertex slot")));
    return ga_slot_at(page, off);
}

static inline GaRun *ga_run(Page page, uint16 off, int64 key, int dir)
{
    if (PageIsNew(page) || off < GA_DATA_START || MAXALIGN(off) != off ||
        ga_page_opaque(page)->magic != GA_MAGIC || ga_page_opaque(page)->page_type != GA_PAGE_SLAB ||
        off + sizeof(GaRun) > ((PageHeader)page)->pd_lower)
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj chunk")));
    GaRun *r = (GaRun *)(page + off);
    if (r->owner != key || r->dir != dir || r->used > r->cap ||
        (r->packed && (r->stride < sizeof(GaBaseEdge) || r->stride > GA_BASE_MAX ||
                       r->stride % MAXIMUM_ALIGNOF || r->prefix > r->used || r->prefix % r->stride)) ||
        off + sizeof(GaRun) + r->cap > ((PageHeader)page)->pd_lower)
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj stream")));
    return r;
}

static inline void ga_init_run(GaRun *r, int64 key, int dir, Size cap, BlockNumber next, uint16 off)
{
    r->owner = key;
    r->dir = dir;
    r->packed = 0;
    r->stride = r->keyOff = 0;
    r->cap = (uint16)cap;
    r->used = 0;
    r->next = next;
    r->nextOff = off;
    r->low = PG_INT64_MAX;
    r->high = PG_INT64_MIN;
}

static inline void ga_push(GaRun *r, IndexTuple it, uint64 opposite, TransactionId xid, CommandId cid)
{
    const int64 other = ga_key(it, 1 - r->dir);
    r->low = Min(r->low, other);
    r->high = Max(r->high, other);
    if (r->packed) {
        Assert(xid != FrozenTransactionId);
    } else if (xid != FrozenTransactionId) {
        r->stride = 0;
    } else {
        const uint16 off = sizeof(GaEdge) + IndexInfoFindDataOffset(it->t_info) + (1 - r->dir) * sizeof(int64);
        if (r->used == 0) {
            r->stride = (uint16)ga_bytes(it);
            r->keyOff = off;
        } else if (r->stride != ga_bytes(it) || r->keyOff != off) {
            r->stride = 0;
        }
    }
    ga_put((char *)(r + 1) + r->used, it, opposite, xid, cid);
    r->used += ga_bytes(it);
}

static inline void ga_push_base(GaRun *r, IndexTuple it, uint64 opposite, uint16 stride)
{
    GaBaseEdge *e = (GaBaseEdge *)((char *)(r + 1) + r->used);
    e->xmax = InvalidTransactionId;
    e->cmax = InvalidCommandId;
    e->oppositeBlock = ga_slot_blk(opposite);
    e->oppositeOffset = ga_slot_off(opposite);
    e->tid = it->t_tid;
    e->other = ga_key(it, 1 - r->dir);
    if (stride > sizeof(*e))
        memcpy(e + 1, (char *)it + IndexInfoFindDataOffset(0) + 2 * sizeof(int64), stride - sizeof(*e));
    r->low = Min(r->low, e->other);
    r->high = Max(r->high, e->other);
    r->packed = 1;
    r->stride = stride;
    r->used += stride;
    r->prefix = r->used;
}

static inline Size ga_record_size(GaEdge *e, Size left)
{
    if (left < sizeof(GaEdge) + sizeof(IndexTupleData))
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("short graph_adj entry")));
    IndexTuple it = (IndexTuple)(e + 1);
    Size len = ga_bytes(it);
    if (len > left || IndexTupleSize(it) < IndexInfoFindDataOffset(it->t_info) + 2 * sizeof(int64))
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj index tuple")));
    return len;
}

/* If both mutable tails are known, coalesce the two independent page
 * fragments into one WAL record. Acquire only slab locks, always in block
 * order. No directory, slot or allocator locks are taken here. A cache miss,
 * shared slab or lack of space is handled by ordinary directional append. */
static bool ga_try_pair(Relation rel, IndexTuple it, int64 src, int64 dst, uint64 srcSlot, uint64 dstSlot,
                        TransactionId xid, CommandId cid)
{
    GaRootCacheEntry *rc = ga_rcache_get(rel);
    GaVCacheEntry *out = ga_entry(rc, src);
    if (out->key != src || !out->append_off[GA_DIR_OUT])
        return false;
    GaVCacheEntry *in = ga_entry(rc, dst);
    if (in->key != dst || !in->append_off[GA_DIR_IN])
        return false;
    BlockNumber head[2] = {out->append_blk[GA_DIR_OUT], in->append_blk[GA_DIR_IN]};
    if (head[0] == head[1])
        return false;
    uint16 off[2] = {out->append_off[GA_DIR_OUT], in->append_off[GA_DIR_IN]};
    Buffer buffers[2] = {ReadBuffer(rel, head[0]), ReadBuffer(rel, head[1])};
    int first = head[0] > head[1] ? 1 : 0;
    LockBuffer(buffers[first], BUFFER_LOCK_EXCLUSIVE);
    LockBuffer(buffers[1 - first], BUFFER_LOCK_EXCLUSIVE);
    Page pages[2] = {BufferGetPage(buffers[0]), BufferGetPage(buffers[1])};
    GaRun *runs[2] = {ga_run(pages[0], off[0], src, GA_DIR_OUT), ga_run(pages[1], off[1], dst, GA_DIR_IN)};
    const Size len = ga_bytes(it);
    bool fits = runs[0]->used + len <= runs[0]->cap && runs[1]->used + len <= runs[1]->cap;
    if (fits) {
        const bool wal = RelationNeedsWAL(rel);
        OffsetNumber fragments[2][4];
        START_CRIT_SECTION();
        if (wal)
            XLogBeginInsert();
        for (int n = 0; n < 2; ++n) {
            /* Use the same order for recovery as for the buffer locks. */
            int dir = n ^ first;
            GaRun *r = runs[dir];
            int64 other = dir == GA_DIR_OUT ? dst : src;
            char *to = (char *)(r + 1) + r->used;
            bool same = (r->packed || !r->stride) && r->low <= other && other <= r->high;
            ga_push(r, it, dir == GA_DIR_OUT ? dstSlot : srcSlot, xid, cid);
            MarkBufferDirty(buffers[dir]);
            if (wal) {
                char *header = same ? (char *)&r->used : (char *)r;
                OffsetNumber *fragment = fragments[n];
                fragment[0] = header - pages[dir];
                fragment[1] = same ? sizeof(r->used) : sizeof(*r);
                fragment[2] = to - pages[dir];
                fragment[3] = len;
                XLogRegisterBuffer(n, buffers[dir], REGBUF_STANDARD);
                XLogRegisterBufData(n, (char *)fragment, 2 * sizeof(OffsetNumber));
                XLogRegisterBufData(n, header, fragment[1]);
                XLogRegisterBufData(n, (char *)(fragment + 2), 2 * sizeof(OffsetNumber));
                XLogRegisterBufData(n, to, len);
            }
        }
        if (wal) {
            XLogRecPtr lsn = XLogInsert(RM_GENERIC_ID, XLOG_GENERIC_LOG);
            PageSetLSN(pages[0], lsn);
            PageSetLSN(pages[1], lsn);
        }
        END_CRIT_SECTION();
    }
    UnlockReleaseBuffer(buffers[1 - first]);
    UnlockReleaseBuffer(buffers[first]);
    return fits;
}

static inline bool ga_try_append(Relation rel, int64 key, int dir, BlockNumber head, uint16 off,
                                 IndexTuple it, uint64 opposite, TransactionId xid, CommandId cid)
{
    Buffer b = ReadBuffer(rel, head);
    LockBuffer(b, BUFFER_LOCK_EXCLUSIVE);
    GaRun *r = ga_run(BufferGetPage(b), off, key, dir);
    const Size len = ga_bytes(it);
    bool fits = r->used + len <= r->cap;
    if (fits) {
        char *to = (char *)(r + 1) + r->used;
        int64 other = ga_key(it, 1 - dir);
        bool sizeOnly = (r->packed || !r->stride) && r->low <= other && other <= r->high;
        START_CRIT_SECTION();
        ga_push(r, it, opposite, xid, cid);
        if (sizeOnly)
            ga_delta(rel, b, &r->used, sizeof(r->used), to, len);
        else
            ga_delta(rel, b, r, sizeof(*r), to, len);
        END_CRIT_SECTION();
    }
    UnlockReleaseBuffer(b);
    return fits;
}

static inline void ga_remember_run(Relation rel, int64 key, int dir, BlockNumber head, uint16 off)
{
    GaRootCacheEntry *rc = (GaRootCacheEntry *)rel->rd_amcache;
    if (rc != NULL) {
        GaVCacheEntry *cache = ga_entry(rc, key);
        if (cache->slot_off && cache->key == key) {
            cache->append_blk[dir] = head;
            cache->append_off[dir] = off;
        }
    }
}

/* Never hold a slot while acquiring a stripe. Materialize an unreachable
 * run, then link it under the slot lock against the current head. */
static void ga_append(Relation rel, int64 key, BlockNumber blk, uint16 off, int dir,
                      IndexTuple it, uint64 opposite, TransactionId xid, CommandId cid)
{
    const Size len = ga_bytes(it);
    GaRootCacheEntry *rc = ga_rcache_get(rel);
    GaVCacheEntry *ce = ga_entry(rc, key);
    uint16 triedOff = ce->key == key && ce->slot_off ? ce->append_off[dir] : 0;
    BlockNumber triedHead = ce->append_blk[dir];
    if (triedOff && ga_try_append(rel, key, dir, triedHead, triedOff, it, opposite, xid, cid))
        return;
    Buffer v = ReadBuffer(rel, blk);
    LockBuffer(v, BUFFER_LOCK_EXCLUSIVE);
    GaVertexSlot *slot = ga_slot(BufferGetPage(v), off, key);
    if (slot->head_blk[dir] == InvalidBlockNumber && slot->used[dir] + len <= GA_INLINE_BYTES) {
        char *to = (char *)slot->data[dir] + slot->used[dir];
        START_CRIT_SECTION();
        ga_put(to, it, opposite, xid, cid);
        slot->used[dir] += len;
        ga_delta(rel, v, &slot->used[dir], sizeof(uint16), to, len);
        END_CRIT_SECTION();
        UnlockReleaseBuffer(v);
        return;
    }
    BlockNumber head = slot->head_blk[dir];
    uint16 hoff = slot->head_off[dir];
    uint32 chunks = slot->chunk_cnt[dir];
    UnlockReleaseBuffer(v);
    if (head != InvalidBlockNumber && !(head == triedHead && hoff == triedOff) &&
        ga_try_append(rel, key, dir, head, hoff, it, opposite, xid, cid)) {
        ga_remember_run(rel, key, dir, head, hoff);
        return;
    }
    /* Pack whole records. Subtract the header first: raw powers of
     * two waste a whole run per page. Keep an intermediate shared
     * size before allocating a full page for each growing stream. */
    static const uint8 perPage[] = {24, 10, 5, 3, 2};
    Size cap = GA_RUN_BYTES;
    if (chunks < lengthof(perPage)) {
        Size room = GA_USABLE / perPage[chunks] - sizeof(GaRun);
        if (room >= len)
            cap = room / len * len;
        else
            cap = len <= GA_USABLE / 2 - sizeof(GaRun) ? len : GA_RUN_BYTES;
    }
    uint32 stripe = ga_stripe_for_key(key);
    Buffer alloc = InvalidBuffer;
    GraphAdjStripeData *sd = NULL;
    BlockNumber target = InvalidBlockNumber;
    uint16 pos = GA_DATA_START;
    if (cap != GA_RUN_BYTES) {
        alloc = ReadBuffer(rel, GA_FIRST_STRIPE_BLK + stripe);
        LockBuffer(alloc, BUFFER_LOCK_EXCLUSIVE);
        sd = ga_stripe_ptr(BufferGetPage(alloc));
        if (sd->cur_slab_free_off + sizeof(GaRun) + cap <= GA_DATA_END) {
            target = sd->cur_slab_blk;
            pos = sd->cur_slab_free_off;
        }
    }
    Buffer b = InvalidBuffer;
    if (target != InvalidBlockNumber) {
        b = ReadBuffer(rel, target);
        LockBuffer(b, BUFFER_LOCK_EXCLUSIVE);
        /* An interrupted allocation may have advanced the page itself
         * before persisting its stripe hint. Never overwrite such a run. */
        pos = ((PageHeader)BufferGetPage(b))->pd_lower;
        if (pos + sizeof(GaRun) + cap > GA_DATA_END) {
            UnlockReleaseBuffer(b);
            target = InvalidBlockNumber;
            pos = GA_DATA_START;
        }
    }
    if (target == InvalidBlockNumber) {
        b = ga_extend_page(rel);
        target = BufferGetBlockNumber(b);
    }
    Page p = BufferGetPage(b);
    START_CRIT_SECTION();
    if (pos == GA_DATA_START)
        ga_init_page(p, GA_PAGE_SLAB, 0, stripe);
    GaRun *run = (GaRun *)(p + pos);
    ga_init_run(run, key, dir, cap, head, hoff);
    ga_push(run, it, opposite, xid, cid);
    ga_page_opaque(p)->count++;
    ((PageHeader)p)->pd_lower = (uint16)(pos + sizeof(*run) + cap);
    if (pos == GA_DATA_START) {
        /* Exclude the untouched zero tail from the initial WAL image.
         * The first image describes a complete one-record run. Restore
         * the reservation with a logged delta before publishing either
         * the allocator hint or the slot head. If replay stops in
         * between, the short orphan remains a valid page. */
        bool reserve = RelationNeedsWAL(rel) && cap >= len + 256;
        if (reserve) {
            run->cap = run->used;
            ((PageHeader)p)->pd_lower = (uint16)(pos + sizeof(*run) + run->used);
        }
        MarkBufferDirty(b);
        ga_log_full_image(rel, b);
        if (reserve) {
            run->cap = (uint16)cap;
            ((PageHeader)p)->pd_lower = (uint16)(pos + sizeof(*run) + cap);
            ga_delta(rel, b, &((PageHeader)p)->pd_lower, sizeof(uint16), &run->cap, sizeof(run->cap));
        }
    }
    if (sd) {
        sd->cur_slab_blk = target;
        sd->cur_slab_free_off = ((PageHeader)p)->pd_lower;
        if (pos == GA_DATA_START)
            ga_delta(rel, alloc, sd, sizeof(*sd));
        else
            ga_alloc_delta(rel, alloc, b, run, sizeof(*run) + len);
    } else {
        /* A full-sized run receives a newly extended, imaged page. */
        Assert(pos == GA_DATA_START);
    }
    END_CRIT_SECTION();
    UnlockReleaseBuffer(b);
    if (sd)
        UnlockReleaseBuffer(alloc);
    v = ReadBuffer(rel, blk);
    LockBuffer(v, BUFFER_LOCK_EXCLUSIVE);
    slot = ga_slot(BufferGetPage(v), off, key);
    /* In the uncontended case the persisted next pointer is already
     * correct. Re-link only if another writer published a new head. */
    if (head != slot->head_blk[dir] || hoff != slot->head_off[dir]) {
        b = ReadBuffer(rel, target);
        LockBuffer(b, BUFFER_LOCK_EXCLUSIVE);
        run = ga_run(BufferGetPage(b), pos, key, dir);
        START_CRIT_SECTION();
        run->next = slot->head_blk[dir];
        run->nextOff = slot->head_off[dir];
        ga_delta(rel, b, run, sizeof(*run));
        END_CRIT_SECTION();
        UnlockReleaseBuffer(b);
    }
    START_CRIT_SECTION();
    slot->head_blk[dir] = target;
    slot->head_off[dir] = pos;
    slot->chunk_cnt[dir]++;
    ga_delta(rel, v, &slot->head_blk[dir],
             (char *)(&slot->chunk_cnt[dir] + 1) - (char *)&slot->head_blk[dir]);
    END_CRIT_SECTION();
    UnlockReleaseBuffer(v);
    ga_remember_run(rel, key, dir, target, pos);
}

static bool ga_mark(Relation rel, Buffer b, char *data, uint16 used, ItemPointer tid,
                    int dir, int64 other, TransactionId xid, CommandId cid, bool rollback, GaRun *run = NULL)
{
    Size pos = 0;
    if (run && run->packed) {
        for (; pos < run->prefix; pos += run->stride) {
            GaBaseEdge *e = (GaBaseEdge *)(data + pos);
            if (e->other != other || !ItemPointerEquals(&e->tid, tid))
                continue;
            if (TransactionIdIsValid(e->xmax) && (e->xmax == FrozenTransactionId ||
                TransactionIdIsCurrentTransactionId(e->xmax) ||
                TransactionIdDidCommit(e->xmax) || TransactionIdIsInProgress(e->xmax)))
                continue;
            START_CRIT_SECTION();
            e->xmax = rollback ? FrozenTransactionId : xid;
            e->cmax = cid;
            ga_delta(rel, b, e, offsetof(GaBaseEdge, oppositeBlock));
            END_CRIT_SECTION();
            return true;
        }
    }
    while (pos < used) {
        GaEdge *e = (GaEdge *)(data + pos);
        pos += ga_record_size(e, used - pos);
        IndexTuple it = (IndexTuple)(e + 1);
        if (!ItemPointerEquals(&it->t_tid, tid) || ga_key(it, 1 - dir) != other)
            continue;
        if (e->xmin != FrozenTransactionId && !TransactionIdIsCurrentTransactionId(e->xmin) &&
            !TransactionIdDidCommit(e->xmin))
            continue;
        if (TransactionIdIsValid(e->xmax) && (e->xmax == FrozenTransactionId ||
            TransactionIdIsCurrentTransactionId(e->xmax) ||
            TransactionIdDidCommit(e->xmax) || TransactionIdIsInProgress(e->xmax)))
            continue;
        START_CRIT_SECTION();
        e->xmax = rollback ? FrozenTransactionId : xid;
        e->cmax = cid;
        /* Keep xmax..cmax in one contiguous fragment. Neither the
         * opposite slot nor xmin changes on delete. */
        const Size versionBytes = sizeof(*e) - offsetof(GaEdge, xmax);
        if (run && !run->packed && run->stride) {
            /* The summary and xmax change must replay atomically. */
            run->stride = 0;
            ga_delta(rel, b, &e->xmax, versionBytes, &run->stride, sizeof(run->stride));
        } else {
            ga_delta(rel, b, &e->xmax, versionBytes);
        }
        END_CRIT_SECTION();
        return true;
    }
    return false;
}

static bool ga_remove(Relation rel, int64 key, int dir, int64 other, ItemPointer tid,
                      TransactionId xid, CommandId cid, bool rollback)
{
    BlockNumber blk;
    uint16 off;
    if (!ga_dir_lookup(rel, key, &blk, &off))
        return false;
    Buffer v = ReadBuffer(rel, blk);
    LockBuffer(v, BUFFER_LOCK_EXCLUSIVE);
    GaVertexSlot *slot = ga_slot(BufferGetPage(v), off, key);
    BlockNumber next = slot->head_blk[dir];
    uint16 nextOff = slot->head_off[dir];
    bool found = ga_mark(rel, v, (char *)slot->data[dir], slot->used[dir], tid, dir, other, xid, cid, rollback);
    UnlockReleaseBuffer(v);
    while (!found && next != InvalidBlockNumber) {
        CHECK_FOR_INTERRUPTS();
        Buffer b = ReadBuffer(rel, next);
        LockBuffer(b, BUFFER_LOCK_EXCLUSIVE);
        GaRun *r = ga_run(BufferGetPage(b), nextOff, key, dir);
        if (r->low <= other && other <= r->high)
            found = ga_mark(rel, b, (char *)(r + 1), r->used, tid, dir, other, xid, cid, rollback, r);
        next = r->next;
        nextOff = r->nextOff;
        UnlockReleaseBuffer(b);
    }
    return found;
}

/* Resume within one page without holding a pin across executor callbacks. */
struct GaCursor {
    int64 key;
    int64 target;
    int dir;
    bool filter;
    bool pending;
    bool packed;
    uint16 prefix;
    GaTupleBuffer decoded;
    uint16 stride;
    uint16 keyOff;
    BlockNumber next;
    uint16 nextOff;
    uint16 pos;
    uint16 used;
    uint32 remaining;
    uint64 data[BLCKSZ / sizeof(uint64)];
};

static void ga_start(GaCursor *c, Relation index, int64 key, int dir, uint64 slotHint)
{
    c->dir = dir;
    c->key = key;
    c->pos = c->used = 0;
    c->remaining = 0;
    c->next = InvalidBlockNumber;
    c->filter = c->pending = c->packed = false;
    c->prefix = 0;
    c->stride = c->keyOff = 0;
    BlockNumber blk = ga_slot_blk(slotHint);
    uint16 off = ga_slot_off(slotHint);
    if (!slotHint && !ga_dir_lookup(index, key, &blk, &off))
        return;
    Buffer v = ReadBuffer(index, blk);
    LockBuffer(v, BUFFER_LOCK_SHARE);
    GaVertexSlot *slot = ga_slot(BufferGetPage(v), off, key);
    c->next = slot->head_blk[dir];
    c->nextOff = slot->head_off[dir];
    c->remaining = slot->chunk_cnt[dir];
    c->used = slot->used[dir];
    memcpy(c->data, slot->data[dir], c->used);
    UnlockReleaseBuffer(v);
}

/* Both cursor variants advance the chain with the same bounds and cycle
 * checks. The returned data is borrowed only until UnlockReleaseBuffer. */
static inline Buffer ga_read_run(GaCursor *c, Relation index, const char **data)
{
    CHECK_FOR_INTERRUPTS();
    if (c->remaining-- == 0)
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("cyclic graph_adj run list")));
    Buffer b = ReadBuffer(index, c->next);
    LockBuffer(b, BUFFER_LOCK_SHARE);
    GaRun *r = ga_run(BufferGetPage(b), c->nextOff, c->key, c->dir);
    c->next = r->next;
    c->nextOff = r->nextOff;
    c->stride = r->stride;
    c->packed = r->packed != 0;
    c->prefix = c->packed ? r->prefix : 0;
    c->keyOff = r->keyOff;
    if (!c->packed && c->stride && (c->stride < sizeof(GaEdge) + sizeof(IndexTupleData) + 2 * sizeof(int64) ||
        c->keyOff + sizeof(int64) > c->stride || c->stride % MAXIMUM_ALIGNOF || r->used % c->stride))
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj frozen run")));
    c->pos = 0;
    c->used = (!c->filter || (r->low <= c->target && c->target <= r->high)) ? r->used : 0;
    *data = (const char *)(r + 1);
    return b;
}

/* Equality on both endpoints is common during edge maintenance. Keep
 * only matching records, not the entire neighbor list, in cursor scratch.
 * Preserve order, parallel edges and version fields; visibility is still
 * evaluated by ga_next after releasing the shared page latch. */
static inline void ga_copy_bound_run(GaCursor *c, const char *data)
{
    uint16 pos = 0;
    uint16 kept = 0;
    char *dest = (char *)c->data;
    while (pos < c->prefix) {
        const GaBaseEdge *e = (const GaBaseEdge *)(data + pos);
        if (e->other == c->target) {
            memcpy(dest + kept, e, c->stride);
            kept += c->stride;
        }
        pos += c->stride;
    }
    c->prefix = kept;
    while (pos < c->used) {
        GaEdge *e = (GaEdge *)(data + pos);
        Size len = ga_record_size(e, c->used - pos);
        if (ga_key((IndexTuple)(e + 1), 1 - c->dir) == c->target) {
            memcpy(dest + kept, e, len);
            kept += len;
        }
        pos += len;
    }
    c->used = kept;
}

static IndexTuple ga_next(GaCursor *c, Relation index, Snapshot snapshot, int64 *oppKey, uint64 *oppSlot)
{
    for (;;) {
        while (c->pos < c->used) {
            if (c->pos < c->prefix) {
                GaBaseEdge *base = (GaBaseEdge *)((char *)c->data + c->pos);
                c->pos += c->stride;
                if ((c->filter && base->other != c->target) || !ga_base_visible(base, snapshot))
                    continue;
                *oppKey = base->other;
                *oppSlot = ga_base_slot(base);
                IndexTuple tuple = (IndexTuple)c->decoded.raw;
                tuple->t_tid = base->tid;
                Size payload = c->stride - sizeof(*base);
                tuple->t_info = IndexInfoFindDataOffset(0) + 2 * sizeof(int64) + payload;
                int64 *values = (int64 *)(c->decoded.raw + IndexInfoFindDataOffset(0));
                values[c->dir] = c->key;
                values[1 - c->dir] = base->other;
                if (payload)
                    memcpy(values + 2, base + 1, payload);
                return tuple;
            }
            GaEdge *e = (GaEdge *)((char *)c->data + c->pos);
            c->pos += ga_record_size(e, c->used - c->pos);
            IndexTuple it = (IndexTuple)(e + 1);
            const int64 key = ga_key(it, 1 - c->dir);
            if (c->filter && key != c->target)
                continue;
            if ((e->xmin != FrozenTransactionId || TransactionIdIsValid(e->xmax)) &&
                !ga_visible(e, snapshot))
                continue;
            *oppKey = key;
            *oppSlot = e->opposite;
            return it;
        }
        if (c->next == InvalidBlockNumber)
            return NULL;
        const char *data;
        Buffer b = ga_read_run(c, index, &data);
        if (c->used && c->filter && c->used > GA_INLINE_BYTES)
            ga_copy_bound_run(c, data);
        else if (c->used)
            memcpy(c->data, data, c->used);
        UnlockReleaseBuffer(b);
    }
}

/* Resolve a sorted batch before locking any slot. A cached root can lag
 * behind a leaf split, so fall back to the B-link search outside its range. */
static void ga_resolve_batch(Relation index, const int64 *keys, uint32 nkeys, const uint64 *hints, uint64 *slots)
{
    GaRootCacheEntry *rc = ga_rcache_get(index);
    Buffer leaf = InvalidBuffer;
    GraphAdjDirEntry *entries = NULL;
    int n = 0;
    int pos = 0;
    /* For dense, sorted probes a linear leaf merge wins over random reads
     * and writes to the much wider per-vertex cache. Do not evict point
     * lookup/append hints for a directory-wide sweep. */
    const bool stream = rc->nentries && nkeys >= (uint32)rc->nentries * 32;
    for (uint32 i = 0; i < nkeys; i++) {
        if ((i & 1023) == 0)
            CHECK_FOR_INTERRUPTS();
        int64 key = keys[i];
        if (hints && hints[i]) {
            slots[i] = hints[i];
            continue;
        }
        GaVCacheEntry *cached = stream ? NULL : ga_entry(rc, key);
        if (cached && cached->slot_off && cached->key == key) {
            slots[i] = ga_pack_slot_id(cached->slot_blk, cached->slot_off);
            continue;
        }
        if (n && (key < entries[0].key || key > entries[n - 1].key)) {
            UnlockReleaseBuffer(leaf);
            leaf = InvalidBuffer;
            n = 0;
        }
        if (!n && rc->nentries > 0) {
            int idx = ga_dir_bsearch_child(rc->entries, rc->nentries, key);
            leaf = ReadBuffer(index, (BlockNumber)rc->entries[idx].val);
            LockBuffer(leaf, BUFFER_LOCK_SHARE);
            Page p = BufferGetPage(leaf);
            GraphAdjOpaque op = ga_page_opaque(p);
            if (op->magic != GA_MAGIC || op->page_type != GA_PAGE_DIR_LEAF ||
                op->count == 0 || op->count > GA_DIR_MAX_ENTRIES)
                ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj directory leaf")));
            n = op->count;
            entries = ga_dir_entries(p);
            pos = ga_dir_bsearch_ge(entries, n, key);
        }
        if (n && key >= entries[0].key && key <= entries[n - 1].key) {
            if (pos > 0 && entries[pos - 1].key >= key)
                pos = ga_dir_bsearch_ge(entries, n, key);
            while (pos < n && entries[pos].key < key)
                pos++;
            /* A key missing strictly within this locked leaf cannot be
             * on a sibling. Out-of-range probes still follow B-links. */
            slots[i] = (pos < n && entries[pos].key == key) ? entries[pos].val : 0;
            if (!slots[i] || !cached)
                continue;
            cached->append_off[0] = cached->append_off[1] = 0;
            cached->slot_blk = ga_slot_blk(slots[i]);
            cached->slot_off = ga_slot_off(slots[i]);
            cached->key = key;
            continue;
        }
        if (BufferIsValid(leaf)) {
            UnlockReleaseBuffer(leaf);
            leaf = InvalidBuffer;
            n = 0;
            pos = 0;
        }
        BlockNumber blk;
        uint16 off;
        slots[i] = ga_dir_lookup(index, key, &blk, &off) ? ga_pack_slot_id(blk, off) : 0;
    }
    if (BufferIsValid(leaf))
        UnlockReleaseBuffer(leaf);
}

/* The callback is a pure membership test on a query-local set. It must
 * never acquire locks or call the executor while we hold a page latch. */
static inline bool ga_any_visible(char *data, uint16 used, int dir, Snapshot snap,
                                  bool (*contains)(int64, void *), void *ctx, uint64 *examined,
                                  const GaRun *run = NULL)
{
    Size pos = 0;
    if (run && run->packed) {
        for (; pos < run->prefix; pos += run->stride) {
            GaBaseEdge *e = (GaBaseEdge *)(data + pos);
            if (ga_base_visible(e, snap)) {
                (*examined)++;
                if (contains(e->other, ctx))
                    return true;
            }
        }
    }
    while (pos < used) {
        GaEdge *e = (GaEdge *)(data + pos);
        pos += ga_record_size(e, used - pos);
        if ((e->xmin != FrozenTransactionId || TransactionIdIsValid(e->xmax)) && !ga_visible(e, snap))
            continue;
        (*examined)++;
        if (contains(ga_key((IndexTuple)(e + 1), 1 - dir), ctx))
            return true;
    }
    return false;
}

bool GraphAdjBatchExists(Relation index, Snapshot snapshot, uint64 generation, int dir, const int64 *keys,
                         uint32 nkeys, const uint64 *hints, bool *found, uint64 *slots,
                         bool (*contains)(int64, void *), void *ctx, uint64 *examined)
{
    if (index->rd_rel->relam != GRAPHADJ_AM_OID || !generation || !snapshot || !IsMVCCSnapshot(snapshot) ||
        dir < 0 || dir > 1 || ga_generation(index) != generation)
        return false;
    ga_resolve_batch(index, keys, nkeys, hints, slots);
    /* Resolve all inline prefixes on a slot page before fetching any
     * external runs. Retain only scalar link values after releasing the
     * latch; published blocks are never moved or unlinked. The bound also
     * caps the latch duration for repeated keys in an input batch. */
    struct Pending {
        uint32 index;
        BlockNumber next;
        uint32 remaining;
        uint16 off;
    } pending[GA_SLOTS_PER_PAGE];
    for (uint32 i = 0; i < nkeys; ) {
        CHECK_FOR_INTERRUPTS();
        if (!slots[i]) {
            found[i++] = false;
            continue;
        }
        BlockNumber blk = ga_slot_blk(slots[i]);
        Buffer v = ReadBuffer(index, blk);
        LockBuffer(v, BUFFER_LOCK_SHARE);
        uint32 count = 0;
        uint32 start = i;
        do {
            GaVertexSlot *s = ga_slot(BufferGetPage(v), ga_slot_off(slots[i]), keys[i]);
            found[i] = ga_any_visible((char *)s->data[dir], s->used[dir], dir, snapshot, contains, ctx, examined);
            if (!found[i] && s->head_blk[dir] != InvalidBlockNumber)
                pending[count++] = {i, s->head_blk[dir], s->chunk_cnt[dir], s->head_off[dir]};
            ++i;
            /* An isolated vertex has no slot. Keep the current slot
             * page pinned across small gaps in the vertex domain. */
            while (i < nkeys && i - start < lengthof(pending) && !slots[i])
                found[i++] = false;
        } while (i < nkeys && i - start < lengthof(pending) && ga_slot_blk(slots[i]) == blk);
        UnlockReleaseBuffer(v);

        /* Neighboring vertices often share a slab. Reuse its shared
         * latch only within this bounded group; never hold two pages. */
        Buffer b = InvalidBuffer;
        BlockNumber current = InvalidBlockNumber;
        for (uint32 j = 0; j < count; ++j) {
            Pending *p = pending + j;
            while (p->next != InvalidBlockNumber) {
                if (p->remaining-- == 0)
                    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("cyclic graph_adj run list")));
                if (p->next != current) {
                    if (BufferIsValid(b))
                        UnlockReleaseBuffer(b);
                    CHECK_FOR_INTERRUPTS();
                    current = p->next;
                    b = ReadBuffer(index, current);
                    LockBuffer(b, BUFFER_LOCK_SHARE);
                }
                GaRun *r = ga_run(BufferGetPage(b), p->off, keys[p->index], dir);
                if (ga_any_visible((char *)(r + 1), r->used, dir, snapshot, contains, ctx, examined, r)) {
                    found[p->index] = true;
                    break;
                }
                p->next = r->next;
                p->off = r->nextOff;
            }
        }
        if (BufferIsValid(b))
            UnlockReleaseBuffer(b);
    }
    return true;
}

#include "graphadj_provider.inc"

/* Index build uses the table AM's build snapshot. Its memory context
 * outlives the per-row expression context reset by the table scan. */
static void ga_finish_build(Buffer b, bool wal)
{
    START_CRIT_SECTION();
    MarkBufferDirty(b);
    if (wal)
        log_newpage_buffer(b, true);
    END_CRIT_SECTION();
}

/* Intern endpoint IDs while scanning the heap. Only distinct vertex IDs
 * need a global sort. Two counting passes group edges by dense ordinal. */
struct GaBuildVertex {
    int64 key;
    uint32 ordinal;
};

struct GaBuildEdge {
    IndexTuple it;
    uint32 vertex[2];
};

struct GaBuildNeighbor {
    IndexTuple it;
    uint32 other;
};

struct GaBuildState {
    GaBuildEdge *edges;
    int64 count;
    int64 cap;
    GaBuildVertex *vertices;
    uint32 *buckets;
    uint32 nverts;
    char *nextTuple;
    Size available;
    uint32 mask;
    MemoryContext context;
};

static uint32 ga_build_intern(GaBuildState *bs, int64 key)
{
    if (bs->nverts >= bs->mask / 2) {
        if (bs->mask >= (1U << 29) - 1)
            ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("graph_adj directory capacity exceeded")));
        uint32 size = bs->mask ? (bs->mask + 1) * 2 : 2048;
        bs->mask = size - 1;
        if (bs->buckets)
            pfree(bs->buckets);
        bs->buckets = (uint32 *)palloc_extended(sizeof(uint32) * size, MCXT_ALLOC_HUGE | MCXT_ALLOC_ZERO);
        Size bytes = sizeof(GaBuildVertex) * (size / 2);
        bs->vertices = (GaBuildVertex *)(bs->vertices ? repalloc_huge(bs->vertices, bytes) :
                                                        palloc_extended(bytes, MCXT_ALLOC_HUGE));
        for (uint32 i = 0; i < bs->nverts; ++i) {
            uint32 bucket = ga_hash_key(bs->vertices[i].key) & bs->mask;
            while (bs->buckets[bucket])
                bucket = (bucket + 1) & bs->mask;
            bs->buckets[bucket] = i + 1;
        }
    }
    uint32 bucket = ga_hash_key(key) & bs->mask;
    while (bs->buckets[bucket]) {
        uint32 id = bs->buckets[bucket] - 1;
        if (bs->vertices[id].key == key)
            return id;
        bucket = (bucket + 1) & bs->mask;
    }
    uint32 id = bs->nverts++;
    bs->vertices[id].key = key;
    bs->vertices[id].ordinal = id;
    bs->buckets[bucket] = id + 1;
    return id;
}

static void ga_build_callback(Relation index, HeapTuple htup, Datum *values,
                              const bool *isnull, bool alive, void *state)
{
    if (!alive)
        return;
    GaBuildState *bs = (GaBuildState *)state;
    MemoryContext old = MemoryContextSwitchTo(bs->context);
    if (bs->count >= bs->cap) {
        int64 n = bs->cap ? bs->cap * 2 : 1024;
        bs->edges = (GaBuildEdge *)(bs->cap ? repalloc_huge(bs->edges, sizeof(GaBuildEdge) * n) :
            palloc_extended(sizeof(GaBuildEdge) * n, MCXT_ALLOC_HUGE));
        bs->cap = n;
    }
    GaBuildEdge *e = &bs->edges[bs->count++];
    if (bs->available < sizeof(GaTupleBuffer)) {
        bs->available = 64 * 1024;
        bs->nextTuple = (char *)palloc(bs->available);
    }
    e->it = ga_direct_tuple(RelationGetDescr(index), values, isnull, &htup->t_self, bs->nextTuple);
    if (e->it != NULL) {
        Size len = MAXALIGN(IndexTupleSize(e->it));
        bs->nextTuple += len;
        bs->available -= len;
    } else {
        e->it = ga_form(index, values, isnull, &htup->t_self);
    }
    e->vertex[0] = ga_build_intern(bs, DatumGetInt64(values[0]));
    e->vertex[1] = ga_build_intern(bs, DatumGetInt64(values[1]));
    MemoryContextSwitchTo(old);
}

static int ga_cmp_vertex(const void *a, const void *b)
{
    int64 x = ((const GaBuildVertex *)a)->key;
    int64 y = ((const GaBuildVertex *)b)->key;
    return (x > y) - (x < y);
}

static int ga_cmp_neighbor(const void *a, const void *b)
{
    uint32 x = ((const GaBuildNeighbor *)a)->other;
    uint32 y = ((const GaBuildNeighbor *)b)->other;
    return (x > y) - (x < y);
}

static void ga_init_empty_index(Relation index, bool need_wal)
{
    /* Block 0: META */
    Buffer mbuf = ReadBuffer(index, P_NEW);
    LockBuffer(mbuf, BUFFER_LOCK_EXCLUSIVE);
    Page mpage = BufferGetPage(mbuf);
    ga_init_page(mpage, GA_PAGE_META, 0, 0);
    GraphAdjMetaData *meta = ga_meta_ptr(mpage);
    memset(meta, 0, sizeof(*meta));
    meta->version = GA_VERSION;
    meta->num_stripes = GA_NUM_STRIPES;
    meta->build_generation = (uint64)GetCurrentTimestamp();
    meta->dir_root = GA_INIT_DIR_BLK;
    meta->dir_height = 1;
    ((PageHeader)mpage)->pd_lower = (uint16)(GA_DATA_START + sizeof(GraphAdjMetaData));
    ga_finish_build(mbuf, need_wal);
    UnlockReleaseBuffer(mbuf);

    /* Blocks 1..16: 16 STRIPE allocator pages */
    for (uint32 s = 0; s < GA_NUM_STRIPES; s++) {
        Buffer sbuf = ReadBuffer(index, P_NEW);
        LockBuffer(sbuf, BUFFER_LOCK_EXCLUSIVE);
        Page spage = BufferGetPage(sbuf);
        ga_init_page(spage, GA_PAGE_STRIPE, 0, s);
        GraphAdjStripeData *sd = ga_stripe_ptr(spage);
        sd->cur_slab_blk = InvalidBlockNumber;
        sd->cur_slab_free_off = (uint16)GA_DATA_START;
        sd->cur_slot_blk = InvalidBlockNumber;
        sd->cur_slot_count = 0;
        ((PageHeader)spage)->pd_lower = (uint16)(GA_DATA_START + sizeof(GraphAdjStripeData));
        ga_finish_build(sbuf, need_wal);
        UnlockReleaseBuffer(sbuf);
    }

    /* Block 17: empty initial DIR_LEAF root */
    Buffer dbuf = ReadBuffer(index, P_NEW);
    LockBuffer(dbuf, BUFFER_LOCK_EXCLUSIVE);
    Page dpage = BufferGetPage(dbuf);
    ga_init_page(dpage, GA_PAGE_DIR_LEAF, GA_FLAG_ROOT | GA_FLAG_RIGHTMOST, 0);
    ga_finish_build(dbuf, need_wal);
    UnlockReleaseBuffer(dbuf);
}

static IndexBuildResult *graphadjbuild_internal(Relation heap, Relation index, IndexInfo *indexInfo)
{

    int nkeys = IndexRelationGetNumberOfKeyAttributes(index);
    if (nkeys != 2 || TupleDescAttr(RelationGetDescr(index), 0)->atttypid != INT8OID ||
        TupleDescAttr(RelationGetDescr(index), 1)->atttypid != INT8OID) {
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                errmsg("graph_adj index requires two bigint key columns (src, dst)")));
    }

    GaBuildState bs;
    memset(&bs, 0, sizeof(bs));
    bs.context = AllocSetContextCreate(CurrentMemoryContext, "graph_adj bulk tuples", ALLOCSET_DEFAULT_SIZES);

    double reltuples = tableam_index_build_scan(heap, index, indexInfo, true,
                                                ga_build_callback, (void *)&bs,
                                                NULL, 0, InvalidBlockNumber);

    bool need_wal = RelationNeedsWAL(index);

    if (bs.count == 0) {
        ga_rcache_invalidate(index);
        ga_init_empty_index(index, need_wal);
        MemoryContextDelete(bs.context);
        IndexBuildResult *res = (IndexBuildResult *)palloc0(sizeof(IndexBuildResult));
        res->heap_tuples = reltuples;
        res->index_tuples = 0;
        return res;
    }

    /* 1. Convert encounter order to dense, sorted vertex ordinals. */
    const int64 nverts = bs.nverts;
    int64 *all_v = (int64 *)palloc_extended(sizeof(int64) * nverts, MCXT_ALLOC_HUGE);
    qsort(bs.vertices, nverts, sizeof(GaBuildVertex), ga_cmp_vertex);
    for (uint32 v = 0; v < bs.nverts; ++v) {
        all_v[v] = bs.vertices[v].key;
        bs.buckets[bs.vertices[v].ordinal] = v;
    }
    for (int64 i = 0; i < bs.count; i++) {
        GaBuildEdge *edge = &bs.edges[i];
        edge->vertex[0] = bs.buckets[edge->vertex[0]];
        edge->vertex[1] = bs.buckets[edge->vertex[1]];
    }
    pfree(bs.buckets);
    pfree(bs.vertices);

    /* Pre-allocate Block 0 (META) & Blocks 1..16 (STRIPES) first */
    Buffer mbuf = ReadBuffer(index, P_NEW);
    LockBuffer(mbuf, BUFFER_LOCK_EXCLUSIVE);
    ga_init_page(BufferGetPage(mbuf), GA_PAGE_META, 0, 0);
    MarkBufferDirty(mbuf);
    UnlockReleaseBuffer(mbuf);

    for (uint32 s = 0; s < GA_NUM_STRIPES; s++) {
        Buffer sbuf = ReadBuffer(index, P_NEW);
        LockBuffer(sbuf, BUFFER_LOCK_EXCLUSIVE);
        Page spage = BufferGetPage(sbuf);
        ga_init_page(spage, GA_PAGE_STRIPE, 0, s);
        GraphAdjStripeData *sd = ga_stripe_ptr(spage);
        sd->cur_slab_blk = InvalidBlockNumber;
        sd->cur_slab_free_off = (uint16)GA_DATA_START;
        sd->cur_slot_blk = InvalidBlockNumber;
        sd->cur_slot_count = 0;
        ((PageHeader)spage)->pd_lower = (uint16)(GA_DATA_START + sizeof(GraphAdjStripeData));
        ga_finish_build(sbuf, need_wal);
        UnlockReleaseBuffer(sbuf);
    }

    /* 2. Assign immutable GA_SLOT locations to all nverts vertices */
    int64 nslot_pages = (nverts + (int64)GA_SLOTS_PER_PAGE - 1) / (int64)GA_SLOTS_PER_PAGE;
    BlockNumber first_slot_blk = GA_FIRST_STRIPE_BLK + GA_NUM_STRIPES; /* Block 17 */
    GaVertexSlot *slots = (GaVertexSlot *)palloc_extended(
        sizeof(GaVertexSlot) * nverts, MCXT_ALLOC_HUGE);
    memset(slots, 0, sizeof(GaVertexSlot) * nverts);
    uint64 *slot_ids = (uint64 *)palloc_extended(sizeof(uint64) * nverts, MCXT_ALLOC_HUGE);

    for (int64 v = 0; v < nverts; v++) {
        BlockNumber sblk = first_slot_blk + (BlockNumber)(v / (int64)GA_SLOTS_PER_PAGE);
        uint16 soff = (uint16)(GA_DATA_START + (v % (int64)GA_SLOTS_PER_PAGE) * sizeof(GaVertexSlot));
        slots[v].key = all_v[v];
        slots[v].head_blk[0] = InvalidBlockNumber;
        slots[v].head_blk[1] = InvalidBlockNumber;
        slot_ids[v] = ga_pack_slot_id(sblk, soff);
    }

    /* Allocate the GA_SLOT pages now (filled after packing slab chunks) */
    for (int64 p = 0; p < nslot_pages; p++) {
        Buffer vbuf = ReadBuffer(index, P_NEW);
        LockBuffer(vbuf, BUFFER_LOCK_EXCLUSIVE);
        ga_init_page(BufferGetPage(vbuf), GA_PAGE_SLOT, 0, 0);
        MarkBufferDirty(vbuf);
        UnlockReleaseBuffer(vbuf);
    }

    /* Bulk build packs each sorted endpoint group into a prefix and
     * contiguous runs. A hub obtains full pages; tails share a slab. */
    /* Bounded best-fit packing of tail runs on private build pages.
     * A separate scratch slot keeps full runs of a hub consecutive. */
    const int tails = 8;
    Buffer slabs[tails + 1] = {};
    uint16 offsets[tails + 1] = {};
    auto finish = [&](int slot) {
        Buffer b = slabs[slot];
        if (BufferIsValid(b)) {
            ((PageHeader)BufferGetPage(b))->pd_lower = offsets[slot];
            ga_finish_build(b, need_wal);
            UnlockReleaseBuffer(b);
            slabs[slot] = InvalidBuffer;
        }
    };
    auto choose = [&](Size bytes) -> int {
        int best = -1;
        int fullest = 0;
        int empty = -1;
        for (int k = 0; k < tails; ++k) {
            if (!BufferIsValid(slabs[k])) {
                empty = k;
                continue;
            }
            if (offsets[k] > offsets[fullest])
                fullest = k;
            if (offsets[k] + bytes <= GA_DATA_END && (best < 0 || offsets[k] > offsets[best]))
                best = k;
        }
        if (best >= 0)
            return best;
        if (empty >= 0)
            return empty;
        finish(fullest);
        return fullest;
    };
    TupleDesc descriptor = RelationGetDescr(index);
    uint16 packedStride = 0;
    if (sizeof(Datum) == sizeof(int64) && descriptor->natts <= GA_DIRECT_WORDS) {
        packedStride = sizeof(GaBaseEdge) + (descriptor->natts - 2) * sizeof(Datum);
        for (int a = 0; a < descriptor->natts; a++) {
            Form_pg_attribute attr = TupleDescAttr(descriptor, a);
            if (!attr->attbyval || attr->attlen != sizeof(Datum)) {
                packedStride = 0;
                break;
            }
        }
    }
    Size countBytes = sizeof(int64) * (nverts + 1);
    int64 *starts = (int64 *)palloc_extended(countBytes, MCXT_ALLOC_HUGE);
    GaBuildNeighbor *grouped = (GaBuildNeighbor *)palloc_extended(
        sizeof(GaBuildNeighbor) * bs.count, MCXT_ALLOC_HUGE);
    for (int dir = 0; dir < 2; dir++) {
        memset(starts, 0, countBytes);
        for (int64 j = 0; j < bs.count; j++)
            starts[bs.edges[j].vertex[dir] + 1]++;
        for (int64 v = 1; v <= nverts; v++)
            starts[v] += starts[v - 1];
        for (int64 j = 0; j < bs.count; j++) {
            GaBuildEdge *edge = &bs.edges[j];
            GaBuildNeighbor *n = &grouped[starts[edge->vertex[dir]]++];
            n->it = edge->it;
            n->other = edge->vertex[1 - dir];
        }
        /* starts[v] is now the exclusive end of group v. */
        int64 i = 0;
        for (int64 vi = 0; vi < nverts; vi++) {
            int64 end = starts[vi];
            if (i == end)
                continue;
            CHECK_FOR_INTERRUPTS();
            const int64 key = all_v[vi];
            GaVertexSlot *s = slots + vi;
            /* Only sort groups that can span multiple runs. */
            if ((end - i) * (int64)(sizeof(GaEdge) + sizeof(IndexTupleData) + 2 * sizeof(int64)) >
                (int64)GA_RUN_BYTES || (end - i) * (int64)ga_bytes(grouped[i].it) > (int64)GA_RUN_BYTES)
                qsort(grouped + i, end - i, sizeof(GaBuildNeighbor), ga_cmp_neighbor);
            while (i < end && s->used[dir] + ga_bytes(grouped[i].it) <= GA_INLINE_BYTES) {
                IndexTuple it = grouped[i++].it;
                uint64 opp = slot_ids[grouped[i - 1].other];
                ga_put((char *)s->data[dir] + s->used[dir], it, opp, FrozenTransactionId, 0);
                s->used[dir] += ga_bytes(it);
            }
            bool pack = packedStride != 0;
            for (int64 j = i; pack && j < end; ++j)
                pack = !IndexTupleHasNulls(grouped[j].it);
            while (i < end) {
                int64 limit = i;
                Size bytes = 0;
                if (pack) {
                    limit = Min(end, i + (int64)(GA_RUN_BYTES / packedStride));
                    bytes = (limit - i) * packedStride;
                } else {
                    while (limit < end && bytes + ga_bytes(grouped[limit].it) <= GA_RUN_BYTES)
                        bytes += ga_bytes(grouped[limit++].it);
                }
                Size cap = limit == end ? Min((Size)GA_RUN_BYTES, bytes + 128) : GA_RUN_BYTES;
                int bin = cap == GA_RUN_BYTES ? tails : choose(sizeof(GaRun) + cap);
                Buffer& slab = slabs[bin];
                uint16& freeOff = offsets[bin];
                if (!BufferIsValid(slab)) {
                    slab = ReadBuffer(index, P_NEW);
                    LockBuffer(slab, BUFFER_LOCK_EXCLUSIVE);
                    ga_init_page(BufferGetPage(slab), GA_PAGE_SLAB, 0, ga_stripe_for_key(key));
                    freeOff = GA_DATA_START;
                }
                GaRun *r = (GaRun *)(BufferGetPage(slab) + freeOff);
                ga_init_run(r, key, dir, cap, s->head_blk[dir], s->head_off[dir]);
                while (i < limit) {
                    IndexTuple it = grouped[i++].it;
                    uint64 opp = slot_ids[grouped[i - 1].other];
                    if (pack)
                        ga_push_base(r, it, opp, packedStride);
                    else
                        ga_push(r, it, opp, FrozenTransactionId, 0);
                }
                s->head_blk[dir] = BufferGetBlockNumber(slab);
                s->head_off[dir] = freeOff;
                s->chunk_cnt[dir]++;
                ga_page_opaque(BufferGetPage(slab))->count++;
                freeOff += sizeof(*r) + cap;
                if (freeOff + sizeof(GaRun) + sizeof(GaBaseEdge) > GA_DATA_END)
                    finish(bin);
            }
        }
    }
    for (int bin = 0; bin <= tails; ++bin)
        finish(bin);
    pfree(grouped);
    pfree(starts);
    /* 4. Flush populated GA_SLOT pages to disk/WAL */
    for (int64 p = 0; p < nslot_pages; p++) {
        BlockNumber blk = first_slot_blk + (BlockNumber)p;
        Buffer vbuf = ReadBuffer(index, blk);
        LockBuffer(vbuf, BUFFER_LOCK_EXCLUSIVE);
        Page vpage = BufferGetPage(vbuf);
        int64 vstart = p * (int64)GA_SLOTS_PER_PAGE;
        int64 vcnt = Min((int64)GA_SLOTS_PER_PAGE, nverts - vstart);
        memcpy((char *)vpage + GA_DATA_START, &slots[vstart],
               sizeof(GaVertexSlot) * vcnt);
        ga_page_opaque(vpage)->count = (uint16)vcnt;
        ((PageHeader)vpage)->pd_lower = (uint16)(GA_DATA_START + vcnt * sizeof(GaVertexSlot));
        ga_finish_build(vbuf, need_wal);
        UnlockReleaseBuffer(vbuf);
    }

    /* 5. Build compact 2-level (or 1-level) Unified Vertex Directory at 85% fillfactor */
    const uint16 leaf_fill = (uint16)(GA_DIR_MAX_ENTRIES * 85 / 100); /* ~432 vertices/leaf */
    int64 nleaves = (nverts + leaf_fill - 1) / leaf_fill;
    BlockNumber *leaf_blks = (BlockNumber *)palloc(sizeof(BlockNumber) * nleaves);
    int64 *leaf_mins = (int64 *)palloc(sizeof(int64) * nleaves);

    /* Allocate leaves in order and chain right_blk */
    for (int64 l = 0; l < nleaves; l++) {
        Buffer lbuf = ReadBuffer(index, P_NEW);
        LockBuffer(lbuf, BUFFER_LOCK_EXCLUSIVE);
        leaf_blks[l] = BufferGetBlockNumber(lbuf);
        UnlockReleaseBuffer(lbuf);
    }

    for (int64 l = 0; l < nleaves; l++) {
        int64 vstart = l * leaf_fill;
        int64 vcnt = Min((int64)leaf_fill, nverts - vstart);
        leaf_mins[l] = all_v[vstart];

        Buffer lbuf = ReadBuffer(index, leaf_blks[l]);
        LockBuffer(lbuf, BUFFER_LOCK_EXCLUSIVE);
        Page lpage = BufferGetPage(lbuf);
        uint16 flags = (l + 1 == nleaves) ? GA_FLAG_RIGHTMOST : 0;
        if (nleaves == 1) flags |= GA_FLAG_ROOT;
        ga_init_page(lpage, GA_PAGE_DIR_LEAF, flags, 0);
        GraphAdjOpaque lop = ga_page_opaque(lpage);
        lop->count = (uint16)vcnt;
        lop->right_blk = (l + 1 < nleaves) ? leaf_blks[l + 1] : InvalidBlockNumber;
        GraphAdjDirEntry *ents = ga_dir_entries(lpage);
        for (int64 k = 0; k < vcnt; k++) {
            ents[k].key = all_v[vstart + k];
            ents[k].val = slot_ids[vstart + k];
        }
        ((PageHeader)lpage)->pd_lower = (uint16)(GA_DATA_START + vcnt * sizeof(GraphAdjDirEntry));
        ga_finish_build(lbuf, need_wal);
        UnlockReleaseBuffer(lbuf);
    }

    BlockNumber root_blk = leaf_blks[0];
    uint16 dir_height = 1;

    if (nleaves > 1) {
        /* Build root DIR_INT (supports up to 509 * 432 = 220k vertices in 1 root; if more, add 3rd level) */
        if (nleaves <= (int64)GA_DIR_MAX_ENTRIES) {
            Buffer rbuf = ReadBuffer(index, P_NEW);
            LockBuffer(rbuf, BUFFER_LOCK_EXCLUSIVE);
            root_blk = BufferGetBlockNumber(rbuf);
            Page rpage = BufferGetPage(rbuf);
            ga_init_page(rpage, GA_PAGE_DIR_INT, GA_FLAG_ROOT | GA_FLAG_RIGHTMOST, 0);
            GraphAdjOpaque rop = ga_page_opaque(rpage);
            rop->count = (uint16)nleaves;
            GraphAdjDirEntry *rents = ga_dir_entries(rpage);
            for (int64 l = 0; l < nleaves; l++) {
                rents[l].key = (l == 0) ? PG_INT64_MIN : leaf_mins[l];
                rents[l].val = leaf_blks[l];
            }
            ((PageHeader)rpage)->pd_lower = (uint16)(GA_DATA_START + nleaves * sizeof(GraphAdjDirEntry));
            ga_finish_build(rbuf, need_wal);
            UnlockReleaseBuffer(rbuf);
            dir_height = 2;
        } else {
            /* Height 3 fallback for huge >220k vertex graphs */
            const uint16 int_fill = (uint16)(GA_DIR_MAX_ENTRIES * 85 / 100);
            int64 nl1 = (nleaves + int_fill - 1) / int_fill;
            if (nl1 > (int64)GA_DIR_MAX_ENTRIES)
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("graph_adj directory capacity exceeded")));
            BlockNumber *l1_blks = (BlockNumber *)palloc(sizeof(BlockNumber) * nl1);
            int64 *l1_mins = (int64 *)palloc(sizeof(int64) * nl1);
            for (int64 i1 = 0; i1 < nl1; i1++) {
                int64 s0 = i1 * int_fill;
                int64 c0 = Min((int64)int_fill, nleaves - s0);
                l1_mins[i1] = leaf_mins[s0];
                Buffer ibuf = ReadBuffer(index, P_NEW);
                LockBuffer(ibuf, BUFFER_LOCK_EXCLUSIVE);
                l1_blks[i1] = BufferGetBlockNumber(ibuf);
                Page ipage = BufferGetPage(ibuf);
                ga_init_page(ipage, GA_PAGE_DIR_INT, (i1 + 1 == nl1) ? GA_FLAG_RIGHTMOST : 0, 0);
                GraphAdjOpaque iop = ga_page_opaque(ipage);
                iop->count = (uint16)c0;
                GraphAdjDirEntry *ients = ga_dir_entries(ipage);
                for (int64 k = 0; k < c0; k++) {
                    ients[k].key = (k == 0) ? PG_INT64_MIN : leaf_mins[s0 + k];
                    ients[k].val = leaf_blks[s0 + k];
                }
                ((PageHeader)ipage)->pd_lower = (uint16)(GA_DATA_START + c0 * sizeof(GraphAdjDirEntry));
                ga_finish_build(ibuf, need_wal);
                UnlockReleaseBuffer(ibuf);
            }
            Buffer rbuf = ReadBuffer(index, P_NEW);
            LockBuffer(rbuf, BUFFER_LOCK_EXCLUSIVE);
            root_blk = BufferGetBlockNumber(rbuf);
            Page rpage = BufferGetPage(rbuf);
            ga_init_page(rpage, GA_PAGE_DIR_INT, GA_FLAG_ROOT | GA_FLAG_RIGHTMOST, 0);
            GraphAdjOpaque rop = ga_page_opaque(rpage);
            rop->count = (uint16)nl1;
            GraphAdjDirEntry *rents = ga_dir_entries(rpage);
            for (int64 i1 = 0; i1 < nl1; i1++) {
                rents[i1].key = (i1 == 0) ? PG_INT64_MIN : l1_mins[i1];
                rents[i1].val = l1_blks[i1];
            }
            ((PageHeader)rpage)->pd_lower = (uint16)(GA_DATA_START + nl1 * sizeof(GraphAdjDirEntry));
            ga_finish_build(rbuf, need_wal);
            UnlockReleaseBuffer(rbuf);
            pfree(l1_blks);
            pfree(l1_mins);
            dir_height = 3;
        }
    }

    /* 6. Finalize Block 0 (META) */
    mbuf = ReadBuffer(index, GA_META_BLK);
    LockBuffer(mbuf, BUFFER_LOCK_EXCLUSIVE);
    Page mpage = BufferGetPage(mbuf);
    GraphAdjMetaData *meta = ga_meta_ptr(mpage);
    meta->version = GA_VERSION;
    meta->num_stripes = GA_NUM_STRIPES;
    meta->build_generation = (uint64)GetCurrentTimestamp();
    meta->dir_root = root_blk;
    meta->dir_height = dir_height;
    meta->total_vertices = (uint64)nverts;
    meta->total_edges = (uint64)bs.count;
    ((PageHeader)mpage)->pd_lower = (uint16)(GA_DATA_START + sizeof(GraphAdjMetaData));
    ga_finish_build(mbuf, need_wal);
    UnlockReleaseBuffer(mbuf);

    pfree(leaf_mins);
    pfree(leaf_blks);
    pfree(slot_ids);
    pfree(slots);
    pfree(all_v);
    MemoryContextDelete(bs.context);

    ga_rcache_invalidate(index);

    IndexBuildResult *res = (IndexBuildResult *)palloc0(sizeof(IndexBuildResult));
    res->heap_tuples = reltuples;
    res->index_tuples = (double)bs.count;
    return res;
}
PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjhandler);
Datum graphadjhandler(PG_FUNCTION_ARGS)
{
    IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

    amroutine->amstrategies = 1;
    amroutine->amsupport = 0;
    amroutine->amcanorder = false;
    amroutine->amcanorderbyop = false;
    amroutine->amcanbackward = false;
    amroutine->amcanunique = false;
    amroutine->amcanmulticol = true;
    amroutine->amoptionalkey = false;
    amroutine->amsearcharray = false;
    amroutine->amsearchnulls = false;
    amroutine->amstorage = false;
    amroutine->amclusterable = false;
    amroutine->ampredlocks = false;
    amroutine->amcanparallel = false;
    amroutine->amcaninclude = true;
    amroutine->amkeytype = InvalidOid;

    errno_t rc;
    rc = strcpy_s(amroutine->ambuildfuncname, NAMEDATALEN, "graphadjbuild"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->ambuildemptyfuncname, NAMEDATALEN, "graphadjbuildempty"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->aminsertfuncname, NAMEDATALEN, "graphadjinsert"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->ambulkdeletefuncname, NAMEDATALEN, "graphadjbulkdelete"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amvacuumcleanupfuncname, NAMEDATALEN, "graphadjvacuumcleanup"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amcostestimatefuncname, NAMEDATALEN, "graphadjcostestimate"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amoptionsfuncname, NAMEDATALEN, "graphadjoptions"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amvalidatefuncname, NAMEDATALEN, "graphadjvalidate"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->ambeginscanfuncname, NAMEDATALEN, "graphadjbeginscan"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amrescanfuncname, NAMEDATALEN, "graphadjrescan"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amgettuplefuncname, NAMEDATALEN, "graphadjgettuple"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amendscanfuncname, NAMEDATALEN, "graphadjendscan"); securec_check(rc, "\0", "\0");
    rc = strcpy_s(amroutine->amdeletefuncname, NAMEDATALEN, "graphadjdelete"); securec_check(rc, "\0", "\0");

    PG_RETURN_POINTER(amroutine);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjbuild);
Datum graphadjbuild(PG_FUNCTION_ARGS)
{
    Relation heap = (Relation)PG_GETARG_POINTER(0);
    Relation index = (Relation)PG_GETARG_POINTER(1);
    IndexInfo *indexInfo = (IndexInfo *)PG_GETARG_POINTER(2);
    PG_RETURN_POINTER(graphadjbuild_internal(heap, index, indexInfo));
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjbuildempty);
Datum graphadjbuildempty(PG_FUNCTION_ARGS)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("graph_adj requires a logged Ustore table")));
    PG_RETURN_VOID();
}

bool GraphAdjInsert(Relation rel, Datum *values, const bool *isnull, ItemPointer tid)
{
    GaTupleBuffer local;
    IndexTuple it = ga_direct_tuple(RelationGetDescr(rel), values, isnull, tid, local.raw);
    if (it == NULL)
        it = ga_form(rel, values, isnull, tid);
    int64 src = DatumGetInt64(values[0]);
    int64 dst = DatumGetInt64(values[1]);
    TransactionId xid = GetCurrentTransactionId();
    CommandId cid = GetCurrentCommandId(true);
    BlockNumber sblk, dblk;
    uint16 soff, doff;
    ga_dir_find_or_create_slot(rel, src, &sblk, &soff);
    ga_dir_find_or_create_slot(rel, dst, &dblk, &doff);
    uint64 srcSlot = ga_pack_slot_id(sblk, soff);
    uint64 dstSlot = ga_pack_slot_id(dblk, doff);
    if (!ga_try_pair(rel, it, src, dst, srcSlot, dstSlot, xid, cid)) {
        ga_append(rel, src, sblk, soff, GA_DIR_OUT, it, dstSlot, xid, cid);
        ga_append(rel, dst, dblk, doff, GA_DIR_IN, it, srcSlot, xid, cid);
    }
    if ((char *)it != local.raw)
        pfree(it);
    return true;
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjinsert);
Datum graphadjinsert(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(GraphAdjInsert((Relation)PG_GETARG_POINTER(0), (Datum *)PG_GETARG_POINTER(1),
        (const bool *)PG_GETARG_POINTER(2), (ItemPointer)PG_GETARG_POINTER(3)));
}

bool GraphAdjDelete(Relation rel, Datum *values, ItemPointer tid, bool rollback)
{
    int64 src = DatumGetInt64(values[0]);
    int64 dst = DatumGetInt64(values[1]);
    TransactionId xid = GetCurrentTransactionId();
    CommandId cid = GetCurrentCommandId(true);
    bool out = ga_remove(rel, src, GA_DIR_OUT, dst, tid, xid, cid, rollback);
    bool in = ga_remove(rel, dst, GA_DIR_IN, src, tid, xid, cid, rollback);
    if (!rollback && (!out || !in))
        ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("graph_adj could not locate live edge")));
    return out && in;
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjdelete);
Datum graphadjdelete(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(GraphAdjDelete((Relation)PG_GETARG_POINTER(0), (Datum *)PG_GETARG_POINTER(1),
        (ItemPointer)PG_GETARG_POINTER(3), PG_GETARG_BOOL(4)));
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjbeginscan);
Datum graphadjbeginscan(PG_FUNCTION_ARGS)
{
    Relation rel = (Relation)PG_GETARG_POINTER(0);
    IndexScanDesc scan = RelationGetIndexScan(rel, PG_GETARG_INT32(1), PG_GETARG_INT32(2));
    scan->opaque = palloc(sizeof(GaCursor));
    memset(scan->opaque, 0, offsetof(GaCursor, data));
    ((GaCursor *)scan->opaque)->next = InvalidBlockNumber;
    scan->xs_itupdesc = RelationGetDescr(rel);
    scan->isUpsert = false;
    PG_RETURN_POINTER(scan);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjrescan);
Datum graphadjrescan(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    ScanKey keys = (ScanKey)PG_GETARG_POINTER(1);
    int n = PG_GETARG_INT32(2);
    GaCursor *c = (GaCursor *)scan->opaque;
    c->next = InvalidBlockNumber;
    c->used = c->pos = 0;
    c->pending = false;
    scan->xs_itup = NULL;
    bool has[2] = {false, false};
    int64 key[2] = {0, 0};
    if (keys && n > 0)
        memmove(scan->keyData, keys, n * sizeof(ScanKeyData));
    for (int i = 0; i < scan->numberOfKeys; ++i) {
        ScanKey k = scan->keyData + i;
        int j = k->sk_attno - 1;
        if (k->sk_flags & SK_ISNULL)
            PG_RETURN_VOID();
        if (j < 0 || j > 1 || k->sk_strategy != 1)
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported graph_adj scan key")));
        int64 v = k->sk_subtype == INT4OID ? DatumGetInt32(k->sk_argument) :
            (k->sk_subtype == INT2OID ? DatumGetInt16(k->sk_argument) : DatumGetInt64(k->sk_argument));
        if (has[j] && key[j] != v)
            PG_RETURN_VOID();
        key[j] = v;
        has[j] = true;
    }
    if (!has[0] && !has[1])
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("graph_adj scan requires an endpoint")));
    /* As with a B-tree scan, touch data pages only on the first gettuple.
     * This also accounts for the slot read in EXPLAIN BUFFERS. */
    c->pending = true;
    c->dir = has[0] ? GA_DIR_OUT : GA_DIR_IN;
    c->key = key[c->dir];
    c->filter = has[0] && has[1];
    c->target = key[1 - c->dir];
    PG_RETURN_VOID();
}

static void ga_first(GaCursor *c, Relation index)
{
    bool filter = c->filter;
    int64 target = c->target;
    ga_start(c, index, c->key, c->dir, 0);
    /* A bound pair can use either copy of the same index tuple. */
    if (filter && c->next != InvalidBlockNumber && c->remaining >= 3) {
        GaCursor reverse;
        ga_start(&reverse, index, target, GA_DIR_IN, 0);
        if (reverse.next == InvalidBlockNumber || reverse.remaining < c->remaining) {
            target = c->key;
            memcpy(c, &reverse, offsetof(GaCursor, data) + reverse.used);
        }
    }
    c->filter = filter;
    c->target = target;
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjgettuple);
Datum graphadjgettuple(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    int64 key;
    uint64 slot;
    GaCursor *c = (GaCursor *)scan->opaque;
    if (c->pending)
        ga_first(c, scan->indexRelation);
    IndexTuple it = ga_next(c, scan->indexRelation, scan->xs_snapshot, &key, &slot);
    if (!it)
        PG_RETURN_BOOL(false);
    scan->xs_ctup.t_self = it->t_tid;
    scan->xs_recheck = false;
    scan->xs_recheck_itup = false;
    scan->xs_itup = scan->xs_want_itup ? it : NULL;
    PG_RETURN_BOOL(true);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjendscan);
Datum graphadjendscan(PG_FUNCTION_ARGS)
{
    IndexScanDesc scan = (IndexScanDesc)PG_GETARG_POINTER(0);
    pfree(scan->opaque);
    scan->opaque = NULL;
    scan->xs_itup = NULL;
    PG_RETURN_VOID();
}

/* Vacuum operates on a private page image. Readers own a copy of the
 * current stream and resume at a stable (block, run offset), never a
 * byte offset in a page another backend can compact. Keep run boundaries,
 * so the vertex directory and every incoming reference remain valid. */
static bool ga_prune_stream(char *data, uint16 *used, TransactionId horizon,
                            int dir, IndexBulkDeleteResult *stats)
{
    Size dst = 0;
    bool changed = false;
    for (Size src = 0; src < *used;) {
        GaEdge *e = (GaEdge *)(data + src);
        Size len = ga_record_size(e, *used - src);
        bool dead = e->xmax == FrozenTransactionId;
        if (!dead && TransactionIdIsNormal(e->xmin) && TransactionIdPrecedes(e->xmin, horizon)) {
            if (TransactionIdDidCommit(e->xmin)) {
                e->xmin = FrozenTransactionId;
                changed = true;
            } else if (TransactionIdDidAbort(e->xmin)) {
                dead = true;
            }
        }
        if (!dead && TransactionIdIsNormal(e->xmax) && TransactionIdPrecedes(e->xmax, horizon)) {
            if (TransactionIdDidCommit(e->xmax)) {
                dead = true;
            } else if (TransactionIdDidAbort(e->xmax)) {
                e->xmax = InvalidTransactionId;
                changed = true;
            }
        }
        if (dead) {
            if (dir == GA_DIR_OUT)
                stats->tuples_removed++;
            changed = true;
        } else {
            if (dst != src)
                memmove(data + dst, data + src, len);
            dst += len;
            if (dir == GA_DIR_OUT)
                stats->num_index_tuples++;
        }
        src += len;
    }
    if (dst < *used) {
        memset(data + dst, 0, *used - dst);
        *used = (uint16)dst;
    }
    return changed;
}

static bool ga_prune_run(GaRun *r, TransactionId horizon, IndexBulkDeleteResult *stats)
{
    char *data = (char *)(r + 1);
    if (!r->packed)
        return ga_prune_stream(data, &r->used, horizon, r->dir, stats);
    bool dirty = false;
    uint16 dst = 0;
    for (uint16 pos = 0; pos < r->prefix; pos += r->stride) {
        GaBaseEdge *e = (GaBaseEdge *)(data + pos);
        bool dead = e->xmax == FrozenTransactionId;
        if (TransactionIdIsNormal(e->xmax) && TransactionIdPrecedes(e->xmax, horizon)) {
            if (TransactionIdDidCommit(e->xmax))
                dead = true;
            else if (TransactionIdDidAbort(e->xmax)) {
                e->xmax = InvalidTransactionId;
                dirty = true;
            }
        }
        if (dead) {
            if (r->dir == GA_DIR_OUT)
                stats->tuples_removed++;
            dirty = true;
            continue;
        }
        if (dst != pos)
            memmove(data + dst, data + pos, r->stride);
        dst += r->stride;
        if (r->dir == GA_DIR_OUT)
            stats->num_index_tuples++;
    }
    uint16 tail = r->used - r->prefix;
    dirty |= ga_prune_stream(data + r->prefix, &tail, horizon, r->dir, stats);
    if (dst < r->prefix && tail)
        memmove(data + dst, data + r->prefix, tail);
    if (dst + tail < r->used)
        memset(data + dst + tail, 0, r->used - dst - tail);
    r->prefix = dst;
    r->used = dst + tail;
    return dirty;
}

static void ga_vacuum(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{
    Relation rel = info->index;
    TransactionId horizon;
    GetOldestXminForUndo(&horizon);
    stats->num_pages = RelationGetNumberOfBlocks(rel);
    stats->estimated_count = true;
    if (!TransactionIdIsNormal(horizon)) {
        stats->num_index_tuples = info->num_heap_tuples;
        return;
    }
    (void)ga_generation(rel);
    Page work = (Page)palloc(BLCKSZ);
    for (BlockNumber blk = GA_INIT_DIR_BLK; blk < stats->num_pages; ++blk) {
        CHECK_FOR_INTERRUPTS();
        Buffer b = ReadBuffer(rel, blk);
        LockBuffer(b, BUFFER_LOCK_EXCLUSIVE);
        Page page = BufferGetPage(b);
        if (PageIsNew(page) || ga_page_opaque(page)->magic != GA_MAGIC) {
            UnlockReleaseBuffer(b);
            continue;
        }
        GraphAdjOpaque op = ga_page_opaque(page);
        bool dirty = false;
        if (op->page_type == GA_PAGE_SLOT) {
            memcpy(work, page, BLCKSZ);
            if (op->count > GA_SLOTS_PER_PAGE)
                ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj slot count")));
            for (uint16 n = 0; n < op->count; n++) {
                uint16 off = GA_DATA_START + n * sizeof(GaVertexSlot);
                GaVertexSlot *slot = ga_slot(work, off, ga_slot_at(work, off)->key);
                for (int d = 0; d < 2; d++)
                    dirty |= ga_prune_stream((char *)slot->data[d], &slot->used[d], horizon, d, stats);
            }
        } else if (op->page_type == GA_PAGE_SLAB) {
            memcpy(work, page, BLCKSZ);
            Size off = GA_DATA_START;
            for (uint16 n = 0; n < op->count; n++) {
                if (off + sizeof(GaRun) > GA_DATA_END)
                    ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED), errmsg("invalid graph_adj run count")));
                GaRun *r = (GaRun *)(work + off);
                r = ga_run(work, off, r->owner, r->dir);
                dirty |= ga_prune_run(r, horizon, stats);
                off += sizeof(GaRun) + r->cap;
            }
        }
        if (dirty) {
            START_CRIT_SECTION();
            memcpy(page + GA_DATA_START, work + GA_DATA_START, GA_USABLE);
            MarkBufferDirty(b);
            ga_log_full_image(rel, b);
            END_CRIT_SECTION();
        }
        UnlockReleaseBuffer(b);
    }
    pfree(work);
}

/* Ustore marks index deletions transactionally. A heap TID can already
 * identify a newer row, so the heap's dead-TID callback is insufficient. */
PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjbulkdelete);
Datum graphadjbulkdelete(PG_FUNCTION_ARGS)
{
    IndexVacuumInfo *info = (IndexVacuumInfo *)PG_GETARG_POINTER(0);
    IndexBulkDeleteResult *stats = (IndexBulkDeleteResult *)PG_GETARG_POINTER(1);
    if (stats == NULL && !info->analyze_only) {
        stats = (IndexBulkDeleteResult *)palloc0(sizeof(IndexBulkDeleteResult));
        ga_vacuum(info, stats);
    }
    PG_RETURN_POINTER(stats);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjvacuumcleanup);
Datum graphadjvacuumcleanup(PG_FUNCTION_ARGS)
{
    return graphadjbulkdelete(fcinfo);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjcostestimate);
Datum graphadjcostestimate(PG_FUNCTION_ARGS)
{
    PlannerInfo *root = (PlannerInfo *)PG_GETARG_POINTER(0);
    IndexPath *path = (IndexPath *)PG_GETARG_POINTER(1);
    double loop_count = PG_GETARG_FLOAT8(2);
    Cost *startup_cost = (Cost *)PG_GETARG_POINTER(3);
    Cost *total_cost = (Cost *)PG_GETARG_POINTER(4);
    Selectivity *selectivity = (Selectivity *)PG_GETARG_POINTER(5);
    double *correlation = (double *)PG_GETARG_POINTER(6);

    Cost est_start = 0, est_total = 0;
    Selectivity est_sel = 0;
    double est_corr = 0;
    genericcostestimate(root, path, loop_count, 0,
                        &est_start, &est_total, &est_sel, &est_corr);
    *startup_cost = est_start;
    *total_cost = est_total;
    *selectivity = est_sel;
    *correlation = est_corr;
    PG_RETURN_VOID();
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjoptions);
Datum graphadjoptions(PG_FUNCTION_ARGS)
{
    return btoptions(fcinfo);
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(graphadjvalidate);
Datum graphadjvalidate(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(true);
}
