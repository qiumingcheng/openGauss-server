/*
 * Copyright (c) 2024 Huawei Technologies Co.,Ltd.
 *
 * openGauss is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/MulanPSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * -------------------------------------------------------------------------
 *
 * hnswutils.cpp
 *
 * IDENTIFICATION
 *        src/gausskernel/storage/access/datavec/hnswutils.cpp
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include <cmath>

#include "access/tableam.h"
#include "access/xlog.h"
#include "access/generic_xlog.h"
#include "catalog/pg_type.h"
#include "catalog/index.h"
#include "fmgr.h"
#include "access/datavec/hnsw.h"
#include "lib/pairingheap.h"
#include "access/datavec/halfvec.h"
#include "access/datavec/sparsevec.h"
#include "access/datavec/utils.h"
#include "storage/buf/bufmgr.h"
#include "storage/buf/buf_internals.h"
#include "pg_trace.h"
#include "pgstat.h"
#include "catalog/pg_partition.h"
#include "catalog/pg_partition_fn.h"
#include "utils/datum.h"
#include "utils/partcache.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"
#include "utils/resowner.h"

#include "utils/hashutils.h"
#include "access/datavec/hnswlsg.h"

static inline uint64 murmurhash64(uint64 data)
{
    uint64 h = data;

    h ^= h >> 33;
    h *= 0xff51afd7ed558ccd;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53;
    h ^= h >> 33;

    return h;
}

/* TID hash table */
static uint32 hash_tid(ItemPointerData tid)
{
    union {
        uint64 i;
        ItemPointerData tid;
    } x;

    /* Initialize unused bytes */
    x.i = 0;
    x.tid = tid;

    return murmurhash64(x.i);
}

#define VALGRIND_MAKE_MEM_DEFINED(addr, size) \
    do {                                      \
    } while (0)

#define SH_PREFIX tidhash
#define SH_ELEMENT_TYPE TidHashEntry
#define SH_KEY_TYPE ItemPointerData
#define SH_KEY tid
#define SH_HASH_KEY(tb, key) hash_tid(key)
#define SH_EQUAL(tb, a, b) ItemPointerEquals(&(a), &(b))
#define SH_SCOPE extern
#define SH_DEFINE
#include "lib/simplehash.h"

/* Pointer hash table */
static uint32 hash_pointer(uintptr_t ptr)
{
#if SIZEOF_VOID_P == 8
    return murmurhash64((uint64)ptr);
#else
    return murmurhash32((uint32)ptr);
#endif
}

#define SH_PREFIX pointerhash
#define SH_ELEMENT_TYPE PointerHashEntry
#define SH_KEY_TYPE uintptr_t
#define SH_KEY ptr
#define SH_HASH_KEY(tb, key) hash_pointer(key)
#define SH_EQUAL(tb, a, b) ((a) == (b))
#define SH_SCOPE extern
#define SH_DEFINE
#include "lib/simplehash.h"

/* Offset hash table */
static uint32 hash_offset(Size offset)
{
#if SIZEOF_SIZE_T == 8
    return murmurhash64((uint64)offset);
#else
    return murmurhash32((uint32)offset);
#endif
}

#define SH_PREFIX offsethash
#define SH_ELEMENT_TYPE OffsetHashEntry
#define SH_KEY_TYPE Size
#define SH_KEY offset
#define SH_HASH_KEY(tb, key) hash_offset(key)
#define SH_EQUAL(tb, a, b) ((a) == (b))
#define SH_SCOPE extern
#define SH_DEFINE
#include "lib/simplehash.h"

/*
 * Get the max number of connections in an upper layer for each element in the index
 */
int HnswGetM(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts)
        return opts->m;

    return HNSW_DEFAULT_M;
}

/*
 * Get the size of the dynamic candidate list in the index
 */
int HnswGetEfConstruction(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts)
        return opts->efConstruction;

    return HNSW_DEFAULT_EF_CONSTRUCTION;
}

/*
 * Get whether to enable PQ
 */
bool HnswGetEnablePQ(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->enablePQ;
    }

    return GENERIC_DEFAULT_ENABLE_PQ;
}

bool HnswGetEnableLsg(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->enableLsg;
    }

    return GENERIC_DEFAULT_USE_LSG;
}

int HnswGetLsgDegree(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->lsgDegree;
    }

    return GENERIC_DEFAULT_LSG_DEGREE;
}

double HnswGetLsgAlpha(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->lsgAlpha;
    }

    return GENERIC_DEFAULT_LSG_ALPHA;
}

bool HnswGetEnableMMap(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->useMmap;
    }

    return GENERIC_DEFAULT_USE_MMAP;
}

/*
 * Get the number of subquantizer
 */
int HnswGetPqM(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->pqM;
    }

    return GENERIC_DEFAULT_PQ_M;
}

/*
 * Get the number of centroids for each subquantizer
 */
int HnswGetPqKsub(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->pqKsub;
    }

    return GENERIC_DEFAULT_PQ_KSUB;
}

/*
 * Get whether to enable RabitQ
 */
bool HnswGetEnableRabitQ(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->enableRabitQ;
    }

    return GENERIC_DEFAULT_ENABLE_RABITQ;
}

/*
 * Get whether to enable FHT Matrix
 */
bool HnswGetUseFHT(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        return opts->rabitqFHT;
    }

    return GENERIC_DEFAULT_USE_FHT;
}

/*
 * Get refine type
 */
RefineType HnswGetRefineType(Relation index)
{
    HnswOptions *opts = (HnswOptions *)index->rd_options;

    if (opts) {
        char *rrt = (char *)HnswOptionsGetStringData(opts, rabitqRT, RABITQ_REFINE_TYPE_SQ8);
        if (pg_strcasecmp(rrt, RABITQ_REFINE_TYPE_SQ8) == 0) {
            return SQ8;
        } else if (pg_strcasecmp(rrt, RABITQ_REFINE_TYPE_FP32) == 0) {
            return FP32;
        }else if (pg_strcasecmp(rrt, RABITQ_REFINE_TYPE_NONE) == 0) {
            return NotRefine;
        }
    }

    return GENERIC_DEFAULT_REFINE_TYPE;
}

/*
 * Get proc
 */
FmgrInfo *HnswOptionalProcInfo(Relation index, uint16 procnum)
{
    if (!OidIsValid(index_getprocid(index, 1, procnum)))
        return NULL;

    return index_getprocinfo(index, 1, procnum);
}

/*
 * Normalize value
 */
Datum HnswNormValue(const HnswTypeInfo *typeInfo, Oid collation, Datum value)
{
    return DirectFunctionCall1Coll(typeInfo->normalize, collation, value);
}

/*
 * Check if non-zero norm
 */
bool HnswCheckNorm(FmgrInfo *procinfo, Oid collation, Datum value)
{
    return DatumGetFloat8(FunctionCall1Coll(procinfo, collation, value)) > 0;
}

/*
 * New buffer
 */
Buffer HnswNewBuffer(Relation index, ForkNumber forkNum)
{
    Buffer buf = ReadBufferExtended(index, forkNum, P_NEW, RBM_NORMAL, NULL);

    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    return buf;
}

/*
 * Init page
 */
void HnswInitPage(Buffer buf, Page page)
{
    PageInit(page, BufferGetPageSize(buf), sizeof(HnswPageOpaqueData));
    HnswPageGetOpaque(page)->nextblkno = InvalidBlockNumber;
    HnswPageGetOpaque(page)->pageType = HNSW_DEFAULT_PAGE_TYPE;
    HnswPageGetOpaque(page)->page_id = HNSW_PAGE_ID;
}

/*
 * Allocate a neighbor array
 */
static HnswNeighborArray *HnswInitNeighborArray(int lm, HnswAllocator *allocator)
{
    HnswNeighborArray *a = (HnswNeighborArray *)HnswAlloc(allocator, HNSW_NEIGHBOR_ARRAY_SIZE(lm));

    a->length = 0;
    a->closerSet = false;
    return a;
}

/*
 * Allocate neighbors
 */
void HnswInitNeighbors(char *base, HnswElement element, int m, HnswAllocator *allocator)
{
    int level = element->level;
    HnswNeighborArrayPtr *neighborList =
        (HnswNeighborArrayPtr *)HnswAlloc(allocator, sizeof(HnswNeighborArrayPtr) * (level + 1));

    HnswPtrStore(base, element->neighbors, neighborList);

    for (int lc = 0; lc <= level; lc++)
        HnswPtrStore(base, neighborList[lc], HnswInitNeighborArray(HnswGetLayerM(m, lc), allocator));
}

/*
 * Allocate memory from the allocator
 */
void *HnswAlloc(HnswAllocator *allocator, Size size)
{
    if (allocator)
        return (*(allocator)->alloc)(size, (allocator)->state);

    return palloc(size);
}

/*
 * Allocate an element
 */
HnswElement HnswInitElement(char *base, ItemPointer heaptid, int m, double ml, int maxLevel, HnswAllocator *allocator)
{
    HnswElement element = (HnswElement)HnswAlloc(allocator, sizeof(HnswElementData));

    int level = static_cast<int>(-log(RandomDouble()) * ml);
    /* Cap level */
    if (level > maxLevel) {
        level = maxLevel;
    }

    element->heaptidsLength = 0;
    HnswAddHeapTid(element, heaptid);

    element->level = level;
    element->deleted = 0;
    /* Start at one to make it easier to find issues */
    element->version = 1;
    element->hash = 0;

    HnswInitNeighbors(base, element, m, allocator);

    HnswPtrStore(base, element->value, (Pointer)NULL);
    HnswPtrStore(base, element->rbqcodes, (Pointer)NULL);
    element->fromMmap = false;

    return element;
}

/*
 * Add a heap TID to an element
 */
void HnswAddHeapTid(HnswElement element, ItemPointer heaptid)
{
    element->heaptids[element->heaptidsLength++] = *heaptid;
}

/*
 * Private to disk searches. Keep the element first so pfree(element) still
 * releases the allocation. The candidate is freed independently by the scan.
 */
struct HnswDiskSearchItem {
    HnswElementData element;
    HnswPairingHeapNode node;
};

static inline HnswElement HnswNewDiskElement(BlockNumber blkno, OffsetNumber offno, bool attachNode)
{
    HnswElement element = (HnswElement)palloc(attachNode ? sizeof(HnswDiskSearchItem) : sizeof(HnswElementData));
    char *base = NULL;

    element->blkno = blkno;
    element->offno = offno;
    element->neighborPage = InvalidBlockNumber;
    element->neighborOffno = InvalidOffsetNumber;
    element->heaptidsLength = 0;
    element->version = 0;
    element->hash = 0;
    HnswPtrStore(base, element->neighbors, (HnswNeighborArrayPtr *)NULL);
    HnswPtrStore(base, element->value, (Pointer)NULL);
    element->fromMmap = false;
    return element;
}

HnswElement HnswInitElementFromBlock(BlockNumber blkno, OffsetNumber offno)
{
    return HnswNewDiskElement(blkno, offno, false);
}

/*
 * True only for the parent local partitioned index catalog entry in pg_class,
 * which has no on-disk HNSW metapage.  Index partition dummy Relations from
 * partitionGetRelation() map rd_node to part->pd_node and must read metapage.
 */
static bool HnswIndexRelationSkipsPhysicalMetapage(Relation index)
{
    return RelationIsIndex(index) &&
           RelationIsPartitioned(index) &&
           !RelationIsGlobalIndex(index);
}

/*
 * Get the metapage info
 */
void HnswGetMetaPageInfo(Relation index, int *m, HnswElement *entryPoint)
{
    Buffer buf;
    Page page;
    HnswMetaPage metap;

    if (HnswIndexRelationSkipsPhysicalMetapage(index)) {
        if (m != NULL) {
            *m = HNSW_DEFAULT_M;
        }
        if (entryPoint != NULL) {
            *entryPoint = NULL;
        }
        return;
    }

    buf = ReadBuffer(index, HNSW_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);
    metap = HnswPageGetMeta(page);
    if (unlikely(metap->magicNumber != HNSW_MAGIC_NUMBER)) {
        elog(ERROR, "hnsw index is not valid");
    }

    if (m != NULL)
        *m = metap->m;

    if (entryPoint != NULL) {
        if (BlockNumberIsValid(metap->entryBlkno)) {
            *entryPoint = HnswInitElementFromBlock(metap->entryBlkno, metap->entryOffno);
            (*entryPoint)->level = metap->entryLevel;
        } else {
            *entryPoint = NULL;
        }
    }

    UnlockReleaseBuffer(buf);
}

/*
 * Get the entry point
 */
HnswElement HnswGetEntryPoint(Relation index)
{
    HnswElement entryPoint;

    HnswGetMetaPageInfo(index, NULL, &entryPoint);

    return entryPoint;
}

/*
 * Update the metapage info
 */
static void HnswUpdateMetaPageInfo(Page page, int updateEntry, HnswElement entryPoint, BlockNumber insertPage)
{
    HnswMetaPage metap = HnswPageGetMeta(page);

    if (updateEntry) {
        if (entryPoint == NULL) {
            metap->entryBlkno = InvalidBlockNumber;
            metap->entryOffno = InvalidOffsetNumber;
            metap->entryLevel = -1;
        } else if (entryPoint->level > metap->entryLevel || updateEntry == HNSW_UPDATE_ENTRY_ALWAYS) {
            metap->entryBlkno = entryPoint->blkno;
            metap->entryOffno = entryPoint->offno;
            metap->entryLevel = entryPoint->level;
        }
    }

    if (BlockNumberIsValid(insertPage))
        metap->insertPage = insertPage;
}

/*
 * Update the metapage info about RabitQ
 */
static void HnswUpdateMetaPageInfoRbq(Page page, bool updateDelay)
{
    HnswMetaPage metap = HnswPageGetMeta(page);
    metap->rbqInsertRows += 1;
    if (updateDelay) {
        metap->rbqDelayState = RBQ_BUILD_AFTER_DELAY;
    }
}

/*
 * Update the append metapage info
 */
static void HnswUpdateAppendMetaPageInfo(Page page, int updateEntry, HnswElement entryPoint,
                                         BlockNumber eleInsertSlotStartPage, BlockNumber neiInsertSlotStartPage)
{
    HnswAppendMetaPage metap = HnswPageGetAppendMeta(page);

    if (updateEntry) {
        if (entryPoint == NULL) {
            metap->entryBlkno = InvalidBlockNumber;
            metap->entryOffno = InvalidOffsetNumber;
            metap->entryLevel = -1;
        } else if (entryPoint->level > metap->entryLevel || updateEntry == HNSW_UPDATE_ENTRY_ALWAYS) {
            metap->entryBlkno = entryPoint->blkno;
            metap->entryOffno = entryPoint->offno;
            metap->entryLevel = entryPoint->level;
        }
    }

    if (BlockNumberIsValid(eleInsertSlotStartPage)) {
        metap->elementInsertSlot = eleInsertSlotStartPage;
    }

    if (BlockNumberIsValid(neiInsertSlotStartPage)) {
        metap->neighborInsertSlot = neiInsertSlotStartPage;
    }
}

/*
 * Update the metapage
 */
void HnswUpdateMetaPage(Relation index, int updateEntry, HnswElement entryPoint, BlockNumber insertPage,
                        ForkNumber forkNum, bool building)
{
    Buffer buf;
    Page page;
    GenericXLogState *state;

    buf = ReadBufferExtended(index, forkNum, HNSW_METAPAGE_BLKNO, RBM_NORMAL, NULL);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    if (building) {
        state = NULL;
        page = BufferGetPage(buf);
    } else {
        state = GenericXLogStart(index);
        page = GenericXLogRegisterBuffer(state, buf, 0);
    }

    HnswUpdateMetaPageInfo(page, updateEntry, entryPoint, insertPage);

    if (building)
        MarkBufferDirty(buf);
    else
        GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);
}

/*
 * Update the metapage about RabitQ
 */
void HnswUpdateMetaPageRbq(Relation index, ForkNumber forkNum, bool updateDelay)
{
    Buffer buf;
    Page page;
    GenericXLogState *state;

    buf = ReadBufferExtended(index, forkNum, HNSW_METAPAGE_BLKNO, RBM_NORMAL, NULL);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    state = GenericXLogStart(index);
    page = GenericXLogRegisterBuffer(state, buf, 0);

    HnswUpdateMetaPageInfoRbq(page, updateDelay);

    GenericXLogFinish(state);
    UnlockReleaseBuffer(buf);
}

/*
 * Update the append metapage
 */
void HnswUpdateAppendMetaPage(Relation index, int updateEntry, HnswElement entryPoint, BlockNumber eleInsertPage,
                              BlockNumber neiInsertPage, ForkNumber forkNum, bool building)
{
    Buffer buf;
    Page page;
    GenericXLogState *state;

    buf = ReadBufferExtended(index, forkNum, HNSW_METAPAGE_BLKNO, RBM_NORMAL, NULL);
    LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
    if (building) {
        state = NULL;
        page = BufferGetPage(buf);
    } else {
        state = GenericXLogStart(index);
        page = GenericXLogRegisterBuffer(state, buf, 0);
    }

    HnswUpdateAppendMetaPageInfo(page, updateEntry, entryPoint, eleInsertPage, neiInsertPage);

    if (building) {
        MarkBufferDirty(buf);
    } else {
        GenericXLogFinish(state);
    }
    UnlockReleaseBuffer(buf);
}

void FlushChunkInfoInternal(Relation index, char* table, BlockNumber startBlkno, uint16 nblks, uint32 totalSize)
{
    Buffer buf;
    Page page;
    PageHeader p;
    uint32 curFlushSize;
    for (uint16 i = 0; i < nblks; i++) {
        curFlushSize = (i == nblks - 1) ?
                        (totalSize - i * CHUNK_STORAGE_SIZE) : CHUNK_STORAGE_SIZE;
        buf = ReadBufferExtended(index, MAIN_FORKNUM, startBlkno + i, RBM_NORMAL, NULL);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        page = BufferGetPage(buf);
        errno_t err = memcpy_s(PageGetContents(page), curFlushSize, table + i * CHUNK_STORAGE_SIZE, curFlushSize);
        securec_check(err, "\0", "\0");
        p = (PageHeader)page;
        p->pd_lower += curFlushSize;
        MarkBufferDirty(buf);
        UnlockReleaseBuffer(buf);
    }
}

/*
* Flush PQ table into page during index building
*/
void FlushPQInfo(HnswBuildState * buildstate)
{
    Relation index = buildstate->index;
    char* pqTable = buildstate->pqTable;
    float* pqDistanceTable = buildstate->pqDistanceTable;
    uint16 pqTableNblk;
    uint16 pqDisTableNblk;
    uint32 pqTableSize;
    uint32 pqDisTableSize;

    HnswGetPQInfoFromMetaPage(index, &pqTableNblk, &pqTableSize, &pqDisTableNblk, &pqDisTableSize);

    /* Flush pq table */
    FlushChunkInfoInternal(index, pqTable, HNSW_CHUNK_START_BLKNO, pqTableNblk, pqTableSize);
    if (buildstate->pqMode == HNSW_PQMODE_SDC) {
        /* Flush pq distance table */
        FlushChunkInfoInternal(index, (char*)pqDistanceTable,
                            HNSW_CHUNK_START_BLKNO + pqTableNblk, pqDisTableNblk, pqDisTableSize);
    }
}

char* LoadPQtable(Relation index)
{
    Buffer buf;
    Page page;
    uint16 nblks;
    uint32 curFlushSize;
    uint32 pqTableSize;
    char* pqTable;

    HnswGetPQInfoFromMetaPage(index, &nblks, &pqTableSize, NULL, NULL);
    pqTable = (char*)palloc0(pqTableSize);

    for (uint16 i = 0; i < nblks; i++) {
        curFlushSize = (i == nblks - 1) ? (pqTableSize - i * CHUNK_STORAGE_SIZE) : CHUNK_STORAGE_SIZE;
        buf = ReadBuffer(index, HNSW_CHUNK_START_BLKNO + i);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);
        errno_t err = memcpy_s(pqTable + i * CHUNK_STORAGE_SIZE, curFlushSize,
                               PageGetContents(page), curFlushSize);
        securec_check(err, "\0", "\0");
        UnlockReleaseBuffer(buf);
    }
    return pqTable;
}

float* LoadPQDisTable(Relation index)
{
    Buffer buf;
    Page page;
    uint16 pqTableNblk;
    uint16 nblks;
    uint32 curFlushSize;
    uint32 pqDisTableSize;
    float* disTable;

    HnswGetPQInfoFromMetaPage(index, &pqTableNblk, NULL, &nblks, &pqDisTableSize);
    disTable = (float*)palloc0(pqDisTableSize);

    BlockNumber startBlkno = HNSW_CHUNK_START_BLKNO + pqTableNblk;
    for (uint16 i = 0; i < nblks; i++) {
        curFlushSize = (i == nblks - 1) ? (pqDisTableSize - i * CHUNK_STORAGE_SIZE) : CHUNK_STORAGE_SIZE;
        buf = ReadBuffer(index, startBlkno + i);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);
        errno_t err = memcpy_s((char*)disTable + i * CHUNK_STORAGE_SIZE, curFlushSize,
                                PageGetContents(page), curFlushSize);
        securec_check(err, "\0", "\0");
        UnlockReleaseBuffer(buf);
    }
    return disTable;
}

uint8*
LoadPQcode(HnswElementTuple tuple)
{
    return (uint8*)(((char*)(tuple)) + HNSW_ELEMENT_TUPLE_SIZE(VARSIZE_ANY(&tuple->data)));
}

void FlushLsgSamples(HnswBuildState *buildstate)
{
    uint32 lsgCodeBookSize;
    uint16 nBlks;
    char* codeBookPtr = (char*)buildstate->LocScalingParam->sampleVecs;
    Relation index = buildstate->index;
    HnswGetLsgInfoFromMetaPage(index, &lsgCodeBookSize, &nBlks, NULL, NULL, NULL);

    Buffer buf;
    Page page;
    PageHeader p;
    uint32 curFlushSize;
    for (int i = 0; i < nBlks; i++) {
        curFlushSize = (i == nBlks - 1) ? (lsgCodeBookSize - i * LSGSAMPLE_STORAGE_SIZE) : LSGSAMPLE_STORAGE_SIZE;

        buf = ReadBufferExtended(index, MAIN_FORKNUM, HNSW_LSG_SAMPLE_START_BLKNO + i, RBM_ZERO, NULL);
        LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
        page = BufferGetPage(buf);
        errno_t err =
            memcpy_s(PageGetContents(page), curFlushSize, codeBookPtr + i * LSGSAMPLE_STORAGE_SIZE, curFlushSize);
        securec_check(err, "\0", "\0");

        p = (PageHeader)page;
        p->pd_lower += curFlushSize;
        MarkBufferDirty(buf);
        UnlockReleaseBuffer(buf);
    }
}

/*
 * Set element tuple, except for neighbor info
 */
void HnswSetElementTuple(char *base, HnswElementTuple etup, HnswElement element, Size rbqSize)
{
    errno_t rc = EOK;

    etup->type = HNSW_ELEMENT_TUPLE_TYPE;
    etup->level = element->level;
    etup->deleted = 0;
    etup->version = element->version;
    for (int i = 0; i < HNSW_HEAPTIDS; i++) {
        if (i < element->heaptidsLength)
            etup->heaptids[i] = element->heaptids[i];
        else
            ItemPointerSetInvalid(&etup->heaptids[i]);
    }
    if ((Pointer)HnswPtrAccess(base, element->rbqcodes) != NULL) {
        Pointer rbqPtr = (Pointer)HnswPtrAccess(base, element->rbqcodes);
        rc = memcpy_s(&etup->data, rbqSize, rbqPtr, rbqSize);
    } else {
        Pointer valuePtr = (Pointer)HnswPtrAccess(base, element->value);
        rc = memcpy_s(&etup->data, VARSIZE_ANY(valuePtr), valuePtr, VARSIZE_ANY(valuePtr));
    }
    securec_check(rc, "\0", "\0");
}

/*
 * Set neighbor tuple
 */
void HnswSetNeighborTuple(char *base, HnswNeighborTuple ntup, HnswElement e, int m)
{
    int idx = 0;

    ntup->type = HNSW_NEIGHBOR_TUPLE_TYPE;

    for (int lc = e->level; lc >= 0; lc--) {
        HnswNeighborArray *neighbors = HnswGetNeighbors(base, e, lc);
        int lm = HnswGetLayerM(m, lc);

        for (int i = 0; i < lm; i++) {
            ItemPointer indextid = &ntup->indextids[idx++];

            if (i < neighbors->length) {
                HnswCandidate *hc = &neighbors->items[i];
                HnswElement hce = (HnswElement)HnswPtrAccess(base, hc->element);

                ItemPointerSet(indextid, hce->blkno, hce->offno);
            } else {
                ItemPointerSetInvalid(indextid);
            }
        }
    }

    ntup->count = idx;
    ntup->version = e->version;
}

/*
 * Load neighbors from page
 */
static void LoadNeighborsFromPage(HnswElement element, Relation index, Page page, int m)
{
    char *base = NULL;

    HnswNeighborTuple ntup = (HnswNeighborTuple)PageGetItem(page, PageGetItemId(page, element->neighborOffno));
    int neighborCount = (element->level + 2) * m;

    Assert(HnswIsNeighborTuple(ntup));

    HnswInitNeighbors(base, element, m, NULL);

    /*
    * Ensure the neighbor tuple has not been deleted or replaced between
    * index scan iterations
    */
    if (ntup->version != element->version || ntup->count != neighborCount) {
        return;
    }

    for (int i = 0; i < neighborCount; i++) {
        HnswElement e;
        int level;
        HnswCandidate *hc;
        ItemPointer indextid;
        HnswNeighborArray *neighbors;

        indextid = &ntup->indextids[i];

        if (!ItemPointerIsValid(indextid)) {
            continue;
        }

        e = HnswInitElementFromBlock(ItemPointerGetBlockNumber(indextid), ItemPointerGetOffsetNumber(indextid));

        /* Calculate level based on offset */
        level = element->level - i / m;
        if (level < 0) {
            level = 0;
        }

        neighbors = HnswGetNeighbors(base, element, level);
        hc = &neighbors->items[neighbors->length++];
        HnswPtrStore(base, hc->element, e);
    }
}

/*
 * Load neighbors
 */
void HnswLoadNeighbors(HnswElement element, Relation index, int m)
{
    Buffer buf;
    Page page;

    buf = ReadBuffer(index, element->neighborPage);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);

    LoadNeighborsFromPage(element, index, page, m);

    UnlockReleaseBuffer(buf);
}

/*
 * Load an element from a tuple
 */
void HnswLoadElementFromTuple(HnswElement element, HnswElementTuple etup, bool loadHeaptids, bool loadVec, Datum eRbqDiskVec)
{
    element->level = etup->level;
    element->deleted = etup->deleted;
    element->version = etup->version;
    element->neighborPage = ItemPointerGetBlockNumber(&etup->neighbortid);
    element->neighborOffno = ItemPointerGetOffsetNumber(&etup->neighbortid);
    element->heaptidsLength = 0;

    if (loadHeaptids) {
        for (int i = 0; i < HNSW_HEAPTIDS; i++) {
            /* Can stop at first invalid */
            if (!ItemPointerIsValid(&etup->heaptids[i]))
                break;

            HnswAddHeapTid(element, &etup->heaptids[i]);
        }
    }

    if (loadVec) {
        char *base = NULL;
        Datum value;
        if (eRbqDiskVec != NULL) {
            value = datumCopy(eRbqDiskVec, false, -1);
        } else {
            value = datumCopy(PointerGetDatum(&etup->data), false, -1);
        }

        HnswPtrStore(base, element->value, DatumGetPointer(value));
    }
}
static bool HnswElementTupleIsDead(HnswElementTuple etup)
{
    return etup->deleted || !ItemPointerIsValid(&etup->heaptids[0]);
}

bool HnswTryGetTupleFromHeap(Relation relation, ItemPointer heaptids, HeapTuple tuple, Buffer* userbuf)
{
    bool find = false;
    for (int i = 0; i < HNSW_HEAPTIDS; i++) {
        if (!ItemPointerIsValid(&heaptids[i])) {
            continue;
        }
        errno_t rc = memset_s(tuple, BLCKSZ, 0, BLCKSZ);
        securec_check(rc, "\0", "\0");
        tuple->t_data = (HeapTupleHeader)((char *)tuple + HEAPTUPLESIZE);
        Assert(&heaptids[i] != NULL);
        tuple->t_self = heaptids[i];

        if (heap_fetch(relation, SnapshotAny, tuple, userbuf, false, NULL)) {
            tuple->tupTableType = HEAP_TUPLE;
            find = true;
            break;
        }
    }
    return find;
}

void HnswGetTupleFromHeap(Relation relation, ItemPointer heaptids, HeapTuple tuple, Buffer* userbuf)
{
    if (!HnswTryGetTupleFromHeap(relation, heaptids, tuple, userbuf)) {
        ereport(ERROR, (errcode(ERRCODE_SYSTEM_ERROR), errmsg("The tuple is not found"),
            errdetail("Another user is getting tuple or the datum is NULL")));
    }
}

bool HnswTryGetVectorFromHeap(Relation heap, ItemPointer heaptids, IndexInfo *indexInfo, HeapTuple tuple,
                             FmgrInfo *procinfo, FmgrInfo *normprocinfo, Oid collation, Buffer* userbuf,
                             Datum *origin)
{
    Datum result = 0;
    bool foundOrigin = false;

    if (indexInfo->ii_NumIndexAttrs != 1) {
        ereport(ERROR, (errmsg("Supports vector indexing exclusively for a single column.")));
    }
    if (!HnswTryGetTupleFromHeap(heap, heaptids, tuple, userbuf)) {
        return false;
    }

    TupleDesc relTupleDesc = heap->rd_att;
    Datum *val = (Datum *)palloc(sizeof(Datum) * (relTupleDesc->natts + 1));
    bool *null = (bool *)palloc(sizeof(bool) * (relTupleDesc->natts + 1));

    tableam_tops_deform_tuple(tuple, relTupleDesc, val, null);

    for (int i = 0; i < indexInfo->ii_NumIndexAttrs; i++) {
        int keycol = indexInfo->ii_KeyAttrNumbers[i];
        if (keycol != 0 && !null[keycol - 1]) {
            result = (Datum)(PG_DETOAST_DATUM(val[keycol - 1]));
            foundOrigin = true;
        } else {
            pfree(null);
            pfree(val);
            ereport(ERROR, (errmsg("Failed to get origin vector from heap.")));
        }
    }

    if (IS_HALFVEC(procinfo->fn_oid)) {
        if (normprocinfo != NULL) {
            result = DirectFunctionCall1Coll(halfvec_l2_normalize, collation, result);
        }
    } else {
        if (normprocinfo != NULL) {
            result = DirectFunctionCall1Coll(l2_normalize, collation, result);
        }
    }

    pfree(null);
    pfree(val);
    *origin = result;
    return foundOrigin;
}

Datum HnswGetVectorFromHeap(Relation heap, ItemPointer heaptids, IndexInfo *indexInfo, HeapTuple tuple,
                             FmgrInfo *procinfo, FmgrInfo *normprocinfo, Oid collation, Buffer* userbuf)
{
    Datum origin = 0;
    if (!HnswTryGetVectorFromHeap(heap, heaptids, indexInfo, tuple, procinfo, normprocinfo, collation, userbuf,
                                  &origin)) {
        ereport(ERROR, (errcode(ERRCODE_SYSTEM_ERROR), errmsg("The tuple is not found"),
            errdetail("Another user is getting tuple or the datum is NULL")));
    }
    return origin;
}

static inline void HnswScaleDistanceByIso(float *distance, Datum lhs, Datum rhs, FmgrInfo *procinfo, bool enableLsg);

/*
 * The built-in vector IP and cosine HNSW opclasses both use
 * vector_negative_inner_product (IP_FUNC_OID).  During an index scan the
 * query has already been detoasted/normalized by GetScanValue(), while HNSW
 * stores the vector inline in HnswElementTupleData.  Distance-only callers do
 * not request a copy of the visited vector (loadVec is false), so use that as
 * the hot-path discriminator and avoid paying the fmgr and detoast checks
 * once per visited element.
 *
 * Callers that need a vector copy, specialized encodings, LSG, and custom
 * opclasses retain the generic path.
 */
static inline float HnswDirectVectorNegativeInnerProduct(Datum query, HnswElementTuple etup)
{
    Vector *queryVector = (Vector *)DatumGetPointer(query);
    Vector *elementVector = &etup->data;

    if (unlikely(queryVector->dim != elementVector->dim)) {
        ereport(ERROR,
                (errcode(ERRCODE_DATA_EXCEPTION),
                 errmsg("different vector dimensions %d and %d", queryVector->dim, elementVector->dim)));
    }

    return -VectorInnerProduct(queryVector->dim, queryVector->x, elementVector->x);
}

/*
 * Most unquantized vector element tuples are stored on the same page as
 * their neighbor tuple.  HnswLoadElement already holds that page locked, so
 * copy the compact TID array for candidates that survive the distance gate
 * and avoid another ReadBuffer/lock when they are expanded later.  Keep this
 * private representation out of HnswElementData to avoid changing the shared
 * in-memory build layout.
 */
typedef struct HnswPrefetchedNeighborTids {
    uint8 version;
    uint16 count;
    ItemPointerData indextids[FLEXIBLE_ARRAY_MEMBER];
} HnswPrefetchedNeighborTids;

#define HNSW_PREFETCHED_NEIGHBORS_MAGIC 0x48504E54U

static inline void HnswPrefetchNeighborTids(HnswElement element, Page page)
{
    HnswNeighborTuple ntup =
        (HnswNeighborTuple)PageGetItem(page, PageGetItemId(page, element->neighborOffno));

    if (!HnswIsNeighborTuple(ntup) || ntup->version != element->version || ntup->count == 0 ||
        ntup->count > (element->level + 2) * HNSW_MAX_M) {
        return;
    }

    int expectedCount = ntup->count;
    Size size = offsetof(HnswPrefetchedNeighborTids, indextids) +
                expectedCount * sizeof(ItemPointerData);
    HnswPrefetchedNeighborTids *prefetched = (HnswPrefetchedNeighborTids *)palloc(size);
    prefetched->version = ntup->version;
    prefetched->count = ntup->count;
    errno_t rc = memcpy_s(prefetched->indextids, expectedCount * sizeof(ItemPointerData),
                          ntup->indextids, expectedCount * sizeof(ItemPointerData));
    securec_check(rc, "\0", "\0");

    char *base = NULL;
    HnswPtrStore(base, element->neighbors, (HnswNeighborArrayPtr *)prefetched);
    element->hash = HNSW_PREFETCHED_NEIGHBORS_MAGIC;
}

void HnswPrefetchResumeNeighbors(HnswElement element, Page page)
{
    OffsetNumber off = element->neighborOffno;
    if (OffsetNumberIsValid(off) && off <= PageGetMaxOffsetNumber(page) &&
        ItemIdIsNormal(PageGetItemId(page, off)))
        HnswPrefetchNeighborTids(element, page);
}

/*
 * Advisory buffer locations, never cached page contents or persistent pins.
 * Keep one physical index per owner and a fixed ~32 KiB table. A buffer can
 * be evicted/reused without touching this table: pin first, then validate its
 * full tag and BM_VALID, exactly as BufferAlloc does after its mapping lookup.
 * No Relation or tuple pointers survive a call. Ordinary sessions own their
 * table even when migrating between workers. A pooled Stream instead uses
 * thread-owned storage: its task sessions are short-lived, while the Stream
 * never migrates to another OS thread. Only advisory buffer numbers survive
 * tasks, never page contents, pins, locks, snapshots or permission decisions.
 * Every use is revalidated for the current relation and ResourceOwner. Do not
 * use rd_amcache: GSC assumes B-tree data.
 */
#define HNSW_BUFFER_HINT_SLOTS 4096
typedef struct HnswBufferHintCache {
    bool initialized;
    RelFileNode rnode;
    BlockNumber blocks[HNSW_BUFFER_HINT_SLOTS];
    Buffer buffers[HNSW_BUFFER_HINT_SLOTS];
} HnswBufferHintCache;

HnswWorkerCache *HnswGetWorkerCache()
{
    Assert(t_thrd.role == THREADPOOL_STREAM);
    if (t_thrd.storage_cxt.hnsw_worker_cache == NULL) {
        t_thrd.storage_cxt.hnsw_worker_cache = (HnswWorkerCache *)MemoryContextAllocZero(
            THREAD_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE), sizeof(HnswWorkerCache));
    }
    return t_thrd.storage_cxt.hnsw_worker_cache;
}

HnswBufferHintCache *HnswInitBufferHints(Relation index)
{
#ifdef ENABLE_NEON
    return NULL;
#else
    /* Specialized storage/recovery must continue through ReadBuffer's gates. */
    if (index->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        IsSegmentFileNode(index->rd_node) || ENABLE_DMS || ENABLE_DSS ||
        g_instance.attr.attr_storage.nvm_attr.enable_nvm || g_instance.smb_cxt.use_smb ||
        g_instance.attr.attr_security.enable_tde || RecoveryInProgress() ||
        u_sess->proc_cxt.clientIsCMAgent) {
        return NULL;
    }
    RelationOpenSmgr(index);
    HnswBufferHintCache *hints;
    if (t_thrd.role == THREADPOOL_STREAM) {
        HnswWorkerCache *cache = HnswGetWorkerCache();
        if (cache->bufferHints == NULL) {
            cache->bufferHints = (HnswBufferHintCache *)MemoryContextAllocZero(
                THREAD_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE), sizeof(HnswBufferHintCache));
        }
        hints = cache->bufferHints;
    } else {
        hints = u_sess->datavec_ctx.hnsw_buffer_hints;
        if (hints == NULL) {
            hints = (HnswBufferHintCache *)MemoryContextAllocZero(u_sess->cache_mem_cxt, sizeof(HnswBufferHintCache));
            u_sess->datavec_ctx.hnsw_buffer_hints = hints;
        }
    }
    if (!hints->initialized || !RelFileNodeEquals(hints->rnode, index->rd_node)) {
        MemSet(hints->buffers, 0, sizeof(hints->buffers));
        hints->rnode = index->rd_node;
        hints->initialized = true;
    }
    return hints;
#endif
}

Buffer HnswReadBufferWithHint(Relation index, BlockNumber block, HnswBufferHintCache *hints)
{
    if (hints == NULL || block == P_NEW) {
        return ReadBuffer(index, block);
    }

    uint32 slot = block & (HNSW_BUFFER_HINT_SLOTS - 1);
    Buffer buf = hints->buffers[slot];
    if (buf > 0 && buf <= NORMAL_SHARED_BUFFER_NUM && hints->blocks[slot] == block) {
        BufferDesc *desc = GetBufferDescriptor(buf - 1);
        BufferTag tag;
        INIT_BUFFERTAG(tag, index->rd_node, MAIN_FORKNUM, block);
        ResourceOwnerEnlargeBuffers(t_thrd.utils_cxt.CurrentResourceOwner);
        bool valid = PinBuffer(desc, NULL);
        if (valid && BUFFERTAGS_PTR_EQUAL(&desc->tag, &tag)) {
            /* Mirror the ordinary ReadBuffer cache-hit accounting. */
            TRACE_POSTGRESQL_BUFFER_READ_START(MAIN_FORKNUM, block, index->rd_node.spcNode,
                index->rd_node.dbNode, index->rd_node.relNode, index->rd_smgr->smgr_rnode.backend, false);
            pgstat_count_buffer_read(index);
            pgstatCountBlocksFetched4SessionLevel();
            u_sess->instr_cxt.pg_buffer_usage->shared_blks_hit++;
            pgstat_count_buffer_hit(index);
            t_thrd.vacuum_cxt.VacuumPageHit++;
            if (t_thrd.vacuum_cxt.VacuumCostActive) {
                t_thrd.vacuum_cxt.VacuumCostBalance += u_sess->attr.attr_storage.VacuumCostPageHit;
            }
            TRACE_POSTGRESQL_BUFFER_READ_DONE(MAIN_FORKNUM, block, index->rd_node.spcNode,
                index->rd_node.dbNode, index->rd_node.relNode, index->rd_smgr->smgr_rnode.backend, false, true);
            return buf;
        }
        /* Includes BM_VALID=false, tag mismatch and buffer-slot reuse. */
        ReleaseBuffer(buf);
        hints->buffers[slot] = InvalidBuffer;
    }

    buf = ReadBuffer(index, block);
    if (buf > 0 && buf <= NORMAL_SHARED_BUFFER_NUM) {
        hints->blocks[slot] = block;
        hints->buffers[slot] = buf;
    }
    return buf;
}

/*
 * A pin stabilizes the buffer address, not the line pointers or tuples.
 * Warm the page header and content lock after acquiring the pin.  Defer
 * every page access, including PageGetItemId, to the single shared lock
 * used for the distance calculation.  Only buffer numbers cross this gap.
 *
 * This is query-local pin ownership, not a page/tuple cache.  ReadBuffer's
 * ResourceOwner registration handles ERROR cleanup.  Normal and early exits
 * release every outstanding pin before leaving the neighbor batch.
 */
#define HNSW_ELEMENT_PREFETCH_DISTANCE 4

static Buffer HnswPrefetchElementPage(Relation index, HnswElement element, HnswBufferHintCache *hints,
                                      Size elementSize, Size pairSize)
{
    Buffer buf = HnswReadBufferWithHint(index, element->blkno, hints);
    if (hints != NULL && buf > 0 && buf <= NORMAL_SHARED_BUFFER_NUM) {
        const char *page = (const char *)BufferGetPage(buf);
        __builtin_prefetch(page, 0, 3);
        __builtin_prefetch(BufferDescriptorGetContentLock(GetBufferDescriptor(buf - 1)), 0, 3);
        /*
         * The builder normally appends (element, level-zero neighbors) pairs
         * from the end of a page.  Use that layout only to hint cache lines
         * several candidates ahead.  No line pointer or tuple is read here.
         * Extra levels, page splits and reuse can spoil the guess but cannot
         * change which tuple we read under the shared content lock below.
         */
        if ((element->offno & 1) != 0) {
            Size back = MAXALIGN(sizeof(HnswPageOpaqueData)) + elementSize +
                        (element->offno / 2) * pairSize;
            if (back <= BLCKSZ) {
                const char *hint = page + (BLCKSZ - back);
                for (Size pos = 0; pos < Min((Size)512, elementSize); pos += 64) {
                    __builtin_prefetch(hint + pos, 0, 3);
                }
            }
        }
    }
    return buf;
}

/* The caller has proved the plain built-in vector distance-only scan shape. */
static void HnswLoadPrefetchedVectorElement(HnswElement element, float *distance, Datum q,
                                          float *maxDistance, Buffer buf)
{
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    Page page = BufferGetPage(buf);
    ItemId itemId = PageGetItemId(page, element->offno);
    HnswElementTuple etup = (HnswElementTuple)PageGetItem(page, itemId);

    /* The tuple address and length are valid only under the content lock. */
    Size prefix = Min((Size)ItemIdGetLength(itemId), (Size)512);
    for (Size offset = 0; offset < prefix; offset += 64) {
        __builtin_prefetch((const char *)etup + offset, 0, 3);
    }
    Assert(HnswIsElementTuple(etup));
    if (maxDistance != NULL && !BlockNumberIsValid(element->neighborPage)) {
        element->version = etup->version;
    }
    *distance = HnswDirectVectorNegativeInnerProduct(q, etup);
    if (maxDistance == NULL || *distance < *maxDistance) {
        HnswLoadElementFromTuple(element, etup, true, false, (Datum)0);
        if (element->neighborPage == element->blkno && HnswPtrIsNull(NULL, element->neighbors)) {
            HnswPrefetchNeighborTids(element, page);
        }
    }
    UnlockReleaseBuffer(buf);
}

/*
 * Load an element and optionally get its distance from q
 */
bool HnswLoadElement(HnswElement element, float *distance, Datum *q, Relation index, FmgrInfo *procinfo, Oid collation,
                     bool loadVec, float *maxDistance, bool enableRabitQ, RabitqQueryParams *rbqQueryParams,
                     RabitqInsertOnDiskParams *rbqDiskParams, IndexScanDesc scan, bool enablePQ, PQSearchInfo *pqinfo,
                     bool enableLsg)
{
    Buffer buf;
    Page page;
    HnswElementTuple etup;
    bool needRecheck = false;
    bool isVisible = true;
    uint8 *ePQCode;
    PQParams *params;
    Datum eRbqDiskData = NULL;
    Buffer heapbuf = InvalidBuffer;

    /* Read vector */
    buf = ReadBuffer(index, element->blkno);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);
    if (scan != NULL && HnswPageGetOpaque(page)->pageType == HNSW_USTORE_PAGE_TYPE) {
        HnswScanOpaque so = (HnswScanOpaque)scan->opaque;
        so->vs.buf = buf;
        isVisible = VecVisibilityCheck(scan, page, element->offno, &needRecheck);
    }

    etup = (HnswElementTuple)PageGetItem(page, PageGetItemId(page, element->offno));

    Assert(HnswIsElementTuple(etup));

    /*
     * A rejected iterative-scan candidate can remain deliberately
     * unmaterialized.  Preserve the tuple version so ResumeScanItems can
     * reject a slot that vacuum deleted and reused between scan iterations.
     */
    if (maxDistance != NULL && !BlockNumberIsValid(element->neighborPage)) {
        element->version = etup->version;
    }

    if (enableRabitQ && HnswElementTupleIsDead(etup)) {
        if (distance != NULL) {
            *distance = FLT_MAX;
        }
        UnlockReleaseBuffer(buf);
        return false;
    }

    /* Calculate distance */
    if (distance != NULL) {
        if (enablePQ && pqinfo->lc == 0) {
            ePQCode = LoadPQcode(etup);
            params = &pqinfo->params;
            if (pqinfo->pqMode == HNSW_PQMODE_SDC && pqinfo->qPQCode == NULL) {
                *distance = 0;
            } else if (pqinfo->pqMode == HNSW_PQMODE_ADC && pqinfo->pqDistanceTable == NULL) {
                *distance = 0;
            } else {
                size_t pqCodeSize = params->pqM * sizeof(uint8);
                if (GetPQDistance(ePQCode, pqinfo->qPQCode, params, pqinfo->pqDistanceTable, distance,
                                  pqCodeSize, pqCodeSize, pqinfo->pqDistanceTableSize, sizeof(float)) != 0) {
                    ereport(ERROR, (errmsg("failed to compute PQ distance")));
                }
            }
        } else if (enableRabitQ) {
            /* 
             * Rbq insert in memeory, rbqDiskParams == NULL && rbqQueryParams == NULL
             * Rbq insert on disk, rbqDiskParams != NULL
             * Rbq search, rbqQueryParams != NULL
             */
            if (DatumGetPointer(*q) == NULL) {
                *distance = 0;
            } else if (rbqDiskParams != NULL) {
                if (!HnswTryGetVectorFromHeap(rbqDiskParams->heap, etup->heaptids, rbqDiskParams->indexInfo,
                                              rbqDiskParams->heapTuple, procinfo, rbqDiskParams->normprocinfo,
                                              rbqDiskParams->collation, &heapbuf, &eRbqDiskData)) {
                    *distance = FLT_MAX;
                    UnlockReleaseBuffer(buf);
                    return false;
                }
                *distance = (float)DatumGetFloat8(FunctionCall2Coll(procinfo, collation, *q, eRbqDiskData));
            } else if (rbqQueryParams != NULL) {
                RabitqVector *rbqVec = (RabitqVector *)PointerGetDatum(&etup->data);
                RabitQConfig *rbqConfig = rbqQueryParams->rbqConfig;
                QueryRabitqVector* qrbqVec = rbqQueryParams->qrbqVec;
                *distance = ComputeRbqDistance(rbqQueryParams->dim, rbqConfig->rbqQueryBits, rbqVec, qrbqVec, rbqQueryParams->funcType);
            } else {
                *distance = (float)DatumGetFloat8(FunctionCall2Coll(
                            procinfo, collation, *q, PointerGetDatum(&etup->data)));
            }
        } else {
            if (DatumGetPointer(*q) == NULL) {
                *distance = 0;
            } else if (!loadVec && !enableLsg && procinfo->fn_oid == IP_FUNC_OID) {
                *distance = HnswDirectVectorNegativeInnerProduct(*q, etup);
            } else {
                *distance = (float)DatumGetFloat8(FunctionCall2Coll(
                            procinfo, collation, *q, PointerGetDatum(&etup->data)));
                HnswScaleDistanceByIso(distance, *q, PointerGetDatum(&etup->data), procinfo, enableLsg);
            }
        }
    }

    /* vacuum entrypoint of HNSW RabitQ */
    if (distance == NULL && enableRabitQ && rbqDiskParams != NULL) {
        VectorTransform *vtrans = rbqDiskParams->vtrans;
        Relation heap = rbqDiskParams->heap;
        if (!HnswTryGetVectorFromHeap(heap, etup->heaptids, rbqDiskParams->indexInfo, rbqDiskParams->heapTuple,
                                      procinfo, rbqDiskParams->normprocinfo, rbqDiskParams->collation, &heapbuf,
                                      &eRbqDiskData)) {
            UnlockReleaseBuffer(buf);
            return false;
        }
    }

    /* Load element */
    if (distance == NULL || maxDistance == NULL || *distance < *maxDistance) {
        HnswLoadElementFromTuple(element, etup, true, loadVec, eRbqDiskData);
        if (!loadVec && !enablePQ && !enableRabitQ && !enableLsg &&
            element->neighborPage == element->blkno && HnswPtrIsNull(NULL, element->neighbors)) {
            HnswPrefetchNeighborTids(element, page);
        }
        if (enablePQ) {
            params = &pqinfo->params;
            Vector *vd1 = &etup->data;
            Vector *vd2 = (Vector *)DatumGetPointer(*q);
            float exactDis;
            if (pqinfo->params.funcType == DIS_IP) {
                exactDis = -VectorInnerProduct(params->dim, vd1->x, vd2->x);
            } else {
                exactDis = VectorL2SquaredDistance(params->dim, vd1->x, vd2->x);
            }
            *distance = exactDis;
        }
    }
    if (BufferIsValid(heapbuf)) {
        ReleaseBuffer(heapbuf);
    }

    UnlockReleaseBuffer(buf);
    return isVisible;
}

/*
 * Only apply LSG isoValue when the index explicitly enables it.
 */
static inline bool HnswUseIsoDistance(FmgrInfo *procinfo, bool enableLsg)
{
    return enableLsg && !IS_SPARSEVEC(procinfo->fn_oid) && !IS_BITVEC(procinfo->fn_oid);
}

static inline float HnswGetIsoWeight(Datum lhs, Datum rhs)
{
    float iso1 = Float16ToFloat32(((Vector *)DatumGetPointer(lhs))->isoValue);
    float iso2 = Float16ToFloat32(((Vector *)DatumGetPointer(rhs))->isoValue);

    return iso1 * iso2;
}

static inline void HnswScaleDistanceByIso(float *distance, Datum lhs, Datum rhs, FmgrInfo *procinfo, bool enableLsg)
{
    if (!HnswUseIsoDistance(procinfo, enableLsg)) {
        return;
    }

    *distance *= HnswGetIsoWeight(lhs, rhs);
}

/*
 * Get the distance for a candidate
 */
static float GetCandidateDistance(char *base, HnswElement element, Datum q, FmgrInfo *procinfo, Oid collation,
                                  bool enableRabitQ, bool enableLsg)
{
    Datum value = HnswGetValue(base, element);
    float realDis = DatumGetFloat8(FunctionCall2Coll(procinfo, collation, q, value));

    if (!HnswUseIsoDistance(procinfo, enableLsg)) {
        return realDis;
    }

    return HnswGetIsoWeight(q, value) * realDis;
}

/*
 * Create a candidate for the entry point
 */
HnswCandidate *HnswEntryCandidate(char *base, HnswElement entryPoint, Datum q, Relation index, FmgrInfo *procinfo,
                                  Oid collation, bool loadVec, bool enableRabitQ, RabitqQueryParams *rbqQueryParams,
                                  RabitqInsertOnDiskParams *rbqDiskParams, IndexScanDesc scan, bool enablePQ,
                                  PQSearchInfo *pqinfo, bool enableLsg)
{
    HnswCandidate *hc = (HnswCandidate *)palloc(sizeof(HnswCandidate));

    HnswPtrStore(base, hc->element, entryPoint);
    if (index == NULL) {
        hc->distance = GetCandidateDistance(base, entryPoint, q, procinfo, collation, enableRabitQ, enableLsg);
    } else {
        bool isVisible = HnswLoadElement(entryPoint, &hc->distance, &q, index, procinfo,
                                         collation, loadVec, NULL, enableRabitQ, rbqQueryParams,
                                         rbqDiskParams, scan, enablePQ, pqinfo, enableLsg);
        if (!isVisible) {
            elog(ERROR, "hnsw entryPoint is invisible\n");
        }
    }
    return hc;
}

/*
 * Compare candidate distances
 */
static int CompareNearestCandidates(const pairingheap_node *a, const pairingheap_node *b, void *arg)
{
    if (HnswGetPairingHeapCandidateConst(c_node, a)->distance < HnswGetPairingHeapCandidateConst(c_node, b)->distance) {
        return 1;
    }
    if (HnswGetPairingHeapCandidateConst(c_node, a)->distance > HnswGetPairingHeapCandidateConst(c_node, b)->distance) {
        return -1;
    }

    return 0;
}

/*
 * Compare discarded candidate distances
 */
static int CompareNearestDiscardedCandidates(const pairingheap_node *a, const pairingheap_node *b, void *arg)
{
    if (HnswGetPairingHeapCandidateConst(w_node, a)->distance < HnswGetPairingHeapCandidateConst(w_node, b)->distance) {
        return 1;
    }

    if (HnswGetPairingHeapCandidateConst(w_node, a)->distance > HnswGetPairingHeapCandidateConst(w_node, b)->distance) {
        return -1;
    }

    return 0;
}

/*
 * Compare candidate distances
 */
static int CompareFurthestCandidates(const pairingheap_node *a, const pairingheap_node *b, void *arg)
{
    if (HnswGetPairingHeapCandidateConst(w_node, a)->distance < HnswGetPairingHeapCandidateConst(w_node, b)->distance) {
        return -1;
    }
    if (HnswGetPairingHeapCandidateConst(w_node, a)->distance > HnswGetPairingHeapCandidateConst(w_node, b)->distance) {
        return 1;
    }

    return 0;
}

/*
 * Create a pairing heap node for a candidate
 */
static inline HnswPairingHeapNode *CreatePairingHeapNode(HnswCandidate *c, HnswElement attached = NULL)
{
    HnswPairingHeapNode *node = attached != NULL ? &((HnswDiskSearchItem *)attached)->node :
        (HnswPairingHeapNode *)palloc(sizeof(HnswPairingHeapNode));

    node->inner = c;
    return node;
}

/*
 * Exact set for small, unquantized disk scans. Each bit denotes a distinct
 * (block, offset). The hash stores ALL TIDs outside the covered range, so
 * stale catalog estimates, index growth and different layouts are harmless.
 * Both parts belong to the scan context and survive an iterative resume.
 */
#define HNSW_VISITED_BITMAP_BLOCKS 4096
static inline void HnswVisitDiskTid(tidhash_hash *tids, ItemPointer tid, bool *found)
{
    uint8 *bits = (uint8 *)tids->private_data;
    if (bits != NULL) {
        BlockNumber block = ItemPointerGetBlockNumber(tid);
        OffsetNumber offset = ItemPointerGetOffsetNumber(tid);
        if (block < HNSW_VISITED_BITMAP_BLOCKS && offset >= 1 && offset <= 8) {
            uint8 mask = (uint8)(1U << (offset - 1));
            *found = (bits[block] & mask) != 0;
            bits[block] |= mask;
            return;
        }
    }
    tidhash_insert(tids, *tid, found);
}

/*
 * Init visited
 */
static inline void InitVisited(char *base, VisitedHash *v, Relation index, int ef, int m, bool inserting,
                               bool useBitmap)
{
    if (index != NULL) {
        if (useBitmap) {
            v->tids = tidhash_create(CurrentMemoryContext, 64, palloc0(HNSW_VISITED_BITMAP_BLOCKS));
            return;
        }
        uint32 initialSize = (uint32)ef * m * 2;
        /*
         * A high ef or graph degree can vastly over-size the visited set for
         * a small index.  reltuples is only an initial allocation hint: it can
         * be stale after inserts or VACUUM, and simplehash must still grow on
         * demand.  Never use this estimate to limit visits or candidates.
         * Unknown/nonpositive estimates and insertion retain the old sizing.
         */
        double tupleEstimate = index->rd_rel->reltuples;
        if (!inserting && tupleEstimate > 0 && tupleEstimate < initialSize) {
            initialSize = (uint32)ceil(tupleEstimate);
        }
        v->tids = tidhash_create(CurrentMemoryContext, initialSize, NULL);
    } else if (base != NULL) {
        v->offsets = offsethash_create(CurrentMemoryContext, ef * m * 2, NULL);
    } else {
        v->pointers = pointerhash_create(CurrentMemoryContext, ef * m * 2, NULL);
    }
}

/*
 * Add to visited
 */
static inline void AddToVisited(char *base, VisitedHash *v, HnswCandidate *hc, Relation index, bool *found)
{
    if (index != NULL) {
        HnswElement element = (HnswElement)HnswPtrAccess(base, hc->element);
        ItemPointerData indextid;

        ItemPointerSet(&indextid, element->blkno, element->offno);
        HnswVisitDiskTid(v->tids, &indextid, found);
    } else if (base != NULL) {
        offsethash_insert(v->offsets, HnswPtrOffset(hc->element), found);
    } else {
        pointerhash_insert(v->pointers, (uintptr_t)HnswPtrPointer(hc->element), found);
    }
}

/*
 * Count element towards ef
 */
static inline bool CountElement(char *base, HnswElement skipElement, HnswElement e)
{
    if (skipElement == NULL) {
        return true;
    }

    /* Ensure does not access heaptidsLength during in-memory build */
    pg_memory_barrier();

    return e->heaptidsLength != 0;
}

/*
 * Load unvisited neighbors from memory
 */
static void
HnswLoadUnvisitedFromMemory(char *base, HnswElement element, HnswElement *unvisited, int *unvisitedLength,
                            VisitedHash *v, int lc, HnswNeighborArray *neighborhoodData, Size neighborhoodSize)
{
    /* Get the neighborhood at layer lc */
    HnswNeighborArray *neighborhood = HnswGetNeighbors(base, element, lc);

    /* Copy neighborhood to local memory */
    LWLockAcquire(&element->lock, LW_SHARED);
    memcpy(neighborhoodData, neighborhood, neighborhoodSize);
    LWLockRelease(&element->lock);
    neighborhood = neighborhoodData;

    *unvisitedLength = 0;

    for (int i = 0; i < neighborhood->length; i++) {
        HnswCandidate *hc = &neighborhood->items[i];
        bool found;

        AddToVisited(base, v, hc, NULL, &found);

        if (!found) {
            unvisited[(*unvisitedLength)++] = (HnswElement)HnswPtrAccess(base, hc->element);
        }
    }
}

/*
 * Read-mostly, WAL-logged Astore indexes. Keep one bounded physical image
 * across backends, never a query, score, snapshot, or pointer into a buffer.
 * HNSW insert/vacuum use GenericXLog. Any WAL reservation in this instance
 * invalidates the image for subsequent searches. Take an image only after a
 * quiet interval and publish only if the whole copy saw the same WAL head.
 * Readers already hold HNSW_SCAN_LOCK, so vacuum cannot recycle their TIDs.
 * Reacquire on every resume. No pointer to the image escapes a layer search.
 */
/* Leave room for entry points in the beam's 16-bit link namespace. */
static const BlockNumber HNSW_IMAGE_BLOCKS = Min(2048, (16 * 1024 * 1024) / BLCKSZ);
struct HnswReadImage {
    int users;  /* -1 during fill */
    RelFileNode node;
    Oid indexOid;
    XLogRecPtr lsn;
    BlockNumber blocks;
    int dim;
    int degree;
    uint32 adj[HNSW_IMAGE_BLOCKS * 16];
    uint16 links[1024 * 1024];
    uint32 offsets[HNSW_IMAGE_BLOCKS][16];
    alignas(64) char data[HNSW_IMAGE_BLOCKS * BLCKSZ];
};
static HnswReadImage hnswImage;
static THR_LOCAL XLogRecPtr lastImageLSN;
static THR_LOCAL unsigned int quietSearches;

static inline void ReleaseReadImage(HnswReadImage *image)
{
    __atomic_fetch_sub(&image->users, 1, __ATOMIC_RELEASE);
}

/* Retain original TIDs but pack the data vectors on cache lines. Indexes
 * with too many tuples per page or too much padding use the buffer path. */
static bool PackImagePage(HnswReadImage *image, BlockNumber b, Page page, Size *cursor)
{
    const Size header = offsetof(HnswElementTupleData, data) + offsetof(Vector, x);
    OffsetNumber last = PageGetMaxOffsetNumber(page);
    if (last > lengthof(image->offsets[b]))
        return false;
    MemSet(image->offsets[b], 0, sizeof(image->offsets[b]));
    for (OffsetNumber off = FirstOffsetNumber; off <= last; ++off) {
        ItemId item = PageGetItemId(page, off);
        if (!ItemIdIsNormal(item))
            continue;
        Size size = ItemIdGetLength(item);
        HnswElementTuple tup = (HnswElementTuple)PageGetItem(page, item);
        if (size == 0)
            return false;
        Size pos = MAXALIGN(*cursor);
        if (HnswIsElementTuple(tup)) {
            if (size < header || tup->data.dim <= 0 || header + (Size)tup->data.dim * sizeof(float) > size)
                return false;
            pos = TYPEALIGN(64, pos + header) - header;
        } else {
            HnswNeighborTuple nt = (HnswNeighborTuple)tup;
            if (!HnswIsNeighborTuple(nt) || size < offsetof(HnswNeighborTupleData, indextids) ||
                size < offsetof(HnswNeighborTupleData, indextids) + nt->count * sizeof(ItemPointerData))
                return false;
        }
        if (pos + size > sizeof(image->data))
            return false;
        errno_t rc = memcpy_s(image->data + pos, size, tup, size);
        securec_check(rc, "\0", "\0");
        image->offsets[b][off - 1] = (uint32)pos;
        *cursor = pos + size;
    }
    return true;
}

static bool LinkImage(HnswReadImage* image, BlockNumber blocks, int dim, int m);
static HnswReadImage *AcquireReadImage(Relation index, int dim, int m)
{
    HnswReadImage *image = &hnswImage;
    int n = __atomic_load_n(&image->users, __ATOMIC_RELAXED);
    while (n >= 0) {
        if (__atomic_compare_exchange_n(&image->users, &n, n + 1, true, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED)) {
            const XLogRecPtr lsn = GetXLogInsertRecPtr();
            if (image->blocks && image->lsn == lsn && image->indexOid == RelationGetRelid(index) &&
                RelFileNodeEquals(image->node, index->rd_node))
                return image;
            ReleaseReadImage(image);
            if (lsn != lastImageLSN) {
                lastImageLSN = lsn;
                quietSearches = 0;
                return NULL;
            }
            if (++quietSearches < 16)
                return NULL;
            quietSearches = 0;
            BlockNumber blocks = RelationGetNumberOfBlocks(index);
            if (blocks <= HNSW_HEAD_BLKNO || blocks > HNSW_IMAGE_BLOCKS)
                return NULL;
            n = 0;
            if (!__atomic_compare_exchange_n(&image->users, &n, -1, false, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED))
                return NULL;

            image->blocks = 0;
            PG_TRY();
            {
                Size cursor = MAXIMUM_ALIGNOF;
                bool complete = true;
                for (BlockNumber b = HNSW_HEAD_BLKNO; b < blocks; b++) {
                    if ((b & 31) == 0) {
                        CHECK_FOR_INTERRUPTS();
                        if (GetXLogInsertRecPtr() != lsn) {
                            complete = false;
                            break;
                        }
                    }
                    Buffer buf = ReadBuffer(index, b);
                    LockBuffer(buf, BUFFER_LOCK_SHARE);
                    complete = PackImagePage(image, b, BufferGetPage(buf), &cursor);
                    UnlockReleaseBuffer(buf);
                    if (!complete)
                        break;
                }
                if (complete && LinkImage(image, blocks, dim, m) && lsn == GetXLogInsertRecPtr()) {
                    image->node = index->rd_node;
                    image->lsn = lsn;
                    image->indexOid = RelationGetRelid(index);
                    image->blocks = blocks;
                }
            }
            PG_CATCH();
            {
                __atomic_store_n(&image->users, 0, __ATOMIC_RELEASE);
                PG_RE_THROW();
            }
            PG_END_TRY();
            bool ok = image->blocks != 0;
            __atomic_store_n(&image->users, ok ? 1 : 0, __ATOMIC_RELEASE);
            return ok ? image : NULL;
        }
    }
    return NULL;
}

extern void VectorInnerProductBatch4(int dim, float *q, float *a, float *b, float *c, float *d, float *distances);

/* Index into the packed image. Entries and links are local to this
 * layer; a deferred or emitted candidate always owns a physical TID. */
struct ImageBeamEntry {
    float distance;
    uint16 slot;
    uint16 child[2];
    uint16 next[2];
};

template<int lane, class Entry = ImageBeamEntry>
struct ImageBeam {
    Entry* nodes;
    uint16 root;

    inline uint16 merge(uint16 a, uint16 b)
    {
        if (!a)
            return b;
        if (lane == 0 ? nodes[a].distance > nodes[b].distance : nodes[a].distance < nodes[b].distance) {
            uint16 tmp = a;
            a = b;
            b = tmp;
        }
        nodes[b].next[lane] = nodes[a].child[lane];
        nodes[a].child[lane] = b;
        return a;
    }

    inline void push(uint16 id)
    {
        nodes[id].child[lane] = 0;
        root = merge(root, id);
    }

    inline uint16 pop()
    {
        uint16 top = root;
        uint16 pairs = 0;
        uint16 child = nodes[top].child[lane];
        while (child) {
            uint16 second = nodes[child].next[lane];
            uint16 next = second ? nodes[second].next[lane] : 0;
            if (second)
                child = merge(child, second);
            nodes[child].next[lane] = pairs;
            pairs = child;
            child = next;
        }
        root = 0;
        while (pairs) {
            uint16 next = nodes[pairs].next[lane];
            root = merge(root, pairs);
            pairs = next;
        }
        return top;
    }
};

/* The scan owns this compact queue. Never keep pointers to the global
 * image across calls. Ordinary page traversal can add more candidates
 * to ph_root after invalidation, so drain both queues in distance order. */
struct DeferredEntry : ImageBeamEntry {
    uint8 level;
    uint8 version;
    ItemPointerData heapTid;
    ItemPointerData neighbor;
};

struct DeferredQueue : ImageBeam<0, DeferredEntry> {
    XLogRecPtr lsn;
    uint16 used;
    uint16 freeHead;
};

HnswCandidate* HnswPopDiscarded(pairingheap* heap)
{
    DeferredQueue* queue = (DeferredQueue*)heap->ph_arg;
    bool native = !pairingheap_is_empty(heap);
    if (!queue || !queue->root || (native &&
        HnswGetPairingHeapCandidate(w_node, pairingheap_first(heap))->distance <
        queue->nodes[queue->root].distance)) {
        if (!native)
            return NULL;
        return HnswGetPairingHeapCandidate(w_node, pairingheap_remove_first(heap));
    }
    DeferredEntry* stub = &queue->nodes[queue->pop()];
    stub->next[0] = queue->freeHead;
    queue->freeHead = (uint16)(stub - queue->nodes);
    HnswElement e = HnswInitElementFromBlock(stub->slot >> 4, (stub->slot & 15) + 1);
    e->version = stub->version;
    if (ItemPointerIsValid(&stub->heapTid) && queue->lsn == GetXLogInsertRecPtr()) {
        e->level = stub->level;
        e->deleted = 0;
        e->neighborPage = ItemPointerGetBlockNumber(&stub->neighbor);
        e->neighborOffno = ItemPointerGetOffsetNumber(&stub->neighbor);
        HnswAddHeapTid(e, &stub->heapTid);
    }
    HnswCandidate* result = (HnswCandidate*)palloc(sizeof(HnswCandidate));
    HnswPtrStore(NULL, result->element, e);
    result->distance = stub->distance;
    return result;
}

static inline HnswElementTuple BeamTuple(HnswReadImage* image, uint16 id)
{
    return (HnswElementTuple)(image->data + image->offsets[id >> 4][id & 15]);
}

static inline HnswCandidate* BeamCandidate(HnswReadImage* image, uint16 slot, float distance)
{
    HnswElement e = HnswInitElementFromBlock(slot >> 4, (slot & 15) + 1);
    HnswLoadElementFromTuple(e, BeamTuple(image, slot), true, false, (Datum)0);
    HnswCandidate* result = (HnswCandidate*)palloc(sizeof(HnswCandidate));
    HnswPtrStore(NULL, result->element, e);
    result->distance = distance;
    return result;
}

/* Build dense adjacency once. Reject the whole image on a missing slot,
 * deleted vertex, inconsistent version or unsupported layout. */
static bool LinkImage(HnswReadImage* image, BlockNumber blocks, int dim, int m)
{
    uint32 links = 0;
    for (BlockNumber b = 1; b < blocks; ++b) {
        for (int i = 0; i < 16; i++) {
            uint16 id = (uint16)(b * 16 + i);
            image->adj[id] = 0;
            if (!image->offsets[b][i])
                continue;
            HnswElementTuple e = BeamTuple(image, id);
            if (!HnswIsElementTuple(e))
                continue;
            BlockNumber nb = ItemPointerGetBlockNumber(&e->neighbortid);
            uint32 no = ItemPointerGetOffsetNumber(&e->neighbortid) - 1U;
            if (nb == 0 || nb >= blocks || no >= 16 || !image->offsets[nb][no] ||
                e->deleted || !ItemPointerIsValid(&e->heaptids[0]) || e->data.dim != dim)
                return false;
            HnswNeighborTuple nt = (HnswNeighborTuple)(image->data + image->offsets[nb][no]);
            if (!HnswIsNeighborTuple(nt) || nt->version != e->version || nt->count != (e->level + 2) * m ||
                links + nt->count > lengthof(image->links))
                return false;
            image->adj[id] = links + 1;
            for (uint32 j = 0; j < nt->count; j++) {
                ItemPointer tid = &nt->indextids[j];
                uint16 vertex = 0;
                if (ItemPointerIsValid(tid)) {
                    BlockNumber block = ItemPointerGetBlockNumber(tid);
                    uint32 off = ItemPointerGetOffsetNumber(tid) - 1U;
                    if (!block || block >= blocks || off >= 16 || !image->offsets[block][off])
                        return false;
                    vertex = (uint16)(block * 16 + off);
                    if (!HnswIsElementTuple(BeamTuple(image, vertex)))
                        return false;
                }
                image->links[links++] = vertex;
            }
        }
    }
    image->dim = dim;
    image->degree = m;
    return true;
}

static bool SearchImageBeam(HnswReadImage* image, Datum q, List* ep, int ef, int lc, Relation index, int m,
                            VisitedHash* v, pairingheap** discarded, bool initVisited, int64* tuples, List** result)
{
    Vector* query = (Vector*)DatumGetPointer(q);
    if (query->dim != image->dim || m != image->degree || list_length(ep) > 4096)
        return false;
    ListCell* cell;
    foreach (cell, ep) {
        HnswCandidate* c = (HnswCandidate*)lfirst(cell);
        HnswElement e = (HnswElement)HnswPtrAccess(NULL, c->element);
        if (e->blkno >= image->blocks || e->offno < 1 || e->offno > 16)
            return false;
        uint16 id = (uint16)(e->blkno * 16 + e->offno - 1);
        if (!image->adj[id] || e->version != BeamTuple(image, id)->version)
            return false;
    }
    VisitedHash local;
    if (!v) {
        v = &local;
        initVisited = true;
    }
    DeferredQueue* queue = NULL;
    if (initVisited) {
        InitVisited(NULL, v, index, ef, m, false, true);
        if (discarded) {
            queue = (DeferredQueue*)palloc0(sizeof(DeferredQueue));
            queue->lsn = image->lsn;
            queue->nodes = (DeferredEntry*)palloc(sizeof(DeferredEntry) * (image->blocks * 16 + 1));
            *discarded = pairingheap_allocate(CompareNearestDiscardedCandidates, queue);
        }
    } else if (discarded) {
        queue = (DeferredQueue*)(*discarded)->ph_arg;
        if (!queue || queue->lsn != image->lsn)
            return false;
    }
    uint8* seen = (uint8*)v->tids->private_data;
    ImageBeamEntry* nodes = (ImageBeamEntry*)palloc(sizeof(ImageBeamEntry) *
        (1 + list_length(ep) + image->blocks * 16));
    ImageBeam<0> near = {nodes, 0};
    ImageBeam<1> far = {nodes, 0};
    uint16 used = 0;
    int size = 0;
    foreach (cell, ep) {
        HnswCandidate* c = (HnswCandidate*)lfirst(cell);
        HnswElement e = (HnswElement)HnswPtrAccess(NULL, c->element);
        if (initVisited) {
            bool found;
            AddToVisited(NULL, v, c, index, &found);
            if (tuples)
                ++*tuples;
        }
        nodes[++used].slot = (uint16)(e->blkno * 16 + e->offno - 1);
        nodes[used].distance = c->distance;
        near.push(used);
        far.push(used);
        ++size;
    }

    while (near.root) {
        ImageBeamEntry current = nodes[near.pop()];
        if (current.distance > nodes[far.root].distance)
            break;
        const int level = BeamTuple(image, current.slot)->level;
        if (level < lc)
            continue;
        uint16* adj = image->links + (image->adj[current.slot] - 1) + (level - lc) * m;
        uint16 ids[HNSW_MAX_M * 2];
        float* vectors[HNSW_MAX_M * 2];
        float d[HNSW_MAX_M * 2];
        int count = 0;
        for (int i = 0; i < HnswGetLayerM(m, lc) && adj[i]; ++i) {
            uint16 id = adj[i];
            unsigned b = id >> 4;
            unsigned bit = id & 15;
            if (seen && bit < 8) {
                uint8 mask = (uint8)(1U << bit);
                if (seen[b] & mask)
                    continue;
                seen[b] |= mask;
            } else {
                bool found;
                ItemPointerData tid;
                ItemPointerSet(&tid, b, bit + 1);
                HnswVisitDiskTid(v->tids, &tid, &found);
                if (found)
                    continue;
            }
            ids[count] = id;
            float* vec = BeamTuple(image, id)->data.x;
            vectors[count++] = vec;
            for (int j = 0; j < Min(256, image->dim); j += 16)
                __builtin_prefetch(vec + j, 0, 3);
        }
        if (tuples)
            *tuples += count;
        int j = 0;
        for (; j + 3 < count; j += 4)
            VectorInnerProductBatch4(image->dim, query->x, vectors[j], vectors[j+1], vectors[j+2], vectors[j+3], d+j);
        for (; j < count; ++j)
            d[j] = -VectorInnerProduct(image->dim, query->x, vectors[j]);

        for (int i = 0; i < count; ++i) {
            uint16 slot = ids[i];
            float dist = d[i];
            if (size < ef || dist < nodes[far.root].distance) {
                if (BeamTuple(image, slot)->level < lc)
                    continue;
                nodes[++used].distance = dist;
                nodes[used].slot = slot;
                near.push(used);
                far.push(used);
                if (size < ef) {
                    ++size;
                    continue;
                }
                ImageBeamEntry evicted = nodes[far.pop()];
                slot = evicted.slot;
                dist = evicted.distance;
            }
            if (queue) {
                /* A resumed seed can be evicted again. Reuse popped slots. */
                uint16 pos = queue->freeHead;
                if (pos)
                    queue->freeHead = queue->nodes[pos].next[0];
                else {
                    if (unlikely(queue->used >= image->blocks * 16))
                        elog(ERROR, "HNSW deferred queue exceeded image size");
                    pos = ++queue->used;
                }
                DeferredEntry* stub = &queue->nodes[pos];
                HnswElementTuple e = BeamTuple(image, slot);
                stub->slot = slot;
                stub->distance = dist;
                stub->version = e->version;
                stub->level = e->level;
                stub->heapTid = e->heaptids[0];
                stub->neighbor = e->neighbortid;
                if (ItemPointerIsValid(&e->heaptids[1]))
                    ItemPointerSetInvalid(&stub->heapTid);
                queue->push(pos);
            }
        }
    }
    while (far.root) {
        ImageBeamEntry out = nodes[far.pop()];
        *result = lcons(BeamCandidate(image, out.slot, out.distance), *result);
    }
    pfree(nodes);
    return true;
}


static void HnswLoadDiskNeighbors(HnswElement element, HnswElement *unvisited, int *unvisitedLength,
                                  VisitedHash *v, Relation index, int m, int lm, int lc, bool attachNode)
{
    Buffer buf;
    Page page;
    HnswNeighborTuple ntup;
    int start;
    ItemPointerData indextids[HNSW_MAX_M * 2];

    start = (element->level - lc) * m;
    HnswPrefetchedNeighborTids *prefetched = NULL;
    if (element->hash == HNSW_PREFETCHED_NEIGHBORS_MAGIC) {
        prefetched = (HnswPrefetchedNeighborTids *)HnswPtrAccess(NULL, element->neighbors);
    }
    if (prefetched != NULL && prefetched->version == element->version &&
        prefetched->count == (element->level + 2) * m) {
        errno_t rc = memcpy_s(indextids, sizeof(indextids),
                              prefetched->indextids + start, lm * sizeof(ItemPointerData));
        securec_check(rc, "\0", "\0");
    } else {
        buf = ReadBuffer(index, element->neighborPage);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);

        ntup = (HnswNeighborTuple)PageGetItem(page, PageGetItemId(page, element->neighborOffno));

        /* Copy to minimize lock time */
        errno_t rc = memcpy_s(indextids, sizeof(indextids),
                              ntup->indextids + start, lm * sizeof(ItemPointerData));
        securec_check(rc, "\0", "\0");

        UnlockReleaseBuffer(buf);
    }

    *unvisitedLength = 0;

    for (int i = 0; i < lm; i++) {
        ItemPointer indextid = &indextids[i];
        bool found;

        if (!ItemPointerIsValid(indextid)) {
            break;
        }

        HnswVisitDiskTid(v->tids, indextid, &found);

        if (!found) {
            unvisited[(*unvisitedLength)++] = HnswNewDiskElement(ItemPointerGetBlockNumber(indextid),
                                                                  ItemPointerGetOffsetNumber(indextid), attachNode);
        }
    }
}

void HnswLoadUnvisitedFromDisk(HnswElement element, HnswElement *unvisited, int *unvisitedLength,
                               VisitedHash *v, Relation index, int m, int lm, int lc)
{
    HnswLoadDiskNeighbors(element, unvisited, unvisitedLength, v, index, m, lm, lc, false);
}

bool HnswRbqNeedReorder(bool enableRabitQ, RabitqQueryParams *rbqParams, int lc)
{
    if (lc != 0) {
        return false;
    }
    if (!enableRabitQ || rbqParams == NULL) {
        return false;
    }
    if (rbqParams->rbqConfig->reType == NotRefine) {
        return false;
    }
    if (rbqParams->rbqConfig->kreorder == 0) {
        return false;
    }
    return true;
}

float HNSWRbqComputeDis(RabitqQueryParams *rbqParams, float *candidate)
{
    float refineDis = 0;
    Vector *qVec = (Vector *)DatumGetPointer(rbqParams->originQueryVec);
    if (rbqParams->funcType == DIS_L2) {
        refineDis = VectorL2SquaredDistance(qVec->dim, qVec->x, candidate);
    } else {
        refineDis = -VectorInnerProduct(qVec->dim, qVec->x, candidate);
    }
    if (rbqParams->normprocinfo != NULL) {
        float square = (float)vector_square(candidate, qVec->dim);
        refineDis = square == 0 ? 0 : -refineDis * refineDis / square;
    }
    return refineDis;
}

/*
 * Algorithm 2 from paper
 */
static List *SearchLayerInternal(char *base, Datum q, List *ep, int ef, int lc, Relation index, FmgrInfo *procinfo,
                      Oid collation, int m, bool inserting, HnswElement skipElement, VisitedHash *v,
                      pairingheap **discarded, bool initVisited, int64 *tuples, bool enableRabitQ, RabitqQueryParams *rbqParams,
                      RabitqInsertOnDiskParams *rbqDiskParams, bool tryMmap, IndexScanDesc scan, bool enablePQ,
                      PQSearchInfo *pqinfo, bool enableLsg)
{
    List *w = NIL;
    pairingheap *C = pairingheap_allocate(CompareNearestCandidates, NULL);
    pairingheap *W = pairingheap_allocate(CompareFurthestCandidates, NULL);
    int wlen = 0;
    VisitedHash vh;
    ListCell *lc2;
    HnswNeighborArray *neighborhoodData = NULL;
    Size neighborhoodSize;
    bool isVisible = true;
    int lm = HnswGetLayerM(m, lc);
    HnswElement *unvisited = (HnswElementData**)palloc(lm * sizeof(HnswElement));
    int unvisitedLength;
    errno_t rc = EOK;
    int vNum = 0;
    int threshold = u_sess->datavec_ctx.hnsw_earlystop_threshold;
    bool enableEarlyStop = threshold == INT32_MAX ? false : true;
    int candidateNum = 0;
    /* Do not look ahead across a possible early-stop or into specialized paths. */
    bool prefetchElements = index != NULL && !inserting && !enableEarlyStop &&
                            !enablePQ && !enableRabitQ && !enableLsg && !CanUseMmap(index) &&
                            procinfo->fn_oid == IP_FUNC_OID && DatumGetPointer(q) != NULL &&
                            ((Vector *)DatumGetPointer(q))->dim >= 256;
    HnswBufferHintCache *bufferHints = prefetchElements ? HnswInitBufferHints(index) : NULL;
    Size elementSize = prefetchElements ?
        HNSW_ELEMENT_TUPLE_SIZE(VECTOR_SIZE(((Vector *)DatumGetPointer(q))->dim)) : 0;
    Size pairSize = elementSize + HNSW_NEIGHBOR_TUPLE_SIZE(0, m);
    /*
     * Iterative scans traditionally materialize every discarded element so
     * it is ready if the executor later asks for another batch.  Most
     * unfiltered LIMIT queries never resume, making that metadata copy pure
     * overhead.  For the plain buffer-managed representation, keep rejected
     * elements as block/offset/version stubs and materialize them on demand
     * in ResumeScanItems.  Specialized encodings and mmap retain the proven
     * eager path until they have dedicated resume coverage.
     */
    bool lazyDiscarded = discarded != NULL && index != NULL && !enablePQ && !enableRabitQ &&
                         !enableLsg && !CanUseMmap(index);

    /* Only fresh disk elements use the spare space in a 256-byte AllocSet
     * chunk. Entry points, including resumed candidates, get a separate node. */
    const bool attachNode = prefetchElements && lazyDiscarded &&
                            sizeof(HnswElementData) > 128 && sizeof(HnswDiskSearchItem) <= 256;

    if (v == NULL) {
        v = &vh;
        initVisited = true;
    }

    if (initVisited) {
        bool useBitmap = prefetchElements && lc == 0 && ef >= 32 && index->rd_rel->relpages > 0 &&
                         index->rd_rel->relpages <= HNSW_VISITED_BITMAP_BLOCKS;
        InitVisited(base, v, index, ef, m, inserting, useBitmap);

        if (discarded != NULL) {
            *discarded = pairingheap_allocate(CompareNearestDiscardedCandidates, NULL);
        }
    }

    /* Create local memory for neighborhood if needed */
    if (index == NULL) {
        neighborhoodSize = HNSW_NEIGHBOR_ARRAY_SIZE(lm);
        neighborhoodData = (HnswNeighborArray *)palloc(neighborhoodSize);
    }

    /* Add entry points to v, C, and W */
    foreach (lc2, ep) {
        HnswCandidate *hc = (HnswCandidate *)lfirst(lc2);
        bool found;
        HnswPairingHeapNode *node;

        if (initVisited) {
            AddToVisited(base, v, hc, index, &found);

            /* OK to count elements instead of tuples */
            if (tuples != NULL) {
                (*tuples)++;
            }
        }

        node = CreatePairingHeapNode(hc);
        pairingheap_add(C, &node->c_node);
        pairingheap_add(W, &node->w_node);
        candidateNum++;

        /*
         * Do not count elements being deleted towards ef when vacuuming. It
         * would be ideal to do this for inserts as well, but this could
         * affect insert performance.
         */
        if (CountElement(base, skipElement, (HnswElement)HnswPtrAccess(base, hc->element))) {
            wlen++;
        }
    }

    while (!pairingheap_is_empty(C)) {
        HnswCandidate *c = HnswGetPairingHeapCandidate(c_node, pairingheap_remove_first(C));
        HnswCandidate *f = HnswGetPairingHeapCandidate(w_node, pairingheap_first(W));
        HnswElement cElement;

        if (c->distance > f->distance || (enableEarlyStop && vNum == threshold))
            break;

        cElement = (HnswElement)HnswPtrAccess(base, c->element);

        if (index == NULL) {
            HnswLoadUnvisitedFromMemory(base, cElement, unvisited, &unvisitedLength, v,
                                        lc, neighborhoodData, neighborhoodSize);
        } else {
            /* A bitmap scan must keep the same visited representation across resumes. */
            if (tryMmap && !attachNode && v->tids->private_data == NULL) {
                HnswLoadUnvisitedFromMmap(cElement, unvisited, &unvisitedLength, v, index, m, lm, lc);
            } else {
                HnswLoadDiskNeighbors(cElement, unvisited, &unvisitedLength, v, index, m, lm, lc, attachNode);
            }
        }

        /* OK to count elements instead of tuples */
        if (tuples != NULL) {
            (*tuples) += unvisitedLength;
        }

        Buffer prefetchedBuffers[HNSW_ELEMENT_PREFETCH_DISTANCE] = {
            InvalidBuffer, InvalidBuffer, InvalidBuffer, InvalidBuffer
        };
        if (prefetchElements) {
            for (int i = 0; i < Min(unvisitedLength, HNSW_ELEMENT_PREFETCH_DISTANCE); i++) {
                prefetchedBuffers[i] = HnswPrefetchElementPage(index, unvisited[i],
                                                                bufferHints, elementSize, pairSize);
            }
        }

        for (int i = 0; i < unvisitedLength; i++) {
            HnswElement eElement = unvisited[i];
            float eDistance;
            bool alwaysAdd = wlen < ef;

            f = HnswGetPairingHeapCandidate(w_node, pairingheap_first(W));

            if (index == NULL) {
                if (enablePQ) {
                    uint8 *ePQCode = (uint8*)HnswPtrAccess(base, eElement->pqcodes);
                    size_t pqCodeSz = pqinfo->params.pqM * sizeof(uint8);
                    if (GetPQDistance(ePQCode, pqinfo->qPQCode, &pqinfo->params, pqinfo->pqDistanceTable, &eDistance,
                                      pqCodeSz, pqCodeSz, pqinfo->pqDistanceTableSize, sizeof(float)) != 0) {
                        ereport(ERROR, (errmsg("failed to compute PQ distance")));
                    }
                } else {
                    eDistance = GetCandidateDistance(base, eElement, q, procinfo, collation, enableRabitQ, enableLsg);
                }
            } else {
                bool vacuumVisibility;
                if (prefetchElements) {
                    int slot = i % HNSW_ELEMENT_PREFETCH_DISTANCE;
                    Buffer buf = prefetchedBuffers[slot];
                    prefetchedBuffers[slot] = InvalidBuffer;
                    HnswLoadPrefetchedVectorElement(eElement, &eDistance, q,
                        alwaysAdd || (discarded != NULL && !lazyDiscarded) ? NULL : &f->distance, buf);
                    vacuumVisibility = true;
                    int next = i + HNSW_ELEMENT_PREFETCH_DISTANCE;
                    if (next < unvisitedLength) {
                        prefetchedBuffers[slot] = HnswPrefetchElementPage(index, unvisited[next],
                                                                           bufferHints, elementSize, pairSize);
                    }
                } else if (tryMmap) {
                    vacuumVisibility = MmapLoadElement(eElement, &eDistance, &q, index, procinfo, collation, inserting,
                                    alwaysAdd || (discarded != NULL && !lazyDiscarded) ? NULL : &f->distance,
                                    enableRabitQ, rbqParams,
                                    rbqDiskParams, NULL, enablePQ, pqinfo);
                } else {
                    vacuumVisibility = HnswLoadElement(eElement, &eDistance, &q, index, procinfo, collation, inserting,
                                    alwaysAdd || (discarded != NULL && !lazyDiscarded) ? NULL : &f->distance, enableRabitQ,
                                    rbqParams, rbqDiskParams, NULL, enablePQ, pqinfo, enableLsg);
                }
                if (enableRabitQ && !vacuumVisibility) {
                    continue;
                }
            }

            HnswCandidate *e;
            HnswPairingHeapNode *node;
            if (eElement != NULL && (eDistance < f->distance || alwaysAdd)) {
                vNum = 0;

                Assert(!eElement->deleted);

                /* Make robust to issues */
                if (eElement->level < lc) {
                    continue;
                }
                /* Create a new candidate */
                e = (HnswCandidate *)palloc(sizeof(HnswCandidate));
                HnswPtrStore(base, e->element, eElement);
                e->distance = eDistance;

                node = CreatePairingHeapNode(e, attachNode ? eElement : NULL);
                pairingheap_add(C, &node->c_node);
                pairingheap_add(W, &node->w_node);
                candidateNum++;

                /*
                 * Do not count elements being deleted towards ef when
                 * vacuuming. It would be ideal to do this for inserts as
                 * well, but this could affect insert performance.
                 */
                if (CountElement(base, skipElement, eElement)) {
                    wlen++;

                    /* No need to decrement wlen */
                    if (wlen > ef) {
                        pairingheap_node *evicted = pairingheap_remove_first(W);
                        candidateNum--;

                        if (discarded != NULL) {
                            /* W no longer owns this link. pairingheap_add resets its links;
                             * the candidate may still be in C through a different c_node. */
                            pairingheap_add(*discarded, evicted);
                        }
                    }
                }
            } else {
                vNum++;

                if (discarded != NULL) {
                    /* Create a new candidate */
                    e = (HnswCandidate *)palloc(sizeof(HnswCandidate));
                    HnswPtrStore(base, e->element, eElement);
                    e->distance = eDistance;

                    node = CreatePairingHeapNode(e, attachNode ? eElement : NULL);
                    pairingheap_add(*discarded, &node->w_node);
                }
            }

            if (enableEarlyStop && vNum == threshold) {
                break;
            }
        }
        for (int i = 0; i < HNSW_ELEMENT_PREFETCH_DISTANCE; i++) {
            if (BufferIsValid(prefetchedBuffers[i])) {
                ReleaseBuffer(prefetchedBuffers[i]);
            }
        }
    }

    if (HnswRbqNeedReorder(enableRabitQ, rbqParams, lc)) {
        pairingheap *R = pairingheap_allocate(CompareFurthestCandidates, NULL);
        RabitQConfig *rbqConfig = rbqParams->rbqConfig;
        int64 kreorderStart = candidateNum - rbqConfig->kreorder + 1;
        int num = 0;
        pairingheap_node *node;
        HnswCandidate *c;
        HnswElement cElement;
        BlockNumber blkno = InvalidBlockNumber;
        Buffer buf;
        Page page;
        float refineDis;
        IndexInfo* indexInfo;
        HeapTuple heapTuple;
        float square;
        Buffer heapbuf = InvalidBuffer;
        if (rbqParams->rbqConfig->reType == FP32) {
            indexInfo = BuildIndexInfo(index);
            heapTuple = (HeapTupleData *)heaptup_alloc(BLCKSZ);
        }

        while (!pairingheap_is_empty(W)) {
            num++;
            node = pairingheap_remove_first(W);
            if (num < kreorderStart) {
                continue;
            }
            heapbuf = InvalidBuffer;
            c = HnswGetPairingHeapCandidate(w_node, node);
            cElement = (HnswElement)HnswPtrAccess(base, c->element);

            buf = ReadBuffer(index, cElement->blkno);
            LockBuffer(buf, BUFFER_LOCK_SHARE);
            page = BufferGetPage(buf);

            HnswElementTuple etup = (HnswElementTuple)PageGetItem(page, PageGetItemId(page, cElement->offno));
            Assert(HnswIsElementTuple(etup));

            if (rbqParams->rbqConfig->reType == SQ8) {
                uint8 *refineCode = getRefineCode(PointerGetDatum(&etup->data), rbqConfig->reOffset);
                ScalarQuantizer *sq = rbqConfig->sq;
                int dim = sq->dim;
                VectorDecodeSQ(dim, sq->trained, sq->trained + dim, sq->decodeVec->x, refineCode);
                refineDis = HNSWRbqComputeDis(rbqParams, sq->decodeVec->x);
                UnlockReleaseBuffer(buf);
            } else if (rbqParams->rbqConfig->reType == FP32) {
                if (!ItemPointerIsValid(&etup->heaptids[0])) {
                    continue;
                }
                Datum eRbqDiskData = HnswGetVectorFromHeap(rbqParams->heap, etup->heaptids, indexInfo,
                                                            heapTuple, procinfo, NULL, collation, &heapbuf);
                UnlockReleaseBuffer(buf);
                float *eRbqDiskVec = NULL;
                if (IS_HALFVEC(procinfo->fn_oid)) {
                    eRbqDiskVec = Halfvec2Vector(eRbqDiskData)->x;
                } else {
                    eRbqDiskVec = ((Vector *)eRbqDiskData)->x;
                }
                refineDis = HNSWRbqComputeDis(rbqParams, eRbqDiskVec);
                if (BufferIsValid(heapbuf)) {
                    ReleaseBuffer(heapbuf);
                }

            } else {
                UnlockReleaseBuffer(buf);
                ereport(ERROR, (errmsg("HNSW RabitQ rerank type error!")));
            }

            c->distance = refineDis;
            pairingheap_add(R, node);
        }
        W = R;
        if (rbqParams->rbqConfig->reType == FP32) {
            pfree(indexInfo);
            pfree(heapTuple);
        }
    }

    /* Add each element of W to w */
    while (!pairingheap_is_empty(W)) {
        HnswCandidate *hc = HnswGetPairingHeapCandidate(w_node, pairingheap_remove_first(W));

        w = lcons(hc, w);
    }

    return w;
}

extern bool HybridIsSerialAnn(IndexScanDesc scan);

List *HnswSearchLayer(char *base, Datum q, List *ep, int ef, int lc, Relation index, FmgrInfo *procinfo,
                      Oid collation, int m, bool inserting, HnswElement skipElement, VisitedHash *v,
                      pairingheap **discarded, bool initVisited, int64 *tuples, bool enableRabitQ, RabitqQueryParams *rbqParams,
                      RabitqInsertOnDiskParams *rbqDiskParams, bool tryMmap, IndexScanDesc scan, bool enablePQ,
                      PQSearchInfo *pqinfo, bool enableLsg)
{
    HnswReadImage *image = NULL;
    if (HybridIsSerialAnn(scan) && !inserting && !enablePQ && !enableRabitQ && !enableLsg &&
        index != NULL && scan->heapRelation && RelationIsAstoreFormat(scan->heapRelation) &&
        u_sess->datavec_ctx.hnsw_scan_cache_size > 0 && !CanUseMmap(index) &&
        !HnswGetEnableLsg(index) && procinfo->fn_oid == IP_FUNC_OID && DatumGetPointer(q) &&
        DatumGetVector(q)->dim >= 256 && u_sess->datavec_ctx.hnsw_earlystop_threshold == INT32_MAX &&
        HnswInitBufferHints(index) != NULL)
        image = AcquireReadImage(index, ((Vector*)DatumGetPointer(q))->dim, m);

    if (image == NULL)
        return SearchLayerInternal(base, q, ep, ef, lc, index, procinfo, collation, m, inserting,
            skipElement, v, discarded, initVisited, tuples, enableRabitQ, rbqParams, rbqDiskParams,
            tryMmap, scan, enablePQ, pqinfo, enableLsg);

    List *result = NIL;
    PG_TRY();
    {
        if (!SearchImageBeam(image, q, ep, ef, lc, index, m, v, discarded, initVisited, tuples, &result))
            result = SearchLayerInternal(base, q, ep, ef, lc, index, procinfo, collation, m, inserting,
                skipElement, v, discarded, initVisited, tuples, enableRabitQ, rbqParams, rbqDiskParams,
                tryMmap, scan, enablePQ, pqinfo, enableLsg);
    }
    PG_CATCH();
    {
        ReleaseReadImage(image);
        PG_RE_THROW();
    }
    PG_END_TRY();
    ReleaseReadImage(image);
    return result;
}

/*
 * Compare candidate distances with pointer tie-breaker
 */
static int
    CompareCandidateDistances(const void *a, const void *b)
{
    HnswCandidate *hca = (HnswCandidate *)lfirst(*(ListCell **)a);
    HnswCandidate *hcb = (HnswCandidate *)lfirst(*(ListCell **)b);

    if (hca->distance < hcb->distance) {
        return 1;
    }

    if (hca->distance > hcb->distance) {
        return -1;
    }

    if (HnswPtrPointer(hca->element) < HnswPtrPointer(hcb->element)) {
        return 1;
    }

    if (HnswPtrPointer(hca->element) > HnswPtrPointer(hcb->element)) {
        return -1;
    }

    return 0;
}

/*
 * Compare candidate distances with offset tie-breaker
 */
static int
    CompareCandidateDistancesOffset(const void *a, const void *b)
{
    HnswCandidate *hca = (HnswCandidate *)lfirst(*(ListCell **)a);
    HnswCandidate *hcb = (HnswCandidate *)lfirst(*(ListCell **)b);

    if (hca->distance < hcb->distance) {
        return 1;
    }

    if (hca->distance > hcb->distance) {
        return -1;
    }

    if (HnswPtrOffset(hca->element) < HnswPtrOffset(hcb->element)) {
        return 1;
    }

    if (HnswPtrOffset(hca->element) > HnswPtrOffset(hcb->element)) {
        return -1;
    }

    return 0;
}

/*
 * Calculate the distance between elements
 */
static float HnswGetDistance(char *base, HnswElement a, HnswElement b, FmgrInfo *procinfo, Oid collation,
                             bool enableRabitQ, bool enableLsg)
{
    Datum aValue = HnswGetValue(base, a);
    Datum bValue = HnswGetValue(base, b);
    float realDis = DatumGetFloat8(FunctionCall2Coll(procinfo, collation, aValue, bValue));

    if (!HnswUseIsoDistance(procinfo, enableLsg)) {
        return realDis;
    }

    return HnswGetIsoWeight(aValue, bValue) * realDis;
}

/*
 * Check if an element is closer to q than any element from R
 */
static bool CheckElementCloser(char *base, HnswCandidate *e, List *r, FmgrInfo *procinfo, Oid collation,
                               bool enableRabitQ, bool enableLsg)
{
    HnswElement eElement = (HnswElement)HnswPtrAccess(base, e->element);
    ListCell *lc2;

    foreach (lc2, r) {
        HnswCandidate *ri = (HnswCandidate *)lfirst(lc2);
        HnswElement riElement = (HnswElement)HnswPtrAccess(base, ri->element);
        float distance = HnswGetDistance(base, eElement, riElement, procinfo, collation, enableRabitQ, enableLsg);

        if (distance <= e->distance) {
            return false;
        }
    }

    return true;
}

/*
 * Algorithm 4 from paper
 */
static List *SelectNeighbors(char *base, List *c, int lm, int lc, FmgrInfo *procinfo, Oid collation, HnswElement e2,
                             HnswCandidate *newCandidate, HnswCandidate **pruned, bool sortCandidates,
                             bool enableRabitQ, bool enableLsg)
{
    List *r = NIL;
    List *w = list_copy(c);
    HnswCandidate **wd;
    int wdlen = 0;
    int wdoff = 0;
    HnswNeighborArray *neighbors = HnswGetNeighbors(base, e2, lc);
    bool mustCalculate = !neighbors->closerSet;
    List *added = NIL;
    bool removedAny = false;

    if (list_length(w) <= lm) {
        return w;
    }

    wd = (HnswCandidate **)palloc(sizeof(HnswCandidate *) * list_length(w));

    /* Ensure order of candidates is deterministic for closer caching */
    if (sortCandidates) {
        if (base == NULL) {
            list_sort(w, CompareCandidateDistances);
        } else {
            list_sort(w, CompareCandidateDistancesOffset);
        }
    }

    while (list_length(w) > 0 && list_length(r) < lm) {
        /* Assumes w is already ordered desc */
        HnswCandidate *e = (HnswCandidate *)linitial(w);

        w = list_delete_first(w);

        /* Use previous state of r and wd to skip work when possible */
        if (mustCalculate) {
            e->closer = CheckElementCloser(base, e, r, procinfo, collation, enableRabitQ, enableLsg);
        } else if (list_length(added) > 0) {
            /* Keep Valgrind happy for in-memory, parallel builds */
            if (base != NULL) {
                VALGRIND_MAKE_MEM_DEFINED(&e->closer, 1);
            }

            /*
             * If the current candidate was closer, we only need to compare it
             * with the other candidates that we have added.
             */
            if (e->closer) {
                e->closer = CheckElementCloser(base, e, added, procinfo, collation, enableRabitQ, enableLsg);

                if (!e->closer) {
                    removedAny = true;
                }
            } else {
                /*
                 * If we have removed any candidates from closer, a candidate
                 * that was not closer earlier might now be.
                 */
                if (removedAny) {
                    e->closer = CheckElementCloser(base, e, r, procinfo, collation, enableRabitQ, enableLsg);
                    if (e->closer) {
                        added = lappend(added, e);
                    }
                }
            }
        } else if (e == newCandidate) {
            e->closer = CheckElementCloser(base, e, r, procinfo, collation, enableRabitQ, enableLsg);
            if (e->closer) {
                added = lappend(added, e);
            }
        }

        /* Keep Valgrind happy for in-memory, parallel builds */
        if (base != NULL) {
            VALGRIND_MAKE_MEM_DEFINED(&e->closer, 1);
        }

        if (e->closer) {
            r = lappend(r, e);
        } else {
            wd[wdlen++] = e;
        }
    }

    /* Cached value can only be used in future if sorted deterministically */
    neighbors->closerSet = sortCandidates;

    /* Keep pruned connections */
    while (wdoff < wdlen && list_length(r) < lm) {
        r = lappend(r, wd[wdoff++]);
    }

    /* Return pruned for update connections */
    if (pruned != NULL) {
        if (wdoff < wdlen) {
            *pruned = wd[wdoff];
        } else {
            *pruned = (HnswCandidate *)linitial(w);
        }
    }

    return r;
}

/*
 * Add connections
 */
static void AddConnections(char *base, HnswElement element, List *neighbors, int lc)
{
    ListCell *lc2;
    HnswNeighborArray *a = HnswGetNeighbors(base, element, lc);

    foreach (lc2, neighbors)
        a->items[a->length++] = *((HnswCandidate *)lfirst(lc2));
}

/*
 * Update connections
 */
void HnswUpdateConnection(char *base, HnswElement element, HnswCandidate *hc, int lm, int lc, int *updateIdx,
                          Relation index, FmgrInfo *procinfo, Oid collation, bool enableRabitQ,
                          RabitqInsertOnDiskParams *rbqDiskParams, bool enableLsg)
{
    HnswElement hce = (HnswElement)HnswPtrAccess(base, hc->element);
    HnswNeighborArray *currentNeighbors = HnswGetNeighbors(base, hce, lc);
    HnswCandidate hc2;

    HnswPtrStore(base, hc2.element, element);
    hc2.distance = hc->distance;

    if (currentNeighbors->length < lm) {
        currentNeighbors->items[currentNeighbors->length++] = hc2;

        /* Track update */
        if (updateIdx != NULL) {
            *updateIdx = -2;
        }
    } else {
        /* Shrink connections */
        HnswCandidate *pruned = NULL;

        /* Load elements on insert */
        if (index != NULL) {
            Datum q = HnswGetValue(base, hce);

            for (int i = 0; i < currentNeighbors->length; i++) {
                HnswCandidate *hc3 = &currentNeighbors->items[i];
                HnswElement hc3Element = (HnswElement)HnswPtrAccess(base, hc3->element);
                bool vacuumVisibility = true;

                if (HnswPtrIsNull(base, hc3Element->value))
                    vacuumVisibility = HnswLoadElement(hc3Element, &hc3->distance, &q, index, procinfo, collation, true,
                                       NULL, enableRabitQ, NULL, rbqDiskParams, NULL, false, NULL, enableLsg);
                else
                    hc3->distance = GetCandidateDistance(base, hc3Element, q, procinfo, collation, enableRabitQ,
                                                         enableLsg);

                /* Prune element if being deleted */
                if (hc3Element->heaptidsLength == 0 || (enableRabitQ && !vacuumVisibility)) {
                    pruned = &currentNeighbors->items[i];
                    break;
                }
            }
        }

        if (pruned == NULL) {
            List *c = NIL;

            /* Add candidates */
            for (int i = 0; i < currentNeighbors->length; i++) {
                c = lappend(c, &currentNeighbors->items[i]);
            }
            c = lappend(c, &hc2);

            SelectNeighbors(base, c, lm, lc, procinfo, collation, hce, &hc2, &pruned, true, enableRabitQ, enableLsg);

            /* Should not happen */
            if (pruned == NULL)
                return;
        }

        /* Find and replace the pruned element */
        for (int i = 0; i < currentNeighbors->length; i++) {
            if (HnswPtrEqual(base, currentNeighbors->items[i].element, pruned->element)) {
                currentNeighbors->items[i] = hc2;

                /* Track update */
                if (updateIdx != NULL) {
                    *updateIdx = i;
                }

                break;
            }
        }
    }
}

/*
 * Remove elements being deleted or skipped
 */
static List *RemoveElements(char *base, List *w, HnswElement skipElement)
{
    ListCell *lc2;
    List *w2 = NIL;

    /* Ensure does not access heaptidsLength during in-memory build */
    pg_memory_barrier();

    foreach (lc2, w) {
        HnswCandidate *hc = (HnswCandidate *)lfirst(lc2);
        HnswElement hce = (HnswElement)HnswPtrAccess(base, hc->element);

        /* Skip self for vacuuming update */
        if (skipElement != NULL && hce->blkno == skipElement->blkno && hce->offno == skipElement->offno) {
            continue;
        }

        if (hce->heaptidsLength != 0) {
            w2 = lappend(w2, hc);
        }
    }

    return w2;
}

/*
 * Algorithm 1 from paper
 */
void HnswFindElementNeighbors(char *base, HnswElement element, HnswElement entryPoint, Relation index,
                              FmgrInfo *procinfo, Oid collation, int m, int efConstruction, bool existing,
                              bool enablePQ, PQParams *params, bool enableRabitQ,
                              RabitqInsertOnDiskParams *rbqDiskParams, bool enableLsg)
{
    List *ep;
    List *w;
    int level = element->level;
    int entryLevel;
    Datum q = HnswGetValue(base, element);
    HnswElement skipElement = existing ? element : NULL;

    if (enablePQ) {
        /* compute pq code */
        Size codesize = params->pqM * sizeof(uint8);
        uint8 *pqcode = (uint8*)palloc(codesize);
        if (ComputeVectorPQCode(DatumGetVector(q)->x, params, pqcode, codesize) != 0) {
            ereport(ERROR, (errmsg("failed to compute PQ vector code")));
        }
        Pointer codePtr = (Pointer)HnswPtrAccess(base, element->pqcodes);
        errno_t err = memcpy_s(codePtr, codesize, pqcode, codesize);
        securec_check(err, "\0", "\0");
    }

    /* No neighbors if no entry point */
    if (entryPoint == NULL)
        return;

    /* Get entry point and level */
    ep = list_make1(HnswEntryCandidate(base, entryPoint, q, index, procinfo, collation, true, enableRabitQ, NULL,
                                       rbqDiskParams, NULL, false, NULL, enableLsg));
    entryLevel = entryPoint->level;

    /* 1st phase: greedy search to insert level */
    for (int lc = entryLevel; lc >= level + 1; lc--) {
        w = HnswSearchLayer(base, q, ep, 1, lc, index, procinfo, collation, m, true, skipElement,
                            NULL, NULL, true, NULL, enableRabitQ, NULL, rbqDiskParams, false, NULL, false, NULL,
                            enableLsg);
        ep = w;
    }

    if (level > entryLevel) {
        level = entryLevel;
    }

    /* Add one for existing element */
    if (existing) {
        efConstruction++;
    }
    /* 2nd phase */
    for (int lc = level; lc >= 0; lc--) {
        int lm = HnswGetLayerM(m, lc);
        List *neighbors;
        List *lw;

        w = HnswSearchLayer(base, q, ep, efConstruction, lc, index, procinfo, collation, m, true, skipElement,
                            NULL, NULL, true, NULL, enableRabitQ, NULL, rbqDiskParams, false, NULL, false, NULL,
                            enableLsg);

        /* Elements being deleted or skipped can help with search */
        /* but should be removed before selecting neighbors */
        if (index != NULL)
            lw = RemoveElements(base, w, skipElement);
        else
            lw = w;

        /*
         * Candidates are sorted, but not deterministically. Could set
         * sortCandidates to true for in-memory builds to enable closer
         * caching, but there does not seem to be a difference in performance.
         */
        neighbors = SelectNeighbors(base, lw, lm, lc, procinfo, collation, element, NULL, NULL, false, enableRabitQ,
                                    enableLsg);

        AddConnections(base, element, neighbors, lc);

        ep = w;
    }
}

/*
* Get the info related to pqTable in metapage
*/
void HnswGetPQInfoFromMetaPage(Relation index, uint16 *pqTableNblk, uint32 *pqTableSize,
                               uint16 *pqDisTableNblk, uint32 *pqDisTableSize)
{
    Buffer buf;
    Page page;

    if (HnswIndexRelationSkipsPhysicalMetapage(index)) {
        if (pqTableNblk != NULL) {
            *pqTableNblk = 0;
        }
        if (pqTableSize != NULL) {
            *pqTableSize = 0;
        }
        if (pqDisTableNblk != NULL) {
            *pqDisTableNblk = 0;
        }
        if (pqDisTableSize != NULL) {
            *pqDisTableSize = 0;
        }
        return;
    }

    buf = ReadBuffer(index, HNSW_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);

    HnswMetaPage metap = HnswPageGetMeta(page);
    PG_TRY();
    {
        if (unlikely(metap->magicNumber != HNSW_MAGIC_NUMBER)) {
            elog(ERROR, "hnsw index is not valid");
        }
    }
    PG_CATCH();
    {
        UnlockReleaseBuffer(buf);
        PG_RE_THROW();
    }
    PG_END_TRY();

    if (pqTableNblk != NULL) {
        *pqTableNblk = metap->pqTableNblk;
    }
    if (pqTableSize != NULL) {
        *pqTableSize = metap->pqTableSize;
    }
    if (pqDisTableNblk != NULL) {
        *pqDisTableNblk = metap->pqDisTableNblk;
    }
    if (pqDisTableSize != NULL) {
        *pqDisTableSize = metap->pqDisTableSize;
    }

    UnlockReleaseBuffer(buf);
}
void HnswGetLsgInfoFromMetaPage(Relation index, uint32* lsgCodeBookSize, uint16* nBlks, uint32* lsgDim,
                                uint32* lsgSampleSize, bool* enableLsg)
{
    Buffer buf;
    Page page;

    if (HnswIndexRelationSkipsPhysicalMetapage(index)) {
        if (lsgCodeBookSize != NULL) {
            *lsgCodeBookSize = 0;
        }
        if (nBlks != NULL) {
            *nBlks = 0;
        }
        if (lsgDim != NULL) {
            *lsgDim = 0;
        }
        if (lsgSampleSize != NULL) {
            *lsgSampleSize = 0;
        }
        if (enableLsg != NULL) {
            *enableLsg = false;
        }
        return;
    }
    buf = ReadBuffer(index, HNSW_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);

    HnswMetaPage metap = HnswPageGetMeta(page);

    if (lsgCodeBookSize != NULL) {
        *lsgCodeBookSize = metap->lsgCodeBookSize;
    }
    if (nBlks != NULL) {
        *nBlks = metap->lsgSampleNblk;
    }
    if (lsgDim != NULL) {
        *lsgDim = metap->dimensions;
    }
    if (lsgSampleSize != NULL) {
        *lsgSampleSize = metap->lsgSampleSize;
    }
    if (enableLsg != NULL) {
        *enableLsg = metap->enableLsg;
    }
    UnlockReleaseBuffer(buf);
}

void InitPQParamsOnDisk(PQParams *params, Relation index, FmgrInfo *procinfo, int dim, bool *enablePQ, bool trymmap)
{
    const HnswTypeInfo *typeInfo = HnswGetTypeInfo(index);
    InitParamsMetaPage(index, params, enablePQ, trymmap);
    int pqMode = HNSW_PQMODE_DEFAULT;

    if (*enablePQ && !g_instance.pq_inited) {
        ereport(ERROR, (errmsg("the SQL involves operations related to HNSWPQ, "
                               "but this instance has not currently loaded the PQ dynamic library.")));
    }

    if (*enablePQ) {
        params->funcType = GetFunctionType(procinfo, HnswOptionalProcInfo(index, HNSW_NORM_PROC));
        params->dim = dim;
        Size subItemsize = typeInfo->itemSize(dim / params->pqM);
        params->subItemSize = MAXALIGN(subItemsize);
        /* Now save pqTable and pqDistanceTable in the relcache entry. */
        if (index->pqTable == NULL) {
            MemoryContext oldcxt = MemoryContextSwitchTo(index->rd_indexcxt);
            index->pqTable = LoadPQtable(index);
            (void)MemoryContextSwitchTo(oldcxt);
        }
        if (index->pqDistanceTable == NULL && pqMode == HNSW_PQMODE_SDC) {
            MemoryContext oldcxt = MemoryContextSwitchTo(index->rd_indexcxt);
            index->pqDistanceTable = LoadPQDisTable(index);
            (void)MemoryContextSwitchTo(oldcxt);
        }
        params->pqTable = index->pqTable;
    } else {
        params->pqTable = NULL;
    }

}

void HnswInitDefaultRbqMetaPageInfo(HnswRbqMetaPageInfo *info)
{
    info->enableRabitQ = false;
    info->useFHT = false;
    info->reOffset = 0;
    info->reType = SQ8;
    info->matrixNblk = 0;
    info->matrixSize = 0;
    info->otherNblk = 0;
    info->otherSize = 0;
    info->rbqDelayState = RBQ_BUILD_NORMAL;
    info->rbqInsertRows = 0;
}

static void HnswLoadRbqMetaPageInfoFromPage(HnswMetaPage metap, HnswRbqMetaPageInfo *info)
{
    info->enableRabitQ = metap->enableRabitQ;
    info->useFHT = metap->useFHT;
    info->reOffset = metap->reOffset;
    info->reType = metap->reType;
    info->matrixNblk = metap->matrixNblk;
    info->matrixSize = metap->matrixSize;
    info->otherNblk = metap->otherNblk;
    info->otherSize = metap->otherSize;
    info->rbqDelayState = metap->rbqDelayState;
    info->rbqInsertRows = metap->rbqInsertRows;
}

static void HnswReadRbqMetaPageInfoFromRelation(Relation index, HnswRbqMetaPageInfo *info)
{
    Buffer buf;
    Page page;
    HnswMetaPage metap;

    HnswInitDefaultRbqMetaPageInfo(info);

    buf = ReadBuffer(index, HNSW_METAPAGE_BLKNO);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    page = BufferGetPage(buf);
    metap = HnswPageGetMeta(page);
    if (unlikely(metap->magicNumber != HNSW_MAGIC_NUMBER)) {
        UnlockReleaseBuffer(buf);
        elog(ERROR, "hnsw index is not valid");
    }
    HnswLoadRbqMetaPageInfoFromPage(metap, info);
    UnlockReleaseBuffer(buf);
}

static bool HnswPartitionIndexRbqDelayStateIsDelay(Relation indexRel)
{
    HnswRbqMetaPageInfo info;

    HnswReadRbqMetaPageInfoFromRelation(indexRel, &info);
    return info.rbqDelayState == RBQ_BUILD_DELAY;
}

static int HnswAggregateLocalIndexRbqDelayState(Relation parentIndex)
{
    List *partOids = indexGetPartitionOidList(parentIndex);
    ListCell *cell = NULL;

    foreach (cell, partOids) {
        Oid partOid = lfirst_oid(cell);
        Partition part = partitionOpen(parentIndex, partOid, AccessShareLock);

        if (PartitionHasSubpartition(part)) {
            Relation level1IndexRel = partitionGetRelation(parentIndex, part);
            List *subPartTuples = searchPgPartitionByParentId(PART_OBJ_TYPE_INDEX_PARTITION, partOid);
            ListCell *subCell = NULL;

            foreach (subCell, subPartTuples) {
                Oid subPartOid = HeapTupleGetOid((HeapTuple)lfirst(subCell));
                Partition subPart = partitionOpen(level1IndexRel, subPartOid, AccessShareLock);
                Relation subIndexRel = partitionGetRelation(level1IndexRel, subPart);

                if (HnswPartitionIndexRbqDelayStateIsDelay(subIndexRel)) {
                    releaseDummyRelation(&subIndexRel);
                    partitionClose(level1IndexRel, subPart, AccessShareLock);
                    freePartList(subPartTuples);
                    releaseDummyRelation(&level1IndexRel);
                    partitionClose(parentIndex, part, AccessShareLock);
                    list_free(partOids);
                    return RBQ_BUILD_DELAY;
                }
                releaseDummyRelation(&subIndexRel);
                partitionClose(level1IndexRel, subPart, AccessShareLock);
            }
            freePartList(subPartTuples);
            releaseDummyRelation(&level1IndexRel);
        } else {
            Relation partIndexRel = partitionGetRelation(parentIndex, part);

            if (HnswPartitionIndexRbqDelayStateIsDelay(partIndexRel)) {
                releaseDummyRelation(&partIndexRel);
                partitionClose(parentIndex, part, AccessShareLock);
                list_free(partOids);
                return RBQ_BUILD_DELAY;
            }
            releaseDummyRelation(&partIndexRel);
        }
        partitionClose(parentIndex, part, AccessShareLock);
    }

    list_free(partOids);
    return RBQ_BUILD_NORMAL;
}

void HnswGetRbqMetaPageInfo(Relation index, HnswRbqMetaPageInfo *info)
{
    HnswInitDefaultRbqMetaPageInfo(info);

    if (HnswIndexRelationSkipsPhysicalMetapage(index)) {
        info->rbqDelayState = HnswAggregateLocalIndexRbqDelayState(index);
        return;
    }

    HnswReadRbqMetaPageInfoFromRelation(index, info);
}

void* LoadRbq(Relation index, uint16 startBlkNo, uint16 nblk, uint32 size)
{
    Buffer buf;
    Page page;
    uint32 curFlushSize;
    void *rbq = (void *)palloc0(size);

    for (uint16 i = 0; i < nblk; i++) {
        curFlushSize = (i == nblk - 1) ? (size - i * CHUNK_STORAGE_SIZE) : CHUNK_STORAGE_SIZE;
        buf = ReadBuffer(index, startBlkNo + i);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        page = BufferGetPage(buf);
        errno_t err = memcpy_s((char *)rbq + i * CHUNK_STORAGE_SIZE, curFlushSize,
                               PageGetContents(page), curFlushSize);
        securec_check(err, "\0", "\0");
        UnlockReleaseBuffer(buf);
    }
    return rbq;
}

RabitQConfig *InitRbqConfigOnDisk(Relation index, bool *enableRabitQ, float **centroid, int dim)
{
    HnswRbqMetaPageInfo rbqInfo;

    HnswGetRbqMetaPageInfo(index, &rbqInfo);
    if (enableRabitQ != NULL) {
        *enableRabitQ = rbqInfo.enableRabitQ;
    }

    if (!rbqInfo.enableRabitQ) {
        return NULL;
    }
    if (index->rbqMatrix == NULL) {
        MemoryContext oldcxt = MemoryContextSwitchTo(index->rd_indexcxt);
        void *rbq = LoadRbq(index, HNSW_CHUNK_START_BLKNO, rbqInfo.matrixNblk, rbqInfo.matrixSize);
        if (rbqInfo.useFHT) {
            FastRotation *fr = FhtDeserialize(rbq);
            index->rbqMatrix = (void *)fr;
            pfree(rbq);
        } else {
            index->rbqMatrix = rbq;
        }
        (void)MemoryContextSwitchTo(oldcxt);
    }
    if (index->rbqOther == NULL) {
        MemoryContext oldcxt = MemoryContextSwitchTo(index->rd_indexcxt);
        index->rbqOther = (float *)LoadRbq(index, HNSW_CHUNK_START_BLKNO + rbqInfo.matrixNblk,
                          rbqInfo.otherNblk, rbqInfo.otherSize);
        (void)MemoryContextSwitchTo(oldcxt);
    }
 
    RabitQConfig *rbqConfig = (RabitQConfig *)palloc(sizeof(RabitQConfig));
    rbqConfig->FHT = rbqInfo.useFHT;
    rbqConfig->reOffset = rbqInfo.reOffset;
    rbqConfig->reType = rbqInfo.reType;
    if (rbqInfo.reType == SQ8) {
        rbqConfig->sq = (ScalarQuantizer *)palloc(sizeof(ScalarQuantizer));
        rbqConfig->sq->dim = dim;
        rbqConfig->sq->trained = index->rbqOther + dim;
        rbqConfig->sq->decodeVec = InitVector(dim);
    } else {
        rbqConfig->sq = NULL;
    }
    VectorTransform *vtrans = (VectorTransform *)palloc(sizeof(VectorTransform));
    rbqConfig->vtrans = vtrans;
    vtrans->dim = dim;
    if (rbqInfo.useFHT) {
        vtrans->type = FAST_HTRANSFORM;
        vtrans->fastRotation = (FastRotation *)index->rbqMatrix;
    } else {
        vtrans->type = RANDOM_ORTHOGONAL;
        vtrans->matrix = (float *)index->rbqMatrix;
    }
    *centroid = index->rbqOther;
    return rbqConfig;
}

void HnswComputeVectorRBQCode(HnswElement element, Vector *transformedVec, float *centroid, int funcType, char *base)
{
    RabitqVector *rbqVec = (RabitqVector *)HnswPtrAccess(base, element->rbqcodes);
    ComputeVectorRBQCode(transformedVec->dim, transformedVec->x, rbqVec, centroid, funcType);
}

void InitLsgSamplesOnDisk(Relation index, FmgrInfo *procinfo, LsgCalculator** LocScalingParam, bool *enableLsg)
{
    uint32 lsgStartNblk;
    uint32 codeBookSize;
    uint16 nBlks;
    uint32 dim;
    uint32 sampleSize;
    uint32 curFlushSize;
    Buffer buf;
    Page page;

    HnswGetLsgInfoFromMetaPage(index, &codeBookSize, &nBlks, &dim, &sampleSize, enableLsg);

    if (*enableLsg) {
        if (index->sampleVec == NULL) {
            MemoryContext oldcxt = MemoryContextSwitchTo(index->rd_indexcxt);
            index->sampleVec = (float*)palloc0(codeBookSize);
            for (int16 i = 0; i < nBlks; i++) {
                curFlushSize = (i == nBlks - 1) ? (codeBookSize - i * LSGSAMPLE_STORAGE_SIZE) : LSGSAMPLE_STORAGE_SIZE;
                buf = ReadBuffer(index, HNSW_LSG_SAMPLE_START_BLKNO + i);
                LockBuffer(buf, BUFFER_LOCK_SHARE);
                page = BufferGetPage(buf);
                errno_t err = memcpy_s((char*)index->sampleVec, curFlushSize, PageGetContents(page), curFlushSize);
                securec_check(err, "\0", "\0");
                UnlockReleaseBuffer(buf);
            }
            (void)MemoryContextSwitchTo(oldcxt);
        }
        *LocScalingParam = (LsgCalculator*)palloc0(sizeof(LsgCalculator));
        InitScalingParam(*LocScalingParam, sampleSize, dim, index->sampleVec,
                         GetLsgfunctionType(procinfo, HnswOptionalProcInfo(index, HNSW_NORM_PROC)),
                         HnswGetLsgDegree(index), HnswGetLsgAlpha(index));
    }
    return;
}

static void SparsevecCheckValue(Pointer v)
{
    SparseVector *vec = (SparseVector *)v;

    if (vec->nnz > HNSW_MAX_NNZ) {
        elog(ERROR, "sparsevec cannot have more than %d non-zero elements for hnsw index", HNSW_MAX_NNZ);
    }
}

/*
 * Get type info
 */
const HnswTypeInfo *HnswGetTypeInfo(Relation index)
{
    FmgrInfo *procinfo = HnswOptionalProcInfo(index, HNSW_TYPE_INFO_PROC);

    if (procinfo == NULL) {
        static const HnswTypeInfo typeInfo = {
            .maxDimensions = HNSW_MAX_DIM, .supportPQ = true, .supportRabitQ = true,
            .itemSize = VectorItemSize, .normalize = l2_normalize, .checkValue = NULL};
        return (&typeInfo);
    } else {
        return (const HnswTypeInfo *)DatumGetPointer(OidFunctionCall0Coll(procinfo->fn_oid, InvalidOid));
    }
}

PGDLLEXPORT PG_FUNCTION_INFO_V1(hnsw_halfvec_support);
Datum hnsw_halfvec_support(PG_FUNCTION_ARGS)
{
    static const HnswTypeInfo typeInfo = {
        .maxDimensions = HNSW_MAX_DIM * 2, .supportPQ = false, .supportRabitQ = true,
        .itemSize = HalfvecItemSize, .normalize = halfvec_l2_normalize, .checkValue = NULL};

    PG_RETURN_POINTER(&typeInfo);
};

PGDLLEXPORT PG_FUNCTION_INFO_V1(hnsw_bit_support);
Datum hnsw_bit_support(PG_FUNCTION_ARGS)
{
    static const HnswTypeInfo typeInfo = {.maxDimensions = HNSW_MAX_DIM * 32, .supportPQ = false,
                                          .supportRabitQ = false, .itemSize = BitItemSize,
                                          .normalize = NULL, .checkValue = NULL};

    PG_RETURN_POINTER(&typeInfo);
};

PGDLLEXPORT PG_FUNCTION_INFO_V1(hnsw_sparsevec_support);
Datum hnsw_sparsevec_support(PG_FUNCTION_ARGS)
{
    static const HnswTypeInfo typeInfo = {
        .maxDimensions = SPARSEVEC_MAX_DIM, .supportPQ = false, .supportRabitQ = false,
        .itemSize = NULL, .normalize = sparsevec_l2_normalize, .checkValue = SparsevecCheckValue};

    PG_RETURN_POINTER(&typeInfo);
};
