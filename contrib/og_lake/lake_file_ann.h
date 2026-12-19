/* File ANN candidates, never final SQL rows or cached public distances. */
#ifndef OG_LAKE_FILE_ANN_H
#define OG_LAKE_FILE_ANN_H
#include "postgres.h"
#include "lake_ann_format.h"
#include "access/skey.h"
#include "access/datavec/diskannqueryfilter.h"
#include "nodes/bitmapset.h"

/* A fixed native scalar comparison, evaluated over the original source
 * column. The mask is physical file positions, never logical row IDs. */
struct LakeAnnScalarQual {AttrNumber column;ScanKeyData key;};
enum LakeAnnScalarKind {LAKE_ANN_SCALAR_LEAF=1,LAKE_ANN_SCALAR_AND=2,
    LAKE_ANN_SCALAR_OR=3,LAKE_ANN_SCALAR_NOT=4};
#define LAKE_ANN_SCALAR_MAX_LEAVES 16
#define LAKE_ANN_SCALAR_MAX_NODES 64
#define LAKE_ANN_SCALAR_MAX_DEPTH 16
#define LAKE_ANN_SCALAR_MAX_ARRAY 65536

static inline uint32 LakeAnnFilterBeam(uint32 limit, int probes)
{
    return Min(1000U, Max(limit, (uint32)Max(1, probes)));
}
/* Runtime-only tree; plans serialize validated metadata and native RHS Exprs.
 * Array leaves use SK_SEARCHARRAY and an equality ScanKey with element subtype.
 * All leaves bind the same source position domain and parameter epoch. */
struct LakeAnnScalarExpr {
    int kind;
    int filter_mode; /* Only the root carries the planned DiskAnnFilterPlanMode. */
    int child_count;
    LakeAnnScalarExpr** children;
    LakeAnnScalarQual leaf;
};
struct LakeAnnFilterCounts {
    uint64 pre_rows;
    uint64 in_probes;
    uint64 post_rows;
};
struct LakeAnnFileMask {
    Bitmapset* positions;
    uint32 count;
    bool (*probe)(const void*, int);
    const void* probe_context;
    uint64* probe_calls;
};
static inline bool LakeAnnFileAdmits(const LakeAnnFileMask* filter, int position)
{
    if(filter->probe){
        ++*filter->probe_calls;
        return filter->probe(filter->probe_context,position);
    }
    return bms_is_member(position,filter->positions);
}

struct LakeFileAnnCandidate {
    OgLakeAnnAddress address;
    uint32 node_id;
    float internal_distance;
};
struct LakeFileAnnCandidates {
    uint32 count;
    uint32 visited_candidates;
    bool budget_exhausted;
    bool pq_used;
    LakeFileAnnCandidate* rows;
};
/* Borrow a verified same-version graph reader. Caller owns reader close and
 * original-column fetching, source-version/row/birth/delete checks, dedup,
 * scalar predicates, uncovered-source scan and global SQL distance rerank.
 * beam controls the existing DiskANN frontier, not a row visibility limit.
 * The result is allocated in the caller's current native memory context. */
struct LakePqInput;
struct LakeAnnRescanEntry;
extern LakeFileAnnCandidates* LakeSearchAnnFile(OgLakeAnnReader*,Datum query,uint32 beam,
    const LakeAnnFileMask* mask = NULL,const LakePqInput* pq = NULL,LakeAnnRescanEntry* cached = NULL);
#endif
