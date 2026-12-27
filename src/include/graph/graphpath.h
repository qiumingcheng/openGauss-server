/*-------------------------------------------------------------------------
 * graphpath.h
 *    Admission and construction contract for native GraphExpandPaths.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPHPATH_H
#define GRAPHPATH_H

#include "nodes/plannodes.h"
#include "nodes/relation.h"
#include "graph/graphstats.h"

extern bool GgcGraphKeepSubqueryBoundary(PlannerInfo *root, Query *subquery);
extern bool GgcGraphKeepVariableBindings(PlannerInfo *root);

typedef struct GgcGraphPathRequest
{
    PlannerInfo *root;
    RelOptInfo *joinrel;
    JoinType    jointype;
    SpecialJoinInfo *sjinfo;

    Relids      covered_relids;
    List       *available_quals;
    List       *consumed_quals;
    Relids      required_outer;

    Path       *anchor_path;
    Path       *ppi_outer_path;
    Path       *ppi_inner_path;

    GgcGraphEstimateRequest estimate;
    bool        has_anchor_key;
    int64       anchor_key;
    List       *graph_private;
    int         kind; /* GraphExpandKind */
} GgcGraphPathRequest;

typedef enum GgcGraphPathRejectReason
{
    GGC_GRAPH_PATH_ACCEPTED = 0,
    GGC_GRAPH_PATH_NOT_INNER_JOIN,
    GGC_GRAPH_PATH_RELIDS_MISMATCH,
    GGC_GRAPH_PATH_QUALS_MISMATCH,
    GGC_GRAPH_PATH_PARAMETERIZATION_MISMATCH,
    GGC_GRAPH_PATH_INVALID_CHILD,
    GGC_GRAPH_PATH_INVALID_ESTIMATE
} GgcGraphPathRejectReason;

typedef struct GgcGraphPathResult
{
    GraphExpandPath *path;
    GgcGraphPathCost cost;
    GgcGraphPathRejectReason reject_reason;
} GgcGraphPathResult;

extern bool GgcCreateGraphPath(const GgcGraphPathRequest *request,
                               MemoryContext planner_context,
                               GgcGraphPathResult *result);
extern const char *GgcGraphPathRejectReasonName(GgcGraphPathRejectReason reason);

#endif /* GRAPHPATH_H */
