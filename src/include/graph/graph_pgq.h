/*-------------------------------------------------------------------------
 * graph_pgq.h
 *    Thread-safe direct planner/executor/EXPLAIN entry points for SQL/PGQ
 *    GraphExpand (Ustore + UBTree RCR/PCR). Zero AGE code.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_PGQ_H
#define GRAPH_PGQ_H

#include "commands/explain.h"
#include "nodes/execnodes.h"
#include "nodes/plannodes.h"
#include "nodes/relation.h"
#include "nodes/params.h"

/* Direct planner & optimizer entry points (per-session state in u_sess->opt_cxt.graph_opt_cxt) */
extern PlannedStmt *standard_planner_core(Query *parse, int cursorOptions, ParamListInfo boundParams);
extern PlannedStmt *GgcRoutePlanner(Query *parse, int cursorOptions, ParamListInfo boundParams);
extern RelOptInfo *GgcRouteGraphJoinSearch(PlannerInfo *root, int levels_needed, List *initial_rels);
extern void GgcSetJoinPathlist(PlannerInfo *root, RelOptInfo *joinrel,
                               RelOptInfo *outerrel, RelOptInfo *innerrel,
                               JoinType jointype, JoinPathExtraData *extra);
extern bool GgcRouteIndexAllowed(Oid relation_oid, Oid index_oid, Oid access_method_oid);
extern bool GgcRouteKeepSubqueryBoundary(PlannerInfo *root, Query *subquery);
extern void GgcGraphJoinRows(PlannerInfo *root, RelOptInfo *rel, SpecialJoinInfo *sjinfo);
extern bool GgcGraphSelectDistinctPath(PlannerInfo *root, Path *cheapest_path,
                                       Path **replacement_path);
extern void GgcRouteExplain(PlannedStmt *stmt, ExplainState *es);

/* Native GraphExpand plan/exec/explain callbacks invoked by nodeGraphExpand.cpp */
extern GraphExpand *GgcPlanGraphExpand(PlannerInfo *root, RelOptInfo *rel,
                                       GraphExpandPath *best_path, List *tlist,
                                       List *clauses, List *graph_plans);
extern void GgcInitGraphExpandState(GraphExpandState *state, GraphExpand *node,
                                    EState *estate, int eflags);
extern TupleTableSlot *GgcExecGraphExpand(GraphExpandState *state);
extern void GgcEndGraphExpand(GraphExpandState *state);
extern void GgcReScanGraphExpand(GraphExpandState *state);
extern void GgcExplainGraphExpand(GraphExpandState *state, List *ancestors, ExplainState *es);

/* Native GraphExpand stage plan builder (in createplan.cpp) */
extern List *create_graph_stage_plans(PlannerInfo *root, List *paths, List **stage_params);

#endif /* GRAPH_PGQ_H */
