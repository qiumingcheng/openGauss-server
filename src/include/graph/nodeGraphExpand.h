/*-------------------------------------------------------------------------
 *
 * nodeGraphExpand.h
 *    Native GraphExpand plan/execution/EXPLAIN interface for openGauss
 *    Ustore + UBTree multi-hop graph execution.
 *
 *-------------------------------------------------------------------------
 */
#ifndef NODEGRAPHEXPAND_H
#define NODEGRAPHEXPAND_H

#include "commands/explain.h"
#include "nodes/execnodes.h"
#include "nodes/plannodes.h"
#include "nodes/relation.h"

extern GraphExpand *create_graphexpand_plan(PlannerInfo *root, GraphExpandPath *best_path,
                                            List *tlist, List *scan_clauses, List *graph_plans);
extern GraphExpandState *ExecInitGraphExpand(GraphExpand *node, EState *estate, int eflags);
extern TupleTableSlot *ExecGraphExpand(PlanState *pstate);
extern void ExecEndGraphExpand(GraphExpandState *node);
extern void ExecReScanGraphExpand(GraphExpandState *node);
extern void ExplainGraphExpand(GraphExpandState *node, List *ancestors, ExplainState *es);

#endif /* NODEGRAPHEXPAND_H */
