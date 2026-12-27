/*-------------------------------------------------------------------------
 *
 * nodeGraphExpand.cpp
 *    Native GraphExpand plan creation, execution dispatch, and EXPLAIN
 *    wired to ported PG19 graph_pgq / graph_fixed / graph_meet engines
 *    backed by Ustore + UBTree (RCR & PCR). Zero AGE code.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "executor/executor.h"
#include "graph/graph_compat.h"
#include "graph/graph_pgq.h"
#include "graph/nodeGraphExpand.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"

GraphExpand *
create_graphexpand_plan(PlannerInfo *root, GraphExpandPath *best_path,
                        List *tlist, List *scan_clauses, List *graph_plans)
{
    GraphExpand *plan;

    plan = GgcPlanGraphExpand(root, best_path->path.parent, best_path,
                              tlist, scan_clauses, graph_plans);
    plan->scan.plan.startup_cost = best_path->path.startup_cost;
    plan->scan.plan.total_cost = best_path->path.total_cost;
    plan->scan.plan.plan_rows = best_path->path.rows;
    plan->scan.plan.plan_width = best_path->path.parent ? best_path->path.parent->reltarget->width : 0;
    plan->scan.plan.dop = best_path->path.dop;
    if (plan->graph_relids == NULL && best_path->path.parent != NULL) {
        plan->graph_relids = best_path->path.parent->relids;
    }
    plan->graph_oid = best_path->graph_oid;
    plan->hop_count = best_path->hop_count;
    plan->meet_position = best_path->meet_position;
    plan->key_only_meet = best_path->key_only_meet;
    plan->distinct_endpoints = best_path->distinct_endpoints;
    plan->fixed_point_stop = best_path->fixed_point_stop;

    if (OidIsValid(best_path->graph_oid)) {
        root->glob->relationOids = list_append_unique_oid(root->glob->relationOids,
                                                          best_path->graph_oid);
    }

    return plan;
}

GraphExpandState *
ExecInitGraphExpand(GraphExpand *node, EState *estate, int eflags)
{
    GraphExpandState *state = makeNode(GraphExpandState);

    state->ss.ps.plan = (Plan *) node;
    state->ss.ps.state = estate;
    state->ss.ps.ExecProcNode = ExecGraphExpand;
    state->flags = node->flags;
    state->graph_state = NULL;
    state->graph_ps = NIL;

    ExecAssignExprContext(estate, &state->ss.ps);

    if (estate->es_is_flt_frame) {
        state->ss.ps.qual = (List *) ExecInitQualByFlatten(node->scan.plan.qual, (PlanState *) state);
    } else {
        state->ss.ps.targetlist =
            (List *) ExecInitExpr((Expr *) node->scan.plan.targetlist, (PlanState *) state);
        state->ss.ps.qual =
            (List *) ExecInitExprByRecursion((Expr *) node->scan.plan.qual, (PlanState *) state);
    }

    ExecInitScanTupleSlot(estate, &state->ss);
    ExecInitResultTupleSlot(estate, &state->ss.ps);

    GgcInitGraphExpandState(state, node, estate, eflags);

    return state;
}

TupleTableSlot *
ExecGraphExpand(PlanState *pstate)
{
    GraphExpandState *state = castNode(GraphExpandState, pstate);

    return GgcExecGraphExpand(state);
}

void
ExecEndGraphExpand(GraphExpandState *node)
{
    if (node->graph_state != NULL) {
        GgcEndGraphExpand(node);
    }

    ExecFreeExprContext(&node->ss.ps);
    ExecClearTuple(node->ss.ps.ps_ResultTupleSlot);
    ExecClearTuple(node->ss.ss_ScanTupleSlot);
}

void
ExecReScanGraphExpand(GraphExpandState *node)
{
    if (node->graph_state != NULL) {
        GgcReScanGraphExpand(node);
    }
    ExecScanReScan(&node->ss);
}

void
ExplainGraphExpand(GraphExpandState *node, List *ancestors, ExplainState *es)
{
    if (node->graph_state != NULL) {
        GgcExplainGraphExpand(node, ancestors, es);
    }
}
