/*-------------------------------------------------------------------------
 *
 * nodeGraphExpand.cpp
 *    Native GraphExpand plan creation, execution dispatch, and EXPLAIN
 *    skeleton (extended in P3/P4 with ported PG19 graph_pgq / graph_fixed /
 *    graph_meet engines backed by Ustore + UBTree).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "executor/executor.h"
#include "graph/nodeGraphExpand.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"

GraphExpand *
create_graphexpand_plan(PlannerInfo *root, GraphExpandPath *best_path,
                        List *tlist, List *scan_clauses, List *graph_plans)
{
    GraphExpand *plan = makeNode(GraphExpand);

    plan->scan.plan.targetlist = tlist;
    plan->scan.plan.qual = extract_actual_clauses(scan_clauses, false);
    plan->scan.plan.startup_cost = best_path->path.startup_cost;
    plan->scan.plan.total_cost = best_path->path.total_cost;
    plan->scan.plan.plan_rows = best_path->path.rows;
    plan->scan.plan.plan_width = best_path->path.parent ? best_path->path.parent->reltarget->width : 0;
    plan->scan.scanrelid = best_path->scanrelid;
    plan->flags = best_path->flags;
    plan->kind = best_path->kind;
    plan->graph_oid = best_path->graph_oid;
    plan->hop_count = best_path->hop_count;
    plan->meet_position = best_path->meet_position;
    plan->key_only_meet = best_path->key_only_meet;
    plan->distinct_endpoints = best_path->distinct_endpoints;
    plan->fixed_point_stop = best_path->fixed_point_stop;
    plan->graph_plans = graph_plans;
    plan->graph_private = (List *) copyObject(best_path->graph_private);

    if (OidIsValid(best_path->graph_oid)) {
        root->glob->relationOids = lappend_oid(root->glob->relationOids, best_path->graph_oid);
    }

    return plan;
}

GraphExpandState *
ExecInitGraphExpand(GraphExpand *node, EState *estate, int eflags)
{
    GraphExpandState *state = makeNode(GraphExpandState);
    ListCell *lc;

    state->ss.ps.plan = (Plan *) node;
    state->ss.ps.state = estate;
    state->ss.ps.ExecProcNode = ExecGraphExpand;
    state->flags = node->flags;
    state->graph_state = NULL;

    ExecAssignExprContext(estate, &state->ss.ps);
    ExecInitResultTupleSlot(estate, &state->ss.ps);
    ExecInitScanTupleSlot(estate, &state->ss);

    state->ss.ps.targetlist = (List *) ExecInitExprByRecursion((Expr *) node->scan.plan.targetlist, (PlanState *) state);
    state->ss.ps.qual = (List *) ExecInitExprByRecursion((Expr *) node->scan.plan.qual, (PlanState *) state);

    if (node->graph_scan_tlist != NIL) {
        TupleDesc scan_tupdesc = ExecTypeFromTL(node->graph_scan_tlist, false);
        ExecAssignScanType(&state->ss, scan_tupdesc);
    }

    ExecAssignResultTypeFromTL(&state->ss.ps);
    ExecAssignScanProjectionInfo(&state->ss);

    foreach (lc, node->graph_plans) {
        Plan *subplan = (Plan *) lfirst(lc);
        state->graph_ps = lappend(state->graph_ps, ExecInitNode(subplan, estate, eflags));
    }

    return state;
}

TupleTableSlot *
ExecGraphExpand(PlanState *pstate)
{
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("GraphExpand execution engine not yet enabled in P2 skeleton")));
    return NULL;
}

void
ExecEndGraphExpand(GraphExpandState *node)
{
    ListCell *lc;

    foreach (lc, node->graph_ps) {
        ExecEndNode((PlanState *) lfirst(lc));
    }
    ExecFreeExprContext(&node->ss.ps);
    ExecClearTuple(node->ss.ps.ps_ResultTupleSlot);
    ExecClearTuple(node->ss.ss_ScanTupleSlot);
}

void
ExecReScanGraphExpand(GraphExpandState *node)
{
    ListCell *lc;

    foreach (lc, node->graph_ps) {
        PlanState *subps = (PlanState *) lfirst(lc);
        if (subps->chgParam == NULL) {
            ExecReScan(subps);
        }
    }
    ExecScanReScan(&node->ss);
}

void
ExplainGraphExpand(GraphExpandState *node, List *ancestors, ExplainState *es)
{
    GraphExpand *plan = (GraphExpand *) node->ss.ps.plan;

    if (plan->hop_count > 0) {
        ExplainPropertyInteger("Graph Hops", plan->hop_count, es);
    }
}
