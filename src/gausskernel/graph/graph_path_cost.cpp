/*-------------------------------------------------------------------------
 * graph_path_cost.c
 *    Price graph path functions and choose legal batch access strategies.
 *
 * The planner can inspect constant arguments but must not open arbitrary
 * graph tables on behalf of a function call. Use actual fanout only after
 * the executor has checked permissions and bound visible graph elements.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "graph/graph_compat.h"

#include <math.h>

#include "catalog/pg_type.h"
#include "graph/graph_path_cost.h"
#include "graph/graph_traverse_qual.h"
#include "nodes/nodeFuncs.h"

#include "optimizer/clauses.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/fmgrtab.h"

void
GgcBatchEstimate(GgcTraverseRequest *r, GgcBatchCost *cost)
{
	GgcSearchDir reverse = r->direction == GGC_DIR_OUT ? GGC_DIR_IN :
		r->direction == GGC_DIR_IN ? GGC_DIR_OUT : GGC_DIR_BOTH;

	GgcTraverseEstimate(r->store, r->direction, &cost->vertices, &cost->edges,
						&cost->forward, &cost->backward);
	cost->vertices = Max(cost->vertices, 1.0);
	cost->edges = Max(cost->edges, 1.0);
	cost->forward_index = GgcTraverseIndexed(r->store, r->direction);
	cost->backward_index = GgcTraverseIndexed(r->store, reverse);
}

/* Cap the estimation loop, never the actual traversal. For a typical
 * shortest path, saturation at |V| is an upper bound on the merged frontier.
 * A history-sensitive search can cost more, so this remains an estimate. */
static double
search_work(const GgcBatchCost *cost, double fanout, int depth, bool indexed)
{
	double		total = 0;
	double		frontier = 1.0;
	double		probe = indexed ? u_sess->attr.attr_sql.random_page_cost + u_sess->attr.attr_sql.cpu_index_tuple_cost :
		u_sess->attr.attr_sql.seq_page_cost + cost->edges * u_sess->attr.attr_sql.cpu_tuple_cost;

	for (int i = 0; i < Min(depth, 32); i++)
	{
		total += frontier * (probe + fanout * u_sess->attr.attr_sql.cpu_tuple_cost);
		frontier = Min(cost->vertices, frontier * fanout);
	}
	return total;
}

GgcBatchRoute
GgcBatchChoose(const GgcTraverseRequest *r, const GgcBatchCost *cost,
			   int starts, int targets, bool allow_reverse)
{
	double		f = Max(cost->forward, 0.0);
	double		b = Max(cost->backward, 0.0);
	double		growth = Max(2.0, sqrt(f * b));
	int			depth = Max(1, (int) ceil(log(cost->vertices) / log(growth)));
	double		best;
	GgcBatchRoute choice = GGC_BATCH_FORWARD;

	Assert(starts > 0 && targets > 0);
	if (r->kind == GGC_SEARCH_PATHS && r->max_depth >= 0)
		depth = r->max_depth;
	else
	{
		depth = Max(depth, r->min_depth);
		if (r->max_depth >= 0)
			depth = Min(depth, r->max_depth);
	}
	best = starts * search_work(cost, f, depth, cost->forward_index);
	if (allow_reverse)
	{
		double		back = targets * search_work(cost, b, depth, cost->backward_index);

		if (back < best)
		{
			choice = GGC_BATCH_REVERSE;
			best = back;
		}
	}
	/* Grouping avoids repeated expansion. Point pairs can instead stop
	 * at a meeting vertex, but only for selectors supported on both sides.
	 * One extra probe per pair models the cost of initializing both fronts. */
	if (r->kind != GGC_SEARCH_PATHS && r->min_depth <= 1 && r->k == 1 &&
		cost->forward_index && cost->backward_index && depth >= 2)
	{
		double		left = search_work(cost, f, (depth + 1) / 2, true);
		double		right = search_work(cost, b, depth / 2, true);
		double		pairs = (double) starts * targets * (left + right + u_sess->attr.attr_sql.random_page_cost);

		if (pairs < best)
			choice = GGC_BATCH_PAIRS;
	}
	return choice;
}

/*
 * openGauss does not expose SupportRequestRows / SupportRequestCost planner
 * support callbacks; runtime batch estimation still uses GgcBatchEstimate and
 * GgcBatchChoose above.
 */
Datum
pg_graph_paths_support(PG_FUNCTION_ARGS)
{
	(void) fcinfo;
	PG_RETURN_POINTER(NULL);
}
