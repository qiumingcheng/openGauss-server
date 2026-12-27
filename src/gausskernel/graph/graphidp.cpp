/*-------------------------------------------------------------------------
 * graphidp.cpp
 *    Iterative dynamic programming for single-anchor expansion orders.
 *    Directly ported from PG19 graphidp.c.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "graph/graph_compat.h"
#include "graph/graphidp.h"
#include "miscadmin.h"

#define IDP_LEVEL_CAPACITY  4096
#define IDP_DEFAULT_STATES  32768
#define IDP_DEFAULT_DEPTH   8
#define IDP_MAX_ROWS        1e100

typedef struct IdpVertex
{
    uint64      incident;
    uint64      moves[2];
} IdpVertex;

typedef struct IdpGraph
{
    const GgcIdpRequest *request;
    IdpVertex   vertices[GGC_IDP_MAX_VERTICES];
    int         target[GGC_IDP_MAX_EDGES][2];
} IdpGraph;

typedef struct IdpState
{
    uint64      used;
    uint64      moves[2];
    double      cost;
    double      rows;
    int         anchor;
    uint8       order[GGC_IDP_MAX_EDGES];
} IdpState;

static int
idp_vertex_index(const GgcIdpRequest *request, int id)
{
    for (int i = 0; i < request->nvertices; i++)
        if (request->vertices[i].id == id)
            return i;
    return -1;
}

static bool
idp_valid_step(const GgcIdpStep *step)
{
    return !step->enabled ||
        (step->fanout >= 0 && step->fanout <= IDP_MAX_ROWS &&
         step->lookup_cost >= 0 && step->lookup_cost <= IDP_MAX_ROWS &&
         step->tuple_cost >= 0 && step->tuple_cost <= IDP_MAX_ROWS &&
         step->selectivity >= 0 && step->selectivity <= 1 &&
         step->vertex_selectivity >= 0 && step->vertex_selectivity <= 1 &&
         step->closure_selectivity >= 0 && step->closure_selectivity <= 1);
}

static bool
idp_build_graph(IdpGraph *graph, const GgcIdpRequest *request)
{
    graph->request = request;
    for (int i = 0; i < request->nvertices; i++)
    {
        const GgcIdpVertex *v = &request->vertices[i];

        if (idp_vertex_index(request, v->id) != i ||
            (v->can_start &&
             !(v->rows >= 0 && v->rows <= IDP_MAX_ROWS &&
               v->cost >= 0 && v->cost <= IDP_MAX_ROWS)))
            return false;
    }

    for (int i = 0; i < request->nedges; i++)
    {
        const GgcIdpEdge *e = &request->edges[i];
        int         from = idp_vertex_index(request, e->from);
        int         to = idp_vertex_index(request, e->to);
        uint64      bit = UINT64CONST(1) << i;

        if (from < 0 || to < 0 ||
            !idp_valid_step(&e->forward) || !idp_valid_step(&e->reverse))
            return false;
        graph->target[i][0] = to;
        graph->target[i][1] = from;
        graph->vertices[from].incident |= bit;
        graph->vertices[to].incident |= bit;
        if (e->forward.enabled)
            graph->vertices[from].moves[0] |= bit;
        if (e->reverse.enabled)
            graph->vertices[to].moves[1] |= bit;
    }

    for (int i = 0; i < request->nvertices; i++)
        if (!graph->vertices[i].incident)
            return false;
    return true;
}

static inline void
idp_bind(IdpState *state, int edge, const IdpVertex *target)
{
    state->used |= UINT64CONST(1) << edge;
    for (int dir = 0; dir < 2; dir++)
        state->moves[dir] = (state->moves[dir] | target->moves[dir]) &
            ~state->used;
}

static bool
idp_reachable(const IdpGraph *graph, IdpState state)
{
    for (int i = 0; i < graph->request->nedges; i++)
    {
        int         dir = state.moves[0] ? 0 : 1;
        int         edge;

        if (!state.moves[dir])
            return false;
        edge = pg_rightmost_one_pos64(state.moves[dir]);
        idp_bind(&state, edge, &graph->vertices[graph->target[edge][dir]]);
    }
    return true;
}

static inline void
idp_extend(const IdpGraph *graph, const IdpState *prev, IdpState *next,
           int depth, int edge, int dir)
{
    const GgcIdpEdge *e = &graph->request->edges[edge];
    const GgcIdpStep *step = dir ? &e->reverse : &e->forward;
    int         target = graph->target[edge][dir];
    const GgcIdpVertex *v = &graph->request->vertices[target];
    bool        closed = v->id == prev->anchor ||
        (prev->used & graph->vertices[target].incident) != 0;
    double      visits = prev->rows * step->fanout;
    double      rows = visits * step->selectivity *
        (closed ? step->closure_selectivity : step->vertex_selectivity);

    *next = *prev;
    next->order[depth] = (uint8) ((edge << 1) | dir);
    next->cost += prev->rows * step->lookup_cost + visits * step->tuple_cost;
    next->rows = Min(rows, IDP_MAX_ROWS);
    idp_bind(next, edge, &graph->vertices[target]);
}

static int
idp_compare(const void *a, const void *b)
{
    const IdpState *x = (const IdpState *) a;
    const IdpState *y = (const IdpState *) b;

    if (x->cost != y->cost)
        return x->cost < y->cost ? -1 : 1;
    if (x->rows != y->rows)
        return x->rows < y->rows ? -1 : 1;
    if (x->anchor != y->anchor)
        return x->anchor < y->anchor ? -1 : 1;
    return memcmp(x->order, y->order, sizeof(x->order));
}

static int
idp_compare_subset(const void *a, const void *b)
{
    const IdpState *x = (const IdpState *) a;
    const IdpState *y = (const IdpState *) b;

    if (x->used != y->used)
        return x->used < y->used ? -1 : 1;
    return idp_compare(x, y);
}

static int
idp_prune(IdpState *level, int count, int k)
{
    double      least[GGC_IDP_MAX_PLANS];
    uint64      subset = 0;
    int         nleast = 0;
    int         n = 0;

    qsort(level, count, sizeof(IdpState), idp_compare_subset);
    for (int i = 0; i < count; i++)
    {
        double      rows = level[i].rows;
        int         j;

        if (level[i].used != subset)
        {
            subset = level[i].used;
            nleast = 0;
        }
        if (nleast == k && rows >= least[k - 1])
            continue;
        if (nleast < k)
            nleast++;
        for (j = nleast - 1; j > 0 && least[j - 1] > rows; j--)
            least[j] = least[j - 1];
        least[j] = rows;
        level[n++] = level[i];
    }
    return n;
}

static int
idp_level_limit(int budget, int remaining, int capacity)
{
    int         limit;

    Assert(budget >= remaining);
    if (budget >= remaining * (remaining + 1))
        limit = budget - remaining * (remaining - 1);
    else
        limit = 2 * budget / (remaining + 1);
    Assert(limit >= 1 && limit <= budget - (remaining - 1));
    return Min(capacity, limit);
}

static int
idp_expand(const IdpGraph *graph, const IdpState *level, int count,
           IdpState *next, int depth, int limit)
{
    int         n = 0;

    for (int i = 0; i < count; i++)
    {
        const IdpState *s = &level[i];
        uint64      moves = s->moves[0] | s->moves[1];

        while (moves)
        {
            int         edge = pg_rightmost_one_pos64(moves);

            for (int dir = 0; dir < 2; dir++)
            {
                if (!(s->moves[dir] & (UINT64CONST(1) << edge)))
                    continue;
                idp_extend(graph, s, &next[n++], depth, edge, dir);
                if (n == limit)
                    return n;
            }
            moves &= moves - 1;
        }
    }
    return n;
}

static int
idp_search_anchor(const IdpGraph *graph, const IdpState *start, int k,
                  IdpState *work, int capacity, int budget, int max_depth,
                  GgcIdpResult *result)
{
    IdpState   *level = work;
    IdpState   *next = work + capacity;
    int         nedges = graph->request->nedges;
    int         depth = 0;
    int         count = 1;
    int         rounds = 0;

    level[0] = *start;
    while (depth < nedges)
    {
        int         base = depth;

        rounds++;
        while (depth < nedges && depth - base < max_depth)
        {
            int         limit = idp_level_limit(budget, nedges - depth, capacity);
            int         moves = 0;
            int         n;
            IdpState   *tmp;

            CHECK_FOR_INTERRUPTS();
            for (int i = 0; i < count; i++)
            {
                moves += pg_popcount64(level[i].moves[0]) +
                    pg_popcount64(level[i].moves[1]);
                if (moves > limit)
                    break;
            }

            if (moves > limit && depth > base)
                break;

            if (moves > limit)
                result->limited = true;
            n = idp_expand(graph, level, count, next, depth, limit);
            Assert(n > 0 && n <= budget);
            budget -= n;
            result->attempts += n;
            depth++;

            if (depth == nedges)
            {
                qsort(next, n, sizeof(IdpState), idp_compare);
                count = Min(k, n);
            }
            else
                count = idp_prune(next, n, k);
            result->states += count;
            tmp = level;
            level = next;
            next = tmp;
        }

        if (depth < nedges)
        {
            int         best = 0;

            for (int i = 1; i < count; i++)
                if (idp_compare(&level[i], &level[best]) < 0)
                    best = i;
            level[0] = level[best];
            count = 1;
            result->limited = true;
        }
    }
    result->rounds = Max(rounds, result->rounds);
    if (level != work)
        memcpy(work, level, count * sizeof(IdpState));
    return count;
}

static void
idp_export(GgcIdpResult *result, const IdpState *best, int count, int nedges)
{
    result->nplans = count;
    result->plans = palloc_array(GgcIdpPlan, count);
    for (int i = 0; i < count; i++)
    {
        GgcIdpPlan *plan = &result->plans[i];

        Assert(pg_popcount64(best[i].used) == nedges);
        plan->anchor = best[i].anchor;
        plan->rows = best[i].rows;
        plan->cost = best[i].cost;
        plan->order = palloc_array(int, nedges);
        plan->reverse = palloc_array(bool, nedges);
        for (int j = 0; j < nedges; j++)
        {
            plan->order[j] = best[i].order[j] >> 1;
            plan->reverse[j] = (best[i].order[j] & 1) != 0;
        }
    }
}

bool
GgcGraphIdpSearch(const GgcIdpRequest *request, GgcIdpResult *result)
{
    IdpGraph    graph;
    IdpState   *starts;
    IdpState   *extras;
    IdpState   *work;
    int         nstarts = 0;
    int         nextras = 0;
    int         budget;
    int         depth;
    int         capacity;
    int         k;

    MemSet(&graph, 0, sizeof(graph));
    MemSet(result, 0, sizeof(*result));
    if (!request || !request->vertices || !request->edges ||
        request->nvertices < 1 || request->nedges < 1 ||
        request->max_plans < 1 || request->max_states < 0 ||
        request->max_depth < 0)
        return false;
    if (request->nedges > GGC_IDP_MAX_EDGES ||
        request->nvertices > GGC_IDP_MAX_VERTICES ||
        request->max_plans > GGC_IDP_MAX_PLANS)
    {
        result->limited = true;
        return false;
    }
    if (!idp_build_graph(&graph, request))
        return false;

    budget = request->max_states ? request->max_states : IDP_DEFAULT_STATES;
    budget = Min(budget, GGC_IDP_MAX_STATES);
    depth = request->max_depth ? request->max_depth : IDP_DEFAULT_DEPTH;
    starts = palloc0_array(IdpState, Max(request->nvertices, request->max_plans));
    for (int i = 0; i < request->nvertices; i++)
    {
        const GgcIdpVertex *v = &request->vertices[i];
        IdpState   *s = &starts[nstarts];

        if (!v->can_start)
            continue;
        s->anchor = v->id;
        s->cost = v->cost;
        s->rows = v->rows;
        s->moves[0] = graph.vertices[i].moves[0];
        s->moves[1] = graph.vertices[i].moves[1];
        if (idp_reachable(&graph, *s))
            nstarts++;
    }

    qsort(starts, nstarts, sizeof(IdpState), idp_compare);
    if (nstarts > budget / request->nedges)
    {
        nstarts = budget / request->nedges;
        result->limited = true;
    }
    if (!nstarts)
    {
        pfree(starts);
        result->complete = !result->limited;
        return false;
    }

    capacity = 1;
    for (int i = 1; i <= request->nedges && capacity < IDP_LEVEL_CAPACITY; i++)
        capacity *= 2 * i;
    capacity = Min(capacity, IDP_LEVEL_CAPACITY);
    capacity = Min(capacity, budget);
    work = palloc_array(IdpState, 2 * capacity);

    k = Max(1, request->max_plans - nstarts + 1);
    extras = palloc_array(IdpState, 2 * k);
    for (int i = 0; i < nstarts; i++)
    {
        int         share = (budget - result->attempts) / (nstarts - i);
        int         n;

        n = idp_search_anchor(&graph, &starts[i], k, work, capacity,
                              share, depth, result);
        starts[i] = work[0];
        if (n > 1)
        {
            memcpy(extras + nextras, work + 1, (n - 1) * sizeof(IdpState));
            nextras += n - 1;
            qsort(extras, nextras, sizeof(IdpState), idp_compare);
            nextras = Min(nextras, k - 1);
        }
    }
    Assert(result->attempts <= budget);
    result->shortlist_limited = nstarts > request->max_plans;
    memcpy(starts + nstarts, extras, nextras * sizeof(IdpState));
    qsort(starts, nstarts + nextras, sizeof(IdpState), idp_compare);
    idp_export(result, starts, Min(nstarts + nextras, request->max_plans),
               request->nedges);
    result->complete = !result->limited;
    pfree(extras);
    pfree(work);
    pfree(starts);
    return true;
}
