/*-------------------------------------------------------------------------
 * graphstats_p3.cpp
 *    P3 minimal placeholder for GgcLoadGraphPathStatistics* (returns
 *    GGC_STATS_ABSENT so costgraph.cpp uses ordinary relation/index stats).
 *    Replaced in P4 by full PG19 graphstats.cpp + graph_stats_*.cpp.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "graph/graph_compat.h"
#include "graph/graphstats.h"

static void
init_absent_loaded(const GgcGraphEstimateRequest *request,
                   MemoryContext planner_context,
                   GgcGraphLoadedPath *loaded)
{
    MemSet(loaded, 0, sizeof(*loaded));
    loaded->stage_count = request ? request->hops : 0;
    if (loaded->stage_count > 0)
    {
        loaded->stages = (GgcGraphLoadedStage *) MemoryContextAllocZero(
            planner_context, (Size) loaded->stage_count * sizeof(*loaded->stages));
    }
    loaded->logical_state = GGC_STATS_ABSENT;
    loaded->physical_state = GGC_STATS_ABSENT;
    loaded->cost_state = GGC_STATS_ABSENT;
}

void
GgcLoadGraphPathStatistics(const GgcGraphEstimateRequest *request,
                           MemoryContext planner_context,
                           GgcGraphLoadedPath *loaded)
{
    init_absent_loaded(request, planner_context, loaded);
}

void
GgcLoadGraphPathStatisticsForAnchor(const GgcGraphEstimateRequest *request,
                                    int64 anchor_key, MemoryContext planner_context,
                                    GgcGraphLoadedPath *loaded)
{
    (void) anchor_key;
    init_absent_loaded(request, planner_context, loaded);
}

void
GgcLoadGraphLogicalStatisticsForAnchor(const GgcGraphEstimateRequest *request,
                                       int64 anchor_key, MemoryContext planner_context,
                                       GgcGraphLoadedPath *loaded)
{
    (void) anchor_key;
    init_absent_loaded(request, planner_context, loaded);
}
