/* Planner-only costs of fetching indexed physical versions from one carrier.
 * The full-scan ledger is shared by serial and SMP alternatives. */
#ifndef OG_LAKE_INLINE_COST_H
#define OG_LAKE_INLINE_COST_H

#include "lake_cost.h"
#include "optimizer/cost.h"
#include "catalog/pg_class.h"
#include "utils/lsyscache.h"
#include "utils/spccache.h"
#include "utils/syscache.h"
#include <math.h>

struct LakeDeltaPageCosts {
    double random, sequential, toast;
};

/* The index, heap and out-of-line values may be in different tablespaces.
 * File source costs keep the host defaults from the original ledger. */
static inline LakeDeltaPageCosts LakeDeltaHeapPrices(Oid carrier)
{
    LakeDeltaPageCosts prices = {};
    Oid space = InvalidOid, toast = InvalidOid;
    HeapTuple tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(carrier));
    if (HeapTupleIsValid(tuple)) {
        Form_pg_class owner = (Form_pg_class)GETSTRUCT(tuple);
        space = owner->reltablespace;
        toast = owner->reltoastrelid;
        ReleaseSysCache(tuple);
    }
    get_tablespace_page_costs(space, &prices.random, &prices.sequential);
    prices.toast = prices.random;
    if (OidIsValid(toast))
        get_tablespace_page_costs(get_rel_tablespace(toast), &prices.toast, NULL);
    return prices;
}

static inline double LakeDeltaHeapIo(PlannerInfo* root, const LakeCostLedger& cost,
    const LakeDeltaPageCosts& prices, double indexPages, double hits, double correlation = 0)
{
    if (hits <= 0 || cost.inline_heap_pages <= 0)
        return 0;
    double pages = cost.inline_heap_pages;
    /* A foreign rel can report fewer planner pages than its private heap.
     * Include the missing blocks in the cache footprint without changing root. */
    double footprint = indexPages + Max(0.0, pages - root->total_table_pages);
    double random = index_pages_fetched(hits, (BlockNumber)pages, footprint, root, false) * prices.random;
    double share = Min(1.0, hits / Max(1.0, cost.inline_rows));
    /* As in cost_index, interpolate between scattered TIDs and a sorted run. */
    double ordered = prices.random + Max(0.0, ceil(pages * share) - 1) * prices.sequential;
    double toast = ceil(cost.inline_toast_pages * share) * prices.toast;
    return random + correlation * correlation * (ordered - random) + toast;
}

static inline void LakeDeltaIndexRun(LakeCostLedger* cost, double hits, double io, double cpu)
{
    /* Private after-images and any fixed output work never pass through the
     * physical index. Keep them even when the lookup has zero candidates. */
    double fixed = Max(0.0, cost->inline_run - cost->inline_io - cost->inline_cpu);
    cost->inline_io = io;
    cost->inline_cpu = cpu + cost->inline_cpu * Min(1.0, hits / Max(1.0, cost->inline_rows));
    cost->inline_run = fixed + cost->inline_io + cost->inline_cpu;
}

#endif
