/*-------------------------------------------------------------------------
 *
 * graph_builtin_stubs.cpp
 *    P2 placeholder definitions for the 16 built-in graph SQL functions
 *    registered in builtin_funcs.ini (OIDs 9225..9233 and 9245..9251).
 *    Replaced by ported PG19 graph_paths* and graph_stats_* implementations
 *    in P3/P4.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "fmgr.h"
#include "utils/builtins.h"

#define GRAPH_P2_STUB(fnname) \
    Datum fnname(PG_FUNCTION_ARGS) \
    { \
        ereport(ERROR, \
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), \
                 errmsg("%s is not yet implemented in P2 skeleton", #fnname))); \
        PG_RETURN_NULL(); \
    }

Datum
pg_graph_paths_support(PG_FUNCTION_ARGS)
{
    PG_RETURN_POINTER(NULL);
}

GRAPH_P2_STUB(pg_graph_paths)
GRAPH_P2_STUB(pg_graph_paths_filtered)
GRAPH_P2_STUB(pg_graph_paths_qual)
GRAPH_P2_STUB(pg_graph_pattern_paths)
GRAPH_P2_STUB(pg_graph_pattern_paths_qual)
GRAPH_P2_STUB(pg_graph_sequence_paths)
GRAPH_P2_STUB(pg_graph_batch_paths)
GRAPH_P2_STUB(pg_graph_weighted_path)

GRAPH_P2_STUB(pg_graph_statistic_scope)
GRAPH_P2_STUB(pg_graph_statistic_create)
GRAPH_P2_STUB(pg_graph_statistic_publish)
GRAPH_P2_STUB(pg_graph_statistic_read)
GRAPH_P2_STUB(pg_graph_statistic_drop)
GRAPH_P2_STUB(pg_graph_statistic_collect)
GRAPH_P2_STUB(pg_graph_statistic_collect_path)
