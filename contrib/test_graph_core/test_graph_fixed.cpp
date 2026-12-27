/* SQL-only compatibility wrappers. Planning/execution lives in the kernel. */
#include "postgres.h"

#include "fmgr.h"
#include "graph/graph_pgq.h"
#include "test_graph_provider.h"

extern "C" void _PG_init(void);
extern "C" void _PG_fini(void);

static const GgcGraphDiagnosticOps diagnostic_ops = {
    sizeof(GgcGraphDiagnosticOps),
    GGC_GRAPH_DIAGNOSTIC_VERSION,
    GetTestWrappedGraphProvider,
    ResetTestWrappedGraphProviderCounters,
    GetTestWrappedGraphProviderCounters
};

extern "C" void
_PG_init(void)
{
    GgcRegisterGraphDiagnostics(&diagnostic_ops);
}

extern "C" void
_PG_fini(void)
{
    GgcUnregisterGraphDiagnostics(&diagnostic_ops);
    UnregisterTestWrappedGraphProvider();
}

/*
 * openGauss is multi-threaded and only invokes _PG_init() once on initial
 * dlopen(). Re-ensuring registration per call is idempotent and guarantees
 * that subsequent sessions also have diagnostic_ops bound in their G_OPT.
 */
#define GRAPH_DIAGNOSTIC_SQL(name, kind) \
    PG_FUNCTION_INFO_V1(name); \
    extern "C" Datum name(PG_FUNCTION_ARGS); \
    extern "C" Datum name(PG_FUNCTION_ARGS) \
    { \
        GgcRegisterGraphDiagnostics(&diagnostic_ops); \
        return GgcGraphDiagnosticCall((kind), fcinfo); \
    }

GRAPH_DIAGNOSTIC_SQL(test_graph_fixed_config, GGC_DIAGNOSTIC_FIXED_CONFIG)
GRAPH_DIAGNOSTIC_SQL(test_graph_fixed_tuning, GGC_DIAGNOSTIC_FIXED_TUNING)
GRAPH_DIAGNOSTIC_SQL(test_graph_fixed_factorize, GGC_DIAGNOSTIC_FIXED_FACTORIZE)
GRAPH_DIAGNOSTIC_SQL(test_graph_fixed_endpoint_set, GGC_DIAGNOSTIC_FIXED_ENDPOINT_SET)
GRAPH_DIAGNOSTIC_SQL(test_graph_lifecycle_config, GGC_DIAGNOSTIC_LIFECYCLE_CONFIG)
GRAPH_DIAGNOSTIC_SQL(test_graph_lifecycle_diagnostic, GGC_DIAGNOSTIC_LIFECYCLE)
GRAPH_DIAGNOSTIC_SQL(test_graph_cbo_config, GGC_DIAGNOSTIC_CBO_CONFIG)
GRAPH_DIAGNOSTIC_SQL(test_graph_cbo_diagnostic, GGC_DIAGNOSTIC_CBO)
