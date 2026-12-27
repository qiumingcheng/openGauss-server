/* Test-only entry points for planner statistics/cost and bounded feedback (openGauss C++). */
#include "postgres.h"

#include "catalog/pg_type.h"
#include "fmgr.h"
#include "graph/graph_compat.h"
#include "graph/graph_stats_feedback.h"
#include "graph/graphstats.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/parsenodes.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"

PG_FUNCTION_INFO_V1(test_graph_path_cost);
PG_FUNCTION_INFO_V1(test_graph_feedback_buffer);
PG_FUNCTION_INFO_V1(test_graph_feedback_security);
PG_FUNCTION_INFO_V1(test_graph_counter_matches);

extern "C" Datum test_graph_path_cost(PG_FUNCTION_ARGS);
extern "C" Datum test_graph_feedback_buffer(PG_FUNCTION_ARGS);
extern "C" Datum test_graph_feedback_security(PG_FUNCTION_ARGS);
extern "C" Datum test_graph_counter_matches(PG_FUNCTION_ARGS);

extern "C" Datum
test_graph_counter_matches(PG_FUNCTION_ARGS)
{
    GgcStatsScope scope;
    Jsonb *current;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("counter test requires superuser")));
    graph_stats_scope_decode(PG_GETARG_BYTEA_PP(0), &scope);
    current = DatumGetJsonb(DirectFunctionCall1(jsonb_in,
        CStringGetDatum(graph_stats_counter_baseline(&scope))));
    /* Explicit unit-test budget, not a production freshness policy. */
    PG_RETURN_BOOL(graph_stats_counters_unchanged(PG_GETARG_JSONB(1), current,
        PG_NARGS() > 2 ? PG_GETARG_UINT32(2) : 60000));
}

extern "C" Datum
test_graph_feedback_security(PG_FUNCTION_ARGS)
{
    Oid owner;
    int context;
    volatile bool passed = true;
    GgcGraphFeedbackBuffer *buffer;
    GgcGraphFeedbackSummary summary;
    GgcGraphFeedbackRecord record;

    MemSet(&record, 0, sizeof(record));
    record.semantic_fingerprint = 1;
    record.stage_count = 1;
    record.complete = true;
    record.total_time_us = 10;
    record.actual_output_rows = 1;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("feedback security test requires superuser")));
    GetUserIdAndSecContext(&owner, &context);
    if (owner == PG_GETARG_OID(0))
        ereport(ERROR, (errmsg("feedback test requires a different role")));
    buffer = GgcGraphFeedbackCreate(CurrentMemoryContext, 8, 1);
    (void) GgcGraphFeedbackAdd(buffer, &record);
    PG_TRY();
    {
        /*
         * openGauss has no session-level row_security GUC (RLS is controlled
         * per-table). Exercise both effective-role and security-context
         * isolation boundaries here.
         */
        for (int mode = 0; mode < 2; mode++)
        {
            SetUserIdAndSecContext(mode == 0 ? PG_GETARG_OID(0) : owner,
                                   mode == 1 ? (context ^ SECURITY_RESTRICTED_OPERATION) : context);
            if (GgcGraphFeedbackAdd(buffer, &record))
                passed = false;
            GgcGraphFeedbackSummarize(buffer, &summary);
            if (summary.accepted != 0 || summary.timing_records != 0 ||
                summary.cardinality_records != 0 || summary.dropped != 0)
                passed = false;
        }
    }
    PG_CATCH();
    {
        SetUserIdAndSecContext(owner, context);
        PG_RE_THROW();
    }
    PG_END_TRY();
    SetUserIdAndSecContext(owner, context);
    GgcGraphFeedbackSummarize(buffer, &summary);
    PG_RETURN_BOOL(passed && summary.accepted == 1 && summary.dropped == 0 &&
                   summary.complete_records == 1);
}

extern "C" Datum
test_graph_path_cost(PG_FUNCTION_ARGS)
{
    Oid graph_oid = PG_GETARG_OID(0);
    Oid edge_oid = PG_GETARG_OID(1);
    Oid index_oid = PG_GETARG_OID(2);
    uint32 endpoint_domain = (uint32) PG_GETARG_INT32(3);
    uint32 path_mode = (uint32) PG_GETARG_INT32(4);
    uint64 catalog_generation = (uint64) PG_GETARG_INT64(5);
    uint64 security_generation = (uint64) PG_GETARG_INT64(6);
    uint64 build_generation = (uint64) PG_GETARG_INT64(7);
    uint64 fingerprint = (uint64) PG_GETARG_INT64(8);
    uint32 hops = (uint32) PG_GETARG_INT32(9);
    uint32 clause_id = (uint32) PG_GETARG_INT32(10);
    double anchors = PG_GETARG_FLOAT8(11);
    ArrayType *fractions_array = PG_GETARG_ARRAYTYPE_P(12);
    uint32 max_profiles = (uint32) PG_GETARG_INT32(13);
    Size max_bytes = (Size) PG_GETARG_INT64(14);
    Datum *datums;
    bool *nulls;
    int count;
    double *fractions;
    GgcGraphEstimateRequest request;
    GgcGraphPathCost result;
    StringInfoData output;

    MemSet(&request, 0, sizeof(request));
    MemSet(&result, 0, sizeof(result));

    deconstruct_array(fractions_array, FLOAT8OID, sizeof(float8),
                      FLOAT8PASSBYVAL, TYPALIGN_DOUBLE,
                      &datums, &nulls, &count);
    if (count != (int) hops)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("reference fraction array must contain one value per hop")));
    fractions = (double *) palloc(sizeof(*fractions) * (size_t) count);
    for (int i = 0; i < count; i++)
    {
        if (nulls[i])
            ereport(ERROR,
                    (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                     errmsg("reference fraction cannot be null")));
        fractions[i] = DatumGetFloat8(datums[i]);
    }

    request.logical_scope.graph_oid = graph_oid;
    request.logical_scope.edge_element_oid = edge_oid;
    request.logical_scope.effective_role = GetUserId();
    request.logical_scope.endpoint_domain = endpoint_domain;
    request.logical_scope.scope_kind = GGC_STATS_LOGICAL;
    request.logical_scope.direction = 1;
    request.logical_scope.path_mode = path_mode;
    request.logical_scope.result_mode = 1;
    request.logical_scope.catalog_generation = catalog_generation;
    request.logical_scope.security_generation = security_generation;
    request.logical_scope.semantic_fingerprint = fingerprint;

    request.physical_scope = request.logical_scope;
    request.physical_scope.scope_kind = GGC_STATS_PHYSICAL;
    request.physical_scope.index_relid = index_oid;
    request.physical_scope.build_generation = build_generation;

    request.cost_scope.effective_role = GetUserId();
    request.cost_scope.scope_kind = GGC_STATS_COST;
    request.cost_scope.semantic_fingerprint = GGC_GRAPH_COST_PROFILE_VERSION;

    request.hops = hops;
    request.predicate_clause_id = clause_id;
    request.anchor_bindings = anchors;
    request.anchor_distinct = anchors;
    request.ref_fractions = fractions;
    request.max_profiles = max_profiles;
    request.max_decoded_bytes = max_bytes;
    request.max_statistics_age_ms = 60000; /* unit-test budget only */

    /* Optional test overload models the post-rewrite RLS planner boundary. */
    if (PG_NARGS() > 15 && PG_GETARG_BOOL(15))
    {
        request.planner_root = makeNode(PlannerInfo);
        request.planner_root->parse = makeNode(Query);
        request.planner_root->parse->hasRowSecurity = true;
    }

    /* Optional diagnostic overload: edge/vertex/prefix selectivities for
     * each stage, followed by exact sampled edge-template IDs (zero=extra).
     * These are estimator inputs only; no query execution is overridden. */
    if (PG_NARGS() > 17)
    {
        GgcGraphStageQualEstimate *quals =
            (GgcGraphStageQualEstimate *) palloc0(sizeof(*quals) * (size_t) hops);

        if (PG_NARGS() != 19)
            ereport(ERROR, (errmsg("stage cost test requires selectivities and predicate IDs")));
        deconstruct_array(PG_GETARG_ARRAYTYPE_P(17), FLOAT8OID, sizeof(float8),
                          FLOAT8PASSBYVAL, TYPALIGN_DOUBLE,
                          &datums, &nulls, &count);
        if (count != (int) (hops * 3))
            ereport(ERROR, (errmsg("stage cost test requires three selectivities per hop")));
        for (int i = 0; i < count; i++)
        {
            if (nulls[i])
                ereport(ERROR, (errmsg("stage selectivity cannot be null")));
            if (i % 3 == 0)
                quals[i / 3].edge_selectivity = DatumGetFloat8(datums[i]);
            else if (i % 3 == 1)
                quals[i / 3].vertex_selectivity = DatumGetFloat8(datums[i]);
            else
                quals[i / 3].binding_selectivity = DatumGetFloat8(datums[i]);
        }
        deconstruct_array(PG_GETARG_ARRAYTYPE_P(18), INT4OID, sizeof(int32),
                          true, TYPALIGN_INT,
                          &datums, &nulls, &count);
        if (count != (int) hops)
            ereport(ERROR, (errmsg("stage cost test requires one predicate ID per hop")));
        for (int i = 0; i < count; i++)
        {
            if (nulls[i] || DatumGetInt32(datums[i]) < 0)
                ereport(ERROR, (errmsg("stage predicate ID must be nonnegative")));
            quals[i].sampled_edge_clause_id = (uint32) DatumGetInt32(datums[i]);
        }
        request.stage_quals = quals;
    }

    if (PG_NARGS() > 16)
    {
        request.anchor_distinct = 1.0;
        (void) GgcEstimateGraphPathForAnchor(&request, PG_GETARG_INT64(16),
                                             CurrentMemoryContext, &result);
    }
    else
    {
        (void) GgcEstimateGraphPath(&request, CurrentMemoryContext, &result);
    }

    initStringInfo(&output);
    appendStringInfo(&output,
        "{\"logical_state\":%d,\"physical_state\":%d,"
        "\"cost_state\":%d,\"calibrated\":%s,\"uncertainty_unknown\":%s,"
        "\"logical_generation\":" UINT64_FORMAT ","
        "\"physical_generation\":" UINT64_FORMAT ","
        "\"cost_generation\":" UINT64_FORMAT ","
        "\"cost_profile_version\":%u,\"loaded_profiles\":%u,"
        "\"decoded_bytes\":%zu,\"startup_cost\":%.17g,"
        "\"total_cost\":%.17g,\"stages\":[",
        (int) result.logical_state, (int) result.physical_state,
        (int) result.cost_state,
        result.cost_profile.calibrated ? "true" : "false",
        result.uncertainty_unknown ? "true" : "false",
        result.logical_generation, result.physical_generation,
        result.cost_profile.statistics_generation,
        result.cost_profile.version, result.loaded_profiles,
        result.decoded_bytes, result.startup_cost, result.total_cost);
    for (uint32 stage = 0; stage < result.stage_count; stage++)
    {
        GgcGraphStageCost *s = &result.stages[stage];

        appendStringInfo(&output,
            "%s{\"stage\":%u,\"F\":%.17g,\"B\":%.17g,"
            "\"N\":%.17g,\"E\":%.17g,\"A\":%.17g,\"P\":%.17g,"
            "\"X\":%.17g,\"H\":%.17g,\"page_groups\":%.17g,"
            "\"peak_restore_bytes\":%.17g,"
            "\"K\":%.17g,\"R\":%.17g,"
            "\"logical_fallback\":%s,\"physical_fallback\":%s,"
            "\"startup_cost\":%.17g,\"total_cost\":%.17g}",
            stage ? "," : "", stage + 1, s->frontier, s->bindings,
            s->requests, s->logical_edges, s->accepted_edges,
            s->next_bindings, s->physical_entries, s->edge_heap_fetches,
            s->heap_page_groups, s->peak_restore_bytes,
            s->key_requests, s->ref_requests,
            s->logical_fallback ? "true" : "false",
            s->physical_fallback ? "true" : "false",
            s->startup_cost, s->total_cost);
    }
    appendStringInfoString(&output, "]}");
    PG_RETURN_TEXT_P(cstring_to_text(output.data));
}

extern "C" Datum
test_graph_feedback_buffer(PG_FUNCTION_ARGS)
{
    GgcGraphFeedbackBuffer *buffer =
        GgcGraphFeedbackCreate(CurrentMemoryContext, 2, 64);
    GgcGraphFeedbackRecord complete;
    GgcGraphFeedbackRecord partial;
    GgcGraphFeedbackRecord dropped;
    GgcGraphFeedbackSummary summary;
    bool first;
    bool second;
    bool third;
    char *output;

    MemSet(&complete, 0, sizeof(complete));
    complete.semantic_fingerprint = 1;
    complete.stage_count = 4;
    complete.complete = true;
    complete.total_time_us = 100;
    complete.actual_output_rows = 8;

    MemSet(&partial, 0, sizeof(partial));
    partial.semantic_fingerprint = 1;
    partial.stage_count = 4;
    partial.complete = false;
    partial.total_time_us = 40;
    partial.actual_output_rows = 2;

    MemSet(&dropped, 0, sizeof(dropped));
    dropped.semantic_fingerprint = 2;
    dropped.stage_count = 8;
    dropped.complete = true;
    dropped.total_time_us = 200;
    dropped.actual_output_rows = 16;

    first = GgcGraphFeedbackAdd(buffer, &complete);
    second = GgcGraphFeedbackAdd(buffer, &partial);
    third = GgcGraphFeedbackAdd(buffer, &dropped);

    GgcGraphFeedbackSummarize(buffer, &summary);
    output = psprintf(
        "{\"first\":%s,\"second\":%s,\"third\":%s,"
        "\"accepted\":%u,\"dropped\":%u,\"complete_records\":%u,"
        "\"incomplete_records\":%u,\"cardinality_records\":%u,"
        "\"timing_records\":%u}",
        first ? "true" : "false", second ? "true" : "false",
        third ? "true" : "false", summary.accepted, summary.dropped,
        summary.complete_records, summary.incomplete_records,
        summary.cardinality_records, summary.timing_records);
    PG_RETURN_TEXT_P(cstring_to_text(output));
}
