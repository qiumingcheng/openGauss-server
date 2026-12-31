/*-------------------------------------------------------------------------
 * Generic fixed-N graph expansion runtime (Ustore + UBTree RCR/PCR & Astore).
 * Zero AGE adjacency code.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_FIXED_H
#define GRAPH_FIXED_H

#include "graph/graph_batch.h"
#include "nodes/execnodes.h"
#include "utils/array.h"

#define GGC_FIXED_EXEC_VERSION 3U

typedef struct GgcFixedAccessPlan
{
    GgcProviderRef provider;
    Oid         index_relid;
    uint64      build_generation;
} GgcFixedAccessPlan;

typedef struct GgcFixedStagePlan
{
    GgcFixedAccessPlan primary;
    GgcFixedAccessPlan fallback;
    bool        has_fallback;
    Oid         graph_oid;
    Oid         edge_relid;
    AttrNumber  edge_identity_attnum;
    AttrNumber  source_attnum;
    AttrNumber  destination_attnum;
    AttrNumber  payload_attnum;
    GgcDirection direction;
    uint32      endpoint_domain;
    uint64      catalog_generation;
    uint64      statistics_generation;
    Oid         vertex_relid;
    Oid         vertex_index_relid;
    AttrNumber  vertex_key_attnum;
} GgcFixedStagePlan;

typedef struct GgcFixedExecOptions
{
    uint32      struct_size;
    uint32      version;
    AttrNumber  anchor_attnum;
    uint32      anchor_batch_size;
    uint32      max_parent_batch;
    uint64      max_expanded_edges;
    uint64      max_path_bindings;
    GgcBatchBudgetV2 batch_budget;
    GgcBatchOptions batch_options;
    bool        column_acl;
} GgcFixedExecOptions;

typedef struct GgcFixedStageInstrumentation
{
    uint64      executions;
    uint64      input_bindings;
    uint64      output_bindings;
    uint64      handle_inputs;
    uint64      handle_scope_fallbacks;
    uint64      vertex_probes;
    uint64      vertex_rejections;
    uint64      vertex_index_only;
    uint64      vertex_heap_fetches;
    uint64      vertex_scan_starts;
    uint64      edge_array_batches;
    uint64      vertex_array_batches;
    uint64      edge_range_batches;
    uint64      vertex_range_batches;
    uint64      vertex_pointer_sorts;
    uint64      endpoint_chunks;
    uint64      chunk_rows;
    uint64      direct_calls;
    uint64      lease_acquisitions;
    uint64      memory_checks;
    uint64      edge_index_only;
    uint64      edge_heap_fetches;
    double      binding_extend_us;
    bool        startup_fallback;
    GgcBatchInstrumentation batch;
} GgcFixedStageInstrumentation;

typedef struct GgcFixedInstrumentation
{
    uint64      anchor_batches;
    uint64      anchor_bindings;
    uint64      expanded_edges;
    uint64      created_bindings;
    uint64      output_bindings;
    uint64      rescan_count;
    uint64      startup_revalidations;
    uint64      startup_fallbacks;
    uint64      rescan_revalidations;
    uint64      runtime_retries;
    uint32      stage_count;
    uint32      peak_frontier_bindings;
    const GgcFixedStageInstrumentation *stages;
} GgcFixedInstrumentation;

typedef struct GgcFixedResult
{
    uint64      binding_ordinal;
    uint64      prefix_ordinal;
    uint32      hop_count;
    const int64 *vertices;
    const int64 *edges;
    const Datum *payloads;
    const bool *payload_nulls;
} GgcFixedResult;

typedef struct GgcFixedTextArrayState
{
    ArrayType  *array_payload_buffer;
    Size        array_payload_capacity;
    Size        array_prefix_bytes;
    Size        array_prefix_overhead;
    uint64      array_prefix_ordinal;
    bool        array_prefix_hasnulls;
    bool        array_prefix_valid;
    MemoryContext array_context;
    Datum      *array_payloads;
} GgcFixedTextArrayState;

extern ArrayType *GgcFixedBuildPayloadArray(GgcFixedTextArrayState *state,
                                            const GgcFixedResult *result);

typedef struct GgcFixedState GgcFixedState;

typedef struct GgcFixedLocalFilter
{
    bool        (*edge) (void *arg, const GgcBatchTupleView *row);
    void       *edge_arg;
    bool        (*vertex) (void *arg, TupleTableSlot *slot);
    void       *vertex_arg;
    Bitmapset  *edge_columns;
    Bitmapset  *vertex_columns;
} GgcFixedLocalFilter;

typedef struct GgcFixedBindingFilter
{
    bool (*accept) (void *arg, const GgcFixedResult *binding,
                    const GgcBatchTupleView *candidate);
    void *arg;
} GgcFixedBindingFilter;

extern GgcFixedState *GgcFixedBegin(PlanState *anchor_plan, EState *estate,
                                    const GgcFixedStagePlan *stages,
                                    uint32 stage_count,
                                    const GgcFixedExecOptions *options);
extern void GgcFixedSetMemoryBudget(GgcFixedState *state, Size bytes);
extern Size GgcFixedBindingPeakBytes(const GgcFixedState *state);
extern void GgcFixedSetLocalFilters(GgcFixedState *state,
                                    const GgcFixedLocalFilter *filters,
                                    uint32 stage_count);
/* PGQ-only projection. Current-row values expire with the binding. */
extern bool GgcFixedSetEdgeProjection(GgcFixedState *state, uint32 stage, Oid relation,
                                       AttrNumber identity, const Bitmapset *columns);
extern bool GgcFixedReadEdgeProjection(const GgcFixedState *state, const GgcFixedResult *result,
                                        uint32 stage, AttrNumber column, Datum *value, bool *isnull);
extern void GgcFixedSetBindingFilters(GgcFixedState *state,
                                      const GgcFixedBindingFilter *filters,
                                      uint32 stage_count);
extern void GgcFixedSetUndirectedStages(GgcFixedState *state,
                                        const GgcFixedAccessPlan *reverse_access,
                                        uint32 stage_count);
extern void GgcFixedSetBindingPositions(GgcFixedState *state,
                                        const uint32 *inputs, const int32 *matches,
                                        uint32 stage_count);
extern uint64 GgcFixedGetBoundKeyRejections(const GgcFixedState *state,
                                            uint32 stage);
extern bool GgcFixedNext(GgcFixedState *state, GgcFixedResult *result);
extern void GgcFixedRescan(GgcFixedState *state);
extern void GgcFixedGetInstrumentation(const GgcFixedState *state,
                                       GgcFixedInstrumentation *instrumentation);
extern bool GgcFixedEndpointEstimateFits(double keys);
extern uint64 GgcFixedGetVertexMaskScans(const GgcFixedState *state);
extern uint64 GgcFixedGetBatchedEdges(const GgcFixedState *state);
extern void GgcFixedGetEndpointReuse(const GgcFixedState *state, uint64 *deltas, uint64 *skips);
extern uint64 GgcFixedGetStartupMetadataReuses(const GgcFixedState *state);
extern uint64 GgcFixedGetIndexLeaseBatches(const GgcFixedState *state, uint32 stage);
extern uint64 GgcFixedGetDirectIndexBatches(const GgcFixedState *state, uint32 stage);
extern bool GgcFixedEnableFactorized(GgcFixedState *state, Size arena_bytes);
extern bool GgcFixedIsFactorized(const GgcFixedState *state);
extern bool GgcFixedEnableEndpointSet(GgcFixedState *state, Size arena_bytes);
extern void GgcFixedSetProbeBatching(GgcFixedState *state, bool edges, bool vertices);
extern void GgcFixedSetEndpointPipeline(GgcFixedState *state, bool enabled,
                                        uint32 edge_limit, uint32 vertex_limit);
extern void GgcFixedSetEdgeIndexOnly(GgcFixedState *state, bool enabled);
extern bool GgcFixedNextEndpoint(GgcFixedState *state, int64 *anchor, int64 *endpoint);
extern void GgcFixedSetRangeProbes(GgcFixedState *state, bool edges, bool vertices);
extern void GgcFixedSetVertexPointerSort(GgcFixedState *state, bool enabled);
extern void GgcFixedSetBtreeSeekHint(GgcFixedState *state, bool enabled);
extern void GgcFixedSetBtreeBatchOptions(GgcFixedState *state, bool routes, bool int8cmp);
extern bool GgcFixedEnableArrayOutput(GgcFixedState *state, TupleTableSlot *slot,
                                      ExprContext *econtext);
extern void GgcFixedGetArrayOutputStats(const GgcFixedState *state,
                                        uint64 *updates, uint64 *rebuilds);
extern Size GgcFixedFactorizedPeakBytes(const GgcFixedState *state);
extern uint64 GgcFixedFactorizedArcs(const GgcFixedState *state);
extern void GgcFixedEnd(GgcFixedState *state);

#endif /* GRAPH_FIXED_H */
