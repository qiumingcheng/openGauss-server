/*-------------------------------------------------------------------------
 * Public bounded candidate fetch and parent-restore support for graph stages.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_BATCH_H
#define GRAPH_BATCH_H

#include "access/htup.h"
#include "graph/graph_provider.h"
#include "executor/tuptable.h"

#define GGC_BATCH_EXEC_VERSION 2U

typedef enum GgcBatchReason
{
    GGC_BATCH_REASON_NONE = 0,
    GGC_BATCH_REASON_CANDIDATE_LIMIT,
    GGC_BATCH_REASON_CANDIDATE_BYTES,
    GGC_BATCH_REASON_PAGE_LIMIT,
    GGC_BATCH_REASON_RESTORE_BYTES,
    GGC_BATCH_REASON_SMALL_REQUEST,
    GGC_BATCH_REASON_FIRST_ROW,
    GGC_BATCH_REASON_PROVIDER_EOF
} GgcBatchReason;

typedef struct GgcBatchParent
{
    uint64      parent_id;
    uint64      parent_ordinal;
    Datum       key;
    GgcEndpointHandleV2 handle;
} GgcBatchParent;

typedef struct GgcBatchOptions
{
    uint32      struct_size;
    uint32      version;
    bool        prefetch;
    bool        first_row;
    uint32      small_parent_threshold;
    uint32      small_candidate_limit;
} GgcBatchOptions;

typedef struct GgcBatchInstrumentation
{
    uint64      parent_bindings;
    uint64      endpoint_requests;
    uint64      shared_parent_requests;
    uint64      endpoint_batches;
    uint64      candidate_batches;
    uint64      candidates_received;
    uint64      candidate_bytes;
    uint64      heap_page_groups;
    uint64      prefetch_submitted;
    uint64      prefetch_already_cached;
    uint64      prefetch_io_started;
    uint64      tableam_fetches;
    uint64      visibility_rejects;
    uint64      visibility_reuses;
    uint64      hot_redirects;
    uint64      restored_bindings;
    uint64      shared_blks_hit;
    uint64      shared_blks_read;
    uint64      rescan_count;
    uint64      first_row_us;
    uint32      peak_candidate_count;
    Size        peak_candidate_bytes;
    uint32      peak_inflight_pages;
    uint32      peak_pins;
    Size        peak_restore_bytes;
    uint64      small_batches;
    uint64      first_row_batches;
    uint64      provider_directory_lookups;
    uint64      provider_ref_direct_lookups;
    uint64      provider_ref_fallbacks;
    uint64      provider_slot_dereferences;
    uint64      provider_physical_candidates;
    double      batch_setup_us;
    double      provider_getnext_us;
    double      heap_restore_us;
    GgcBatchReason last_reason;
} GgcBatchInstrumentation;

typedef struct GgcBatchResult
{
    uint64      parent_id;
    uint64      parent_ordinal;
    GgcAdjItemV2 candidate;
    ItemPointerData visible_tid;
    TupleTableSlot *slot;
    uint64      restore_generation;
    uint32      fetched_index;
    uint32      fetched_count;
    uint32      candidate_parent_count;
} GgcBatchResult;

typedef struct GgcBatchView
{
    uint64      parent_id;
    uint64      parent_ordinal;
    const GgcAdjItemV2 *candidate;
    ItemPointerData visible_tid;
    HeapTuple   tuple;
    TupleDesc   tuple_desc;
    const Datum *values;
    const bool *nulls;
    uint64      restore_generation;
    uint32      fetched_index;
    uint32      fetched_count;
    uint32      candidate_parent_count;
} GgcBatchView;

typedef struct GgcBatchTupleView
{
    GgcAdjItemV2 candidate;
    ItemPointerData visible_tid;
    HeapTuple   tuple;
    TupleDesc   tuple_desc;
    const Datum *values;
    const bool *nulls;
    uint64      restore_generation;
    uint32      fetched_index;
    uint32      fetched_count;
    uint32      candidate_parent_count;
} GgcBatchTupleView;

typedef struct GgcBatchBindingView
{
    uint64      parent_id;
    uint64      parent_ordinal;
    const GgcBatchTupleView *tuple_view;
} GgcBatchBindingView;

static inline Datum
GgcBatchTupleViewGetAttr(const GgcBatchTupleView *view, AttrNumber attnum,
                         bool *isnull)
{
    Assert(attnum > 0 && attnum <= view->tuple_desc->natts);
    if (view->values)
    {
        *isnull = view->nulls[attnum - 1];
        return view->values[attnum - 1];
    }
    return heap_getattr(view->tuple, attnum, view->tuple_desc, isnull);
}

static inline Datum
GgcBatchViewGetAttr(const GgcBatchView *view, AttrNumber attnum, bool *isnull)
{
    Assert(attnum > 0 && attnum <= view->tuple_desc->natts);
    if (view->values)
    {
        *isnull = view->nulls[attnum - 1];
        return view->values[attnum - 1];
    }
    return heap_getattr(view->tuple, attnum, view->tuple_desc, isnull);
}

typedef struct GgcBatchState GgcBatchState;

/* Only for binding consumers with a complete, ACL-checked read set.
 * Covered views expose values/nulls, with no owned heap tuple. */
extern bool GgcBatchEnableAdjCover(GgcBatchState *state, AttrNumber identity,
                                   AttrNumber payload, const Bitmapset *filters,
                                   uint64 *covered);
extern bool GgcBatchEnableIndexLease(GgcBatchState *state);
extern uint64 GgcBatchGetIndexLeaseGroups(const GgcBatchState *state);

extern GgcBatchState *GgcBatchBegin(const GgcAdjProviderV2 *provider,
                                    const GgcOpenRequestV2 *request_template,
                                    const GgcBatchParent *parents,
                                    uint32 parent_count,
                                    const GgcBatchOptions *options);
extern bool GgcBatchNext(GgcBatchState *state, GgcBatchResult *result);
extern bool GgcBatchNextView(GgcBatchState *state, GgcBatchView *view);
extern uint32 GgcBatchNextViews(GgcBatchState *state, GgcBatchView *views,
                                uint32 capacity);
extern uint32 GgcBatchNextBindings(GgcBatchState *state,
                                   GgcBatchBindingView *views, uint32 capacity);
extern bool GgcBatchCanRescan(const GgcBatchState *state,
                             const GgcAdjProviderV2 *provider,
                             const GgcOpenRequestV2 *request_template);
extern void GgcBatchResetInstrumentation(GgcBatchState *state);
extern void GgcBatchRescan(GgcBatchState *state,
                           const GgcOpenRequestV2 *request_template,
                           const GgcBatchParent *parents,
                           uint32 parent_count,
                           const GgcBatchOptions *options);
extern void GgcBatchGetInstrumentation(const GgcBatchState *state,
                                       GgcBatchInstrumentation *instrumentation);
extern void GgcBatchEnd(GgcBatchState *state);

#endif /* GRAPH_BATCH_H */
