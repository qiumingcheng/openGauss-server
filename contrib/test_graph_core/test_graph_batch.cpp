/* SQL diagnostics for the public bounded heap-fetch batching layer (openGauss C++). */
#include "postgres.h"

#include <memory>
#include <pthread.h>

#include "access/genam.h"
#include "access/xact.h"
#include "catalog/pg_type.h"
#include "fmgr.h"
#include "graph/graph_batch.h"
#include "graph/graph_compat.h"
#include "knl/knl_session.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "test_graph_provider.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

PG_FUNCTION_INFO_V1(test_graph_batch);
PG_FUNCTION_INFO_V1(test_graph_batch_cleanup_state);

extern "C" Datum test_graph_batch(PG_FUNCTION_ARGS);
extern "C" Datum test_graph_batch_cleanup_state(PG_FUNCTION_ARGS);

/*
 * Per-session wrapper state keyed by u_sess (thread-pool safe: a single
 * session may migrate across worker threads between statements, and
 * concurrent sessions stay completely isolated).
 */
typedef struct TestWrappedSessionState
{
    knl_session_context *sess;
    uint64 session_id;
    const GgcAdjProviderV2 *inner;
    GgcAdjProviderV2 provider;
    int mode;
    int pause_ms;
    int active;
    uint64 validate_calls;
    uint64 begin_calls;
    uint64 getnext_calls;
    uint64 end_calls;
    MemoryContextCallback *reset_cb;
    struct TestWrappedSessionState *next;
} TestWrappedSessionState;

typedef struct TestWrappedScan
{
    GgcAdjScanV2 *inner_scan;
    const GgcAdjProviderV2 *provider;
    TestWrappedSessionState *ws;
    int mode;
    int pause_ms;
    int calls;
} TestWrappedScan;

static pthread_mutex_t g_wrapped_lock = PTHREAD_MUTEX_INITIALIZER;
static TestWrappedSessionState *g_wrapped_head = NULL;

static void
wrapped_session_reset_cb(std::shared_ptr<void> arg)
{
    TestWrappedSessionState *target = (TestWrappedSessionState *) arg.get();
    TestWrappedSessionState **pp;

    pthread_mutex_lock(&g_wrapped_lock);
    for (pp = &g_wrapped_head; *pp != NULL; pp = &(*pp)->next)
    {
        if (*pp == target)
        {
            *pp = target->next;
            break;
        }
    }
    pthread_mutex_unlock(&g_wrapped_lock);
    if (target != NULL && target->reset_cb != NULL)
    {
        delete target->reset_cb;
        target->reset_cb = NULL;
    }
}

static TestWrappedSessionState *
get_wrapped_state(bool create)
{
    knl_session_context *cur = u_sess;
    uint64 cur_sid = cur->session_id;
    TestWrappedSessionState *ws;

    pthread_mutex_lock(&g_wrapped_lock);
    for (ws = g_wrapped_head; ws != NULL; ws = ws->next)
    {
        if (ws->sess == cur && ws->session_id == cur_sid)
        {
            pthread_mutex_unlock(&g_wrapped_lock);
            return ws;
        }
    }
    if (!create)
    {
        pthread_mutex_unlock(&g_wrapped_lock);
        return NULL;
    }

    MemoryContext sess_cxt = SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_EXECUTOR);
    ws = (TestWrappedSessionState *) MemoryContextAllocZero(sess_cxt, sizeof(*ws));
    ws->sess = cur;
    ws->session_id = cur_sid;
    MemoryContextCallback *cb = new MemoryContextCallback();
    cb->func = wrapped_session_reset_cb;
    cb->arg = std::shared_ptr<void>(ws, [](void *) {});
    cb->next = NULL;
    ws->reset_cb = cb;
    MemoryContextRegisterResetCallback(sess_cxt, cb);
    ws->next = g_wrapped_head;
    g_wrapped_head = ws;
    pthread_mutex_unlock(&g_wrapped_lock);
    return ws;
}

static bool
wrapped_validate(const GgcOpenRequestV2 *request, GgcRejectReason *reason)
{
    TestWrappedSessionState *ws = get_wrapped_state(false);
    bool valid;

    if (ws == NULL || ws->inner == NULL)
        elog(ERROR, "wrapped graph provider is not initialized for this session");
    ws->validate_calls++;
    valid = ws->inner->validate(request, reason);
    /* Deliberate opt-in diagnostic: stop after positive validation so another
     * session can publish an ACL invalidation before startup tries to reuse it. */
    if (valid && ws->mode == 6 && ws->validate_calls == 1)
    {
        pgstat_report_waitevent(WAIT_EVENT_LOGCTRL_SLEEP);
        for (int elapsed = 0; elapsed < ws->pause_ms; elapsed += 10)
        {
            CHECK_FOR_INTERRUPTS();
            pg_usleep(10000L);
        }
        pgstat_report_waitevent(WAIT_EVENT_END);
    }
    return valid;
}

static GgcAdjScanV2 *
wrapped_begin(const GgcOpenRequestV2 *request)
{
    TestWrappedSessionState *ws = get_wrapped_state(false);
    TestWrappedScan *scan;

    if (ws == NULL || ws->inner == NULL)
        elog(ERROR, "wrapped graph provider is not initialized for this session");
    scan = (TestWrappedScan *) MemoryContextAllocZero(request->scan_context,
                                                      sizeof(*scan));
    scan->provider = ws->inner;
    scan->ws = ws;
    scan->mode = ws->mode;
    scan->pause_ms = ws->pause_ms;
    scan->inner_scan = ws->inner->begin_batch(request);
    ws->active++;
    ws->begin_calls++;
    return (GgcAdjScanV2 *) scan;
}

static int
wrapped_getnext(GgcAdjScanV2 *opaque, GgcAdjItemV2 *items, int capacity)
{
    TestWrappedScan *scan = (TestWrappedScan *) opaque;
    int count = scan->provider->getnext_batch(scan->inner_scan, items, capacity);

    scan->calls++;
    scan->ws->getnext_calls++;
    if (scan->calls == 1 && count > 0 && scan->mode == 1)
        ereport(ERROR,
                (errcode(ERRCODE_DATA_EXCEPTION),
                 errmsg("graph batch injected provider error")));
    if (scan->calls == 1 && count > 0 && scan->mode == 2)
    {
        pgstat_report_waitevent(WAIT_EVENT_LOGCTRL_SLEEP);
        for (int elapsed = 0; elapsed < scan->pause_ms; elapsed += 10)
        {
            CHECK_FOR_INTERRUPTS();
            pg_usleep(10000L);
        }
        pgstat_report_waitevent(WAIT_EVENT_END);
    }
    /* Diagnostic provider: return the same candidates in reverse physical
     * delivery order, retaining their logical ordinals. */
    if (scan->mode == 4)
    {
        for (int i = 0; i < count / 2; i++)
        {
            GgcAdjItemV2 tmp = items[i];

            items[i] = items[count - i - 1];
            items[count - i - 1] = tmp;
        }
    }
    return count;
}

static void
wrapped_rescan(GgcAdjScanV2 *opaque, const GgcOpenRequestV2 *request)
{
    TestWrappedScan *scan = (TestWrappedScan *) opaque;

    scan->provider->rescan(scan->inner_scan, request);
    scan->calls = 0;
}

static void
wrapped_end(GgcAdjScanV2 *opaque)
{
    TestWrappedScan *scan = (TestWrappedScan *) opaque;

    scan->provider->end(scan->inner_scan);
    scan->ws->active--;
    scan->ws->end_calls++;
    pfree(scan);
}

const GgcAdjProviderV2 *
GetTestIndexProvider(Oid indexid)
{
    Relation index = index_open(indexid, AccessShareLock);
    const GgcAdjProviderV2 *provider = GgcGetIndexAdjProvider(index);

    index_close(index, AccessShareLock);
    if (provider == NULL)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("index does not provide graph adjacency access")));
    return provider;
}

static void
wrapped_instrumentation(GgcAdjScanV2 *opaque,
                        GgcProviderInstrumentation *instrumentation)
{
    TestWrappedScan *scan = (TestWrappedScan *) opaque;

    MemSet(instrumentation, 0, sizeof(*instrumentation));
    if (scan->provider->get_instrumentation)
        scan->provider->get_instrumentation(scan->inner_scan, instrumentation);
}

const GgcAdjProviderV2 *
GetTestWrappedGraphProvider(const GgcAdjProviderV2 *inner, int mode, int pause_ms)
{
    TestWrappedSessionState *ws = get_wrapped_state(true);

    if (ws->active && ws->inner != inner)
        elog(ERROR, "cannot change an active test graph provider");
    ws->inner = inner;
    ws->provider = *ws->inner;
    /* Opt-in must be deliberate; normal fault/counter wrappers keep validating
     * each stage. Mode 6 only pauses and preserves the inner validation contract. */
    if (mode != 6)
        ws->provider.capabilities &= ~(GGC_CAP_STARTUP_REUSE |
            GGC_CAP_PATH_INDEPENDENT);
    ws->provider.identity.kind = 9001;
    namestrcpy(&ws->provider.identity.name, "test_graph_wrapper");
    ws->provider.validate = wrapped_validate;
    ws->provider.begin_batch = wrapped_begin;
    ws->provider.getnext_batch = wrapped_getnext;
    ws->provider.rescan = wrapped_rescan;
    ws->provider.end = wrapped_end;
    ws->provider.get_instrumentation = wrapped_instrumentation;
    ws->mode = mode;
    ws->pause_ms = pause_ms;
    GgcRegisterAdjProvider(&ws->provider);
    return &ws->provider;
}

void
UnregisterTestWrappedGraphProvider(void)
{
    TestWrappedSessionState *ws = get_wrapped_state(false);

    if (ws != NULL)
        GgcUnregisterAdjProvider(&ws->provider);
}

void
ResetTestWrappedGraphProviderCounters(void)
{
    TestWrappedSessionState *ws = get_wrapped_state(true);

    if (ws->active != 0)
        elog(ERROR, "cannot reset active wrapped graph provider counters");
    ws->validate_calls = 0;
    ws->begin_calls = 0;
    ws->getnext_calls = 0;
    ws->end_calls = 0;
}

void
GetTestWrappedGraphProviderCounters(uint64 *validate_calls,
                                    uint64 *begin_calls,
                                    uint64 *getnext_calls,
                                    uint64 *end_calls, int *active)
{
    TestWrappedSessionState *ws = get_wrapped_state(false);

    if (ws == NULL)
    {
        *validate_calls = 0;
        *begin_calls = 0;
        *getnext_calls = 0;
        *end_calls = 0;
        *active = 0;
        return;
    }
    *validate_calls = ws->validate_calls;
    *begin_calls = ws->begin_calls;
    *getnext_calls = ws->getnext_calls;
    *end_calls = ws->end_calls;
    *active = ws->active;
}

static void
append_instrumentation(StringInfo result,
                       const GgcBatchInstrumentation *i)
{
    appendStringInfo(result,
        ",\"instrumentation\":{"
        "\"parent_bindings\":%llu,\"endpoint_requests\":%llu,"
        "\"shared_parent_requests\":%llu,\"endpoint_batches\":%llu,"
        "\"candidate_batches\":%llu,\"candidates_received\":%llu,"
        "\"candidate_bytes\":%llu,\"heap_page_groups\":%llu,"
        "\"prefetch_submitted\":%llu,\"prefetch_already_cached\":%llu,"
        "\"prefetch_io_started\":%llu,\"tableam_fetches\":%llu,"
        "\"visibility_rejects\":%llu,\"visibility_reuses\":%llu,"
        "\"hot_redirects\":%llu,\"restored_bindings\":%llu,"
        "\"shared_blks_hit\":%llu,\"shared_blks_read\":%llu,"
        "\"rescan_count\":%llu,\"first_row_us\":%llu,"
        "\"peak_candidate_count\":%u,\"peak_candidate_bytes\":%zu,"
        "\"peak_inflight_pages\":%u,\"peak_pins\":%u,"
        "\"peak_restore_bytes\":%zu,\"small_batches\":%llu,"
        "\"first_row_batches\":%llu,\"last_reason\":%d}",
        (unsigned long long) i->parent_bindings,
        (unsigned long long) i->endpoint_requests,
        (unsigned long long) i->shared_parent_requests,
        (unsigned long long) i->endpoint_batches,
        (unsigned long long) i->candidate_batches,
        (unsigned long long) i->candidates_received,
        (unsigned long long) i->candidate_bytes,
        (unsigned long long) i->heap_page_groups,
        (unsigned long long) i->prefetch_submitted,
        (unsigned long long) i->prefetch_already_cached,
        (unsigned long long) i->prefetch_io_started,
        (unsigned long long) i->tableam_fetches,
        (unsigned long long) i->visibility_rejects,
        (unsigned long long) i->visibility_reuses,
        (unsigned long long) i->hot_redirects,
        (unsigned long long) i->restored_bindings,
        (unsigned long long) i->shared_blks_hit,
        (unsigned long long) i->shared_blks_read,
        (unsigned long long) i->rescan_count,
        (unsigned long long) i->first_row_us,
        i->peak_candidate_count, i->peak_candidate_bytes,
        i->peak_inflight_pages, i->peak_pins, i->peak_restore_bytes,
        (unsigned long long) i->small_batches,
        (unsigned long long) i->first_row_batches, (int) i->last_reason);
}

typedef struct TestBatchViewCursor
{
    GgcBatchView views[3];
    GgcBatchBindingView bindings[3];
    uint32 count;
    uint32 pos;
    uint32 first_count;
    uint32 max_count;
    uint64 returned;
} TestBatchViewCursor;

/* A reuse hint must compare every immutable field, not just the index OID. */
static void
check_rescan_scope(GgcBatchState *state, const GgcAdjProviderV2 *provider,
                   const GgcOpenRequestV2 *request)
{
    GgcOpenRequestV2 changed;

    if (!GgcBatchCanRescan(state, provider, request) ||
        GgcBatchCanRescan(state, NULL, request))
        elog(ERROR, "graph batch reuse provider check failed");
#define CHECK_CHANGED(field, value) \
    do { \
        changed = *request; \
        changed.field = (value); \
        if (GgcBatchCanRescan(state, provider, &changed)) \
            elog(ERROR, "graph batch reused changed scope: %s", #field); \
    } while (0)
    CHECK_CHANGED(struct_size, 0);
    CHECK_CHANGED(abi_version, 0);
    CHECK_CHANGED(estate, NULL);
    CHECK_CHANGED(scan_context, NULL);
    CHECK_CHANGED(resource_owner, NULL);
    CHECK_CHANGED(snapshot, NULL);
    CHECK_CHANGED(command_id, request->command_id + 1);
    CHECK_CHANGED(effective_role, InvalidOid);
    CHECK_CHANGED(security_context, request->security_context ^ 1);
    CHECK_CHANGED(graph_oid, request->graph_oid + 1);
    CHECK_CHANGED(edge_relid, InvalidOid);
    CHECK_CHANGED(index_relid, InvalidOid);
    CHECK_CHANGED(source_attnum, 0);
    CHECK_CHANGED(destination_attnum, 0);
    CHECK_CHANGED(endpoint_type, InvalidOid);
    CHECK_CHANGED(endpoint_collation, request->endpoint_collation + 1);
    CHECK_CHANGED(endpoint_opfamily, InvalidOid);
    CHECK_CHANGED(endpoint_domain, request->endpoint_domain + 1);
    CHECK_CHANGED(direction, (GgcDirection) 0);
    CHECK_CHANGED(required_caps, request->required_caps ^ 1);
    CHECK_CHANGED(catalog_generation, request->catalog_generation + 1);
    CHECK_CHANGED(build_generation, request->build_generation + 1);
#undef CHECK_CHANGED
    changed = *request;
    changed.budget.max_candidates++;
    if (!GgcBatchCanRescan(state, provider, &changed))
        elog(ERROR, "graph batch reuse rejected a mutable budget");
}

static bool
test_batch_next(GgcBatchState *state, GgcBatchResult *row,
                TestBatchViewCursor *cursor, bool use_view, bool use_bulk,
                bool mixed, bool use_bindings, bool mixed_bindings,
                Datum *identity, bool *isnull)
{
    GgcBatchView local;
    const GgcBatchView *view;

    if (use_bindings || (mixed_bindings && cursor->returned % 4 == 0))
    {
        const GgcBatchBindingView *binding;
        const GgcBatchTupleView *tuple;

        if (cursor->pos >= cursor->count)
        {
            cursor->count = GgcBatchNextBindings(state, cursor->bindings,
                mixed_bindings ? 1 : lengthof(cursor->bindings));
            cursor->pos = 0;
            if (!cursor->count)
                return false;
            if (!cursor->first_count)
                cursor->first_count = cursor->count;
            cursor->max_count = Max(cursor->max_count, cursor->count);
            for (uint32 i = 0; i < cursor->count; i++)
            {
                const GgcBatchTupleView *a = cursor->bindings[i].tuple_view;

                if (a->restore_generation != cursor->bindings[0].tuple_view->restore_generation)
                    elog(ERROR, "graph batch references crossed a restore lifetime");
                for (uint32 j = 0; j < i; j++)
                {
                    const GgcBatchTupleView *b = cursor->bindings[j].tuple_view;

                    if ((a->fetched_index == b->fetched_index) != (a == b))
                        elog(ERROR, "graph batch did not share physical tuple identity");
                }
            }
        }
        binding = &cursor->bindings[cursor->pos++];
        tuple = binding->tuple_view;
        row->parent_id = binding->parent_id;
        row->parent_ordinal = binding->parent_ordinal;
        row->candidate = tuple->candidate;
        row->visible_tid = tuple->visible_tid;
        row->slot = NULL;
        row->restore_generation = tuple->restore_generation;
        row->fetched_index = tuple->fetched_index;
        row->fetched_count = tuple->fetched_count;
        row->candidate_parent_count = tuple->candidate_parent_count;
        *identity = GgcBatchTupleViewGetAttr(tuple, 1, isnull);
        cursor->returned++;
        return true;
    }
    else if (use_bulk || (mixed_bindings && cursor->returned % 4 == 1))
    {
        if (cursor->pos >= cursor->count)
        {
            cursor->count = GgcBatchNextViews(state, cursor->views,
                mixed_bindings ? 1 : lengthof(cursor->views));
            cursor->pos = 0;
            if (!cursor->count)
                return false;
            if (!cursor->first_count)
                cursor->first_count = cursor->count;
            cursor->max_count = Max(cursor->max_count, cursor->count);
            for (uint32 i = 1; i < cursor->count; i++)
                if (cursor->views[i].restore_generation != cursor->views[0].restore_generation)
                    elog(ERROR, "graph batch views crossed a restore lifetime");
        }
        view = &cursor->views[cursor->pos++];
    }
    else if (use_view || (mixed && cursor->returned % 2 == 0) ||
             (mixed_bindings && cursor->returned % 4 == 2))
    {
        if (!GgcBatchNextView(state, &local))
            return false;
        view = &local;
    }
    else
    {
        if (!GgcBatchNext(state, row))
            return false;
        *identity = slot_getattr(row->slot, 1, isnull);
        cursor->returned++;
        return true;
    }
    row->parent_id = view->parent_id;
    row->parent_ordinal = view->parent_ordinal;
    row->candidate = *view->candidate;
    row->visible_tid = view->visible_tid;
    row->slot = NULL;
    row->restore_generation = view->restore_generation;
    row->fetched_index = view->fetched_index;
    row->fetched_count = view->fetched_count;
    row->candidate_parent_count = view->candidate_parent_count;
    *identity = GgcBatchViewGetAttr(view, 1, isnull);
    cursor->returned++;
    return true;
}

extern "C" Datum
test_graph_batch(PG_FUNCTION_ARGS)
{
    Datum *keys;
    Datum *ordinals;
    bool *key_nulls;
    bool *ordinal_nulls;
    int nkeys;
    int nordinals;
    int max_endpoints = PG_GETARG_INT32(5);
    int max_candidates = PG_GETARG_INT32(6);
    int max_pages = PG_GETARG_INT32(7);
    int candidate_bytes = PG_GETARG_INT32(8);
    int restore_bytes = PG_GETARG_INT32(9);
    bool first_row = PG_GETARG_BOOL(10);
    int small_threshold = PG_GETARG_INT32(11);
    int small_limit = PG_GETARG_INT32(12);
    bool prefetch = PG_GETARG_BOOL(13);
    int diagnostic_mode = PG_GETARG_INT32(14);
    int raw_mode = diagnostic_mode % 23;
    int lease_mode = diagnostic_mode / 23;
    bool lease_enabled = false;
    uint64 lease_groups = 0;
    int mode = raw_mode == 22 ? 0 : raw_mode >= 17 ? raw_mode - 17 :
        raw_mode == 16 ? 3 : raw_mode >= 11 ? raw_mode - 11 :
        raw_mode == 10 ? 0 : raw_mode >= 5 ? raw_mode - 5 : raw_mode;
    bool use_view = raw_mode >= 5 && raw_mode < 10;
    bool use_bulk = raw_mode >= 11 && raw_mode <= 16;
    bool mixed = raw_mode == 10;
    bool use_bindings = raw_mode >= 17 && raw_mode <= 21;
    bool mixed_bindings = raw_mode == 22;
    int pause_ms = PG_GETARG_INT32(15);
    EState *estate;
    Snapshot snapshot;
    GgcOpenRequestV2 request;
    GgcBatchOptions options;
    GgcBatchParent *parents;
    GgcBatchState *state;
    GgcBatchResult row;
    TestBatchViewCursor view_cursor;
    Datum edge_identity = (Datum) 0;
    bool edge_identity_isnull = false;
    GgcBatchInstrumentation instrumentation;
    const GgcAdjProviderV2 *provider;
    Relation index;
    StringInfoData result;
    bool first = true;
    uint64 rows = 0;
    uint64 qual_calls = 0;
    int phases = mode == 3 ? 2 : 1;
    TestWrappedSessionState *ws;

    MemSet(&request, 0, sizeof(request));
    MemSet(&options, 0, sizeof(options));
    MemSet(&view_cursor, 0, sizeof(view_cursor));
    MemSet(&instrumentation, 0, sizeof(instrumentation));

    if (max_endpoints <= 0 || max_candidates <= 0 || max_pages < 4 ||
        candidate_bytes <= 0 || restore_bytes <= 0 || small_threshold < 0 ||
        small_limit <= 0 || diagnostic_mode < 0 || diagnostic_mode > 68 ||
        pause_ms < 0 || pause_ms > 15000)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid graph batch diagnostic options")));
    deconstruct_array(PG_GETARG_ARRAYTYPE_P(3), INT8OID, sizeof(int64),
                      FLOAT8PASSBYVAL, TYPALIGN_DOUBLE,
                      &keys, &key_nulls, &nkeys);
    deconstruct_array(PG_GETARG_ARRAYTYPE_P(4), INT8OID, sizeof(int64),
                      FLOAT8PASSBYVAL, TYPALIGN_DOUBLE,
                      &ordinals, &ordinal_nulls, &nordinals);
    if (nkeys <= 0 || nkeys != nordinals || nkeys > 10000)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("parent key and ordinal arrays must have equal bounded length")));
    parents = (GgcBatchParent *) palloc0(sizeof(*parents) * (size_t) nkeys);
    for (int i = 0; i < nkeys; i++)
    {
        if (key_nulls[i] || ordinal_nulls[i])
            ereport(ERROR,
                    (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                     errmsg("null graph batch parent is unsupported")));
        parents[i].parent_id = (uint64) (1000 + i);
        parents[i].parent_ordinal = (uint64) DatumGetInt64(ordinals[i]);
        parents[i].key = Int64GetDatum(DatumGetInt64(keys[i]));
    }

    estate = CreateExecutorState();
    snapshot = RegisterSnapshot(GetActiveSnapshot());
    estate->es_snapshot = snapshot;
    request.struct_size = sizeof(request);
    request.abi_version = GGC_ADJ_ABI_VERSION;
    request.estate = estate;
    request.scan_context = estate->es_query_cxt;
    request.resource_owner = t_thrd.utils_cxt.CurrentResourceOwner;
    request.snapshot = snapshot;
    request.command_id = GetCurrentCommandId(false);
    GetUserIdAndSecContext(&request.effective_role, &request.security_context);
    request.edge_relid = PG_GETARG_OID(0);
    request.index_relid = PG_GETARG_OID(1);
    request.source_attnum = 2;
    request.destination_attnum = 3;
    request.endpoint_type = INT8OID;
    request.endpoint_domain = 77;
    request.direction = (GgcDirection) PG_GETARG_INT32(2);
    request.required_caps = GGC_CAP_ROOT_TID | GGC_CAP_COMPLETE_CANDIDATES |
        GGC_CAP_BATCH | GGC_CAP_PAUSE_RESUME | GGC_CAP_SSI;
    request.budget.max_endpoints = (uint32) max_endpoints;
    request.budget.max_candidates = (uint32) max_candidates;
    request.budget.max_inflight_pages = (uint32) max_pages;
    request.budget.max_pins = 4;
    request.budget.max_candidate_bytes = (Size) candidate_bytes;
    request.budget.max_restore_bytes = (Size) restore_bytes;
    request.budget.preserve_order = (lease_mode != 1);
    index = index_open(request.index_relid, AccessShareLock);
    provider = GgcGetIndexAdjProvider(index);
    if (provider == NULL)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("index does not provide graph adjacency access")));
    request.endpoint_opfamily = InvalidOid;
    {
        int nkeyatts = graph_index_nkeyatts(index);
        for (int i = 0; i < nkeyatts; i++)
            if (index->rd_index->indkey.values[i] ==
                (request.direction == GGC_OUT ? 2 : 3))
            {
                request.endpoint_opfamily = index->rd_opfamily[i];
                break;
            }
    }
    index_close(index, AccessShareLock);
    options.struct_size = sizeof(options);
    options.version = GGC_BATCH_EXEC_VERSION;
    options.prefetch = prefetch;
    options.first_row = first_row;
    options.small_parent_threshold = (uint32) small_threshold;
    options.small_candidate_limit = (uint32) small_limit;
    if (mode == 1 || mode == 2 || mode == 4)
        provider = GetTestWrappedGraphProvider(provider, mode, pause_ms);
    state = GgcBatchBegin(provider, &request, parents, (uint32) nkeys, &options);
    if (lease_mode)
        lease_enabled = GgcBatchEnableIndexLease(state);
    if (raw_mode == 16)
        check_rescan_scope(state, provider, &request);

    initStringInfo(&result);
    appendStringInfoString(&result, "{\"rows\":[");
    for (int phase = 0; phase < phases; phase++)
    {
        view_cursor.count = view_cursor.pos = 0;
        if (phase > 0 && raw_mode == 16)
            GgcBatchResetInstrumentation(state);
        if (phase > 0)
        {
            GgcBatchRescan(state, &request, parents, (uint32) nkeys, &options);
            if (lease_mode)
                lease_enabled = GgcBatchEnableIndexLease(state);
        }
        while (test_batch_next(state, &row, &view_cursor, use_view, use_bulk,
                               mixed, use_bindings, mixed_bindings,
                               &edge_identity, &edge_identity_isnull))
        {
            bool isnull = edge_identity_isnull;
            int64 edge_id = DatumGetInt64(edge_identity);
            int64 opposite = DatumGetInt64(row.candidate.opposite_key);
            bool qual_pass;

            if (isnull || !row.candidate.opposite_key_available ||
                row.candidate.opposite_isnull)
                elog(ERROR, "graph batch diagnostic received an incomplete visible edge");
            /* Deliberately parent-correlated and evaluated once per restored row. */
            qual_calls++;
            qual_pass = ((edge_id + (int64) row.parent_id) & 1) == 0;
            if (rows++ >= 20000)
                elog(ERROR, "graph batch diagnostic output limit exceeded");
            if (!first)
                appendStringInfoChar(&result, ',');
            first = false;
            appendStringInfo(&result,
                "{\"phase\":%d,\"parent_id\":%llu,\"parent_ordinal\":%llu,"
                "\"request\":%u,\"candidate_ordinal\":%llu,\"edge_id\":%lld,"
                "\"opposite\":%lld,\"root_tid\":\"(%u,%u)\","
                "\"visible_tid\":\"(%u,%u)\",\"qual_pass\":%s,"
                "\"restore_generation\":%llu,\"fetched_index\":%u,"
                "\"fetched_count\":%u,\"candidate_parent_count\":%u}",
                phase, (unsigned long long) row.parent_id,
                (unsigned long long) row.parent_ordinal,
                row.candidate.request_id,
                (unsigned long long) row.candidate.original_ordinal,
                (long long) edge_id, (long long) opposite,
                ItemPointerGetBlockNumber(&row.candidate.root_tid),
                ItemPointerGetOffsetNumber(&row.candidate.root_tid),
                ItemPointerGetBlockNumber(&row.visible_tid),
                ItemPointerGetOffsetNumber(&row.visible_tid),
                qual_pass ? "true" : "false",
                (unsigned long long) row.restore_generation,
                row.fetched_index, row.fetched_count, row.candidate_parent_count);
        }
    }
    GgcBatchGetInstrumentation(state, &instrumentation);
    lease_groups = GgcBatchGetIndexLeaseGroups(state);
    GgcBatchEnd(state);
    appendStringInfo(&result, "],\"row_count\":%llu,\"qual_calls\":%llu",
        (unsigned long long) rows, (unsigned long long) qual_calls);
    append_instrumentation(&result, &instrumentation);
    if (lease_mode)
        appendStringInfo(&result, ",\"lease_enabled\":%s,\"lease_groups\":%llu",
            lease_enabled ? "true" : "false", (unsigned long long) lease_groups);
    appendStringInfo(&result, ",\"first_view_count\":%u,\"max_view_count\":%u",
        view_cursor.first_count, view_cursor.max_count);
    ws = get_wrapped_state(false);
    appendStringInfo(&result, ",\"wrapper_active_after_end\":%d}",
        ws ? ws->active : 0);
    UnregisterSnapshot(snapshot);
    FreeExecutorState(estate);
    PG_RETURN_TEXT_P(cstring_to_text(result.data));
}

extern "C" Datum
test_graph_batch_cleanup_state(PG_FUNCTION_ARGS)
{
    TestWrappedSessionState *ws = get_wrapped_state(false);
    char *result = psprintf("{\"active\":%d,\"end_calls\":%llu}",
        ws ? ws->active : 0,
        (unsigned long long) (ws ? ws->end_calls : 0));

    PG_RETURN_TEXT_P(cstring_to_text(result));
}
