/* GraphExpand adapter for the same MVCC cursor used by the graph_adj AM.
 * Included by graphadj.cpp. The AM owns directory, slot and page lifetimes. */
#include "graph/graph_adj_provider.h"

#define GA_PROVIDER_CAPS (GGC_CAP_OUT | GGC_CAP_IN | GGC_CAP_COMPLETE_CANDIDATES | \
    GGC_CAP_ROOT_TID | GGC_CAP_RESCAN | GGC_CAP_SSI | GGC_CAP_BATCH | \
    GGC_CAP_PAUSE_RESUME | GGC_CAP_HANDLE_INPUT | GGC_CAP_HANDLE_OUTPUT | \
    GGC_CAP_BUILD_GENERATION | GGC_CAP_STARTUP_REUSE | GGC_CAP_PATH_INDEPENDENT | \
    GGC_CAP_COLUMN_ACL)

static const GgcProviderRef ga_provider_ref = {
    sizeof(GgcProviderRef), GGC_ADJ_ABI_VERSION, InvalidOid, 5, {"graph_adj_v10"}
};

struct GaProviderScan {
    GgcOpenRequestV2 request;
    Relation edge;
    Relation index;
    int dir;
    uint64 inval_count;
    uint32 req_idx;
    uint32 capacity;
    uint64 ordinal;
    bool active;
    GgcEndpointRequestV2 *requests;
    GgcEndpointRequestV2 singleton;
    GgcEndpointHandleV2 output;
    GgcProviderInstrumentation instr;
    GaCursor cursor;
};

static bool ga_provider_reject(GgcRejectReason *reason, GgcRejectReason value)
{
    if (reason)
        *reason = value;
    return false;
}

static bool ga_request_valid(const GgcOpenRequestV2 *r, GgcRejectReason *reason)
{
    if (reason)
        *reason = GGC_ACCEPT;
    if (!GgcAdjScopeValid(r, reason))
        return false;
    if ((r->required_caps & ~GA_PROVIDER_CAPS) ||
        (r->direction != GGC_OUT && r->direction != GGC_IN))
        return ga_provider_reject(reason, GGC_REJECT_CAPABILITY);
    if (!r->requests || !r->request_count || !GgcBatchBudgetIsBounded(&r->budget) ||
        r->request_count > r->budget.max_endpoints ||
        r->budget.max_candidate_bytes < sizeof(GgcAdjItemV2) ||
        r->request_count > Min(MaxAllocSize, r->budget.max_restore_bytes) / sizeof(*r->requests))
        return ga_provider_reject(reason, GGC_REJECT_RESOURCE);
    /* GraphExpand emits increasing request IDs. Check unordered batches too. */
    for (uint32 i = 1; i < r->request_count; i++) {
        if (r->requests[i].request_id <= r->requests[i - 1].request_id) {
            for (; i < r->request_count; i++)
                for (uint32 j = 0; j < i; j++)
                    if (r->requests[i].request_id == r->requests[j].request_id)
                        return ga_provider_reject(reason, GGC_REJECT_SHAPE);
            break;
        }
    }
    return true;
}

static bool ga_provider_relation_valid(const GgcOpenRequestV2 *r, Relation edge, Relation index,
                                       GgcRejectReason *reason)
{
    if (!edge || !index || RelationGetRelid(edge) != r->edge_relid ||
        RelationGetRelid(index) != r->index_relid || !graph_rel_is_row_table(edge) ||
        RELATION_IS_OTHER_TEMP(edge) || index->rd_rel->relam != GRAPHADJ_AM_OID ||
        !index->rd_index || index->rd_index->indrelid != r->edge_relid ||
        !index->rd_index->indisvalid || !index->rd_index->indisready ||
        !graph_index_xmin_valid(index) || graph_index_nkeyatts(index) != 2 ||
        RelationGetIndexPredicate(index) != NIL || RelationGetIndexExpressions(index) != NIL)
        return ga_provider_reject(reason, GGC_REJECT_SHAPE);
    TupleDesc desc = RelationGetDescr(edge);
    const AttrNumber *keys = index->rd_index->indkey.values;
    if (r->source_attnum == r->destination_attnum ||
        !((keys[0] == r->source_attnum && keys[1] == r->destination_attnum) ||
          (keys[1] == r->source_attnum && keys[0] == r->destination_attnum)))
        return ga_provider_reject(reason, GGC_REJECT_SHAPE);
    AttrNumber probe = r->direction == GGC_OUT ? r->source_attnum : r->destination_attnum;
    if (r->endpoint_type != INT8OID || OidIsValid(r->endpoint_collation) ||
        r->endpoint_opfamily != index->rd_opfamily[keys[0] == probe ? 0 : 1])
        return ga_provider_reject(reason, GGC_REJECT_TYPE);
    for (int i = 0; i < 2; i++) {
        if (keys[i] <= 0 || keys[i] > desc->natts)
            return ga_provider_reject(reason, GGC_REJECT_SHAPE);
        Form_pg_attribute attr = TupleDescAttr(desc, keys[i] - 1);
        if (attr->attisdropped || !attr->attnotnull || attr->atttypid != INT8OID ||
            index->rd_opcintype[i] != INT8OID)
            return ga_provider_reject(reason, GGC_REJECT_TYPE);
    }
    if (graph_rel_has_rls(edge) ||
        (pg_class_aclcheck(r->edge_relid, r->effective_role, ACL_SELECT) != ACLCHECK_OK &&
         (!(r->required_caps & GGC_CAP_COLUMN_ACL) ||
          !GgcSelectColumnAllowed(r->edge_relid, keys[0], r->effective_role) ||
          !GgcSelectColumnAllowed(r->edge_relid, keys[1], r->effective_role))))
        return ga_provider_reject(reason, GGC_REJECT_SECURITY);
    if (!r->build_generation || ga_generation(index) != r->build_generation)
        return ga_provider_reject(reason, GGC_REJECT_GENERATION);
    return true;
}

static bool ga_provider_validate_open(const GgcOpenRequestV2 *r, Relation edge, Relation index,
                                      GgcRejectReason *reason)
{
    return ga_request_valid(r, reason) && ga_provider_relation_valid(r, edge, index, reason);
}

static bool ga_provider_validate(const GgcOpenRequestV2 *r, GgcRejectReason *reason)
{
    if (!ga_request_valid(r, reason))
        return false;
    Relation edge = table_open(r->edge_relid, AccessShareLock);
    Relation index = index_open(r->index_relid, AccessShareLock);
    bool ok = ga_provider_relation_valid(r, edge, index, reason);
    index_close(index, AccessShareLock);
    table_close(edge, AccessShareLock);
    return ok;
}

static void ga_provider_reset(GaProviderScan *s, const GgcOpenRequestV2 *r)
{
    if (r->request_count > s->capacity) {
        Size bytes = sizeof(*s->requests) * r->request_count;
        if (r->request_count == 1)
            s->requests = &s->singleton;
        else if (s->capacity > 1)
            s->requests = (GgcEndpointRequestV2 *)repalloc(s->requests, bytes);
        else
            s->requests = (GgcEndpointRequestV2 *)MemoryContextAlloc(r->scan_context, bytes);
        s->capacity = r->request_count;
    }
    memcpy(s->requests, r->requests, r->request_count * sizeof(*s->requests));
    s->request = *r;
    s->request.requests = s->requests;
    s->active = false;
    s->req_idx = 0;
    s->ordinal = 0;
}

static GgcAdjScanV2 *ga_provider_begin(const GgcOpenRequestV2 *r)
{
    GgcRejectReason reason;
    if (!ga_request_valid(r, &reason))
        elog(ERROR, "invalid graph_adj provider request (%d)", reason);
    /* The caller already owns a dedicated scan context. Avoid creating
     * a nested context or clearing a whole page of cursor scratch for
     * a singleton. ga_start initializes all live fields before reading. */
    GaProviderScan *s = (GaProviderScan *)MemoryContextAlloc(r->scan_context, sizeof(GaProviderScan));
    MemSet(s, 0, offsetof(GaProviderScan, cursor));
    s->edge = table_open(r->edge_relid, AccessShareLock);
    s->index = index_open(r->index_relid, AccessShareLock);
    if (!ga_provider_relation_valid(r, s->edge, s->index, &reason))
        elog(ERROR, "invalid graph_adj provider relation (%d)", reason);
    if (IsolationIsSerializable())
        PredicateLockRelation(s->edge, r->snapshot);
    s->inval_count = SharedInvalidMessageCounter;
    AttrNumber probe = r->direction == GGC_OUT ? r->source_attnum : r->destination_attnum;
    s->dir = s->index->rd_index->indkey.values[0] == probe ? 0 : 1;
    s->output.provider = ga_provider_ref;
    s->output.index_relid = r->index_relid;
    s->output.endpoint_domain = r->endpoint_domain;
    s->output.slot_generation = s->output.build_generation = r->build_generation;
    ga_provider_reset(s, r);
    return (GgcAdjScanV2 *)s;
}

static void ga_provider_rescan(GgcAdjScanV2 *scan, const GgcOpenRequestV2 *r)
{
    GaProviderScan *s = (GaProviderScan *)scan;
    GgcRejectReason reason;
    if (!ga_request_valid(r, &reason))
        elog(ERROR, "invalid graph_adj provider rescan (%d)", reason);
    const GgcOpenRequestV2 *prev = &s->request;
#define GA_SAME(f) (prev->f == r->f)
    if (!(GA_SAME(estate) && GA_SAME(scan_context) && GA_SAME(resource_owner) &&
          GA_SAME(snapshot) && GA_SAME(command_id) && GA_SAME(effective_role) &&
          GA_SAME(security_context) && GA_SAME(graph_oid) && GA_SAME(edge_relid) &&
          GA_SAME(index_relid) && GA_SAME(source_attnum) && GA_SAME(destination_attnum) &&
          GA_SAME(endpoint_type) && GA_SAME(endpoint_collation) && GA_SAME(endpoint_opfamily) &&
          GA_SAME(endpoint_domain) && GA_SAME(direction) && GA_SAME(required_caps) &&
          GA_SAME(catalog_generation) && GA_SAME(build_generation)))
        elog(ERROR, "graph_adj provider rescan changed scope");
#undef GA_SAME
    if (s->inval_count != SharedInvalidMessageCounter) {
        if (!ga_provider_relation_valid(r, s->edge, s->index, &reason))
            elog(ERROR, "stale graph_adj provider (%d)", reason);
        s->inval_count = SharedInvalidMessageCounter;
    }
    ga_provider_reset(s, r);
}

static inline void ga_provider_start(GaProviderScan *s)
{
    CHECK_FOR_INTERRUPTS();
    const GgcEndpointRequestV2 *req = &s->requests[s->req_idx];
    const GgcEndpointHandleV2 *h = &req->handle;
    uint64 hint = 0;
    if (h->origin == GGC_HANDLE_PERSISTED_ADJACENCY && h->slot_id != 0 &&
        h->slot_generation == s->request.build_generation &&
        GgcEndpointHandleScopeMatches(h, &ga_provider_ref, s->request.index_relid,
            s->request.build_generation, s->request.endpoint_domain)) {
        hint = h->slot_id;
        s->instr.ref_direct_lookups++;
    } else {
        s->instr.ref_fallbacks += h->origin != GGC_HANDLE_NONE;
        s->instr.directory_lookups++;
    }
    ga_start(&s->cursor, s->index, DatumGetInt64(req->key), s->dir, hint);
    s->instr.slot_dereferences++;
    s->active = true;
}

static inline IndexTuple ga_provider_advance(GaProviderScan *s, int64 *key, uint64 *slot)
{
    while (s->req_idx < s->request.request_count) {
        if (!s->active)
            ga_provider_start(s);
        IndexTuple tuple = ga_next(&s->cursor, s->index, s->request.snapshot, key, slot);
        if (tuple) {
            s->instr.physical_candidates++;
            return tuple;
        }
        s->req_idx++;
        s->active = false;
    }
    return NULL;
}

static inline IndexTuple ga_provider_item(GaProviderScan *s, GgcAdjItemV2 *item)
{
    int64 key;
    uint64 slot;
    IndexTuple tuple = ga_provider_advance(s, &key, &slot);
    if (tuple) {
        item->request_id = s->requests[s->req_idx].request_id;
        item->original_ordinal = s->ordinal++;
        item->edge_relid = s->request.edge_relid;
        item->root_tid = tuple->t_tid;
        item->opposite_key = Int64GetDatum(key);
        item->opposite_key_available = true;
        item->opposite_isnull = false;
        s->output.slot_id = slot;
        s->output.origin = slot ? GGC_HANDLE_PERSISTED_ADJACENCY : GGC_HANDLE_NONE;
        item->opposite_handle = s->output;
        item->descriptor_generation = s->request.build_generation;
    }
    return tuple;
}

static inline GaProviderScan *ga_checked_scan(GgcAdjScanV2 *scan)
{
    GaProviderScan *s = (GaProviderScan *)scan;
    GgcRejectReason reason;
    if (!GgcAdjScopeValid(&s->request, &reason))
        elog(ERROR, "graph_adj scan scope changed (%d)", reason);
    return s;
}

Relation GgcGraphAdjIndex(GgcAdjScanV2 *scan)
{
    return ((GaProviderScan *)scan)->index;
}

IndexTuple GgcGraphAdjRead(GgcAdjScanV2 *scan, GgcAdjItemV2 *item)
{
    return ga_provider_item(ga_checked_scan(scan), item);
}

/* Endpoint-only scans never need to reconstruct a complete index tuple.
 * With the page latched, touch only the certified frozen portion. A delete,
 * a general tuple, or a batch boundary leaves a suffix for the ordinary
 * detached MVCC cursor. No transaction status lookup under the page lock. */
template<bool borrowed>
static inline uint32 ga_unpack_endpoints(GaCursor *c, const char *data, Snapshot snapshot,
                                         int64 *keys, uint64 *slots, uint32 capacity)
{
    /* Keep the resume offset in a register across the run. Output array
     * writes must not force reloads of the cursor on every decoded edge. */
    uint32 n = 0;
    uint16 pos = c->pos;
    const uint16 stride = c->stride;
    const uint16 used = c->used;
    if (c->packed) {
        const uint16 prefix = c->prefix;
        while (n < capacity && pos < prefix) {
            const GaBaseEdge *e = (const GaBaseEdge *)(data + pos);
            if (unlikely(TransactionIdIsValid(e->xmax))) {
                if (borrowed)
                    break;
                if (!ga_base_visible(e, snapshot)) {
                    pos += stride;
                    continue;
                }
            }
            pos += stride;
            keys[n] = e->other;
            slots[n++] = ga_base_slot(e);
        }
    } else if (stride) {
        const uint32 count = Min((uint32)((used - pos) / stride), capacity);
        const uint16 keyOff = c->keyOff;
        const char *row = data + pos;
        for (; n < count; ++n, row += stride) {
            memcpy(keys + n, row + keyOff, sizeof(int64));
            slots[n] = ((const GaEdge *)row)->opposite;
        }
        c->pos = pos + count * stride;
        return n;
    }
    if (!borrowed) {
        const int col = 1 - c->dir;
        while (n < capacity && pos < used) {
            GaEdge *e = (GaEdge *)((char *)c->data + pos);
            pos += ga_record_size(e, used - pos);
            if ((e->xmin != FrozenTransactionId || TransactionIdIsValid(e->xmax)) && !ga_visible(e, snapshot))
                continue;
            keys[n] = ga_key((IndexTuple)(e + 1), col);
            slots[n++] = e->opposite;
        }
    }
    c->pos = pos;
    return n;
}

uint32 GgcGraphAdjReadEndpoints(GgcAdjScanV2 *scan, int64 *keys, uint64 *slots, uint32 capacity)
{
    GaProviderScan *s = ga_checked_scan(scan);
    GaCursor *c = &s->cursor;
    uint32 n = 0;
    while (n < capacity && s->req_idx < s->request.request_count) {
        if (!s->active)
            ga_provider_start(s);
        Assert(!c->filter);
        if (c->pos < c->used) {
            n += ga_unpack_endpoints<false>(c, (const char *)c->data, s->request.snapshot,
                                            keys + n, slots + n, capacity - n);
            if (n == capacity)
                break;
        }
        if (c->next == InvalidBlockNumber) {
            s->req_idx++;
            s->active = false;
            continue;
        }
        const char *data;
        Buffer b = ga_read_run(c, s->index, &data);
        n += ga_unpack_endpoints<true>(c, data, s->request.snapshot, keys + n, slots + n, capacity - n);
        if (c->pos < c->used)
            memcpy((char *)c->data + c->pos, data + c->pos, c->used - c->pos);
        UnlockReleaseBuffer(b);
    }
    s->instr.physical_candidates += n;
    s->ordinal += n;
    return n;
}

static int ga_provider_getnext(GgcAdjScanV2 *scan, GgcAdjItemV2 *items, int capacity)
{
    GaProviderScan *s = ga_checked_scan(scan);
    int n = 0;
    while (n < capacity && ga_provider_item(s, items + n))
        n++;
    return n;
}

static void ga_provider_end(GgcAdjScanV2 *scan)
{
    GaProviderScan *s = (GaProviderScan *)scan;
    index_close(s->index, AccessShareLock);
    table_close(s->edge, AccessShareLock);
    if (s->capacity > 1)
        pfree(s->requests);
    pfree(s);
}

static bool ga_provider_estimate(const GgcEstimateRequestV2 *, GgcEstimateV2 *est)
{
    MemSet(est, 0, sizeof(*est));
    est->uncertainty_unknown = true;
    return false;
}

static uint64 ga_provider_generation(Oid, Oid)
{
    /* Generation is specific to the index, resolved via the metadata ops. */
    return 0;
}

static void ga_provider_instrumentation(GgcAdjScanV2 *scan, GgcProviderInstrumentation *out)
{
    if (out)
        *out = ((GaProviderScan *)scan)->instr;
}

const GgcAdjProviderV2 *GetGgcGraphAdjProvider(void)
{
    static const GgcAdjProviderV2 provider = {
        sizeof(GgcAdjProviderV2), GGC_ADJ_ABI_VERSION, ga_provider_ref, GA_PROVIDER_CAPS,
        ga_provider_validate, ga_provider_estimate, ga_provider_begin, ga_provider_getnext,
        ga_provider_rescan, ga_provider_end, ga_provider_generation, ga_provider_instrumentation
    };
    return &provider;
}

const GgcProviderSetupOps *GetGgcGraphAdjProviderSetupOps(void)
{
    static const GgcProviderSetupOps ops = {
        sizeof(GgcProviderSetupOps), GGC_PROVIDER_SETUP_VERSION, ga_provider_validate_open, true
    };
    return &ops;
}

const GgcIndexMetadataOps *GetGgcGraphAdjMetadataOps(void)
{
    static const GgcIndexMetadataOps ops = {
        sizeof(GgcIndexMetadataOps), GGC_INDEX_METADATA_VERSION, ga_generation
    };
    return &ops;
}
#undef GA_PROVIDER_CAPS
