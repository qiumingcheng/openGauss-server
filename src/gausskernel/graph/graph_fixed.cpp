/*-------------------------------------------------------------------------
 * graph_fixed.c
 *
 * A generic fixed-N expansion state machine.  The stage count is data, not
 * a switch statement or a product limit.  Every stage uses the common
 * bounded endpoint/candidate batching layer. Intermediate stages materialize
 * a bounded next frontier; the final stage streams borrowed results.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/nbtree.h"
#include "access/ubtree.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/visibilitymap.h"
#include "catalog/pg_type.h"
#include "catalog/pg_am.h"
#include "executor/executor.h"
#include "executor/instrument.h"
#include "fmgr.h"
#include "graph/graph_compat.h"
#include "graph/graph_access.h"
#include "graph/graph_adj_provider.h"
#include "graph/graph_fixed.h"
#include "graph/graph_index_capabilities.h"
#include "graph/graph_meet.h"
#include "miscadmin.h"
#include "storage/sinval.h"
#include "storage/buf/bufmgr.h"
#include "storage/predicate.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#define GGC_FIXED_VIEW_BATCH_SIZE 32U
#define GGC_ENDPOINT_CHUNK_MAX 128U
#define GGC_ENDPOINT_BATCH_MAX 128U
#define GGC_FACTOR_BUCKETS 64U
#define GGC_ENDPOINT_NODES_PER_CHUNK 64U

/* Explicit opt-in; no AGE library is loaded or cache built by this GUC. */

static bool
btree_value_provider(const GgcAdjProviderV2 *provider)
{
	const GgcIndexLeaseOps *ops = GgcGetIndexLease(provider);

	return ops && ops->btree_values;
}

typedef struct GgcFactorNode GgcFactorNode;
typedef struct GgcFactorArc
{
	struct GgcFactorArc *next;
	GgcFactorNode *prior;
	uint64 offset;
	int64 edge;
	Datum payload;
	bool isnull;
} GgcFactorArc;

struct GgcFactorNode
{
	int64 endpoint;
	GgcFactorNode *hash_next;
	GgcFactorNode *next;
};

/* Only bag execution needs incoming arcs, multiplicity and ordinals. A
 * distinct endpoint is just a key and two links (24 rather than 56 bytes
 * on 64-bit builds). The common prefix keeps the batch reader shared. */
typedef struct GgcWeightedNode
{
	GgcFactorNode node;
	GgcFactorArc *incoming;
	GgcFactorArc *last;
	uint64 paths;
	uint64 base_ordinal;
} GgcWeightedNode;

static inline GgcWeightedNode *
weighted_node(GgcFactorNode *node)
{
	return (GgcWeightedNode *) node;
}

static inline Size
factor_node_size(bool endpoint_set)
{
	return endpoint_set ? MAXALIGN(sizeof(GgcFactorNode)) :
		MAXALIGN(sizeof(GgcWeightedNode));
}

typedef struct GgcFactorLayer
{
	GgcFactorNode **buckets;
	uint32 nbuckets;
	uint32 nodes;
	/* Endpoint sets need no hash index while insertion order is increasing.
	 * On the first interior lookup or unordered insertion, index all existing
	 * nodes.  Node addresses remain stable even when a delta is moved forward. */
	MemoryContext context;
	char *node_next;
	uint32 nodes_available;
	bool bitmap_order;
	GgcFactorNode *head;
	GgcFactorNode *last;
	uint64 paths;
	/* Avoid allocating a hash table for chains/singleton frontiers. */
	GgcFactorNode singleton;
	GgcEndpointHandleV2 singleton_handle;
} GgcFactorLayer;

StaticAssertDecl(offsetof(GgcFactorLayer, singleton_handle) ==
		offsetof(GgcFactorLayer, singleton) + MAXALIGN(sizeof(GgcFactorNode)),
		"singleton endpoint handle must immediately follow the aligned node");

typedef struct GgcFactorFrame
{
	GgcFactorNode *node;
	GgcFactorArc *next;
	GgcFactorArc *chosen;
	uint64 root_pos;
} GgcFactorFrame;

typedef struct GgcOwnedFixedStage
{
	GgcFixedStagePlan plan;
	GgcFixedLocalFilter filter;
	Bitmapset *projection;
	const GgcAdjProviderV2 *provider;
	Oid			index_relid;
	uint64		build_generation;
	Oid			endpoint_opfamily;
	Oid			identity_type;
	Oid			opposite_type;
	Oid			payload_type;
	int16		payload_typlen;
	bool		payload_typbyval;
	char		payload_typalign;
	uint64		startup_inval_count;
	uint64		index_lease_batches;
	uint64		direct_index_batches;
	Relation	vertex_relation;
	Relation	vertex_index;
	IndexScanDesc vertex_scan;
	TupleTableSlot *vertex_slot;
	struct GgcOwnedFixedStage *vertex_owner;
	Buffer		vertex_vm_buffer;
	bool		vertex_index_only;
	bool		array_index_eligible;
	bool		adj_meet_cover;
	AttrNumber cover_index[2]; /* opposite endpoint, edge identity; zero = absent */
	int16		cover_offset[2]; /* fixed byte offset past MAXALIGN(IndexTupleData), -1 if dynamic */
	bool		cover_int8[2];
	ScanKeyData vertex_eq_key;
	bool		vertex_eq_key_ready;
} GgcOwnedFixedStage;

typedef struct GgcResolvedFixedAccess
{
	const GgcAdjProviderV2 *provider;
	Relation	index_relation;
	Oid			index_relid;
	uint64		build_generation;
	Oid			endpoint_opfamily;
	GgcRejectReason reject_reason;
	bool		valid;
} GgcResolvedFixedAccess;

typedef struct GgcFixedBinding
{
	uint64		ordinal;
	const struct GgcFixedBinding *parent;
	uint32		depth;
	uint64		mult;
	int64		endpoint;
	int64		edge;
	Datum		payload;
	bool		payload_isnull;
	bool		has_projection;
	GgcEndpointHandleV2 endpoint_handle;
	/* A covered prefix may append projected Datums and then null flags. */
} GgcFixedBinding;

typedef struct GgcFixedFrontier
{
	GgcFixedBinding **items;
	uint32		count;
	uint32		capacity;
	MemoryContext context;
} GgcFixedFrontier;

typedef struct GgcFixedPayloadCopy
{
	Datum		value;
	bool		valid;
} GgcFixedPayloadCopy;

/* Private factor index reader. The Provider still owns its IndexScan and
 * validates every scope transition. A slot may borrow a pinned heap tuple;
 * this is deliberately NOT an owned GgcBatchTupleView. */
typedef struct GgcFixedDirect
{
	MemoryContext context;
	const GgcAdjProviderV2 *provider;
	const GgcIndexLeaseOps *ops;
	GgcAdjScanV2 *scan;
	GgcOpenRequestV2 request;
	GgcEndpointRequestV2 endpoint;
	GgcIndexLease lease;
	uint32 lease_consumed;
	bool lease_active;
	TupleTableSlot *slot;
	GgcFactorNode *parent;
	TupleTableSlot *cover_slot;
	Buffer cover_vm;
	bool cover_eligible;
	bool adj_endpoints;
	GgcFactorNode *parent_end;
	TimestampTz started_at;
	bool first_row;
	bool eof;
	/* Optional ordinary TableAM stream, separate from the B-tree lease. */
	Relation heap;
	GraphIndexFetchData *fetch;
	GgcAdjItemV2 *candidates;
	uint32 candidate_capacity;
	uint32 candidate_count;
	uint32 candidate_pos;
	GgcProviderInstrumentation provider_counters;
	bool multi_key;
	uint32 array_count;
	uint32 array_capacity;
	uint32 array_pos;
	GgcEndpointRequestV2 *array_requests;
	GgcFactorNode **array_parents;
} GgcFixedDirect;

typedef struct GgcFactorRow
{
	GgcFactorNode *parent;
	int64 opposite;
	const GgcEndpointHandleV2 *opposite_handle;
	const GgcBatchTupleView *owned;
	TupleTableSlot *slot;
} GgcFactorRow;

typedef struct GgcPendingVertex
{
	int64 key;
	GgcEndpointHandleV2 handle;
} GgcPendingVertex;

/* Optional four-column SQL array sink. Buffers are owned by the fixed
 * execution context, never by a heap slot or a factor arena. */
typedef struct GgcFixedArrayOutput
{
	TupleTableSlot *slot;
	ExprContext *econtext;
	ArrayType *vertices;
	ArrayType *edges;
	GgcFixedTextArrayState payload_array;
	bool array_layout_valid;
	uint32 *array_element_sizes;
	Size *array_element_offsets;
	uint64 array_layout_updates;
	uint64 array_layout_rebuilds;
} GgcFixedArrayOutput;

#define GGC_MEET_COVER_BATCH_MAX 128U
#define GGC_MEET_COVER_OUT_BUF 512U
#define GGC_MEET_COVER_PAGE_DRAIN 128U

typedef struct GgcMeetKeyMult
{
	int64		key;
	uint64		mult;
} GgcMeetKeyMult;

/* Covering index readers dedicated to meet_key_only arms. */
typedef struct GgcMeetCoverScan
{
	MemoryContext context;
	MemoryContext batch_ctx;
	Oid			edge_relid;
	Oid			index_relid;
	Relation	edge_rel;
	Relation	index_rel;
	IndexScanDesc scan;
	TupleTableSlot *heap_slot;
	Buffer		vm_buf;
	ScanKeyData eq_key;
	bool		eq_key_ready;
	Oid			key_type;
	bool		key_int8;
	MemoryContext adj_context;
	GgcAdjScanV2 *adj_scan;
	/* Terminal stage streaming state */
	GgcMeetKeyMult *parents;
	uint32		parent_cap;
	uint32		parent_count;
	uint32		batch_start;
	uint32		batch_count;
	uint32		cur_pos;
	bool		all_unit_mult;
	bool		scan_active;
	bool		multi_key;
	bool		batch_eof;
	int64	   *out_keys;
	uint32		out_cap;
	uint32		out_pos;
	uint32		out_count;
	int64		repeat_key;
	uint64		repeat_left;
} GgcMeetCoverScan;

/* Fast O(N) 8-bit LSB radix sort for signed int64 arrays (handles negative keys via sign-bit flip). */
static void
graph_radix_sort_int64(int64 *arr, uint32 n)
{
	if (n <= 1)
		return;
	if (n <= 64)
	{
		for (uint32 i = 1; i < n; i++)
		{
			int64 v = arr[i];
			uint32 j = i;
			while (j > 0 && arr[j - 1] > v)
			{
				arr[j] = arr[j - 1];
				j--;
			}
			arr[j] = v;
		}
		return;
	}
	int64 *tmp = (int64 *) palloc(sizeof(int64) * n);
	uint64 *src = (uint64 *) arr;
	uint64 *dst = (uint64 *) tmp;
	for (uint32 i = 0; i < n; i++)
		src[i] ^= UINT64CONST(0x8000000000000000);
	for (int shift = 0; shift < 64; shift += 8)
	{
		uint32 cnt[256] = {0};
		for (uint32 i = 0; i < n; i++)
			cnt[(src[i] >> shift) & 0xFF]++;
		bool single = false;
		for (int b = 0; b < 256; b++)
		{
			if (cnt[b] == n)
			{
				single = true;
				break;
			}
		}
		if (single)
			continue;
		uint32 sum = 0;
		for (int b = 0; b < 256; b++)
		{
			uint32 c = cnt[b];
			cnt[b] = sum;
			sum += c;
		}
		for (uint32 i = 0; i < n; i++)
			dst[cnt[(src[i] >> shift) & 0xFF]++] = src[i];
		uint64 *sw = src;
		src = dst;
		dst = sw;
	}
	if (src != (uint64 *) arr)
		memcpy(arr, src, sizeof(int64) * n);
	for (uint32 i = 0; i < n; i++)
		((uint64 *) arr)[i] ^= UINT64CONST(0x8000000000000000);
	pfree(tmp);
}

static void
graph_radix_sort_meet(GgcMeetKeyMult *arr, uint32 n)
{
	GgcMeetKeyMult *tmp = (GgcMeetKeyMult *) palloc(sizeof(GgcMeetKeyMult) * n);
	GgcMeetKeyMult *src = arr;
	GgcMeetKeyMult *dst = tmp;

	for (uint32 i = 0; i < n; i++)
		src[i].key = (int64)((uint64)src[i].key ^ UINT64CONST(0x8000000000000000));
	for (int shift = 0; shift < 64; shift += 8)
	{
		uint32 cnt[256] = {0};
		for (uint32 i = 0; i < n; i++)
			cnt[((uint64)src[i].key >> shift) & 0xFF]++;
		bool single = false;
		for (int b = 0; b < 256; b++)
		{
			if (cnt[b] == n)
			{
				single = true;
				break;
			}
		}
		if (single)
			continue;
		uint32 sum = 0;
		for (int b = 0; b < 256; b++)
		{
			uint32 c = cnt[b];
			cnt[b] = sum;
			sum += c;
		}
		for (uint32 i = 0; i < n; i++)
			dst[cnt[((uint64)src[i].key >> shift) & 0xFF]++] = src[i];
		GgcMeetKeyMult *sw = src;
		src = dst;
		dst = sw;
	}
	if (src != arr)
		memcpy(arr, src, sizeof(GgcMeetKeyMult) * n);
	for (uint32 i = 0; i < n; i++)
		arr[i].key = (int64)((uint64)arr[i].key ^ UINT64CONST(0x8000000000000000));
	pfree(tmp);
}

struct GgcFixedState
{
	MemoryContext context;
	MemoryContext binding_arena;
	Size binding_memory_limit;
	Size binding_memory_peak;
	MemoryContext arenas[2];
	PlanState  *anchor_plan;
	EState	   *estate;
	GgcOwnedFixedStage *stages;
	GgcOwnedFixedStage *reverse_stages; /* separate IN access, no vertex resources */
	uint32	   *input_positions;
	int32	   *match_positions;
	uint64	   *bound_key_rejections;
	uint32		stage_count;
	GgcFixedExecOptions options;
	GgcFixedFrontier frontier;
	int			frontier_arena;
	uint32		output_pos;
	uint32		final_parent_count;
	bool		final_batch_ready;
	bool		final_reverse;
	const GgcFixedBinding *output_parent;
	const GgcBatchTupleView *output_row;
	uint64		next_ordinal;
	uint64		budget_expanded_edges;
	uint64		budget_created_bindings;
	int64	   *output_vertices;
	int64	   *output_edges;
	Datum	   *output_payloads;
	bool	   *output_payload_nulls;
	GgcBatchState *active_batch;
	GgcFixedDirect *direct;
	uint32		active_stage;
	GgcBatchBindingView *batch_views;
	uint32		batch_view_count;
	uint32		batch_view_pos;
	GgcFixedPayloadCopy *payload_copies;
	uint32		payload_copy_capacity;
	uint64		payload_restore_generation;
	Snapshot	startup_snapshot;
	CommandId	startup_command_id;
	Oid			startup_role;
	int			startup_security_context;
	ResourceOwner startup_resource_owner;
	uint64		startup_metadata_reuses;
	uint64		delta_expansions;
	uint64		fixed_point_skips;
	uint64		batched_edges;
	uint64		vertex_mask_scans;
	bool		timing;
	bool		anchor_exhausted;
	bool		finished;
	bool		failed;
	bool		has_local_filters;
	GgcFixedBindingFilter *binding_filters;
	GgcFixedStageInstrumentation *stage_instrumentation;
	GgcFixedStageInstrumentation *report_stages;
	GgcFixedInstrumentation instrumentation;
	char *factor_arena;
	MemoryContext endpoint_context;
	bool factor_handles;
	bool compact_adj;
	bool final_masked_layer;
	GgcEndpointHandleV2 adj_handle;
	Size factor_capacity;
	Size factor_used;
	Size factor_peak;
	uint64 factor_arcs;
	GgcFactorLayer *factor_layers;
	GgcFactorFrame *factor_frames;
	GgcFactorNode *factor_final_node;
	GgcFactorNode *factor_cursor;
	GgcBatchParent *factor_parents;
	GgcFactorNode **factor_parent_nodes;
	uint32 factor_parent_capacity;
	uint32 factor_parent_count;
	int factor_depth;
	bool factor_ready;
	bool factor_final_open;
	bool factor_enumerating;
	bool endpoint_set;
	bool edge_probe_batch;
	bool vertex_probe_batch;
	bool endpoint_pipeline;
	bool edge_range_probe;
	bool vertex_range_probe;
	bool vertex_pointer_sort;
	bool btree_seek_hint;
	bool btree_batch_route;
	bool btree_int8_compare;
	GgcPendingVertex **pending_order;
	uint32 endpoint_batch_limit;
	uint32 vertex_batch_limit;
	bool edge_index_only;
	bool meet_fast;
	GgcMeetCoverScan *meet_cover;
	int64 endpoint_anchor;
	GgcFixedArrayOutput *array_output;
};

static GgcEndpointHandleV2 *factor_node_handle(GgcFixedState *state,
											GgcFactorNode *node);
static void factor_charge(GgcFixedState *state, uint64 count);
static void materialize_output_prefix(GgcFixedState *state,
									  const GgcFixedBinding *binding);

static bool
binding_filter_accepts(GgcFixedState *state, uint32 stage_index,
					   const GgcFixedBinding *parent,
					   const GgcBatchTupleView *row)
{
	const GgcOwnedFixedStage *stage;
	GgcFixedResult binding;
	Datum identity;
	bool isnull;

	if (!state->binding_filters || !state->binding_filters[stage_index].accept)
		return true;
	stage = &state->stages[stage_index];
	materialize_output_prefix(state, parent);
	identity = GgcBatchTupleViewGetAttr(row, stage->plan.edge_identity_attnum, &isnull);
	if (isnull)
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("visible graph edge has a null identity")));
	state->output_vertices[stage_index + 1] = DatumGetInt64(row->candidate.opposite_key);
	state->output_edges[stage_index] = GgcIntegerKeyValue(identity, stage->identity_type);
	state->output_payloads[stage_index] = (Datum) 0;
	state->output_payload_nulls[stage_index] = true;
	if (stage->plan.payload_attnum != InvalidAttrNumber)
		state->output_payloads[stage_index] = GgcBatchTupleViewGetAttr(row,
			stage->plan.payload_attnum, &state->output_payload_nulls[stage_index]);
	binding = (GgcFixedResult) {
		.binding_ordinal = 0, .prefix_ordinal = parent->ordinal,
		.hop_count = stage_index + 1,
		.vertices = state->output_vertices, .edges = state->output_edges,
		.payloads = state->output_payloads, .payload_nulls = state->output_payload_nulls};
	state->output_row = row;
	return state->binding_filters[stage_index].accept(
		state->binding_filters[stage_index].arg, &binding, row);
}

/* These private arenas normally have no children.  Read the allocator's
 * exact block counter in that common case; retain recursive accounting if
 * an allocation path ever introduces a child.  This is not payload sizing
 * or a sampled check: allocator overhead is still charged on every check. */
static inline Size
fixed_context_bytes(MemoryContext context)
{
	return context->firstchild ? MemoryContextMemAllocated(context, true) :
		MemoryContextMemAllocated(context, false);
}

/* GRAPH_WORK_MEM limits materialized bindings/frontiers, independently of the
 * provider's bounded candidate/restore workspace.  As with PG hash tables,
 * check actual context allocation at growth boundaries; one allocation may
 * transiently cross the limit, but no further rows are emitted after ERROR.
 * This implementation does not spill and never truncates or changes plans. */
static void
check_binding_memory(GgcFixedState *state)
{
	Size bytes = fixed_context_bytes(state->binding_arena);

	bytes = add_size(bytes, fixed_context_bytes(state->arenas[0]));
	bytes = add_size(bytes, fixed_context_bytes(state->arenas[1]));
	state->binding_memory_peak = Max(state->binding_memory_peak, bytes);
	if (bytes > state->binding_memory_limit)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("fixed graph binding memory limit exceeded"),
				 errdetail("Materialized bindings and frontiers use %zu bytes; limit is %zu bytes.",
						   bytes, state->binding_memory_limit),
				 errhint("Increase work_mem or explicitly select the relational route. Graph bindings do not spill to disk.")));
}

static void
check_endpoint_memory(GgcFixedState *state)
{
	MemoryContext context = state->endpoint_context;
	Size bytes = MemoryContextMemAllocated(context, false);

	/* Only the two live frontier contexts are normally children here.  Do
	 * not walk the context tree for every inserted endpoint, but still count
	 * any descendants should a hash implementation acquire them later. */
	for (MemoryContext child = context->firstchild; child; child = child->nextchild)
		bytes = add_size(bytes, fixed_context_bytes(child));

	state->factor_peak = Max(state->factor_peak, bytes);
	if (bytes > state->factor_capacity)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("fixed graph endpoint-set memory limit exceeded"),
				 errdetail("Live endpoint frontiers and hash tables use %zu bytes; limit is %zu bytes.",
						   bytes, state->factor_capacity),
				 errhint("Increase work_mem or explicitly select the relational route. Endpoint sets do not spill to disk.")));
}

static int
endpoint_parent_cmp(const void *a, const void *b)
{
	int64 x = (*(GgcFactorNode *const *) a)->endpoint;
	int64 y = (*(GgcFactorNode *const *) b)->endpoint;

	return (x > y) - (x < y);
}

ArrayType *
GgcFixedBuildPayloadArray(GgcFixedTextArrayState *state, const GgcFixedResult *result)
{
	uint32 last = result->hop_count - 1;
	bool new_prefix = !state->array_prefix_valid ||
		state->array_prefix_ordinal != result->prefix_ordinal;
	Size data_bytes = new_prefix ? 0 : state->array_prefix_bytes;
	Size overhead;
	Size total;
	bool hasnulls = new_prefix ? false : state->array_prefix_hasnulls;
	ArrayType *array;
	char *dest;
	uint8 *bitmap;

	for (uint32 i = new_prefix ? 0 : last; i < result->hop_count; i++)
	{
		struct varlena *value;

		if (i == last)
		{
			state->array_prefix_bytes = data_bytes;
			state->array_prefix_hasnulls = hasnulls;
		}
		if (result->payload_nulls[i])
		{
			hasnulls = true;
			continue;
		}
		value = (struct varlena *) DatumGetPointer(result->payloads[i]);
		if (VARATT_IS_EXTERNAL(value) || VARATT_IS_COMPRESSED(value))
			value = PG_DETOAST_DATUM_PACKED(result->payloads[i]);
		state->array_payloads[i] = PointerGetDatum(value);
		data_bytes = add_size(data_bytes, INTALIGN(VARHDRSZ + VARSIZE_ANY_EXHDR(value)));
	}
	overhead = hasnulls ? ARR_OVERHEAD_WITHNULLS(1, result->hop_count) :
		ARR_OVERHEAD_NONULLS(1);
	total = add_size(overhead, data_bytes);
	if (!AllocSizeIsValid(total))
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("graph payload array exceeds allocation limit")));
	if (state->array_payload_capacity < total)
	{
		if (state->array_payload_buffer)
			state->array_payload_buffer = (ArrayType *) repalloc(state->array_payload_buffer, total);
		else
			state->array_payload_buffer = (ArrayType *) MemoryContextAlloc(state->array_context, total);
		state->array_payload_capacity = total;
	}
	array = state->array_payload_buffer;
	/* Changing the last value between NULL/non-NULL can change the bitmap
	 * overhead. Preserve the owned prefix before initializing the new header.
	 * A repalloc above preserves its bytes; no borrowed Datum is cached. */
	if (!new_prefix && overhead != state->array_prefix_overhead)
		memmove((char *) array + overhead,
				(char *) array + state->array_prefix_overhead,
				state->array_prefix_bytes);
	memset(array, 0, overhead);
	SET_VARSIZE(array, total);
	ARR_NDIM(array) = 1;
	array->dataoffset = hasnulls ? overhead : 0;
	ARR_ELEMTYPE(array) = TEXTOID;
	ARR_DIMS(array)[0] = result->hop_count;
	ARR_LBOUND(array)[0] = 1;
	bitmap = ARR_NULLBITMAP(array);
	dest = ARR_DATA_PTR(array) + (new_prefix ? 0 : state->array_prefix_bytes);
	for (uint32 i = 0; i < result->hop_count; i++)
	{
		struct varlena *value;
		Size length;

		if (result->payload_nulls[i])
			continue;
		if (bitmap)
			bitmap[i / 8] |= 1 << (i % 8);
		if (!new_prefix && i < last)
			continue;
		value = (struct varlena *) DatumGetPointer(state->array_payloads[i]);
		length = VARHDRSZ + VARSIZE_ANY_EXHDR(value);
		SET_VARSIZE(dest, length);
		memcpy(dest + VARHDRSZ, VARDATA_ANY(value), length - VARHDRSZ);
		memset(dest + length, 0, INTALIGN(length) - length);
		dest += INTALIGN(length);
	}
	state->array_prefix_valid = true;
	state->array_prefix_ordinal = result->prefix_ordinal;
	state->array_prefix_overhead = overhead;
	return array;
}


/* Update the owned output at the point the enumerator selects an arc.
 * This routine cannot allocate, detoast or throw. A rejected partial update
 * invalidates prefix reuse; the ordinary encoder rebuilds after Next succeeds. */
static inline void
fixed_array_update(GgcFixedState *state, uint32 index)
{
	GgcFixedArrayOutput *output = state->array_output;
	struct varlena *value;
	Size length;
	char *dest;

	if (!output || !output->array_layout_valid)
		return;
	if (state->output_payload_nulls[index])
		goto rebuild;
	value = (struct varlena *) DatumGetPointer(state->output_payloads[index]);
	if (VARATT_IS_EXTERNAL(value) || VARATT_IS_COMPRESSED(value))
		goto rebuild;
	length = VARSIZE_ANY_EXHDR(value);
	if (length + VARHDRSZ != output->array_element_sizes[index])
		goto rebuild;
	dest = ARR_DATA_PTR(output->payload_array.array_payload_buffer) +
		output->array_element_offsets[index];
	memcpy(dest + VARHDRSZ, VARDATA_ANY(value), length);
	return;

rebuild:
	output->array_layout_valid = false;
	output->payload_array.array_prefix_valid = false;
}

static void
fixed_array_store(GgcFixedState *state, const GgcFixedResult *result)
{
	GgcFixedArrayOutput *output = state->array_output;
	TupleTableSlot *slot = output->slot;
	ArrayType *array;
	MemoryContext old;

	/* Match the existing consumer: reset after a successful Next, not before
	 * reading the next edge or checking its logical budget. */
	ResetExprContext(output->econtext);
	old = MemoryContextSwitchTo(output->econtext->ecxt_per_tuple_memory);
	ExecClearTuple(slot);
	if (output->array_layout_valid)
	{
		array = output->payload_array.array_payload_buffer;
		output->payload_array.array_prefix_valid = true;
		output->payload_array.array_prefix_ordinal = result->prefix_ordinal;
		output->array_layout_updates++;
	}
	else
	{
		char *dest;

		array = GgcFixedBuildPayloadArray(&output->payload_array, result);
		output->array_layout_rebuilds++;
		if (!ARR_HASNULL(array))
		{
			if (!output->array_element_sizes)
			{
				output->array_element_sizes = (uint32 *) MemoryContextAlloc(state->context,
					mul_size(state->stage_count, sizeof(uint32)));
				output->array_element_offsets = (Size *) MemoryContextAlloc(state->context,
					mul_size(state->stage_count, sizeof(Size)));
			}
			dest = ARR_DATA_PTR(array);
			for (uint32 i = 0; i < state->stage_count; i++)
			{
				output->array_element_sizes[i] = VARSIZE(dest);
				output->array_element_offsets[i] = dest - ARR_DATA_PTR(array);
				dest += INTALIGN(output->array_element_sizes[i]);
			}
			output->array_layout_valid = true;
		}
	}
	slot->tts_values[0] = Int64GetDatum(result->vertices[0]);
	slot->tts_values[1] = PointerGetDatum(output->vertices);
	slot->tts_values[2] = PointerGetDatum(output->edges);
	slot->tts_values[3] = PointerGetDatum(array);
	memset(slot->tts_isnull, 0, 4 * sizeof(bool));
	ExecStoreVirtualTuple(slot);
	output->econtext->ecxt_scantuple = slot;
	MemoryContextSwitchTo(old);
}

static void
validate_options(PlanState *anchor_plan, EState *estate,
				 const GgcFixedStagePlan *stages, uint32 stage_count,
				 const GgcFixedExecOptions *options)
{
	TupleDesc	anchor_desc;
	Form_pg_attribute anchor_attribute;

	if (!anchor_plan || !estate || !estate->es_snapshot || !stages ||
		stage_count == 0 || !options || options->struct_size != sizeof(*options) ||
		options->version != GGC_FIXED_EXEC_VERSION ||
		options->anchor_attnum <= 0 || options->anchor_batch_size == 0 ||
		options->max_parent_batch == 0 || options->max_expanded_edges == 0 ||
		options->max_path_bindings == 0 ||
		!GgcBatchBudgetIsBounded(&options->batch_budget) ||
		options->batch_options.struct_size != sizeof(GgcBatchOptions) ||
		options->batch_options.version != GGC_BATCH_EXEC_VERSION)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid fixed graph execution request")));
	if (stage_count > PG_INT16_MAX ||
		!AllocSizeIsValid((Size) stage_count * sizeof(GgcOwnedFixedStage)))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("fixed graph stage list exceeds allocation limits")));
	anchor_desc = ExecGetResultType(anchor_plan);
	if (!anchor_desc || options->anchor_attnum > anchor_desc->natts)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_COLUMN_REFERENCE),
				 errmsg("fixed graph anchor attribute is out of range")));
	anchor_attribute = TupleDescAttr(anchor_desc, options->anchor_attnum - 1);
	if (anchor_attribute->attisdropped || !GgcIntegerKeyType(anchor_attribute->atttypid))
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("fixed graph anchor endpoint must be an integer type")));
}

static void
initialize_access_request(GgcFixedState *state,
					  const GgcFixedStagePlan *stage,
					  Oid index_relid, uint64 build_generation,
					  Oid endpoint_opfamily,
					  GgcOpenRequestV2 *request)
{
	MemSet(request, 0, sizeof(*request));
	request->struct_size = sizeof(*request);
	request->abi_version = GGC_ADJ_ABI_VERSION;
	request->estate = state->estate;
	request->scan_context = state->context;
	request->resource_owner = t_thrd.utils_cxt.CurrentResourceOwner;
	request->snapshot = state->startup_snapshot;
	request->command_id = state->startup_command_id;
	request->effective_role = state->startup_role;
	request->security_context = state->startup_security_context;
	request->graph_oid = stage->graph_oid;
	request->edge_relid = stage->edge_relid;
	request->index_relid = index_relid;
	request->source_attnum = stage->source_attnum;
	request->destination_attnum = stage->destination_attnum;
	request->endpoint_type = INT8OID;
	request->endpoint_opfamily = endpoint_opfamily;
	request->endpoint_domain = stage->endpoint_domain;
	request->direction = stage->direction;
	request->required_caps = GGC_CAP_ROOT_TID | GGC_CAP_COMPLETE_CANDIDATES |
		GGC_CAP_BATCH | GGC_CAP_PAUSE_RESUME | GGC_CAP_SSI;
	if (state->options.column_acl)
		request->required_caps |= GGC_CAP_COLUMN_ACL;
	request->catalog_generation = stage->catalog_generation;
	request->build_generation = build_generation;
	request->budget = state->options.batch_budget;
}

static GgcResolvedFixedAccess
resolve_access(GgcFixedState *state, const GgcFixedStagePlan *stage,
			   const GgcFixedAccessPlan *access, Relation edge)
{
	GgcResolvedFixedAccess resolved = {0};
	GgcEndpointRequestV2 dummy = {0};
	GgcOpenRequestV2 request;
	const GgcProviderSetupOps *setup;
	Relation	index;
	AttrNumber endpoint_attnum;

	resolved.reject_reason = GGC_REJECT_SHAPE;
	if (!OidIsValid(access->index_relid))
		return resolved;

	index = try_index_open(access->index_relid, AccessShareLock);
	if (index == NULL)
		return resolved;
	resolved.provider = GgcResolveAdjProvider(index, &access->provider,
		&resolved.reject_reason);
	if (!resolved.provider)
	{
		index_close(index, AccessShareLock);
		return resolved;
	}
	endpoint_attnum = stage->direction == GGC_OUT ?
		stage->source_attnum : stage->destination_attnum;
	if (index->rd_index != NULL)
	{
		for (int i = 0; i < graph_index_nkeyatts(index); i++)
		{
			if (index->rd_index->indkey.values[i] == endpoint_attnum)
			{
				resolved.endpoint_opfamily = index->rd_opfamily[i];
				break;
			}
		}
	}
	initialize_access_request(state, stage, access->index_relid,
		access->build_generation, resolved.endpoint_opfamily, &request);
	dummy.request_id = 1;
	dummy.key = Int64GetDatum(0);
	dummy.handle.origin = GGC_HANDLE_NONE;
	request.request_count = 1;
	request.requests = &dummy;
	setup = GgcGetProviderSetup(resolved.provider);
	resolved.valid = setup ?
		setup->validate_open(&request, edge, index, &resolved.reject_reason) :
		resolved.provider->validate(&request, &resolved.reject_reason);
	if (resolved.valid)
	{
		resolved.index_relation = index;
		resolved.index_relid = access->index_relid;
		resolved.build_generation = access->build_generation;
	}
	else
		index_close(index, AccessShareLock);
	return resolved;
}

/* Open before consuming the anchor: FKs alone do not prove MVCC visibility. */
static void
open_vertex_check(GgcFixedState *state, GgcOwnedFixedStage *owned)
{
	const GgcFixedStagePlan *plan = &owned->plan;
	Relation rel;
	Relation idx;
	Form_pg_attribute attr;
	MemoryContext old;

	if (!OidIsValid(plan->vertex_relid))
		return;
	/* Share only immutable access metadata and a resettable scan, never a
	 * cached visibility answer. All stages use the same query snapshot/role. */
	for (GgcOwnedFixedStage *prior = state->stages; prior < owned; prior++)
	{
		if (prior->plan.vertex_relid == plan->vertex_relid &&
			prior->plan.vertex_index_relid == plan->vertex_index_relid &&
			prior->plan.vertex_key_attnum == plan->vertex_key_attnum)
		{
			owned->vertex_owner = prior->vertex_owner;
			return;
		}
	}
	owned->vertex_owner = owned;
	owned->vertex_vm_buffer = InvalidBuffer;
	rel = table_open(plan->vertex_relid, AccessShareLock);
	owned->vertex_relation = rel;
	idx = index_open(plan->vertex_index_relid, AccessShareLock);
	owned->vertex_index = idx;
	if (!graph_rel_is_row_table(rel) ||
		graph_rel_has_rls(rel) || rel->rd_rel->relhassubclass ||
		plan->vertex_key_attnum <= 0 ||
		plan->vertex_key_attnum > RelationGetDescr(rel)->natts ||
		!graph_index_is_btree_family(idx) ||
		idx->rd_index->indrelid != plan->vertex_relid ||
		!idx->rd_index->indisunique || !idx->rd_index->indimmediate ||
		!idx->rd_index->indisvalid || !idx->rd_index->indisready ||
		graph_index_nkeyatts(idx) != 1 ||
		idx->rd_index->indkey.values[0] != plan->vertex_key_attnum ||
		RelationGetIndexPredicate(idx) != NIL ||
		RelationGetIndexExpressions(idx) != NIL ||
		get_opfamily_proc(idx->rd_opfamily[0], INT8OID, INT8OID,
			BTORDER_PROC) != F_BTINT8CMP)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("unsupported fixed graph vertex visibility check")));
	attr = TupleDescAttr(RelationGetDescr(rel), plan->vertex_key_attnum - 1);
	if (attr->attisdropped || !GgcIntegerKeyType(attr->atttypid) || !attr->attnotnull ||
		idx->rd_opcintype[0] != attr->atttypid)
		ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH),
						errmsg("fixed graph vertex key must be an integer type NOT NULL")));
	if (pg_class_aclcheck(plan->vertex_relid, GetUserId(), ACL_SELECT) != ACLCHECK_OK &&
		pg_attribute_aclcheck(plan->vertex_relid, plan->vertex_key_attnum,
			GetUserId(), ACL_SELECT) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, ACL_KIND_CLASS, RelationGetRelationName(rel));
	old = MemoryContextSwitchTo(state->context);
	owned->vertex_slot = NULL;
	/* VM is a heap contract. Other TableAMs and non-MVCC snapshots retain
	 * the ordinary table fetch path. This probe returns existence, no data. */
	owned->vertex_index_only = graph_rel_is_row_table(rel) &&
		IsMVCCSnapshot(state->startup_snapshot);
	GgcIntegerScanKey(&owned->vertex_eq_key, idx->rd_opcintype[0],
		BTEqualStrategyNumber, (Datum) 0);
	owned->vertex_eq_key_ready = true;
	MemoryContextSwitchTo(old);
}

static inline TupleTableSlot *
ensure_vertex_slot(GgcFixedState *state, GgcOwnedFixedStage *owned)
{
	if (unlikely(owned->vertex_slot == NULL))
	{
		MemoryContext old = MemoryContextSwitchTo(state->context);
		owned->vertex_slot = graph_slot_create(owned->vertex_relation, NULL);
		MemoryContextSwitchTo(old);
	}
	return owned->vertex_slot;
}

/* Scalar, array and range probes share scan ownership and the VM pin contract.
 * Reusing an owner never reuses the preceding stage's index-only decision. */
static void
rescan_vertex(GgcFixedState *state, uint32 stage_index, ScanKey keys,
			  int nkeys, bool index_only)
{
	GgcOwnedFixedStage *owned = state->stages[stage_index].vertex_owner;
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[stage_index];
	MemoryContext old;

	Assert(owned != NULL);
	if (owned->vertex_scan && owned->vertex_scan->numberOfKeys != nkeys)
	{
		if (owned->vertex_slot)
			ExecClearTuple(owned->vertex_slot);
		index_endscan(owned->vertex_scan);
		owned->vertex_scan = NULL;
	}
	if (!owned->vertex_scan)
	{
		old = MemoryContextSwitchTo(state->context);
		owned->vertex_scan = index_beginscan(owned->vertex_relation,
			owned->vertex_index, state->startup_snapshot, nkeys, 0);
		if (state->btree_batch_route || state->btree_int8_compare)
			graph_bt_batch_opts(owned->vertex_scan, state->btree_batch_route,
								state->btree_int8_compare);
		instr->vertex_scan_starts++;
		MemoryContextSwitchTo(old);
	}
	/* Like IndexOnlyNext, a VM-only existence check must retain the index
	 * leaf pin until after observing the VM.  An MVCC snapshot alone cannot
	 * prevent VACUUM from recycling a dead TID and setting its page all-visible.
	 * Set this before every rescan: a shared owner may last have served a
	 * filtered stage or a batch that reset xs_want_itup on completion. */
	owned->vertex_scan->xs_want_itup = index_only;
	index_rescan(owned->vertex_scan, keys, nkeys, NULL, 0);
}

static void
release_vertex_scan(GgcOwnedFixedStage *owned)
{
	/* Retain the allocation, but never a heap/index pin across a result or
	 * edge batch. Invalidate the old position before changing scan mode. */
	if (owned->vertex_slot)
		ExecClearTuple(owned->vertex_slot);
	index_rescan(owned->vertex_scan, NULL, owned->vertex_scan->numberOfKeys, NULL, 0);
	owned->vertex_scan->xs_want_itup = false;
}

static bool
vertex_visible(GgcFixedState *state, uint32 stage_index, Datum key)
{
	GgcOwnedFixedStage *owned = state->stages[stage_index].vertex_owner;
	GgcFixedLocalFilter *filter = &state->stages[stage_index].filter;
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[stage_index];
	ScanKeyData scan_key;
	MemoryContext old;
	bool found = false;
	bool index_only;

	if (!owned)
		return true;
	instr->vertex_probes++;
	if (likely(owned->vertex_eq_key_ready))
	{
		scan_key = owned->vertex_eq_key;
		scan_key.sk_argument = key;
	}
	else
		GgcIntegerScanKey(&scan_key, owned->vertex_index->rd_opcintype[0],
			BTEqualStrategyNumber, key);
	/* VM proves existence, not values; a predicate requires the real row. */
	index_only = owned->vertex_index_only && filter->vertex == NULL;
	old = MemoryContextSwitchTo(state->context);
	rescan_vertex(state, stage_index, &scan_key, 1, index_only);
	if (index_only)
	{
		ItemPointer tid;

		while ((tid = index_getnext_tid(owned->vertex_scan, ForwardScanDirection)))
		{
			CHECK_FOR_INTERRUPTS();
			/* Built-in bigint B-tree equality is exact. Never accept a lossy
			 * answer without rechecking should the access contract change. */
			if (owned->vertex_scan->xs_recheck)
			{
				MemoryContextSwitchTo(old);
				elog(ERROR, "lossy fixed graph vertex index probe");
			}
			if (graph_index_tuple_visible_index_only(owned->vertex_scan,
					ItemPointerGetBlockNumber(tid), &owned->vertex_vm_buffer))
			{
				/* Same ordering and SSI contract as IndexOnlyNext: acquire the
				 * TID from the index BEFORE observing the VM bit. */
				if (unlikely(IsolationIsSerializable()))
					PredicateLockPage(owned->vertex_relation,
						ItemPointerGetBlockNumber(tid), state->startup_snapshot);
				instr->vertex_index_only++;
				found = true;
				break;
			}
			instr->vertex_heap_fetches++;
			if (graph_index_fetch_heap(owned->vertex_scan, ensure_vertex_slot(state, owned)))
			{
				found = true;
				break;
			}
		}
	}
	else
	{
		instr->vertex_heap_fetches++;
		found = graph_index_getnext_slot(owned->vertex_scan, ForwardScanDirection,
			ensure_vertex_slot(state, owned));
	}
	MemoryContextSwitchTo(old);
	if (found && filter->vertex)
		found = filter->vertex(filter->vertex_arg, owned->vertex_slot);
	old = MemoryContextSwitchTo(state->context);
	release_vertex_scan(owned);
	MemoryContextSwitchTo(old);
	if (!found)
		state->stage_instrumentation[stage_index].vertex_rejections++;
	return found;
}

static void
close_vertex_checks(GgcFixedState *state)
{
	for (uint32 i = 0; i < state->stage_count; i++)
	{
		GgcOwnedFixedStage *owned = &state->stages[i];

		if (owned->vertex_scan)
			index_endscan(owned->vertex_scan);
		if (BufferIsValid(owned->vertex_vm_buffer))
			ReleaseBuffer(owned->vertex_vm_buffer);
		if (owned->vertex_slot)
			ExecDropSingleTupleTableSlot(owned->vertex_slot);
		if (owned->vertex_index)
			index_close(owned->vertex_index, NoLock);
		if (owned->vertex_relation)
			table_close(owned->vertex_relation, NoLock);
	}
}

static void
resolve_stage(GgcFixedState *state, GgcOwnedFixedStage *owned,
			  const GgcFixedStagePlan *plan, bool *used_fallback)
{
	Relation	edge;
	TupleDesc	desc;
	Form_pg_attribute identity;
	Form_pg_attribute source;
	Form_pg_attribute destination;
	GgcResolvedFixedAccess primary;
	GgcResolvedFixedAccess fallback = {0};
	const GgcResolvedFixedAccess *selected;

	if (!OidIsValid(plan->edge_relid) ||
		!OidIsValid(plan->primary.index_relid) ||
		(plan->has_fallback && !OidIsValid(plan->fallback.index_relid)) ||
		plan->edge_identity_attnum <= 0 ||
		plan->source_attnum <= 0 || plan->destination_attnum <= 0 ||
		(plan->direction != GGC_OUT && plan->direction != GGC_IN))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid fixed graph stage")));
	*owned = (GgcOwnedFixedStage) {.plan = *plan};
	/* If processing an invalidation interrupts resolution, do not reuse this
	 * stage's metadata. A later full resolution can establish a fresh epoch. */
	owned->startup_inval_count = SharedInvalidMessageCounter;
	edge = table_open(plan->edge_relid, AccessShareLock);
	desc = RelationGetDescr(edge);
	if (plan->edge_identity_attnum > desc->natts ||
		plan->source_attnum > desc->natts ||
		plan->destination_attnum > desc->natts ||
		(plan->payload_attnum != InvalidAttrNumber &&
		 plan->payload_attnum > desc->natts))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_COLUMN_REFERENCE),
				 errmsg("fixed graph stage attribute mapping is out of range")));
	identity = TupleDescAttr(desc, plan->edge_identity_attnum - 1);
	source = TupleDescAttr(desc, plan->source_attnum - 1);
	destination = TupleDescAttr(desc, plan->destination_attnum - 1);
	if (identity->attisdropped || !GgcIntegerKeyType(identity->atttypid) ||
		!identity->attnotnull)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("fixed graph edge identity must be an integer type NOT NULL")));
	if (source->attisdropped || destination->attisdropped ||
		!GgcIntegerKeyType(source->atttypid) || !GgcIntegerKeyType(destination->atttypid) ||
		!source->attnotnull || !destination->attnotnull)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("fixed graph edge endpoints must be integer types NOT NULL")));
	owned->identity_type = identity->atttypid;
	owned->opposite_type = plan->direction == GGC_OUT ?
		destination->atttypid : source->atttypid;
	if (!GgcSelectColumnAllowed(plan->edge_relid, plan->edge_identity_attnum, GetUserId()) ||
		(plan->payload_attnum != InvalidAttrNumber &&
		 !GgcSelectColumnAllowed(plan->edge_relid, plan->payload_attnum, GetUserId())))
		aclcheck_error(ACLCHECK_NO_PRIV, ACL_KIND_CLASS, RelationGetRelationName(edge));
	if (plan->payload_attnum != InvalidAttrNumber)
	{
		Form_pg_attribute payload = TupleDescAttr(desc,
			plan->payload_attnum - 1);

		if (payload->attisdropped)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_COLUMN_REFERENCE),
					 errmsg("fixed graph payload attribute is dropped")));
		owned->payload_type = payload->atttypid;
		get_typlenbyvalalign(payload->atttypid, &owned->payload_typlen,
			&owned->payload_typbyval, &owned->payload_typalign);
	}
	primary = resolve_access(state, plan, &plan->primary, edge);
	if (plan->has_fallback)
		fallback = resolve_access(state, plan, &plan->fallback, edge);
	if (primary.valid)
	{
		selected = &primary;
		*used_fallback = false;
		if (fallback.valid)
			index_close(fallback.index_relation, AccessShareLock);
	}
	else if (plan->has_fallback && fallback.valid)
	{
		selected = &fallback;
		*used_fallback = true;
	}
	else
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("fixed graph stage has no valid startup provider"),
				 errdetail("Primary rejection: %d; fallback rejection: %d.",
						   primary.reject_reason,
						   plan->has_fallback ? fallback.reject_reason : -1)));
	owned->provider = selected->provider;
	owned->index_relid = selected->index_relid;
	owned->build_generation = selected->build_generation;
	owned->endpoint_opfamily = selected->endpoint_opfamily;
	owned->array_index_eligible = btree_value_provider(selected->provider) &&
		graph_index_is_btree_family(selected->index_relation) &&
		GgcBtreeArrayIndexEligible(graph_index_nkeyatts(selected->index_relation),
			(selected->index_relation->rd_indoption[0] & INDOPTION_DESC) != 0);
	/* Narrow opt-in: endpoint sets only consume these two plain bigint
	 * attributes. No quals, payloads or arbitrary projections may use the
	 * partial virtual slot built below. Existing security validation stands. */
	if (btree_value_provider(selected->provider) &&
		graph_index_is_btree_family(selected->index_relation) &&
		plan->payload_attnum == InvalidAttrNumber)
	{
		Relation index = selected->index_relation;
		AttrNumber wanted[2] = {
			plan->direction == GGC_OUT ? plan->destination_attnum : plan->source_attnum,
			plan->edge_identity_attnum};

		owned->cover_offset[0] = -1;
		owned->cover_offset[1] = -1;
		for (int i = 0; i < 2; i++)
			for (int j = 0; j < index->rd_index->indnatts; j++)
				if (wanted[i] > 0 && index->rd_index->indkey.values[j] == wanted[i] &&
					GgcIntegerKeyType(TupleDescAttr(RelationGetDescr(index), j)->atttypid) &&
					index_can_return(index))
				{
					TupleDesc idesc = RelationGetDescr(index);
					int off = 0;
					bool fixed = true;

					owned->cover_index[i] = j + 1;
					owned->cover_int8[i] = (TupleDescAttr(idesc, j)->atttypid == INT8OID);
					for (int k = 0; k < j; k++)
					{
						Form_pg_attribute a = TupleDescAttr(idesc, k);
						if (a->attlen <= 0)
						{
							fixed = false;
							break;
						}
						off = att_align_nominal(off, a->attalign) + a->attlen;
					}
					if (fixed)
					{
						off = att_align_nominal(off, TupleDescAttr(idesc, j)->attalign);
						if (off >= 0 && off <= PG_INT16_MAX)
							owned->cover_offset[i] = (int16) off;
					}
				}
	}
	if (selected->provider == GetGgcGraphAdjProvider() &&
		plan->payload_attnum == InvalidAttrNumber)
	{
		Relation index = selected->index_relation;
		for (int j = 0; j < index->rd_index->indnatts; ++j)
			if (index->rd_index->indkey.values[j] == plan->edge_identity_attnum)
				owned->adj_meet_cover = true;
	}
	/* Keep only the selected index's DDL lock through query execution. */
	index_close(selected->index_relation, NoLock);
	table_close(edge, NoLock);
}

/* Reuse only positive, opt-in metadata in this uninterrupted startup loop.
 * The first resolution retains edge/index DDL locks. Do not cache fallback
 * choices or vertex-check resources.  Vertex checks are installed separately
 * by open_vertex_check() for every stage, including a reused edge access. */
static bool
reuse_startup_metadata(GgcFixedState *state, GgcOwnedFixedStage *owned,
					   const GgcOwnedFixedStage *previous,
					   const GgcFixedStagePlan *plan)
{
	const GgcFixedStagePlan *before = &previous->plan;
	Oid			role;
	int			security_context;

	if (!(previous->provider->capabilities & GGC_CAP_STARTUP_REUSE) ||
		before->has_fallback || plan->has_fallback ||
		!GgcProviderRefEqual(&before->primary.provider, &plan->primary.provider) ||
		before->primary.index_relid != plan->primary.index_relid ||
		before->primary.build_generation != plan->primary.build_generation)
		return false;
#define SAME(f) (before->f == plan->f)
	if (!(SAME(graph_oid) && SAME(edge_relid) && SAME(edge_identity_attnum) &&
		  SAME(source_attnum) && SAME(destination_attnum) && SAME(payload_attnum) &&
		  SAME(direction) && SAME(endpoint_domain) && SAME(catalog_generation) &&
		  SAME(statistics_generation) && SAME(vertex_relid) &&
		  SAME(vertex_index_relid) && SAME(vertex_key_attnum)))
		return false;
#undef SAME
	/* Includes ACL, relcache and syscache invalidations. Accept pending
	 * messages before checking the epoch, just as relation-lock acquisition
	 * would; a change forces the ordinary, fully validated path. */
	AcceptInvalidationMessages();
	GetUserIdAndSecContext(&role, &security_context);
	if (previous->startup_inval_count != SharedInvalidMessageCounter ||
		state->estate->es_snapshot != state->startup_snapshot ||
		state->startup_snapshot->regd_count == 0 ||
		state->startup_snapshot->curcid != state->startup_command_id ||
		GetCurrentCommandId(false) != state->startup_command_id ||
		role != state->startup_role ||
		security_context != state->startup_security_context ||
		t_thrd.utils_cxt.CurrentResourceOwner != state->startup_resource_owner ||
		MemoryContextGetParent(state->context) != state->estate->es_query_cxt)
		return false;
	*owned = (GgcOwnedFixedStage) {.plan = *plan};
	owned->provider = previous->provider;
	owned->index_relid = previous->index_relid;
	owned->build_generation = previous->build_generation;
	owned->endpoint_opfamily = previous->endpoint_opfamily;
	owned->identity_type = previous->identity_type;
	owned->opposite_type = previous->opposite_type;
	owned->array_index_eligible = previous->array_index_eligible;
	owned->adj_meet_cover = previous->adj_meet_cover;
	memcpy(owned->cover_index, previous->cover_index, sizeof(owned->cover_index));
	memcpy(owned->cover_offset, previous->cover_offset, sizeof(owned->cover_offset));
	memcpy(owned->cover_int8, previous->cover_int8, sizeof(owned->cover_int8));
	owned->payload_type = previous->payload_type;
	owned->payload_typlen = previous->payload_typlen;
	owned->payload_typbyval = previous->payload_typbyval;
	owned->payload_typalign = previous->payload_typalign;
	owned->startup_inval_count = previous->startup_inval_count;
	return true;
}

static uint64
allocate_binding_ordinal(GgcFixedState *state)
{
	if (state->next_ordinal == PG_UINT64_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("fixed graph binding ordinal overflow")));
	return state->next_ordinal++;
}

static void
frontier_append(GgcFixedFrontier *frontier, GgcFixedBinding *binding)
{
	MemoryContext old;

	if (frontier->count == frontier->capacity)
	{
		uint32		capacity = frontier->capacity ? frontier->capacity * 2 : 32;

		if (capacity < frontier->capacity ||
			!AllocSizeIsValid((Size) capacity * sizeof(*frontier->items)))
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("fixed graph frontier allocation overflow")));
		old = MemoryContextSwitchTo(frontier->context);
		if (frontier->items)
			frontier->items = (GgcFixedBinding **) repalloc(frontier->items,
				(Size) capacity * sizeof(*frontier->items));
		else
			frontier->items = (GgcFixedBinding **) palloc((Size) capacity * sizeof(*frontier->items));
		MemoryContextSwitchTo(old);
		frontier->capacity = capacity;
	}
	frontier->items[frontier->count++] = binding;
}

static GgcFixedBinding *
make_anchor_binding(GgcFixedState *state, int64 anchor)
{
	MemoryContext old = MemoryContextSwitchTo(state->binding_arena);
	GgcFixedBinding *binding = (GgcFixedBinding *) palloc0(sizeof(*binding));

	binding->ordinal = allocate_binding_ordinal(state);
	binding->mult = 1;
	binding->endpoint = anchor;
	binding->payload_isnull = true;
	MemoryContextSwitchTo(old);
	return binding;
}

static Datum
copy_payload(const GgcOwnedFixedStage *stage, Datum value, bool isnull)
{
	if (isnull || stage->plan.payload_attnum == InvalidAttrNumber)
		return (Datum) 0;
	return datumCopy(value, stage->payload_typbyval, stage->payload_typlen);
}

static Datum
copy_binding_payload(GgcFixedState *state, const GgcOwnedFixedStage *stage,
					 const GgcBatchTupleView *row, Datum value, bool isnull)
{
	GgcFixedPayloadCopy *copy;

	if (isnull || stage->payload_typbyval || row->candidate_parent_count <= 1)
		return copy_payload(stage, value, isnull);
	if (row->restore_generation == 0 || row->fetched_count == 0 ||
		row->fetched_index >= row->fetched_count ||
		row->fetched_count > state->options.batch_budget.max_candidates ||
		(Size) row->fetched_count > state->options.batch_budget.max_candidate_bytes /
			sizeof(GgcAdjItemV2))
		elog(ERROR, "invalid graph payload restore identity");
	if (row->fetched_count > state->payload_copy_capacity)
	{
		if (state->payload_copies)
			pfree(state->payload_copies);
		state->payload_copies = (GgcFixedPayloadCopy *) MemoryContextAllocZero(state->context,
			mul_size(sizeof(*state->payload_copies), row->fetched_count));
		state->payload_copy_capacity = row->fetched_count;
		state->payload_restore_generation = 0;
	}
	if (state->payload_restore_generation != row->restore_generation)
	{
		memset(state->payload_copies, 0,
			   sizeof(*state->payload_copies) * row->fetched_count);
		state->payload_restore_generation = row->restore_generation;
	}
	copy = &state->payload_copies[row->fetched_index];
	if (!copy->valid)
	{
		/* One immutable copy in the anchor's binding arena, shared by all
		 * parents of this already-visible candidate. The cache itself is a
		 * dense, bounded vector, not a TID hash or cross-snapshot cache. */
		copy->value = copy_payload(stage, value, false);
		copy->valid = true;
	}
	return copy->value;
}

static GgcFixedBinding *
extend_binding(GgcFixedState *state, const GgcFixedBinding *parent,
			   uint32 stage_index,
			   const GgcBatchTupleView *row)
{
	const GgcOwnedFixedStage *stage = &state->stages[stage_index];
	MemoryContext old;
	GgcFixedBinding *child;
	bool		isnull;
	Datum		identity;
	Datum		payload = (Datum) 0;

	if (state->budget_expanded_edges >= state->options.max_expanded_edges ||
		state->budget_created_bindings >= state->options.max_path_bindings)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("fixed graph execution resource limit exceeded"),
				 errdetail("expanded edges: %llu, created bindings: %llu",
						   (unsigned long long) state->budget_expanded_edges,
						   (unsigned long long) state->budget_created_bindings)));
	identity = GgcBatchTupleViewGetAttr(row, stage->plan.edge_identity_attnum, &isnull);
	if (isnull)
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("visible graph edge has a null identity")));
	if (stage->plan.payload_attnum != InvalidAttrNumber)
		payload = GgcBatchTupleViewGetAttr(row, stage->plan.payload_attnum, &isnull);
	else
		isnull = true;
	if (!isnull && !stage->payload_typbyval &&
		datumGetSize(payload, false, stage->payload_typlen) > state->binding_memory_limit)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("fixed graph binding payload exceeds memory limit"),
				 errhint("Increase work_mem or explicitly select the relational route.")));

	old = MemoryContextSwitchTo(state->binding_arena);
	int extra = stage->projection ? bms_num_members(stage->projection) : 0;
	child = (GgcFixedBinding *) palloc0(sizeof(*child) + extra * (sizeof(Datum) + sizeof(bool)));
	if (extra)
	{
		/* The restore arena is reset between batches. Own only the
		 * additional projected columns in the bounded binding arena. */
		Datum *values = (Datum *) (child + 1);
		bool *nulls = (bool *) (values + extra);
		int att = -1;
		int i = 0;

		while ((att = bms_next_member(stage->projection, att)) >= 0)
		{
			Form_pg_attribute attr = TupleDescAttr(row->tuple_desc, att - 1);
			Datum value = GgcBatchTupleViewGetAttr(row, att, &nulls[i]);
			if (!nulls[i])
				values[i] = datumCopy(value, attr->attbyval, attr->attlen);
			i++;
		}
		child->has_projection = true;
	}
	child->ordinal = allocate_binding_ordinal(state);
	child->parent = parent;
	child->depth = stage_index + 1;
	child->mult = 1;
	child->endpoint = DatumGetInt64(row->candidate.opposite_key);
	child->edge = GgcIntegerKeyValue(identity, stage->identity_type);
	child->payload_isnull = isnull;
	child->payload = copy_binding_payload(state, stage, row, payload, isnull);
	child->endpoint_handle = row->candidate.opposite_handle;
	MemoryContextSwitchTo(old);

	state->budget_expanded_edges++;
	state->budget_created_bindings++;
	state->instrumentation.expanded_edges++;
	state->instrumentation.created_bindings++;
	return child;
}

static void
accumulate_batch(GgcBatchInstrumentation *target,
				 const GgcBatchInstrumentation *source)
{
#define ADD_FIELD(f) target->f += source->f
	ADD_FIELD(parent_bindings);
	ADD_FIELD(endpoint_requests);
	ADD_FIELD(shared_parent_requests);
	ADD_FIELD(endpoint_batches);
	ADD_FIELD(candidate_batches);
	ADD_FIELD(candidates_received);
	ADD_FIELD(candidate_bytes);
	ADD_FIELD(heap_page_groups);
	ADD_FIELD(prefetch_submitted);
	ADD_FIELD(prefetch_already_cached);
	ADD_FIELD(prefetch_io_started);
	ADD_FIELD(tableam_fetches);
	ADD_FIELD(visibility_rejects);
	ADD_FIELD(visibility_reuses);
	ADD_FIELD(hot_redirects);
	ADD_FIELD(restored_bindings);
	ADD_FIELD(shared_blks_hit);
	ADD_FIELD(shared_blks_read);
	ADD_FIELD(rescan_count);
	ADD_FIELD(small_batches);
	ADD_FIELD(first_row_batches);
	ADD_FIELD(provider_directory_lookups);
	ADD_FIELD(provider_ref_direct_lookups);
	ADD_FIELD(provider_ref_fallbacks);
	ADD_FIELD(provider_slot_dereferences);
	ADD_FIELD(provider_physical_candidates);
	ADD_FIELD(batch_setup_us);
	ADD_FIELD(provider_getnext_us);
	ADD_FIELD(heap_restore_us);
#undef ADD_FIELD
	target->first_row_us += source->first_row_us;
	target->peak_candidate_count = Max(target->peak_candidate_count,
		source->peak_candidate_count);
	target->peak_candidate_bytes = Max(target->peak_candidate_bytes,
		source->peak_candidate_bytes);
	target->peak_inflight_pages = Max(target->peak_inflight_pages,
		source->peak_inflight_pages);
	target->peak_pins = Max(target->peak_pins, source->peak_pins);
	target->peak_restore_bytes = Max(target->peak_restore_bytes,
		source->peak_restore_bytes);
	target->last_reason = source->last_reason;
}

static void
safe_batch_rescan(GgcFixedState *state,
				  const GgcOpenRequestV2 *request,
				  const GgcBatchParent *parents, uint32 parent_count)
{
	PG_TRY();
	{
		GgcBatchRescan(state->active_batch, request, parents, parent_count,
			&state->options.batch_options);
	}
	PG_CATCH();
	{
		/* GgcBatchRescan owns and destroys its state on every ERROR. */
		state->active_batch = NULL;
		PG_RE_THROW();
	}
	PG_END_TRY();
}

static void
finish_active_batch(GgcFixedState *state)
{
	GgcBatchInstrumentation batch;

	if (!state->active_batch)
		return;
	GgcBatchGetInstrumentation(state->active_batch, &batch);
	accumulate_batch(&state->stage_instrumentation[state->active_stage].batch, &batch);
	GgcBatchEnd(state->active_batch);
	state->active_batch = NULL;
	state->batch_view_count = state->batch_view_pos = 0;
}

static void
initialize_request(GgcFixedState *state, uint32 stage_index,
				   GgcOpenRequestV2 *request)
{
	const GgcOwnedFixedStage *stage = &state->stages[stage_index];

	initialize_access_request(state, &stage->plan, stage->index_relid,
		stage->build_generation, stage->endpoint_opfamily, request);
}

static void
finish_direct_reader(GgcFixedState *state)
{
	GgcFixedDirect *direct = state->direct;

	if (!direct)
		return;
	state->direct = NULL;
	if (direct->cover_slot)
		ExecDropSingleTupleTableSlot(direct->cover_slot);
	if (BufferIsValid(direct->cover_vm))
		ReleaseBuffer(direct->cover_vm);
	/* The slot owns a buffer pin independently of the index fetch state. */
	if (direct->slot)
		ExecDropSingleTupleTableSlot(direct->slot);
	if (direct->fetch)
		graph_index_fetch_end(direct->fetch);
	if (direct->heap)
		table_close(direct->heap, NoLock);
	if (direct->scan)
		direct->provider->end(direct->scan);
	MemoryContextDelete(direct->context);
}

static bool
direct_scope_equal(const GgcFixedDirect *direct,
				   const GgcAdjProviderV2 *provider,
				   const GgcOpenRequestV2 *next)
{
	const GgcOpenRequestV2 *previous = &direct->request;

	if (direct->provider != provider ||
		MemoryContextGetParent(direct->context) != next->scan_context ||
		previous->scan_context != direct->context)
		return false;
#define SAME(f) (previous->f == next->f)
	return SAME(struct_size) && SAME(abi_version) && SAME(estate) &&
		SAME(resource_owner) && SAME(snapshot) && SAME(command_id) &&
		SAME(effective_role) && SAME(security_context) && SAME(graph_oid) &&
		SAME(edge_relid) && SAME(index_relid) && SAME(source_attnum) &&
		SAME(destination_attnum) && SAME(endpoint_type) &&
		SAME(endpoint_collation) && SAME(endpoint_opfamily) &&
		SAME(endpoint_domain) && SAME(direction) && SAME(required_caps) &&
		SAME(catalog_generation) && SAME(build_generation);
#undef SAME
}

static void
direct_set_endpoint(GgcFixedState *state, GgcFixedDirect *direct,
					uint32 stage, GgcFactorNode *parent)
{
	GgcEndpointHandleV2 *handle = factor_node_handle(state, parent);
	const GgcOwnedFixedStage *owned = &state->stages[stage];

	direct->endpoint = (GgcEndpointRequestV2) {
		.request_id = 1, .key = Int64GetDatum(parent->endpoint)};
	if (handle && GgcEndpointHandleScopeMatches(handle, &owned->provider->identity,
			owned->index_relid, owned->build_generation, owned->plan.endpoint_domain))
	{
		direct->endpoint.handle = *handle;
		state->stage_instrumentation[stage].handle_inputs++;
	}
	else if (handle && handle->origin != GGC_HANDLE_NONE)
		state->stage_instrumentation[stage].handle_scope_fallbacks++;
}

/* Only already-qualified factor stages reach here. No model-specific shape,
 * cardinality estimate or index name is used to select the singleton path. */
static bool
start_direct_reader(GgcFixedState *state, uint32 stage, GgcFactorNode *parent,
					uint32 count, GgcOpenRequestV2 *request)
{
	const GgcAdjProviderV2 *provider = state->stages[stage].provider;
	const GgcIndexLeaseOps *ops = GgcGetIndexLease(provider);
	GgcFixedDirect *direct;
	GgcBatchInstrumentation *stats = &state->stage_instrumentation[stage].batch;
	GgcRejectReason reason;
	MemoryContext old = CurrentMemoryContext;
	instr_time started;
	bool reuse;
	GgcFactorNode *node;
	uint64 inputs = 0;

	bool adj_endpoints = state->endpoint_set && state->edge_index_only &&
		state->endpoint_pipeline && provider == GetGgcGraphAdjProvider() &&
		!IsolationIsSerializable();

	if ((!ops && !adj_endpoints && !(provider->capabilities & GGC_CAP_HEAP_STREAM)) ||
		(ops && provider->get_instrumentation) ||
		state->options.batch_budget.preserve_order ||
		state->options.batch_options.first_row)
	{
		finish_direct_reader(state);
		return false;
	}
	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);
	finish_active_batch(state);
	reuse = state->direct && direct_scope_equal(state->direct, provider, request);
	if (!reuse)
	{
		MemoryContext context;

		finish_direct_reader(state);
		context = AllocSetContextCreate(state->context, "fixed factor index reader",
			ALLOCSET_SMALL_SIZES);
		direct = (GgcFixedDirect *) MemoryContextAllocZero(context, sizeof(*direct));
		direct->context = context;
		direct->provider = provider;
		direct->ops = ops;
		/* Publish before begin so the outer fixed error guard owns partial setup. */
		state->direct = direct;
	}
	direct = state->direct;
	if (direct->lease_active)
		elog(ERROR, "cannot change factor stage with an outstanding index lease");
	if (direct->slot)
		ExecClearTuple(direct->slot);
	direct->adj_endpoints = adj_endpoints;
	if (!adj_endpoints || count == 1 || !state->edge_probe_batch)
		direct_set_endpoint(state, direct, stage, parent);
	direct->request = *request;
	direct->request.scan_context = direct->context;
	direct->request.requests = &direct->endpoint;
	direct->request.request_count = 1;
	direct->parent = parent;
	node = parent;
	for (uint32 i = 0; i < count; i++, node = node->next)
		inputs += state->endpoint_set ? 1 : weighted_node(node)->paths;
	direct->parent_end = node;
	direct->cover_eligible = state->endpoint_set && state->edge_index_only &&
		state->stages[stage].cover_index[0] && state->stages[stage].cover_index[1];
	direct->multi_key = state->endpoint_set && state->edge_probe_batch &&
		(adj_endpoints || state->stages[stage].array_index_eligible) && count > 1 &&
		count <= state->endpoint_batch_limit && count <= request->budget.max_endpoints;
	if (direct->multi_key)
	{
		if (count > direct->array_capacity)
		{
			uint32 capacity = Max(count, GGC_FIXED_VIEW_BATCH_SIZE);

			if (direct->array_requests)
			{
				direct->array_requests = (GgcEndpointRequestV2 *) repalloc(direct->array_requests,
					capacity * sizeof(GgcEndpointRequestV2));
				direct->array_parents = (GgcFactorNode **) repalloc(direct->array_parents,
					capacity * sizeof(GgcFactorNode *));
			}
			else
			{
				direct->array_requests = (GgcEndpointRequestV2 *) MemoryContextAlloc(direct->context,
					capacity * sizeof(GgcEndpointRequestV2));
				direct->array_parents = (GgcFactorNode **) MemoryContextAlloc(direct->context,
					capacity * sizeof(GgcFactorNode *));
			}
			direct->array_capacity = capacity;
		}
		node = parent;
		for (uint32 i = 0; i < count; i++, node = node->next)
			direct->array_parents[i] = node;
		/* Small bounded insertion sort; singleton requests allocate nothing. */
		if (count > GGC_FIXED_VIEW_BATCH_SIZE)
			qsort(direct->array_parents, count, sizeof(GgcFactorNode *), endpoint_parent_cmp);
		else for (uint32 i = 1; i < count; i++)
		{
			GgcFactorNode *item = direct->array_parents[i];
			uint32 j = i;
			while (j && direct->array_parents[j - 1]->endpoint > item->endpoint)
			{
				direct->array_parents[j] = direct->array_parents[j - 1];
				j--;
			}
			direct->array_parents[j] = item;
		}
		for (uint32 i = 0; i < count; i++)
		{
			if (adj_endpoints)
			{
				direct_set_endpoint(state, direct, stage, direct->array_parents[i]);
				direct->array_requests[i] = direct->endpoint;
				direct->array_requests[i].request_id = i + 1;
			}
			else
				direct->array_requests[i] = (GgcEndpointRequestV2) {
					.request_id = i + 1, .key = Int64GetDatum(direct->array_parents[i]->endpoint)};
		}
		direct->array_count = count;
		direct->array_pos = 0;
		direct->request.requests = direct->array_requests;
		direct->request.request_count = count;
		state->stage_instrumentation[stage].edge_array_batches++;
	}
	direct->eof = direct->first_row = false;
	direct->candidate_count = direct->candidate_pos = 0;
	direct->started_at = GetCurrentTimestamp();
	MemoryContextSwitchTo(direct->context);
	if (reuse)
	{
		direct->provider->rescan(direct->scan, &direct->request);
		stats->rescan_count++;
	}
	else
	{
		const GgcProviderSetupOps *setup = GgcGetProviderSetup(provider);

		/* Not a cached authorization: an opted-in begin validates the live
		 * request again under the references it will actually retain. */
		if ((!setup || !setup->self_validating_begin) &&
			!provider->validate(&direct->request, &reason))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("graph provider rejected singleton factor request (%d)", reason)));
		direct->scan = provider->begin_batch(&direct->request);
		if (!ops && !adj_endpoints)
		{
			direct->heap = table_open(request->edge_relid, AccessShareLock);
			if (!graph_rel_is_row_table(direct->heap))
				elog(ERROR, "graph heap stream requires an ordinary heap relation");
			direct->fetch = graph_index_fetch_begin(direct->heap);
			direct->slot = graph_slot_create(direct->heap, NULL);
			direct->candidate_capacity = Min(GGC_FIXED_VIEW_BATCH_SIZE,
				Min(request->budget.max_candidates,
					request->budget.max_candidate_bytes / sizeof(GgcAdjItemV2)));
			direct->candidates = (GgcAdjItemV2 *) palloc(direct->candidate_capacity * sizeof(GgcAdjItemV2));
		}
	}
	if (direct->multi_key && ops && ops->btree_values && ops->set_range_probe &&
		ops->set_range_probe(direct->scan, state->edge_range_probe))
		state->stage_instrumentation[stage].edge_range_batches++;
	MemoryContextSwitchTo(old);
	if (state->timing)
	{
		instr_time finished;

		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		stats->batch_setup_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	stats->parent_bindings += count;
	stats->endpoint_requests += direct->multi_key ? count : 1;
	stats->endpoint_batches++;
	if (ops || adj_endpoints)
		state->stages[stage].direct_index_batches++;
	state->active_stage = stage;
	state->stage_instrumentation[stage].executions++;
	state->stage_instrumentation[stage].input_bindings += inputs;
	return true;
}

/* Unlike a restore group, this cursor owns no heap tuple copies or parent
 * sorting arrays. TableAM retains the HOT/MVCC/SSI behavior. The slot pins its
 * page until the next read; the fixed consumer copies retained values into
 * its budgeted arena. Provider batches contain values, never page pointers. */
static bool
next_heap_stream_row(GgcFixedState *state, GgcFactorRow *row)
{
	GgcFixedDirect *direct = state->direct;
	GgcBatchInstrumentation *stats = &state->stage_instrumentation[state->active_stage].batch;
	MemoryContext caller = CurrentMemoryContext;
	BufferUsage before = GRAPH_PG_BUFFER_USAGE;
	BufferUsage delta = {0};
	instr_time started;
	bool found = false;
	Size bytes;

	if (direct->eof && direct->parent->next == direct->parent_end)
		return false;
	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);
	ExecClearTuple(direct->slot);
	MemoryContextSwitchTo(direct->context);
	while (!found)
	{
		GgcAdjItemV2 *candidate;
		ItemPointerData visible_tid;
		bool call_again = false;
		bool all_dead = false;
		bool isnull;
		Datum opposite;

		CHECK_FOR_INTERRUPTS();
		if (direct->eof)
		{
			if (direct->parent->next == direct->parent_end)
				break;
			direct->parent = direct->parent->next;
			direct_set_endpoint(state, direct, state->active_stage, direct->parent);
			direct->provider->rescan(direct->scan, &direct->request);
			direct->first_row = direct->eof = false;
			direct->started_at = GetCurrentTimestamp();
			stats->rescan_count++;
			stats->endpoint_requests++;
			stats->endpoint_batches++;
		}
		if (direct->candidate_pos == direct->candidate_count)
		{
			int count = direct->provider->getnext_batch(direct->scan,
				direct->candidates, direct->candidate_capacity);

			if (count < 0 || count > direct->candidate_capacity)
				elog(ERROR, "graph heap stream received an invalid candidate batch");
			direct->candidate_count = count;
			direct->candidate_pos = 0;
			if (direct->provider->get_instrumentation)
			{
				GgcProviderInstrumentation current;

				direct->provider->get_instrumentation(direct->scan, &current);
#define ADD_COUNTER(f) stats->provider_##f += current.f - direct->provider_counters.f
				ADD_COUNTER(directory_lookups);
				ADD_COUNTER(ref_direct_lookups);
				ADD_COUNTER(ref_fallbacks);
				ADD_COUNTER(slot_dereferences);
				ADD_COUNTER(physical_candidates);
#undef ADD_COUNTER
				direct->provider_counters = current;
			}
			if (!count)
			{
				direct->eof = true;
				continue;
			}
			stats->candidate_batches++;
			stats->candidates_received += count;
			stats->candidate_bytes += count * sizeof(GgcAdjItemV2);
			stats->peak_candidate_count = Max(stats->peak_candidate_count, count);
			stats->peak_candidate_bytes = Max(stats->peak_candidate_bytes,
				direct->candidate_capacity * sizeof(GgcAdjItemV2));
		}
		candidate = &direct->candidates[direct->candidate_pos++];
		if (candidate->request_id != 1 ||
			candidate->edge_relid != direct->request.edge_relid ||
			!ItemPointerIsValid(&candidate->root_tid))
			elog(ERROR, "graph heap stream received an invalid heap candidate");
		visible_tid = candidate->root_tid;
		stats->tableam_fetches++;
		stats->heap_page_groups++;
		found = graph_index_fetch_tuple(direct->fetch, &visible_tid,
			direct->request.snapshot, direct->slot, &call_again, &all_dead);
		if (call_again)
			elog(ERROR, "graph heap stream requires one MVCC tuple per TID");
		if (!found)
		{
			stats->visibility_rejects++;
			ExecClearTuple(direct->slot);
			continue;
		}
		opposite = slot_getattr(direct->slot, direct->request.direction == GGC_OUT ?
			direct->request.destination_attnum : direct->request.source_attnum, &isnull);
		if (isnull)
			elog(ERROR, "visible graph edge has a null opposite endpoint");
		row->parent = direct->parent;
		row->opposite = GgcIntegerKeyValue(opposite, state->stages[state->active_stage].opposite_type);
		row->opposite_handle = &candidate->opposite_handle;
		row->slot = direct->slot;
		{ ItemPointerData _tid = graph_slot_get_tid(direct->slot); if (!ItemPointerEquals(&candidate->root_tid, &_tid)) stats->hot_redirects++; }
		stats->restored_bindings++;
	}
	bytes = MemoryContextMemAllocated(direct->context, true);
	if (bytes > direct->request.budget.max_restore_bytes)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("graph heap stream exceeds restore byte budget")));
	stats->peak_restore_bytes = Max(stats->peak_restore_bytes, bytes);
	/* A heap fetch state and slot, plus the provider's Slot/data pair. */
	stats->peak_pins = Max(stats->peak_pins, 4U);
	stats->peak_inflight_pages = Max(stats->peak_inflight_pages, 3U);
	MemoryContextSwitchTo(caller);
	BufferUsageAccumDiff(&delta, &GRAPH_PG_BUFFER_USAGE, &before);
	stats->shared_blks_hit += delta.shared_blks_hit;
	stats->shared_blks_read += delta.shared_blks_read;
	if (state->timing)
	{
		instr_time finished;

		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		stats->heap_restore_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	if (found && !direct->first_row)
	{
		stats->first_row_us += TimestampDifferenceMicroseconds(direct->started_at, GetCurrentTimestamp());
		direct->first_row = true;
	}
	stats->last_reason = direct->eof ? GGC_BATCH_REASON_PROVIDER_EOF : GGC_BATCH_REASON_CANDIDATE_LIMIT;
	return found;
}

static inline int64
graph_itup_get_int64_fast(IndexTuple tuple, TupleDesc desc, AttrNumber attnum,
						  int16 fixed_off, bool is_int8, Oid type, bool *isnull)
{
	if (likely(!IndexTupleHasNulls(tuple) && fixed_off >= 0 && is_int8))
	{
		int64 val;
		memcpy(&val, (char *) tuple + MAXALIGN(sizeof(IndexTupleData)) + fixed_off, sizeof(val));
		*isnull = false;
		return val;
	}
	return GgcIntegerKeyValue(index_getattr(tuple, attnum, desc, isnull), type);
}

/* The B-tree returns these keys in ascending order. A single heap
 * block can cover several keys from the same array request. */
static inline void
match_array_parent(GgcFixedDirect *direct, IndexScanDesc scan, IndexTuple tuple)
{
	bool		isnull;
	int64		key;

	if (unlikely(!tuple))
		elog(ERROR, "multi-key graph lease returned no index tuple");
	if (likely(!IndexTupleHasNulls(tuple) && scan->indexRelation->rd_opcintype[0] == INT8OID))
	{
		memcpy(&key, (char *) tuple + MAXALIGN(sizeof(IndexTupleData)), sizeof(key));
		isnull = false;
	}
	else
		key = GgcIntegerKeyValue(index_getattr(tuple, 1, scan->xs_itupdesc, &isnull),
								 scan->indexRelation->rd_opcintype[0]);
	if (unlikely(isnull))
		elog(ERROR, "multi-key graph lease returned a null key");
	while (direct->array_pos < direct->array_count &&
		   direct->array_parents[direct->array_pos]->endpoint < key)
		direct->array_pos++;
	if (unlikely(direct->array_pos == direct->array_count ||
		   direct->array_parents[direct->array_pos]->endpoint != key))
		elog(ERROR, "multi-key graph lease returned an unexpected key");
	direct->parent = direct->array_parents[direct->array_pos];
}

/* Return one borrowed slot, without allocating a candidate/restore group.
 * Prefix construction consumes all its rows inside one GgcFixedNext call,
 * so it may share a bounded lease across internal calls here. No external
 * callback runs between those reads: prefix charging and arena copies remain
 * in the fixed executor. Final rows always return the lease before delivery.
 * EOF/capacity ends a lease before a Provider rescan; ERROR cleanup owns it. */
/* A distinct endpoint set has no edge projections or predicates. Identity
 * and both endpoints are NOT NULL by resolve_stage(). The AM resolves MVCC
 * before exposing the opposite key. Vertex visibility is still checked by
 * the normal frontier consumer. Only keys and slot IDs cross this boundary. */
static uint32
read_adj_chunk(GgcFixedState *state, int64 *keys, uint64 *slots, uint32 capacity)
{
	GgcFixedDirect *direct = state->direct;
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[state->active_stage];
	GgcBatchInstrumentation *stats = &instr->batch;
	GgcProviderInstrumentation current;
	MemoryContext old;
	BufferUsage before = GRAPH_PG_BUFFER_USAGE;
	BufferUsage delta = {0};
	instr_time started;
	uint32 count = 0;

	if (direct->eof && (direct->multi_key || direct->parent->next == direct->parent_end))
		return 0;
	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);
	capacity = Min(capacity, direct->request.budget.max_candidate_bytes / (sizeof(int64) + sizeof(uint64)));
	old = MemoryContextSwitchTo(direct->context);
	while (count < capacity)
	{
		CHECK_FOR_INTERRUPTS();
		if (direct->eof)
		{
			if (direct->multi_key || direct->parent->next == direct->parent_end)
				break;
			direct->parent = direct->parent->next;
			direct_set_endpoint(state, direct, state->active_stage, direct->parent);
			direct->provider->rescan(direct->scan, &direct->request);
			direct->eof = false;
			stats->rescan_count++;
			stats->endpoint_requests++;
			stats->endpoint_batches++;
		}
		count += GgcGraphAdjReadEndpoints(direct->scan, keys + count, slots + count, capacity - count);
		direct->eof = count < capacity;
	}
	MemoryContextSwitchTo(old);
	Size bytes = MemoryContextMemAllocated(direct->context, true);
	if (bytes > direct->request.budget.max_restore_bytes)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("graph adjacency reader exceeds restore byte budget")));
	instr->memory_checks++;
	instr->direct_calls++;
	stats->peak_restore_bytes = Max(stats->peak_restore_bytes, bytes);
	direct->provider->get_instrumentation(direct->scan, &current);
#define ADD_COUNTER(f) stats->provider_##f += current.f - direct->provider_counters.f
	ADD_COUNTER(directory_lookups);
	ADD_COUNTER(ref_direct_lookups);
	ADD_COUNTER(ref_fallbacks);
	ADD_COUNTER(slot_dereferences);
	ADD_COUNTER(physical_candidates);
#undef ADD_COUNTER
	direct->provider_counters = current;
	BufferUsageAccumDiff(&delta, &GRAPH_PG_BUFFER_USAGE, &before);
	stats->shared_blks_hit += delta.shared_blks_hit;
	stats->shared_blks_read += delta.shared_blks_read;
	if (state->timing)
	{
		instr_time finished;

		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		stats->provider_getnext_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	if (count)
	{
		factor_charge(state, count);
		instr->endpoint_chunks++;
		instr->chunk_rows += count;
		instr->edge_index_only += count;
		stats->candidate_batches++;
		stats->candidates_received += count;
		stats->candidate_bytes += count * (sizeof(int64) + sizeof(uint64));
		stats->peak_candidate_count = Max(stats->peak_candidate_count, count);
		stats->peak_candidate_bytes = Max(stats->peak_candidate_bytes,
			count * (sizeof(int64) + sizeof(uint64)));
		if (!direct->first_row)
		{
			stats->first_row_us += TimestampDifferenceMicroseconds(direct->started_at, GetCurrentTimestamp());
			direct->first_row = true;
		}
	}
	stats->last_reason = direct->eof ? GGC_BATCH_REASON_PROVIDER_EOF : GGC_BATCH_REASON_CANDIDATE_LIMIT;
	return count;
}

/* endpoints!=NULL consumes a bounded value chunk entirely inside one call.
 * Only builtin B-tree unordered endpoint sets opt in: copy bigint values,
 * never slots/heap pointers, and charge every visible candidate immediately.
 * Check AM memory after every fetch, including allocation-free leaf runs;
 * only redundant pre-read checks and context/buffer-accounting transitions
 * are amortized. No security, visibility or resource check is skipped. */
static uint32
read_direct_rows(GgcFixedState *state, GgcFactorRow *row,
				 int64 *endpoints, uint32 max_values)
{
	GgcFixedDirect *direct = state->direct;
	GgcOwnedFixedStage *stage = &state->stages[state->active_stage];
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[state->active_stage];
	GgcBatchInstrumentation *stats = &instr->batch;
	MemoryContext old = CurrentMemoryContext;
	BufferUsage started_usage = GRAPH_PG_BUFFER_USAGE;
	BufferUsage delta_usage = {0};
	instr_time started;
	bool found = false;
	uint32 delivered = 0;
	/* Stage mapping and the request budget do not change during these
	 * synchronous reads. Parent rescans change only the endpoint key. */
	const AttrNumber opposite_attnum = direct->request.direction == GGC_OUT ?
		direct->request.destination_attnum : direct->request.source_attnum;
	const Oid opposite_type = stage->opposite_type;
	const uint32 capacity = endpoints ?
		Min(direct->request.budget.max_candidates, GGC_ENDPOINT_CHUNK_MAX) :
		(state->active_stage + 1 < state->stage_count ?
			Min(direct->request.budget.max_candidates, GGC_FIXED_VIEW_BATCH_SIZE) : 1);

	if (!direct->ops)
		return next_heap_stream_row(state, row);
	if (direct->eof && (direct->multi_key || direct->parent->next == direct->parent_end))
		return false;
	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);
	if (endpoints && (!state->endpoint_set ||
		(!direct->multi_key && !direct->cover_eligible) ||
		!btree_value_provider(direct->provider) || !max_values))
		elog(ERROR, "invalid graph endpoint chunk request");
	instr->direct_calls++;
	if (endpoints)
		instr->endpoint_chunks++;
	if (direct->slot)
		ExecClearTuple(direct->slot);
	while (!found || (endpoints && delivered < max_values))
	{
		GgcIndexLease *lease = &direct->lease;
		IndexScanDesc scan;
		ItemPointer tid;
		uint32 consumed = 0;
		bool eof = false;
		bool new_lease = false;
		bool identity_isnull = false;
		Size bytes;

		found = false;
		CHECK_FOR_INTERRUPTS();
		if (direct->eof)
		{
			if (direct->multi_key || direct->parent->next == direct->parent_end)
				break;
			/* Advance the logical parent window using the same Provider-owned
			 * scan. Only one endpoint request and one scan hold resources;
			 * there is no singleton/multi-endpoint owner handoff. */
			direct->parent = direct->parent->next;
			direct->endpoint.key = Int64GetDatum(direct->parent->endpoint);
			direct->first_row = direct->eof = false;
			direct->started_at = GetCurrentTimestamp();
			MemoryContextSwitchTo(direct->context);
			direct->provider->rescan(direct->scan, &direct->request);
			MemoryContextSwitchTo(old);
			stats->rescan_count++;
			stats->endpoint_requests++;
			stats->endpoint_batches++;
		}
		if (!direct->lease_active)
		{
			MemoryContext ancestor;

			if (!direct->ops->begin(direct->scan, capacity, direct->cover_eligible, lease))
			{
				direct->eof = true;
				continue;
			}
			direct->lease_active = true;
			new_lease = true;
			instr->lease_acquisitions++;
			direct->lease_consumed = 0;
			scan = lease->scan;
			for (ancestor = lease->am_context; ancestor;
				 ancestor = MemoryContextGetParent(ancestor))
				if (ancestor == direct->context)
					break;
			if (!scan || !lease->am_context || !ancestor ||
				lease->capacity == 0 || lease->capacity > capacity ||
				lease->capacity > PG_UINT64_MAX - lease->ordinal ||
				lease->request_id != (direct->multi_key ? 0 : 1) ||
				!scan->heapRelation || !scan->indexRelation ||
				RelationGetRelid(scan->heapRelation) != direct->request.edge_relid ||
				RelationGetRelid(scan->indexRelation) != direct->request.index_relid ||
				scan->xs_snapshot != direct->request.snapshot ||
				!graph_rel_is_row_table(scan->heapRelation))
				elog(ERROR, "invalid bounded factor index lease");
			if (state->btree_seek_hint && direct->multi_key &&
				btree_value_provider(direct->provider))
			{
				MemoryContextSwitchTo(lease->am_context);
				graph_bt_seek_hint(scan);
				MemoryContextSwitchTo(old);
			}
			if ((state->btree_batch_route || state->btree_int8_compare) &&
				btree_value_provider(direct->provider))
			{
				MemoryContextSwitchTo(lease->am_context);
				graph_bt_batch_opts(scan, state->btree_batch_route, state->btree_int8_compare);
				MemoryContextSwitchTo(old);
			}
		}
		scan = lease->scan;
		if (!endpoints && direct->cover_eligible && !direct->cover_slot)
		{
			MemoryContextSwitchTo(direct->context);
			direct->cover_slot = MakeSingleTupleTableSlot(
				RelationGetDescr(scan->heapRelation), false, TableAmHeap);
		}
		if (!direct->cover_eligible && !direct->slot)
		{
			MemoryContextSwitchTo(direct->context);
			direct->slot = graph_slot_create(scan->heapRelation, NULL);
		}
		if (!endpoints || new_lease)
		{
			bytes = MemoryContextMemAllocated(direct->context, true);
			instr->memory_checks++;
			if (bytes > direct->request.budget.max_restore_bytes)
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
								errmsg("singleton factor reader exceeds restore byte budget")));
		}
		MemoryContextSwitchTo(lease->am_context);
		tid = index_getnext_tid(scan, ForwardScanDirection);
		if (!tid)
			eof = true;
		else
		{
			ItemPointerData root = *tid;
			bool isnull;
			Datum opposite;
			TupleTableSlot *visible = direct->slot;

			if (direct->multi_key)
				match_array_parent(direct, scan, scan->xs_itup);
			if (!ItemPointerIsValid(&root) || scan->xs_recheck)
				elog(ERROR, "singleton factor reader requires an exact heap TID");
			consumed = 1;
			if (direct->cover_eligible && graph_index_tuple_visible_index_only(scan,
					ItemPointerGetBlockNumber(&root), &direct->cover_vm))
			{
				if (!scan->xs_itup || !scan->xs_itupdesc)
					elog(ERROR, "covering graph lease returned no index tuple");
				/* Chunks consume only an integer key and an identity NULL check.
				 * Only scalar callers borrow the two-column virtual slot. */
				if (endpoints)
					visible = NULL;
				else
				{
					AttrNumber wanted[2] = {
						opposite_attnum, stage->plan.edge_identity_attnum};

					visible = direct->cover_slot;
					ExecClearTuple(visible);
					memset(visible->tts_isnull, true,
						visible->tts_tupleDescriptor->natts * sizeof(bool));
					for (int i = 0; i < 2; i++)
						visible->tts_values[wanted[i] - 1] = index_getattr(scan->xs_itup,
							stage->cover_index[i], scan->xs_itupdesc,
							&visible->tts_isnull[wanted[i] - 1]);
					ExecStoreVirtualTuple(visible);
				}
				/* Index TID first, VM second, matching IndexOnlyNext. Updates
				 * clear VM before publishing their index changes. SSI still
				 * needs the heap-page predicate lock when no heap is read. */
				if (unlikely(IsolationIsSerializable()))
					PredicateLockPage(scan->heapRelation, ItemPointerGetBlockNumber(&root),
						scan->xs_snapshot);
				instr->edge_index_only++;
				found = true;
			}
			else
			{
				/* Do not add a retained VM pin to the heap fallback budget. */
				if (BufferIsValid(direct->cover_vm))
				{
					ReleaseBuffer(direct->cover_vm);
					direct->cover_vm = InvalidBuffer;
				}
				if (unlikely(!direct->slot))
				{
					MemoryContext prev = MemoryContextSwitchTo(direct->context);
					direct->slot = graph_slot_create(scan->heapRelation, NULL);
					MemoryContextSwitchTo(prev);
					visible = direct->slot;
				}
				stats->tableam_fetches++;
				instr->edge_heap_fetches++;
				stats->heap_page_groups++;
				found = graph_index_fetch_heap(scan, direct->slot);
			}
			if (scan->xs_continue_hot)
				elog(ERROR, "singleton factor reader requires one MVCC tuple per TID");
			if (found)
			{
				int64		opp_val;

				if (visible)
				{
					opposite = slot_getattr(visible, opposite_attnum, &isnull);
					if (unlikely(isnull))
						elog(ERROR, "visible graph edge has a null opposite endpoint");
					opp_val = GgcIntegerKeyValue(opposite, opposite_type);
				}
				else
				{
					Assert(endpoints && direct->cover_eligible);
					opp_val = graph_itup_get_int64_fast(scan->xs_itup, scan->xs_itupdesc,
						stage->cover_index[0], stage->cover_offset[0], stage->cover_int8[0],
						opposite_type, &isnull);
					if (unlikely(isnull))
						elog(ERROR, "visible graph edge has a null opposite endpoint");
					if (unlikely(IndexTupleHasNulls(scan->xs_itup)))
						(void) index_getattr(scan->xs_itup, stage->cover_index[1],
							scan->xs_itupdesc, &identity_isnull);
				}
				row->parent = direct->parent;
				row->opposite = opp_val;
				row->opposite_handle = NULL;
				row->slot = visible;
				if (visible && visible != direct->cover_slot) { ItemPointerData _tid = graph_slot_get_tid(visible); if (!ItemPointerEquals(&root, &_tid)) stats->hot_redirects++; }
				if (endpoints && !visible && !identity_isnull)
				{
					IndexTuple	items[GGC_ENDPOINT_CHUNK_MAX];
					int			room = Min(lease->capacity - direct->lease_consumed,
										   max_values - delivered) - 1;
					int			more;
					uint64		left = Min(state->options.max_expanded_edges - state->budget_expanded_edges,
										   state->options.max_path_bindings - state->budget_created_bindings);

					room = left > 1 ? (int) Min((uint64) room, left - 1) : 0;
					/* The first TID has passed VM and SSI checks. The additional
					 * matches were copied under the very same index leaf pin
					 * before observing that VM bit. No heap or AM allocation. */
					Assert(room >= 0 && room < GGC_ENDPOINT_CHUNK_MAX);
					more = graph_bt_next_block(scan, ItemPointerGetBlockNumber(&root),
											items, room);
					const int16 cov_off = stage->cover_offset[0];
					const bool cov_i8 = stage->cover_int8[0];
					for (int i = 0; i < more; i++)
					{
						IndexTuple it = items[i];
						if (direct->multi_key)
							match_array_parent(direct, scan, it);
						opp_val = graph_itup_get_int64_fast(it, scan->xs_itupdesc,
							stage->cover_index[0], cov_off, cov_i8, opposite_type, &isnull);
						if (unlikely(isnull))
							elog(ERROR, "visible graph edge has a null opposite endpoint");
						if (unlikely(IndexTupleHasNulls(it)))
						{
							(void) index_getattr(it, stage->cover_index[1],
												scan->xs_itupdesc, &isnull);
							if (isnull)
								ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
												errmsg("visible graph edge has a null identity")));
						}
						endpoints[delivered + 1 + i] = opp_val;
					}
					consumed += more;
					instr->edge_index_only += more;
					state->batched_edges += more;
				}
				stats->restored_bindings += consumed;
			}
			else
			{
				stats->visibility_rejects++;
				ExecClearTuple(direct->slot);
			}
		}
		if (!endpoints)
			MemoryContextSwitchTo(old);
		direct->lease_consumed += consumed;
		if (eof || direct->lease_consumed == lease->capacity)
		{
			direct->ops->finish(direct->scan, lease, direct->lease_consumed, eof);
			direct->lease_active = false;
		}
		direct->eof = eof;
		bytes = MemoryContextMemAllocated(direct->context, true);
		instr->memory_checks++;
		if (bytes > direct->request.budget.max_restore_bytes)
			ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
							errmsg("singleton factor reader exceeds restore byte budget")));
		stats->peak_restore_bytes = Max(stats->peak_restore_bytes, bytes);
		if (consumed)
		{
			stats->candidate_batches++;
			stats->candidates_received += consumed;
			stats->candidate_bytes += consumed * sizeof(GgcAdjItemV2);
			stats->peak_candidate_count = Max(stats->peak_candidate_count, consumed);
			stats->peak_candidate_bytes = Max(stats->peak_candidate_bytes,
											   consumed * sizeof(GgcAdjItemV2));
			stats->peak_inflight_pages = Max(stats->peak_inflight_pages, 1U);
			/* Same public B-tree traversal + heap fetch conservative bound. */
			stats->peak_pins = Max(stats->peak_pins, 4U);
		}
		if (found)
		{
			if (endpoints)
			{
				factor_charge(state, consumed);
				if (row->slot)
					(void) slot_getattr(row->slot,
						stage->plan.edge_identity_attnum, &identity_isnull);
				if (identity_isnull)
					ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
									errmsg("visible graph edge has a null identity")));
				endpoints[delivered] = row->opposite;
				if (row->slot)
					ExecClearTuple(row->slot);
				instr->chunk_rows += consumed;
			}
			delivered += consumed;
		}
	}
	/* A chunk exposes only copied keys, never an outstanding lease. */
	if (endpoints && direct->lease_active)
	{
		direct->ops->finish(direct->scan, &direct->lease, direct->lease_consumed, false);
		direct->lease_active = false;
	}
	MemoryContextSwitchTo(old);
	BufferUsageAccumDiff(&delta_usage, &GRAPH_PG_BUFFER_USAGE, &started_usage);
	stats->shared_blks_hit += delta_usage.shared_blks_hit;
	stats->shared_blks_read += delta_usage.shared_blks_read;
	if (state->timing)
	{
		instr_time finished;

		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		stats->heap_restore_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	if (delivered && !direct->first_row)
	{
		stats->first_row_us += TimestampDifferenceMicroseconds(direct->started_at, GetCurrentTimestamp());
		direct->first_row = true;
	}
	stats->last_reason = direct->eof ? GGC_BATCH_REASON_PROVIDER_EOF : GGC_BATCH_REASON_CANDIDATE_LIMIT;
	return delivered;
}

static bool
next_direct_row(GgcFixedState *state, GgcFactorRow *row)
{
	return read_direct_rows(state, row, NULL, 1) != 0;
}

static const GgcFixedBinding *
binding_at_position(const GgcFixedBinding *binding, uint32 position)
{
	while (binding && binding->depth > position)
		binding = binding->parent;
	if (!binding || binding->depth != position)
		elog(ERROR, "invalid fixed graph binding position");
	return binding;
}

static const GgcFixedBinding *
stage_input_binding(const GgcFixedState *state, uint32 stage,
					const GgcFixedBinding *parent)
{
	return state->input_positions ?
		binding_at_position(parent, state->input_positions[stage]) : parent;
}

static bool
stage_matches_bound_key(GgcFixedState *state, uint32 stage,
						const GgcFixedBinding *parent, int64 opposite)
{
	if (state->match_positions && state->match_positions[stage] >= 0 &&
		binding_at_position(parent, state->match_positions[stage])->endpoint != opposite)
	{
		state->bound_key_rejections[stage]++;
		return false;
	}
	return true;
}

static void
start_parent_batch(GgcFixedState *state, uint32 stage_index,
				   uint32 start, uint32 count, bool reverse)
{
	GgcBatchParent *parents;
	GgcOpenRequestV2 request;
	GgcFixedStageInstrumentation *instrumentation =
		&state->stage_instrumentation[stage_index];
	MemoryContext old = MemoryContextSwitchTo(state->context);
	GgcOwnedFixedStage *access = reverse ?
		&state->reverse_stages[stage_index] : &state->stages[stage_index];

	/* A new stage/provider instance can reuse restore generation numbers.
	 * Invalidating at every parent-batch start also covers anchor-arena reset. */
	state->payload_restore_generation = 0;
	state->batch_view_count = state->batch_view_pos = 0;
	if (!state->batch_views)
		state->batch_views = (GgcBatchBindingView *) palloc(sizeof(*state->batch_views) * GGC_FIXED_VIEW_BATCH_SIZE);
	parents = (GgcBatchParent *) palloc0(sizeof(*parents) * count);
	MemoryContextSwitchTo(old);
	for (uint32 i = 0; i < count; i++)
	{
		GgcFixedBinding *binding = state->frontier.items[start + i];
		const GgcFixedBinding *input = stage_input_binding(state, stage_index, binding);

		parents[i].parent_id = i + 1;
		parents[i].parent_ordinal = binding->ordinal;
		Assert(binding->depth == stage_index);
		parents[i].key = Int64GetDatum(input->endpoint);
		if (GgcEndpointHandleScopeMatches(&input->endpoint_handle,
				&access->provider->identity, access->index_relid,
				access->build_generation, access->plan.endpoint_domain))
		{
			parents[i].handle = input->endpoint_handle;
			instrumentation->handle_inputs++;
		}
		else if (input->endpoint_handle.origin != GGC_HANDLE_NONE)
			instrumentation->handle_scope_fallbacks++;
	}
	initialize_access_request(state, &access->plan, access->index_relid,
		access->build_generation, access->endpoint_opfamily, &request);
	/* Keep only one batch. Cross-hop reuse requires identical immutable scope;
	 * a different index/direction/provider closes it and uses a fresh begin. */
	if (state->active_batch && !GgcBatchCanRescan(state->active_batch,
			access->provider, &request))
		finish_active_batch(state);
	if (state->active_batch)
	{
		if (state->active_stage != stage_index)
		{
			GgcBatchInstrumentation batch;

			GgcBatchGetInstrumentation(state->active_batch, &batch);
			accumulate_batch(&state->stage_instrumentation[state->active_stage].batch,
				&batch);
			GgcBatchResetInstrumentation(state->active_batch);
		}
		safe_batch_rescan(state, &request, parents, count);
	}
	else
		state->active_batch = GgcBatchBegin(
			access->provider, &request, parents, count,
			&state->options.batch_options);
	if (state->edge_index_only && state->options.column_acl &&
		access->provider == GetGgcGraphAdjProvider())
	{
		const GgcFixedLocalFilter *filter = &state->stages[stage_index].filter;

		if (!filter->edge || filter->edge_columns)
			GgcBatchEnableAdjCover(state->active_batch, access->plan.edge_identity_attnum,
				access->plan.payload_attnum, filter->edge_columns, &instrumentation->edge_index_only);
	}
	state->active_stage = stage_index;
	pfree(parents);
	instrumentation->executions++;
	instrumentation->input_bindings += count;
}

/* All views in one call borrow the same restore group. Do not fetch the next
 * group until the last view has been consumed. The caller owns cleanup if a
 * consumer fails; NextBindings itself destroys the batch if fetching fails. */
static inline const GgcBatchBindingView *
next_fixed_view(GgcFixedState *state)
{
	if (state->batch_view_pos >= state->batch_view_count)
	{
		state->batch_view_count = GgcBatchNextBindings(state->active_batch,
			state->batch_views, GGC_FIXED_VIEW_BATCH_SIZE);
		state->batch_view_pos = 0;
		if (state->batch_view_count == 0)
			return NULL;
	}
	return &state->batch_views[state->batch_view_pos++];
}

/* Meet returns only the shared vertex key. Parents with identical path
 * multiplicity can therefore share an endpoint-only provider batch, while
 * still counting every parallel edge and preserving its multiplicity. */
#define GGC_MEET_ADJ_REQUESTS 32U
static uint32
meet_adj_start(GgcFixedState *state, uint32 stage_index, GgcMeetCoverScan *mc,
			   const GgcMeetKeyMult *parents, uint32 remaining)
{
	const GgcOwnedFixedStage *stage = &state->stages[stage_index];
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[stage_index];
	GgcEndpointRequestV2 requests[GGC_MEET_ADJ_REQUESTS] = {0};
	GgcOpenRequestV2 request;
	initialize_access_request(state, &stage->plan, stage->index_relid, stage->build_generation,
		stage->endpoint_opfamily, &request);
	uint32 limit = Min(remaining, Min(GGC_MEET_ADJ_REQUESTS, request.budget.max_endpoints));
	limit = Min(limit, request.budget.max_restore_bytes / sizeof(*requests));
	if (!limit)
		elog(ERROR, "insufficient graph adjacency meet workspace");
	uint32 n = 0;
	while (n < limit && parents[n].mult == parents[0].mult)
	{
		requests[n].request_id = n + 1;
		requests[n].key = Int64GetDatum(parents[n].key);
		requests[n].handle.origin = GGC_HANDLE_NONE;
		++n;
	}
	if (!mc->adj_context)
		mc->adj_context = AllocSetContextCreate(mc->context,
			"fixed meet adjacency reader", ALLOCSET_SMALL_SIZES);
	request.scan_context = mc->adj_context;
	request.requests = requests;
	request.request_count = n;
	if (mc->adj_scan)
	{
		stage->provider->rescan(mc->adj_scan, &request);
		instr->batch.rescan_count++;
	}
	else
		mc->adj_scan = stage->provider->begin_batch(&request);

	Size bytes = MemoryContextMemAllocated(mc->adj_context, true);
	if (bytes > request.budget.max_restore_bytes)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("graph adjacency meet reader exceeds restore byte budget")));
	instr->batch.peak_restore_bytes = Max(instr->batch.peak_restore_bytes, bytes);
	instr->batch.endpoint_batches++;
	instr->batch.provider_directory_lookups += n;
	instr->batch.provider_slot_dereferences += n;
	return n;
}

static inline uint32
meet_adj_capacity(GgcFixedState *state)
{
	return Min(GGC_ENDPOINT_CHUNK_MAX, Min(state->options.batch_budget.max_candidates,
		state->options.batch_budget.max_candidate_bytes / (sizeof(int64) + sizeof(uint64))));
}

static inline uint32
meet_adj_read(GgcFixedState *state, uint32 stage_index, GgcMeetCoverScan *mc,
			  int64 *keys, uint32 capacity)
{
	uint64 slots[GGC_ENDPOINT_CHUNK_MAX];
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[stage_index];
	CHECK_FOR_INTERRUPTS();
	Assert(capacity > 0 && capacity <= GGC_ENDPOINT_CHUNK_MAX);
	uint32 count = GgcGraphAdjReadEndpoints(mc->adj_scan, keys, slots, capacity);
	instr->edge_index_only += count;
	instr->batch.candidates_received += count;
	instr->batch.provider_physical_candidates += count;
	state->batched_edges += count;
	return count;
}

static inline void
meet_adj_finish(GgcMeetCoverScan *mc)
{
	if (mc->adj_scan)
	{
		GetGgcGraphAdjProvider()->end(mc->adj_scan);
		mc->adj_scan = NULL;
	}
}

static void
finish_meet_cover_scan(GgcFixedState *state)
{
	GgcMeetCoverScan *mc = state ? state->meet_cover : NULL;

	if (!mc)
		return;
	state->meet_cover = NULL;
	meet_adj_finish(mc);
	if (BufferIsValid(mc->vm_buf))
	{
		ReleaseBuffer(mc->vm_buf);
		mc->vm_buf = InvalidBuffer;
	}
	if (mc->heap_slot)
	{
		ExecClearTuple(mc->heap_slot);
		ExecDropSingleTupleTableSlot(mc->heap_slot);
		mc->heap_slot = NULL;
	}
	if (mc->scan)
	{
		index_endscan(mc->scan);
		mc->scan = NULL;
	}
	if (mc->index_rel)
	{
		index_close(mc->index_rel, NoLock);
		mc->index_rel = NULL;
	}
	if (mc->edge_rel)
	{
		table_close(mc->edge_rel, NoLock);
		mc->edge_rel = NULL;
	}
	MemoryContextDelete(mc->context);
}

static inline bool
stage_meet_cover_eligible(const GgcFixedState *state, uint32 stage_index)
{
	const GgcOwnedFixedStage *stage = &state->stages[stage_index];

	return state->meet_fast && state->edge_index_only &&
		stage->plan.payload_attnum == InvalidAttrNumber &&
		!state->has_local_filters && !state->binding_filters &&
		!state->input_positions && !state->reverse_stages &&
		!state->options.batch_options.first_row &&
		(stage->adj_meet_cover ||
		 (stage->cover_index[0] && stage->cover_index[1] &&
		  btree_value_provider(stage->provider) &&
		  GgcGetIndexLease(stage->provider) != NULL));
}

static int
meet_key_mult_cmp(const void *a, const void *b)
{
	int64		ka = ((const GgcMeetKeyMult *) a)->key;
	int64		kb = ((const GgcMeetKeyMult *) b)->key;

	return ka < kb ? -1 : (ka > kb ? 1 : 0);
}

static uint32
meet_sort_and_merge(GgcMeetKeyMult *items, uint32 count)
{
	uint32		out;

	if (count <= 1)
		return count;
	if (count <= 64)
	{
		for (uint32 i = 1; i < count; i++)
		{
			GgcMeetKeyMult cur = items[i];
			uint32		j = i;

			while (j > 0 && items[j - 1].key > cur.key)
			{
				items[j] = items[j - 1];
				j--;
			}
			items[j] = cur;
		}
	}
	else if (count >= 256)
		graph_radix_sort_meet(items, count);
	else
		qsort(items, count, sizeof(*items), meet_key_mult_cmp);

	out = 0;
	for (uint32 i = 1; i < count; i++)
	{
		if (items[i].key == items[out].key)
		{
			if (unlikely(items[i].mult > PG_UINT64_MAX - items[out].mult))
				ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
								errmsg("graph meet path multiplicity overflow")));
			items[out].mult += items[i].mult;
		}
		else
			items[++out] = items[i];
	}
	return out + 1;
}

static GgcMeetCoverScan *
meet_cover_prepare_scan(GgcFixedState *state, uint32 stage_index)
{
	const GgcOwnedFixedStage *stage = &state->stages[stage_index];
	GgcMeetCoverScan *mc = state->meet_cover;
	MemoryContext old;

	if (!mc)
	{
		MemoryContext ctx = AllocSetContextCreate(state->context,
			"fixed meet cover scan", ALLOCSET_SMALL_SIZES);

		mc = (GgcMeetCoverScan *) MemoryContextAllocZero(ctx, sizeof(*mc));
		mc->context = ctx;
		mc->batch_ctx = AllocSetContextCreate(ctx, "fixed meet cover batch",
			ALLOCSET_SMALL_SIZES);
		mc->vm_buf = InvalidBuffer;
		mc->out_cap = GGC_MEET_COVER_OUT_BUF;
		mc->out_keys = (int64 *) MemoryContextAlloc(ctx, sizeof(int64) * mc->out_cap);
		state->meet_cover = mc;
	}
	if (stage->adj_meet_cover)
		return mc;
	if (mc->scan && (mc->edge_relid != stage->plan.edge_relid ||
					 mc->index_relid != stage->index_relid))
	{
		if (BufferIsValid(mc->vm_buf))
		{
			ReleaseBuffer(mc->vm_buf);
			mc->vm_buf = InvalidBuffer;
		}
		if (mc->heap_slot)
		{
			ExecClearTuple(mc->heap_slot);
			ExecDropSingleTupleTableSlot(mc->heap_slot);
			mc->heap_slot = NULL;
		}
		index_endscan(mc->scan);
		mc->scan = NULL;
		index_close(mc->index_rel, NoLock);
		mc->index_rel = NULL;
		table_close(mc->edge_rel, NoLock);
		mc->edge_rel = NULL;
		mc->eq_key_ready = false;
	}
	if (!mc->scan)
	{
		old = MemoryContextSwitchTo(mc->context);
		mc->edge_relid = stage->plan.edge_relid;
		mc->index_relid = stage->index_relid;
		mc->edge_rel = table_open(mc->edge_relid, AccessShareLock);
		mc->index_rel = index_open(mc->index_relid, AccessShareLock);
		mc->key_type = mc->index_rel->rd_opcintype[0];
		mc->key_int8 = (mc->key_type == INT8OID);
		GgcIntegerScanKey(&mc->eq_key, mc->key_type, BTEqualStrategyNumber, (Datum) 0);
		mc->eq_key_ready = true;
		mc->scan = index_beginscan(mc->edge_rel, mc->index_rel,
			state->startup_snapshot, 1, 0);
		if (state->btree_seek_hint)
			graph_bt_seek_hint(mc->scan);
		MemoryContextSwitchTo(old);
	}
	return mc;
}

static void
meet_cover_prime_batch(GgcFixedState *state, GgcMeetCoverScan *mc,
					   const GgcOwnedFixedStage *stage,
					   const GgcMeetKeyMult *keys, uint32 count,
					   bool *multi_key_out)
{
	ScanKeyData scan_key;
	bool		multi = (count >= 2 && stage->array_index_eligible);

	MemoryContextReset(mc->batch_ctx);
	*multi_key_out = multi;
	scan_key = mc->eq_key;
	if (multi)
	{
		MemoryContext old = MemoryContextSwitchTo(mc->batch_ctx);
		Datum	   *arr_vals = (Datum *) palloc(sizeof(Datum) * count);
		ArrayType  *array;

		for (uint32 i = 0; i < count; i++)
			arr_vals[i] = Int64GetDatum(keys[i].key);
		array = construct_array(arr_vals, count, INT8OID,
								sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE);
		pfree(arr_vals);
		MemoryContextSwitchTo(old);
		scan_key.sk_argument = PointerGetDatum(array);
		scan_key.sk_flags |= SK_SEARCHARRAY;
	}
	else
		scan_key.sk_argument = Int64GetDatum(keys[0].key);

	mc->scan->xs_want_itup = true;
	index_rescan(mc->scan, &scan_key, 1, NULL, 0);
	if (state->btree_batch_route || state->btree_int8_compare)
		graph_bt_batch_opts(mc->scan, state->btree_batch_route,
							state->btree_int8_compare);
}

static inline uint32
meet_cover_match_parent(GgcMeetCoverScan *mc, IndexTuple itup,
						const GgcMeetKeyMult *batch_keys, uint32 batch_count,
						uint32 *cur_pos)
{
	bool		isnull = false;
	int64		pkey = graph_itup_get_int64_fast(itup, mc->scan->xs_itupdesc,
							1, 0, mc->key_int8, mc->key_type, &isnull);
	uint32		pos = *cur_pos;

	if (unlikely(isnull))
		elog(ERROR, "covering meet index scan returned null endpoint key");
	while (pos < batch_count && batch_keys[pos].key < pkey)
		pos++;
	if (unlikely(pos >= batch_count || batch_keys[pos].key != pkey))
		elog(ERROR, "covering meet array scan returned unexpected endpoint key");
	*cur_pos = pos;
	return pos;
}

static bool
meet_cover_read_heap_fallback(GgcMeetCoverScan *mc,
							  const GgcOwnedFixedStage *stage,
							  bool multi_key,
							  const GgcMeetKeyMult *batch_keys,
							  uint32 batch_count, uint32 *cur_pos,
							  int64 *opp_out, uint64 *mult_out)
{
	IndexScanDesc scan = mc->scan;
	AttrNumber	opp_att = stage->plan.direction == GGC_OUT ?
		stage->plan.destination_attnum : stage->plan.source_attnum;
	AttrNumber	src_att = stage->plan.direction == GGC_OUT ?
		stage->plan.source_attnum : stage->plan.destination_attnum;
	bool		isnull = false;
	Datum		val;

	if (BufferIsValid(mc->vm_buf))
	{
		ReleaseBuffer(mc->vm_buf);
		mc->vm_buf = InvalidBuffer;
	}
	if (unlikely(!mc->heap_slot))
	{
		MemoryContext old = MemoryContextSwitchTo(mc->context);
		mc->heap_slot = graph_slot_create(mc->edge_rel, NULL);
		MemoryContextSwitchTo(old);
	}
	if (!graph_index_fetch_heap(scan, mc->heap_slot))
	{
		ExecClearTuple(mc->heap_slot);
		return false;
	}
	if (multi_key)
	{
		val = slot_getattr(mc->heap_slot, src_att, &isnull);
		if (unlikely(isnull))
		{
			ExecClearTuple(mc->heap_slot);
			return false;
		}
		int64		hkey = GgcIntegerKeyValue(val, mc->key_type);
		uint32		pos = *cur_pos;

		while (pos < batch_count && batch_keys[pos].key < hkey)
			pos++;
		if (pos >= batch_count || batch_keys[pos].key != hkey)
		{
			ExecClearTuple(mc->heap_slot);
			return false;
		}
		*cur_pos = pos;
		*mult_out = batch_keys[pos].mult;
	}
	else
		*mult_out = batch_keys[0].mult;

	val = slot_getattr(mc->heap_slot, opp_att, &isnull);
	if (unlikely(isnull))
	{
		ExecClearTuple(mc->heap_slot);
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("visible graph edge has a null opposite endpoint")));
	}
	*opp_out = GgcIntegerKeyValue(val, stage->opposite_type);
	(void) slot_getattr(mc->heap_slot, stage->plan.edge_identity_attnum, &isnull);
	ExecClearTuple(mc->heap_slot);
	if (unlikely(isnull))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
						errmsg("visible graph edge has a null identity")));
	return true;
}

static void
meet_cover_check_vertices_batch(GgcFixedState *state, uint32 stage_index,
								const GgcMeetKeyMult *cands, uint32 count,
								bool *visible)
{
	GgcOwnedFixedStage *owned = state->stages[stage_index].vertex_owner;
	GgcFixedLocalFilter *filter = &state->stages[stage_index].filter;
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[stage_index];

	if (!owned)
	{
		memset(visible, true, count * sizeof(bool));
		return;
	}
	if (count < 2 || !owned->vertex_index_only || filter->vertex != NULL ||
		!GgcBtreeArrayIndexEligible(graph_index_nkeyatts(owned->vertex_index),
			(owned->vertex_index->rd_indoption[0] & INDOPTION_DESC) != 0))
	{
		for (uint32 i = 0; i < count; i++)
			visible[i] = vertex_visible(state, stage_index, Int64GetDatum(cands[i].key));
		return;
	}

	memset(visible, 0, count * sizeof(bool));
	instr->vertex_probes += count;

	/* Fast zero-copy UBTree batch existence probe (single pass, persistent L1 route cache). */
	if (RelationIsUstoreFormat(owned->vertex_relation) &&
		RelationIsUBTree(owned->vertex_index) &&
		owned->vertex_index->rd_opcintype[0] == INT8OID)
	{
		MemoryContext old = MemoryContextSwitchTo(state->context);
		int64	   *vkeys = (int64 *) palloc(sizeof(int64) * count);
		uint64		io_cnt = 0;

		for (uint32 i = 0; i < count; i++)
			vkeys[i] = cands[i].key;
		if (!owned->vertex_scan)
		{
			owned->vertex_scan = index_beginscan(owned->vertex_relation,
				owned->vertex_index, state->startup_snapshot, 1, 0);
			instr->vertex_scan_starts++;
		}
		if (UBTreeGraphBatchExists(owned->vertex_scan, vkeys, count, visible, &io_cnt, NULL))
		{
			pfree(vkeys);
			MemoryContextSwitchTo(old);
			instr->vertex_index_only += io_cnt;
			instr->vertex_array_batches++;
			{
				uint32 rej = 0;
				for (uint32 i = 0; i < count; i++)
					if (!visible[i])
						rej++;
				instr->vertex_rejections += rej;
			}
			return;
		}
		pfree(vkeys);
		MemoryContextSwitchTo(old);
	}

	{
		Oid			vtype = owned->vertex_index->rd_opcintype[0];
		bool		vint8 = (vtype == INT8OID);
		MemoryContext old = MemoryContextSwitchTo(state->context);

		for (uint32 off = 0; off < count; off += GGC_MEET_COVER_BATCH_MAX)
		{
			uint32		n = Min(GGC_MEET_COVER_BATCH_MAX, count - off);
			ScanKeyData scan_key = owned->vertex_eq_key;
			Datum		arr_vals[GGC_MEET_COVER_BATCH_MAX];
			ArrayType  *array;
			uint32		pos = 0;
			ItemPointer tid;

			for (uint32 i = 0; i < n; i++)
				arr_vals[i] = Int64GetDatum(cands[off + i].key);
			array = construct_array(arr_vals, n, INT8OID,
									sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE);
			scan_key.sk_argument = PointerGetDatum(array);
			scan_key.sk_flags |= SK_SEARCHARRAY;
			rescan_vertex(state, stage_index, &scan_key, 1, true);
			if (state->btree_seek_hint)
				graph_bt_seek_hint(owned->vertex_scan);
			if (state->btree_batch_route || state->btree_int8_compare)
				graph_bt_batch_opts(owned->vertex_scan, state->btree_batch_route,
									state->btree_int8_compare);
			instr->vertex_array_batches++;

			while ((tid = index_getnext_tid(owned->vertex_scan, ForwardScanDirection)) != NULL)
			{
				CHECK_FOR_INTERRUPTS();
				if (unlikely(owned->vertex_scan->xs_recheck))
				{
					pfree(array);
					MemoryContextSwitchTo(old);
					elog(ERROR, "lossy fixed graph vertex index probe");
				}
				if (graph_index_tuple_visible_index_only(owned->vertex_scan,
						ItemPointerGetBlockNumber(tid), &owned->vertex_vm_buffer))
				{
					bool		isnull = false;
					int64		vk = graph_itup_get_int64_fast(owned->vertex_scan->xs_itup,
									owned->vertex_scan->xs_itupdesc, 1, 0, vint8, vtype, &isnull);

					if (unlikely(IsolationIsSerializable()))
						PredicateLockPage(owned->vertex_relation,
							ItemPointerGetBlockNumber(tid), state->startup_snapshot);
					while (pos < n && cands[off + pos].key < vk)
						pos++;
					if (pos < n && cands[off + pos].key == vk && !visible[off + pos])
					{
						visible[off + pos] = true;
						instr->vertex_index_only++;
					}
					{
						IndexTuple	extra[GGC_MEET_COVER_PAGE_DRAIN];
						int			more = graph_bt_next_block(owned->vertex_scan,
										ItemPointerGetBlockNumber(tid), extra,
										GGC_MEET_COVER_PAGE_DRAIN);

						for (int k = 0; k < more; k++)
						{
							int64		ek = graph_itup_get_int64_fast(extra[k],
											owned->vertex_scan->xs_itupdesc, 1, 0,
											vint8, vtype, &isnull);

							while (pos < n && cands[off + pos].key < ek)
								pos++;
							if (pos < n && cands[off + pos].key == ek && !visible[off + pos])
							{
								visible[off + pos] = true;
								instr->vertex_index_only++;
							}
						}
					}
				}
				else
				{
					TupleTableSlot *vslot = ensure_vertex_slot(state, owned);

					instr->vertex_heap_fetches++;
					if (graph_index_fetch_heap(owned->vertex_scan, vslot))
					{
						bool		isnull = false;
						Datum		vd = slot_getattr(vslot,
											owned->plan.vertex_key_attnum, &isnull);

						if (!isnull)
						{
							int64		vk = GgcIntegerKeyValue(vd, vtype);

							while (pos < n && cands[off + pos].key < vk)
								pos++;
							if (pos < n && cands[off + pos].key == vk)
								visible[off + pos] = true;
						}
						ExecClearTuple(vslot);
					}
				}
			}
			release_vertex_scan(owned);
			pfree(array);
		}
		MemoryContextSwitchTo(old);
	}
	{
		uint32		rej = 0;

		for (uint32 i = 0; i < count; i++)
			if (!visible[i])
				rej++;
		instr->vertex_rejections += rej;
	}
}

typedef struct GgcMeetBatchEmitCtx
{
	MemoryContext ctx;
	const GgcMeetKeyMult *parents;
	GgcMeetKeyMult **cands_ptr;
	uint32	   *cand_count_ptr;
	uint32	   *cand_cap_ptr;
} GgcMeetBatchEmitCtx;

static void
ubt_meet_stage_emit(uint32 ki, int64 opp, int64 unused_v2, ItemPointer tid, void *vctx)
{
	GgcMeetBatchEmitCtx *c = (GgcMeetBatchEmitCtx *) vctx;
	uint32		cnt = *c->cand_count_ptr;
	uint32		cap = *c->cand_cap_ptr;

	(void) unused_v2;
	(void) tid;
	if (unlikely(cnt == cap))
	{
		MemoryContext old = MemoryContextSwitchTo(c->ctx);
		cap = cap ? cap * 2 : 256U;
		*c->cands_ptr = (GgcMeetKeyMult *) repalloc(*c->cands_ptr, sizeof(GgcMeetKeyMult) * cap);
		*c->cand_cap_ptr = cap;
		MemoryContextSwitchTo(old);
	}
	(*c->cands_ptr)[cnt].key = opp;
	(*c->cands_ptr)[cnt].mult = c->parents[ki].mult;
	*c->cand_count_ptr = cnt + 1;
}

static void
ubt_meet_stage_emit_slice(uint32 ki, const char *entries, uint16 nitems, uint16 entry_size,
						  int16 v1_off, int16 v2_off, void *vctx)
{
	GgcMeetBatchEmitCtx *c = (GgcMeetBatchEmitCtx *) vctx;
	uint32		cnt = *c->cand_count_ptr;
	uint32		cap = *c->cand_cap_ptr;
	uint32		need = cnt + (uint32) nitems;
	uint64		mult = c->parents[ki].mult;

	(void) v2_off;
	if (unlikely(need > cap))
	{
		MemoryContext old = MemoryContextSwitchTo(c->ctx);
		uint32 newcap = cap ? cap : 256U;
		while (newcap < need)
			newcap *= 2;
		*c->cands_ptr = (GgcMeetKeyMult *) repalloc(*c->cands_ptr, sizeof(GgcMeetKeyMult) * newcap);
		*c->cand_cap_ptr = newcap;
		MemoryContextSwitchTo(old);
	}
	GgcMeetKeyMult *dst = *c->cands_ptr + cnt;
	for (uint16 j = 0; j < nitems; j++, entries += entry_size)
	{
		int64 opp;
		memcpy(&opp, entries + v1_off, sizeof(opp));
		dst[j].key = opp;
		dst[j].mult = mult;
	}
	*c->cand_count_ptr = need;
}

static void
expand_stage_meet_cover(GgcFixedState *state, uint32 stage_index)
{
	GgcFixedFrontier input = state->frontier;
	GgcFixedFrontier output = {0};
	MemoryContext output_context = state->arenas[1 - state->frontier_arena];
	const GgcOwnedFixedStage *stage = &state->stages[stage_index];
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[stage_index];
	GgcMeetCoverScan *mc;
	GgcMeetKeyMult *parents;
	uint32		pcount;
	GgcMeetKeyMult *cands = NULL;
	uint32		cand_cap = 0;
	uint32		cand_count = 0;
	instr_time	started;
	MemoryContext old;

	MemoryContextReset(output_context);
	output.context = output_context;
	if (input.count == 0)
	{
		state->frontier = output;
		state->frontier_arena = 1 - state->frontier_arena;
		return;
	}
	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);

	mc = meet_cover_prepare_scan(state, stage_index);
	old = MemoryContextSwitchTo(mc->context);
	if (input.count > mc->parent_cap)
	{
		mc->parent_cap = Max(input.count, 64U);
		mc->parents = mc->parents ?
			(GgcMeetKeyMult *) repalloc(mc->parents, sizeof(*mc->parents) * mc->parent_cap) :
			(GgcMeetKeyMult *) palloc(sizeof(*mc->parents) * mc->parent_cap);
	}
	parents = mc->parents;
	for (uint32 i = 0; i < input.count; i++)
	{
		parents[i].key = input.items[i]->endpoint;
		parents[i].mult = input.items[i]->mult ? input.items[i]->mult : 1;
	}
	pcount = meet_sort_and_merge(parents, input.count);

	cand_cap = Max(pcount * 4U, 256U);
	cands = (GgcMeetKeyMult *) palloc(sizeof(*cands) * cand_cap);
	MemoryContextSwitchTo(old);

	instr->executions++;
	instr->input_bindings += input.count;
	instr->batch.parent_bindings += input.count;
	instr->batch.endpoint_requests += pcount;

	bool		fast_done = false;
	if (stage->adj_meet_cover)
	{
		GgcMeetBatchEmitCtx ectx = { mc->context, parents, &cands, &cand_count, &cand_cap };
		int64 keys[GGC_ENDPOINT_CHUNK_MAX];
		uint32 cap = meet_adj_capacity(state);
		for (uint32 start = 0; start < pcount; )
		{
			uint32 batch = meet_adj_start(state, stage_index, mc, parents + start, pcount - start);
			uint32 got;
			do
			{
				got = meet_adj_read(state, stage_index, mc, keys, cap);
				if (unlikely((uint64) cand_count + got > state->binding_memory_limit / sizeof(*cands)))
					ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
									errmsg("graph adjacency meet frontier exceeds memory budget")));
				for (uint32 j = 0; j < got; ++j)
					ubt_meet_stage_emit(start, keys[j], 0, NULL, &ectx);
			} while (got == cap);
			start += batch;
		}
		meet_adj_finish(mc);
		fast_done = true;
	}
	/* Fast zero-copy UBTree batch expansion for entire meet stage in one pass. */
	else if (stage->array_index_eligible && stage->cover_offset[0] >= 0 && stage->cover_int8[0] &&
		RelationIsUstoreFormat(mc->edge_rel) && RelationIsUBTree(mc->index_rel))
	{
		old = MemoryContextSwitchTo(mc->batch_ctx);
		int64	   *pkeys = (int64 *) palloc(sizeof(int64) * pcount);
		for (uint32 i = 0; i < pcount; i++)
			pkeys[i] = parents[i].key;
		MemoryContextSwitchTo(old);

		GgcMeetBatchEmitCtx ectx = { mc->context, parents, &cands, &cand_count, &cand_cap };
		uint64		io_cnt = 0;
		if (UBTreeGraphBatchExpand(mc->scan, pkeys, pcount,
				stage->cover_offset[0], stage->cover_int8[0], -1, false,
				true, stage->cover_index[1], ubt_meet_stage_emit, &ectx,
				&io_cnt, NULL, ubt_meet_stage_emit_slice))
		{
			instr->batch.endpoint_batches++;
			instr->edge_array_batches++;
			instr->edge_index_only += io_cnt;
			instr->batch.candidates_received += io_cnt;
			state->batched_edges += io_cnt;
			fast_done = true;
		}
		MemoryContextReset(mc->batch_ctx);
	}

	for (uint32 bstart = 0; !fast_done && bstart < pcount; )
	{
		uint32		bcount = stage->array_index_eligible ?
			Min(GGC_MEET_COVER_BATCH_MAX, pcount - bstart) : 1U;
		bool		multi_key = false;
		uint32		cur_pos = 0;
		ItemPointer tid;

		meet_cover_prime_batch(state, mc, stage, parents + bstart, bcount, &multi_key);
		instr->batch.endpoint_batches++;
		if (multi_key)
			instr->edge_array_batches++;

		while ((tid = index_getnext_tid(mc->scan, ForwardScanDirection)) != NULL)
		{
			ItemPointerData root = *tid;
			int64		opp_val;
			uint64		pmult;

			CHECK_FOR_INTERRUPTS();
			if (unlikely(!ItemPointerIsValid(&root) || mc->scan->xs_recheck))
				elog(ERROR, "covering meet reader requires exact heap TID");
			if (graph_index_tuple_visible_index_only(mc->scan,
					ItemPointerGetBlockNumber(&root), &mc->vm_buf))
			{
				bool		isnull = false;
				IndexTuple	itup = mc->scan->xs_itup;

				if (multi_key)
					pmult = parents[bstart + meet_cover_match_parent(mc, itup,
								parents + bstart, bcount, &cur_pos)].mult;
				else
					pmult = parents[bstart].mult;
				opp_val = graph_itup_get_int64_fast(itup, mc->scan->xs_itupdesc,
					stage->cover_index[0], stage->cover_offset[0], stage->cover_int8[0],
					stage->opposite_type, &isnull);
				if (unlikely(isnull))
					ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
									errmsg("visible graph edge has a null opposite endpoint")));
				if (unlikely(IndexTupleHasNulls(itup)))
				{
					(void) index_getattr(itup, stage->cover_index[1],
										 mc->scan->xs_itupdesc, &isnull);
					if (isnull)
						ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
										errmsg("visible graph edge has a null identity")));
				}
				if (unlikely(IsolationIsSerializable()))
					PredicateLockPage(mc->edge_rel, ItemPointerGetBlockNumber(&root),
									  state->startup_snapshot);
				instr->edge_index_only++;
				instr->batch.candidates_received++;
				if (cand_count == cand_cap)
				{
					cand_cap *= 2;
					old = MemoryContextSwitchTo(mc->context);
					cands = (GgcMeetKeyMult *) repalloc(cands, sizeof(*cands) * cand_cap);
					MemoryContextSwitchTo(old);
				}
				cands[cand_count].key = opp_val;
				cands[cand_count].mult = pmult;
				cand_count++;

				{
					IndexTuple	extra[GGC_MEET_COVER_PAGE_DRAIN];
					int			more = graph_bt_next_block(mc->scan,
									ItemPointerGetBlockNumber(&root), extra,
									GGC_MEET_COVER_PAGE_DRAIN);

					if (more > 0)
					{
						if (cand_count + (uint32) more > cand_cap)
						{
							while (cand_count + (uint32) more > cand_cap)
								cand_cap *= 2;
							old = MemoryContextSwitchTo(mc->context);
							cands = (GgcMeetKeyMult *) repalloc(cands, sizeof(*cands) * cand_cap);
							MemoryContextSwitchTo(old);
						}
						for (int k = 0; k < more; k++)
						{
							IndexTuple	it = extra[k];
							uint64		emult = multi_key ?
								parents[bstart + meet_cover_match_parent(mc, it,
									parents + bstart, bcount, &cur_pos)].mult :
								parents[bstart].mult;
							int64		eopp = graph_itup_get_int64_fast(it,
											mc->scan->xs_itupdesc,
											stage->cover_index[0], stage->cover_offset[0],
											stage->cover_int8[0], stage->opposite_type, &isnull);

							if (unlikely(isnull))
								ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
												errmsg("visible graph edge has a null opposite endpoint")));
							if (unlikely(IndexTupleHasNulls(it)))
							{
								(void) index_getattr(it, stage->cover_index[1],
													 mc->scan->xs_itupdesc, &isnull);
								if (isnull)
									ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
													errmsg("visible graph edge has a null identity")));
							}
							cands[cand_count].key = eopp;
							cands[cand_count].mult = emult;
							cand_count++;
						}
						instr->edge_index_only += more;
						instr->batch.candidates_received += more;
						state->batched_edges += more;
					}
				}
			}
			else
			{
				instr->batch.tableam_fetches++;
				instr->edge_heap_fetches++;
				instr->batch.candidates_received++;
				if (meet_cover_read_heap_fallback(mc, stage, multi_key,
						parents + bstart, bcount, &cur_pos, &opp_val, &pmult))
				{
					if (cand_count == cand_cap)
					{
						cand_cap *= 2;
						old = MemoryContextSwitchTo(mc->context);
						cands = (GgcMeetKeyMult *) repalloc(cands, sizeof(*cands) * cand_cap);
						MemoryContextSwitchTo(old);
					}
					cands[cand_count].key = opp_val;
					cands[cand_count].mult = pmult;
					cand_count++;
				}
				else
					instr->batch.visibility_rejects++;
			}
		}
		bstart += bcount;
	}

	/* Never retain an index/VM buffer pin across stages. */
	if (BufferIsValid(mc->vm_buf))
	{
		ReleaseBuffer(mc->vm_buf);
		mc->vm_buf = InvalidBuffer;
	}
	if (mc->scan)
		index_rescan(mc->scan, NULL, 1, NULL, 0);
	MemoryContextReset(mc->batch_ctx);

	if (cand_count > 0)
	{
		uint32		nc = meet_sort_and_merge(cands, cand_count);
		bool	   *vis = (bool *) MemoryContextAlloc(mc->batch_ctx, sizeof(bool) * nc);

		meet_cover_check_vertices_batch(state, stage_index, cands, nc, vis);
		old = MemoryContextSwitchTo(state->binding_arena);
		for (uint32 i = 0; i < nc; i++)
		{
			GgcFixedBinding *child;

			if (!vis[i])
				continue;
			child = (GgcFixedBinding *) palloc0(sizeof(*child));
			child->ordinal = allocate_binding_ordinal(state);
			child->depth = stage_index + 1;
			child->mult = cands[i].mult;
			child->endpoint = cands[i].key;
			child->payload_isnull = true;
			frontier_append(&output, child);
			state->instrumentation.expanded_edges += cands[i].mult;
			state->instrumentation.created_bindings += cands[i].mult;
			instr->output_bindings += cands[i].mult;
		}
		MemoryContextSwitchTo(old);
		check_binding_memory(state);
	}
	pfree(cands);
	MemoryContextReset(mc->batch_ctx);

	if (state->timing)
	{
		instr_time	finished;

		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		instr->batch.heap_restore_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	state->frontier = output;
	state->frontier_arena = 1 - state->frontier_arena;
	state->instrumentation.peak_frontier_bindings = Max(
		state->instrumentation.peak_frontier_bindings, output.count);
}

static void
expand_stage(GgcFixedState *state, uint32 stage_index)
{
	if (stage_meet_cover_eligible(state, stage_index))
	{
		expand_stage_meet_cover(state, stage_index);
		return;
	}
	GgcFixedFrontier input = state->frontier;
	GgcFixedFrontier output = {0};
	MemoryContext output_context = state->arenas[1 - state->frontier_arena];
	GgcFixedStageInstrumentation *instrumentation =
		&state->stage_instrumentation[stage_index];
	bool reverse = false;
	bool undirected = state->reverse_stages &&
		OidIsValid(state->reverse_stages[stage_index].index_relid);

	MemoryContextReset(output_context);
	output.context = output_context;
	for (uint32 start = 0; start < input.count;)
	{
		uint32		count = Min(state->options.max_parent_batch,
			input.count - start);
		const GgcBatchBindingView *row;

		start_parent_batch(state, stage_index, start, count, reverse);
		/* One exception frame per parent batch, not per restored binding.
		 * GgcBatchNextBindings destroys its state if its own call raises; distinguish
		 * that case from errors in the consumer, which the outer fixed-state
		 * cleanup must still close. */
		{
			volatile bool in_batch_next = false;

			PG_TRY();
			{
				for (;;)
				{
					uint32		parent_index;
					GgcFixedBinding *child;
					instr_time	extend_started;

					in_batch_next = true;
					if ((row = next_fixed_view(state)) == NULL)
					{
						in_batch_next = false;
						break;
					}
					in_batch_next = false;

					if (row->parent_id == 0 || row->parent_id > count)
						ereport(ERROR,
								(errcode(ERRCODE_DATA_CORRUPTED),
								 errmsg("fixed graph batch returned an unknown parent")));
					parent_index = row->parent_id - 1;
					/* Both directions match a self-loop in native OR semantics,
					 * but it is one edge binding, not two. Parallel ids survive. */
					if (reverse && DatumGetInt64(row->tuple_view->candidate.opposite_key) ==
						stage_input_binding(state, stage_index,
							input.items[start + parent_index])->endpoint)
						continue;
					if (!stage_matches_bound_key(state, stage_index,
							input.items[start + parent_index],
							DatumGetInt64(row->tuple_view->candidate.opposite_key)))
						continue;
					if (state->stages[stage_index].filter.edge &&
						!state->stages[stage_index].filter.edge(
							state->stages[stage_index].filter.edge_arg, row->tuple_view))
						continue;
					if (!vertex_visible(state, stage_index,
										   row->tuple_view->candidate.opposite_key))
						continue;
					if (state->binding_filters && !binding_filter_accepts(state, stage_index,
							input.items[start + parent_index], row->tuple_view))
						continue;
					if (state->timing)
						INSTR_TIME_SET_CURRENT_FAST(extend_started);
					child = extend_binding(state,
						input.items[start + parent_index], stage_index, row->tuple_view);
					if (state->timing)
					{
						instr_time	finished;

						INSTR_TIME_SET_CURRENT_FAST(finished);
						INSTR_TIME_SUBTRACT(finished, extend_started);
						instrumentation->binding_extend_us +=
							INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
					}
					frontier_append(&output, child);
					check_binding_memory(state);
					instrumentation->output_bindings++;
					CHECK_FOR_INTERRUPTS();
				}
			}
			PG_CATCH();
			{
				if (in_batch_next)
					state->active_batch = NULL;
				PG_RE_THROW();
			}
			PG_END_TRY();
		}
		if (undirected && !reverse)
			reverse = true;
		else
		{
			reverse = false;
			start += count;
		}
	}
	/* All views are consumed and binding payloads are owned copies. Leave the
	 * drained batch alive for the next compatible stage/anchor batch. */
	state->frontier = output;
	state->frontier_arena = 1 - state->frontier_arena;
	state->instrumentation.peak_frontier_bindings = Max(
		state->instrumentation.peak_frontier_bindings, output.count);
}

static bool
load_anchor_batch(GgcFixedState *state)
{
	GgcFixedFrontier anchors = {0};
	MemoryContext context = state->arenas[0];

	/* A child scan need not keep returning EOF without an explicit rescan. */
	if (state->anchor_exhausted)
		return false;
	MemoryContextReset(state->arenas[0]);
	MemoryContextReset(state->arenas[1]);
	MemoryContextReset(state->binding_arena);
	state->output_parent = NULL;
	anchors.context = context;
	for (uint32 i = 0; i < state->options.anchor_batch_size; i++)
	{
		TupleTableSlot *slot = ExecProcNode(state->anchor_plan);
		bool		isnull;
		Datum		value;

		if (TupIsNull(slot))
		{
			state->anchor_exhausted = true;
			break;
		}
		value = slot_getattr(slot, state->options.anchor_attnum, &isnull);
		if (isnull)
			ereport(ERROR,
					(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
					 errmsg("fixed graph anchor endpoint is null")));
		frontier_append(&anchors, make_anchor_binding(state,
			GgcIntegerKeyValue(value, TupleDescAttr(slot->tts_tupleDescriptor,
				state->options.anchor_attnum - 1)->atttypid)));
		check_binding_memory(state);
	}
	if (anchors.count == 0)
		return false;
	state->instrumentation.anchor_batches++;
	state->instrumentation.anchor_bindings += anchors.count;
	state->instrumentation.peak_frontier_bindings = Max(
		state->instrumentation.peak_frontier_bindings, anchors.count);
	state->frontier = anchors;
	state->frontier_arena = 0;
	state->output_pos = 0;
	/* The final stage streams into the caller.  There is no next traversal
	 * frontier to justify allocating a binding for every final result. */
	for (uint32 stage = 0; stage + 1 < state->stage_count; stage++)
	{
		expand_stage(state, stage);
		if (state->frontier.count == 0)
			break;
	}
	return true;
}

/* DAG nodes/arcs/payloads use the compact arena; alignment and superseded
 * bucket storage count against its limit.  Endpoint sets instead allocate
 * scratch here and nodes in reclaimable layer contexts.  Their shared limit
 * counts actual context allocation, including hash-table overhead. */
static void *
factor_alloc(GgcFixedState *state, Size bytes, bool zero)
{
	void *result;

	bytes = MAXALIGN(bytes);
	if (state->endpoint_context)
	{
		result = zero ? MemoryContextAllocZero(state->endpoint_context, bytes) :
			MemoryContextAlloc(state->endpoint_context, bytes);
		check_endpoint_memory(state);
		return result;
	}
	if (bytes > state->factor_capacity - state->factor_used)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("fixed graph factorized arena limit exceeded")));
	result = state->factor_arena + state->factor_used;
	state->factor_used += bytes;
	state->factor_peak = Max(state->factor_peak, state->factor_used);
	if (zero)
		memset(result, 0, bytes);
	return result;
}

static uint32
factor_bucket(int64 endpoint)
{
	uint64 hash = (uint64) endpoint;

	hash ^= hash >> 33;
	hash *= UINT64CONST(0xff51afd7ed558ccd);
	hash ^= hash >> 33;
	return (uint32) hash;
}

/* Both representations index the stable nodes through their embedded links.
 * Endpoint sets own the index in the reclaimable layer context; DAGs retain
 * it in their arena, like the nodes and incoming arcs.  Charge a growth peak
 * before freeing the old endpoint index, including both arrays and allocator
 * overhead.  No node or endpoint handle moves when the bucket array grows. */
static void
factor_grow_buckets(GgcFixedState *state, GgcFactorLayer *layer, uint32 nbuckets)
{
	GgcFactorNode **old = layer->buckets;
	GgcFactorNode **buckets;
	Size bytes = mul_size(nbuckets, sizeof(*buckets));

	Assert(nbuckets > layer->nbuckets && (nbuckets & (nbuckets - 1)) == 0);
	if (state->endpoint_set)
	{
		if (!layer->context)
			layer->context = AllocSetContextCreate(state->endpoint_context,
				"graph endpoint frontier", ALLOCSET_SMALL_SIZES);
		buckets = (GgcFactorNode **) MemoryContextAllocExtended(layer->context, bytes,
			MCXT_ALLOC_HUGE | MCXT_ALLOC_ZERO);
		check_endpoint_memory(state);
	}
	else
		buckets = (GgcFactorNode **) factor_alloc(state, bytes, true);
	for (GgcFactorNode *node = layer->head; node; node = node->next)
	{
		uint32 bucket = factor_bucket(node->endpoint) & (nbuckets - 1);

		node->hash_next = buckets[bucket];
		buckets[bucket] = node;
		CHECK_FOR_INTERRUPTS();
	}
	layer->buckets = buckets;
	layer->nbuckets = nbuckets;
	if (state->endpoint_set && old)
		pfree(old);
}

/* Ordered endpoint insertion needs no index.  An interior lookup or an
 * unordered insertion makes the one-way transition to the shared node index.
 * Size it from nodes already present; do not reserve a maximum-size frontier. */
static void
endpoint_build_hash(GgcFixedState *state, GgcFactorLayer *layer)
{
	uint32 nbuckets = GGC_FACTOR_BUCKETS;

	Assert(state->endpoint_set && layer->nodes && !layer->nbuckets);
	while (nbuckets < layer->nodes)
	{
		if (nbuckets > PG_UINT32_MAX / 2)
			ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
							errmsg("graph factor hash size overflow")));
		nbuckets *= 2;
	}
	factor_grow_buckets(state, layer, nbuckets);
}

static GgcFactorNode *
factor_find_node(GgcFixedState *state, GgcFactorLayer *layer, int64 endpoint)
{
	uint32 bucket;
	GgcFactorNode *node;

	if (state->endpoint_set && layer->bitmap_order && !layer->nbuckets && layer->nodes)
		endpoint_build_hash(state, layer);
	if (state->endpoint_set && !layer->nbuckets)
	{
		if (!layer->nodes || endpoint < layer->head->endpoint ||
			endpoint > layer->last->endpoint)
			return NULL;
		if (endpoint == layer->last->endpoint)
			return layer->last;
		if (endpoint == layer->head->endpoint)
			return layer->head;
		endpoint_build_hash(state, layer);
	}
	if (!layer->nbuckets)
		return NULL;
	bucket = factor_bucket(endpoint) & (layer->nbuckets - 1);
	for (node = layer->buckets[bucket]; node; node = node->hash_next)
	{
		if (node->endpoint == endpoint)
			return node;
		CHECK_FOR_INTERRUPTS();
	}
	return NULL;
}

static GgcFactorNode *
factor_node(GgcFixedState *state, GgcFactorLayer *layer, int64 endpoint)
{
	uint32 bucket;
	GgcFactorNode *node;
	Size entrysize = MAXALIGN(factor_node_size(state->endpoint_set) +
		(state->compact_adj ? sizeof(uint64) :
		 state->factor_handles ? sizeof(GgcEndpointHandleV2) : 0));

	if (state->endpoint_set)
	{
		if (!layer->nodes)
		{
			node = &layer->singleton;
			node->endpoint = endpoint;
			goto link_node;
		}
		if (!layer->bitmap_order && !layer->nbuckets && endpoint >= layer->last->endpoint)
		{
			if (endpoint == layer->last->endpoint)
				return layer->last;
			/* Every existing key is smaller: append without hashing. */
		}
		else
		{
			if (!layer->nbuckets)
				endpoint_build_hash(state, layer);
			node = factor_find_node(state, layer, endpoint);
			if (node)
				return node;
		}
	}
	else
	{
		node = factor_find_node(state, layer, endpoint);
		if (node)
			return node;
	}
	/* Keep indexed layers at at most one node per bucket on average.
	 * An ordered endpoint frontier remains unindexed until it needs lookup. */
	if ((!state->endpoint_set || layer->nbuckets) &&
		(!layer->nbuckets || layer->nodes >= layer->nbuckets))
	{
		uint32 nbuckets = layer->nbuckets ? layer->nbuckets * 2 : GGC_FACTOR_BUCKETS;

		if (nbuckets < layer->nbuckets)
			ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
							errmsg("graph factor hash size overflow")));
		factor_grow_buckets(state, layer, nbuckets);
	}
	if (state->endpoint_set)
	{
		/* Nodes die together with their layer and never move.  Allocate small
		 * zeroed chunks instead of a separate allocator chunk per node.  The
		 * entire reserved block (including unused nodes) is charged now; no
		 * allocation or unaccounted memory growth occurs between checks. */
		if (!layer->nodes_available)
		{
			if (!layer->context)
				layer->context = AllocSetContextCreate(state->endpoint_context,
					"graph endpoint frontier", ALLOCSET_SMALL_SIZES);
			layer->node_next = (char *) MemoryContextAllocZero(layer->context,
				mul_size(entrysize, GGC_ENDPOINT_NODES_PER_CHUNK));
			check_endpoint_memory(state);
			layer->nodes_available = GGC_ENDPOINT_NODES_PER_CHUNK;
		}
		node = (GgcFactorNode *) layer->node_next;
		layer->node_next += entrysize;
		layer->nodes_available--;
	}
	else
	{
		/* Only handle-producing plans pay for stable-reference storage.  Keep
		 * it in the same bounded arena after the aligned node. */
		node = (GgcFactorNode *) factor_alloc(state, entrysize, true);
	}
	node->endpoint = endpoint;
	if (layer->nbuckets)
	{
		bucket = factor_bucket(endpoint) & (layer->nbuckets - 1);
		node->hash_next = layer->buckets[bucket];
		layer->buckets[bucket] = node;
	}
link_node:
	layer->nodes++;
	if (layer->last)
		layer->last->next = node;
	else
		layer->head = node;
	layer->last = node;
	return node;
}

/* Decode an actually consumed text value once, using only spare DAG arena.
 * This runs during final-stage enumeration, never while building prefixes.
 * A qualified direct final reader cannot later allocate parent arrays in the
 * arena: its scope/capabilities/options stay fixed until the next anchor reset.
 * Thus an optional decoded copy cannot crowd out mandatory DAG allocations.
 * If there is no room, retain the original Datum and ordinary output decoding.
 * No cross-query cache, visibility result or unbounded side allocation lives
 * here. The ordinary output detoast workspace is freed immediately after copy. */
static inline Datum
factor_flatten_payload(GgcFixedState *state, Datum payload, bool isnull)
{
	struct varlena *value;
	struct varlena *flat;
	Size bytes;
	void *copy;
	MemoryContext old;

	if (isnull || !state->array_output || !state->direct)
		return payload;
	value = (struct varlena *) DatumGetPointer(payload);
	if (!VARATT_IS_EXTERNAL(value) && !VARATT_IS_COMPRESSED(value))
		return payload;
	bytes = toast_raw_datum_size(payload);
	if (!AllocSizeIsValid(bytes) ||
		MAXALIGN(bytes) > state->factor_capacity - state->factor_used)
		return payload;
	old = MemoryContextSwitchTo(state->context);
	flat = PG_DETOAST_DATUM(payload);
	if (VARSIZE(flat) != bytes)
		elog(ERROR, "graph payload detoast size changed");
	copy = factor_alloc(state, bytes, false);
	memcpy(copy, flat, bytes);
	if (flat != value)
		pfree(flat);
	MemoryContextSwitchTo(old);
	return PointerGetDatum(copy);
}

/* Homogeneous graph_adj stages share the entire handle scope. Persist
 * only the 8-byte slot in each frontier node and reconstruct a transient
 * request handle at the two callers, both of which immediately copy it. */
static inline uint64 *
factor_adj_slot(GgcFactorNode *node)
{
	return (uint64 *) ((char *) node + factor_node_size(true));
}

static GgcEndpointHandleV2 *
factor_node_handle(GgcFixedState *state, GgcFactorNode *node)
{
	if (state->compact_adj)
	{
		state->adj_handle.slot_id = *factor_adj_slot(node);
		return state->adj_handle.slot_id ? &state->adj_handle : NULL;
	}
	return state->factor_handles ?
		(GgcEndpointHandleV2 *) ((char *) node + factor_node_size(state->endpoint_set)) : NULL;
}

/* Sharing a logical endpoint must not silently hide contradictory persisted
 * references. Hints remain non-authoritative; a persisted reference wins over
 * a hint, and incompatible hints are discarded. All values are copied before
 * the bounded restore view expires. Next-stage scope checking is separate. */
static void
factor_merge_handle(GgcFixedState *state, GgcFactorNode *node,
					const GgcEndpointHandleV2 *incoming)
{
	GgcEndpointHandleV2 *saved;
	bool same_scope;
	bool same_slot;

	if (!incoming || incoming->origin == GGC_HANDLE_NONE)
		return;
	if (state->compact_adj)
	{
		uint64 *slot = factor_adj_slot(node);
		if (incoming->origin != GGC_HANDLE_PERSISTED_ADJACENCY ||
			incoming->index_relid != state->adj_handle.index_relid ||
			incoming->endpoint_domain != state->adj_handle.endpoint_domain ||
			incoming->build_generation != state->adj_handle.build_generation ||
			incoming->slot_generation != state->adj_handle.slot_generation ||
			(*slot && *slot != incoming->slot_id))
			ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
							errmsg("graph adjacency slot reference is inconsistent")));
		*slot = incoming->slot_id;
		return;
	}
	saved = factor_node_handle(state, node);
	if (!saved)
		elog(ERROR, "factor provider returned an undeclared endpoint handle");
	if (saved->origin == GGC_HANDLE_NONE)
	{
		*saved = *incoming;
		return;
	}
	same_scope = GgcEndpointHandleScopeMatches(incoming, &saved->provider,
		saved->index_relid, saved->build_generation, saved->endpoint_domain);
	same_slot = same_scope && saved->slot_id == incoming->slot_id &&
		saved->slot_generation == incoming->slot_generation;
	if (same_slot)
	{
		if (incoming->origin == GGC_HANDLE_PERSISTED_ADJACENCY)
			*saved = *incoming;
		return;
	}
	if (saved->origin == GGC_HANDLE_PERSISTED_ADJACENCY &&
		incoming->origin == GGC_HANDLE_PERSISTED_ADJACENCY)
		ereport(ERROR, (errcode(ERRCODE_INDEX_CORRUPTED),
						errmsg("factorized endpoint has conflicting persistent references")));
	if (incoming->origin == GGC_HANDLE_PERSISTED_ADJACENCY)
		*saved = *incoming;
	else if (saved->origin != GGC_HANDLE_PERSISTED_ADJACENCY)
		MemSet(saved, 0, sizeof(*saved));
}

/* Charge all logical paths, including dead prefixes. On exhaustion report
 * the same boundary counters as incremental expansion, before returning any
 * row of an intermediate stage. Final rows are charged one at a time. */
static void
factor_charge(GgcFixedState *state, uint64 count)
{
	uint64 allowed = Min(state->options.max_expanded_edges - state->budget_expanded_edges,
		state->options.max_path_bindings - state->budget_created_bindings);
	uint64 charged = Min(count, allowed);

	state->budget_expanded_edges += charged;
	state->budget_created_bindings += charged;
	state->instrumentation.expanded_edges += charged;
	state->instrumentation.created_bindings += charged;
	if (count > allowed)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("fixed graph execution resource limit exceeded"),
				 errdetail("expanded edges: %llu, created bindings: %llu",
						   (unsigned long long) state->budget_expanded_edges,
						   (unsigned long long) state->budget_created_bindings)));
}

static const GgcBatchBindingView *
factor_next_view(GgcFixedState *state)
{
	const GgcBatchBindingView *row = NULL;

	PG_TRY();
	{
		row = next_fixed_view(state);
	}
	PG_CATCH();
	{
		/* The batch Next implementation has already destroyed its state. */
		state->active_batch = NULL;
		PG_RE_THROW();
	}
	PG_END_TRY();
	return row;
}

/* Batch distinct layer nodes, not their logical prefix multiplicities. The
 * provider/batch layer still owns endpoint splitting, page grouping and MVCC.
 * Parent IDs map a returned physical edge back to its weighted DAG node.
 * Both mapping arrays (including superseded growth) count against the arena. */
static GgcFactorNode *
factor_start_batch(GgcFixedState *state, uint32 stage, GgcFactorNode *first,
				   GgcFactorNode *stop)
{
	GgcFactorNode *node = first;
	GgcOpenRequestV2 request;
	uint32 count = 0;
	uint64 inputs = 0;
	uint32 limit = state->options.max_parent_batch;

	if (state->endpoint_set && state->edge_probe_batch &&
		(state->stages[stage].array_index_eligible ||
		 state->stages[stage].provider == GetGgcGraphAdjProvider()))
		limit = Min(limit, Min(state->endpoint_batch_limit,
			state->options.batch_budget.max_endpoints));
	while (node != stop && count < limit)
	{
		count++;
		node = node->next;
		CHECK_FOR_INTERRUPTS();
	}
	Assert(count > 0);
	initialize_request(state, stage, &request);
	if (start_direct_reader(state, stage, first, count, &request))
		return node;
	if (count > state->factor_parent_capacity)
	{
		state->factor_parents = (GgcBatchParent *) factor_alloc(state,
			mul_size(count, sizeof(*state->factor_parents)), false);
		state->factor_parent_nodes = (GgcFactorNode **) factor_alloc(state,
			mul_size(count, sizeof(*state->factor_parent_nodes)), false);
		state->factor_parent_capacity = count;
	}
	memset(state->factor_parents, 0, sizeof(*state->factor_parents) * count);
	node = first;
	for (uint32 i = 0; i < count; i++, node = node->next)
	{
		GgcEndpointHandleV2 *handle = factor_node_handle(state, node);
		const GgcOwnedFixedStage *owned = &state->stages[stage];

		state->factor_parents[i].parent_id = i + 1;
		state->factor_parents[i].parent_ordinal = state->endpoint_set ? 0 :
			weighted_node(node)->base_ordinal;
		state->factor_parents[i].key = Int64GetDatum(node->endpoint);
		if (handle && GgcEndpointHandleScopeMatches(handle, &owned->provider->identity,
				owned->index_relid, owned->build_generation, owned->plan.endpoint_domain))
		{
			state->factor_parents[i].handle = *handle;
			state->stage_instrumentation[stage].handle_inputs++;
		}
		else if (handle && handle->origin != GGC_HANDLE_NONE)
			state->stage_instrumentation[stage].handle_scope_fallbacks++;
		state->factor_parent_nodes[i] = node;
		inputs += state->endpoint_set ? 1 : weighted_node(node)->paths;
	}
	state->factor_parent_count = count;
	state->batch_view_count = state->batch_view_pos = 0;
	if (!state->batch_views)
		state->batch_views = (GgcBatchBindingView *) MemoryContextAlloc(state->context,
			sizeof(*state->batch_views) * GGC_FIXED_VIEW_BATCH_SIZE);
	if (state->active_batch && !GgcBatchCanRescan(state->active_batch,
			state->stages[stage].provider, &request))
		finish_active_batch(state);
	if (state->active_batch)
	{
		if (state->active_stage != stage)
		{
			GgcBatchInstrumentation batch;

			GgcBatchGetInstrumentation(state->active_batch, &batch);
			accumulate_batch(&state->stage_instrumentation[state->active_stage].batch, &batch);
			GgcBatchResetInstrumentation(state->active_batch);
		}
		safe_batch_rescan(state, &request, state->factor_parents, count);
	}
	else
		state->active_batch = GgcBatchBegin(state->stages[stage].provider,
			&request, state->factor_parents, count, &state->options.batch_options);
	if (GgcBatchEnableIndexLease(state->active_batch))
		state->stages[stage].index_lease_batches++;
	state->active_stage = stage;
	state->stage_instrumentation[stage].executions++;
	state->stage_instrumentation[stage].input_bindings += inputs;
	return node;
}

static GgcFactorNode *
factor_row_node(GgcFixedState *state, const GgcBatchBindingView *row)
{
	if (row->parent_id == 0 || row->parent_id > state->factor_parent_count)
		elog(ERROR, "factorized graph batch returned an unknown parent");
	return state->factor_parent_nodes[row->parent_id - 1];
}

static bool
factor_read_row(GgcFixedState *state, GgcFactorRow *result)
{
	const GgcBatchBindingView *row;

	if (state->direct)
		return next_direct_row(state, result);
	row = factor_next_view(state);
	if (!row)
		return false;
	*result = (GgcFactorRow) {
		.parent = factor_row_node(state, row),
		.opposite = DatumGetInt64(row->tuple_view->candidate.opposite_key),
		.opposite_handle = &row->tuple_view->candidate.opposite_handle,
		.owned = row->tuple_view};
	return true;
}

static inline Datum
factor_row_attr(const GgcFactorRow *row, AttrNumber attnum, bool *isnull)
{
	if (row->slot)
		return slot_getattr(row->slot, attnum, isnull);
	return GgcBatchTupleViewGetAttr(row->owned, attnum, isnull);
}

static bool
factor_load_anchors(GgcFixedState *state)
{
	GgcFactorLayer *root;

	if (state->anchor_exhausted)
		return false;
	state->factor_used = 0;
	state->factor_parent_capacity = state->factor_parent_count = 0;
	state->factor_parents = NULL;
	state->factor_parent_nodes = NULL;
	state->factor_layers = (GgcFactorLayer *) factor_alloc(state,
		mul_size(sizeof(GgcFactorLayer), state->stage_count), true);
	state->factor_frames = (GgcFactorFrame *) factor_alloc(state,
		mul_size(sizeof(GgcFactorFrame), state->stage_count), true);
	root = &state->factor_layers[0];
	for (uint32 i = 0; i < state->options.anchor_batch_size; i++)
	{
		TupleTableSlot *slot = ExecProcNode(state->anchor_plan);
		Datum value;
		bool isnull;
		GgcFactorNode *node;

		if (TupIsNull(slot))
		{
			state->anchor_exhausted = true;
			break;
		}
		value = slot_getattr(slot, state->options.anchor_attnum, &isnull);
		if (isnull)
			ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
							errmsg("fixed graph anchor endpoint is null")));
		node = factor_node(state, root, GgcIntegerKeyValue(value,
			TupleDescAttr(slot->tts_tupleDescriptor, state->options.anchor_attnum - 1)->atttypid));
		weighted_node(node)->paths++;
		root->paths++;
	}
	if (!root->paths)
		return false;
	state->instrumentation.anchor_batches++;
	state->instrumentation.anchor_bindings += root->paths;
	for (uint32 depth = 0; depth < state->stage_count; depth++)
	{
		GgcFactorLayer *layer = &state->factor_layers[depth];
		const GgcOwnedFixedStage *stage = &state->stages[depth];

		state->instrumentation.peak_frontier_bindings = Max(
			state->instrumentation.peak_frontier_bindings,
			(uint32) Min(layer->paths, PG_UINT32_MAX));
		for (GgcFactorNode *node = layer->head; node; node = node->next)
		{
			GgcWeightedNode *weighted = weighted_node(node);

			if (weighted->paths > PG_UINT64_MAX - state->next_ordinal)
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
								errmsg("fixed graph binding ordinal overflow")));
			weighted->base_ordinal = state->next_ordinal;
			state->next_ordinal += weighted->paths;
		}
		if (depth + 1 == state->stage_count)
			break;
		for (GgcFactorNode *cursor = layer->head; cursor;)
		{
			GgcFactorRow row;

			cursor = factor_start_batch(state, depth, cursor, NULL);
			while (factor_read_row(state, &row))
			{
				GgcFactorLayer *output = &state->factor_layers[depth + 1];
				GgcFactorNode *node = row.parent;
				GgcWeightedNode *dst;
				uint64 paths = weighted_node(node)->paths;
				GgcFactorArc *arc;
				Datum edge;
				Datum payload = (Datum) 0;
				bool isnull;

				CHECK_FOR_INTERRUPTS();
				factor_charge(state, paths);
				edge = factor_row_attr(&row,
					stage->plan.edge_identity_attnum, &isnull);
				if (isnull)
					ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
									errmsg("visible graph edge has a null identity")));
				isnull = true;
				if (stage->plan.payload_attnum != InvalidAttrNumber)
					payload = factor_row_attr(&row,
						stage->plan.payload_attnum, &isnull);
				dst = weighted_node(factor_node(state, output, row.opposite));
				factor_merge_handle(state, &dst->node, row.opposite_handle);
				arc = (GgcFactorArc *) factor_alloc(state, sizeof(*arc), true);
				arc->prior = node;
				arc->offset = dst->paths;
				arc->edge = GgcIntegerKeyValue(edge, stage->identity_type);
				arc->isnull = isnull;
				arc->payload = payload;
				if (!isnull && !stage->payload_typbyval)
				{
					Size bytes = datumGetSize(payload, false, stage->payload_typlen);
					void *copy = factor_alloc(state, bytes, false);

					/* The eligible payload is a flat heap text value, including
					 * an ordinary on-disk TOAST pointer, never an expanded Datum. */
					memcpy(copy, DatumGetPointer(payload), bytes);
					arc->payload = PointerGetDatum(copy);
				}
				if (dst->last)
					dst->last->next = arc;
				else
					dst->incoming = arc;
				dst->last = arc;
				/* factor_charge bounded the sum before either addition. */
				dst->paths += paths;
				output->paths += paths;
				state->stage_instrumentation[depth].output_bindings += paths;
				state->factor_arcs++;
			}
		}
	}
	state->factor_cursor = state->factor_layers[state->stage_count - 1].head;
	state->factor_final_node = NULL;
	state->factor_ready = true;
	state->factor_final_open = state->factor_enumerating = false;
	return true;
}

/* Iterative backwards DFS over the layered DAG: no C recursion and no full
 * prefix list. Each independent root binding is emitted with its multiplicity.
 * Rank offsets identify a prefix consistently across different final edges. */
static bool
factor_prefix_next(GgcFixedState *state, uint64 *ordinal)
{
	int last = state->stage_count - 1;

	while (state->factor_depth <= last)
	{
		int depth = state->factor_depth;
		GgcFactorFrame *frame = &state->factor_frames[depth];

		CHECK_FOR_INTERRUPTS();
		if (depth == 0)
		{
			if (frame->root_pos < weighted_node(frame->node)->paths)
			{
				uint64 rank = frame->root_pos++;

				state->output_vertices[0] = frame->node->endpoint;
				for (int i = 1; i <= last; i++)
					rank += state->factor_frames[i].chosen->offset;
				*ordinal = weighted_node(state->factor_final_node)->base_ordinal + rank;
				return true;
			}
			state->factor_depth++;
		}
		else if (frame->next)
		{
			GgcFactorArc *arc = frame->next;
			GgcFactorFrame *prior = &state->factor_frames[depth - 1];

			frame->chosen = arc;
			frame->next = arc->next;
			state->output_vertices[depth] = frame->node->endpoint;
			state->output_edges[depth - 1] = arc->edge;
			arc->payload = factor_flatten_payload(state, arc->payload, arc->isnull);
			state->output_payloads[depth - 1] = arc->payload;
			state->output_payload_nulls[depth - 1] = arc->isnull;
			fixed_array_update(state, depth - 1);
			*prior = (GgcFactorFrame) {.node = arc->prior, .next = weighted_node(arc->prior)->incoming};
			state->factor_depth--;
		}
		else
			state->factor_depth++;
	}
	return false;
}

static bool
factor_next(GgcFixedState *state, GgcFixedResult *result)
{
	uint32 last = state->stage_count - 1;
	const GgcOwnedFixedStage *stage = &state->stages[last];

	for (;;)
	{
		GgcFactorRow row;
		bool isnull;
		Datum edge;
		uint64 prefix;

		CHECK_FOR_INTERRUPTS();
		if (state->factor_enumerating)
		{
			if (factor_prefix_next(state, &prefix))
			{
				factor_charge(state, 1);
				result->binding_ordinal = allocate_binding_ordinal(state);
				result->prefix_ordinal = prefix;
				result->hop_count = state->stage_count;
				result->vertices = state->output_vertices;
				result->edges = state->output_edges;
				result->payloads = state->output_payloads;
				result->payload_nulls = state->output_payload_nulls;
				state->stage_instrumentation[last].output_bindings++;
				state->instrumentation.output_bindings++;
				return true;
			}
			state->factor_enumerating = false;
		}
		if (!state->factor_ready || (!state->factor_final_open && !state->factor_cursor))
		{
			if (state->finished || !factor_load_anchors(state))
			{
				finish_active_batch(state);
				finish_direct_reader(state);
				state->finished = true;
				return false;
			}
			if (!state->factor_cursor)
				continue;
		}
		if (!state->factor_final_open)
		{
			state->factor_cursor = factor_start_batch(state, last, state->factor_cursor, NULL);
			state->factor_final_open = true;
		}
		if (!factor_read_row(state, &row))
		{
			state->factor_final_open = false;
			continue;
		}
		state->factor_final_node = row.parent;
		edge = factor_row_attr(&row, stage->plan.edge_identity_attnum, &isnull);
		if (isnull)
			ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
							errmsg("visible graph edge has a null identity")));
		state->output_vertices[last + 1] = row.opposite;
		state->output_edges[last] = GgcIntegerKeyValue(edge, stage->identity_type);
		state->output_payloads[last] = (Datum) 0;
		state->output_payload_nulls[last] = true;
		if (stage->plan.payload_attnum != InvalidAttrNumber)
			state->output_payloads[last] = factor_row_attr(&row,
				stage->plan.payload_attnum, &state->output_payload_nulls[last]);
		state->output_payloads[last] = factor_flatten_payload(state,
			state->output_payloads[last], state->output_payload_nulls[last]);
		fixed_array_update(state, last);
		state->factor_frames[last] = (GgcFactorFrame) {
			.node = state->factor_final_node, .next = weighted_node(state->factor_final_node)->incoming};
		state->factor_depth = last;
		state->factor_enumerating = true;
	}
}

static int
pending_vertex_cmp(const void *a, const void *b)
{
	int64 x = ((const GgcPendingVertex *) a)->key;
	int64 y = ((const GgcPendingVertex *) b)->key;
	return (x > y) - (x < y);
}

static int
pending_vertex_pointer_cmp(const void *a, const void *b)
{
	int64 x = (*(GgcPendingVertex *const *) a)->key;
	int64 y = (*(GgcPendingVertex *const *) b)->key;

	return (x > y) - (x < y);
}

/* Bounded, query-snapshot-local membership checks. Only a heap MVCC scan
 * with an already validated ascending unique bigint index can use arrays.
 * Repeated physical TIDs/old index entries are NOT proof of visibility. */
static void
flush_pending_vertices(GgcFixedState *state, uint32 depth,
					   GgcFactorLayer *output, GgcPendingVertex *pending, uint32 count)
{
	GgcOwnedFixedStage *owned = state->stages[depth].vertex_owner;
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[depth];
	Datum keys[GGC_ENDPOINT_BATCH_MAX];
	bool visible[GGC_ENDPOINT_BATCH_MAX] = {false};
	uint32 nkeys = 0;
	uint32 pos = 0;
	GgcPendingVertex **order = NULL;

	if (!count)
		return;
	Assert(count <= GGC_ENDPOINT_BATCH_MAX);
	/* Sort only references; the handles retain their original ownership and
	 * every duplicate still participates in visibility/handle merging below.
	 * Scratch belongs to this anchor's bounded factor arena, not an index pin. */
	bool sorted = true;
	for (uint32 i = 1; i < count; ++i)
	{
		if (pending[i].key < pending[i - 1].key)
		{
			sorted = false;
			break;
		}
	}
	if (state->pending_order && !sorted)
	{
		order = state->pending_order;
		for (uint32 i = 0; i < count; i++)
			order[i] = &pending[i];
		qsort(order, count, sizeof(*order), pending_vertex_pointer_cmp);
		instr->vertex_pointer_sorts++;
	}
	else if (!sorted)
		qsort(pending, count, sizeof(*pending), pending_vertex_cmp);
	for (uint32 i = 0; i < count; i++)
	{
		GgcPendingVertex *entry = order ? order[i] : &pending[i];

		if (!nkeys || entry->key != DatumGetInt64(keys[nkeys - 1]))
			keys[nkeys++] = Int64GetDatum(entry->key);
	}
	if (nkeys < 2 || !owned || !owned->vertex_index_only ||
		!GgcBtreeArrayIndexEligible(graph_index_nkeyatts(owned->vertex_index),
			(owned->vertex_index->rd_indoption[0] & INDOPTION_DESC) != 0))
	{
		for (uint32 i = 0; i < nkeys; i++)
			visible[i] = vertex_visible(state, depth, keys[i]);
	}
	else
	{
		MemoryContext old = MemoryContextSwitchTo(state->context);
		ArrayType *array = NULL;
		ScanKeyData scan_keys[2];
		ItemPointer tid;
		bool range = state->vertex_range_probe;
		int scan_nkeys;

		for (uint32 i = 1; range && i < nkeys; i++)
		{
			int64 prior = DatumGetInt64(keys[i - 1]);
			if (prior == PG_INT64_MAX || DatumGetInt64(keys[i]) != prior + 1)
				range = false;
		}
		scan_nkeys = range ? 2 : 1;
		instr->vertex_probes += nkeys;
		instr->vertex_array_batches++;

		/* Fast zero-copy UBTree batch existence probe for endpoint-set pending vertices. */
		bool		fast_vdone = false;
		if (!range && RelationIsUstoreFormat(owned->vertex_relation) &&
			RelationIsUBTree(owned->vertex_index) &&
			owned->vertex_index->rd_opcintype[0] == INT8OID)
		{
			int64		vkeys_stack[GGC_ENDPOINT_BATCH_MAX];
			int64	   *vkeys = nkeys <= GGC_ENDPOINT_BATCH_MAX ? vkeys_stack :
				(int64 *) palloc(sizeof(int64) * nkeys);
			uint64		io_cnt = 0;

			for (uint32 i = 0; i < nkeys; i++)
				vkeys[i] = DatumGetInt64(keys[i]);
			if (!owned->vertex_scan)
			{
				owned->vertex_scan = index_beginscan(owned->vertex_relation,
					owned->vertex_index, state->startup_snapshot, 1, 0);
				instr->vertex_scan_starts++;
			}
			if (UBTreeGraphBatchExists(owned->vertex_scan, vkeys, nkeys, visible, &io_cnt, NULL))
			{
				instr->vertex_index_only += io_cnt;
				fast_vdone = true;
			}
			if (vkeys != vkeys_stack)
				pfree(vkeys);
		}
		if (fast_vdone)
		{
			MemoryContextSwitchTo(old);
			for (uint32 i = 0; i < nkeys; i++)
				if (!visible[i])
					instr->vertex_rejections++;
		}
		else
		{
		if (range)
		{
			GgcIntegerScanKey(&scan_keys[0], owned->vertex_index->rd_opcintype[0],
				BTGreaterEqualStrategyNumber, keys[0]);
			GgcIntegerScanKey(&scan_keys[1], owned->vertex_index->rd_opcintype[0],
				BTLessEqualStrategyNumber, keys[nkeys - 1]);
			instr->vertex_range_batches++;
		}
		else
		{
			array = construct_array(keys, nkeys, INT8OID,
				sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE);
			if (likely(owned->vertex_eq_key_ready))
			{
				scan_keys[0] = owned->vertex_eq_key;
				scan_keys[0].sk_argument = PointerGetDatum(array);
			}
			else
				GgcIntegerScanKey(&scan_keys[0], owned->vertex_index->rd_opcintype[0],
					BTEqualStrategyNumber, PointerGetDatum(array));
			scan_keys[0].sk_flags |= SK_SEARCHARRAY;
		}
		/* The returned key and the subsequent VM check both require the
		 * index-only contract, including a leaf pin across the VM lookup. */
		rescan_vertex(state, depth, scan_keys, scan_nkeys, true);
		if (state->btree_seek_hint && !range)
			graph_bt_seek_hint(owned->vertex_scan);
		if (state->btree_batch_route || state->btree_int8_compare)
			graph_bt_batch_opts(owned->vertex_scan, state->btree_batch_route,
							 state->btree_int8_compare);
		{
			bool is_int8 = (owned->vertex_index->rd_opcintype[0] == INT8OID);
			bool is_ustore = RelationIsUstoreFormat(owned->vertex_relation);
			IndexTuple extra[GGC_ENDPOINT_BATCH_MAX];

			while ((tid = index_getnext_tid(owned->vertex_scan, ForwardScanDirection)))
			{
				IndexTuple	itup = owned->vertex_scan->xs_itup;
				bool		isnull = false;
				int64		actual;

				CHECK_FOR_INTERRUPTS();
				if (unlikely(owned->vertex_scan->xs_recheck || !itup))
					elog(ERROR, "invalid graph vertex array index result");
				if (likely(!IndexTupleHasNulls(itup) && is_int8))
					memcpy(&actual, (char *) itup + MAXALIGN(sizeof(IndexTupleData)), sizeof(actual));
				else
					actual = GgcIntegerKeyValue(index_getattr(itup, 1,
						owned->vertex_scan->xs_itupdesc, &isnull), owned->vertex_index->rd_opcintype[0]);
				while (pos < nkeys && DatumGetInt64(keys[pos]) < actual)
					pos++;
				if (unlikely(isnull || pos == nkeys || DatumGetInt64(keys[pos]) != actual))
					elog(ERROR, "unexpected graph vertex array key");
				if (graph_index_tuple_visible_index_only(owned->vertex_scan,
						ItemPointerGetBlockNumber(tid), &owned->vertex_vm_buffer))
				{
					if (unlikely(IsolationIsSerializable()))
						PredicateLockPage(owned->vertex_relation,
							ItemPointerGetBlockNumber(tid), state->startup_snapshot);
					instr->vertex_index_only++;
					visible[pos] = true;
					/* Drain remaining visible tuples on this pinned UBTree leaf page. */
					if (likely(is_ustore && !IsolationIsSerializable()))
					{
						int more = graph_bt_next_block(owned->vertex_scan,
							ItemPointerGetBlockNumber(tid), extra, GGC_ENDPOINT_BATCH_MAX);
						for (int m = 0; m < more; m++)
						{
							IndexTuple eit = extra[m];
							isnull = false;
							if (likely(!IndexTupleHasNulls(eit) && is_int8))
								memcpy(&actual, (char *) eit + MAXALIGN(sizeof(IndexTupleData)), sizeof(actual));
							else
								actual = GgcIntegerKeyValue(index_getattr(eit, 1,
									owned->vertex_scan->xs_itupdesc, &isnull), owned->vertex_index->rd_opcintype[0]);
							while (pos < nkeys && DatumGetInt64(keys[pos]) < actual)
								pos++;
							if (unlikely(isnull || pos == nkeys || DatumGetInt64(keys[pos]) != actual))
								elog(ERROR, "unexpected graph vertex array key");
							visible[pos] = true;
						}
						instr->vertex_index_only += more;
					}
				}
				else
				{
					TupleTableSlot *vslot = ensure_vertex_slot(state, owned);
					instr->vertex_heap_fetches++;
					if (graph_index_fetch_heap(owned->vertex_scan, vslot))
						visible[pos] = true;
					ExecClearTuple(vslot);
				}
			}
		}
		release_vertex_scan(owned);
		if (array)
			pfree(array);
		MemoryContextSwitchTo(old);
		for (uint32 i = 0; i < nkeys; i++)
			if (!visible[i])
				instr->vertex_rejections++;
		}
	}
	pos = 0;
	for (uint32 i = 0; i < count; i++)
	{
		GgcFactorNode *dst;
		GgcPendingVertex *entry = order ? order[i] : &pending[i];

		while (DatumGetInt64(keys[pos]) != entry->key)
			pos++;
		if (!visible[pos])
			continue;
		dst = factor_node(state, output, entry->key);
		factor_merge_handle(state, dst, &entry->handle);
	}
}

/* Shared endpoint insertion for the row and chunk consumers. The caller has
 * already charged/validated the physical edge. No global visited set. */
static void
consume_endpoint_key(GgcFixedState *state, uint32 depth, GgcFactorLayer *output,
					 GgcPendingVertex *pending, uint32 *pending_count,
					 int64 key, const GgcEndpointHandleV2 *handle)
{
	/* Until the first visibility batch is flushed the frontier is empty.
	 * Avoid entering the node index for a lookup that cannot succeed. */
	GgcFactorNode *dst = output->nodes ? factor_find_node(state, output, key) : NULL;

	CHECK_FOR_INTERRUPTS();
	if (dst && !handle)
		return;
	if (!dst)
	{
		if (pending && state->stages[depth].vertex_owner)
		{
			/* Parallel edges can deliver the same unchecked endpoint in a
			 * run. One membership check suffices for this snapshot; each edge
			 * was still validated and charged by the caller. Leave handle-
			 * carrying entries separate so flush detects conflicting stable
			 * references. This queue is used only by endpoint-set execution. */
			if (*pending_count > 0 &&
				pending[*pending_count - 1].key == key &&
				pending[*pending_count - 1].handle.origin == GGC_HANDLE_NONE &&
				(!handle || handle->origin == GGC_HANDLE_NONE))
				return;
			pending[*pending_count].key = key;
			pending[*pending_count].handle = handle ? *handle : (GgcEndpointHandleV2) {0};
			if (++*pending_count == state->vertex_batch_limit)
			{
				flush_pending_vertices(state, depth, output, pending, *pending_count);
				*pending_count = 0;
			}
			return;
		}
		if (!vertex_visible(state, depth, Int64GetDatum(key)))
			return;
		dst = factor_node(state, output, key);
	}
	factor_merge_handle(state, dst, handle);
}


/* Only the endpoint-set sink is eligible: its callback cannot run arbitrary
 * expressions or alter the scope certified by the visible provider. */

/*
 * For one repeated, unfiltered transition F under the same snapshot,
 * F(A union B) = F(A) union F(B).  Only after proving A is contained in
 * B = F(A) may we compute F(B) as B union F(B minus A).  The containment
 * then holds inductively.  Equal sizes alone fail on a directed cycle.
 *
 * Move new keys to the front of B.  The first old key is an exclusive stop
 * for the next batch scan, so appends cannot be visited one hop too soon.
 * Keep every node linked for hash growth. Never build an extra membership
 * index just to try this optimization on an ordered frontier.
 */
static bool
endpoint_begin_delta(GgcFixedState *state, GgcFactorLayer *input,
					 GgcFactorLayer *output, GgcFactorNode **stop)
{
	GgcFactorNode *added = NULL;
	GgcFactorNode *tail = NULL;
	GgcFactorNode **link;

	if (!input->nodes || input->nodes > output->nodes)
		return false;
	/* Two ordered sets need only a lockstep comparison for equality.
	 * A growing set must already have an index to allow list rotation. */
	if (!input->nbuckets && !output->nbuckets && input->nodes == output->nodes)
	{
		GgcFactorNode *m = output->head;

		for (GgcFactorNode *n = input->head; n; n = n->next, m = m->next)
		{
			CHECK_FOR_INTERRUPTS();
			if (m->endpoint != n->endpoint)
				return false;
		}
		*stop = output->head;
		return true;
	}
	if (!output->nbuckets || (!input->nbuckets && input->nodes > 1))
		return false;
	for (GgcFactorNode *n = input->head; n; n = n->next)
	{
		CHECK_FOR_INTERRUPTS();
		if (!factor_find_node(state, output, n->endpoint))
			return false;
	}
	if (input->nodes == output->nodes)
	{
		*stop = output->head;
		return true;
	}

	/* The output is indexed. Its order is immaterial. */
	link = &output->head;
	while (*link)
	{
		GgcFactorNode *n = *link;

		CHECK_FOR_INTERRUPTS();
		if (factor_find_node(state, input, n->endpoint))
		{
			output->last = n;
			link = &n->next;
		}
		else
		{
			*link = n->next;
			n->next = added;
			added = n;
			if (!tail)
				tail = n;
		}
	}
	Assert(tail && output->head);
	*stop = output->head;
	tail->next = *stop;
	output->head = added;
	return true;
}

/* Dense frontiers can revisit a vertex many times. Scan the validated
 * vertex index once under the query snapshot and consume a bit on first
 * admission. A tag stores the full upper 52 bits, including the sign;
 * sparse or unexpectedly large key spaces revert to point probes. */
#define GGC_MASK_PAGES 512
#define GGC_MASK_SCAN_LIMIT 262144
#define GGC_MASK_VERTICES_PER_PARENT 64.0
typedef struct GgcVertexPage
{
	uint64		tag;
	uint64		bits[64];
} GgcVertexPage;

typedef struct GgcVertexMask
{
	uint64		slots[2 * GGC_MASK_PAGES];
	uint32		used;
	uint32		fold_shift;
	GgcVertexPage pages[GGC_MASK_PAGES];
} GgcVertexMask;

/* A snapshot-local mask is immutable in shape after its vertex scan.
 * Try a small family of XOR folds on its actual page tags. Accept a fold
 * only when every occupied tag has its own bucket. Keep all 52 tag bits in
 * the high part of each mapping: an edge to an absent page can hash to any
 * bucket and must never alias an existing vertex. The ordinary open-address
 * table remains intact if no exact mapping is found. */
static inline uint32
mask_fold(uint64 tag, uint32 shift)
{
	return (uint32) (tag ^ (tag >> shift)) & (2 * GGC_MASK_PAGES - 1);
}

static void
finish_vertex_mask(GgcVertexMask *mask)
{
	if (!mask->used)
		return;
	uint64 differences = 0;
	for (uint32 i = 1; i < mask->used; ++i)
		differences |= mask->pages[i].tag ^ mask->pages[0].tag;

	/* Align the most significant varying bit with the top bucket bit.
	 * Contiguous tags need only the low bits. Bound construction cost even
	 * for arbitrary negative IDs and pathological key distributions. */
	int bits = differences ? 64 - __builtin_clzll(differences) : 0;
	int width = __builtin_ctz((unsigned) lengthof(mask->slots));
	for (int attempt = 0; attempt < 4; ++attempt)
	{
		int shift = bits <= width ? 52 : bits - width + attempt;
		bool taken[lengthof(mask->slots)] = {false};
		uint32 i = 0;
		for (; i < mask->used; ++i)
		{
			uint32 bucket = mask_fold(mask->pages[i].tag, shift);
			if (taken[bucket])
				break;
			taken[bucket] = true;
		}
		if (i < mask->used)
			continue;
		/* Empty entries carry the first page's tag and index. That tag
		 * hashes to its own occupied bucket, never to an empty one. */
		for (uint32 j = 0; j < lengthof(mask->slots); ++j)
			mask->slots[j] = mask->pages[0].tag << 12;
		for (uint32 j = 0; j < mask->used; ++j)
		{
			uint64 tag = mask->pages[j].tag;
			mask->slots[mask_fold(tag, shift)] = (tag << 12) | j;
		}
		mask->fold_shift = shift;
		return;
	}
}

static inline uint64 *
folded_mask_word(GgcVertexMask *mask, uint64 key)
{
	uint64 mapping = mask->slots[mask_fold(key >> 12, mask->fold_shift)];
	if (unlikely((mapping ^ key) >> 12))
		return NULL;
	return &mask->pages[mapping & 4095].bits[(key >> 6) & 63];
}

static inline uint64 *
vertex_mask_word(GgcVertexMask *mask, uint64 key, bool create)
{
	if (mask->fold_shift)
	{
		Assert(!create);
		return folded_mask_word(mask, key);
	}
	uint64		tag = key >> 12;
	uint32		slot = factor_bucket(tag) & (lengthof(mask->slots) - 1);
	uint32		word = (key >> 6) & 63;

	while (mask->slots[slot])
	{
		GgcVertexPage *page = &mask->pages[mask->slots[slot] - 1];

		if (page->tag == tag)
			return &page->bits[word];
		slot = (slot + 1) & (lengthof(mask->slots) - 1);
	}
	if (!create || mask->used == GGC_MASK_PAGES)
		return NULL;
	mask->pages[mask->used].tag = tag;
	mask->slots[slot] = ++mask->used;
	return &mask->pages[mask->used - 1].bits[word];
}

/* Append a vertex already proven unique by GgcVertexMask without redundant hash probing. */
static inline void
factor_node_masked_append(GgcFixedState *state, GgcFactorLayer *layer, int64 endpoint)
{
	GgcFactorNode *node;
	Size		entrysize = MAXALIGN(factor_node_size(true) +
		(state->compact_adj ? sizeof(uint64) :
		 state->factor_handles ? sizeof(GgcEndpointHandleV2) : 0));

	/* The remaining visible-vertex bits are now the membership index.
	 * Discard a partial hash left over from pre-bitmap point probes. */
	layer->bitmap_order = true;
	if (unlikely(layer->nbuckets))
	{
		pfree(layer->buckets);
		layer->buckets = NULL;
		layer->nbuckets = 0;
	}
	if (unlikely(!layer->nodes))
	{
		node = &layer->singleton;
		node->endpoint = endpoint;
		node->next = NULL;
		node->hash_next = NULL;
		layer->nodes = 1;
		layer->head = layer->last = node;
		return;
	}
	if (unlikely(!layer->nodes_available))
	{
		if (!layer->context)
			layer->context = AllocSetContextCreate(state->endpoint_context,
				"graph endpoint frontier", ALLOCSET_SMALL_SIZES);
		layer->node_next = (char *) MemoryContextAllocZero(layer->context,
			mul_size(entrysize, GGC_ENDPOINT_NODES_PER_CHUNK));
		check_endpoint_memory(state);
		layer->nodes_available = GGC_ENDPOINT_NODES_PER_CHUNK;
	}
	node = (GgcFactorNode *) layer->node_next;
	layer->node_next += entrysize;
	layer->nodes_available--;
	node->endpoint = endpoint;
	layer->nodes++;
	layer->last->next = node;
	layer->last = node;
}

static inline void
admit_masked_key(GgcFixedState *state, GgcFactorLayer *output,
				 GgcVertexMask *mask, int64 key, const GgcEndpointHandleV2 *handle = NULL)
{
	uint64	   *word = vertex_mask_word(mask, (uint64) key, false);
	uint64		bit = UINT64CONST(1) << ((uint64) key & 63);

	if (word && (*word & bit))
	{
		*word &= ~bit;
		factor_node_masked_append(state, output, key);
		if (handle && !state->final_masked_layer)
			factor_merge_handle(state, output->last, handle);
	}
}

static GgcVertexMask *build_vertex_mask(GgcFixedState *state, uint32 depth, uint32 parents, bool *failed);

/* A rejected mid-hop scan must not drain the pending batch on every
 * following edge. In a growing frontier the parent count can still increase:
 * defer the one attempt until the scan passes its parent-size test. */
static inline bool
midhop_mask_ready(GgcFixedState *state, uint32 depth, GgcFactorLayer *input,
                  GgcFactorLayer *output)
{
	if (depth == 0 || output->nodes < 512)
		return false;
	if (input != output)
		return true;

	GgcOwnedFixedStage *owned = state->stages[depth].vertex_owner;
	return owned && owned->vertex_index_only &&
		owned->vertex_relation->rd_rel->reltuples <=
			Max(input->nodes, 2048U) * GGC_MASK_VERTICES_PER_PARENT;
}

typedef struct GgcEndpointBatchCtx
{
	GgcFixedState *state;
	uint32		depth;
	GgcFactorLayer *input;
	GgcFactorLayer *output;
	GgcVertexMask **mask_ptr;
	bool	   *mask_failed_ptr;
	bool		midhop_mask_attempted;
	GgcPendingVertex *pending;
	uint32	   *pending_count;
	uint64		edges;
	uint64		charge_pending;
} GgcEndpointBatchCtx;

static void
ubt_endpoint_emit(uint32 ki, int64 opp, int64 unused_v2, ItemPointer tid, void *vctx)
{
	GgcEndpointBatchCtx *c = (GgcEndpointBatchCtx *) vctx;
	GgcVertexMask *mask = *c->mask_ptr;

	(void) ki;
	(void) unused_v2;
	(void) tid;
	c->edges++;
	if (unlikely(++c->charge_pending >= 512))
	{
		factor_charge(c->state, c->charge_pending);
		c->charge_pending = 0;
	}
	if (likely(mask != NULL))
	{
		admit_masked_key(c->state, c->output, mask, opp);
		return;
	}
	if (unlikely(!*c->mask_failed_ptr && !c->midhop_mask_attempted &&
				 midhop_mask_ready(c->state, c->depth, c->input, c->output) &&
				 !c->state->factor_handles &&
				 IsMVCCSnapshot(c->state->startup_snapshot) &&
				 !IsolationIsSerializable()))
	{
		c->midhop_mask_attempted = true;
		flush_pending_vertices(c->state, c->depth, c->output, c->pending, *c->pending_count);
		*c->pending_count = 0;
		mask = build_vertex_mask(c->state, c->depth, Max(c->input->nodes, 2048U), c->mask_failed_ptr);
		if (mask != NULL)
		{
			for (GgcFactorNode *n = c->output->head; n; n = n->next)
			{
				uint64 *w = vertex_mask_word(mask, (uint64) n->endpoint, false);
				if (w)
					*w &= ~(UINT64CONST(1) << ((uint64) n->endpoint & 63));
			}
			*c->mask_ptr = mask;
			admit_masked_key(c->state, c->output, mask, opp);
			return;
		}
	}
	consume_endpoint_key(c->state, c->depth, c->output, c->pending, c->pending_count, opp, NULL);
}

static void
ubt_endpoint_emit_slice(uint32 ki, const char *entries, uint16 nitems, uint16 entry_size,
						int16 v1_off, int16 v2_off, void *vctx)
{
	GgcEndpointBatchCtx *c = (GgcEndpointBatchCtx *) vctx;
	GgcVertexMask *mask = *c->mask_ptr;

	(void) ki;
	(void) v2_off;
	/* The scalar path charges each item, including a transition to a
	 * bitmap in the middle of a posting list. Charge the slice only when
	 * it is processed as a single unit. */
	if (likely(mask != NULL))
	{
		c->edges += nitems;
		c->charge_pending += nitems;
		if (unlikely(c->charge_pending >= 512))
		{
			factor_charge(c->state, c->charge_pending);
			c->charge_pending = 0;
		}
		GgcFixedState *state = c->state;
		GgcFactorLayer *output = c->output;
		if (mask->fold_shift)
		{
			for (uint16 j = 0; j < nitems; ++j, entries += entry_size)
			{
				int64 opp;
				memcpy(&opp, entries + v1_off, sizeof(opp));
				admit_masked_key(state, output, mask, opp);
			}
			return;
		}
		const uint64 *slots = mask->slots;
		GgcVertexPage *pages = mask->pages;
		const uint32 smask = lengthof(mask->slots) - 1;
		uint64		last_tag = UINT64CONST(0xFFFFFFFFFFFFFFFF);
		GgcVertexPage *last_page = NULL;

		for (uint16 j = 0; j < nitems; j++, entries += entry_size)
		{
			int64		opp;
			uint64		key;
			uint64		tag;
			GgcVertexPage *pg;

			memcpy(&opp, entries + v1_off, sizeof(opp));
			key = (uint64) opp;
			tag = key >> 12;
			if (tag == last_tag)
			{
				pg = last_page;
			}
			else
			{
				uint32 slot = factor_bucket(tag) & smask;
				pg = NULL;
				while (slots[slot])
				{
					GgcVertexPage *cand = &pages[slots[slot] - 1];
					if (cand->tag == tag)
					{
						pg = cand;
						break;
					}
					slot = (slot + 1) & smask;
				}
				last_tag = tag;
				last_page = pg;
			}
			if (likely(pg != NULL))
			{
				uint64 *word = &pg->bits[(key >> 6) & 63];
				uint64 bit = UINT64CONST(1) << (key & 63);
				if (*word & bit)
				{
					*word &= ~bit;
					factor_node_masked_append(state, output, opp);
				}
			}
		}
		return;
	}
	for (uint16 j = 0; j < nitems; j++, entries += entry_size)
	{
		int64 opp;
		memcpy(&opp, entries + v1_off, sizeof(opp));
		ubt_endpoint_emit(ki, opp, 0, (ItemPointer) entries, vctx);
		/* If build_vertex_mask succeeded mid-slice, switch remaining entries to fast mask path. */
		if (*c->mask_ptr != NULL && j + 1 < nitems)
		{
			ubt_endpoint_emit_slice(ki, entries + entry_size, (uint16) (nitems - 1 - j),
									entry_size, v1_off, v2_off, vctx);
			return;
		}
	}
}

typedef struct GgcMaskScanCtx
{
	GgcVertexMask *mask;
	uint32		limit;
	uint32		scanned;
	bool		failed;
} GgcMaskScanCtx;

static bool
ubt_mask_scan_cb(const int64 *keys, uint32 nkeys, void *vctx)
{
	GgcMaskScanCtx *c = (GgcMaskScanCtx *) vctx;
	GgcVertexMask *mask = c->mask;
	uint64		last_tag = UINT64CONST(0xFFFFFFFFFFFFFFFF);
	GgcVertexPage *last_page = NULL;

	for (uint32 i = 0; i < nkeys; i++)
	{
		if (unlikely(++c->scanned > c->limit))
		{
			c->failed = true;
			return false;
		}
		uint64 key = (uint64) keys[i];
		uint64 tag = key >> 12;
		uint64 *word;
		if (tag == last_tag && last_page != NULL)
		{
			word = &last_page->bits[(key >> 6) & 63];
		}
		else
		{
			word = vertex_mask_word(mask, key, true);
			if (unlikely(!word))
			{
				c->failed = true;
				return false;
			}
			last_tag = tag;
			/* Recover GgcVertexPage base from word pointer. */
			last_page = (GgcVertexPage *) ((char *) word - offsetof(GgcVertexPage, bits) -
										   (((key >> 6) & 63) * sizeof(uint64)));
		}
		*word |= UINT64CONST(1) << (key & 63);
	}
	return true;
}

static GgcVertexMask *
build_vertex_mask(GgcFixedState *state, uint32 depth, uint32 parents, bool *failed)
{
	GgcOwnedFixedStage *owned = state->stages[depth].vertex_owner;
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[depth];
	GgcVertexMask *mask;
	MemoryContext old;
	ItemPointer tid;
	uint32		scanned = 0;
	double		vertices;

	/* Charge bounded scratch to the endpoint arena. Avoid widening SSI
	 * read sets or using a full scan for a small or selective frontier. */
	if (parents < 1024 || !owned || !owned->vertex_index_only ||
		IsolationIsSerializable() || !state->vertex_probe_batch ||
		!state->endpoint_pipeline || !state->edge_probe_batch ||
		state->factor_capacity < 8 * 1024 * 1024 ||
		state->factor_peak > state->factor_capacity / 2)
		return NULL;
	vertices = owned->vertex_relation->rd_rel->reltuples;
	if (vertices <= 0 || vertices > parents * GGC_MASK_VERTICES_PER_PARENT ||
		vertices > GGC_MASK_SCAN_LIMIT || vertices > state->factor_capacity / 128)
		return NULL;

	mask = (GgcVertexMask *) factor_alloc(state, sizeof(*mask), true);
	old = MemoryContextSwitchTo(state->context);
	if (RelationIsUstoreFormat(owned->vertex_relation) &&
		RelationIsUBTree(owned->vertex_index) &&
		owned->vertex_index->rd_opcintype[0] == INT8OID)
	{
		if (!owned->vertex_scan)
		{
			owned->vertex_scan = index_beginscan(owned->vertex_relation,
				owned->vertex_index, state->startup_snapshot, 1, 0);
			instr->vertex_scan_starts++;
		}
		GgcMaskScanCtx mctx;
		mctx.mask = mask;
		mctx.limit = Min((uint32) GGC_MASK_SCAN_LIMIT, (uint32) (state->factor_capacity / 128));
		mctx.scanned = 0;
		mctx.failed = false;
		uint64 io_cnt = 0;
		bool complete = UBTreeGraphScanAllInt8Keys(owned->vertex_scan, mctx.limit,
			ubt_mask_scan_cb, &mctx, &io_cnt);
		if (complete || mctx.failed)
		{
			MemoryContextSwitchTo(old);
			instr->vertex_index_only += io_cnt;
			if (mctx.failed)
			{
				*failed = true;
				pfree(mask);
				return NULL;
			}
			state->vertex_mask_scans++;
			finish_vertex_mask(mask);
			return mask;
		}
		/* Never carry bits from a declined scan across a fallback. */
		if (mctx.scanned)
			memset(mask, 0, sizeof(*mask));
	}
	rescan_vertex(state, depth, NULL, 0, true);
	{
		bool is_int8 = (owned->vertex_index->rd_opcintype[0] == INT8OID);
		bool is_ustore = RelationIsUstoreFormat(owned->vertex_relation);
		IndexTuple extra[GGC_ENDPOINT_CHUNK_MAX];

		while ((tid = index_getnext_tid(owned->vertex_scan, ForwardScanDirection)))
		{
			BlockNumber blk = ItemPointerGetBlockNumber(tid);
			IndexTuple	itup = owned->vertex_scan->xs_itup;
			bool		isnull;
			Datum		value;
			uint64		key;
			uint64	   *word;

			CHECK_FOR_INTERRUPTS();
			if (++scanned > GGC_MASK_SCAN_LIMIT || scanned > state->factor_capacity / 128)
			{
				*failed = true;
				break;
			}
			if (unlikely(owned->vertex_scan->xs_recheck || !itup))
				elog(ERROR, "invalid graph vertex bitmap index result");
			if (likely(!IndexTupleHasNulls(itup) && is_int8))
			{
				int64 v;
				memcpy(&v, (char *) itup + MAXALIGN(sizeof(IndexTupleData)), sizeof(v));
				key = (uint64) v;
			}
			else
			{
				value = index_getattr(itup, 1, owned->vertex_scan->xs_itupdesc, &isnull);
				/* A unique index can predate SET NOT NULL. Dead NULL entries
				 * cannot match any endpoint and have no integer Datum to decode. */
				if (isnull)
					continue;
				key = (uint64) GgcIntegerKeyValue(value, owned->vertex_index->rd_opcintype[0]);
			}
			if (graph_index_tuple_visible_index_only(owned->vertex_scan, blk, &owned->vertex_vm_buffer))
			{
				instr->vertex_index_only++;
				word = vertex_mask_word(mask, key, true);
				if (unlikely(!word))
				{
					*failed = true;
					break;
				}
				*word |= UINT64CONST(1) << (key & 63);

				/* On Ustore+UBTree, drain remaining visible tuples on this pinned leaf page directly. */
				if (likely(is_ustore))
				{
					uint32 limit_left = Min(GGC_MASK_SCAN_LIMIT, (uint32) (state->factor_capacity / 128)) - scanned;
					int room = (int) Min((uint32) GGC_ENDPOINT_CHUNK_MAX, limit_left);
					if (room > 0)
					{
						int more = graph_bt_next_block(owned->vertex_scan, blk, extra, room);
						for (int i = 0; i < more; i++)
						{
							IndexTuple eit = extra[i];
							if (likely(!IndexTupleHasNulls(eit) && is_int8))
							{
								int64 v;
								memcpy(&v, (char *) eit + MAXALIGN(sizeof(IndexTupleData)), sizeof(v));
								key = (uint64) v;
							}
							else
							{
								value = index_getattr(eit, 1, owned->vertex_scan->xs_itupdesc, &isnull);
								if (isnull)
									continue;
								key = (uint64) GgcIntegerKeyValue(value, owned->vertex_index->rd_opcintype[0]);
							}
							word = vertex_mask_word(mask, key, true);
							if (unlikely(!word))
							{
								*failed = true;
								break;
							}
							*word |= UINT64CONST(1) << (key & 63);
						}
						scanned += more;
						instr->vertex_index_only += more;
						if (unlikely(*failed))
							break;
					}
				}
			}
			else
			{
				TupleTableSlot *vslot = ensure_vertex_slot(state, owned);
				bool visible = graph_index_fetch_heap(owned->vertex_scan, vslot);

				instr->vertex_heap_fetches++;
				ExecClearTuple(vslot);
				if (!visible)
					continue;
				word = vertex_mask_word(mask, key, true);
				if (unlikely(!word))
				{
					*failed = true;
					break;
				}
				*word |= UINT64CONST(1) << (key & 63);
			}
		}
	}
	release_vertex_scan(owned);
	MemoryContextSwitchTo(old);
	if (*failed)
	{
		pfree(mask);
		return NULL;
	}
	state->vertex_mask_scans++;
	finish_vertex_mask(mask);
	return mask;
}

/* Reorder just the active prefix of an unordered, hash-indexed set.
 * Group adjacent probes across batches without moving the stop marker,
 * the hash chains or the suffix of already expanded parents. */
static void
order_masked_parents(GgcFixedState *state, GgcFactorLayer *input,
					 GgcFactorNode *stop)
{
	GgcFactorNode **nodes;
	uint32		count = 0;
	bool sorted = true;

	if ((!input->nbuckets && !input->bitmap_order) || input->nodes > GGC_MASK_SCAN_LIMIT ||
		state->factor_peak > state->factor_capacity / 2)
		return;
	for (GgcFactorNode *n = input->head; n != stop; n = n->next)
	{
		++count;
		if (n->next != stop && n->endpoint > n->next->endpoint)
			sorted = false;
	}
	if (count < 1024 || sorted)
		return;
	nodes = (GgcFactorNode **) factor_alloc(state, count * sizeof(*nodes), false);
	count = 0;
	for (GgcFactorNode *n = input->head; n != stop; n = n->next)
		nodes[count++] = n;
	CHECK_FOR_INTERRUPTS();
	qsort(nodes, count, sizeof(*nodes), endpoint_parent_cmp);
	CHECK_FOR_INTERRUPTS();
	input->head = nodes[0];
	for (uint32 i = 1; i < count; i++)
		nodes[i - 1]->next = nodes[i];
	nodes[count - 1]->next = stop;
	if (!stop)
		input->last = nodes[count - 1];
	pfree(nodes);
}

/* Pull a dense, unordered WALK frontier from the other end of each
 * candidate vertex. This is an existential semi-join, never a way to emit
 * edges. Only the exact endpoint set may discard parallel witnesses. The
 * immutable source bitmap is separate even when delta mode appends new
 * results to the input layer. */
typedef struct GgcPullProbe
{
	GgcVertexMask *sources;
	bool	   *found;
} GgcPullProbe;

static inline bool
pull_contains(GgcVertexMask *sources, int64 key)
{
	uint64 *word = vertex_mask_word(sources, (uint64) key, false);
	return word && (*word & (UINT64CONST(1) << ((uint64) key & 63)));
}

/* A bit set in the immutable snapshot but cleared in remaining denotes
 * an admitted result. First prove input is a subset of the output, then
 * temporarily mark its members in remaining to partition the linked list
 * in linear time. Every temporary bit is cleared again before returning.
 * This is the same exact-k induction as endpoint_begin_delta. */
static bool
endpoint_bitmap_delta(GgcFactorLayer *input, GgcFactorLayer *output,
					  GgcFactorNode **stop, GgcVertexMask *visible, GgcVertexMask *remaining)
{
	if (!input->nodes || input->nodes > output->nodes)
		return false;
	for (GgcFactorNode *n = input->head; n; n = n->next)
	{
		CHECK_FOR_INTERRUPTS();
		uint64 key = (uint64) n->endpoint;
		uint64 *word = vertex_mask_word(remaining, key, false);
		if (!word || (*word & (UINT64CONST(1) << (key & 63))) ||
			!pull_contains(visible, n->endpoint))
			return false;
	}
	if (input->nodes == output->nodes)
	{
		*stop = output->head;
		return true;
	}
	for (GgcFactorNode *n = input->head; n; n = n->next)
	{
		uint64 key = (uint64) n->endpoint;
		*vertex_mask_word(remaining, key, false) |= UINT64CONST(1) << (key & 63);
	}

	GgcFactorNode *added = NULL;
	GgcFactorNode *tail = NULL;
	GgcFactorNode **link = &output->head;
	while (*link)
	{
		CHECK_FOR_INTERRUPTS();
		GgcFactorNode *n = *link;
		uint64 key = (uint64) n->endpoint;
		uint64 *word = vertex_mask_word(remaining, key, false);
		uint64 bit = UINT64CONST(1) << (key & 63);
		if (word && (*word & bit))
		{
			*word &= ~bit;
			output->last = n;
			link = &n->next;
		}
		else
		{
			*link = n->next;
			n->next = added;
			added = n;
			if (!tail)
				tail = n;
		}
	}
	Assert(tail && output->head);
	*stop = output->head;
	tail->next = *stop;
	output->head = added;
	return true;
}

/* Called with an AM page locked. No allocation, executor calls, or I/O. */
static bool
adj_pull_contains(int64 key, void *arg)
{
	return pull_contains((GgcVertexMask *) arg, key);
}

static void
ubt_pull_emit(uint32 ki, int64 key, int64 unused, ItemPointer tid, void *arg)
{
	GgcPullProbe *probe = (GgcPullProbe *) arg;
	(void) unused;
	(void) tid;
	if (!probe->found[ki])
		probe->found[ki] = pull_contains(probe->sources, key);
}

static void
ubt_pull_slice(uint32 ki, const char *entries, uint16 nitems, uint16 entry_size,
			   int16 key_offset, int16 unused, void *arg)
{
	GgcPullProbe *probe = (GgcPullProbe *) arg;
	(void) unused;
	if (probe->found[ki])
		return;
	for (uint16 i = 0; i < nitems; ++i, entries += entry_size)
	{
		int64 key;
		memcpy(&key, entries + key_offset, sizeof(key));
		if (pull_contains(probe->sources, key))
		{
			probe->found[ki] = true;
			return;
		}
	}
}

/* The original edge relation is already locked and the exact same columns
 * were validated for projection and ACL at startup. Only use a complete,
 * ascending bigint sibling with the other endpoint first in INCLUDE.
 * The AM may still decline (PCR, transaction wrote data, etc.). */
static bool
ubt_pull_frontier(GgcFixedState *state, const GgcOwnedFixedStage *stage,
				  AttrNumber target, AttrNumber source,
				  const int64 *keys, uint32 nkeys, GgcPullProbe *probe, uint64 *examined)
{
	Relation edge = table_open(stage->plan.edge_relid, NoLock);
	List *indexes = RelationGetIndexList(edge);
	bool done = false;

	foreach_oid(oid, indexes)
	{
		if (oid == stage->index_relid)
			continue;
		Relation index = index_open(oid, AccessShareLock);
		Form_pg_index def = index->rd_index;
		if (RelationIsUstoreFormat(edge) && RelationIsUBTree(index) &&
			graph_index_is_btree_family(index) && def->indrelid == stage->plan.edge_relid &&
			def->indisvalid && def->indisready && graph_index_xmin_valid(index) &&
			GgcBtreeArrayIndexEligible(graph_index_nkeyatts(index),
				(index->rd_indoption[0] & INDOPTION_DESC) != 0) &&
			def->indnatts >= 2 && def->indkey.values[0] == target &&
			def->indkey.values[1] == source && index->rd_opcintype[0] == INT8OID &&
			TupleDescAttr(RelationGetDescr(index), 1)->atttypid == INT8OID &&
			graph_opfamily_is_integer_btree(index->rd_opfamily[0]) &&
			get_opfamily_proc(index->rd_opfamily[0], INT8OID, INT8OID, BTORDER_PROC) == F_BTINT8CMP &&
			RelationGetIndexPredicate(index) == NIL && RelationGetIndexExpressions(index) == NIL &&
			index_can_return(index))
		{
			for (int j = 0; j < def->indnatts; ++j)
			{
				if (def->indkey.values[j] != stage->plan.edge_identity_attnum)
					continue;
				IndexScanDesc scan = index_beginscan(edge, index, state->startup_snapshot, 1, 0);
				/* Never elide a required NULL identity check. */
				const bool *matched = stage->plan.edge_identity_attnum > 0 &&
					TupleDescAttr(RelationGetDescr(edge), stage->plan.edge_identity_attnum - 1)->attnotnull &&
					source > 0 && TupleDescAttr(RelationGetDescr(edge), source - 1)->attnotnull ?
					probe->found : NULL;
				done = UBTreeGraphBatchProbe(scan, keys, nkeys, sizeof(int64), true,
					-1, false, true, (int16) (j + 1), ubt_pull_emit, probe,
					examined, NULL, ubt_pull_slice, matched);
				index_endscan(scan);
				break;
			}
		}
		index_close(index, AccessShareLock);
		if (done)
			break;
	}
	list_free(indexes);
	table_close(edge, NoLock);
	return done;
}

static bool execution_scope_matches(const GgcFixedState *state);
static void revalidate_selected_stage(GgcFixedState *state, GgcOwnedFixedStage *stage, uint32 stage_index);

static bool
pull_dense_frontier(GgcFixedState *state, uint32 depth, GgcFactorLayer *input,
					GgcFactorLayer *output, GgcFactorNode *stop, GgcVertexMask *mask)
{
	GgcOwnedFixedStage *stage = &state->stages[depth];
	bool adj = state->compact_adj;
	if (depth == 0 || input->nodes < 1024 || !state->endpoint_pipeline ||
		!state->edge_index_only || !state->edge_probe_batch ||
		state->options.batch_budget.preserve_order || state->options.batch_options.first_row ||
		state->options.max_expanded_edges != PG_UINT64_MAX ||
		state->options.max_path_bindings != PG_UINT64_MAX ||
		stage->plan.payload_attnum != InvalidAttrNumber ||
		state->factor_peak > state->factor_capacity / 2 ||
		!execution_scope_matches(state) || state->startup_snapshot->regd_count == 0 ||
		state->startup_snapshot->curcid != state->startup_command_id ||
		IsolationIsSerializable() ||
		(!adj && (!btree_value_provider(stage->provider) || !stage->array_index_eligible ||
				  !stage->cover_index[0] || !stage->cover_index[1] || !stage->cover_int8[0])))
		return false;

	uint32 parents = input->nodes;
	if (stop)
	{
		parents = 0;
		for (GgcFactorNode *n = input->head; n != stop; n = n->next)
			++parents;
	}
	if (parents < 512)
		return false;
	uint32 count = 0;
	for (uint32 i = 0; i < mask->used; ++i)
		for (uint32 j = 0; j < lengthof(mask->pages[i].bits); ++j)
			count += __builtin_popcountll(mask->pages[i].bits[j]);
	/* A sparse frontier should seek its own keys. A high fan-out on the
	 * previous identical stage favours pull for near-saturated frontiers.
	 * UBTree scans all matching leaves, so be more conservative there. */
	const GgcFixedStageInstrumentation *prior = &state->stage_instrumentation[depth - 1];
	/* A dense adjacency pull stops at the first matching incoming edge.
	 * Allow more probes when the last hop observed a large fan-out.
	 * This is only a direction choice, after all semantic guards. */
	uint64 probe_limit = parents + parents / 3;
	uint64 fanout = prior->input_bindings ?
		prior->batch.candidates_received / prior->input_bindings : 0;
	/* UBTree can also short-circuit the remainder of an incoming posting.
	 * Keep its sparse forward sweep below two expected pages of probes. */
	if (adj || fanout >= 64)
	{
		uint64 ratio = Min((uint64) 6, Max((uint64) (adj ? 3 : 2), fanout / 32));
		probe_limit = (uint64) parents * ratio;
	}
	if (count > probe_limit ||
		(count > parents && prior->batch.candidates_received < prior->input_bindings * 6) ||
		(count && !prior->input_bindings))
		return false;

	Size bytes = offsetof(GgcVertexMask, pages) + (Size) mask->used * sizeof(GgcVertexPage);
	if (bytes + (Size) count * (adj ? 24 : 16) > state->factor_capacity / 4)
		return false;
	revalidate_selected_stage(state, stage, depth);
	GgcPullProbe probe;
	probe.sources = (GgcVertexMask *) factor_alloc(state, bytes, false);
	memcpy(probe.sources, mask, offsetof(GgcVertexMask, pages));
	for (uint32 i = 0; i < mask->used; ++i)
	{
		probe.sources->pages[i].tag = mask->pages[i].tag;
		memset(probe.sources->pages[i].bits, 0, sizeof(mask->pages[i].bits));
	}
	for (GgcFactorNode *n = input->head; n != stop; n = n->next)
	{
		uint64 key = (uint64) n->endpoint;
		uint64 *word = vertex_mask_word(probe.sources, key, false);
		if (unlikely(!word))
		{
			/* Never rely on a source key being in the bitmap's domain. */
			pfree(probe.sources);
			return false;
		}
		*word |= UINT64CONST(1) << (key & 63);
	}

	/* Enumerating set bits produces a sorted probe stream for an ascending
	 * vertex scan. Handle descending indexes and arbitrary page order too. */
	int64 *keys = (int64 *) factor_alloc(state, (Size) Max(count, 1U) * sizeof(int64), false);
	uint32 pos = 0;
	bool sorted = true;
	for (uint32 i = 0; i < mask->used; ++i)
	{
		GgcVertexPage *page = &mask->pages[i];
		for (uint32 j = 0; j < lengthof(page->bits); ++j)
		{
			for (uint64 bits = page->bits[j]; bits; bits &= bits - 1)
			{
				int64 key = (int64) ((page->tag << 12) | ((uint64) j << 6) |
									  (uint64) __builtin_ctzll(bits));
				if (pos && key < keys[pos - 1])
					sorted = false;
				keys[pos++] = key;
			}
		}
	}
	Assert(pos == count);
	if (!sorted)
		graph_radix_sort_int64(keys, count);

	AttrNumber source = stage->plan.direction == GGC_OUT ?
		stage->plan.source_attnum : stage->plan.destination_attnum;
	AttrNumber target = stage->plan.direction == GGC_OUT ?
		stage->plan.destination_attnum : stage->plan.source_attnum;
	uint64 *slots = NULL;
	uint64 examined = 0;
	uint32 hits = 0;
	uint32 resolved = 0;
	bool done = !count;
	probe.found = (bool *) factor_alloc(state, Max(count, 1U) * sizeof(bool), true);
	if (count && adj)
	{
		Relation index = index_open(stage->index_relid, NoLock);
		int dir = index->rd_index->indkey.values[0] == target ? 0 : 1;
		slots = (uint64 *) factor_alloc(state, count * sizeof(uint64), false);
		/* Sorted probes use the AM's directory leaf cursor and validated
		 * slot cache without performing an independent hash lookup per key. */
		done = GraphAdjBatchExists(index, state->startup_snapshot, stage->build_generation,
			dir, keys, count, NULL, probe.found, slots, adj_pull_contains, probe.sources, &examined);
		index_close(index, NoLock);
	}
	else if (count)
		done = ubt_pull_frontier(state, stage, target, source, keys, count, &probe, &examined);

	/* On refusal nothing in the original frontier or target mask changed. */
	if (done)
	{
		factor_charge(state, examined);
		for (uint32 i = 0; i < count; ++i)
		{
			if (slots && slots[i])
				++resolved;
			if (!probe.found[i])
				continue;
			++hits;
			uint64 key = (uint64) keys[i];
			uint64 *word = vertex_mask_word(mask, key, false);
			Assert(word && (*word & (UINT64CONST(1) << (key & 63))));
			*word &= ~(UINT64CONST(1) << (key & 63));
			factor_node_masked_append(state, output, keys[i]);
			if (slots && !state->final_masked_layer)
				*factor_adj_slot(output->last) = slots[i];
		}
		GgcFixedStageInstrumentation *si = &state->stage_instrumentation[depth];
		si->executions++;
		si->input_bindings += parents;
		si->batch.parent_bindings += parents;
		si->batch.endpoint_requests += count;
		si->batch.endpoint_batches += (count != 0);
		si->edge_array_batches += (count != 0);
		si->edge_index_only += examined;
		si->batch.candidates_received += examined;
		si->batch.restored_bindings += hits;
		if (adj)
		{
			si->batch.provider_slot_dereferences += resolved;
			si->batch.provider_directory_lookups += count;
			si->batch.provider_physical_candidates += examined;
		}
		state->batched_edges += examined;
	}
	if (slots)
		pfree(slots);
	pfree(probe.found);
	pfree(keys);
	pfree(probe.sources);
	return done;
}

/* Dense push only needs one bit per target until the entire layer is
 * complete. Repeated edges can unconditionally clear that bit. Defer all
 * output allocation and linked-list work until AM page locks are gone.
 * A missing/invisible key cannot create a bit, including dangling edges. */
static inline void
mark_frontier_key(GgcVertexMask *mask, uint64 key)
{
	uint64 *word = vertex_mask_word(mask, key, false);
	if (word)
		*word &= ~(UINT64CONST(1) << (key & 63));
}

static bool
adj_mark_frontier(int64 key, void *arg)
{
	mark_frontier_key((GgcVertexMask *) arg, (uint64) key);
	/* Do not terminate the adjacency scan at the first match. */
	return false;
}

static void
ubt_mark_frontier(uint32 ki, int64 key, int64 unused, ItemPointer tid, void *arg)
{
	(void) ki;
	(void) unused;
	(void) tid;
	mark_frontier_key((GgcVertexMask *) arg, (uint64) key);
}

static void
ubt_mark_slice(uint32 ki, const char *entries, uint16 nitems, uint16 entry_size,
			   int16 key_offset, int16 unused, void *arg)
{
	GgcVertexMask *mask = (GgcVertexMask *) arg;

	(void) ki;
	(void) unused;
	if (mask->fold_shift)
	{
		for (uint16 i = 0; i < nitems; ++i, entries += entry_size)
		{
			uint64 key;
			memcpy(&key, entries + key_offset, sizeof(key));
			uint64 *word = folded_mask_word(mask, key);
			if (likely(word != NULL))
				*word &= ~(UINT64CONST(1) << (key & 63));
		}
		return;
	}
	for (uint16 i = 0; i < nitems; ++i, entries += entry_size)
	{
		uint64 key;
		memcpy(&key, entries + key_offset, sizeof(key));
		mark_frontier_key(mask, key);
	}
}

static void
materialize_frontier_bits(GgcFixedState *state, GgcFactorLayer *output,
						  const GgcVertexMask *visible, const GgcVertexMask *remaining)
{
	Assert(visible->used == remaining->used);
	for (uint32 i = 0; i < visible->used; ++i)
	{
		CHECK_FOR_INTERRUPTS();
		const GgcVertexPage *page = &visible->pages[i];
		Assert(page->tag == remaining->pages[i].tag);
		for (uint32 j = 0; j < lengthof(page->bits); ++j)
		{
			uint64 bits = page->bits[j] & ~remaining->pages[i].bits[j];
			for (; bits; bits &= bits - 1)
				factor_node_masked_append(state, output, (int64) ((page->tag << 12) |
					((uint64) j << 6) | (uint64) __builtin_ctzll(bits)));
		}
	}
}

/* An immutable template and its fresh copy have identical page order.
 * The caller excludes cumulative, ordered and path-multiplicity execution.
 * Keep the sparse path for small batches and tight memory/work budgets. */
static bool
push_frontier_bits(GgcFixedState *state, uint32 depth, GgcFactorLayer *input,
				   GgcFactorLayer *output, GgcVertexMask *visible, GgcVertexMask *mask)
{
	GgcOwnedFixedStage *stage = &state->stages[depth];
	uint32 count = input->nodes;
	bool adj = state->compact_adj;

	if (count < 1024 || !state->endpoint_pipeline || !state->edge_index_only ||
		!state->edge_probe_batch || state->options.batch_budget.preserve_order ||
		state->options.batch_options.first_row ||
		state->options.max_expanded_edges != PG_UINT64_MAX ||
		state->options.max_path_bindings != PG_UINT64_MAX ||
		stage->plan.payload_attnum != InvalidAttrNumber ||
		state->factor_peak > state->factor_capacity / 2 ||
		(Size) count * 32 > state->factor_capacity / 4 ||
		!execution_scope_matches(state) || state->startup_snapshot->regd_count == 0 ||
		state->startup_snapshot->curcid != state->startup_command_id ||
		IsolationIsSerializable() ||
		(adj ? !stage->adj_meet_cover :
		 (!btree_value_provider(stage->provider) || !stage->array_index_eligible ||
		  !stage->cover_index[0] || !stage->cover_index[1] ||
		  stage->cover_offset[0] < 0 || !stage->cover_int8[0])))
		return false;
	Assert(!output->nodes && visible != mask);
	revalidate_selected_stage(state, stage, depth);
	int64 *keys = (int64 *) factor_alloc(state, (Size) count * sizeof(int64), false);
	uint32 pos = 0;
	bool sorted = true;
	for (GgcFactorNode *n = input->head; n; n = n->next)
	{
		if (pos && n->endpoint < keys[pos - 1])
			sorted = false;
		keys[pos++] = n->endpoint;
	}
	Assert(pos == count);
	if (!sorted)
		graph_radix_sort_int64(keys, count);

	bool done;
	uint64 examined = 0;
	uint32 resolved = 0;
	if (adj)
	{
		Relation index = index_open(stage->index_relid, NoLock);
		AttrNumber source = stage->plan.direction == GGC_OUT ?
			stage->plan.source_attnum : stage->plan.destination_attnum;
		int dir = index->rd_index->indkey.values[0] == source ? 0 : 1;
		bool *found = (bool *) factor_alloc(state, (Size) count * sizeof(bool), false);
		uint64 *slots = (uint64 *) factor_alloc(state, (Size) count * sizeof(uint64), false);

		/* Resolve the sorted keys together. Do not carry a slot reference
		 * past a reordered frontier without its matching endpoint. */
		done = GraphAdjBatchExists(index, state->startup_snapshot, stage->build_generation,
			dir, keys, count, NULL, found, slots, adj_mark_frontier, mask, &examined);
		index_close(index, NoLock);
		if (done)
			for (uint32 i = 0; i < count; ++i)
				resolved += (slots[i] != 0);
		pfree(slots);
		pfree(found);
	}
	else
	{
		GgcMeetCoverScan *mc = meet_cover_prepare_scan(state, depth);
		done = RelationIsUstoreFormat(mc->edge_rel) && RelationIsUBTree(mc->index_rel) &&
			UBTreeGraphBatchExpand(mc->scan, keys, count, stage->cover_offset[0], true,
				-1, false, true, stage->cover_index[1], ubt_mark_frontier, mask,
				&examined, NULL, ubt_mark_slice);
	}
	pfree(keys);
	if (!done)
	{
		/* A future AM may decline after issuing partial callbacks. */
		Size bytes = offsetof(GgcVertexMask, pages) + (Size) visible->used * sizeof(GgcVertexPage);
		memcpy(mask, visible, bytes);
		return false;
	}
	factor_charge(state, examined);
	materialize_frontier_bits(state, output, visible, mask);
	GgcFixedStageInstrumentation *si = &state->stage_instrumentation[depth];
	si->executions++;
	si->input_bindings += count;
	si->batch.parent_bindings += count;
	si->batch.endpoint_requests += count;
	si->batch.endpoint_batches++;
	si->edge_array_batches++;
	si->edge_index_only += examined;
	si->batch.candidates_received += examined;
	si->batch.restored_bindings += output->nodes;
	if (adj)
	{
		si->batch.provider_directory_lookups += count;
		si->batch.provider_slot_dereferences += resolved;
		si->batch.provider_physical_candidates += examined;
	}
	state->batched_edges += examined;
	return true;
}

/* Exact two-sided change propagation for unordered, repeated DISTINCT WALK.
 * Let R be the same visible, directed one-hop relation on each layer.
 * Given A, B=R(A), compute R(B) as follows:
 *   1. Start with B and temporarily remove R(A - B).
 *   2. Insert R(B - A).
 *   3. For every still-removed target, test if it has any predecessor in B.
 * A target that never lost a predecessor cannot disappear. Only the changed
 * sources and the ambiguous targets require index access. In particular we
 * never infer convergence from cardinalities, even on cycles or DAGs.
 *
 * All three "remaining" masks use one immutable visibility template and have
 * the same page numbering. A cleared visible bit denotes a frontier member.
 * An AM refusal leaves the execution masks and output layer unchanged. */
typedef struct GgcChangeProbe
{
	GgcVertexMask *remaining;
	GgcVertexMask *visible;
	bool		remove;
} GgcChangeProbe;

/* AM callbacks run with page locks held. Never allocate or fetch here. */
static bool
change_target(int64 key, void *arg)
{
	GgcChangeProbe *p = (GgcChangeProbe *) arg;
	uint64 *word = vertex_mask_word(p->remaining, (uint64) key, false);
	uint64 bit = UINT64CONST(1) << ((uint64) key & 63);

	if (word)
	{
		if (!p->remove)
			*word &= ~bit;
		else if (pull_contains(p->visible, key))
			*word |= bit;
	}
	/* The adjacency existence API must visit every visible neighbor. */
	return false;
}

static void
ubt_change_target(uint32 ki, int64 key, int64 unused, ItemPointer tid, void *arg)
{
	(void) ki;
	(void) unused;
	(void) tid;
	(void) change_target(key, arg);
}

/* Enumerate left AND NOT right, returning limit + 1 when not selective.
 * Each change batch must be sorted independently for the AM leaf cursor. */
static uint32
changed_keys(GgcVertexMask *left, GgcVertexMask *right, int64 *keys, uint32 limit)
{
	uint32 n = 0;
	bool sorted = true;

	for (uint32 i = 0; i < left->used; ++i)
	{
		CHECK_FOR_INTERRUPTS();
		GgcVertexPage *page = &left->pages[i];
		for (uint32 j = 0; j < lengthof(page->bits); ++j)
		{
			uint64 delta = page->bits[j] & ~right->pages[i].bits[j];
			for (; delta; delta &= delta - 1)
			{
				if (n == limit)
					return n + 1;
				int64 key = (int64) ((page->tag << 12) | ((uint64) j << 6) |
					(uint64) __builtin_ctzll(delta));
				if (n && key < keys[n - 1])
					sorted = false;
				keys[n++] = key;
			}
		}
	}
	if (!sorted)
		graph_radix_sort_int64(keys, n);
	return n;
}

static bool
expand_frontier_changes(GgcFixedState *state, uint32 depth, GgcFactorLayer *input,
						GgcFactorLayer *output, GgcVertexMask *previous,
						GgcVertexMask *current, GgcVertexMask *visible)
{
	GgcOwnedFixedStage *stage = &state->stages[depth];
	bool adj = state->compact_adj;
	if (input->nodes < 2048 || !state->endpoint_pipeline ||
		!state->edge_index_only || !state->edge_probe_batch ||
		state->options.batch_budget.preserve_order || state->options.batch_options.first_row ||
		state->options.max_expanded_edges != PG_UINT64_MAX ||
		state->options.max_path_bindings != PG_UINT64_MAX ||
		stage->plan.payload_attnum != InvalidAttrNumber ||
		state->factor_peak > state->factor_capacity / 2 ||
		!execution_scope_matches(state) || state->startup_snapshot->regd_count == 0 ||
		state->startup_snapshot->curcid != state->startup_command_id ||
		IsolationIsSerializable() ||
		(adj ? !stage->adj_meet_cover :
		 (!btree_value_provider(stage->provider) || !stage->array_index_eligible ||
		  !stage->cover_index[0] || !stage->cover_index[1] ||
		  stage->cover_offset[0] < 0 || !stage->cover_int8[0])))
		return false;

	Size bytes = offsetof(GgcVertexMask, pages) + (Size) visible->used * sizeof(GgcVertexPage);
	uint32 limit = input->nodes / 4;
	if (bytes * 2 + (Size) limit * 24 > state->factor_capacity / 8)
		return false;

	int64 *keys = (int64 *) factor_alloc(state, limit * sizeof(int64), false);
	uint32 removed = changed_keys(current, previous, keys, limit);
	uint32 added = removed > limit ? 0 :
		changed_keys(previous, current, keys + removed, limit - removed);
	if (removed + added > limit)
	{
		pfree(keys);
		return false;
	}
	revalidate_selected_stage(state, stage, depth);
	AttrNumber source = stage->plan.direction == GGC_OUT ?
		stage->plan.source_attnum : stage->plan.destination_attnum;
	AttrNumber target = stage->plan.direction == GGC_OUT ?
		stage->plan.destination_attnum : stage->plan.source_attnum;
	uint64 examined = 0;
	bool done = true;
	GgcChangeProbe delta;
	delta.visible = visible;
	delta.remaining = (GgcVertexMask *) factor_alloc(state, bytes, false);
	memcpy(delta.remaining, current, bytes);
	bool *found = (bool *) factor_alloc(state, limit * sizeof(bool), true);
	uint64 *slots = adj ? (uint64 *) factor_alloc(state, limit * sizeof(uint64), false) : NULL;
	Relation index = adj ? index_open(stage->index_relid, NoLock) : NULL;
	int dir = adj && index->rd_index->indkey.values[0] == source ? 0 : 1;
	uint32 batches = 0;

	for (uint32 pass = 0; done && pass < 2; ++pass)
	{
		uint32 n = pass ? added : removed;
		if (!n)
			continue;
		int64 *batch = keys + (pass ? removed : 0);
		delta.remove = !pass;
		++batches;
		if (adj)
			done = GraphAdjBatchExists(index, state->startup_snapshot, stage->build_generation,
				dir, batch, n, NULL, found, slots, change_target, &delta, &examined);
		else
		{
			GgcMeetCoverScan *mc = meet_cover_prepare_scan(state, depth);
			done = RelationIsUstoreFormat(mc->edge_rel) && RelationIsUBTree(mc->index_rel) &&
				UBTreeGraphBatchExpand(mc->scan, batch, n, stage->cover_offset[0], true,
					-1, false, true, stage->cover_index[1], ubt_change_target, &delta,
					&examined, NULL, NULL);
		}
	}

	uint32 pending = done ? changed_keys(delta.remaining, current, keys, limit) : 0;
	if (pending > limit)
		done = false;
	if (done && pending)
	{
		++batches;
		GgcPullProbe probe;
		probe.sources = (GgcVertexMask *) factor_alloc(state, bytes, false);
		memcpy(probe.sources, visible, bytes);
		for (uint32 i = 0; i < visible->used; ++i)
			for (uint32 j = 0; j < lengthof(visible->pages[i].bits); ++j)
				probe.sources->pages[i].bits[j] &= ~current->pages[i].bits[j];
		probe.found = found;
		if (adj)
			done = GraphAdjBatchExists(index, state->startup_snapshot, stage->build_generation,
				1 - dir, keys, pending, NULL, found, slots, adj_pull_contains, probe.sources, &examined);
		else
			done = ubt_pull_frontier(state, stage, target, source, keys, pending, &probe, &examined);
		if (done)
			for (uint32 i = 0; i < pending; ++i)
				if (found[i])
					*vertex_mask_word(delta.remaining, (uint64) keys[i], false) &=
						~(UINT64CONST(1) << ((uint64) keys[i] & 63));
		pfree(probe.sources);
	}
	if (adj)
	{
		index_close(index, NoLock);
		pfree(slots);
	}
	pfree(found);
	pfree(keys);
	if (done)
	{
		factor_charge(state, examined);
		/* Do not assume a cached ADJ handle survives a change of parent.
		 * A zero slot is resolved by the AM on the next ordinary expansion. */
		materialize_frontier_bits(state, output, visible, delta.remaining);
		memcpy(visible, delta.remaining, bytes);
		GgcFixedStageInstrumentation *si = &state->stage_instrumentation[depth];
		si->executions++;
		si->input_bindings += input->nodes;
		si->batch.parent_bindings += input->nodes;
		si->batch.endpoint_requests += removed + added + pending;
		si->batch.endpoint_batches += batches;
		si->edge_array_batches += batches;
		si->edge_index_only += examined;
		si->batch.candidates_received += examined;
		si->batch.restored_bindings += output->nodes;
		if (adj)
		{
			si->batch.provider_directory_lookups += removed + added + pending;
			si->batch.provider_physical_candidates += examined;
		}
		state->batched_edges += examined;
		state->delta_expansions++;
	}
	pfree(delta.remaining);
	return done;
}

/* A terminal DISTINCT projection never consumes edge handles. A small
 * adjacency can be collected in a bounded key array, checked against the
 * vertex index as one sorted batch, and delivered without constructing an
 * AM cursor, restore queue or per-neighbor handle. */
typedef struct GgcTerminalKeys
{
	uint32 count;
	uint32 limit;
	int64 keys[GGC_ENDPOINT_CHUNK_MAX];
} GgcTerminalKeys;

static bool
collect_terminal_key(int64 key, void *arg)
{
	GgcTerminalKeys *batch = (GgcTerminalKeys *) arg;

	if (batch->count == batch->limit)
		return true;
	batch->keys[batch->count++] = key;
	return false;
}

static bool
try_terminal_adjacency(GgcFixedState *state, GgcFactorLayer *output)
{
	GgcOwnedFixedStage *stage = &state->stages[0];
	GgcOwnedFixedStage *owner = stage->vertex_owner;

	if (!stage->adj_meet_cover || !owner || !owner->vertex_index_only ||
		!state->endpoint_pipeline || !state->edge_index_only ||
		!state->vertex_probe_batch || !state->edge_probe_batch ||
		state->options.batch_options.first_row || state->options.batch_budget.preserve_order ||
		state->options.max_expanded_edges != PG_UINT64_MAX ||
		state->options.max_path_bindings != PG_UINT64_MAX ||
		!IsMVCCSnapshot(state->startup_snapshot) || IsolationIsSerializable() ||
		!execution_scope_matches(state) || state->startup_snapshot->regd_count == 0 ||
		state->startup_snapshot->curcid != state->startup_command_id ||
		!RelationIsUstoreFormat(owner->vertex_relation) ||
		!RelationIsUBTree(owner->vertex_index) || owner->vertex_index->rd_opcintype[0] != INT8OID)
		return false;

	GgcTerminalKeys batch;
	batch.count = 0;
	batch.limit = Min((uint32) GGC_ENDPOINT_CHUNK_MAX, state->options.batch_budget.max_candidates);
	batch.limit = Min(batch.limit, (uint32) (state->options.batch_budget.max_candidate_bytes / sizeof(int64)));
	if (!batch.limit)
		return false;
	revalidate_selected_stage(state, stage, 0);
	Relation index = index_open(stage->index_relid, NoLock);
	AttrNumber source = stage->plan.direction == GGC_OUT ?
		stage->plan.source_attnum : stage->plan.destination_attnum;
	int dir = index->rd_index->indkey.values[0] == source ? 0 : 1;
	bool overflow = false;
	uint64 examined = 0;
	uint64 slot = 0;
	bool done = GraphAdjBatchExists(index, state->startup_snapshot, stage->build_generation,
		dir, &state->endpoint_anchor, 1, NULL, &overflow, &slot, collect_terminal_key, &batch, &examined);
	index_close(index, NoLock);
	/* No keys escaped. A wide vertex restarts with the streaming reader. */
	if (!done || overflow)
		return false;

	factor_charge(state, examined);
	if (batch.count)
	{
		GgcMeetKeyMult probes[GGC_ENDPOINT_CHUNK_MAX];
		bool visible[GGC_ENDPOINT_CHUNK_MAX];
		uint32 unique = 0;
		graph_radix_sort_int64(batch.keys, batch.count);
		for (uint32 i = 0; i < batch.count; ++i)
			if (!i || batch.keys[i] != batch.keys[i - 1])
			{
				probes[unique].key = batch.keys[i];
				probes[unique++].mult = 1;
			}
		for (uint32 i = 0; i < unique;)
		{
			uint32 n = Min(unique - i, state->vertex_batch_limit);
			meet_cover_check_vertices_batch(state, 0, probes + i, n, visible + i);
			i += n;
		}
		for (uint32 i = 0; i < unique; ++i)
			if (visible[i])
				factor_node_masked_append(state, output, probes[i].key);
	}

	GgcFixedStageInstrumentation *si = &state->stage_instrumentation[0];
	si->executions++;
	si->input_bindings++;
	si->output_bindings += output->nodes;
	si->batch.parent_bindings++;
	si->batch.endpoint_requests++;
	si->batch.endpoint_batches++;
	si->batch.provider_directory_lookups++;
	si->batch.provider_slot_dereferences += (slot != 0);
	si->batch.provider_physical_candidates += examined;
	si->batch.candidates_received += examined;
	si->batch.restored_bindings += output->nodes;
	si->edge_index_only += examined;
	si->endpoint_chunks += (batch.count != 0);
	si->chunk_rows += batch.count;
	si->direct_calls++;
	stage->direct_index_batches++;
	state->batched_edges += examined;
	return true;
}

/* One independent anchor at a time. Reuse the qualified Provider/TableAM
 * readers and stable-handle validation, but never create incoming arcs or
 * multiply prefix counts. A later layer may revisit an endpoint. Only the
 * containment proof in endpoint_begin_delta permits cross-depth reuse.
 * Only the input and output frontier survive a depth transition.  Bag/DAG
 * execution does not use this reclamation: its incoming arcs require history. */
static bool
endpoint_set_next(GgcFixedState *state, int64 *anchor, int64 *endpoint)
{
	for (;;)
	{
		TupleTableSlot *slot;
		bool isnull;
		Datum value;
		GgcPendingVertex *pending = NULL;
		GgcFactorLayer *accum = NULL;
		GgcVertexMask *mask = NULL;
		GgcVertexMask *mask_template = NULL;
		GgcVertexMask *prior_remaining = NULL;
		GgcVertexMask *current_remaining = NULL;
		GgcOwnedFixedStage *mask_template_owner = NULL;
		bool		mask_failed = false;
		GgcFactorNode *stop = NULL;
		bool		repeated;
		int64 *chunk = NULL;
		uint64 *adj_slots = NULL;
		uint32 chunk_capacity = Min(GGC_ENDPOINT_CHUNK_MAX,
			state->options.batch_budget.max_candidates);

		CHECK_FOR_INTERRUPTS();
		if (state->factor_cursor)
		{
			*anchor = state->endpoint_anchor;
			*endpoint = state->factor_cursor->endpoint;
			state->factor_cursor = state->factor_cursor->next;
			state->instrumentation.output_bindings++;
			return true;
		}
		if (state->finished)
			return false;
		/* Readers may retain parent pointers until End. Close before reusing
		 * the arena, also on an empty final layer or the next anchor. */
		finish_active_batch(state);
		finish_direct_reader(state);
		slot = ExecProcNode(state->anchor_plan);
		if (TupIsNull(slot))
		{
			state->finished = true;
			return false;
		}
		value = slot_getattr(slot, state->options.anchor_attnum, &isnull);
		if (isnull)
			ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
							errmsg("fixed graph anchor endpoint is null")));
		state->endpoint_anchor = GgcIntegerKeyValue(value,
			TupleDescAttr(slot->tts_tupleDescriptor, state->options.anchor_attnum - 1)->atttypid);
		MemoryContextReset(state->endpoint_context);
		state->factor_used = 0;
		state->factor_parent_capacity = state->factor_parent_count = 0;
		state->factor_parents = NULL;
		state->factor_parent_nodes = NULL;
		state->pending_order = NULL;
		state->factor_layers = (GgcFactorLayer *) factor_alloc(state,
			mul_size(sizeof(GgcFactorLayer), 2), true);
		if (state->stage_count == 1 && state->compact_adj && state->vertex_batch_limit &&
			try_terminal_adjacency(state, &state->factor_layers[1]))
		{
			state->instrumentation.anchor_batches++;
			state->instrumentation.anchor_bindings++;
			state->instrumentation.peak_frontier_bindings = 1;
			state->factor_cursor = state->factor_layers[1].head;
			continue;
		}
		if (state->vertex_probe_batch)
		{
			pending = (GgcPendingVertex *) factor_alloc(state,
				state->vertex_batch_limit * sizeof(GgcPendingVertex), false);
			if (state->vertex_pointer_sort && state->vertex_batch_limit > 1)
				state->pending_order = (GgcPendingVertex **) factor_alloc(state,
					state->vertex_batch_limit * sizeof(*state->pending_order), false);
		}
		(void) factor_node(state, &state->factor_layers[0], state->endpoint_anchor);
		/* Startup reuse verifies identical edge, direction, keys, vertex
		 * check, index generation and snapshot. Endpoint-set admission
		 * already excludes filters, binding constraints and ordered bags. */
		repeated = state->stage_count >= 3 &&
			IsMVCCSnapshot(state->startup_snapshot) &&
			state->startup_metadata_reuses == state->stage_count - 1 &&
			((!state->factor_handles && btree_value_provider(state->stages[0].provider)) ||
			 (state->stages[0].provider == GetGgcGraphAdjProvider() &&
			  !IsolationIsSerializable()));
		state->instrumentation.anchor_batches++;
		state->instrumentation.anchor_bindings++;
		for (uint32 depth = 0; depth < state->stage_count; depth++)
		{
			GgcFactorLayer *input = accum ? accum : &state->factor_layers[depth % 2];
			GgcFactorLayer *output = accum ? accum : &state->factor_layers[(depth + 1) % 2];
			GgcFactorNode *oldlast = accum ? accum->last : NULL;
			uint32 initial_nodes = output->nodes;
			bool template_copy = false;
			uint32 pending_count = 0;

			/* Only a proven growing frontier keeps its consumed bits.
			 * Otherwise each depth starts with a fresh membership set, reusing
			 * the same-snapshot read-only template for the same vertex owner. */
			if (!accum && repeated && !mask_failed)
			{
				GgcOwnedFixedStage *vowner = state->stages[depth].vertex_owner;
				if (mask_template != NULL && mask_template_owner == vowner &&
					input->nodes >= 1024 && state->factor_peak <= state->factor_capacity / 2)
				{
					Size used_sz = offsetof(GgcVertexMask, pages) +
						(Size) mask_template->used * sizeof(GgcVertexPage);
					mask = (GgcVertexMask *) factor_alloc(state, used_sz, false);
					memcpy(mask, mask_template, used_sz);
					template_copy = true;
				}
				else
				{
					mask = build_vertex_mask(state, depth, input->nodes, &mask_failed);
					if (mask != NULL && mask_template == NULL &&
						depth + 1 < state->stage_count &&
						state->factor_peak <= state->factor_capacity / 2)
					{
						Size used_sz = offsetof(GgcVertexMask, pages) +
							(Size) mask->used * sizeof(GgcVertexPage);
						mask_template = (GgcVertexMask *) factor_alloc(state, used_sz, false);
						memcpy(mask_template, mask, used_sz);
						mask_template_owner = vowner;
						/* The fresh mask and its unmodified template are
						 * identical regardless of which one was copied. */
						template_copy = true;
					}
				}
			}
			state->final_masked_layer = depth + 1 == state->stage_count;
			state->instrumentation.peak_frontier_bindings = Max(
				state->instrumentation.peak_frontier_bindings,
				input->nodes);

			/*
			 * Fast general-purpose UBTree covering batch expansion for the entire
			 * hop frontier in one pass (adaptive sequential leaf sweep / L1 route
			 * cache / zero-copy posting extraction). Falls back cleanly for PCR,
			 * read-write transactions, non-int8 keys, or non-covering indexes.
			 */
			bool		hop_fast_done = template_copy && prior_remaining && current_remaining &&
				expand_frontier_changes(state, depth, input, output, prior_remaining,
					current_remaining, mask);
			if (!hop_fast_done && repeated && mask)
				hop_fast_done = pull_dense_frontier(state, depth, input, output, stop, mask);
			if (!hop_fast_done && template_copy && !accum && !stop)
				hop_fast_done = push_frontier_bits(state, depth, input, output, mask_template, mask);
			if (!hop_fast_done)
			{
				const GgcOwnedFixedStage *st = &state->stages[depth];
				if (state->endpoint_pipeline && state->edge_index_only &&
					!state->factor_handles && !state->options.batch_budget.preserve_order &&
					!state->options.batch_options.first_row &&
					btree_value_provider(st->provider) &&
					st->array_index_eligible &&
					st->cover_index[0] && st->cover_index[1] &&
					st->cover_offset[0] >= 0 && st->cover_int8[0] &&
					input->head != stop)
				{
					uint32 pcount = input->nodes;
					if (stop)
					{
						pcount = 0;
						for (GgcFactorNode *n = input->head; n != stop; n = n->next)
							pcount++;
					}
					if (pcount > 0)
					{
						GgcMeetCoverScan *mc = meet_cover_prepare_scan(state, depth);
						if (RelationIsUstoreFormat(mc->edge_rel) && RelationIsUBTree(mc->index_rel))
						{
							MemoryContext old_ctx = MemoryContextSwitchTo(mc->batch_ctx);
							int64 *pkeys = (int64 *) palloc(sizeof(int64) * pcount);
							uint32 idx = 0;
							bool sorted = true;
							for (GgcFactorNode *n = input->head; n != stop; n = n->next)
							{
								int64 k = n->endpoint;
								if (idx > 0 && k < pkeys[idx - 1])
									sorted = false;
								pkeys[idx++] = k;
							}
							if (!sorted)
								graph_radix_sort_int64(pkeys, pcount);
							MemoryContextSwitchTo(old_ctx);

							GgcEndpointBatchCtx ectx;
							ectx.state = state;
							ectx.depth = depth;
							ectx.input = input;
							ectx.output = output;
							ectx.mask_ptr = &mask;
							ectx.mask_failed_ptr = &mask_failed;
							ectx.midhop_mask_attempted = false;
							ectx.pending = pending;
							ectx.pending_count = &pending_count;
							ectx.edges = 0;
							ectx.charge_pending = 0;

							uint64 io_cnt = 0;
							if (UBTreeGraphBatchExpand(mc->scan, pkeys, pcount,
									st->cover_offset[0], st->cover_int8[0], -1, false,
									true, st->cover_index[1], ubt_endpoint_emit, &ectx,
									&io_cnt, NULL, ubt_endpoint_emit_slice))
							{
								if (ectx.charge_pending > 0)
									factor_charge(state, ectx.charge_pending);
								GgcFixedStageInstrumentation *si = &state->stage_instrumentation[depth];
								si->executions++;
								si->input_bindings += pcount;
								si->batch.parent_bindings += pcount;
								si->batch.endpoint_requests += pcount;
								si->batch.endpoint_batches++;
								si->edge_array_batches++;
								si->edge_index_only += io_cnt;
								si->batch.candidates_received += io_cnt;
								si->batch.restored_bindings += io_cnt;
								state->batched_edges += io_cnt;
								hop_fast_done = true;
							}
							MemoryContextReset(mc->batch_ctx);
						}
					}
				}
			}

			/* UBTree consumes a sorted array directly. Do not also sort and
			 * relink its entire parent list. */
			if (!hop_fast_done && mask)
				order_masked_parents(state, input, stop);
			for (GgcFactorNode *cursor = hop_fast_done ? stop : input->head; cursor != stop;)
			{
				GgcFactorRow row;

				cursor = factor_start_batch(state, depth, cursor, stop);
				if (state->endpoint_pipeline && state->direct &&
					(state->direct->adj_endpoints ||
					 ((state->direct->multi_key || state->direct->cover_eligible) &&
					  btree_value_provider(state->direct->provider))))
				{
					uint32 count;
					bool adj = state->direct->adj_endpoints;
					GgcEndpointHandleV2 handle;

					if (!chunk)
						chunk = (int64 *) factor_alloc(state, chunk_capacity * sizeof(int64), false);
					if (adj)
					{
						if (!adj_slots)
							adj_slots = (uint64 *) factor_alloc(state, chunk_capacity * sizeof(uint64), false);
						handle.provider = state->direct->provider->identity;
						handle.index_relid = state->direct->request.index_relid;
						handle.build_generation = handle.slot_generation = state->direct->request.build_generation;
						handle.endpoint_domain = state->direct->request.endpoint_domain;
						handle.origin = GGC_HANDLE_PERSISTED_ADJACENCY;
					}
					while ((count = adj ? read_adj_chunk(state, chunk, adj_slots, chunk_capacity) :
							read_direct_rows(state, &row, chunk, chunk_capacity)))
					{
						if (unlikely(!mask && !mask_failed && depth > 0 &&
									 output->nodes >= 512 && (!state->factor_handles || adj) &&
									 IsMVCCSnapshot(state->startup_snapshot) &&
									 !IsolationIsSerializable()))
						{
							flush_pending_vertices(state, depth, output, pending, pending_count);
							pending_count = 0;
							mask = build_vertex_mask(state, depth, Max(input->nodes, 2048U), &mask_failed);
							if (mask != NULL)
							{
								for (GgcFactorNode *n = output->head; n; n = n->next)
								{
									uint64 *w = vertex_mask_word(mask, (uint64) n->endpoint, false);
									if (w)
										*w &= ~(UINT64CONST(1) << ((uint64) n->endpoint & 63));
								}
							}
						}
						if (adj)
						{
							for (uint32 i = 0; i < count; i++)
							{
								handle.slot_id = adj_slots[i];
								const GgcEndpointHandleV2 *h = handle.slot_id ? &handle : NULL;
								if (mask)
									admit_masked_key(state, output, mask, chunk[i], h);
								else
									consume_endpoint_key(state, depth, output, pending,
										&pending_count, chunk[i], h);
							}
						}
						else if (mask)
						{
							for (uint32 i = 0; i < count; i++)
								admit_masked_key(state, output, mask, chunk[i]);
						}
						else
						{
							for (uint32 i = 0; i < count; i++)
								consume_endpoint_key(state, depth, output, pending,
													 &pending_count, chunk[i], NULL);
						}
					}
					continue;
				}
				while (factor_read_row(state, &row))
				{
					CHECK_FOR_INTERRUPTS();
					/* Charge visible physical candidates, including duplicates;
					 * endpoint-set execution has no logical path multiplicity. */
					factor_charge(state, 1);
					(void) factor_row_attr(&row,
						state->stages[depth].plan.edge_identity_attnum, &isnull);
					if (isnull)
						ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
										errmsg("visible graph edge has a null identity")));
					/* Only the endpoint-set route can discard multiplicity.
					 * A node already in this depth's output was checked under
					 * the same snapshot. Never cache across anchors/rescans or
					 * put an invisible vertex in the traversable frontier. */
					if (mask)
						admit_masked_key(state, output, mask, row.opposite, row.opposite_handle);
					else
						consume_endpoint_key(state, depth, output, pending, &pending_count,
											 row.opposite, row.opposite_handle);
				}
			}
			flush_pending_vertices(state, depth, output, pending, pending_count);
			/* A bitmap can also be acquired mid-hop. Its cleared bits are
			 * exactly the visible output, so restore them once to build the
			 * same-snapshot template instead of scanning the vertex index again. */
			if (!accum && repeated && mask && !mask_template &&
				depth + 1 < state->stage_count && state->factor_peak <= state->factor_capacity / 2)
			{
				Size bytes = offsetof(GgcVertexMask, pages) + (Size) mask->used * sizeof(GgcVertexPage);
				mask_template = (GgcVertexMask *) factor_alloc(state, bytes, false);
				memcpy(mask_template, mask, bytes);
				mask_template_owner = state->stages[depth].vertex_owner;
				for (GgcFactorNode *n = output->head; n; n = n->next)
				{
					uint64 key = (uint64) n->endpoint;
					uint64 *word = vertex_mask_word(mask_template, key, false);
					if (word)
						*word |= UINT64CONST(1) << (key & 63);
				}
			}
			/* Count unique additions, including successful visibility batches. */
			state->stage_instrumentation[depth].output_bindings +=
				output->nodes - initial_nodes;
			/* All candidates for this depth have been drained.  Readers own
			 * their key/handle copies, not the layer nodes.  Clear the private
			 * restoration pointers before deleting the old input context, while
			 * retaining the compatible IndexScanDesc for the next batch. */
			if (state->direct)
			{
				Assert(state->direct->eof && !state->direct->lease_active);
				state->direct->parent = state->direct->parent_end = NULL;
				if (state->direct->array_parents)
					memset(state->direct->array_parents, 0,
						state->direct->array_capacity * sizeof(GgcFactorNode *));
			}
			if (state->factor_parent_nodes)
				memset(state->factor_parent_nodes, 0,
					state->factor_parent_capacity * sizeof(GgcFactorNode *));
			state->factor_parent_count = 0;
			state->batch_view_count = state->batch_view_pos = 0;
			if (accum)
			{
				state->delta_expansions++;
				/* Rotate this round's appended suffix to the front. */
				stop = accum->head;
				if (oldlast->next)
				{
					accum->head = oldlast->next;
					oldlast->next = NULL;
					accum->last->next = stop;
					accum->last = oldlast;
				}
			}
			else
			{
				if (repeated && depth > 0 && depth + 1 < state->stage_count &&
					(mask && mask_template && mask_template_owner == state->stages[depth].vertex_owner ?
					 endpoint_bitmap_delta(input, output, &stop, mask_template, mask) :
					 endpoint_begin_delta(state, input, output, &stop)))
					accum = output;
				/* Only retain consecutive masks copied from the same immutable
				 * template. Never retain partial scans or cross a monotone run. */
				if (prior_remaining)
					pfree(prior_remaining);
				prior_remaining = NULL;
				if (!accum && template_copy && depth + 1 < state->stage_count &&
					output->nodes >= 2048 && state->factor_peak <= state->factor_capacity / 2)
				{
					prior_remaining = current_remaining;
					current_remaining = mask;
					mask = NULL;
				}
				else
				{
					if (current_remaining)
						pfree(current_remaining);
					current_remaining = NULL;
					if (!accum && mask)
					{
						pfree(mask);
						mask = NULL;
					}
				}
				if (input->context)
					MemoryContextDelete(input->context);
				memset(input, 0, sizeof(*input));
			}
			if (accum && stop == accum->head)
			{
				state->fixed_point_skips += state->stage_count - depth - 1;
				break;
			}
		}
		if (mask)
			pfree(mask);
		if (prior_remaining)
			pfree(prior_remaining);
		if (current_remaining)
			pfree(current_remaining);
		if (mask_template)
			pfree(mask_template);
		state->factor_cursor = accum ? accum->head :
			state->factor_layers[state->stage_count % 2].head;
		/* No pin/lease or borrowed heap slot is exposed to the scalar sink. */
		finish_active_batch(state);
		finish_direct_reader(state);
		finish_meet_cover_scan(state);
	}
}

bool
GgcFixedNextEndpoint(GgcFixedState *state, int64 *anchor, int64 *endpoint)
{
	bool found = false;
	MemoryContext caller = CurrentMemoryContext;

	if (!state || !state->endpoint_set || state->failed || !anchor || !endpoint)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid graph endpoint-set execution state")));
	/* All provider resources are closed before exposing the first row.
	 * Subsequent rows are private scalars, with no fallible reader work. */
	if (likely(state->factor_cursor != NULL))
	{
		CHECK_FOR_INTERRUPTS();
		*anchor = state->endpoint_anchor;
		*endpoint = state->factor_cursor->endpoint;
		state->factor_cursor = state->factor_cursor->next;
		state->instrumentation.output_bindings++;
		return true;
	}
	PG_TRY();
	{
		found = endpoint_set_next(state, anchor, endpoint);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(caller);
		finish_direct_reader(state);
		finish_meet_cover_scan(state);
		if (state->active_batch)
		{
			GgcBatchEnd(state->active_batch);
			state->active_batch = NULL;
		}
		state->failed = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	return found;
}

static bool
execution_scope_matches(const GgcFixedState *state)
{
	Oid			role;
	int			security_context;

	GetUserIdAndSecContext(&role, &security_context);
	return state->estate->es_snapshot == state->startup_snapshot &&
		GetCurrentCommandId(false) == state->startup_command_id &&
		role == state->startup_role &&
		security_context == state->startup_security_context;
}

static void
validate_execution_scope(GgcFixedState *state)
{
	if (!execution_scope_matches(state))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("fixed graph execution scope changed during rescan")));
}

static void
revalidate_selected_stage(GgcFixedState *state, GgcOwnedFixedStage *stage,
						  uint32 stage_index)
{
	GgcEndpointRequestV2 dummy = {0};
	GgcOpenRequestV2 request;
	GgcRejectReason reason = GGC_ACCEPT;

	initialize_access_request(state, &stage->plan, stage->index_relid,
		stage->build_generation, stage->endpoint_opfamily, &request);
	dummy.request_id = 1;
	dummy.key = Int64GetDatum(0);
	dummy.handle.origin = GGC_HANDLE_NONE;
	request.request_count = 1;
	request.requests = &dummy;
	if (!stage->provider->validate(&request, &reason))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("fixed graph provider changed after executor startup"),
				 errdetail("Stage %u rejected its immutable execution scope (%d).",
						   stage_index + 1, reason)));
}

GgcFixedState *
GgcFixedBegin(PlanState *anchor_plan, EState *estate,
			  const GgcFixedStagePlan *stages, uint32 stage_count,
			  const GgcFixedExecOptions *options)
{
	MemoryContext context;
	GgcFixedState *state;

	validate_options(anchor_plan, estate, stages, stage_count, options);
	context = AllocSetContextCreate(estate->es_query_cxt,
		"fixed graph execution", ALLOCSET_DEFAULT_SIZES);
	state = (GgcFixedState *) MemoryContextAllocZero(context, sizeof(*state));
	state->context = context;
	state->anchor_plan = anchor_plan;
	state->estate = estate;
	state->stage_count = stage_count;
	state->options = *options;
	state->binding_memory_limit = mul_size((Size) GRAPH_WORK_MEM, 1024);
	state->startup_snapshot = estate->es_snapshot;
	state->startup_command_id = GetCurrentCommandId(false);
	state->startup_resource_owner = t_thrd.utils_cxt.CurrentResourceOwner;
	state->timing = (estate->es_instrument & INSTRUMENT_TIMER) != 0;
	GetUserIdAndSecContext(&state->startup_role,
		&state->startup_security_context);
	state->arenas[0] = AllocSetContextCreate(context,
		"fixed graph frontier arena 0", ALLOCSET_DEFAULT_SIZES);
	state->arenas[1] = AllocSetContextCreate(context,
		"fixed graph frontier arena 1", ALLOCSET_DEFAULT_SIZES);
	state->binding_arena = AllocSetContextCreate(context,
		"fixed graph compact bindings", ALLOCSET_DEFAULT_SIZES);
	state->output_vertices = (int64 *) MemoryContextAlloc(context,
		mul_size(sizeof(int64), stage_count + 1));
	state->output_edges = (int64 *) MemoryContextAlloc(context,
		mul_size(sizeof(int64), stage_count));
	state->output_payloads = (Datum *) MemoryContextAlloc(context,
		mul_size(sizeof(Datum), stage_count));
	state->output_payload_nulls = (bool *) MemoryContextAlloc(context,
		mul_size(sizeof(bool), stage_count));
	state->stages = (GgcOwnedFixedStage *) MemoryContextAllocZero(context,
		(Size) stage_count * sizeof(*state->stages));
	state->stage_instrumentation = (GgcFixedStageInstrumentation *) MemoryContextAllocZero(context,
		(Size) stage_count * sizeof(*state->stage_instrumentation));
	state->report_stages = (GgcFixedStageInstrumentation *) MemoryContextAllocZero(context,
		(Size) stage_count * sizeof(*state->report_stages));
	state->instrumentation.stage_count = stage_count;
	state->instrumentation.stages = state->stage_instrumentation;
	PG_TRY();
	{
		for (uint32 i = 0; i < stage_count; i++)
		{
			bool		used_fallback = false;

			if (i > 0 && reuse_startup_metadata(state, &state->stages[i],
											   &state->stages[i - 1], &stages[i]))
				state->startup_metadata_reuses++;
			else
			{
				resolve_stage(state, &state->stages[i], &stages[i],
					&used_fallback);
				state->instrumentation.startup_revalidations++;
			}
			open_vertex_check(state, &state->stages[i]);
			state->stage_instrumentation[i].startup_fallback = used_fallback;
			if (used_fallback)
				state->instrumentation.startup_fallbacks++;
		}
	}
	PG_CATCH();
	{
		close_vertex_checks(state);
		MemoryContextDelete(context);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return state;
}

void
GgcFixedSetLocalFilters(GgcFixedState *state,
					   const GgcFixedLocalFilter *filters, uint32 stage_count)
{
	if (!state || state->failed || state->finished ||
		state->instrumentation.anchor_batches || state->factor_arena ||
		state->has_local_filters || !filters || stage_count != state->stage_count)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("graph local filters must be installed before bag execution")));
	/* Validate the entire request before installing any callback. */
	for (uint32 i = 0; i < stage_count; i++)
	{
		if (filters[i].edge && !GgcSelectColumnsAllowed(
			state->stages[i].plan.edge_relid,
			state->options.column_acl ? filters[i].edge_columns : NULL, GetUserId()))
			aclcheck_error(ACLCHECK_NO_PRIV, ACL_KIND_CLASS,
				get_rel_name(state->stages[i].plan.edge_relid));
		if (filters[i].vertex)
		{
			GgcOwnedFixedStage *owner = state->stages[i].vertex_owner;

			if (!owner)
				elog(ERROR, "graph vertex filter requires a vertex relation");
			if (!GgcSelectColumnsAllowed(owner->plan.vertex_relid,
				state->options.column_acl ? filters[i].vertex_columns : NULL, GetUserId()))
				aclcheck_error(ACLCHECK_NO_PRIV, ACL_KIND_CLASS,
					RelationGetRelationName(owner->vertex_relation));
		}
	}
	for (uint32 i = 0; i < stage_count; i++)
	{
		state->stages[i].filter = filters[i];
		/* The caller frees its sets. Keep only the ACL-checked edge read
		 * set needed to prove coverage for either physical direction. */
		state->stages[i].filter.edge_columns = NULL;
		if (filters[i].edge && state->options.column_acl &&
			(state->stages[i].provider == GetGgcGraphAdjProvider() ||
			 (state->reverse_stages && state->reverse_stages[i].provider == GetGgcGraphAdjProvider())))
		{
			MemoryContext old = MemoryContextSwitchTo(state->context);
			state->stages[i].filter.edge_columns = bms_copy((Bitmapset *) filters[i].edge_columns);
			MemoryContextSwitchTo(old);
		}
		state->stages[i].filter.vertex_columns = NULL;
		state->has_local_filters |= filters[i].edge != NULL || filters[i].vertex != NULL;
	}
}

/* Project from the actual edge binding. The batch reader may restore
 * that row from INCLUDE or its snapshot-visible TID. This also works with
 * index-only disabled and in SSI, where the heap reader remains required. */
bool
GgcFixedSetEdgeProjection(GgcFixedState *state, uint32 position, Oid relation,
						  AttrNumber identity, const Bitmapset *columns)
{
	if (!state || position >= state->stage_count ||
		state->instrumentation.anchor_batches || state->factor_arena ||
		!state->options.column_acl || bms_is_empty(columns))
		return false;
	GgcOwnedFixedStage *stage = &state->stages[position];
	if (stage->plan.edge_relid != relation || stage->plan.edge_identity_attnum != identity ||
		(stage->filter.edge && !stage->filter.edge_columns) ||
		(stage->provider != GetGgcGraphAdjProvider() && !btree_value_provider(stage->provider) &&
		 (!state->reverse_stages || state->reverse_stages[position].provider != GetGgcGraphAdjProvider())))
		return false;
	if (!GgcSelectColumnsAllowed(relation, columns, GetUserId()))
		aclcheck_error(ACLCHECK_NO_PRIV, ACL_KIND_CLASS, get_rel_name(relation));
	MemoryContext old = MemoryContextSwitchTo(state->context);
	stage->projection = bms_add_members(stage->projection, columns);
	stage->filter.edge_columns = bms_add_members(stage->filter.edge_columns, columns);
	MemoryContextSwitchTo(old);
	return true;
}

bool
GgcFixedReadEdgeProjection(const GgcFixedState *state, const GgcFixedResult *result,
						   uint32 position, AttrNumber column, Datum *value, bool *isnull)
{
	if (!state || position >= state->stage_count || position >= result->hop_count ||
		result->edges != state->output_edges || column <= 0)
		return false;
	const Bitmapset *projection = state->stages[position].projection;
	if (!projection || !bms_is_member(column, projection))
		return false;
	if (position + 1 == result->hop_count)
	{
		const GgcBatchTupleView *row = state->output_row;
		if (!row || (!row->tuple && !row->values) || column > row->tuple_desc->natts)
			return false;
		*value = GgcBatchTupleViewGetAttr(row, column, isnull);
		return true;
	}
	const GgcFixedBinding *binding = binding_at_position(state->output_parent, position + 1);
	if (!binding->has_projection)
		return false;
	const Datum *values = (const Datum *) (binding + 1);
	const bool *nulls = (const bool *) (values + bms_num_members(projection));
	int i = 0;
	for (int att = bms_next_member(projection, -1); att >= 0 && att < column;
		 att = bms_next_member(projection, att))
		i++;
	*value = values[i];
	*isnull = nulls[i];
	return true;
}

void
GgcFixedSetBindingFilters(GgcFixedState *state,
						 const GgcFixedBindingFilter *filters, uint32 stage_count)
{
	if (!state || state->failed || state->finished || state->factor_arena ||
		state->instrumentation.anchor_batches || state->binding_filters ||
		!filters || stage_count != state->stage_count)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("binding filters must be installed before bag execution")));
	state->binding_filters = (GgcFixedBindingFilter *) MemoryContextAlloc(state->context,
		mul_size(stage_count, sizeof(*filters)));
	memcpy(state->binding_filters, filters, stage_count * sizeof(*filters));
}

void
GgcFixedSetUndirectedStages(GgcFixedState *state,
							const GgcFixedAccessPlan *reverse_access,
							uint32 stage_count)
{
	bool any = false;

	if (!state || state->failed || state->finished || state->factor_arena ||
		state->instrumentation.anchor_batches || state->reverse_stages ||
		!reverse_access || stage_count != state->stage_count)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("undirected stages must be installed before bag execution")));
	for (uint32 i = 0; i < stage_count; i++)
		if (OidIsValid(reverse_access[i].index_relid))
		{
			if (state->stages[i].plan.direction != GGC_OUT ||
				state->stages[i].plan.has_fallback)
				elog(ERROR, "undirected stage requires a single OUT primary access");
			any = true;
		}
	if (!any)
		return;
	state->reverse_stages = (GgcOwnedFixedStage *) MemoryContextAllocZero(state->context,
		mul_size(stage_count, sizeof(*state->reverse_stages)));
	for (uint32 i = 0; i < stage_count; i++)
		if (OidIsValid(reverse_access[i].index_relid))
		{
			GgcFixedStagePlan reverse = state->stages[i].plan;
			bool fallback = false;

			reverse.direction = GGC_IN;
			reverse.primary = reverse_access[i];
			resolve_stage(state, &state->reverse_stages[i], &reverse, &fallback);
			state->instrumentation.startup_revalidations++;
		}
}

void
GgcFixedSetBindingPositions(GgcFixedState *state, const uint32 *inputs,
							const int32 *matches, uint32 stage_count)
{
	if (!state || state->failed || state->finished || state->factor_arena ||
		state->instrumentation.anchor_batches || state->input_positions ||
		!inputs || !matches || stage_count != state->stage_count)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("binding positions must be installed before bag execution")));
	for (uint32 i = 0; i < stage_count; i++)
		if (inputs[i] > i || matches[i] < -1 || matches[i] > (int32) i)
			elog(ERROR, "graph stage refers to an unbound vertex position");
	state->input_positions = (uint32 *) MemoryContextAlloc(state->context,
		mul_size(stage_count, sizeof(*inputs)));
	state->match_positions = (int32 *) MemoryContextAlloc(state->context,
		mul_size(stage_count, sizeof(*matches)));
	state->bound_key_rejections = (uint64 *) MemoryContextAllocZero(state->context,
		mul_size(stage_count, sizeof(*state->bound_key_rejections)));
	memcpy(state->input_positions, inputs, sizeof(*inputs) * stage_count);
	memcpy(state->match_positions, matches, sizeof(*matches) * stage_count);
}

uint64
GgcFixedGetBoundKeyRejections(const GgcFixedState *state, uint32 stage)
{
	if (!state || stage >= state->stage_count)
		elog(ERROR, "invalid graph bound-key instrumentation request");
	return state->bound_key_rejections ? state->bound_key_rejections[stage] : 0;
}

static void
materialize_output_prefix(GgcFixedState *state,
						   const GgcFixedBinding *binding)
{
	const GgcFixedBinding *cursor = binding;

	if (state->output_parent == binding)
		return;
	for (uint32 depth = binding->depth; depth > 0; depth--)
	{
		if (!cursor || cursor->depth != depth)
			elog(ERROR, "invalid compact fixed graph binding chain");
		state->output_vertices[depth] = cursor->endpoint;
		state->output_edges[depth - 1] = cursor->edge;
		state->output_payloads[depth - 1] = cursor->payload;
		state->output_payload_nulls[depth - 1] = cursor->payload_isnull;
		cursor = cursor->parent;
	}
	if (!cursor || cursor->depth != 0 || cursor->parent)
		elog(ERROR, "invalid compact fixed graph anchor binding");
	state->output_vertices[0] = cursor->endpoint;
	state->output_parent = binding;
}

/*
 * The two terminal stages must describe the same vertex lookup in one query.
 * Keep finite traversal budgets on the normal path: an unmatched edge may
 * refer to a missing vertex, and deferral would change the charged row count.
 */
static bool
meet_candidate_eligible(const GgcFixedState *state)
{
	const GgcOwnedFixedStage *last = &state->stages[state->stage_count - 1];

	return last->vertex_owner && !state->has_local_filters &&
		!state->binding_filters && !state->input_positions &&
		!state->reverse_stages && !state->factor_arena && !state->array_output &&
		last->plan.payload_attnum == InvalidAttrNumber &&
		state->options.max_expanded_edges == PG_UINT64_MAX &&
		state->options.max_path_bindings == PG_UINT64_MAX;
}

bool
GgcFixedCanDeferMeet(GgcFixedState *left, GgcFixedState *right)
{
	const GgcFixedStagePlan *a = &left->stages[left->stage_count - 1].plan;
	const GgcFixedStagePlan *b = &right->stages[right->stage_count - 1].plan;

	return meet_candidate_eligible(left) && meet_candidate_eligible(right) &&
		left->estate == right->estate && IsMVCCSnapshot(left->startup_snapshot) &&
		left->startup_snapshot == right->startup_snapshot &&
		left->startup_command_id == right->startup_command_id &&
		left->startup_role == right->startup_role &&
		left->startup_security_context == right->startup_security_context &&
		a->vertex_relid == b->vertex_relid &&
		a->vertex_index_relid == b->vertex_index_relid &&
		a->vertex_key_attnum == b->vertex_key_attnum;
}

/* One check per emitted row, including repeats that need no provider call. */
void
GgcFixedCheckMeetScope(const GgcFixedState *state)
{
	if (!execution_scope_matches(state) || state->startup_snapshot->regd_count == 0 ||
		state->startup_snapshot->curcid != state->startup_command_id)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("fixed graph execution scope changed during key lookup")));
}

void
GgcFixedEnableMeetFast(GgcFixedState *state, bool edge_index_only,
					   bool seek_hint, bool batch_route, bool int8_cmp)
{
	if (!state || state->instrumentation.anchor_batches ||
		!meet_candidate_eligible(state))
		return;
	for (uint32 i = 0; i < state->stage_count; i++)
	{
		const GgcOwnedFixedStage *stage = &state->stages[i];

		/* The terminal scan shares a workspace with the intermediate stages.
		 * Keep mixed access methods on the ordinary restoration path. */
		if (stage->adj_meet_cover != state->stages[0].adj_meet_cover)
			return;
		if (stage->adj_meet_cover)
			continue;
		if (!stage->cover_index[0] || !stage->cover_index[1] ||
			stage->plan.payload_attnum != InvalidAttrNumber ||
			!btree_value_provider(stage->provider) ||
			GgcGetIndexLease(stage->provider) == NULL)
			return;
	}
	state->meet_fast = edge_index_only;
	state->edge_index_only = edge_index_only;
	state->btree_seek_hint = seek_hint;
	state->btree_batch_route = batch_route;
	state->btree_int8_compare = int8_cmp;
	state->edge_probe_batch = true;
}

bool
GgcFixedMeetVisible(GgcFixedState *state, int64 key)
{
	Assert(meet_candidate_eligible(state));
	return vertex_visible(state, state->stage_count - 1, Int64GetDatum(key));
}

bool
GgcFixedCanBatchMeetChecks(const GgcFixedState *state)
{
	const GgcOwnedFixedStage *owner = state->stages[state->stage_count - 1].vertex_owner;

	return stage_meet_cover_eligible(state, state->stage_count - 1) &&
		!IsolationIsSerializable() && owner && owner->vertex_index_only &&
		RelationIsUstoreFormat(owner->vertex_relation) &&
		RelationIsUBTree(owner->vertex_index) &&
		owner->vertex_index->rd_opcintype[0] == INT8OID &&
		GgcBtreeArrayIndexEligible(graph_index_nkeyatts(owner->vertex_index),
			(owner->vertex_index->rd_indoption[0] & INDOPTION_DESC) != 0);
}

/* Hash matches are unique when first scheduled, but the left stream is
 * unordered. Carry each original ordinal through the key sort and restore
 * visibility in that order. Both AMs use the same vertex relation. */
void
GgcFixedMeetVisibleBatch(GgcFixedState *state, const int64 *keys, uint32 count, bool *visible)
{
	GgcMeetKeyMult probes[GGC_MEET_MATCH_BATCH];
	bool by_key[GGC_MEET_MATCH_BATCH];

	Assert(count > 0 && count <= GGC_MEET_MATCH_BATCH);
	Assert(GgcFixedCanBatchMeetChecks(state));
	for (uint32 i = 0; i < count; ++i)
	{
		probes[i].key = keys[i];
		probes[i].mult = i;
	}
	if (count >= 256)
		graph_radix_sort_meet(probes, count);
	else
		qsort(probes, count, sizeof(*probes), meet_key_mult_cmp);
	meet_cover_check_vertices_batch(state, state->stage_count - 1, probes, count, by_key);
	for (uint32 i = 0; i < count; ++i)
		visible[probes[i].mult] = by_key[i];
}

typedef struct GgcMeetFinalEmitCtx
{
	GgcMeetCoverScan *mc;
	uint64		emitted;
} GgcMeetFinalEmitCtx;

static void
ubt_meet_final_emit(uint32 ki, int64 opp, int64 unused_v2, ItemPointer tid, void *vctx)
{
	GgcMeetFinalEmitCtx *c = (GgcMeetFinalEmitCtx *) vctx;
	GgcMeetCoverScan *mc = c->mc;
	uint64		mult = mc->parents[ki].mult;

	(void) unused_v2;
	(void) tid;
	if (unlikely((uint64)mc->out_count + mult > (uint64)mc->out_cap))
	{
		MemoryContext old = MemoryContextSwitchTo(mc->context);
		uint64 need = (uint64)mc->out_count + mult;
		uint64 newcap = mc->out_cap ? mc->out_cap : GGC_MEET_COVER_OUT_BUF;
		while (newcap < need)
			newcap *= 2;
		mc->out_keys = (int64 *) repalloc(mc->out_keys, sizeof(int64) * newcap);
		mc->out_cap = (uint32) newcap;
		MemoryContextSwitchTo(old);
	}
	if (likely(mult == 1))
	{
		mc->out_keys[mc->out_count++] = opp;
	}
	else
	{
		for (uint64 m = 0; m < mult; m++)
			mc->out_keys[mc->out_count++] = opp;
	}
	c->emitted += mult;
}

static void
ubt_meet_final_emit_slice(uint32 ki, const char *entries, uint16 nitems, uint16 entry_size,
						  int16 v1_off, int16 v2_off, void *vctx)
{
	GgcMeetFinalEmitCtx *c = (GgcMeetFinalEmitCtx *) vctx;
	GgcMeetCoverScan *mc = c->mc;
	uint64		mult = mc->parents[ki].mult;
	uint64		add = mult * (uint64) nitems;
	uint64		need = (uint64) mc->out_count + add;

	(void) v2_off;
	if (unlikely(need > mc->out_cap))
	{
		MemoryContext old = MemoryContextSwitchTo(mc->context);
		uint64 newcap = mc->out_cap ? mc->out_cap : GGC_MEET_COVER_OUT_BUF;
		while (newcap < need)
			newcap *= 2;
		mc->out_keys = mc->out_keys ?
			(int64 *) repalloc(mc->out_keys, sizeof(int64) * newcap) :
			(int64 *) palloc(sizeof(int64) * newcap);
		mc->out_cap = (uint32) newcap;
		MemoryContextSwitchTo(old);
	}
	int64 *dst = mc->out_keys + mc->out_count;
	if (likely(mult == 1))
	{
		for (uint16 j = 0; j < nitems; j++, entries += entry_size)
			memcpy(&dst[j], entries + v1_off, sizeof(int64));
		mc->out_count += nitems;
	}
	else
	{
		uint32 pos = mc->out_count;
		for (uint16 j = 0; j < nitems; j++, entries += entry_size)
		{
			int64 opp;
			memcpy(&opp, entries + v1_off, sizeof(opp));
			for (uint64 m = 0; m < mult; m++)
				mc->out_keys[pos++] = opp;
		}
		mc->out_count = pos;
	}
	c->emitted += add;
}

static uint32
fill_meet_cover_buf(GgcFixedState *state)
{
	uint32		stage_index = state->stage_count - 1;
	const GgcOwnedFixedStage *stage = &state->stages[stage_index];
	GgcFixedStageInstrumentation *instr = &state->stage_instrumentation[stage_index];
	GgcMeetCoverScan *mc = meet_cover_prepare_scan(state, stage_index);
	instr_time	started;
	uint32		emitted = 0;

	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);

	mc->out_pos = 0;
	mc->out_count = 0;

	if (mc->repeat_left > 0)
	{
		uint32		take = (uint32) Min(mc->repeat_left, (uint64) GGC_MEET_COVER_OUT_BUF);

		for (uint32 i = 0; i < take; i++)
			mc->out_keys[mc->out_count++] = mc->repeat_key;
		mc->repeat_left -= take;
		emitted += take;
	}

	while (mc->out_count < GGC_MEET_COVER_OUT_BUF)
	{
		ItemPointer tid;

		CHECK_FOR_INTERRUPTS();
		if (!mc->scan_active)
		{
			if (state->output_pos >= state->frontier.count)
			{
				if (state->finished || !load_anchor_batch(state))
				{
					state->finished = true;
					break;
				}
				if (state->frontier.count == 0)
					continue;
			}
			{
				MemoryContext old = MemoryContextSwitchTo(mc->context);
				uint32		fc = state->frontier.count - state->output_pos;

				if (fc > mc->parent_cap)
				{
					mc->parent_cap = Max(fc, 64U);
					mc->parents = mc->parents ?
						(GgcMeetKeyMult *) repalloc(mc->parents, sizeof(*mc->parents) * mc->parent_cap) :
						(GgcMeetKeyMult *) palloc(sizeof(*mc->parents) * mc->parent_cap);
				}
				for (uint32 i = 0; i < fc; i++)
				{
					GgcFixedBinding *b = state->frontier.items[state->output_pos + i];
					mc->parents[i].key = b->endpoint;
					mc->parents[i].mult = b->mult ? b->mult : 1;
				}
				MemoryContextSwitchTo(old);
				mc->parent_count = meet_sort_and_merge(mc->parents, fc);
				state->output_pos = state->frontier.count;
				mc->batch_start = 0;
				mc->batch_count = 0;
				mc->cur_pos = 0;
				mc->scan_active = true;
				mc->batch_eof = true;
				instr->executions++;
				instr->input_bindings += fc;
				instr->batch.parent_bindings += fc;
				instr->batch.endpoint_requests += mc->parent_count;

				/* Fast zero-copy UBTree batch expansion for the entire final meet frontier in one pass. */
				if (stage->array_index_eligible && stage->cover_offset[0] >= 0 && stage->cover_int8[0] &&
					RelationIsUstoreFormat(mc->edge_rel) && RelationIsUBTree(mc->index_rel) &&
					mc->parent_count > 0)
				{
					old = MemoryContextSwitchTo(mc->batch_ctx);
					int64 *pkeys = (int64 *) palloc(sizeof(int64) * mc->parent_count);
					for (uint32 i = 0; i < mc->parent_count; i++)
						pkeys[i] = mc->parents[i].key;
					MemoryContextSwitchTo(old);

					GgcMeetFinalEmitCtx fctx = { mc, 0 };
					uint64 io_cnt = 0;
					if (UBTreeGraphBatchExpand(mc->scan, pkeys, mc->parent_count,
							stage->cover_offset[0], stage->cover_int8[0], -1, false,
							true, stage->cover_index[1], ubt_meet_final_emit, &fctx,
							&io_cnt, NULL, ubt_meet_final_emit_slice))
					{
						instr->batch.endpoint_batches++;
						instr->edge_array_batches++;
						instr->edge_index_only += io_cnt;
						instr->batch.candidates_received += io_cnt;
						state->batched_edges += io_cnt;
						emitted += (uint32) fctx.emitted;
						mc->scan_active = false;
						MemoryContextReset(mc->batch_ctx);
						if (mc->out_count > 0)
							break;
						continue;
					}
					MemoryContextReset(mc->batch_ctx);
				}
			}
		}

		if (stage->adj_meet_cover)
		{
			if (mc->batch_eof)
			{
				mc->batch_start += mc->batch_count;
				if (mc->batch_start >= mc->parent_count)
				{
					mc->scan_active = false;
					meet_adj_finish(mc);
					continue;
				}
				mc->batch_count = meet_adj_start(state, stage_index, mc,
					mc->parents + mc->batch_start, mc->parent_count - mc->batch_start);
				mc->batch_eof = false;
			}
			/* Bound the output and retain the tail of a large multiplicity
			 * for the next call. Never multiply away parallel witnesses. */
			uint64 mult = mc->parents[mc->batch_start].mult;
			uint32 room = GGC_MEET_COVER_OUT_BUF - mc->out_count;
			uint32 cap = (uint32) Min((uint64) meet_adj_capacity(state),
				Max(UINT64CONST(1), (uint64) room / mult));
			int64 tmp[GGC_ENDPOINT_CHUNK_MAX];
			int64 *keys = mult == 1 ? mc->out_keys + mc->out_count : tmp;
			uint32 got = meet_adj_read(state, stage_index, mc, keys, cap);
			mc->batch_eof = got < cap;
			if (mult == 1)
			{
				mc->out_count += got;
				emitted += got;
			}
			else
			{
				for (uint32 j = 0; j < got; ++j)
				{
					uint32 take = (uint32) Min(mult, (uint64) room);
					for (uint32 k = 0; k < take; ++k)
						mc->out_keys[mc->out_count++] = tmp[j];
					room -= take;
					emitted += take;
					if (take < mult)
					{
						mc->repeat_key = tmp[j];
						mc->repeat_left = mult - take;
					}
				}
			}
			continue;
		}
		if (mc->batch_eof)
		{
			mc->batch_start += mc->batch_count;
			if (mc->batch_start >= mc->parent_count)
			{
				mc->scan_active = false;
				mc->batch_count = 0;
				index_rescan(mc->scan, NULL, 1, NULL, 0);
				continue;
			}
			mc->batch_count = stage->array_index_eligible ?
				Min(GGC_MEET_COVER_BATCH_MAX, mc->parent_count - mc->batch_start) : 1U;
			mc->cur_pos = 0;
			mc->all_unit_mult = true;
			for (uint32 i = 0; i < mc->batch_count; i++)
				if (mc->parents[mc->batch_start + i].mult != 1)
				{
					mc->all_unit_mult = false;
					break;
				}
			meet_cover_prime_batch(state, mc, stage, mc->parents + mc->batch_start,
								   mc->batch_count, &mc->multi_key);
			mc->batch_eof = false;
			instr->batch.endpoint_batches++;
			if (mc->multi_key)
				instr->edge_array_batches++;
		}

		tid = index_getnext_tid(mc->scan, ForwardScanDirection);
		if (!tid)
		{
			mc->batch_eof = true;
			continue;
		}
		{
			ItemPointerData root = *tid;
			int64		opp_val;
			uint64		pmult;

			if (unlikely(!ItemPointerIsValid(&root) || mc->scan->xs_recheck))
				elog(ERROR, "covering meet reader requires exact heap TID");
			if (graph_index_tuple_visible_index_only(mc->scan,
					ItemPointerGetBlockNumber(&root), &mc->vm_buf))
			{
				bool		isnull = false;
				IndexTuple	itup = mc->scan->xs_itup;

				if (mc->multi_key)
					pmult = mc->parents[mc->batch_start + meet_cover_match_parent(mc, itup,
								mc->parents + mc->batch_start, mc->batch_count, &mc->cur_pos)].mult;
				else
					pmult = mc->parents[mc->batch_start].mult;
				opp_val = graph_itup_get_int64_fast(itup, mc->scan->xs_itupdesc,
					stage->cover_index[0], stage->cover_offset[0], stage->cover_int8[0],
					stage->opposite_type, &isnull);
				if (unlikely(isnull))
					ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
									errmsg("visible graph edge has a null opposite endpoint")));
				if (unlikely(IndexTupleHasNulls(itup)))
				{
					(void) index_getattr(itup, stage->cover_index[1],
										 mc->scan->xs_itupdesc, &isnull);
					if (isnull)
						ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
										errmsg("visible graph edge has a null identity")));
				}
				if (unlikely(IsolationIsSerializable()))
					PredicateLockPage(mc->edge_rel, ItemPointerGetBlockNumber(&root),
									  state->startup_snapshot);
				instr->edge_index_only++;
				instr->batch.candidates_received++;
				if (likely(pmult == 1))
				{
					mc->out_keys[mc->out_count++] = opp_val;
					emitted++;
					if (mc->all_unit_mult && mc->out_count < GGC_MEET_COVER_OUT_BUF)
					{
						IndexTuple	extra[GGC_MEET_COVER_PAGE_DRAIN];
						int			room = (int) Min((uint32) GGC_MEET_COVER_PAGE_DRAIN,
											GGC_MEET_COVER_OUT_BUF - mc->out_count);
						int			more = graph_bt_next_block(mc->scan,
											ItemPointerGetBlockNumber(&root), extra, room);
						const int16 cov_off = stage->cover_offset[0];
						const bool	cov_i8 = stage->cover_int8[0];

						for (int k = 0; k < more; k++)
						{
							IndexTuple	it = extra[k];

							if (mc->multi_key)
								(void) meet_cover_match_parent(mc, it,
									mc->parents + mc->batch_start, mc->batch_count, &mc->cur_pos);
							opp_val = graph_itup_get_int64_fast(it, mc->scan->xs_itupdesc,
								stage->cover_index[0], cov_off, cov_i8,
								stage->opposite_type, &isnull);
							if (unlikely(isnull))
								ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
												errmsg("visible graph edge has a null opposite endpoint")));
							if (unlikely(IndexTupleHasNulls(it)))
							{
								(void) index_getattr(it, stage->cover_index[1],
													 mc->scan->xs_itupdesc, &isnull);
								if (isnull)
									ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
													errmsg("visible graph edge has a null identity")));
							}
							mc->out_keys[mc->out_count++] = opp_val;
						}
						if (more > 0)
						{
							emitted += more;
							instr->edge_index_only += more;
							instr->batch.candidates_received += more;
							state->batched_edges += more;
						}
					}
				}
				else
				{
					uint32		space = GGC_MEET_COVER_OUT_BUF - mc->out_count;
					uint32		take = (uint32) Min(pmult, (uint64) space);

					for (uint32 i = 0; i < take; i++)
						mc->out_keys[mc->out_count++] = opp_val;
					emitted += take;
					if (pmult > take)
					{
						mc->repeat_key = opp_val;
						mc->repeat_left = pmult - take;
						break;
					}
				}
			}
			else
			{
				instr->batch.tableam_fetches++;
				instr->edge_heap_fetches++;
				instr->batch.candidates_received++;
				if (meet_cover_read_heap_fallback(mc, stage, mc->multi_key,
						mc->parents + mc->batch_start, mc->batch_count,
						&mc->cur_pos, &opp_val, &pmult))
				{
					uint32		space = GGC_MEET_COVER_OUT_BUF - mc->out_count;
					uint32		take = (uint32) Min(pmult, (uint64) space);

					for (uint32 i = 0; i < take; i++)
						mc->out_keys[mc->out_count++] = opp_val;
					emitted += take;
					if (pmult > take)
					{
						mc->repeat_key = opp_val;
						mc->repeat_left = pmult - take;
						break;
					}
				}
				else
					instr->batch.visibility_rejects++;
			}
		}
	}

	if (BufferIsValid(mc->vm_buf))
	{
		ReleaseBuffer(mc->vm_buf);
		mc->vm_buf = InvalidBuffer;
	}
	if (emitted > 0)
	{
		state->budget_expanded_edges += emitted;
		state->budget_created_bindings += emitted;
		state->instrumentation.expanded_edges += emitted;
		state->instrumentation.created_bindings += emitted;
		instr->output_bindings += emitted;
		state->instrumentation.output_bindings += emitted;
	}
	if (state->timing)
	{
		instr_time	finished;

		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		instr->batch.heap_restore_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	return mc->out_count;
}

static bool
fixed_next(GgcFixedState *state, GgcFixedResult *result, int64 *meet_key)
{
	bool		found = false;
	volatile bool in_batch_next = false;
	uint32		stage_index;
	MemoryContext caller = CurrentMemoryContext;

	if (!state || (!result && !meet_key) || state->failed || state->endpoint_set ||
		(meet_key && !meet_candidate_eligible(state)))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid fixed graph execution state")));
	stage_index = state->stage_count - 1;
	PG_TRY();
	{
		if (state->factor_arena)
			found = factor_next(state, result);
		else
		for (;;)
		{
			const GgcBatchBindingView *row;
			const GgcOwnedFixedStage *stage = &state->stages[stage_index];
			bool isnull;
			Datum identity;
			instr_time started;

			CHECK_FOR_INTERRUPTS();
			if (!state->final_batch_ready)
			{
				if (state->output_pos >= state->frontier.count)
				{
					if (state->finished || !load_anchor_batch(state))
					{
						finish_active_batch(state);
						state->finished = true;
						break;
					}
					if (state->frontier.count == 0)
						continue;
				}
				state->final_parent_count = Min(state->options.max_parent_batch,
					state->frontier.count - state->output_pos);
				start_parent_batch(state, stage_index, state->output_pos,
					state->final_parent_count, state->final_reverse);
				state->final_batch_ready = true;
			}
			in_batch_next = true;
			if ((row = next_fixed_view(state)) == NULL)
			{
				in_batch_next = false;
				if (!state->final_reverse && state->reverse_stages &&
					OidIsValid(state->reverse_stages[stage_index].index_relid))
					state->final_reverse = true;
				else
				{
					state->final_reverse = false;
					state->output_pos += state->final_parent_count;
				}
				state->final_batch_ready = false;
				continue;
			}
			in_batch_next = false;
			if (row->parent_id == 0 || row->parent_id > state->final_parent_count)
				elog(ERROR, "fixed graph batch returned an unknown parent");
			if (state->final_reverse &&
				DatumGetInt64(row->tuple_view->candidate.opposite_key) ==
				stage_input_binding(state, stage_index,
					state->frontier.items[state->output_pos + row->parent_id - 1])->endpoint)
				continue;
			if (!stage_matches_bound_key(state, stage_index,
					state->frontier.items[state->output_pos + row->parent_id - 1],
					DatumGetInt64(row->tuple_view->candidate.opposite_key)))
				continue;
			if (stage->filter.edge &&
				!stage->filter.edge(stage->filter.edge_arg, row->tuple_view))
				continue;
			if (!meet_key && !vertex_visible(state, stage_index, row->tuple_view->candidate.opposite_key))
				continue;
			if (state->binding_filters && !binding_filter_accepts(state, stage_index,
					state->frontier.items[state->output_pos + row->parent_id - 1],
					row->tuple_view))
				continue;
			if (state->timing)
				INSTR_TIME_SET_CURRENT_FAST(started);
			if (state->budget_expanded_edges >= state->options.max_expanded_edges ||
				state->budget_created_bindings >= state->options.max_path_bindings)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("fixed graph execution resource limit exceeded"),
						 errdetail("expanded edges: %llu, created bindings: %llu",
							(unsigned long long) state->budget_expanded_edges,
							(unsigned long long) state->budget_created_bindings)));
			identity = GgcBatchTupleViewGetAttr(row->tuple_view, stage->plan.edge_identity_attnum, &isnull);
			if (isnull)
				ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
								errmsg("visible graph edge has a null identity")));
			if (meet_key)
				*meet_key = DatumGetInt64(row->tuple_view->candidate.opposite_key);
			else
			{
				materialize_output_prefix(state,
					state->frontier.items[state->output_pos + row->parent_id - 1]);
				state->output_vertices[stage_index + 1] =
					DatumGetInt64(row->tuple_view->candidate.opposite_key);
				state->output_edges[stage_index] = GgcIntegerKeyValue(identity, stage->identity_type);
				state->output_payload_nulls[stage_index] = true;
				state->output_payloads[stage_index] = (Datum) 0;
				if (stage->plan.payload_attnum != InvalidAttrNumber)
					state->output_payloads[stage_index] = GgcBatchTupleViewGetAttr(row->tuple_view,
						stage->plan.payload_attnum, &state->output_payload_nulls[stage_index]);
				state->output_row = row->tuple_view;
				result->binding_ordinal = allocate_binding_ordinal(state);
				result->prefix_ordinal = row->parent_ordinal;
				result->hop_count = state->stage_count;
				result->vertices = state->output_vertices;
				result->edges = state->output_edges;
				result->payloads = state->output_payloads;
				result->payload_nulls = state->output_payload_nulls;
			}
			state->budget_expanded_edges++;
			state->budget_created_bindings++;
			state->instrumentation.expanded_edges++;
			state->instrumentation.created_bindings++;
			state->stage_instrumentation[stage_index].output_bindings++;
			state->instrumentation.output_bindings++;
			if (state->timing)
			{
				instr_time finished;

				INSTR_TIME_SET_CURRENT_FAST(finished);
				INSTR_TIME_SUBTRACT(finished, started);
				state->stage_instrumentation[stage_index].binding_extend_us +=
					INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
			}
			found = true;
			break;
		}
		/* Prefix leases are an entirely internal optimization. A LIMIT,
		 * external consumer, rescan or End must never see one outstanding. */
		if (state->direct && state->direct->lease_active)
			elog(ERROR, "fixed graph index lease escaped prefix construction");
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(caller);
		finish_direct_reader(state);
		finish_meet_cover_scan(state);
		if (in_batch_next)
			state->active_batch = NULL;
		if (state->active_batch)
		{
			GgcBatchEnd(state->active_batch);
			state->active_batch = NULL;
		}
		state->failed = true;
		MemoryContextReset(state->arenas[0]);
		MemoryContextReset(state->arenas[1]);
		MemoryContextReset(state->binding_arena);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (found && state->array_output)
		fixed_array_store(state, result);
	return found;
}

bool
GgcFixedNext(GgcFixedState *state, GgcFixedResult *result)
{
	return fixed_next(state, result, NULL);
}

uint32
GgcFixedNextMeetCandidates(GgcFixedState *state, int64 *keys, uint32 max_keys)
{
	GgcMeetCoverScan *mc;
	MemoryContext caller;
	uint32		total = 0;

	if (unlikely(!state || !keys || max_keys == 0 || state->failed ||
				 state->endpoint_set || !meet_candidate_eligible(state)))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid fixed graph execution state")));

	mc = state->meet_cover;
	if (likely(mc != NULL && mc->out_pos < mc->out_count))
	{
		uint32		avail = mc->out_count - mc->out_pos;
		uint32		take = Min(max_keys, avail);

		memcpy(keys, mc->out_keys + mc->out_pos, sizeof(int64) * take);
		mc->out_pos += take;
		return take;
	}
	if (!stage_meet_cover_eligible(state, state->stage_count - 1))
	{
		int64		k;

		if (fixed_next(state, NULL, &k))
		{
			keys[0] = k;
			return 1;
		}
		return 0;
	}

	caller = CurrentMemoryContext;
	PG_TRY();
	{
		if (fill_meet_cover_buf(state) > 0)
		{
			mc = state->meet_cover;
			total = Min(max_keys, mc->out_count - mc->out_pos);
			memcpy(keys, mc->out_keys + mc->out_pos, sizeof(int64) * total);
			mc->out_pos += total;
		}
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(caller);
		finish_direct_reader(state);
		finish_meet_cover_scan(state);
		if (state->active_batch)
		{
			GgcBatchEnd(state->active_batch);
			state->active_batch = NULL;
		}
		state->failed = true;
		MemoryContextReset(state->arenas[0]);
		MemoryContextReset(state->arenas[1]);
		MemoryContextReset(state->binding_arena);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return total;
}

bool
GgcFixedNextMeetCandidate(GgcFixedState *state, int64 *key)
{
	GgcMeetCoverScan *mc = state ? state->meet_cover : NULL;

	if (likely(mc != NULL && mc->out_pos < mc->out_count &&
			   !state->failed && !state->endpoint_set))
	{
		*key = mc->out_keys[mc->out_pos++];
		return true;
	}
	if (state && stage_meet_cover_eligible(state, state->stage_count - 1))
		return GgcFixedNextMeetCandidates(state, key, 1) != 0;
	return fixed_next(state, NULL, key);
}

void
GgcFixedRescan(GgcFixedState *state)
{
	if (!state || state->failed)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid fixed graph rescan state")));
	if (state->active_batch)
		finish_active_batch(state);
	finish_direct_reader(state);
	finish_meet_cover_scan(state);
	validate_execution_scope(state);
	MemoryContextReset(state->arenas[0]);
	MemoryContextReset(state->arenas[1]);
	MemoryContextReset(state->binding_arena);
	if (state->endpoint_context)
		MemoryContextReset(state->endpoint_context);
	MemSet(&state->frontier, 0, sizeof(state->frontier));
	state->output_pos = 0;
	state->final_parent_count = 0;
	state->final_batch_ready = false;
	state->final_reverse = false;
	state->output_parent = NULL;
	state->output_row = NULL;
	state->factor_ready = state->factor_final_open = state->factor_enumerating = false;
	state->factor_final_node = NULL;
	state->factor_cursor = NULL;
	if (state->array_output)
	{
		ExecClearTuple(state->array_output->slot);
		state->array_output->payload_array.array_prefix_valid = false;
		state->array_output->array_layout_valid = false;
	}
	state->next_ordinal = 0;
	state->anchor_exhausted = false;
	state->finished = false;
	state->budget_expanded_edges = 0;
	state->budget_created_bindings = 0;
	for (uint32 i = 0; i < state->stage_count; i++)
	{
		revalidate_selected_stage(state, &state->stages[i], i);
		state->instrumentation.rescan_revalidations++;
		if (state->reverse_stages && OidIsValid(state->reverse_stages[i].index_relid))
		{
			revalidate_selected_stage(state, &state->reverse_stages[i], i);
			state->instrumentation.rescan_revalidations++;
		}
	}
	ExecReScan(state->anchor_plan);
	state->instrumentation.rescan_count++;
}

void
GgcFixedGetInstrumentation(const GgcFixedState *state,
						   GgcFixedInstrumentation *instrumentation)
{
	if (!state || !instrumentation)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid fixed graph instrumentation request")));
	*instrumentation = state->instrumentation;
	if (state->active_batch)
	{
		GgcBatchInstrumentation batch;

		memcpy(state->report_stages, state->stage_instrumentation,
			   sizeof(*state->report_stages) * state->stage_count);
		GgcBatchGetInstrumentation(state->active_batch, &batch);
		accumulate_batch(&state->report_stages[state->active_stage].batch, &batch);
		instrumentation->stages = state->report_stages;
	}
}

void
GgcFixedEnd(GgcFixedState *state)
{
	MemoryContext context;

	if (!state)
		return;
	finish_direct_reader(state);
	finish_meet_cover_scan(state);
	if (state->active_batch)
		GgcBatchEnd(state->active_batch);
	close_vertex_checks(state);
	context = state->context;
	MemoryContextDelete(context);
}

void
GgcFixedSetMemoryBudget(GgcFixedState *state, Size bytes)
{
	if (!state || state->failed || state->finished ||
		state->instrumentation.anchor_batches || bytes == 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("fixed graph memory budget must be configured before execution")));
	state->binding_memory_limit = bytes;
}

Size
GgcFixedBindingPeakBytes(const GgcFixedState *state)
{
	return state ? state->binding_memory_peak : 0;
}

/* Estimate two live B-tree endpoint sets before taking a planning shortcut.
 * Allow two bucket pointers per key for the power-of-two hash tables.
 * No handles or path weights are needed by this provider. */
bool
GgcFixedEndpointEstimateFits(double keys)
{
	return keys * (sizeof(GgcFactorNode) + 2 * sizeof(GgcFactorNode *)) +
		2 * sizeof(GgcFactorLayer) <= (double) GRAPH_WORK_MEM * 1024;
}

uint64
GgcFixedGetVertexMaskScans(const GgcFixedState *state)
{
	return state->vertex_mask_scans;
}

uint64
GgcFixedGetBatchedEdges(const GgcFixedState *state)
{
	return state->batched_edges;
}

void
GgcFixedGetEndpointReuse(const GgcFixedState *state, uint64 *deltas, uint64 *skips)
{
	*deltas = state->delta_expansions;
	*skips = state->fixed_point_skips;
}

uint64
GgcFixedGetStartupMetadataReuses(const GgcFixedState *state)
{
	return state ? state->startup_metadata_reuses : 0;
}

uint64
GgcFixedGetIndexLeaseBatches(const GgcFixedState *state, uint32 stage)
{
	return state && stage < state->stage_count ?
		state->stages[stage].index_lease_batches : 0;
}

uint64
GgcFixedGetDirectIndexBatches(const GgcFixedState *state, uint32 stage)
{
	return state && stage < state->stage_count ?
		state->stages[stage].direct_index_batches : 0;
}

static bool
enable_factorized(GgcFixedState *state, Size arena_bytes, bool endpoint_set)
{
	Size metadata;
	bool handles = false;
	bool compact_adj = endpoint_set;

	if (!state || state->failed || state->instrumentation.anchor_batches || state->finished)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("factorized graph mode must be selected before execution")));
	if (state->factor_arena)
		return endpoint_set == (state->endpoint_context != NULL);
	if (state->has_local_filters || state->binding_filters ||
		state->reverse_stages || state->input_positions)
		return false;
	metadata = endpoint_set ? mul_size(2, sizeof(GgcFactorLayer)) :
		mul_size(state->stage_count, sizeof(GgcFactorLayer) + sizeof(GgcFactorFrame));
	if (state->options.batch_budget.preserve_order ||
		(!endpoint_set && !AllocSizeIsValid(arena_bytes)) ||
		arena_bytes < metadata + factor_node_size(endpoint_set))
		return false;
	for (uint32 i = 0; i < state->stage_count; i++)
	{
		const GgcOwnedFixedStage *stage = &state->stages[i];

		if (!(stage->provider->capabilities & GGC_CAP_PATH_INDEPENDENT) ||
			stage->plan.has_fallback ||
			(!endpoint_set && OidIsValid(stage->plan.vertex_relid)) ||
			(stage->plan.payload_attnum != InvalidAttrNumber &&
			 stage->payload_type != INT8OID && stage->payload_type != TEXTOID))
			return false;
		if (stage->provider->capabilities & GGC_CAP_HANDLE_OUTPUT)
			handles = true;
		compact_adj = compact_adj && stage->provider == GetGgcGraphAdjProvider() &&
			stage->index_relid == state->stages[0].index_relid &&
			stage->build_generation == state->stages[0].build_generation &&
			stage->plan.endpoint_domain == state->stages[0].plan.endpoint_domain;
	}
	if (handles && arena_bytes < metadata + factor_node_size(endpoint_set) +
		MAXALIGN(sizeof(GgcEndpointHandleV2)))
		return false;
	state->factor_handles = handles;
	state->compact_adj = compact_adj;
	if (compact_adj)
	{
		const GgcOwnedFixedStage *stage = &state->stages[0];
		state->adj_handle.provider = stage->provider->identity;
		state->adj_handle.index_relid = stage->index_relid;
		state->adj_handle.build_generation = stage->build_generation;
		state->adj_handle.slot_generation = stage->build_generation;
		state->adj_handle.endpoint_domain = stage->plan.endpoint_domain;
		state->adj_handle.origin = GGC_HANDLE_PERSISTED_ADJACENCY;
	}
	if (endpoint_set)
	{
		/* factor_arena remains the mode marker; endpoint data is allocated
		 * lazily in reclaimable child contexts rather than a full-size buffer. */
		state->factor_arena = (char *) MemoryContextAlloc(state->context, 1);
		state->endpoint_context = AllocSetContextCreate(state->context,
			"graph endpoint workspace", ALLOCSET_SMALL_SIZES);
	}
	else
		state->factor_arena = (char *) MemoryContextAlloc(state->context, arena_bytes);
	state->factor_capacity = arena_bytes;
	return true;
}

bool
GgcFixedEnableFactorized(GgcFixedState *state, Size arena_bytes)
{
	return enable_factorized(state, arena_bytes, false);
}

bool
GgcFixedIsFactorized(const GgcFixedState *state)
{
	return state && state->factor_arena;
}

bool
GgcFixedEnableEndpointSet(GgcFixedState *state, Size arena_bytes)
{
	if (!state || state->array_output)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("endpoint sets cannot use a path array sink")));
	if (!enable_factorized(state, arena_bytes, true))
		return false;
	state->endpoint_set = true;
	state->edge_probe_batch = true;
	state->vertex_probe_batch = true;
	state->endpoint_batch_limit = GGC_FIXED_VIEW_BATCH_SIZE;
	state->vertex_batch_limit = GGC_FIXED_VIEW_BATCH_SIZE;
	state->edge_index_only = true;
	return true;
}


void
GgcFixedSetProbeBatching(GgcFixedState *state, bool edges, bool vertices)
{
	if (!state || state->instrumentation.anchor_bindings)
		elog(ERROR, "graph probe batching must be configured before execution");
	state->edge_probe_batch = edges;
	state->vertex_probe_batch = vertices;
}

void
GgcFixedSetEndpointPipeline(GgcFixedState *state, bool enabled,
							uint32 edge_limit, uint32 vertex_limit)
{
	if (!state || !state->endpoint_set || state->instrumentation.anchor_bindings ||
		!edge_limit || edge_limit > GGC_ENDPOINT_BATCH_MAX ||
		!vertex_limit || vertex_limit > GGC_ENDPOINT_BATCH_MAX)
		elog(ERROR, "invalid graph endpoint pipeline policy");
	state->endpoint_pipeline = enabled;
	state->endpoint_batch_limit = edge_limit;
	state->vertex_batch_limit = vertex_limit;
}

void
GgcFixedSetRangeProbes(GgcFixedState *state, bool edges, bool vertices)
{
	if (!state || !state->endpoint_set || state->instrumentation.anchor_bindings)
		elog(ERROR, "graph range probes must be configured before execution");
	state->edge_range_probe = edges;
	state->vertex_range_probe = vertices;
}

void
GgcFixedSetVertexPointerSort(GgcFixedState *state, bool enabled)
{
	if (!state || !state->endpoint_set || state->instrumentation.anchor_bindings)
		elog(ERROR, "graph vertex sorting must be configured before execution");
	state->vertex_pointer_sort = enabled;
}

void
GgcFixedSetBtreeSeekHint(GgcFixedState *state, bool enabled)
{
	if (!state || !state->endpoint_set || state->instrumentation.anchor_bindings)
		elog(ERROR, "graph B-tree positioning must be configured before execution");
	state->btree_seek_hint = enabled;
}

void
GgcFixedSetBtreeBatchOptions(GgcFixedState *state, bool routes, bool int8cmp)
{
	if (!state || !state->endpoint_set || state->instrumentation.anchor_bindings)
		elog(ERROR, "graph B-tree batching must be configured before execution");
	state->btree_batch_route = routes;
	state->btree_int8_compare = int8cmp;
}

void
GgcFixedSetEdgeIndexOnly(GgcFixedState *state, bool enabled)
{
	if (!state || state->instrumentation.anchor_bindings)
		elog(ERROR, "graph edge index-only mode must be configured before execution");
	state->edge_index_only = enabled;
}

/* Wrap a not-yet-populated owned vector in its final SQL array header. */
static ArrayType *
fixed_array_wrap_int8(int64 **values, uint32 count)
{
	Size overhead = ARR_OVERHEAD_NONULLS(1);
	Size bytes = add_size(overhead, mul_size(count, sizeof(int64)));
	ArrayType *array = (ArrayType *) repalloc(*values, bytes);

	memset(array, 0, overhead);
	SET_VARSIZE(array, bytes);
	ARR_NDIM(array) = 1;
	ARR_ELEMTYPE(array) = INT8OID;
	ARR_DIMS(array)[0] = count;
	ARR_LBOUND(array)[0] = 1;
	*values = (int64 *) ARR_DATA_PTR(array);
	return array;
}

bool
GgcFixedEnableArrayOutput(GgcFixedState *state, TupleTableSlot *slot,
						  ExprContext *econtext)
{
	GgcFixedArrayOutput *output;
	static const Oid types[] = {INT8OID, INT8ARRAYOID, INT8ARRAYOID, TEXTARRAYOID};

	if (!state || state->failed || state->finished ||
		state->instrumentation.anchor_batches || state->array_output)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("graph array output must be selected before execution")));
	if (!state->factor_arena || state->endpoint_set || !slot || !econtext ||
		!slot->tts_tupleDescriptor ||
		slot->tts_tupleDescriptor->natts != lengthof(types) ||
		state->stage_count >= PG_INT32_MAX)
		return false;
	for (int i = 0; i < lengthof(types); i++)
	{
		Form_pg_attribute attr = TupleDescAttr(slot->tts_tupleDescriptor, i);

		if (attr->attisdropped || attr->atttypid != types[i])
			return false;
	}
	for (uint32 i = 0; i < state->stage_count; i++)
		if (state->stages[i].plan.payload_attnum != InvalidAttrNumber &&
			state->stages[i].payload_type != TEXTOID)
			return false;
	output = (GgcFixedArrayOutput *) MemoryContextAllocZero(state->context, sizeof(*output));
	output->slot = slot;
	output->econtext = econtext;
	output->payload_array.array_context = state->context;
	output->payload_array.array_payloads = (Datum *) MemoryContextAlloc(state->context,
		mul_size(state->stage_count, sizeof(Datum)));
	output->vertices = fixed_array_wrap_int8(&state->output_vertices, state->stage_count + 1);
	output->edges = fixed_array_wrap_int8(&state->output_edges, state->stage_count);
	state->array_output = output;
	return true;
}

void
GgcFixedGetArrayOutputStats(const GgcFixedState *state, uint64 *updates,
						   uint64 *rebuilds)
{
	*updates = state && state->array_output ? state->array_output->array_layout_updates : 0;
	*rebuilds = state && state->array_output ? state->array_output->array_layout_rebuilds : 0;
}

Size
GgcFixedFactorizedPeakBytes(const GgcFixedState *state)
{
	return state ? state->factor_peak : 0;
}

uint64
GgcFixedFactorizedArcs(const GgcFixedState *state)
{
	return state ? state->factor_arcs : 0;
}
