/* Fixed PGQ execution: validated plan description, MVCC property access,
 * binding delivery, lifetime management and EXPLAIN. Included by graph_pgq.c;
 * no standalone linker API or planner metadata decoding is duplicated here. */

typedef struct PgqPropertyColumn
{
	int			output;
	AttrNumber attribute;
	bool		typbyval;
	int16		typlen;
	Datum		value;
	bool		isnull;
} PgqPropertyColumn;

/* Edge attributes may be carried directly by the live or copied binding.
 * Other properties use a unique same-snapshot scan and last-row cache. */
typedef struct PgqPropertyScan
{
	Relation	relation;
	Relation	index;
	IndexScanDesc scan;
	TupleTableSlot *slot;
	int			kind;
	int			position;
	uint64		fetches;
	uint64		hits;
	MemoryContext cache_context;
	PgqPropertyColumn *columns;
	int			ncolumns;
	bool		has_byref;
	bool		edge_projection;
	Size		cache_bytes;
	int64		cached_identity;
	bool		cache_valid;
	bool		identity_seen;
} PgqPropertyScan;

typedef struct PgqLocalQual
{
	List       *expression;
	ExprContext *econtext;
	TupleTableSlot *slot;
	const GgcPgqLocalMapping *mapping;
	uint64		removed;
} PgqLocalQual;

struct PgqFixedScanState;
typedef struct PgqBindingQual
{
	struct PgqFixedScanState *owner;
	List       *expression;
	ExprContext *econtext;
	TupleTableSlot *slot;
	Bitmapset  *columns;
	uint64		removed;
} PgqBindingQual;

typedef struct PgqFixedScanState
{
	GraphExpandState *css;
	GraphExpand *plan;
	GgcPgqPlan *decoded;		/* validated once, owned by query context */
	GgcFixedState *fixed;
	GgcFixedState *right;
	GgcMeetState *meet;
	bool		meet_key_only;
	uint32		stage_count;
	int			pause_ms;
	bool		join_mode;
	bool		endpoint_set;
	bool		timing;
	double		fixed_call_us;
	double		result_build_us;
	/* Borrowed scan values, just like a heap slot: valid until next/rescan/end.
	 * Materialize/Sort must copy them before advancing this scan. */
	ArrayType  *array_vertices;
	ArrayType  *array_edges;
	GgcFixedTextArrayState payload_array;
	bool		array_layout_enabled;
	bool		array_fused;
	bool		array_layout_valid;
	uint32	   *array_element_sizes;
	uint64		array_layout_updates;
	uint64		array_layout_rebuilds;
	PgqLocalQual *local_quals;	/* edge, destination vertex, per stage */
	uint32		local_qual_count;
	PgqPropertyScan *properties;
	int			property_count;
	Size		property_cache_budget;
	Size		property_cache_bytes;
	PgqBindingQual *binding_quals;
	uint32		binding_qual_count;
} PgqFixedScanState;

static void
pgq_create_fixed_state(GraphExpandState *node, GraphExpand *cscan)
{
    PgqFixedScanState *state = palloc0_object(PgqFixedScanState);

    state->css = node;
    state->plan = cscan;
    state->decoded = GgcPgqDecodeFixedPlan(cscan);
    node->graph_state = state;
}

/* Both sources are borrowed MVCC-visible rows. A fresh per-tuple context
 * bounds expression allocations; no result is retained across callbacks. */
static bool
pgq_local_qual(PgqLocalQual *qual, const GgcBatchTupleView *edge,
				TupleTableSlot *vertex)
{
	TupleTableSlot *slot = qual->slot;
	MemoryContext old;
	bool accepted;

	CHECK_FOR_INTERRUPTS();
	ResetExprContext(qual->econtext);
	old = MemoryContextSwitchTo(qual->econtext->ecxt_per_tuple_memory);
	ExecClearTuple(slot);
	memset(slot->tts_isnull, true, sizeof(bool) * slot->tts_tupleDescriptor->natts);
	for (int i = 0; i < qual->mapping->count; i++)
	{
		int column = qual->mapping->columns[i].column - 1;
		AttrNumber attribute = qual->mapping->columns[i].attribute;

		slot->tts_values[column] = edge ?
			GgcBatchTupleViewGetAttr(edge, attribute, &slot->tts_isnull[column]) :
			slot_getattr(vertex, attribute, &slot->tts_isnull[column]);
	}
	ExecStoreVirtualTuple(slot);
	qual->econtext->ecxt_scantuple = slot;
	accepted = ExecQual(qual->expression, qual->econtext, false);
	if (!accepted)
		qual->removed++;
	ExecClearTuple(slot);
	MemoryContextSwitchTo(old);
	return accepted;
}

static bool
pgq_local_edge_qual(void *arg, const GgcBatchTupleView *edge)
{
	return pgq_local_qual((PgqLocalQual *) arg, edge, NULL);
}

static bool
pgq_local_vertex_qual(void *arg, TupleTableSlot *vertex)
{
	return pgq_local_qual((PgqLocalQual *) arg, NULL, vertex);
}

static void
init_local_quals(PgqFixedScanState *state, EState *estate)
{
	GraphExpandState *node = state->css;
	List *expressions = state->plan->graph_exprs;
	GgcFixedLocalFilter *filters = (GgcFixedLocalFilter *) palloc0(sizeof(*filters) * state->stage_count);
	TupleTableSlot *slot = graph_virtual_slot_create(node->ss.ss_ScanTupleSlot->tts_tupleDescriptor, &estate->es_tupleTable);
	ExprContext *econtext = CreateExprContext(estate);

	Assert(!state->endpoint_set);
	state->local_quals = (PgqLocalQual *) palloc0(sizeof(*state->local_quals) * 2 * state->stage_count);
	for (uint32 i = 0; i < 2 * state->stage_count; i++)
	{
		PgqLocalQual *qual = &state->local_quals[i];
		List *exprs = (List *) list_nth(expressions, i);

		if (exprs == NIL)
			continue;
		qual->expression = graph_init_qual(exprs, &node->ss.ps);
		qual->econtext = econtext;
		qual->slot = slot;
		qual->mapping = &state->decoded->locals[i];
		state->local_qual_count += list_length(exprs);
		if (i % 2 == 0)
		{
			filters[i / 2].edge = pgq_local_edge_qual;
			filters[i / 2].edge_arg = qual;
			for (int j = 0; j < qual->mapping->count; j++)
				filters[i / 2].edge_columns = bms_add_member(
					filters[i / 2].edge_columns, qual->mapping->columns[j].attribute);
		}
		else
		{
			filters[i / 2].vertex = pgq_local_vertex_qual;
			filters[i / 2].vertex_arg = qual;
			for (int j = 0; j < qual->mapping->count; j++)
				filters[i / 2].vertex_columns = bms_add_member(
					filters[i / 2].vertex_columns, qual->mapping->columns[j].attribute);
		}
	}
	GgcFixedSetLocalFilters(state->fixed, filters, state->stage_count);
	for (uint32 i = 0; i < state->stage_count; i++)
	{
		bms_free(filters[i].edge_columns);
		bms_free(filters[i].vertex_columns);
	}
	pfree(filters);
}

static void
init_property_scans(PgqFixedScanState *state, EState *estate)
{
	const GgcPgqPlan *decoded = state->decoded;

	state->property_count = decoded->property_count;
	/* A separate, small optional budget; provider and binding workspaces
	 * retain their own explicit limits.  This is not a total RSS limit. */
	state->property_cache_budget = mul_size((Size) GRAPH_WORK_MEM, 1024) / 8;
	state->properties = (PgqPropertyScan *) palloc0(sizeof(*state->properties) * state->property_count);
	for (int position = 0; position < state->property_count; position++)
	{
		const GgcPgqPropertySpec *spec = &decoded->properties[position];
		PgqPropertyScan *property = &state->properties[position];
		Oid relid = spec->relation;
		Oid indexid = spec->index;
		AttrNumber keyatt = spec->key_attribute;

		property->kind = spec->kind;
		property->position = spec->position;
		property->relation = table_open(relid, AccessShareLock);
		if (state->endpoint_set ||
			!graph_rel_is_row_table(property->relation) ||
			graph_rel_has_rls(property->relation) ||
			property->relation->rd_rel->relhassubclass ||
			keyatt <= 0 || keyatt > RelationGetDescr(property->relation)->natts ||
			TupleDescAttr(RelationGetDescr(property->relation), keyatt - 1)->attisdropped)
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("graph property relation is no longer valid")));
		if (OidIsValid(indexid))
			property->index = index_open(indexid, AccessShareLock);
		if (property->index && (!graph_index_is_btree_family(property->index) ||
			property->index->rd_index->indrelid != relid ||
			!property->index->rd_index->indisunique ||
			!property->index->rd_index->indisvalid ||
			!property->index->rd_index->indisready ||
			!property->index->rd_index->indimmediate ||
			graph_index_nkeyatts(property->index) != 1 ||
			property->index->rd_index->indkey.values[0] != keyatt ||
			RelationGetIndexPredicate(property->index) != NIL ||
			RelationGetIndexExpressions(property->index) != NIL ||
			!GgcIntegerKeyType(property->index->rd_opcintype[0]) ||
			property->index->rd_opcintype[0] != get_atttype(relid, keyatt) ||
			get_opfamily_proc(property->index->rd_opfamily[0], INT8OID, INT8OID,
				BTORDER_PROC) != F_BTINT8CMP))
			ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							errmsg("graph property lookup identity is no longer valid")));
		{
			Bitmapset *columns = bms_make_singleton(keyatt);

			for (int i = 0; i < decoded->output_count; i++)
				if (decoded->outputs[i].kind == GGC_PGQ_OUTPUT_PROPERTY &&
					decoded->outputs[i].position == position)
				{
					const GgcPgqOutputMapping *mapping = &decoded->outputs[i];
					TupleDesc desc = RelationGetDescr(property->relation);
					if (mapping->attribute <= 0 || mapping->attribute > desc->natts)
						elog(ERROR, "invalid graph property column");
					Form_pg_attribute attr = TupleDescAttr(desc, mapping->attribute - 1);
					if (attr->attisdropped || attr->attbyval != mapping->typbyval ||
						attr->attlen != mapping->typlen)
						elog(ERROR, "graph property representation changed");
					columns = bms_add_member(columns, mapping->attribute);
				}
			if (!GgcSelectColumnsAllowed(relid, columns, GetUserId()))
				aclcheck_error(ACLCHECK_NO_PRIV, ACL_KIND_CLASS,
					RelationGetRelationName(property->relation));
			if (spec->kind == GGC_PGQ_OUTPUT_EDGE && !decoded->join.meet_position &&
				(!property->index ||
				 GgcProviderRefEqual(&decoded->stages[spec->position].primary.provider,
					&GetGgcGraphAdjProvider()->identity) ||
				 (decoded->has_reverse &&
				  GgcProviderRefEqual(&decoded->reverse_access[spec->position].provider,
					&GetGgcGraphAdjProvider()->identity))))
			{
				columns = bms_del_member(columns, keyatt);
				property->edge_projection = GgcFixedSetEdgeProjection(state->fixed,
					spec->position, relid, keyatt, columns);
			}
			bms_free(columns);
		}
		if (!property->edge_projection)
		{
			if (!property->index)
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								errmsg("graph property requires its original edge binding")));
			property->slot = graph_slot_create(property->relation, &estate->es_tupleTable);
			property->scan = index_beginscan(property->relation, property->index,
				estate->es_snapshot, 1, 0);
		}
		for (int i = 0; i < decoded->output_count; i++)
			if (decoded->outputs[i].kind == GGC_PGQ_OUTPUT_PROPERTY &&
				decoded->outputs[i].position == position)
				property->ncolumns++;
		property->columns = (PgqPropertyColumn *) palloc0(sizeof(*property->columns) * property->ncolumns);
		{
			int n = 0;

			for (int output = 0; output < decoded->output_count; output++)
			{
				const GgcPgqOutputMapping *mapping = &decoded->outputs[output];

				if (mapping->kind == GGC_PGQ_OUTPUT_PROPERTY && mapping->position == position)
				{
					PgqPropertyColumn *column = &property->columns[n++];

					column->output = output;
					column->attribute = mapping->attribute;
					column->typbyval = mapping->typbyval;
					column->typlen = mapping->typlen;
					property->has_byref |= !column->typbyval;
				}
			}
		}
	}
}

static void
pgq_reset_property_cache(PgqFixedScanState *state, PgqPropertyScan *property)
{
	Assert(state->property_cache_bytes >= property->cache_bytes);
	state->property_cache_bytes -= property->cache_bytes;
	property->cache_bytes = 0;
	property->cache_valid = false;
	property->identity_seen = false;
	if (property->cache_context)
	{
		MemoryContextDelete(property->cache_context);
		property->cache_context = NULL;
	}
}

/* Cache only explicitly requested columns, never a borrowed heap tuple, pin,
 * or expression result.  A too-wide row simply bypasses this optional cache.
 * The unique identity, relation, role and snapshot are fixed by this scan;
 * ReScan invalidates every entry, including command-ID/snapshot changes. */
static void
pgq_cache_property(PgqFixedScanState *state, PgqPropertyScan *property)
{
	Size available;
	Size bytes = 0;
	MemoryContext old;

	Assert(state->property_cache_bytes <= state->property_cache_budget);
	available = state->property_cache_budget - state->property_cache_bytes;
	Assert(property->identity_seen);
	for (int i = 0; i < property->ncolumns; i++)
	{
		PgqPropertyColumn *column = &property->columns[i];

		column->value = slot_getattr(property->slot, column->attribute, &column->isnull);
		if (!column->isnull && !column->typbyval)
		{
			Size size = datumGetSize(column->value, false, column->typlen);

			if (size > available || bytes > available - size)
				return;
			bytes += size;
		}
	}
	if (bytes)
	{
		/* Leave room for allocator headers/blocks before retaining Datums.
		 * Actual context space, not only payload size, is charged below. */
		if (bytes > available / 2 || available < ALLOCSET_SMALL_INITSIZE)
			return;
		property->cache_context = AllocSetContextCreate(
			state->css->ss.ps.state->es_query_cxt, "graph property cache",
			ALLOCSET_SMALL_SIZES);
		old = MemoryContextSwitchTo(property->cache_context);
		for (int i = 0; i < property->ncolumns; i++)
		{
			PgqPropertyColumn *column = &property->columns[i];

			if (!column->isnull && !column->typbyval)
				column->value = datumCopy(column->value, false, column->typlen);
		}
		MemoryContextSwitchTo(old);
		bytes = MemoryContextMemAllocated(property->cache_context, true);
		if (bytes > available)
		{
			MemoryContextDelete(property->cache_context);
			property->cache_context = NULL;
			return;
		}
	}
	property->cache_bytes = bytes;
	state->property_cache_bytes += bytes;
	property->cache_valid = true;
}

/* Values are owned by the caller's tuple context before the row is unpinned. */
static void
fill_property_slots(PgqFixedScanState *state, const GgcFixedResult *result,
					TupleTableSlot *slot, Bitmapset *needed)
{
	for (int i = 0; i < state->property_count; i++)
	{
		PgqPropertyScan *property = &state->properties[i];
		ScanKeyData key;
		int64 identity;
		bool required = needed == NULL;
		bool cached;

		for (int j = 0; !required && j < property->ncolumns; j++)
			required = bms_is_member(property->columns[j].output, needed);
		if (!required)
			continue;
		if (property->position >= result->hop_count +
			(property->kind == GGC_PGQ_OUTPUT_VERTEX))
			elog(ERROR, "graph predicate requested an unbound property");
		identity = property->kind == GGC_PGQ_OUTPUT_VERTEX ?
			result->vertices[property->position] : result->edges[property->position];

		CHECK_FOR_INTERRUPTS();
		if (property->edge_projection)
		{
			for (int j = 0; j < property->ncolumns; j++)
			{
				PgqPropertyColumn *column = &property->columns[j];
				Datum value;

				if (needed && !bms_is_member(column->output, needed))
					continue;
				if (!GgcFixedReadEdgeProjection(state->fixed, result, property->position,
						column->attribute, &value, &slot->tts_isnull[column->output]))
					elog(ERROR, "graph edge property lost its original binding");
				if (!slot->tts_isnull[column->output])
					slot->tts_values[column->output] = datumCopy(value,
						column->typbyval, column->typlen);
			}
			continue;
		}
		cached = property->cache_valid && property->cached_identity == identity;
		if (cached)
			property->hits++;
		else
		{
			bool repeated = property->identity_seen && property->cached_identity == identity;
			MemoryContext tuple_cxt = CurrentMemoryContext;

			if (property->cache_valid)
				pgq_reset_property_cache(state, property);
			Assert(property->cache_context == NULL && property->cache_bytes == 0);
			GgcIntegerScanKey(&key, property->index->rd_opcintype[0],
			BTEqualStrategyNumber, Int64GetDatum(identity));
			/*
			 * Index scan state (e.g. UBTree lastSelfModifiedItup, killedItems,
			 * fakeEstate/indexInfo for RecheckIndexTuple) must be allocated in
			 * the query context, never in the caller's per-tuple memory context.
			 */
			MemoryContextSwitchTo(state->css->ss.ps.state->es_query_cxt);
			index_rescan(property->scan, &key, 1, NULL, 0);
			if (!graph_index_getnext_slot(property->scan, ForwardScanDirection, property->slot) ||
				property->scan->xs_recheck)
			{
				MemoryContextSwitchTo(tuple_cxt);
				elog(ERROR, "graph property binding has no exact visible row");
			}
			MemoryContextSwitchTo(tuple_cxt);
			property->fetches++;
			property->cached_identity = identity;
			property->identity_seen = true;
			/* No attribute extraction, size calculation, or cache allocation
			 * for a new identity with by-reference columns.  Promote only on
			 * observed reuse; fixed-width by-value columns remain immediate.
			 * NULL by-reference columns use the same conservative policy. */
			if (repeated || !property->has_byref)
				pgq_cache_property(state, property);
		}
		for (int j = 0; j < property->ncolumns; j++)
		{
			PgqPropertyColumn *column = &property->columns[j];
			Datum value;

			if (needed && !bms_is_member(column->output, needed))
				continue;
			if (property->cache_valid)
			{
				value = column->value;
				slot->tts_isnull[column->output] = column->isnull;
			}
			else
				value = slot_getattr(property->slot, column->attribute,
					&slot->tts_isnull[column->output]);
			if (!slot->tts_isnull[column->output])
				slot->tts_values[column->output] = datumCopy(value,
					column->typbyval, column->typlen);
		}
		if (!cached)
		{
			MemoryContext tuple_cxt = CurrentMemoryContext;

			MemoryContextSwitchTo(state->css->ss.ps.state->es_query_cxt);
			ExecClearTuple(property->slot);
			index_rescan(property->scan, NULL, 1, NULL, 0);
			MemoryContextSwitchTo(tuple_cxt);
		}
	}
}

/* The same mapping populates final output and an early predicate's subset.
 * Future bindings must never be read from a partial prefix. */
static void
pgq_fill_binding_slot(PgqFixedScanState *state, const GgcFixedResult *result,
					  TupleTableSlot *slot, Bitmapset *needed)
{
	ExecClearTuple(slot);
	memset(slot->tts_isnull, true, sizeof(bool) * slot->tts_tupleDescriptor->natts);
	for (int column = 0; column < state->decoded->output_count; column++)
	{
		const GgcPgqOutputMapping *mapping = &state->decoded->outputs[column];
		GgcPgqOutputKind kind = mapping->kind;
		int position = mapping->position;

		if (needed && !bms_is_member(column, needed))
			continue;
		if (kind != GGC_PGQ_OUTPUT_PROPERTY && kind != GGC_PGQ_OUTPUT_FILTER_ONLY &&
			position >= result->hop_count + (kind == GGC_PGQ_OUTPUT_VERTEX))
			elog(ERROR, "graph predicate requested an unbound value");
		switch (kind)
		{
			case GGC_PGQ_OUTPUT_PROPERTY:
			case GGC_PGQ_OUTPUT_FILTER_ONLY:
				break;
			case GGC_PGQ_OUTPUT_VERTEX:
			case GGC_PGQ_OUTPUT_EDGE:
				slot->tts_values[column] = GgcIntegerKeyResult(
					kind == GGC_PGQ_OUTPUT_VERTEX ? result->vertices[position] : result->edges[position],
					TupleDescAttr(slot->tts_tupleDescriptor, column)->atttypid);
				slot->tts_isnull[column] = false;
				break;
			case GGC_PGQ_OUTPUT_PAYLOAD:
				slot->tts_isnull[column] = result->payload_nulls[position];
				if (!slot->tts_isnull[column])
					slot->tts_values[column] = datumCopy(result->payloads[position],
						mapping->typbyval, mapping->typlen);
				break;
			default:
				elog(ERROR, "invalid GraphExpandFixed output mapping");
		}
	}
	fill_property_slots(state, result, slot, needed);
	ExecStoreVirtualTuple(slot);
}

static bool
pgq_binding_qual(void *arg, const GgcFixedResult *binding,
				 const GgcBatchTupleView *candidate)
{
	PgqBindingQual *qual = (PgqBindingQual *) arg;
	MemoryContext old;
	bool accepted;

	CHECK_FOR_INTERRUPTS();
	ResetExprContext(qual->econtext);
	old = MemoryContextSwitchTo(qual->econtext->ecxt_per_tuple_memory);
	if (qual->columns)
		pgq_fill_binding_slot(qual->owner, binding, qual->slot, qual->columns);
	else
	{
		ExecClearTuple(qual->slot);
		ExecStoreVirtualTuple(qual->slot);
	}
	qual->econtext->ecxt_scantuple = qual->slot;
	accepted = ExecQual(qual->expression, qual->econtext, false);
	if (!accepted)
		qual->removed++;
	ExecClearTuple(qual->slot);
	MemoryContextSwitchTo(old);
	return accepted;
}

static void
pgq_init_binding_quals(PgqFixedScanState *state, EState *estate)
{
	List *expressions = state->plan->graph_exprs;
	GgcFixedBindingFilter *filters;
	TupleTableSlot *slot;
	ExprContext *econtext;

	if (list_length(expressions) != 3 * state->stage_count)
		return;
	if (state->endpoint_set)
		elog(ERROR, "endpoint sets cannot discard predicate history");
	filters = (GgcFixedBindingFilter *) palloc0(sizeof(*filters) * state->stage_count);
	state->binding_quals = (PgqBindingQual *) palloc0(sizeof(*state->binding_quals) * state->stage_count);
	slot = graph_virtual_slot_create(state->css->ss.ss_ScanTupleSlot->tts_tupleDescriptor, &estate->es_tupleTable);
	econtext = CreateExprContext(estate);
	for (uint32 i = 0; i < state->stage_count; i++)
	{
		PgqBindingQual *qual = &state->binding_quals[i];
		List *exprs = (List *) list_nth(expressions, 2 * state->stage_count + i);

		if (exprs == NIL)
			continue;
		qual->owner = state;
		qual->expression = graph_init_qual(exprs, &state->css->ss.ps);
		qual->slot = slot;
		qual->econtext = econtext;
		foreach_node(Var, var, pull_var_clause((Node *) exprs, PVC_REJECT_AGGREGATES, PVC_RECURSE_PLACEHOLDERS))
		{
			if (var->varno != INDEX_VAR || var->varattno <= 0 ||
				var->varattno > slot->tts_tupleDescriptor->natts)
				elog(ERROR, "graph predicate lost its scan column");
			qual->columns = bms_add_member(qual->columns, var->varattno - 1);
		}
		state->binding_qual_count += list_length(exprs);
		filters[i].accept = pgq_binding_qual;
		filters[i].arg = qual;
	}
	if (state->binding_qual_count)
		GgcFixedSetBindingFilters(state->fixed, filters, state->stage_count);
	pfree(filters);
}

static void
pgq_begin_fixed(GraphExpandState *node, EState *estate, int eflags)
{
	PgqFixedScanState *state = (PgqFixedScanState *) node->graph_state;
	GgcPgqPlan *decoded = state->decoded;
	GgcFixedStagePlan *stages = decoded->stages;
	GgcFixedExecOptions options = decoded->options;
	Plan	   *subplan;

	/* Metadata was validated before the framework initialized scan slots.
	 * Only live provider/catalog/permission checks remain at execution start. */
	state->join_mode = decoded->join_mode;
	state->endpoint_set = decoded->endpoint_set;
	state->stage_count = decoded->stage_count;
	state->pause_ms = decoded->pause_ms;
	subplan = (Plan *) linitial(state->plan->graph_plans);
	node->ss.ps.lefttree = ExecInitNode(subplan, estate, eflags);
	state->timing = (estate->es_instrument & INSTRUMENT_TIMER) != 0;
	if (state->endpoint_set &&
		node->ss.ss_ScanTupleSlot->tts_tupleDescriptor->natts != 1)
		elog(ERROR, "graph endpoint sets require one scalar target");
	if (decoded->wrapper_mode != 0)
		(void) graph_diagnostic_wrapper(
			graph_index_provider(stages[0].primary.index_relid),
			decoded->wrapper_mode, state->pause_ms);
	options.column_acl = state->join_mode &&
		(graph_index_provider(stages[0].primary.index_relid)->capabilities & GGC_CAP_COLUMN_ACL);
	/* This test frontend declares a configurable request budget for PGQ.
	 * The core setter never silently raises a caller-supplied hard limit.
	 * Explicit legacy fixed-executor fixtures retain their own budgets. */
	if (state->endpoint_set && state->join_mode)
	{
		options.max_parent_batch = Max(options.max_parent_batch, graph_endpoint_batch_size);
		options.batch_budget.max_endpoints = graph_endpoint_batch_size;
		options.batch_budget.max_candidates = Max(options.batch_budget.max_candidates, 128U);
		options.batch_budget.max_candidate_bytes = mul_size(
			options.batch_budget.max_candidates, sizeof(GgcAdjItemV2));
	}
	/* Prepared plans may have been made with the optional AGE route off.
	 * B-tree direction support must not silently widen that route's audited
	 * PGQ admission. The lower-level provider API is unchanged. */
	if (decoded->join.meet_position)
	{
		uint32		split = decoded->join.meet_position;
		uint32		nright = state->stage_count - split;
		GgcFixedStagePlan *reverse = (GgcFixedStagePlan *) palloc(sizeof(*reverse) * nright);

		/* The child plans enforce both anchors' quals. The wire decoder
		 * rejects local filters, payloads, or non-linear meet descriptors. */
		node->ss.ps.righttree = ExecInitNode((Plan *) lsecond(state->plan->graph_plans),
											 estate, eflags);
		for (uint32 i = 0; i < nright; i++)
			reverse[i] = stages[state->stage_count - 1 - i];
		state->fixed = GgcFixedBegin(node->ss.ps.lefttree, estate, stages, split, &options);
		options.anchor_attnum = decoded->join.meet_attnum;
		state->right = GgcFixedBegin(node->ss.ps.righttree, estate, reverse, nright, &options);
		GgcFixedSetEdgeIndexOnly(state->fixed, graph_edge_index_only);
		GgcFixedSetEdgeIndexOnly(state->right, graph_edge_index_only);
		state->meet = GgcMeetBegin(state->fixed, state->right, split, nright,
								   mul_size((Size) GRAPH_WORK_MEM, 1024),
								   decoded->output_count == 1 &&
								   decoded->outputs[0].kind == GGC_PGQ_OUTPUT_VERTEX &&
								   decoded->outputs[0].position == (int) split &&
								   !node->ss.ps.qual);
		state->meet_key_only = GgcMeetKeyOnly(state->meet);
		if (state->meet_key_only)
		{
			GgcFixedEnableMeetFast(state->fixed, graph_edge_index_only,
								   graph_btree_seek_hint, graph_btree_batch_route,
								   graph_btree_int8_compare);
			GgcFixedEnableMeetFast(state->right, graph_edge_index_only,
								   graph_btree_seek_hint, graph_btree_batch_route,
								   graph_btree_int8_compare);
		}
		return;
	}
	state->fixed = GgcFixedBegin(node->ss.ps.lefttree, estate, stages,
		state->stage_count, &options);
	if (state->join_mode && !state->endpoint_set)
		GgcFixedSetEdgeIndexOnly(state->fixed, graph_edge_index_only);
	if (decoded->has_reverse)
		GgcFixedSetUndirectedStages(state->fixed, decoded->reverse_access, state->stage_count);
	if (decoded->join.has_binding_positions)
	{
		bool needed = false;

		for (uint32 i = 0; i < state->stage_count; i++)
			needed |= decoded->join.input_positions[i] != i ||
				decoded->join.match_positions[i] >= 0;
		if (needed)
			GgcFixedSetBindingPositions(state->fixed, decoded->join.input_positions,
				decoded->join.match_positions, state->stage_count);
	}
	if (state->plan->graph_exprs)
		init_local_quals(state, estate);
	if (state->join_mode)
		init_property_scans(state, estate);
	pgq_init_binding_quals(state, estate);
	if (state->endpoint_set && node->ss.ps.qual)
		elog(ERROR, "endpoint sets cannot discard predicate history");
	if ((!state->join_mode || state->endpoint_set) && decoded->has_factor_budget)
	{
		Size bytes = decoded->factor_bytes;

		/* Like native GRAPH_WORK_MEM consumers, prepared queries use the executor's
		 * current limit, not the value captured when the plan was created. */
		if (state->join_mode && state->endpoint_set)
			bytes = mul_size((Size) GRAPH_WORK_MEM, 1024);
		if (state->endpoint_set)
		{
			if (!bytes || !GgcFixedEnableEndpointSet(state->fixed, bytes))
				ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								errmsg("ineligible graph endpoint-set request")));
			GgcFixedSetProbeBatching(state->fixed, graph_edge_probe_batch,
				graph_vertex_probe_batch);
			GgcFixedSetEndpointPipeline(state->fixed, graph_endpoint_pipeline,
				state->join_mode ? graph_endpoint_batch_size : 32, graph_vertex_batch_size);
			GgcFixedSetRangeProbes(state->fixed, graph_edge_range_probe, graph_vertex_range_probe);
			GgcFixedSetVertexPointerSort(state->fixed, graph_vertex_pointer_sort);
			GgcFixedSetBtreeSeekHint(state->fixed, graph_btree_seek_hint);
			GgcFixedSetBtreeBatchOptions(state->fixed, graph_btree_batch_route,
									   graph_btree_int8_compare);
			GgcFixedSetEdgeIndexOnly(state->fixed, graph_edge_index_only);
			return;
		}
		if (bytes)
			(void) GgcFixedEnableFactorized(state->fixed, bytes);
	}
	if (!state->join_mode)
	{
		Datum *zero_values;

		state->payload_array.array_context = estate->es_query_cxt;
		state->array_layout_enabled = GgcFixedIsFactorized(state->fixed);
		state->array_fused = GgcFixedEnableArrayOutput(state->fixed,
			node->ss.ss_ScanTupleSlot, node->ss.ps.ps_ExprContext);
		if (state->array_fused)
			return;
		zero_values = (Datum *) palloc0(sizeof(Datum) * (state->stage_count + 1));
		state->array_vertices = construct_array(zero_values, state->stage_count + 1,
			INT8OID, sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE);
		state->array_edges = construct_array(zero_values, state->stage_count,
			INT8OID, sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE);
		state->payload_array.array_payloads = (Datum *) palloc(sizeof(Datum) * state->stage_count);
		pfree(zero_values);
	}
}

/* The diagnostic interface's payload column is text[].  Copy packed text
 * directly into its flat array representation, avoiding a detoast allocation
 * for every short varlena in every result.  External/compressed values still
 * go through the normal detoaster, in the caller's per-tuple context. */

/* Reuse a non-NULL flat array's layout, never its values. Every changed
 * payload is checked for NULL, external/compressed representation and exact
 * length before copying actual bytes. No heap/DAG pointer is cached here.
 * Changing sizes or NULLs falls back to the original full array builder. */
static ArrayType *
build_layout_payload_array(PgqFixedScanState *state, const GgcFixedResult *result)
{
	uint32 last = result->hop_count - 1;
	bool new_prefix = !state->payload_array.array_prefix_valid ||
		state->payload_array.array_prefix_ordinal != result->prefix_ordinal;
	ArrayType *array = state->payload_array.array_payload_buffer;
	char *dest;

	if (state->array_layout_valid)
	{
		dest = ARR_DATA_PTR(array) + (new_prefix ? 0 : state->payload_array.array_prefix_bytes);
		for (uint32 i = new_prefix ? 0 : last; i < result->hop_count; i++)
		{
			struct varlena *value;
			Size length;

			if (result->payload_nulls[i])
				goto rebuild;
			value = (struct varlena *) DatumGetPointer(result->payloads[i]);
			if (VARATT_IS_EXTERNAL(value) || VARATT_IS_COMPRESSED(value))
				goto rebuild;
			length = VARSIZE_ANY_EXHDR(value);
			if (length + VARHDRSZ != state->array_element_sizes[i])
				goto rebuild;
			memcpy(dest + VARHDRSZ, VARDATA_ANY(value), length);
			dest += INTALIGN(state->array_element_sizes[i]);
		}
		state->payload_array.array_prefix_valid = true;
		state->payload_array.array_prefix_ordinal = result->prefix_ordinal;
		state->array_layout_updates++;
		return array;
	}

rebuild:
	/* Earlier fields may already contain the new row. Force a full rebuild
	 * on a rejected in-place attempt; reusing the old prefix would be unsafe. */
	if (state->array_layout_valid)
		state->payload_array.array_prefix_valid = false;
	state->array_layout_valid = false;
	array = GgcFixedBuildPayloadArray(&state->payload_array, result);
	state->array_layout_rebuilds++;
	if (!ARR_HASNULL(array))
	{
		if (!state->array_element_sizes)
			state->array_element_sizes = (uint32 *) MemoryContextAlloc(state->payload_array.array_context,
				mul_size(result->hop_count, sizeof(uint32)));
		dest = ARR_DATA_PTR(array);
		for (uint32 i = 0; i < result->hop_count; i++)
		{
			state->array_element_sizes[i] = VARSIZE(dest);
			dest += INTALIGN(state->array_element_sizes[i]);
		}
		state->array_layout_valid = true;
	}
	return array;
}

static TupleTableSlot *
pgq_exec_fixed(GraphExpandState *node)
{
	PgqFixedScanState *state = (PgqFixedScanState *) node->graph_state;
	GgcFixedResult result;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;
	ExprContext *econtext = node->ss.ps.ps_ExprContext;
	MemoryContext old;

	instr_time	started;
	instr_time	finished;
	bool		found;
	int64		endpoint_anchor = 0;
	int64		endpoint = 0;

	if (node->ss.ps.ps_vec_TupFromTlist)
	{
		ExprDoneCond is_done;
		TupleTableSlot *res = ExecProject(node->ss.ps.ps_ProjInfo, &is_done);
		if (is_done == ExprMultipleResult)
			return res;
		node->ss.ps.ps_vec_TupFromTlist = false;
	}

next_binding:
	CHECK_FOR_INTERRUPTS();
	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);
	if (state->endpoint_set)
		found = GgcFixedNextEndpoint(state->fixed, &endpoint_anchor, &endpoint);
	else if (state->meet_key_only)
		found = GgcMeetNextKey(state->meet, &endpoint);
	else if (state->meet)
		found = GgcMeetNext(state->meet, &result);
	else
		found = GgcFixedNext(state->fixed, &result);
	if (state->timing)
	{
		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		state->fixed_call_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	if (!found)
		return NULL;
	if (state->endpoint_set || state->meet_key_only)
	{
		if (state->timing)
			INSTR_TIME_SET_CURRENT_FAST(started);
		ResetExprContext(econtext);
		ExecClearTuple(slot);
		slot->tts_values[0] = GgcIntegerKeyResult(endpoint,
			TupleDescAttr(slot->tts_tupleDescriptor, 0)->atttypid);
		slot->tts_isnull[0] = false;
		ExecStoreVirtualTuple(slot);
		econtext->ecxt_scantuple = slot;
		goto project_result;
	}
	if (state->array_fused)
	{
		/* Next has reset the per-tuple context and filled final owned arrays.
		 * Projection still executes exactly once, after result production. */
		if (node->ss.ps.ps_ProjInfo)
		{
			ExprDoneCond is_done;
			TupleTableSlot *res = ExecProject(node->ss.ps.ps_ProjInfo, &is_done);
			if (is_done == ExprEndResult)
				goto next_binding;
			node->ss.ps.ps_vec_TupFromTlist = (is_done == ExprMultipleResult);
			return res;
		}
		return slot;
	}
	if (state->timing)
		INSTR_TIME_SET_CURRENT_FAST(started);
	ResetExprContext(econtext);
	old = MemoryContextSwitchTo(econtext->ecxt_per_tuple_memory);
	if (state->join_mode)
	{
		pgq_fill_binding_slot(state, &result, slot, NULL);
		econtext->ecxt_scantuple = slot;
		MemoryContextSwitchTo(old);
		if (!ExecQual(node->ss.ps.qual, econtext, false))
		{
			InstrCountFiltered1(node, 1);
			ExecClearTuple(slot);
			if (state->timing)
			{
				INSTR_TIME_SET_CURRENT_FAST(finished);
				INSTR_TIME_SUBTRACT(finished, started);
				state->result_build_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
			}
			goto next_binding;
		}
		goto project_result;
	}
	ExecClearTuple(slot);
	memcpy(ARR_DATA_PTR(state->array_vertices), result.vertices,
		   sizeof(int64) * (result.hop_count + 1));
	memcpy(ARR_DATA_PTR(state->array_edges), result.edges,
		   sizeof(int64) * result.hop_count);
	slot->tts_values[0] = Int64GetDatum(result.vertices[0]);
	slot->tts_isnull[0] = false;
	slot->tts_values[1] = PointerGetDatum(state->array_vertices);
	slot->tts_isnull[1] = false;
	slot->tts_values[2] = PointerGetDatum(state->array_edges);
	slot->tts_isnull[2] = false;
	slot->tts_values[3] = PointerGetDatum(state->array_layout_enabled ?
		build_layout_payload_array(state, &result) : GgcFixedBuildPayloadArray(&state->payload_array, &result));
	slot->tts_isnull[3] = false;
	ExecStoreVirtualTuple(slot);
	econtext->ecxt_scantuple = slot;
	MemoryContextSwitchTo(old);

project_result:
	if (node->ss.ps.ps_ProjInfo)
	{
		ExprDoneCond is_done;
		TupleTableSlot *res = ExecProject(node->ss.ps.ps_ProjInfo, &is_done);
		if (is_done == ExprEndResult)
		{
			if (state->timing)
			{
				INSTR_TIME_SET_CURRENT_FAST(finished);
				INSTR_TIME_SUBTRACT(finished, started);
				state->result_build_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
			}
			goto next_binding;
		}
		node->ss.ps.ps_vec_TupFromTlist = (is_done == ExprMultipleResult);
		slot = res;
	}
	if (state->timing)
	{
		INSTR_TIME_SET_CURRENT_FAST(finished);
		INSTR_TIME_SUBTRACT(finished, started);
		state->result_build_us += INSTR_TIME_GET_MILLISEC(finished) * 1000.0;
	}
	return slot;
}

static void
pgq_end_fixed(GraphExpandState *node)
{
	PgqFixedScanState *state = (PgqFixedScanState *) node->graph_state;

	if (state->meet)
	{
		GgcMeetEnd(state->meet);
		GgcFixedEnd(state->right);
		ExecEndNode(node->ss.ps.righttree);
		state->meet = NULL;
		state->right = NULL;
	}
	GgcFixedEnd(state->fixed);
	state->fixed = NULL;
	for (int i = 0; i < state->property_count; i++)
	{
		PgqPropertyScan *property = &state->properties[i];

		pgq_reset_property_cache(state, property);
		if (property->scan)
		{
			ExecClearTuple(property->slot);
			index_endscan(property->scan);
		}
		if (property->index)
			index_close(property->index, NoLock);
		table_close(property->relation, NoLock);
	}
	ExecEndNode(node->ss.ps.lefttree);
}

static void
pgq_rescan_fixed(GraphExpandState *node)
{
	PgqFixedScanState *state = (PgqFixedScanState *) node->graph_state;

	node->ss.ps.ps_vec_TupFromTlist = false;
	for (int i = 0; i < state->property_count; i++)
		pgq_reset_property_cache(state, &state->properties[i]);
	if (state->meet)
		GgcMeetRescan(state->meet);
	else
		GgcFixedRescan(state->fixed);
	state->payload_array.array_prefix_valid = false;
	state->array_layout_valid = false;
}

static void
pgq_explain_fixed(GraphExpandState *node, List *ancestors, ExplainState *es)
{
	PgqFixedScanState *state = (PgqFixedScanState *) node->graph_state;
	const GgcPgqJoinMetadata *meta = &state->decoded->join;
	const char *logical;
	const char *physical;
	const char *cost;

	graph_explain_property_int64("Graph Stages", NULL, state->stage_count, es);
	ExplainPropertyText("Graph Stage Model", state->meet ?
						"two fixed expansions with hash meet" : "generic fixed-N loop", es);
	ExplainPropertyText("Graph Batch Pipeline", "endpoint + candidate/heap-page", es);
	if (meta->has_binding_positions)
	{
		StringInfoData inputs;
		StringInfoData matches;
		uint64 rejections = 0;

		initStringInfo(&inputs);
		initStringInfo(&matches);
		for (uint32 i = 0; i < state->stage_count; i++)
		{
			appendStringInfo(&inputs, "%s%u", i ? ", " : "", meta->input_positions[i]);
			appendStringInfo(&matches, "%s%d", i ? ", " : "", meta->match_positions[i]);
			if (!state->meet)
				rejections += GgcFixedGetBoundKeyRejections(state->fixed, i);
		}
		if (meta->idp_rounds)
		{
			ExplainPropertyText("Graph Search", "IDP", es);
			graph_explain_property_bool("Graph Direct AUTO Search", meta->direct_idp, es);
			graph_explain_property_int64("Graph IDP Transitions", NULL, meta->idp_transitions, es);
			graph_explain_property_int64("Graph IDP States", NULL, meta->idp_states, es);
			graph_explain_property_int64("Graph IDP Rounds", NULL, meta->idp_rounds, es);
		}
		graph_explain_property_int64("Graph Anchor Position", NULL, meta->anchor_position, es);
		graph_explain_property_int64("Graph Plan Candidates", NULL, meta->candidates, es);
		graph_explain_property_int64("Graph Candidate Budget", NULL, meta->candidate_budget, es);
		graph_explain_property_bool("Graph Enumeration Limited", meta->enumeration_limited, es);
		if (state->meet)
		{
			graph_explain_property_int64("Graph Meet Position", NULL, meta->meet_position, es);
			if (state->meet_key_only)
			{
				graph_explain_property_bool("Graph Meet Key Only", true, es);
				if (es->analyze)
					graph_explain_property_uint64("Graph Meet Vertex Checks", NULL,
											GgcMeetVertexChecks(state->meet), es);
			}
			graph_explain_property_int64("Graph Right Anchor Position", NULL, state->stage_count, es);
			if (es->analyze)
			{
				graph_explain_property_uint64("Graph Meet Batches", NULL, GgcMeetBatches(state->meet), es);
				graph_explain_property_uint64("Graph Meet Rows", NULL, GgcMeetRows(state->meet), es);
			}
		}
		else
		{
			ExplainPropertyText("Graph Input Positions", inputs.data, es);
			ExplainPropertyText("Graph Bound-Key Positions", matches.data, es);
			if (es->analyze)
				graph_explain_property_uint64("Graph Bound-Key Rejections", NULL, rejections, es);
		}
		pfree(inputs.data);
		pfree(matches.data);
	}
	{
		StringInfoData directions;
		StringInfoData indexes;
		bool extended = false;

		initStringInfo(&directions);
		initStringInfo(&indexes);
		for (uint32 i = 0; i < state->stage_count; i++)
		{
			const GgcFixedStagePlan *stage = &state->decoded->stages[i];
			Oid reverse = state->decoded->reverse_access[i].index_relid;
			bool undirected = OidIsValid(reverse);
			bool incoming = stage->direction == GGC_IN;

			if (i)
			{
				appendStringInfoString(&directions, ", ");
				appendStringInfoString(&indexes, ", ");
			}
			appendStringInfoString(&directions, undirected ? "UNDIRECTED" : incoming ? "IN" : "OUT");
			appendStringInfoString(&indexes, get_rel_name(stage->primary.index_relid));
			if (undirected)
				appendStringInfo(&indexes, "+%s", get_rel_name(reverse));
			extended |= undirected || incoming;
		}
		if (extended)
		{
			ExplainPropertyText("Graph Stage Directions", directions.data, es);
			ExplainPropertyText("Graph Stage Indexes", indexes.data, es);
		}
		pfree(directions.data);
		pfree(indexes.data);
	}
	if (state->plan->scan.plan.qual || state->binding_qual_count)
		graph_explain_property_int64("Graph Binding Filters", NULL,
			list_length(state->plan->scan.plan.qual) + state->binding_qual_count, es);
	if (state->binding_qual_count)
	{
		uint64 removed = 0;

		graph_explain_property_int64("Graph Early Binding Filters", NULL, state->binding_qual_count, es);
		for (uint32 i = 0; i < state->stage_count; i++)
			removed += state->binding_quals[i].removed;
		if (es->analyze)
			graph_explain_property_uint64("Graph Early Binding Rows Removed", NULL, removed, es);
	}
	if (state->property_count)
	{
		uint64 fetches = 0;
		uint64 hits = 0;
		int scans = 0;

		for (int i = 0; i < state->property_count; i++)
		{
			scans += state->properties[i].scan != NULL;
			fetches += state->properties[i].fetches;
			hits += state->properties[i].hits;
		}
		graph_explain_property_int64("Graph Property Scans", NULL, scans, es);
		if (state->property_count > scans)
			graph_explain_property_int64("Graph Edge Property Bindings", NULL,
				state->property_count - scans, es);
		if (es->analyze)
		{
			graph_explain_property_uint64("Graph Property Fetches", NULL, fetches, es);
			graph_explain_property_uint64("Graph Property Cache Hits", NULL, hits, es);
		}
	}
	if (state->local_qual_count)
	{
		uint64 removed = 0;

		graph_explain_property_int64("Graph Local Filters", NULL, state->local_qual_count, es);
		if (es->analyze)
		{
			for (uint32 i = 0; i < 2 * state->stage_count; i++)
				removed += state->local_quals[i].removed;
			graph_explain_property_int64("Graph Local Filter Rows Removed", NULL, removed, es);
		}
	}
		if (GgcFixedIsFactorized(state->fixed))
	{
		ExplainPropertyText("Graph Prefix Representation", state->endpoint_set ?
			"exact-k WALK endpoint sets (unordered)" : "factorized WALK (unordered)", es);
		graph_explain_property_int64("Factorized Peak Bytes", NULL,
			GgcFixedFactorizedPeakBytes(state->fixed), es);
		graph_explain_property_int64("Factorized Arcs", NULL,
			GgcFixedFactorizedArcs(state->fixed), es);
		if (es->analyze)
		{
			if (state->array_fused)
				GgcFixedGetArrayOutputStats(state->fixed,
					&state->array_layout_updates, &state->array_layout_rebuilds);
			graph_explain_property_bool("Fused Array Output", state->array_fused, es);
			graph_explain_property_int64("Payload Layout Updates", NULL,
				state->array_layout_updates, es);
			graph_explain_property_int64("Payload Layout Rebuilds", NULL,
				state->array_layout_rebuilds, es);
		}
	}
	if (es->analyze && state->timing)
		ExplainPropertyText("Graph Delivery Timing",
			psprintf("fixed_call_us=%.3f result_build_us=%.3f",
				state->fixed_call_us, state->result_build_us), es);
	if (state->join_mode)
	{
		switch (meta->logical_state)
		{
			case GGC_STATS_READY: logical = "READY"; break;
			case GGC_STATS_PARTIAL: logical = "PARTIAL"; break;
			case GGC_STATS_STALE: logical = "STALE"; break;
			default: logical = "MISSING"; break;
		}
		switch (meta->physical_state)
		{
			case GGC_STATS_READY: physical = "READY"; break;
			case GGC_STATS_PARTIAL: physical = "PARTIAL"; break;
			case GGC_STATS_STALE: physical = "STALE"; break;
			default: physical = "MISSING"; break;
		}
		switch (meta->cost_state)
		{
			case GGC_STATS_READY: cost = "READY"; break;
			case GGC_STATS_PARTIAL: cost = "PARTIAL"; break;
			case GGC_STATS_STALE: cost = "STALE"; break;
			default: cost = "MISSING"; break;
		}
		ExplainPropertyText("Graph Statistics",
			psprintf("logical=%s generation=" UINT64_FORMAT
					 " physical=%s generation=" UINT64_FORMAT
					 " cost=%s",
					 logical, meta->logical_generation,
					 physical, meta->physical_generation, cost), es);
		ExplainPropertyText("Graph Confidence",
			meta->uncertainty_unknown ? "unknown" : "ready", es);
		ExplainPropertyText("Graph Cost Profile",
			meta->calibrated ?
			psprintf("calibrated v%u generation " UINT64_FORMAT,
					 meta->cost_profile_version, meta->cost_generation) :
			psprintf("default v%u", meta->cost_profile_version), es);
		graph_explain_property_int64("Graph Covered Relids", NULL,
			meta->covered_relids, es);
		graph_explain_property_int64("Graph Consumed Quals", NULL,
			meta->consumed_quals, es);
		graph_explain_property_int64("Graph Required Outer", NULL,
			meta->required_outer, es);
	}
	if (es->analyze && state->fixed)
	{
		GgcFixedInstrumentation instrumentation;
		uint64		deltas;
		uint64		skips;

		GgcFixedGetInstrumentation(state->fixed, &instrumentation);
		if (state->meet)
		{
			GgcFixedInstrumentation right;
			GgcFixedStageInstrumentation *stages;

			GgcFixedGetInstrumentation(state->right, &right);
			stages = (GgcFixedStageInstrumentation *) palloc(sizeof(*stages) * state->stage_count);
			memcpy(stages, instrumentation.stages, sizeof(*stages) * instrumentation.stage_count);
			for (uint32 i = 0; i < right.stage_count; i++)
				stages[state->stage_count - 1 - i] = right.stages[i];
			instrumentation.stages = stages;
			instrumentation.stage_count = state->stage_count;
			instrumentation.startup_revalidations += right.startup_revalidations;
			instrumentation.startup_fallbacks += right.startup_fallbacks;
			instrumentation.rescan_revalidations += right.rescan_revalidations;
			instrumentation.runtime_retries += right.runtime_retries;
			instrumentation.anchor_batches += right.anchor_batches;
			instrumentation.anchor_bindings += right.anchor_bindings;
			instrumentation.expanded_edges += right.expanded_edges;
			instrumentation.output_bindings = GgcMeetRows(state->meet);
			instrumentation.peak_frontier_bindings = Max(instrumentation.peak_frontier_bindings,
														right.peak_frontier_bindings);
			graph_explain_property_uint64("Graph Left Rescans", NULL, instrumentation.rescan_count, es);
			instrumentation.rescan_count = right.rescan_count;
		}
		GgcFixedGetEndpointReuse(state->fixed, &deltas, &skips);
		if (GgcFixedGetVertexMaskScans(state->fixed))
			graph_explain_property_int64("Graph Vertex Bitmap Scans", NULL,
				GgcFixedGetVertexMaskScans(state->fixed), es);
		if (GgcFixedGetBatchedEdges(state->fixed))
			graph_explain_property_int64("Graph Same-Block Extra Edges", NULL,
				GgcFixedGetBatchedEdges(state->fixed), es);
		if (deltas)
			graph_explain_property_int64("Graph Delta Expansions", NULL, deltas, es);
		if (skips)
			graph_explain_property_int64("Graph Fixed Point Skipped Hops", NULL, skips, es);
		graph_explain_property_int64("Graph Startup Revalidations", NULL,
			instrumentation.startup_revalidations, es);
		{
			uint64		reuses = GgcFixedGetStartupMetadataReuses(state->fixed);

			if (state->right)
				reuses += GgcFixedGetStartupMetadataReuses(state->right);
			if (reuses)
				graph_explain_property_uint64("Graph Startup Metadata Reuses", NULL, reuses, es);
		}
		graph_explain_property_int64("Graph Startup Fallbacks", NULL,
			instrumentation.startup_fallbacks, es);
		graph_explain_property_int64("Graph Rescans", NULL,
			instrumentation.rescan_count, es);
		graph_explain_property_int64("Graph Rescan Revalidations", NULL,
			instrumentation.rescan_revalidations, es);
		graph_explain_property_int64("Graph Runtime Retries", NULL,
			instrumentation.runtime_retries, es);
		graph_explain_property_int64("Anchor Batches", NULL,
			instrumentation.anchor_batches, es);
		graph_explain_property_int64("Anchor Bindings", NULL,
			instrumentation.anchor_bindings, es);
		graph_explain_property_int64("Expanded Edges", NULL,
			instrumentation.expanded_edges, es);
		graph_explain_property_int64("Output Bindings", NULL,
			instrumentation.output_bindings, es);
		graph_explain_property_int64("Peak Frontier Bindings", NULL,
			instrumentation.peak_frontier_bindings, es);
		for (uint32 i = 0; i < instrumentation.stage_count; i++)
		{
			const GgcFixedStageInstrumentation *stage = &instrumentation.stages[i];
			char	   *label = psprintf("Stage %u Batch Summary", i + 1);
			char	   *value = psprintf(
				"executions=%llu input=%llu requests=%llu candidates=%llu pages=%llu output=%llu startup_fallback=%s handles=%llu scope_fallbacks=%llu directory=%llu direct_refs=%llu",
				(unsigned long long) stage->executions,
				(unsigned long long) stage->input_bindings,
				(unsigned long long) stage->batch.endpoint_requests,
				(unsigned long long) stage->batch.candidates_received,
				(unsigned long long) stage->batch.heap_page_groups,
				(unsigned long long) stage->output_bindings,
				stage->startup_fallback ? "true" : "false",
				(unsigned long long) stage->handle_inputs,
				(unsigned long long) stage->handle_scope_fallbacks,
				(unsigned long long) stage->batch.provider_directory_lookups,
				(unsigned long long) stage->batch.provider_ref_direct_lookups);

			ExplainPropertyText(label, value, es);
			if (GgcFixedGetIndexLeaseBatches(state->fixed, i))
			{
				char *lease_label = psprintf("Stage %u Index Lease Batches", i + 1);

				graph_explain_property_uint64(lease_label, NULL,
					GgcFixedGetIndexLeaseBatches(state->fixed, i), es);
			}
			if (GgcFixedGetDirectIndexBatches(state->fixed, i))
			{
				char *direct_label = psprintf("Stage %u Direct Index Batches", i + 1);

				graph_explain_property_uint64(direct_label, NULL,
					GgcFixedGetDirectIndexBatches(state->fixed, i), es);
			}
			if (stage->batch.batch_setup_us > 0 ||
				stage->batch.provider_getnext_us > 0 ||
				stage->batch.heap_restore_us > 0 ||
				stage->binding_extend_us > 0)
			{
				char *timing_label = psprintf("Stage %u Component Timing", i + 1);
				char *timing_value = psprintf(
					"setup_us=%.3f provider_us=%.3f heap_us=%.3f extend_us=%.3f fetches=%llu restore_peak=%zu",
					stage->batch.batch_setup_us,
					stage->batch.provider_getnext_us,
					stage->batch.heap_restore_us,
					stage->binding_extend_us,
					(unsigned long long) stage->batch.tableam_fetches,
					stage->batch.peak_restore_bytes);

				ExplainPropertyText(timing_label, timing_value, es);
			}
			if (stage->vertex_probes || stage->vertex_index_only || stage->vertex_heap_fetches)
			{
				char *vertex_label = psprintf("Stage %u Vertex Visibility", i + 1);
				char *vertex_value = psprintf("probes=%llu rejected=%llu index_only=%llu heap_fetches=%llu scan_starts=%llu",
					(unsigned long long) stage->vertex_probes,
					(unsigned long long) stage->vertex_rejections,
					(unsigned long long) stage->vertex_index_only,
					(unsigned long long) stage->vertex_heap_fetches,
					(unsigned long long) stage->vertex_scan_starts);

				ExplainPropertyText(vertex_label, vertex_value, es);
			}
			if (stage->edge_array_batches || stage->vertex_array_batches)
				ExplainPropertyText(psprintf("Stage %u Array Probes", i + 1),
					psprintf("edge_batches=%llu vertex_batches=%llu",
						(unsigned long long) stage->edge_array_batches,
						(unsigned long long) stage->vertex_array_batches), es);
			if (stage->edge_range_batches || stage->vertex_range_batches)
				ExplainPropertyText(psprintf("Stage %u Range Probes", i + 1),
					psprintf("edge_ranges=%llu vertex_ranges=%llu",
						(unsigned long long) stage->edge_range_batches,
						(unsigned long long) stage->vertex_range_batches), es);
			if (stage->vertex_pointer_sorts)
				ExplainPropertyText(psprintf("Stage %u Vertex Pointer Sort", i + 1),
					psprintf("pointer_sorts=%llu",
						(unsigned long long) stage->vertex_pointer_sorts), es);
			if (stage->endpoint_chunks)
				ExplainPropertyText(psprintf("Stage %u Endpoint Pipeline", i + 1),
					psprintf("chunks=%llu chunk_rows=%llu direct_calls=%llu leases=%llu memory_checks=%llu",
						(unsigned long long) stage->endpoint_chunks,
						(unsigned long long) stage->chunk_rows,
						(unsigned long long) stage->direct_calls,
						(unsigned long long) stage->lease_acquisitions,
						(unsigned long long) stage->memory_checks), es);
			if (stage->batch.provider_slot_dereferences ||
				(state->endpoint_set && (stage->edge_index_only || stage->edge_heap_fetches)))
				ExplainPropertyText(psprintf("Stage %u Edge Read", i + 1),
					psprintf("edge_index_only=%llu edge_heap_fetches=%llu",
						(unsigned long long) stage->edge_index_only,
						(unsigned long long) (stage->edge_heap_fetches +
							(stage->batch.provider_slot_dereferences ? stage->batch.tableam_fetches : 0))), es);
		}
	}
}
