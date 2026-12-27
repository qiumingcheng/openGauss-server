/*
 * Meet two admitted prefixes of a non-repeating path.  Materialize only
 * integer identities.  A regular Fixed path handles all other projections,
 * any unowned predicates, bound-key checks and undirected expansions.
 */
static bool
pgq_meet_keys_only(GgcFixedProgram *program, RelOptInfo *joinrel)
{
	foreach_node(Var, var, pull_var_clause((Node *) joinrel->reltarget->exprs, PVC_REJECT_AGGREGATES, PVC_RECURSE_PLACEHOLDERS))
	{
		GgcVariable *v = pgq_rti_variable(program, var->varno);

		if (!v || (var->varattno != v->identity_attnum &&
				   (v->entity_kind != GGC_EDGE ||
					(var->varattno != v->source_attnum &&
					 var->varattno != v->destination_attnum))))
			return false;
	}
	return true;
}

/* The last stage of a full chain contains the *other* end's conditions,
 * including propagated endpoint constants.  It is never used.  Checking
 * both prefixes proves that every retained stage is free of local quals.
 * The child paths still evaluate all conditions on their own anchors. */
static bool
pgq_meet_clean_prefix(GraphExpandPath *arm, int count)
{
	List	   *quals = (List *) list_nth(arm->graph_private, 3);
	Path	   *anchor = (Path *) linitial(arm->graph_paths);

	if (!anchor->parent->baserestrictinfo || !bms_is_empty(PATH_REQ_OUTER(anchor)))
		return false;
	if (quals)
		for (int i = 0; i < 2 * (count - 1); i++)
			if (list_nth(quals, i) != NIL)
				return false;
	return true;
}

/* The anchor paths and per-stage native index costs have already been
 * computed for both directions.  Price each possible cut, charging right
 * hash construction, left rescans on overflow, and bag reconstruction.
 * The meet is one extra candidate, not a forced replacement. */
static bool
pgq_offer_meet(PlannerInfo *root, RelOptInfo *joinrel, PgqMeetArm *arms,
			   int n, const GgcIdpResult *search)
{
	GraphExpandPath *left = arms[0].path;
	GraphExpandPath *right = arms[1].path;
	Path	   *outer;
	Path	   *inner;
	Cost		prefix = 0;
	Cost		suffix[GGC_IDP_MAX_EDGES];
	Cost		best = DBL_MAX;
	RouteRegionConfig *region = route_auto_active ? route_region(root) : NULL;
	Cost		startup = 0;
	int			split = 0;
	GraphExpandPath *path;
	List	   *metadata;
	List	   *stages = NIL;
	List	   *forward;
	List	   *reverse;

	if (!left || !right || !pgq_meet_clean_prefix(left, n) ||
		!pgq_meet_clean_prefix(right, n) ||
		!pgq_meet_keys_only(root->parse->graph_program, joinrel))
		return false;
	outer = (Path *) linitial(left->graph_paths);
	inner = (Path *) linitial(right->graph_paths);
	if (region && region->direct_idp &&
		(!pgq_single_anchor(root, outer->parent) || !pgq_single_anchor(root, inner->parent)))
		return false;
	suffix[0] = inner->total_cost;
	for (int i = 1; i < n; i++)
		suffix[i] = suffix[i - 1] + arms[1].stages[i - 1].total_cost;
	prefix = outer->total_cost;
	for (int i = 1; i < n; i++)
	{
		double		lrows = arms[0].stages[i - 1].next_bindings;
		double		rrows = arms[1].stages[n - i - 1].next_bindings;
		Size		capacity = Min(mul_size((Size) GRAPH_WORK_MEM, 1024), MaxAllocSize) /
			GgcMeetRowBytes(n - i);
		double		batches = Max(1, ceil(rrows / capacity));
		Cost		build = suffix[n - i] + rrows * (u_sess->attr.attr_sql.cpu_tuple_cost + u_sess->attr.attr_sql.cpu_operator_cost);
		Cost		cost;

		prefix += arms[0].stages[i - 1].total_cost;
		if (region && region->direct_idp &&
			(!pgq_idp_prefix_fits(arms[0].stages, i, region->input_scan_cost) ||
			 !pgq_idp_prefix_fits(arms[1].stages, n - i, region->input_scan_cost)))
			continue;
		cost = build + batches * (prefix + lrows * u_sess->attr.attr_sql.cpu_operator_cost) +
			left->path.rows * (u_sess->attr.attr_sql.cpu_tuple_cost + n * u_sess->attr.attr_sql.cpu_operator_cost);
		if (cost < best)
		{
			best = cost;
			startup = build + outer->startup_cost;
			for (int j = 0; j < i; j++)
				startup += arms[0].stages[j].startup_cost;
			split = i;
		}
	}
	if (!split)
		return false;

	/* The wire uses logical positions for output mapping and invalidation.
	 * The executor iterates the right suffix in descending position order. */
	forward = linitial_node(List, left->graph_private);
	reverse = linitial_node(List, right->graph_private);
	for (int i = 0; i < n; i++)
		stages = lappend(stages, i < split ? list_nth(forward, i) :
						 list_nth(reverse, n - 1 - i));
	metadata = list_copy(lthird_node(List, left->graph_private));
	/* Never advertise one arm's statistics as covering incompatible
	 * generations, mappings or calibration on the other arm. */
	{
		List	   *other = lthird_node(List, right->graph_private);

		for (int i = 1; i <= 3; i++)
			if (!equal(list_nth(metadata, i), list_nth(other, i)) ||
				!equal(list_nth(metadata, i + 5), list_nth(other, i + 5)))
			{
				lfirst(list_nth_cell(metadata, i)) = makeInteger(GGC_STATS_PARTIAL);
				lfirst(list_nth_cell(metadata, i + 5)) = makeString(pstrdup("0"));
				lfirst(list_nth_cell(metadata, 4)) = makeInteger(1);
				if (i == 3)
					lfirst(list_nth_cell(metadata, 5)) = makeInteger(0);
			}
		if (intVal(list_nth(other, 4)))
			lfirst(list_nth_cell(metadata, 4)) = makeInteger(1);
	}
	metadata = pgq_idp_metadata(metadata, search, region && region->direct_idp);
	metadata = lappend(metadata, makeInteger(split));
	metadata = lappend(metadata, makeInteger(0)); /* Plan fills right key resno */
	path = palloc_object(GraphExpandPath);
	*path = *left;
		path->path.total_cost = best;
	path->path.startup_cost = Min(startup, best);
	path->graph_paths = list_make2(outer, inner);
	path->graph_private = list_make3(stages, lsecond(left->graph_private), metadata);
	path->meet_position = split;
	add_path(root, joinrel, &path->path);
	return true;
}
