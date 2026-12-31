/*-------------------------------------------------------------------------
 * graph_traverse_store.c
 *    Snapshot-local access to a property graph's ordinary element tables.
 *
 * The catalog supplies both identities and the orientation of the edge.
 * Use ordinary table slots, B-tree and graph_adj scans. Cache visible vertex IDs
 * only within a single search. Results are copied into the caller's context.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/htup.h"
#include "access/heapam.h"
#include "access/ubtree.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/transam.h"
#include "catalog/pg_am.h"
#include "catalog/pg_index.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_opfamily.h"
#include "catalog/pg_propgraph_element.h"
#include "catalog/pg_propgraph_element_label.h"
#include "catalog/pg_propgraph_label_property.h"
#include "catalog/pg_propgraph_property.h"
#include "catalog/pg_statistic.h"
#include "utils/hashfn.h"
#include "graph/graph_access.h"
#include "graph/graph_traverse.h"
#include "graph/graph_traverse_qual.h"
#include "executor/tuptable.h"
#include "miscadmin.h"

#include "graph/graph_compat.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/catcache.h"
#include "utils/float.h"
#include "utils/fmgrtab.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

typedef struct TraverseProbe
{
	AttrNumber	attno;
	Oid			type;
	Relation	rel;
	Snapshot	snapshot;
	Relation	index;
	IndexScanDesc scan;
	ScanKeyData eq_key;
	bool		eq_key_ready;
	bool		adj;			/* graph_adj uses strategy 1 on either key */
	AttrNumber	weight_index_attno;
	AttrNumber	other_index_attno;	/* 1-based index attr for opposite endpoint, 0 if not covered */
	AttrNumber	key_index_attno;	/* 1-based index attr for edge identity, 0 if not covered */
	int16		other_index_offset;	/* fixed byte offset past MAXALIGN(IndexTupleData), -1 if dynamic */
	int16		key_index_offset;
	bool		other_is_int8;
	bool		key_is_int8;
} TraverseProbe;

typedef struct VisibleVertex
{
	int64		id;
	bool		valid;
} VisibleVertex;

/*
 * A vertex has an identity probe. An edge has endpoint probes and uses
 * the identity column only to read edge IDs from its visible tuples.
 * Connections are between graph elements, even for aliases of one table.
 */
typedef struct TraverseElement
{
	Oid			oid;
	NameData	alias;
	Relation	rel;
	TupleTableSlot *slot;
	TraverseProbe key;
	struct TraverseElement *source;
	struct TraverseElement *destination;
	TraverseProbe src;
	TraverseProbe dst;
	struct TraverseQual *quals;
	bool		src_quals_covered;
	bool		dst_quals_covered;
} TraverseElement;

/*
 * The hash key is exactly the first two fields. The token is a dense,
 * one-based array offset, never a hash value. Entries in a dynahash table
 * have stable addresses. Vertex and edge OIDs share one catalog.
 */
typedef struct TraverseIdentity
{
	int64		key;
	Oid			oid;
	uint32		token;
	TraverseElement *element;
	bool		visible;
} TraverseIdentity;

struct GgcTraverseStore
{
	MemoryContext context;
	Snapshot	snapshot;
	Relation	graph;
	TraverseElement *vertices;
	TraverseElement *edges;
	int			nvertices;
	int			nedges;
	bool		out_indexed;
	bool		in_indexed;
	uint64		adj_probes;
	uint64		adj_covered;
	uint64		adj_heap_fetches;
	int			max_neighbors;
	MemoryContext qual_context;
	MemoryContext qual_scratch;
	AttrNumber	weight_attno;
	Oid			weight_type;
	bool		weight_validated;

	/* Single-element searches use original integer IDs directly. */
	HTAB	   *vertex_filter;
	HTAB	   *edge_filter;
	VisibleVertex *visible;
	uint32		nvisible;
	uint32		max_visible;
	uint32		visible_count;
	VisibleVertex inline_visible[64];

	/* Pattern searches intern only anchors and encountered identities. */
	HTAB	   *identities;
	TraverseIdentity **tokens;
	uint32		ntokens;
	uint32		capacity;
	uint32		max_tokens;
};

/* Keys, endpoint mappings and equality operators are catalog arrays. */
static Datum
mapping_value(HeapTuple tuple, AttrNumber column, Oid type)
{
	bool		isnull;
	Datum		datum;
	Datum	   *values;
	ArrayType  *array;
	int			n;

	datum = SysCacheGetAttr(PROPGRAPHELOID, tuple, column, &isnull);
	if (isnull)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires a complete element mapping")));
	array = DatumGetArrayTypeP(datum);
	if (ARR_ELEMTYPE(array) != type || ARR_NDIM(array) != 1 ||
		ARR_DIMS(array)[0] != 1 || ARR_HASNULL(array))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires single-column keys and references")));
	if (type == INT2OID)
		graph_deconstruct_int2_array(array, &values, &n);
	else if (type == OIDOID)
		graph_deconstruct_oid_array(array, &values, &n);
	else
		elog(ERROR, "unsupported graph mapping element type %u", type);
	Assert(n == 1);
	return values[0];
}

static Oid
key_type(Relation rel, AttrNumber attno, bool identity)
{
	TupleDesc	desc = RelationGetDescr(rel);
	Form_pg_attribute attr;

	if (attno <= 0 || attno > desc->natts)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_COLUMN_REFERENCE),
				 errmsg("invalid graph key column in relation \"%s\"",
						RelationGetRelationName(rel))));
	attr = TupleDescAttr(desc, attno - 1);
	if (attr->attisdropped ||
		!GgcIntegerKeyType(attr->atttypid) ||
		(identity && !attr->attnotnull))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires stored integer keys and non-null identities")));
	return attr->atttypid;
}

/* regclass values and catalog OIDs can bypass name resolution entirely. */
static void
check_access(Relation rel, AclObjectKind kind)
{
	Oid			nsp = RelationGetNamespace(rel);
	AclResult	result;

	result = pg_namespace_aclcheck(nsp, GetUserId(), ACL_USAGE);
	if (result != ACLCHECK_OK)
		aclcheck_error(result, ACL_KIND_NAMESPACE, get_namespace_name(nsp));
	result = pg_class_aclcheck(RelationGetRelid(rel), GetUserId(), ACL_SELECT);
	if (result != ACLCHECK_OK)
		aclcheck_error(result, kind, RelationGetRelationName(rel));
}

/*
 * Like GRAPH_TABLE, hold the graph and element locks through transaction
 * end. The direct scans below cannot execute row policies or expand children.
 */
static Relation
open_element(Oid relid)
{
	Relation	rel = table_open(relid, AccessShareLock);

	check_access(rel, ACL_KIND_CLASS);
	if (graph_rel_has_rls(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal does not support row-level security on relation \"%s\"",
						RelationGetRelationName(rel))));
	if (!graph_rel_is_row_table(rel) ||
		rel->rd_rel->relhassubclass || RELATION_IS_OTHER_TEMP(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires ordinary heap/ustore tables without inheritance")));
	return rel;
}

static AttrNumber
index_find_attno(Relation idx, AttrNumber table_attno)
{
	Form_pg_index ind = idx->rd_index;
	int			natts = IndexRelationGetNumberOfAttributes(idx);

	if (table_attno <= 0)
		return 0;
	for (int k = 0; k < natts; k++)
	{
		if (ind->indkey.values[k] == table_attno)
			return (AttrNumber) (k + 1);
	}
	return 0;
}

/*
 * Vertex and edge identities need a proof of uniqueness. For an endpoint
 * probe just the leading key is needed, and a missing index is harmless.
 * On Ustore + UBTree (RCR & PCR), prefer an index covering the opposite
 * endpoint and edge identity so neighbor scans avoid heap fetches entirely.
 */
static Relation
find_index(Relation rel, AttrNumber attno, Oid type, bool identity,
		   AttrNumber other_attno, AttrNumber key_attno,
		   AttrNumber *out_other_idx_attno, AttrNumber *out_key_idx_attno)
{
	List	   *indexes = RelationGetIndexList(rel);
	Relation	result = NULL;
	AttrNumber	best_other = 0;
	AttrNumber	best_key = 0;
	bool		best_covering = false;

	if (out_other_idx_attno)
		*out_other_idx_attno = 0;
	if (out_key_idx_attno)
		*out_key_idx_attno = 0;

	foreach_oid(oid, indexes)
	{
		Relation	idx = index_open(oid, AccessShareLock);
		Form_pg_index ind = idx->rd_index;
		int			nkeyatts = graph_index_nkeyatts(idx);

		if (graph_index_is_btree_family(idx) &&
			ind->indrelid == RelationGetRelid(rel) &&
			IndexIsValid(ind) && ind->indisready &&
			graph_index_xmin_valid(idx) &&
			nkeyatts >= 1 && ind->indkey.values[0] == attno &&
			graph_opfamily_is_integer_btree(idx->rd_opfamily[0]) &&
			idx->rd_opcintype[0] == type &&
			(!identity || (ind->indisunique && ind->indimmediate &&
						   nkeyatts == 1)) &&
			heap_attisnull(idx->rd_indextuple, Anum_pg_index_indpred, NULL) &&
			heap_attisnull(idx->rd_indextuple, Anum_pg_index_indexprs, NULL))
		{
			AttrNumber	other_idx = 0;
			AttrNumber	key_idx = 0;
			bool		covering = false;

			if (!identity && RelationIsUstoreFormat(rel) && RelationIsUBTree(idx))
			{
				other_idx = index_find_attno(idx, other_attno);
				key_idx = index_find_attno(idx, key_attno);
				covering = (other_idx > 0 && key_idx > 0);
			}
			if (result == NULL || (covering && !best_covering))
			{
				if (result != NULL)
					index_close(result, AccessShareLock);
				result = idx;
				best_other = other_idx;
				best_key = key_idx;
				best_covering = covering;
				if (identity || covering)
					break;
				continue;
			}
		}
		index_close(idx, AccessShareLock);
	}
	list_free(indexes);
	if (out_other_idx_attno)
		*out_other_idx_attno = best_other;
	if (out_key_idx_attno)
		*out_key_idx_attno = best_key;
	if (!result && identity)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires an immediate unique B-tree/UBTree on the identity of relation \"%s\"",
						RelationGetRelationName(rel))));
	return result;
}

static int16
compute_fixed_index_offset(Relation idx, AttrNumber attno, bool *is_int8)
{
	TupleDesc	idesc = RelationGetDescr(idx);
	int			off = 0;

	*is_int8 = false;
	if (attno <= 0 || attno > idesc->natts)
		return -1;
	*is_int8 = (TupleDescAttr(idesc, attno - 1)->atttypid == INT8OID);
	for (int k = 0; k < attno - 1; k++)
	{
		Form_pg_attribute a = TupleDescAttr(idesc, k);
		if (a->attlen <= 0)
			return -1;
		off = att_align_nominal(off, a->attalign) + a->attlen;
	}
	off = att_align_nominal(off, TupleDescAttr(idesc, attno - 1)->attalign);
	return (off >= 0 && off <= PG_INT16_MAX) ? (int16) off : -1;
}

static inline TupleTableSlot *
ensure_element_slot(GgcTraverseStore *store, TraverseElement *element)
{
	if (unlikely(element->slot == NULL))
	{
		MemoryContext old = MemoryContextSwitchTo(store->context);
		element->slot = graph_slot_create(element->rel, NULL);
		MemoryContextSwitchTo(old);
	}
	return element->slot;
}

static void
init_probe_metadata(TraverseProbe *probe, Relation rel, Snapshot snapshot,
					Relation idx, AttrNumber other_idx, AttrNumber key_idx)
{
	probe->rel = rel;
	probe->snapshot = snapshot;
	probe->index = idx;
	probe->other_index_attno = other_idx;
	probe->key_index_attno = key_idx;
	probe->scan = NULL;
	probe->eq_key_ready = false;
	probe->other_index_offset = -1;
	probe->key_index_offset = -1;
	probe->other_is_int8 = false;
	probe->key_is_int8 = false;
	if (probe->index)
	{
		probe->adj = idx->rd_rel->relam == GRAPHADJ_AM_OID;
		if (probe->adj)
		{
			/* This AM uses the endpoint's physical column number to
			 * select the stream. A reversed index is equally valid. */
			AttrNumber key = idx->rd_index->indkey.values[0] == probe->attno ? 1 : 2;
			ScanKeyEntryInitialize(&probe->eq_key, 0, key, 1, INT8OID, InvalidOid,
								   F_INT8EQ, (Datum) 0);
		}
		else
			GgcIntegerScanKey(&probe->eq_key, probe->type, BTEqualStrategyNumber, (Datum) 0);
		probe->eq_key_ready = true;
		if (probe->other_index_attno > 0)
			probe->other_index_offset = compute_fixed_index_offset(probe->index,
				probe->other_index_attno, &probe->other_is_int8);
		if (probe->key_index_attno > 0)
			probe->key_index_offset = compute_fixed_index_offset(probe->index,
				probe->key_index_attno, &probe->key_is_int8);
	}
}

static void
open_probe(TraverseProbe *probe, Relation rel, Snapshot snapshot, bool identity,
		   AttrNumber other_attno, AttrNumber key_attno)
{
	AttrNumber	other_idx = 0;
	AttrNumber	key_idx = 0;
	Relation	idx;

	probe->type = key_type(rel, probe->attno, identity);
	idx = find_index(rel, probe->attno, probe->type, identity,
					 other_attno, key_attno, &other_idx, &key_idx);
	init_probe_metadata(probe, rel, snapshot, idx, other_idx, key_idx);
}

static void
close_probe(TraverseProbe *probe)
{
	if (probe->index)
	{
		if (probe->scan)
		{
			index_endscan(probe->scan);
			probe->scan = NULL;
		}
		index_close(probe->index, NoLock);
	}
}

static void
check_direction(GgcSearchDir direction)
{
	if (direction != GGC_DIR_OUT && direction != GGC_DIR_IN &&
		direction != GGC_DIR_BOTH)
		elog(ERROR, "invalid graph traversal direction");
}

/* Open each distinct vertex element only once, including shared endpoints. */
static TraverseElement *
open_vertex(GgcTraverseStore *store, Oid oid)
{
	TraverseElement *vertex;
	HeapTuple	tuple;
	Form_pg_propgraph_element v;

	for (int i = 0; i < store->nvertices; i++)
		if (store->vertices[i].oid == oid)
			return &store->vertices[i];

	tuple = SearchSysCache1(PROPGRAPHELOID, ObjectIdGetDatum(oid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for graph vertex %u", oid);
	v = (Form_pg_propgraph_element) GETSTRUCT(tuple);
	if (v->pgepgid != RelationGetRelid(store->graph) || v->pgekind != PGEKIND_VERTEX)
		elog(ERROR, "invalid property graph vertex mapping");

	vertex = &store->vertices[store->nvertices++];
	vertex->oid = oid;
	vertex->alias = v->pgealias;
	vertex->rel = open_element(v->pgerelid);
	vertex->key.attno = DatumGetInt16(mapping_value(tuple, Anum_pg_propgraph_element_pgekey, INT2OID));
	ReleaseSysCache(tuple);
	open_probe(&vertex->key, vertex->rel, store->snapshot, true, 0, 0);
	vertex->slot = NULL;
	return vertex;
}

static void
open_edge(GgcTraverseStore *store, const char *edge_alias, bool pattern)
{
	Oid			graph = RelationGetRelid(store->graph);
	NameData	alias;
	HeapTuple	tuple;
	Form_pg_propgraph_element e;
	TraverseElement *edge;
	Oid			src_eq;
	Oid			dst_eq;

	/* A literal, case-sensitive alias within this graph, never SQL text. */
	if (!edge_alias || !edge_alias[0] || strlen(edge_alias) >= NAMEDATALEN)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_NAME),
				 errmsg("invalid property graph edge alias")));
	namestrcpy(&alias, edge_alias);
	tuple = SearchSysCache2(PROPGRAPHELALIAS, ObjectIdGetDatum(graph), NameGetDatum(&alias));
	if (!HeapTupleIsValid(tuple))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("edge alias \"%s\" does not exist in property graph \"%s\"",
						edge_alias, RelationGetRelationName(store->graph))));
	e = (Form_pg_propgraph_element) GETSTRUCT(tuple);
	if (e->pgepgid != graph || e->pgekind != PGEKIND_EDGE ||
		!OidIsValid(e->pgesrcvertexid) || !OidIsValid(e->pgedestvertexid))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires an edge element")));
	if (!pattern && e->pgesrcvertexid != e->pgedestvertexid)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires an edge between instances of the same vertex element")));
	Oid			edge_oid = HeapTupleGetOid(tuple);

	for (int i = 0; i < store->nedges; i++)
		if (store->edges[i].oid == edge_oid)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("duplicate property graph edge alias \"%s\"", edge_alias)));

	edge = &store->edges[store->nedges++];
	edge->oid = edge_oid;
	edge->alias = e->pgealias;
	edge->source = open_vertex(store, e->pgesrcvertexid);
	edge->destination = open_vertex(store, e->pgedestvertexid);
	edge->rel = open_element(e->pgerelid);
	edge->key.attno = DatumGetInt16(mapping_value(tuple, Anum_pg_propgraph_element_pgekey, INT2OID));
	edge->src.attno = DatumGetInt16(mapping_value(tuple, Anum_pg_propgraph_element_pgesrckey, INT2OID));
	edge->dst.attno = DatumGetInt16(mapping_value(tuple, Anum_pg_propgraph_element_pgedestkey, INT2OID));
	if (DatumGetInt16(mapping_value(tuple, Anum_pg_propgraph_element_pgesrcref, INT2OID)) != edge->source->key.attno ||
		DatumGetInt16(mapping_value(tuple, Anum_pg_propgraph_element_pgedestref, INT2OID)) != edge->destination->key.attno)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("both graph endpoints must reference the vertex identity")));
	src_eq = DatumGetObjectId(mapping_value(tuple, Anum_pg_propgraph_element_pgesrceqop, OIDOID));
	dst_eq = DatumGetObjectId(mapping_value(tuple, Anum_pg_propgraph_element_pgedesteqop, OIDOID));
	ReleaseSysCache(tuple);

	edge->key.type = key_type(edge->rel, edge->key.attno, true);
	edge->src.type = key_type(edge->rel, edge->src.attno, false);
	edge->dst.type = key_type(edge->rel, edge->dst.attno, false);
	{
		/* Single scan over RelationGetIndexList to validate identity & select covering src/dst indexes. */
		List	   *indexes = RelationGetIndexList(edge->rel);
		bool		have_identity = false;
		bool		is_ustore = RelationIsUstoreFormat(edge->rel);
		Relation	src_idx = NULL, dst_idx = NULL;
		AttrNumber	src_other = 0, src_key = 0, dst_other = 0, dst_key = 0;
		bool		src_cov = false, dst_cov = false;
		Relation	adj = NULL;
		AttrNumber	adj_id = 0;

		foreach_oid(oid, indexes)
		{
			Relation	idx = index_open(oid, AccessShareLock);
			Form_pg_index ind = idx->rd_index;
			int			nkeyatts = graph_index_nkeyatts(idx);
			bool		kept = false;

			/* An adjacency index supplies both endpoint probes, but is
			 * never a proof of edge identity uniqueness. Check the exact
			 * endpoint pair before accepting either physical direction. */
			if (is_ustore && idx->rd_rel->relam == GRAPHADJ_AM_OID &&
				ind->indrelid == RelationGetRelid(edge->rel) && IndexIsValid(ind) &&
				ind->indisready && graph_index_xmin_valid(idx) && nkeyatts == 2 &&
				edge->src.attno != edge->dst.attno && edge->src.type == INT8OID &&
				edge->dst.type == INT8OID && idx->rd_opcintype[0] == INT8OID &&
				idx->rd_opcintype[1] == INT8OID &&
				((ind->indkey.values[0] == edge->src.attno && ind->indkey.values[1] == edge->dst.attno) ||
				 (ind->indkey.values[0] == edge->dst.attno && ind->indkey.values[1] == edge->src.attno)) &&
				RelationGetIndexPredicate(idx) == NIL && RelationGetIndexExpressions(idx) == NIL)
			{
				AttrNumber id = index_find_attno(idx, edge->key.attno);

				if (!adj || (id > 0 && (!adj_id || ind->indnatts > adj->rd_index->indnatts)))
				{
					if (adj)
						index_close(adj, AccessShareLock);
					adj = idx;
					adj_id = id;
				}
				else
					index_close(idx, AccessShareLock);
				continue;
			}
			if (graph_index_is_btree_family(idx) &&
				ind->indrelid == RelationGetRelid(edge->rel) &&
				IndexIsValid(ind) && ind->indisready &&
				graph_index_xmin_valid(idx) &&
				nkeyatts >= 1 &&
				graph_opfamily_is_integer_btree(idx->rd_opfamily[0]) &&
				heap_attisnull(idx->rd_indextuple, Anum_pg_index_indpred, NULL) &&
				heap_attisnull(idx->rd_indextuple, Anum_pg_index_indexprs, NULL))
			{
				AttrNumber lead = ind->indkey.values[0];
				Oid lead_type = idx->rd_opcintype[0];

				if (!have_identity && lead == edge->key.attno &&
					lead_type == edge->key.type &&
					ind->indisunique && ind->indimmediate && nkeyatts == 1)
					have_identity = true;

				if (lead == edge->src.attno && lead_type == edge->src.type && !src_cov)
				{
					AttrNumber oatt = 0, katt = 0;
					bool cov = false;
					if (is_ustore && RelationIsUBTree(idx))
					{
						oatt = index_find_attno(idx, edge->dst.attno);
						katt = index_find_attno(idx, edge->key.attno);
						cov = (oatt > 0 && katt > 0);
					}
					if (src_idx == NULL || cov)
					{
						if (src_idx != NULL && src_idx != dst_idx)
							index_close(src_idx, AccessShareLock);
						src_idx = idx;
						src_other = oatt;
						src_key = katt;
						src_cov = cov;
						kept = true;
					}
				}
				if (lead == edge->dst.attno && lead_type == edge->dst.type && !dst_cov)
				{
					AttrNumber oatt = 0, katt = 0;
					bool cov = false;
					if (is_ustore && RelationIsUBTree(idx))
					{
						oatt = index_find_attno(idx, edge->src.attno);
						katt = index_find_attno(idx, edge->key.attno);
						cov = (oatt > 0 && katt > 0);
					}
					if (dst_idx == NULL || cov)
					{
						if (dst_idx != NULL && dst_idx != src_idx)
							index_close(dst_idx, AccessShareLock);
						if (kept)
							dst_idx = index_open(oid, AccessShareLock);
						else
						{
							dst_idx = idx;
							kept = true;
						}
						dst_other = oatt;
						dst_key = katt;
						dst_cov = cov;
					}
				}
			}
			if (!kept)
				index_close(idx, have_identity && (idx->rd_index->indkey.values[0] == edge->key.attno) ? NoLock : AccessShareLock);
		}
		list_free(indexes);
		if (!have_identity)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("graph traversal requires an immediate unique B-tree/UBTree on the identity of relation \"%s\"",
							RelationGetRelationName(edge->rel))));
		if (adj)
		{
			/* Preserve existing covering UBTree choices. Each probe owns
			 * its own relcache reference and independently resumable scan. */
			bool use_src = !src_idx || (!src_cov && adj_id > 0);
			bool use_dst = !dst_idx || (!dst_cov && adj_id > 0);

			if (use_src)
			{
				if (src_idx)
					index_close(src_idx, AccessShareLock);
				src_idx = adj;
				src_other = index_find_attno(adj, edge->dst.attno);
				src_key = adj_id;
			}
			if (use_dst)
			{
				if (dst_idx)
					index_close(dst_idx, AccessShareLock);
				dst_idx = use_src ? index_open(RelationGetRelid(adj), AccessShareLock) : adj;
				dst_other = index_find_attno(adj, edge->src.attno);
				dst_key = adj_id;
			}
			if (!use_src && !use_dst)
				index_close(adj, AccessShareLock);
			else if (IsolationIsSerializable())
				PredicateLockRelation(edge->rel, store->snapshot);
		}
		init_probe_metadata(&edge->src, edge->rel, store->snapshot, src_idx, src_other, src_key);
		init_probe_metadata(&edge->dst, edge->rel, store->snapshot, dst_idx, dst_other, dst_key);
	}
	/* PGQ comparisons put the referenced vertex on the left. */
	if (src_eq != get_opfamily_member(INTEGER_BTREE_FAM_OID, edge->source->key.type,
									   edge->src.type, BTEqualStrategyNumber) ||
		dst_eq != get_opfamily_member(INTEGER_BTREE_FAM_OID, edge->destination->key.type,
									   edge->dst.type, BTEqualStrategyNumber))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal requires built-in integer endpoint equality")));

	edge->slot = NULL;
	store->out_indexed &= edge->src.index != NULL;
	store->in_indexed &= edge->dst.index != NULL;
}

static GgcTraverseStore *
open_store(Oid graph, const char **edges, int nedges, GgcSearchDir direction,
		   Size budget, bool pattern)
{
	MemoryContext context;
	MemoryContext old;
	GgcTraverseStore *store;

	check_direction(direction);
	if (!edges || nedges <= 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("graph traversal requires at least one edge alias")));
	if (!ActiveSnapshotSet() || !IsMVCCSnapshot(GetActiveSnapshot()))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("graph traversal requires an active MVCC snapshot")));

	budget = Min(budget, MaxAllocSize);
	if ((Size) nedges > MaxAllocSize / (2 * sizeof(TraverseElement)))
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("too many graph edge aliases")));
	context = AllocSetContextCreate(CurrentMemoryContext, "Graph traversal scans",
									ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(context);
	store = palloc0_object(GgcTraverseStore);
	store->context = context;
	store->max_neighbors = budget / sizeof(GgcNeighbor);
	store->snapshot = RegisterSnapshot(GetActiveSnapshot());
	store->graph = relation_open(graph, AccessShareLock);
	if (store->graph->rd_rel->relkind != RELKIND_PROPGRAPH)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("\"%s\" is not a property graph", RelationGetRelationName(store->graph))));
	check_access(store->graph, ACL_KIND_CLASS);

	store->out_indexed = store->in_indexed = true;
	store->vertices = palloc0_array(TraverseElement, pattern ? 2 * nedges : 1);
	store->edges = palloc0_array(TraverseElement, nedges);
	for (int i = 0; i < nedges; i++)
	{
		CHECK_FOR_INTERRUPTS();
		open_edge(store, edges[i], pattern);
	}
	if (pattern)
	{
		HASHCTL		ctl = {0};

		ctl.keysize = offsetof(TraverseIdentity, token);
		ctl.entrysize = sizeof(TraverseIdentity);
		ctl.hcxt = context;
		store->identities = hash_create("Graph traversal identities", 32, &ctl,
										HASH_CONTEXT | HASH_BLOBS | HASH_ELEM);
		/* Include hash links, buckets and up to two reverse slots per ID. */
		store->max_tokens = budget / (sizeof(TraverseIdentity) + 48);
	}
	else
	{
		/* Start with a zero-allocation 64-entry inline direct-mapped cache;
		 * lazily expand up to 8192 entries only when traversal visits >48 vertices. */
		store->max_visible = Min(budget / 64 / sizeof(VisibleVertex), 8192);
		if (store->max_visible)
		{
			store->max_visible = pg_prevpower2_32(store->max_visible);
			store->nvisible = Min(store->max_visible, 64U);
			store->visible = store->inline_visible;
			store->visible_count = 0;
		}
	}
	MemoryContextSwitchTo(old);
	return store;
}

GgcTraverseStore *
GgcTraverseOpen(Oid graph, const char *edge_alias, GgcSearchDir direction, Size budget)
{
	return open_store(graph, &edge_alias, 1, direction, budget, false);
}

GgcTraverseStore *
GgcTraverseOpenPattern(Oid graph, const char **edges, int nedges,
					   GgcSearchDir direction, Size budget)
{
	return open_store(graph, edges, nedges, direction, budget, true);
}

bool
GgcTraverseIndexed(GgcTraverseStore *store, GgcSearchDir direction)
{
	check_direction(direction);
	return (direction == GGC_DIR_IN || store->out_indexed) &&
		(direction == GGC_DIR_OUT || store->in_indexed);
}

/* Identities live in the store context, never in a caller's scratch space. */
static TraverseIdentity *
lookup_identity(GgcTraverseStore *store, TraverseElement *element, int64 key,
				bool create)
{
	TraverseIdentity lookup = {.key = key, .oid = element->oid};
	TraverseIdentity *entry;
	bool		found;

	entry = (TraverseIdentity *) hash_search(store->identities, &lookup,
											 create ? HASH_ENTER : HASH_FIND, &found);
	if (!create || found)
		return entry;
	if (store->ntokens >= store->max_tokens)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("graph element identities exceed the traversal memory budget"),
				 errhint("Increase GRAPH_WORK_MEM or restrict the path search.")));
	if (store->ntokens == store->capacity)
	{
		uint32		capacity = store->capacity ? store->capacity * 2 : 32;

		store->capacity = Min(capacity, store->max_tokens);
		if (store->tokens)
			store->tokens = repalloc_array(store->tokens, TraverseIdentity *, store->capacity);
		else
			store->tokens = (TraverseIdentity **) MemoryContextAlloc(store->context,
											  sizeof(TraverseIdentity *) * store->capacity);
	}
	store->tokens[store->ntokens++] = entry;
	entry->token = store->ntokens;
	entry->element = element;
	entry->visible = false;
	return entry;
}

static TraverseIdentity *
get_identity(GgcTraverseStore *store, int64 token, bool edge)
{
	TraverseIdentity *entry;

	if (token <= 0 || token > store->ntokens)
		elog(ERROR, "invalid graph element token");
	entry = store->tokens[token - 1];
	if ((entry->element->source != NULL) != edge)
		elog(ERROR, "unexpected graph element kind");
	return entry;
}

int64
GgcTraverseBindVertex(GgcTraverseStore *store, const char *alias, int64 key)
{
	if (!alias || !alias[0] || strlen(alias) >= NAMEDATALEN)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_NAME),
				 errmsg("invalid property graph vertex alias")));
	for (int i = 0; i < store->nvertices; i++)
	{
		TraverseElement *vertex = &store->vertices[i];

		if (strcmp(alias, NameStr(vertex->alias)) == 0)
			return store->identities ? lookup_identity(store, vertex, key, true)->token : key;
	}
	ereport(ERROR,
			(errcode(ERRCODE_UNDEFINED_OBJECT),
			 errmsg("vertex alias \"%s\" is not an endpoint of the selected graph edges", alias)));
	pg_unreachable();
}

int64
GgcTraverseDecode(GgcTraverseStore *store, bool edge, int64 token, const char **alias)
{
	TraverseElement *element;

	if (store->identities)
	{
		TraverseIdentity *entry = get_identity(store, token, edge);

		element = entry->element;
		token = entry->key;
	}
	else
		element = edge ? store->edges : store->vertices;
	if (alias)
		*alias = NameStr(element->alias);
	return token;
}

/* Caller-owned allowlists apply before traversal, including depth zero. */
void
GgcTraverseSetFilters(GgcTraverseStore *store, HTAB *vertices, HTAB *edges)
{
	if (store->identities && (vertices || edges))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph traversal across element types does not support integer allowlists")));
	store->vertex_filter = vertices;
	store->edge_filter = edges;
	store->weight_validated = false;
	if (store->visible)
	{
		MemSet(store->visible, 0, store->nvisible * sizeof(VisibleVertex));
		store->visible_count = 0;
	}
}

static inline bool
probe_can_return(const TraverseProbe *probe)
{
	return probe->index && (probe->adj || RelationIsUBTree(probe->index));
}

#include "graph_traverse_qual.inc"

static void
start_probe(TraverseProbe *probe, int64 id, bool want_itup)
{
	if (unlikely(probe->scan == NULL))
		probe->scan = index_beginscan(probe->rel, probe->index, probe->snapshot, 1, 0);
	probe->scan->xs_want_itup = want_itup;
	if (likely(probe->eq_key_ready))
	{
		probe->eq_key.sk_argument = Int64GetDatum(id);
		index_rescan(probe->scan, &probe->eq_key, 1, NULL, 0);
	}
	else
	{
		ScanKeyData key;
		GgcIntegerScanKey(&key, probe->type, BTEqualStrategyNumber, Int64GetDatum(id));
		index_rescan(probe->scan, &key, 1, NULL, 0);
	}
	if (RelationIsUBTree(probe->index))
		ubtgraphbatchopts(probe->scan, false, true);
}

static inline void
visible_cache_put(GgcTraverseStore *store, int64 id)
{
	VisibleVertex *entry;

	if (!store->visible)
		return;
	if (unlikely(store->visible == store->inline_visible &&
				 store->nvisible < store->max_visible &&
				 store->visible_count >= 48))
	{
		MemoryContext old = MemoryContextSwitchTo(store->context);
		VisibleVertex *big = palloc0_array(VisibleVertex, store->max_visible);
		uint32 mask = store->max_visible - 1;

		for (uint32 i = 0; i < store->nvisible; i++)
		{
			if (store->inline_visible[i].valid)
			{
				int64 vid = store->inline_visible[i].id;
				big[murmurhash64(vid) & mask] = store->inline_visible[i];
			}
		}
		store->visible = big;
		store->nvisible = store->max_visible;
		MemoryContextSwitchTo(old);
	}
	entry = &store->visible[murmurhash64(id) & (store->nvisible - 1)];
	if (!entry->valid)
		store->visible_count++;
	*entry = (VisibleVertex) {id, true};
}

static bool
probe_vertex(GgcTraverseStore *store, TraverseElement *vertex, int64 key)
{
	TraverseProbe *probe = &vertex->key;
	MemoryContext old;
	bool		found = false;

	old = MemoryContextSwitchTo(store->context);
	start_probe(probe, key, false);
	if (vertex->quals == NULL && RelationIsUstoreFormat(vertex->rel))
	{
		ItemPointer tid;

		while ((tid = index_getnext_tid(probe->scan, ForwardScanDirection)) != NULL)
		{
			if (probe->scan->xs_recheck)
				elog(ERROR, "lossy graph vertex identity probe");
			if (!probe->scan->xs_recheck_itup)
			{
				found = true;
				break;
			}
			TupleTableSlot *vslot = ensure_element_slot(store, vertex);
			if (graph_index_fetch_heap(probe->scan, vslot))
			{
				ExecClearTuple(vslot);
				found = true;
				break;
			}
		}
	}
	else
	{
		TupleTableSlot *vslot = ensure_element_slot(store, vertex);
		found = graph_index_getnext_slot(probe->scan, ForwardScanDirection, vslot);
		if (found && probe->scan->xs_recheck)
			elog(ERROR, "lossy graph vertex identity probe");
		if (found && vertex->quals)
			found = element_matches(store, vertex);
		ExecClearTuple(vslot);
	}
	/* Release pins before the caller does any further work. */
	index_rescan(probe->scan, NULL, 1, NULL, 0);
	MemoryContextSwitchTo(old);
	return found;
}

static int
traverse_int64_cmp(const void *a, const void *b)
{
	int64 x = *(const int64 *) a;
	int64 y = *(const int64 *) b;
	return x < y ? -1 : (x > y ? 1 : 0);
}

/*
 * Batch-verify a set of uncached int8 vertex IDs against a Ustore+UBTree
 * unique vertex index via sorted SK_SEARCHARRAY scans (using same-leaf-page
 * SAOP & level-1 routing), populating store->visible and returning whether
 * every requested vertex was visible.
 */
static bool
batch_verify_vertices(GgcTraverseStore *store, TraverseElement *vertex,
					  int64 *keys, int nkeys, int64 **out_uniq,
					  bool **out_found, int *out_nuniq)
{
	TraverseProbe *probe = &vertex->key;
	MemoryContext old = MemoryContextSwitchTo(store->context);
	int64	   *uniq;
	bool	   *found;
	int			nuniq = 0;
	int			nfound = 0;

	/* This is the caller's private list of pending checks. Compact in
	 * place without changing adjacency order or path multiplicity. */
	for (int i = 1; i < nkeys; ++i)
	{
		if (keys[i] >= keys[i - 1])
			continue;
		if (nkeys <= 32)
		{
			for (; i < nkeys; ++i)
			{
				int64 key = keys[i];
				int j = i;
				while (j && keys[j - 1] > key)
				{
					keys[j] = keys[j - 1];
					--j;
				}
				keys[j] = key;
			}
		}
		else
			qsort(keys, nkeys, sizeof(int64), traverse_int64_cmp);
		break;
	}
	uniq = keys;
	for (int i = 0; i < nkeys; i++)
	{
		if (nuniq == 0 || keys[i] != uniq[nuniq - 1])
			uniq[nuniq++] = keys[i];
	}
	found = palloc0_array(bool, nuniq);

	if (unlikely(probe->scan == NULL))
		probe->scan = index_beginscan(probe->rel, probe->index, probe->snapshot, 1, 0);

	/* Fast zero-copy UBTree batch existence verification in one pass. */
	if (RelationIsUstoreFormat(probe->rel) && RelationIsUBTree(probe->index) &&
		probe->type == INT8OID && nuniq > 0 &&
		UBTreeGraphBatchExists(probe->scan, uniq, (uint32) nuniq, found, NULL, NULL))
	{
		for (int i = 0; i < nuniq; i++)
		{
			if (found[i])
			{
				nfound++;
				visible_cache_put(store, uniq[i]);
			}
		}
		MemoryContextSwitchTo(old);
		if (nfound == nuniq)
		{
			pfree(found);
			*out_uniq = NULL;
			*out_found = NULL;
			*out_nuniq = 0;
			return true;
		}
		*out_uniq = uniq;
		*out_found = found;
		*out_nuniq = nuniq;
		return false;
	}

	/* Probe in sorted chunks of up to 128 keys (matches BT_GRAPH_ROUTE_KEYS). */
	for (int base = 0; base < nuniq; base += 128)
	{
		int			cnt = Min(128, nuniq - base);
		Datum		elems[128];
		ArrayType  *arr;
		ScanKeyData skey;
		int			pos = 0;
		ItemPointer tid;
		IndexTuple	extra[128];

		for (int i = 0; i < cnt; i++)
			elems[i] = Int64GetDatum(uniq[base + i]);
		arr = construct_array(elems, cnt, INT8OID, sizeof(int64), FLOAT8PASSBYVAL, TYPALIGN_DOUBLE);
		skey = probe->eq_key;
		skey.sk_argument = PointerGetDatum(arr);
		skey.sk_flags |= SK_SEARCHARRAY;
		probe->scan->xs_want_itup = true;
		index_rescan(probe->scan, &skey, 1, NULL, 0);
		ubtgraphseekhint(probe->scan);
		ubtgraphbatchopts(probe->scan, true, true);

		while ((tid = index_getnext_tid(probe->scan, ForwardScanDirection)) != NULL)
		{
			IndexTuple	itup = probe->scan->xs_itup;
			int64		kval;

			if (unlikely(probe->scan->xs_recheck || itup == NULL))
				elog(ERROR, "lossy graph vertex identity probe");
			if (unlikely(probe->scan->xs_recheck_itup))
			{
				TupleTableSlot *vslot = ensure_element_slot(store, vertex);
				bool ok = graph_index_fetch_heap(probe->scan, vslot);
				ExecClearTuple(vslot);
				if (!ok)
					continue;
			}
			if (likely(!IndexTupleHasNulls(itup)))
				memcpy(&kval, (char *) itup + MAXALIGN(sizeof(IndexTupleData)), sizeof(kval));
			else
			{
				bool isnull = false;
				kval = DatumGetInt64(index_getattr(itup, 1, probe->scan->xs_itupdesc, &isnull));
				if (isnull)
					continue;
			}
			while (pos < cnt && uniq[base + pos] < kval)
				pos++;
			if (pos < cnt && uniq[base + pos] == kval && !found[base + pos])
			{
				found[base + pos] = true;
				nfound++;
				visible_cache_put(store, kval);
			}
			if (likely(!probe->scan->xs_recheck_itup))
			{
				int more = graph_bt_next_block(probe->scan, ItemPointerGetBlockNumber(tid), extra, 128);
				for (int m = 0; m < more; m++)
				{
					IndexTuple eit = extra[m];
					if (likely(!IndexTupleHasNulls(eit)))
						memcpy(&kval, (char *) eit + MAXALIGN(sizeof(IndexTupleData)), sizeof(kval));
					else
					{
						bool isnull = false;
						kval = DatumGetInt64(index_getattr(eit, 1, probe->scan->xs_itupdesc, &isnull));
						if (isnull)
							continue;
					}
					while (pos < cnt && uniq[base + pos] < kval)
						pos++;
					if (pos < cnt && uniq[base + pos] == kval && !found[base + pos])
					{
						found[base + pos] = true;
						nfound++;
						visible_cache_put(store, kval);
					}
				}
			}
		}
		probe->scan->xs_want_itup = false;
		index_rescan(probe->scan, NULL, 1, NULL, 0);
		pfree(arr);
	}

	MemoryContextSwitchTo(old);
	if (nfound == nuniq)
	{
		pfree(found);
		*out_uniq = NULL;
		*out_found = NULL;
		*out_nuniq = 0;
		return true;
	}
	*out_uniq = uniq;
	*out_found = found;
	*out_nuniq = nuniq;
	return false;
}

bool
GgcTraverseVertexExists(GgcTraverseStore *store, int64 id)
{
	bool		found;

	CHECK_FOR_INTERRUPTS();
	if (store->identities)
	{
		TraverseIdentity *identity = get_identity(store, id, false);

		if (!identity->visible)
			identity->visible = probe_vertex(store, identity->element, identity->key);
		return identity->visible;
	}
	if (store->visible)
	{
		VisibleVertex *entry = &store->visible[murmurhash64(id) & (store->nvisible - 1)];
		if (entry->valid && entry->id == id)
			return true;
	}
	if (store->vertex_filter &&
		!hash_search(store->vertex_filter, &id, HASH_FIND, NULL))
		return false;
	found = probe_vertex(store, store->vertices, id);
	if (found)
		visible_cache_put(store, id);
	return found;
}

/* Never populate the pattern map with invisible or dangling references. */
static bool
pattern_neighbor(GgcTraverseStore *store, TraverseElement *vertex, int64 *id)
{
	TraverseIdentity *identity = lookup_identity(store, vertex, *id, false);

	if (!identity || !identity->visible)
	{
		if (!probe_vertex(store, vertex, *id))
			return false;
		if (!identity)
			identity = lookup_identity(store, vertex, *id, true);
		identity->visible = true;
	}
	*id = identity->token;
	return true;
}

/*
 * Each applicable edge element has one or two possible orientations. Use
 * two index probes for BOTH, or a single heap pass if either is unavailable.
 * A self-loop can arise only when the endpoint elements are identical.
 */
typedef struct NeighborList
{
	MemoryContext caller;
	GgcNeighbor *items;
	double	  **weights;
	int			max_neighbors;
	int			count;
	int			capacity;
	int			limit;
	int			sample_left;	/* zero for all actual traversals */
} NeighborList;

typedef struct GgcTraverseFastEmitCtx
{
	GgcTraverseStore *store;
	TraverseElement *edge;
	TraverseElement *vertex;
	NeighborList *list;
	int64		id;
	int			pass;
	bool		batch_vcheck;
	int64	  **pending_ptr;
	int		   *npending_ptr;
	int		   *pending_cap_ptr;
	int64	   *pending_stack;
} GgcTraverseFastEmitCtx;

static void
ubt_traverse_emit(uint32 ki, int64 neighbor, int64 edge_id, ItemPointer tid, void *vctx)
{
	GgcTraverseFastEmitCtx *c = (GgcTraverseFastEmitCtx *) vctx;
	GgcTraverseStore *store = c->store;
	NeighborList *list = c->list;

	(void) ki;
	(void) tid;
	if (c->pass == 1 && neighbor == c->id)
		return;
	if (store->identities)
	{
		if (!pattern_neighbor(store, c->vertex, &neighbor))
			return;
	}
	else
	{
		if (store->edge_filter &&
			!hash_search(store->edge_filter, &edge_id, HASH_FIND, NULL))
			return;
		if (neighbor != c->id)
		{
			if (c->batch_vcheck)
			{
				bool cached = false;
				if (store->visible)
				{
					VisibleVertex *e = &store->visible[murmurhash64(neighbor) & (store->nvisible - 1)];
					if (e->valid && e->id == neighbor)
						cached = true;
				}
				if (!cached)
				{
					if (*c->npending_ptr == *c->pending_cap_ptr)
					{
						int new_cap = (*c->pending_cap_ptr) * 2;
						if (*c->pending_ptr == c->pending_stack)
						{
							*c->pending_ptr = palloc_array(int64, new_cap);
							memcpy(*c->pending_ptr, c->pending_stack, sizeof(int64) * (*c->npending_ptr));
						}
						else
							*c->pending_ptr = repalloc_array(*c->pending_ptr, int64, new_cap);
						*c->pending_cap_ptr = new_cap;
					}
					(*c->pending_ptr)[(*c->npending_ptr)++] = neighbor;
				}
			}
			else if (!GgcTraverseVertexExists(store, neighbor))
				return;
		}
	}
	if (list->count == list->capacity)
	{
		int size = list->count ? list->count * 2 : 16;
		if (list->count >= list->max_neighbors)
			ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
							errmsg("graph adjacency exceeds the traversal memory budget")));
		list->capacity = Min(list->max_neighbors, size);
		if (list->items)
			list->items = repalloc_array(list->items, GgcNeighbor, list->capacity);
		else
			list->items = (GgcNeighbor *) MemoryContextAlloc(list->caller, sizeof(GgcNeighbor) * list->capacity);
	}
	if (store->identities)
		edge_id = lookup_identity(store, c->edge, edge_id, true)->token;
	list->items[list->count++] = (GgcNeighbor) {neighbor, edge_id};
}

static void
ubt_traverse_emit_slice(uint32 ki, const char *entries, uint16 nitems, uint16 entry_size,
						int16 v1_off, int16 v2_off, void *vctx)
{
	GgcTraverseFastEmitCtx *c = (GgcTraverseFastEmitCtx *) vctx;
	GgcTraverseStore *store = c->store;
	NeighborList *list = c->list;
	int64		src_id = c->id;
	int			pass = c->pass;

	(void) ki;
	if (unlikely(store->identities != NULL || !c->batch_vcheck))
	{
		for (uint16 j = 0; j < nitems; j++, entries += entry_size)
		{
			int64 v1 = 0, v2 = 0;
			memcpy(&v1, entries + v1_off, sizeof(v1));
			if (v2_off >= 0)
				memcpy(&v2, entries + v2_off, sizeof(v2));
			ubt_traverse_emit(ki, v1, v2, (ItemPointer) entries, vctx);
		}
		return;
	}

	HTAB	   *efilter = store->edge_filter;
	VisibleVertex *vis = store->visible;
	uint32		vmask = store->nvisible ? (uint32) (store->nvisible - 1) : 0;

	/* Pre-reserve enough room for up to nitems edges when budget permits. */
	if (list->count + (int) nitems > list->capacity && list->capacity < list->max_neighbors)
	{
		int need = list->count + (int) nitems;
		int new_cap = list->capacity ? list->capacity : 16;
		while (new_cap < need && new_cap < list->max_neighbors)
			new_cap = Min(list->max_neighbors, new_cap * 2);
		if (new_cap > list->capacity)
		{
			list->capacity = new_cap;
			if (list->items)
				list->items = repalloc_array(list->items, GgcNeighbor, list->capacity);
			else
				list->items = (GgcNeighbor *) MemoryContextAlloc(list->caller, sizeof(GgcNeighbor) * list->capacity);
		}
	}

	for (uint16 j = 0; j < nitems; j++, entries += entry_size)
	{
		int64 neighbor;
		int64 edge_id = 0;

		memcpy(&neighbor, entries + v1_off, sizeof(neighbor));
		if (pass == 1 && neighbor == src_id)
			continue;
		if (v2_off >= 0)
			memcpy(&edge_id, entries + v2_off, sizeof(edge_id));
		if (efilter && !hash_search(efilter, &edge_id, HASH_FIND, NULL))
			continue;
		if (neighbor != src_id)
		{
			bool cached = false;
			if (vis)
			{
				VisibleVertex *e = &vis[murmurhash64(neighbor) & vmask];
				if (e->valid && e->id == neighbor)
					cached = true;
			}
			if (!cached)
			{
				if (*c->npending_ptr == *c->pending_cap_ptr)
				{
					int new_cap = (*c->pending_cap_ptr) * 2;
					if (*c->pending_ptr == c->pending_stack)
					{
						*c->pending_ptr = palloc_array(int64, new_cap);
						memcpy(*c->pending_ptr, c->pending_stack, sizeof(int64) * (*c->npending_ptr));
					}
					else
						*c->pending_ptr = repalloc_array(*c->pending_ptr, int64, new_cap);
					*c->pending_cap_ptr = new_cap;
				}
				(*c->pending_ptr)[(*c->npending_ptr)++] = neighbor;
			}
		}
		if (unlikely(list->count == list->capacity))
		{
			if (list->count >= list->max_neighbors)
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
								errmsg("graph adjacency exceeds the traversal memory budget")));
			int size = list->count ? list->count * 2 : 16;
			list->capacity = Min(list->max_neighbors, size);
			if (list->items)
				list->items = repalloc_array(list->items, GgcNeighbor, list->capacity);
			else
				list->items = (GgcNeighbor *) MemoryContextAlloc(list->caller, sizeof(GgcNeighbor) * list->capacity);
		}
		list->items[list->count++] = (GgcNeighbor) {neighbor, edge_id};
	}
}

static bool
scan_neighbors(GgcTraverseStore *store, TraverseElement *edge, int64 id,
			   GgcSearchDir direction, NeighborList *list)
{
	bool		indexed = (direction == GGC_DIR_IN || edge->src.index) &&
		(direction == GGC_DIR_OUT || edge->dst.index);
	int			passes = (indexed && direction == GGC_DIR_BOTH) ? 2 : 1;

	for (int pass = 0; pass < passes; pass++)
	{
		bool		incoming = direction == GGC_DIR_IN || pass == 1;
		TraverseProbe *probe = incoming ? &edge->dst : &edge->src;
		bool		quals_ok = (edge->quals == NULL) ||
			(incoming ? edge->dst_quals_covered : edge->src_quals_covered);
		bool		index_only = indexed &&
			quals_ok && (!probe->adj || !IsolationIsSerializable()) &&
			(list->weights == NULL || (probe->adj && probe->weight_index_attno > 0)) &&
			RelationIsUstoreFormat(edge->rel) &&
			probe->other_index_attno > 0 &&
			probe->key_index_attno > 0;
		TupleDesc	idxdesc = index_only ? RelationGetDescr(probe->index) : NULL;
		TableScanDesc heap = NULL;
		bool		complete = true;
		TraverseElement *target_vertex = incoming ? edge->source : edge->destination;
		bool		batch_vcheck = index_only && list->weights == NULL &&
			!store->identities &&
			store->vertex_filter == NULL &&
			target_vertex->quals == NULL &&
			RelationIsUstoreFormat(target_vertex->rel) &&
			target_vertex->key.index != NULL &&
			RelationIsUBTree(target_vertex->key.index) &&
			target_vertex->key.type == INT8OID &&
			graph_index_nkeyatts(target_vertex->key.index) == 1 &&
			(target_vertex->key.index->rd_indoption[0] & INDOPTION_DESC) == 0 &&
			list->sample_left == 0 &&
			list->limit < 0 &&
			!IsolationIsSerializable();
		int			start_count = list->count;
		int64	   *pending_verts = NULL;
		int			npending = 0;
		int			pending_cap = 0;
		int64		pending_stack[64];

		if (batch_vcheck)
		{
			pending_verts = pending_stack;
			pending_cap = 64;
		}

		/* Fast zero-copy UBTree neighbor expansion (zero rescan, persistent L1 route cache). */
		bool		ubt_fast_done = false;
		if (index_only && edge->quals == NULL && list->weights == NULL &&
			list->sample_left == 0 && list->limit < 0 &&
			RelationIsUBTree(probe->index) &&
			probe->other_index_offset >= 0 && probe->other_is_int8 &&
			probe->key_index_offset >= 0 && probe->key_is_int8)
		{
			MemoryContext old_ctx = MemoryContextSwitchTo(store->context);
			if (unlikely(probe->scan == NULL))
				probe->scan = index_beginscan(probe->rel, probe->index, probe->snapshot, 1, 0);
			MemoryContextSwitchTo(old_ctx);

			GgcTraverseFastEmitCtx tctx;
			tctx.store = store;
			tctx.edge = edge;
			tctx.vertex = incoming ? edge->source : edge->destination;
			tctx.list = list;
			tctx.id = id;
			tctx.pass = pass;
			tctx.batch_vcheck = batch_vcheck;
			tctx.pending_ptr = &pending_verts;
			tctx.npending_ptr = &npending;
			tctx.pending_cap_ptr = &pending_cap;
			tctx.pending_stack = pending_stack;

			if (UBTreeGraphBatchExpand(probe->scan, &id, 1,
					probe->other_index_offset, true,
					probe->key_index_offset, true,
					false, 0, ubt_traverse_emit, &tctx, NULL, NULL,
					ubt_traverse_emit_slice))
				ubt_fast_done = true;
		}

		if (!ubt_fast_done)
		{
		if (indexed)
		{
			start_probe(probe, id, index_only);
			if (probe->adj)
				store->adj_probes++;
		}
		else
			heap = tableam_scan_begin(edge->rel, store->snapshot, 0, NULL);
		for (;;)
		{
			bool		isnull;
			Datum		value;
			int64		src;
			int64		dst;
			int64		neighbor;
			int64		edge_id;
			TraverseElement *vertex;
			bool		from_itup = false;

			if (index_only)
			{
				ItemPointer tid = index_getnext_tid(probe->scan, ForwardScanDirection);

				if (tid == NULL)
					break;
				if (!probe->scan->xs_recheck_itup && probe->scan->xs_itup != NULL)
				{
					if (unlikely(IsolationIsSerializable()))
						PredicateLockPage(edge->rel, ItemPointerGetBlockNumber(tid), store->snapshot);
					from_itup = true;
				}
				else if (!graph_index_fetch_heap(probe->scan, ensure_element_slot(store, edge)))
					continue;
			}
			else
			{
				TupleTableSlot *eslot = ensure_element_slot(store, edge);
				bool		got = indexed ?
					graph_index_getnext_slot(probe->scan, ForwardScanDirection, eslot) :
					graph_table_scan_getnextslot(heap, ForwardScanDirection, eslot);

				if (!got)
					break;
			}

			if (indexed && probe->adj)
			{
				if (unlikely(probe->scan->xs_recheck))
					elog(ERROR, "graph adjacency probe returned a lossy match");
				if (from_itup)
					store->adj_covered++;
				else
					store->adj_heap_fetches++;
			}
			CHECK_FOR_INTERRUPTS();
			/* Stop speculative work even when most edges fail their quals.
			 * Actual searches never inherit this sampling limit. */
			if (list->sample_left && --list->sample_left == 0)
			{
				complete = false;
				break;
			}
			if (from_itup)
			{
				IndexTuple	itup = probe->scan->xs_itup;
				Oid			other_type = incoming ? edge->src.type : edge->dst.type;

				if (edge->quals && !element_matches_itup(store, edge, incoming, idxdesc, itup))
					continue;
				if (likely(!IndexTupleHasNulls(itup) && probe->other_index_offset >= 0 && probe->other_is_int8))
				{
					memcpy(&neighbor, (char *) itup + MAXALIGN(sizeof(IndexTupleData)) + probe->other_index_offset, sizeof(neighbor));
				}
				else
				{
					value = index_getattr(itup, probe->other_index_attno, idxdesc, &isnull);
					if (isnull)
						continue;
					neighbor = GgcIntegerKeyValue(value, other_type);
				}
				if (pass == 1 && neighbor == id)
					continue;
				vertex = incoming ? edge->source : edge->destination;
				if (likely(!IndexTupleHasNulls(itup) && probe->key_index_offset >= 0 && probe->key_is_int8))
				{
					memcpy(&edge_id, (char *) itup + MAXALIGN(sizeof(IndexTupleData)) + probe->key_index_offset, sizeof(edge_id));
				}
				else
				{
					value = index_getattr(itup, probe->key_index_attno, idxdesc, &isnull);
					if (isnull)
						elog(ERROR, "null graph edge identity");
					edge_id = GgcIntegerKeyValue(value, edge->key.type);
				}
			}
			else
			{
				TupleTableSlot *slot = ensure_element_slot(store, edge);
				value = slot_getattr(slot, edge->src.attno, &isnull);
				if (isnull)
					continue;
				src = GgcIntegerKeyValue(value, edge->src.type);
				value = slot_getattr(slot, edge->dst.attno, &isnull);
				if (isnull)
					continue;
				dst = GgcIntegerKeyValue(value, edge->dst.type);
				if (!incoming && src == id)
				{
					neighbor = dst;
					vertex = edge->destination;
				}
				else if (direction != GGC_DIR_OUT && dst == id &&
						 (pass == 0 || src != id))
				{
					neighbor = src;
					vertex = edge->source;
				}
				else
					continue;
				if (edge->quals && !element_matches(store, edge))
					continue;
				value = slot_getattr(slot, edge->key.attno, &isnull);
				if (isnull)
					elog(ERROR, "null graph edge identity");
				edge_id = GgcIntegerKeyValue(value, edge->key.type);
			}
			if (store->identities)
			{
				if (!pattern_neighbor(store, vertex, &neighbor))
					continue;
			}
			else
			{
				if (store->edge_filter &&
					!hash_search(store->edge_filter, &edge_id, HASH_FIND, NULL))
					continue;
				if (neighbor != id)
				{
					if (batch_vcheck)
					{
						bool cached = false;
						if (store->visible)
						{
							VisibleVertex *e = &store->visible[murmurhash64(neighbor) & (store->nvisible - 1)];
							if (e->valid && e->id == neighbor)
								cached = true;
						}
						if (!cached)
						{
							if (npending == pending_cap)
							{
								int new_cap = pending_cap * 2;
								if (pending_verts == pending_stack)
								{
									pending_verts = palloc_array(int64, new_cap);
									memcpy(pending_verts, pending_stack, sizeof(int64) * npending);
								}
								else
									pending_verts = repalloc_array(pending_verts, int64, new_cap);
								pending_cap = new_cap;
							}
							pending_verts[npending++] = neighbor;
						}
					}
					else if (!GgcTraverseVertexExists(store, neighbor))
						continue;
				}
			}
			if (list->count == list->limit)
			{
				complete = false;
				break;
			}
			if (list->count == list->capacity)
			{
				int			size = list->count ? list->count * 2 : 16;

				if (list->count >= list->max_neighbors)
					ereport(ERROR,
							(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
							 errmsg("graph adjacency exceeds the traversal memory budget")));
				list->capacity = Min(list->max_neighbors, size);
				if (list->items)
					list->items = repalloc_array(list->items, GgcNeighbor, list->capacity);
				else
					list->items = (GgcNeighbor *) MemoryContextAlloc(list->caller, sizeof(GgcNeighbor) * list->capacity);
				if (list->weights)
				{
					if (*list->weights)
						*list->weights = repalloc_array(*list->weights, double, list->capacity);
					else
						*list->weights = (double *) MemoryContextAlloc(list->caller, sizeof(double) * list->capacity);
				}
			}
			if (list->weights)
			{
				if (from_itup)
				{
					Datum weight = index_getattr(probe->scan->xs_itup,
						probe->weight_index_attno, idxdesc, &isnull);
					double converted = weight_value(store, weight, isnull);

					check_weight(converted);
					(*list->weights)[list->count] = converted;
				}
				else
					(*list->weights)[list->count] = edge_weight(store, ensure_element_slot(store, edge));
			}
			if (store->identities)
				edge_id = lookup_identity(store, edge, edge_id, true)->token;
			list->items[list->count++] = (GgcNeighbor) {neighbor, edge_id};
		}
		if (edge->slot)
			ExecClearTuple(edge->slot);
		if (indexed)
		{
			probe->scan->xs_want_itup = false;
			/* graph_adj retains only private tuple bytes. A NULL-key
			 * rescan would repeat the same directory and slot lookup. */
			if (!probe->adj || !index_only)
				index_rescan(probe->scan, NULL, 1, NULL, 0);
		}
		else
			tableam_scan_end(heap);
		}

		if (batch_vcheck && npending > 0)
		{
			if (npending < 4)
			{
				bool any_missing = false;
				for (int i = 0; i < npending; i++)
				{
					if (!GgcTraverseVertexExists(store, pending_verts[i]))
						any_missing = true;
				}
				if (unlikely(any_missing))
				{
					int dst_i = start_count;
					for (int i = start_count; i < list->count; i++)
					{
						int64 nid = list->items[i].vertex;
						if (nid == id || GgcTraverseVertexExists(store, nid))
							list->items[dst_i++] = list->items[i];
					}
					list->count = dst_i;
				}
			}
			else
			{
				int64	   *uniq = NULL;
				bool	   *vfound = NULL;
				int			nuniq = 0;

				if (!batch_verify_vertices(store, target_vertex, pending_verts, npending,
										   &uniq, &vfound, &nuniq))
				{
					/* Rare dangling-edge compaction preserving exact original edge order. */
					int dst_i = start_count;
					for (int i = start_count; i < list->count; i++)
					{
						int64 nid = list->items[i].vertex;
						bool keep = (nid == id);
						if (!keep)
						{
							int lo = 0, hi = nuniq - 1;
							bool in_uniq = false;
							while (lo <= hi)
							{
								int mid = (lo + hi) >> 1;
								if (uniq[mid] == nid)
								{
									in_uniq = true;
									keep = vfound[mid];
									break;
								}
								if (uniq[mid] < nid)
									lo = mid + 1;
								else
									hi = mid - 1;
							}
							if (!in_uniq)
								keep = true; /* was already cached visible before scan */
						}
						if (keep)
							list->items[dst_i++] = list->items[i];
					}
					list->count = dst_i;
					pfree(vfound);
				}
			}
		}
		if (pending_verts != NULL && pending_verts != pending_stack)
			pfree(pending_verts);

		if (!complete)
			return false;
	}
	return true;
}

/* Probe only one indexed, single-edge adjacency. A full sample gives a
 * lower bound on the degree. Its row count never enters the result set. */
double
GgcTraverseSampleFanout(GgcTraverseStore *store, int64 id,
						GgcSearchDir direction, double estimate)
{
	NeighborList list = {0};
	bool		complete;

	list.max_neighbors = store->max_neighbors;
	list.limit = 64;
	list.sample_left = 129;

	Assert(!store->identities && GgcTraverseIndexed(store, direction));
	list.caller = MemoryContextSwitchTo(store->context);
	complete = scan_neighbors(store, store->edges, id, direction, &list);
	MemoryContextSwitchTo(list.caller);
	if (list.items)
		pfree(list.items);
	if (complete)
		return list.count;
	return Max(estimate, list.count + (list.sample_left != 0));
}

int
GgcTraverseNeighbors(GgcTraverseStore *store, int64 id, GgcSearchDir direction,
					 GgcNeighbor **result)
{
	return GgcTraverseLimitedNeighbors(store, id, direction, result, -1);
}

/* An optional reverse probe may abandon a high-degree vertex. Return -1
 * after releasing the cursor and never offer partial results as a list. */
static int
expand_neighbors(GgcTraverseStore *store, int64 id, GgcSearchDir direction,
				 GgcNeighbor **result, int first, int end, int limit, double **weights)
{
	NeighborList list = {0};
	bool		complete;

	list.weights = weights;
	list.max_neighbors = store->max_neighbors;
	list.limit = limit;

	check_direction(direction);
	*result = NULL;
	if (weights)
	{
		*weights = NULL;
		list.max_neighbors = (Size) store->max_neighbors * sizeof(GgcNeighbor) /
			(sizeof(GgcNeighbor) + sizeof(double));
	}
	if (!GgcTraverseVertexExists(store, id))
		return 0;
	list.caller = MemoryContextSwitchTo(store->context);
	if (!store->identities)
		complete = scan_neighbors(store, store->edges, id, direction, &list);
	else
	{
		TraverseIdentity *from = get_identity(store, id, false);

		complete = true;
		for (int i = first; i < end; i++)
		{
			TraverseElement *edge = &store->edges[i];
			bool		out = direction != GGC_DIR_IN && from->element == edge->source;
			bool		in = direction != GGC_DIR_OUT && from->element == edge->destination;
			GgcSearchDir local;

			if (!out && !in)
				continue;
			local = out && in ? GGC_DIR_BOTH : out ? GGC_DIR_OUT : GGC_DIR_IN;
			if (!scan_neighbors(store, edge, from->key, local, &list))
			{
				complete = false;
				break;
			}
		}
	}
	MemoryContextSwitchTo(list.caller);
	if (!complete)
	{
		if (list.items)
			pfree(list.items);
		if (weights && *weights)
		{
			pfree(*weights);
			*weights = NULL;
		}
		return -1;
	}
	*result = list.items;
	return list.count;
}

int
GgcTraverseLimitedNeighbors(GgcTraverseStore *store, int64 id,
							GgcSearchDir direction, GgcNeighbor **result, int limit)
{
	return expand_neighbors(store, id, direction, result, 0, store->nedges, limit, NULL);
}

int
GgcTraverseStepNeighbors(GgcTraverseStore *store, int64 id,
						 GgcSearchDir direction, GgcNeighbor **result, int step, int limit)
{
	if (step < 0 || step >= store->nedges)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("graph step refers to an unselected edge element")));
	return expand_neighbors(store, id, direction, result, step, step + 1, limit, NULL);
}

int
GgcTraverseWeightedNeighbors(GgcTraverseStore *store, int64 id,
							 GgcSearchDir direction, GgcNeighbor **result,
							 double **weights, int limit)
{
	if (!weights || !store->weight_attno)
		elog(ERROR, "graph traversal weight is not bound");
	if (!store->weight_validated)
		validate_weights(store);
	return expand_neighbors(store, id, direction, result, 0, store->nedges, limit, weights);
}

void
GgcTraverseAccumulateAdjStats(const GgcTraverseStore *store, uint64 *probes,
							  uint64 *covered, uint64 *heap_fetches)
{
	*probes += store->adj_probes;
	*covered += store->adj_covered;
	*heap_fetches += store->adj_heap_fetches;
}

void
GgcTraverseClose(GgcTraverseStore *store)
{
	for (int i = 0; i < store->nedges; i++)
	{
		TraverseElement *edge = &store->edges[i];

		if (edge->slot)
			ExecDropSingleTupleTableSlot(edge->slot);
		close_probe(&edge->src);
		close_probe(&edge->dst);
		table_close(edge->rel, NoLock);
	}
	for (int i = 0; i < store->nvertices; i++)
	{
		TraverseElement *vertex = &store->vertices[i];

		if (vertex->slot)
			ExecDropSingleTupleTableSlot(vertex->slot);
		close_probe(&vertex->key);
		table_close(vertex->rel, NoLock);
	}
	relation_close(store->graph, NoLock);
	UnregisterSnapshot(store->snapshot);
	MemoryContextDelete(store->context);
}
