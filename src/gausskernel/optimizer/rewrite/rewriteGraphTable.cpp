/*-------------------------------------------------------------------------
 *
 * rewriteGraphTable.cpp
 *    Support for rewriting GRAPH_TABLE clauses (ported directly from PG19
 *    rewriteGraphTable.c, preserving Query->graph_program IR).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup.h"
#include "access/sysattr.h"
#include "catalog/indexing.h"
#include "catalog/pg_am.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_propgraph_element.h"
#include "catalog/pg_propgraph_element_label.h"
#include "catalog/pg_propgraph_label.h"
#include "catalog/pg_propgraph_label_property.h"
#include "catalog/pg_propgraph_property.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "graph/graph_compat.h"
#include "miscadmin.h"
#include "nodes/graphnodes.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/var.h"
#include "parser/analyze.h"
#include "parser/parse_coerce.h"
#include "parser/parse_collate.h"
#include "parser/parse_func.h"
#include "parser/parse_graphtable.h"
#include "parser/parse_node.h"
#include "parser/parse_oper.h"
#include "parser/parse_relation.h"
#include "parser/parsetree.h"
#include "rewrite/rewriteGraphTable.h"
#include "rewrite/rewriteHandler.h"
#include "rewrite/rewriteManip.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/syscache.h"

struct path_factor {
    GraphElementPatternKind kind;
    const char *variable;
    Node *labelexpr;
    Node *whereClause;
    int factorpos;
    List *labeloids;
    struct path_factor *src_pf;
    struct path_factor *dest_pf;
};

struct path_element {
    struct path_factor *path_factor;
    Oid elemoid;
    Oid reloid;
    Oid srcvertexid;
    Oid destvertexid;
    List *src_quals;
    List *dest_quals;
};

static Node *replace_property_refs(Oid propgraphid, Node *node, const List *mappings);
static List *build_edge_vertex_link_quals(HeapTuple edgetup, int edgerti, int refrti, Oid refid,
                                          AttrNumber catalog_key_attnum, AttrNumber catalog_ref_attnum,
                                          AttrNumber catalog_eqop_attnum);
static List *generate_queries_for_graph_pattern(RangeTblEntry *rte);
static Query *generate_query_for_graph_path(RangeTblEntry *rte, List *graph_path);
static Node *generate_setop_from_pathqueries(List *pathqueries, List **rtable, List **targetlist);
static List *generate_queries_for_path_pattern_recurse(RangeTblEntry *rte, List *pathqueries, List *cur_path,
                                                       List *path_elem_lists, int elempos, int *prefix_budget);
static Query *generate_query_for_empty_path_pattern(RangeTblEntry *rte);
static Query *generate_union_from_pathqueries(List **pathqueries);
static List *get_path_elements_for_path_factor(Oid propgraphid, struct path_factor *pf);
static bool is_property_associated_with_label(Oid labeloid, Oid propoid);
static Node *get_element_property_expr(Oid elemoid, Oid propoid, int rtindex);
static GgcFixedProgram *build_pgq_fixed_program(RangeTblEntry *rte, List *graph_path, Query *path_query);

static int32
graph_select_common_typmod(List *exprs, Oid common_type)
{
    ListCell *lc;
    bool first = true;
    int32 result = -1;

    foreach (lc, exprs) {
        Node *expr = (Node *) lfirst(lc);
        if (exprType(expr) != common_type) {
            return -1;
        }
        if (first) {
            result = exprTypmod(expr);
            first = false;
        } else if (result != exprTypmod(expr)) {
            return -1;
        }
    }
    return result;
}

static void
graph_construct_setop_targetlist(ParseState *pstate, SetOperationStmt *op,
                                 const List *ltargetlist, const List *rtargetlist,
                                 List **targetlist, const char *context)
{
    ListCell *ltl;
    ListCell *rtl;

    if (list_length(ltargetlist) != list_length(rtargetlist)) {
        ereport(ERROR,
                (errcode(ERRCODE_SYNTAX_ERROR),
                 errmsg("each %s query must have the same number of columns", context)));
    }

    if (targetlist) {
        *targetlist = NIL;
    }
    op->colTypes = NIL;
    op->colTypmods = NIL;
    op->colCollations = NIL;
    op->groupClauses = NIL;

    forboth (ltl, ltargetlist, rtl, rtargetlist) {
        TargetEntry *ltle = (TargetEntry *) lfirst(ltl);
        TargetEntry *rtle = (TargetEntry *) lfirst(rtl);
        Node *lcolnode = (Node *) ltle->expr;
        Node *rcolnode = (Node *) rtle->expr;
        Oid lcoltype = exprType(lcolnode);
        Oid rcoltype = exprType(rcolnode);
        Node *bestexpr = NULL;
        Oid rescoltype;
        int32 rescoltypmod;
        Oid rescolcoll;
        List *pair = list_make2(lcolnode, rcolnode);

        rescoltype = select_common_type(pstate, pair, context, &bestexpr);
        if (!can_coerce_type(1, &lcoltype, &rescoltype, COERCION_IMPLICIT) ||
            !can_coerce_type(1, &rcoltype, &rescoltype, COERCION_IMPLICIT)) {
            ereport(ERROR,
                    (errcode(ERRCODE_DATATYPE_MISMATCH),
                     errmsg("%s types %s and %s cannot be matched",
                            context, format_type_be(lcoltype), format_type_be(rcoltype))));
        }

        rescoltypmod = graph_select_common_typmod(pair, rescoltype);
        rescolcoll = select_common_collation(pstate, pair, true);

        op->colTypes = lappend_oid(op->colTypes, rescoltype);
        op->colTypmods = lappend_int(op->colTypmods, rescoltypmod);
        op->colCollations = lappend_oid(op->colCollations, rescolcoll);

        if (targetlist) {
            TargetEntry *tle = makeTargetEntry((Expr *) makeVar(1, ltle->resno, rescoltype,
                                                                rescoltypmod, rescolcoll, 0),
                                               ltle->resno, ltle->resname, false);
            *targetlist = lappend(*targetlist, tle);
        }
    }
}

/*
 * Convert GRAPH_TABLE clause into a subquery using relational operators,
 * attaching Query->graph_program for the native graph planner.
 */
Query *
rewriteGraphTable(Query *parsetree, int rt_index)
{
    RangeTblEntry *rte;
    Query *graph_table_query;
    List *pathqueries;

    rte = rt_fetch(rt_index, parsetree->rtable);

    pathqueries = generate_queries_for_graph_pattern(rte);
    graph_table_query = generate_union_from_pathqueries(&pathqueries);

    AcquireRewriteLocks(graph_table_query, false);

    /*
     * Preserve the property graph's permission, lock, and invalidation entry
     * as an unreferenced RTE_RELATION (matching view rewriting's OLD RTE
     * contract) before converting this RTE into an RTE_SUBQUERY.
     */
    if (OidIsValid(rte->relid)) {
        RangeTblEntry *pg_rte = makeNode(RangeTblEntry);
        char *graph_name = get_rel_name(rte->relid);

        pg_rte->rtekind = RTE_RELATION;
        pg_rte->relid = rte->relid;
        pg_rte->relkind = RELKIND_PROPGRAPH;
        pg_rte->inh = false;
        pg_rte->inFromCl = false;
        pg_rte->requiredPerms = rte->requiredPerms;
        pg_rte->checkAsUser = rte->checkAsUser;
        pg_rte->alias = rte->alias ? (Alias *) copyObject(rte->alias) : NULL;
        pg_rte->eref = rte->eref ? (Alias *) copyObject(rte->eref) :
            makeAlias(graph_name ? graph_name : "propgraph", NIL);
        pg_rte->relname = graph_name;
        parsetree->rtable = lappend(parsetree->rtable, pg_rte);
    }

    rte->rtekind = RTE_SUBQUERY;
    rte->relid = InvalidOid;
    rte->relkind = 0;
    rte->requiredPerms = 0;
    rte->checkAsUser = InvalidOid;
    rte->subquery = graph_table_query;
    rte->lateral = true;

    rte->graph_pattern = NULL;
    rte->graph_table_columns = NIL;

    return parsetree;
}

static List *
collect_path_factors(List *path_factors, List *path_pattern)
{
    struct path_factor *prev_pf = NULL;

    Assert(list_length(path_pattern) > 0);

    foreach_node(GraphElementPattern, gep, path_pattern) {
        struct path_factor *pf = NULL;

        Assert(gep->kind == VERTEX_PATTERN || IS_EDGE_PATTERN(gep->kind));
        Assert(!gep->quantifier);

        foreach_ptr(struct path_factor, other, path_factors) {
            if (gep->variable && other->variable &&
                strcmp(gep->variable, other->variable) == 0) {
                if (other->kind != gep->kind) {
                    ereport(ERROR,
                            (errcode(ERRCODE_WRONG_OBJECT_TYPE),
                             errmsg("element patterns with same variable name \"%s\" but different element pattern types",
                                    gep->variable)));
                }

                if (!other->labelexpr) {
                    other->labelexpr = gep->labelexpr;
                } else if (gep->labelexpr && !equal(other->labelexpr, gep->labelexpr)) {
                    ereport(ERROR,
                            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                             errmsg("element patterns with same variable name \"%s\" but different label expressions are not supported",
                                    gep->variable)));
                }

                if (!other->whereClause) {
                    other->whereClause = gep->whereClause;
                } else if (gep->whereClause) {
                    other->whereClause = (Node *) makeBoolExpr(AND_EXPR,
                                                               list_make2(other->whereClause, gep->whereClause),
                                                               -1);
                }
                pf = other;
                break;
            }
        }

        if (!pf) {
            pf = palloc0_object(struct path_factor);
            pf->factorpos = list_length(path_factors);
            pf->kind = gep->kind;
            pf->labelexpr = gep->labelexpr;
            pf->variable = gep->variable;
            pf->whereClause = gep->whereClause;

            path_factors = lappend(path_factors, pf);
        }

        if (prev_pf) {
            if (prev_pf->kind == EDGE_PATTERN_RIGHT || prev_pf->kind == EDGE_PATTERN_ANY) {
                Assert(!IS_EDGE_PATTERN(pf->kind));
                if (prev_pf->dest_pf && prev_pf->dest_pf != pf) {
                    ereport(ERROR,
                            (errcode(ERRCODE_INVALID_OBJECT_DEFINITION),
                             errmsg("an edge cannot connect more than two vertices even in a cyclic pattern")));
                }
                prev_pf->dest_pf = pf;
            } else if (prev_pf->kind == EDGE_PATTERN_LEFT) {
                Assert(!IS_EDGE_PATTERN(pf->kind));
                if (prev_pf->src_pf && prev_pf->src_pf != pf) {
                    ereport(ERROR,
                            (errcode(ERRCODE_INVALID_OBJECT_DEFINITION),
                             errmsg("an edge cannot connect more than two vertices even in a cyclic pattern")));
                }
                prev_pf->src_pf = pf;
            } else {
                Assert(prev_pf->kind == VERTEX_PATTERN);
                Assert(IS_EDGE_PATTERN(pf->kind));
            }

            if (pf->kind == EDGE_PATTERN_RIGHT || pf->kind == EDGE_PATTERN_ANY) {
                Assert(!IS_EDGE_PATTERN(prev_pf->kind));
                if (pf->src_pf && pf->src_pf != prev_pf) {
                    ereport(ERROR,
                            (errcode(ERRCODE_INVALID_OBJECT_DEFINITION),
                             errmsg("an edge cannot connect more than two vertices even in a cyclic pattern")));
                }
                pf->src_pf = prev_pf;
            } else if (pf->kind == EDGE_PATTERN_LEFT) {
                Assert(!IS_EDGE_PATTERN(prev_pf->kind));
                if (pf->dest_pf && pf->dest_pf != prev_pf) {
                    ereport(ERROR,
                            (errcode(ERRCODE_INVALID_OBJECT_DEFINITION),
                             errmsg("an edge cannot connect more than two vertices even in a cyclic pattern")));
                }
                pf->dest_pf = prev_pf;
            } else {
                Assert(pf->kind == VERTEX_PATTERN);
                Assert(IS_EDGE_PATTERN(prev_pf->kind));
            }
        }

        prev_pf = pf;
    }

    return path_factors;
}

#define MAX_EDGE_REPETITIONS    8
#define MAX_LENGTH_COMBINATIONS 32
#define MAX_QUANTIFIED_QUERIES  128
#define MAX_QUANTIFIED_PREFIXES 8192

static int
count_graph_lengths(List *patterns)
{
    int count = 0;

    foreach_node(List, path, patterns) {
        foreach_node(GraphElementPattern, gep, path) {
            int lower;
            int upper;
            int width;

            if (!gep->quantifier) {
                continue;
            }
            lower = linitial_int(gep->quantifier);
            upper = lsecond_int(gep->quantifier);
            Assert(IS_EDGE_PATTERN(gep->kind) && gep->labelexpr &&
                   !gep->variable && !gep->whereClause);
            Assert(lower >= 1 && lower <= upper);
            if (upper > MAX_EDGE_REPETITIONS) {
                ereport(ERROR,
                        (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                         errmsg("quantified edge exceeds the limit of %d hops", MAX_EDGE_REPETITIONS),
                         errhint("Use graph_paths for longer traversals.")));
            }
            width = upper - lower + 1;
            if (count > MAX_LENGTH_COMBINATIONS / width) {
                ereport(ERROR,
                        (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                         errmsg("too many length combinations in quantified graph pattern")));
            }
            count = Max(count, 1) * width;
        }
    }
    return count;
}

static List *
expand_graph_lengths(List *path, int *combination)
{
    List *expanded = NIL;

    foreach_node(GraphElementPattern, gep, path) {
        int lower;
        int width;
        int hops;

        if (!gep->quantifier) {
            expanded = lappend(expanded, gep);
            continue;
        }
        lower = linitial_int(gep->quantifier);
        width = lsecond_int(gep->quantifier) - lower + 1;
        hops = lower + *combination % width;
        *combination /= width;

        for (int i = 0; i < hops; i++) {
            GraphElementPattern *edge = makeNode(GraphElementPattern);

            if (i > 0) {
                GraphElementPattern *vertex = makeNode(GraphElementPattern);
                vertex->kind = VERTEX_PATTERN;
                vertex->location = gep->location;
                expanded = lappend(expanded, vertex);
            }
            edge->kind = gep->kind;
            edge->labelexpr = gep->labelexpr;
            edge->location = gep->location;
            expanded = lappend(expanded, edge);
        }
    }
    return expanded;
}

static List *
generate_queries_for_graph_pattern(RangeTblEntry *rte)
{
    List *patterns = rte->graph_pattern->path_pattern_list;
    List *pathqueries = NIL;
    int lengths = count_graph_lengths(patterns);
    int budget = MAX_QUANTIFIED_PREFIXES;

    Assert(patterns != NIL);
    for (int i = 0; i < Max(lengths, 1); i++) {
        int combination = i;
        List *path_elem_lists = NIL;
        List *path_factors = NIL;

        foreach_node(List, path, patterns) {
            List *fixed = lengths ? expand_graph_lengths(path, &combination) : path;
            path_factors = collect_path_factors(path_factors, fixed);
        }
        Assert(combination == 0);
        foreach_ptr(struct path_factor, pf, path_factors) {
            path_elem_lists = lappend(path_elem_lists,
                                      get_path_elements_for_path_factor(rte->relid, pf));
        }

        pathqueries = generate_queries_for_path_pattern_recurse(rte, pathqueries,
                                                                NIL, path_elem_lists, 0,
                                                                lengths ? &budget : NULL);
    }
    if (!pathqueries) {
        pathqueries = list_make1(generate_query_for_empty_path_pattern(rte));
    }

    return pathqueries;
}

static bool
path_prefix_matches(List *prefix)
{
    int n = list_length(prefix);
    struct path_element *edge = (struct path_element *) llast(prefix);
    struct path_factor *pf;
    struct path_element *src;
    struct path_element *dest;

    if (edge->path_factor->kind == VERTEX_PATTERN) {
        if (n == 1) {
            return true;
        }
        edge = (struct path_element *) list_nth(prefix, n - 2);
        if (edge->path_factor->kind == VERTEX_PATTERN) {
            return true;
        }
    }

    pf = edge->path_factor;
    Assert(IS_EDGE_PATTERN(pf->kind));
    src = pf->src_pf->factorpos < n ? (struct path_element *) list_nth(prefix, pf->src_pf->factorpos) : NULL;
    dest = pf->dest_pf->factorpos < n ? (struct path_element *) list_nth(prefix, pf->dest_pf->factorpos) : NULL;
    Assert(src || dest);

    return ((!src || src->elemoid == edge->srcvertexid) &&
            (!dest || dest->elemoid == edge->destvertexid)) ||
           (pf->kind == EDGE_PATTERN_ANY &&
            (!src || src->elemoid == edge->destvertexid) &&
            (!dest || dest->elemoid == edge->srcvertexid));
}

static List *
generate_queries_for_path_pattern_recurse(RangeTblEntry *rte, List *pathqueries, List *cur_path,
                                          List *path_elem_lists, int elempos, int *prefix_budget)
{
    List *path_elems = list_nth_node(List, path_elem_lists, elempos);
    bool multipath = list_length(rte->graph_pattern->path_pattern_list) > 1;

    check_stack_depth();

    foreach_ptr(struct path_element, pe, path_elems) {
        cur_path = lappend(cur_path, pe);

        if (multipath || prefix_budget) {
            CHECK_FOR_INTERRUPTS();
            if (prefix_budget && --(*prefix_budget) < 0) {
                ereport(ERROR,
                        (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                         errmsg("too many label combinations in quantified graph pattern")));
            }
            if (!path_prefix_matches(cur_path)) {
                cur_path = graph_list_delete_last(cur_path);
                continue;
            }
        }

        if (list_length(path_elem_lists) == list_length(cur_path)) {
            Query *pathquery;

            Assert(elempos == list_length(path_elem_lists) - 1);
            if (prefix_budget && list_length(pathqueries) >= MAX_QUANTIFIED_QUERIES) {
                ereport(ERROR,
                        (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                         errmsg("too many query branches in quantified graph pattern")));
            }
            pathquery = generate_query_for_graph_path(rte, cur_path);
            if (pathquery) {
                pathqueries = lappend(pathqueries, pathquery);
            }
        } else {
            pathqueries = generate_queries_for_path_pattern_recurse(rte, pathqueries,
                                                                    cur_path,
                                                                    path_elem_lists,
                                                                    elempos + 1, prefix_budget);
        }
        cur_path = graph_list_delete_last(cur_path);
    }

    return pathqueries;
}

static Query *
generate_query_for_graph_path(RangeTblEntry *rte, List *graph_path)
{
    Query *path_query = makeNode(Query);
    List *fromlist = NIL;
    List *qual_exprs = NIL;
    List *vars;

    path_query->commandType = CMD_SELECT;

    foreach_ptr(struct path_element, pe, graph_path) {
        struct path_factor *pf = pe->path_factor;
        RangeTblRef *rtr;
        Relation rel;
        RangeTblEntry *elem_rte;
        ParseState *tmp_pstate;

        Assert(pf->kind == VERTEX_PATTERN || IS_EDGE_PATTERN(pf->kind));

        if (IS_EDGE_PATTERN(pf->kind)) {
            struct path_element *src_pe;
            struct path_element *dest_pe;
            Expr *edge_qual = NULL;

            Assert(pf->src_pf && pf->dest_pf);
            src_pe = (struct path_element *) list_nth(graph_path, pf->src_pf->factorpos);
            dest_pe = (struct path_element *) list_nth(graph_path, pf->dest_pf->factorpos);

            Assert(pf->src_pf == src_pe->path_factor &&
                   pf->dest_pf == dest_pe->path_factor);

            if (src_pe->elemoid == pe->srcvertexid &&
                dest_pe->elemoid == pe->destvertexid) {
                edge_qual = makeBoolExpr(AND_EXPR,
                                         list_concat((List *) copyObject(pe->src_quals),
                                                     (List *) copyObject(pe->dest_quals)),
                                         -1);
            }

            if (pf->kind == EDGE_PATTERN_ANY &&
                dest_pe->elemoid == pe->srcvertexid &&
                src_pe->elemoid == pe->destvertexid) {
                List *src_quals = (List *) copyObject(pe->dest_quals);
                List *dest_quals = (List *) copyObject(pe->src_quals);
                Expr *rev_edge_qual;

                ChangeVarNodes((Node *) dest_quals, pe->path_factor->src_pf->factorpos + 1,
                               pe->path_factor->dest_pf->factorpos + 1, 0);
                ChangeVarNodes((Node *) src_quals, pe->path_factor->dest_pf->factorpos + 1,
                               pe->path_factor->src_pf->factorpos + 1, 0);

                rev_edge_qual = makeBoolExpr(AND_EXPR, list_concat(src_quals, dest_quals), -1);
                if (edge_qual) {
                    edge_qual = makeBoolExpr(OR_EXPR, list_make2(edge_qual, rev_edge_qual), -1);
                } else {
                    edge_qual = rev_edge_qual;
                }
            }

            if (edge_qual == NULL) {
                return NULL;
            }

            qual_exprs = lappend(qual_exprs, edge_qual);
        } else {
            Assert(!pe->src_quals && !pe->dest_quals);
        }

        rel = table_open(pe->reloid, AccessShareLock);
        tmp_pstate = make_parsestate(NULL);
        elem_rte = addRangeTableEntryForRelation(tmp_pstate, rel, NULL, true, false);
        table_close(rel, NoLock);
        path_query->rtable = lappend(path_query->rtable, elem_rte);
        rtr = makeNode(RangeTblRef);
        rtr->rtindex = list_length(path_query->rtable);
        fromlist = lappend(fromlist, rtr);

        Assert(pf->factorpos + 1 == rtr->rtindex);

        if (pf->whereClause) {
            Node *tr = replace_property_refs(rte->relid, pf->whereClause, list_make1(pe));
            qual_exprs = lappend(qual_exprs, tr);
        }
    }

    if (rte->graph_pattern->whereClause) {
        Node *path_quals = replace_property_refs(rte->relid,
                                                 (Node *) rte->graph_pattern->whereClause,
                                                 graph_path);
        qual_exprs = lappend(qual_exprs, path_quals);
    }

    path_query->jointree = makeFromExpr(fromlist,
                                        qual_exprs ? (Node *) makeBoolExpr(AND_EXPR, qual_exprs, -1) : NULL);

    path_query->targetList = castNode(List,
                                      replace_property_refs(rte->relid,
                                                            (Node *) rte->graph_table_columns,
                                                            graph_path));
    path_query->hasTargetSRFs = expression_returns_set((Node *) path_query->targetList);

    vars = pull_vars_of_level((Node *) list_make2(qual_exprs, path_query->targetList), 0);
    foreach_node(Var, var, vars) {
        RangeTblEntry *var_rte = rt_fetch(var->varno, path_query->rtable);
        var_rte->selectedCols = bms_add_member(var_rte->selectedCols,
                                               var->varattno - FirstLowInvalidHeapAttributeNumber);
    }

    path_query->graph_program = build_pgq_fixed_program(rte, graph_path, path_query);
    path_query->graph_program_disabled = (path_query->graph_program == NULL);

    return path_query;
}

static GgcProviderIdentity *
make_pgq_provider_identity(uint32 kind, const char *name)
{
    GgcProviderIdentity *identity = makeNode(GgcProviderIdentity);

    identity->struct_size = sizeof(GgcProviderIdentity);
    identity->abi_version = 1;
    identity->owner_extension_oid = InvalidOid;
    identity->kind = kind;
    identity->name = pstrdup(name);
    return identity;
}

static List *
mapping_attnums(HeapTuple tuple, AttrNumber catalog_attnum)
{
    bool isnull = false;
    Datum encoded;
    ArrayType *array;
    Datum *values;
    bool *nulls;
    int count;
    List *result = NIL;

    encoded = SysCacheGetAttr(PROPGRAPHELOID, tuple, catalog_attnum, &isnull);
    if (isnull) {
        return NIL;
    }
    array = DatumGetArrayTypeP(encoded);
    deconstruct_array(array, INT2OID, sizeof(int16), true, 's',
                      &values, &nulls, &count);
    for (int i = 0; i < count; i++) {
        if (nulls[i] || DatumGetInt16(values[i]) <= 0) {
            return NIL;
        }
        result = lappend_int(result, DatumGetInt16(values[i]));
    }
    return result;
}

static Bitmapset *
program_expression_variables(Node *expression, List *variables, bool *valid)
{
    Bitmapset *required = NULL;
    List *vars = pull_vars_of_level(expression, 0);

    foreach_node(Var, var, vars) {
        GgcVariable *mapped = NULL;

        foreach_node(GgcVariable, variable, variables) {
            if (variable->fallback_rti == var->varno) {
                mapped = variable;
                break;
            }
        }
        if (!mapped) {
            *valid = false;
            return NULL;
        }
        required = bms_add_member(required, mapped->variable_id);
    }
    return required;
}

static bool
pgq_pattern_connected(List *hops, const Bitmapset *vertices)
{
    Bitmapset *seen = bms_make_singleton(linitial_node(GgcFixedHop, hops)->input_variable);
    bool changed;
    bool connected;

    do {
        changed = false;
        foreach_node(GgcFixedHop, hop, hops) {
            bool input = bms_is_member(hop->input_variable, seen);
            bool output = bms_is_member(hop->output_variable, seen);

            if (input != output) {
                seen = bms_add_member(seen, input ? hop->output_variable : hop->input_variable);
                changed = true;
            }
        }
    } while (changed);
    connected = bms_equal(seen, vertices);
    bms_free(seen);
    return connected;
}

static GgcFixedProgram *
build_pgq_fixed_program(RangeTblEntry *rte, List *graph_path, Query *path_query)
{
    GgcFixedProgram *program = makeNode(GgcFixedProgram);
    GgcPathConstraint *constraint = makeNode(GgcPathConstraint);
    bool multipath = list_length(rte->graph_pattern->path_pattern_list) > 1;
    bool valid = true;
    int stage_id = 1;
    uint64 fingerprint = UINT64CONST(1469598103934665603);

    if (graph_path == NIL || list_length(graph_path) != list_length(path_query->rtable)) {
        return NULL;
    }
    program->native_access =
        contain_vars_of_level((Node *) path_query->jointree, 1) ||
        contain_vars_of_level((Node *) path_query->targetList, 1);

    program->semantic_version = GGC_GRAPH_SEMANTIC_VERSION;
    program->frontend_kind = 1;
    program->frontend_provider = make_pgq_provider_identity(1, "pgq_frontend");
    program->catalog_provider = make_pgq_provider_identity(2, "pgq_catalog");
    program->result_provider = make_pgq_provider_identity(3, "pgq_result");
    program->graph_oid = rte->relid;
    program->graph_rti = 0;
    program->catalog_generation = 0;

    foreach_ptr(struct path_element, pe, graph_path) {
        struct path_factor *pf = pe->path_factor;
        HeapTuple tuple;
        Form_pg_propgraph_element form;
        RangeTblEntry *fallback_rte;
        Relation relation;
        Form_pg_attribute key_attribute;
        AttrNumber identity_attnum;
        List *identity_attnums;
        Oid opclass;
        GgcVariable *variable;

        tuple = SearchSysCache1(PROPGRAPHELOID, ObjectIdGetDatum(pe->elemoid));
        if (!HeapTupleIsValid(tuple)) {
            return NULL;
        }
        form = (Form_pg_propgraph_element) GETSTRUCT(tuple);
        identity_attnums = mapping_attnums(tuple, Anum_pg_propgraph_element_pgekey);
        identity_attnum = list_length(identity_attnums) == 1 ?
            linitial_int(identity_attnums) : InvalidAttrNumber;
        fallback_rte = rt_fetch(pf->factorpos + 1, path_query->rtable);
        if (identity_attnums == NIL || fallback_rte->rtekind != RTE_RELATION ||
            fallback_rte->relid != pe->reloid || form->pgerelid != pe->reloid) {
            ReleaseSysCache(tuple);
            return NULL;
        }
        relation = table_open(pe->reloid, AccessShareLock);
        if (linitial_int(identity_attnums) > RelationGetDescr(relation)->natts) {
            table_close(relation, AccessShareLock);
            ReleaseSysCache(tuple);
            return NULL;
        }
        key_attribute = &RelationGetDescr(relation)->attrs[linitial_int(identity_attnums) - 1];
        opclass = GetDefaultOpClass(key_attribute->atttypid, BTREE_AM_OID);
        if (key_attribute->attisdropped) {
            table_close(relation, AccessShareLock);
            ReleaseSysCache(tuple);
            return NULL;
        }

        variable = makeNode(GgcVariable);
        variable->variable_id = pf->factorpos + 1;
        variable->entity_kind = form->pgekind == PGEKIND_VERTEX ? GGC_VERTEX : GGC_EDGE;
        variable->relation_oid = pe->reloid;
        variable->element_oid = pe->elemoid;
        variable->fallback_rti = pf->factorpos + 1;
        variable->identity_attnum = identity_attnum;
        variable->identity_attnums = identity_attnums;
        variable->key_type = key_attribute->atttypid;
        variable->key_opfamily = OidIsValid(opclass) ? get_opclass_family(opclass) : InvalidOid;
        variable->key_collation = key_attribute->attcollation;
        if (identity_attnum <= 0 || !key_attribute->attnotnull ||
            !OidIsValid(opclass) ||
            (key_attribute->atttypid != INT2OID && key_attribute->atttypid != INT4OID &&
             key_attribute->atttypid != INT8OID) ||
            relation->rd_rel->relkind != RELKIND_RELATION ||
            relation->rd_rel->relhassubclass || relation->rd_rlsdesc != NULL ||
            (relation->rd_options != NULL && ((StdRdOptions *) relation->rd_options)->enable_rowsecurity)) {
            program->native_access = true;
        }
        if (strcmp(NameStr(form->pgealias), RelationGetRelationName(relation)) != 0 ||
            variable->key_type != INT8OID) {
            fingerprint ^= ((uint64) variable->element_oid << 32) | variable->key_type;
            fingerprint *= UINT64CONST(1099511628211);
        }
        if (form->pgekind == PGEKIND_EDGE) {
            variable->source_attnums = mapping_attnums(tuple, Anum_pg_propgraph_element_pgesrckey);
            variable->destination_attnums = mapping_attnums(tuple, Anum_pg_propgraph_element_pgedestkey);
            if (variable->source_attnums == NIL || variable->destination_attnums == NIL) {
                table_close(relation, AccessShareLock);
                ReleaseSysCache(tuple);
                return NULL;
            }
            variable->source_attnum = list_length(variable->source_attnums) == 1 ?
                linitial_int(variable->source_attnums) : InvalidAttrNumber;
            variable->destination_attnum = list_length(variable->destination_attnums) == 1 ?
                linitial_int(variable->destination_attnums) : InvalidAttrNumber;
            if (variable->source_attnum <= 0 || variable->destination_attnum <= 0 ||
                !RelationGetDescr(relation)->attrs[linitial_int(variable->source_attnums) - 1].attnotnull ||
                !RelationGetDescr(relation)->attrs[linitial_int(variable->destination_attnums) - 1].attnotnull) {
                program->native_access = true;
            }
        }
        table_close(relation, AccessShareLock);
        ReleaseSysCache(tuple);
        program->variables = lappend(program->variables, variable);
        fingerprint ^= ((uint64) variable->relation_oid << 32) | (uint32) variable->fallback_rti;
        fingerprint *= UINT64CONST(1099511628211);
        if (variable->identity_attnum != 1 ||
            (variable->entity_kind == GGC_EDGE &&
             (variable->source_attnum != 2 || variable->destination_attnum != 3))) {
            fingerprint ^= ((uint64) variable->identity_attnum << 32) |
                           ((uint32) variable->source_attnum << 16) | variable->destination_attnum;
            fingerprint *= UINT64CONST(1099511628211);
        }
    }

    constraint->constraint_id = 1;
    constraint->mode = GGC_WALK;
    constraint->scope_kind = multipath ? GGC_SCOPE_PATTERN : GGC_SCOPE_PATH;
    constraint->first_vertex = -1;
    constraint->last_vertex = -1;
    foreach_node(GgcVariable, variable, program->variables) {
        if (variable->entity_kind == GGC_EDGE) {
            constraint->edge_variables = bms_add_member(constraint->edge_variables, variable->variable_id);
        } else {
            constraint->vertex_variables = bms_add_member(constraint->vertex_variables, variable->variable_id);
            if (constraint->first_vertex < 0) {
                constraint->first_vertex = variable->variable_id;
            }
            constraint->last_vertex = variable->variable_id;
        }
    }
    program->path_constraints = list_make1(constraint);

    foreach_ptr(struct path_element, pe, graph_path) {
        struct path_factor *pf = pe->path_factor;
        GgcFixedHop *hop;

        if (!IS_EDGE_PATTERN(pf->kind)) {
            continue;
        }
        hop = makeNode(GgcFixedHop);
        hop->stage_id = stage_id++;
        hop->edge_variable = pf->factorpos + 1;
        if (pf->kind == EDGE_PATTERN_RIGHT || pf->kind == EDGE_PATTERN_ANY) {
            hop->input_variable = pf->src_pf->factorpos + 1;
            hop->output_variable = pf->dest_pf->factorpos + 1;
            hop->direction = pf->kind == EDGE_PATTERN_ANY ? GGC_UNDIRECTED : GGC_OUT;
            if (pf->kind == EDGE_PATTERN_ANY && pe->srcvertexid != pe->destvertexid) {
                struct path_element *input = (struct path_element *) list_nth(graph_path, pf->src_pf->factorpos);
                hop->direction = input->elemoid == pe->srcvertexid ? GGC_OUT : GGC_IN;
            }
        } else {
            hop->input_variable = pf->dest_pf->factorpos + 1;
            hop->output_variable = pf->src_pf->factorpos + 1;
            hop->direction = GGC_IN;
        }
        hop->required_variables = bms_make_singleton(hop->input_variable);
        hop->constraint_ids = list_make1_int(constraint->constraint_id);
        program->hops = lappend(program->hops, hop);
        program->stage_order = lappend_int(program->stage_order, hop->stage_id);
    }

    if (program->hops == NIL ||
        (multipath && !pgq_pattern_connected(program->hops, constraint->vertex_variables))) {
        return NULL;
    }

    foreach_node(TargetEntry, target, path_query->targetList) {
        GgcOutput *output;
        Bitmapset *required;

        if (target->resjunk) {
            continue;
        }
        required = program_expression_variables((Node *) target->expr, program->variables, &valid);
        if (!valid) {
            return NULL;
        }
        output = makeNode(GgcOutput);
        output->result_attnum = target->resno;
        output->fallback_expression = (Expr *) copyObject(target->expr);
        output->result_type = exprType((Node *) target->expr);
        output->result_typmod = exprTypmod((Node *) target->expr);
        output->result_collation = exprCollation((Node *) target->expr);
        output->required_variables = required;
        program->outputs = lappend(program->outputs, output);
        foreach_node(GgcVariable, variable, program->variables) {
            if (bms_is_member(variable->variable_id, required)) {
                variable->user_visible = true;
            }
        }
    }

    if (program->outputs == NIL) {
        return NULL;
    }
    constraint->first_vertex = linitial_node(GgcFixedHop, program->hops)->input_variable;
    constraint->last_vertex = llast_node(GgcFixedHop, program->hops)->output_variable;
    if (multipath || list_length(program->variables) != 2 * list_length(program->hops) + 1) {
        foreach_node(GgcFixedHop, hop, program->hops) {
            if (multipath) {
                fingerprint ^= (uint64) hop->edge_variable;
                fingerprint *= UINT64CONST(1099511628211);
            }
            fingerprint ^= ((uint64) hop->input_variable << 32) | (uint32) hop->output_variable;
            fingerprint *= UINT64CONST(1099511628211);
        }
    }
    foreach_node(GgcFixedHop, hop, program->hops) {
        if (hop->direction != GGC_OUT) {
            foreach_node(GgcFixedHop, directional, program->hops) {
                fingerprint ^= directional->direction;
                fingerprint *= UINT64CONST(1099511628211);
            }
            break;
        }
    }
    program->semantic_fingerprint = fingerprint;
    return program;
}

static Query *
generate_query_for_empty_path_pattern(RangeTblEntry *rte)
{
    Query *query = makeNode(Query);

    query->commandType = CMD_SELECT;
    query->graph_program_disabled = true;
    query->rtable = NIL;
    query->jointree = makeFromExpr(NIL, (Node *) makeBoolConst(false, false));

    foreach_node(TargetEntry, te, rte->graph_table_columns) {
        Node *nte = (Node *) te->expr;
        te->expr = (Expr *) makeNullConst(exprType(nte), exprTypmod(nte), exprCollation(nte));
        query->targetList = lappend(query->targetList, te);
    }

    return query;
}

static Query *
generate_union_from_pathqueries(List **pathqueries)
{
    List *rtable = NIL;
    Query *sampleQuery = linitial_node(Query, *pathqueries);
    SetOperationStmt *sostmt;
    Query *union_query;
    int resno;
    ListCell *lctl;
    ListCell *lct;
    ListCell *lcm;
    ListCell *lcc;

    Assert(list_length(*pathqueries) > 0);

    if (list_length(*pathqueries) == 1) {
        *pathqueries = NIL;
        return sampleQuery;
    }

    sostmt = castNode(SetOperationStmt,
                      generate_setop_from_pathqueries(*pathqueries, &rtable, NULL));

    union_query = makeNode(Query);
    union_query->commandType = CMD_SELECT;
    union_query->rtable = rtable;
    union_query->setOperations = (Node *) sostmt;
    union_query->jointree = makeFromExpr(NIL, NULL);

    Assert(rt_fetch(1, rtable));
    union_query->targetList = NULL;
    resno = 1;
    forfour (lct, sostmt->colTypes,
             lcm, sostmt->colTypmods,
             lcc, sostmt->colCollations,
             lctl, sampleQuery->targetList) {
        Oid colType = lfirst_oid(lct);
        int32 colTypmod = lfirst_int(lcm);
        Oid colCollation = lfirst_oid(lcc);
        TargetEntry *sample_tle = (TargetEntry *) lfirst(lctl);
        char *colName;
        TargetEntry *tle;
        Var *var;

        Assert(!sample_tle->resjunk);
        colName = pstrdup(sample_tle->resname);
        var = makeVar(1, sample_tle->resno, colType, colTypmod, colCollation, 0);
        var->location = exprLocation((Node *) sample_tle->expr);
        tle = makeTargetEntry((Expr *) var, (AttrNumber) resno++, colName, false);
        union_query->targetList = lappend(union_query->targetList, tle);
    }

    *pathqueries = NIL;
    return union_query;
}

static Node *
generate_setop_from_pathqueries(List *pathqueries, List **rtable, List **targetlist)
{
    SetOperationStmt *sostmt;
    Query *lquery;
    Node *rarg;
    RangeTblRef *lrtr = makeNode(RangeTblRef);
    List *rtargetlist = NIL;
    RangeTblEntry *sub_rte;

    check_stack_depth();

    if (list_length(pathqueries) == 0) {
        if (targetlist) {
            *targetlist = NIL;
        }
        return NULL;
    }

    lquery = linitial_node(Query, pathqueries);
    IncrementVarSublevelsUp((Node *) lquery, 1, 1);

    sub_rte = addRangeTableEntryForSubquery(make_parsestate(NULL), lquery,
                                            makeAlias(psprintf("*SELECT* %d", list_length(*rtable) + 1), NIL),
                                            false, false);
    *rtable = lappend(*rtable, sub_rte);
    lrtr->rtindex = list_length(*rtable);
    rarg = generate_setop_from_pathqueries(list_delete_first(pathqueries), rtable, &rtargetlist);
    if (rarg == NULL) {
        if (targetlist) {
            *targetlist = NIL;
            foreach_node(TargetEntry, tle, lquery->targetList) {
                if (!tle->resjunk) {
                    *targetlist = lappend(*targetlist, tle);
                }
            }
        }
        return (Node *) lrtr;
    }

    sostmt = makeNode(SetOperationStmt);
    sostmt->op = SETOP_UNION;
    sostmt->all = true;
    sostmt->larg = (Node *) lrtr;
    sostmt->rarg = rarg;
    graph_construct_setop_targetlist(NULL, sostmt, lquery->targetList, rtargetlist, targetlist, "UNION");

    return (Node *) sostmt;
}

static struct path_element *
create_pe_for_element(struct path_factor *pf, Oid elemoid)
{
    HeapTuple eletup = SearchSysCache1(PROPGRAPHELOID, ObjectIdGetDatum(elemoid));
    Form_pg_propgraph_element pgeform;
    struct path_element *pe;

    if (!HeapTupleIsValid(eletup)) {
        elog(ERROR, "cache lookup failed for property graph element %u", elemoid);
    }
    pgeform = (Form_pg_propgraph_element) GETSTRUCT(eletup);

    if ((pgeform->pgekind == PGEKIND_VERTEX && pf->kind != VERTEX_PATTERN) ||
        (pgeform->pgekind == PGEKIND_EDGE && !IS_EDGE_PATTERN(pf->kind))) {
        ReleaseSysCache(eletup);
        return NULL;
    }

    pe = palloc0_object(struct path_element);
    pe->path_factor = pf;
    pe->elemoid = elemoid;
    pe->reloid = pgeform->pgerelid;

    if (IS_EDGE_PATTERN(pf->kind)) {
        pe->srcvertexid = pgeform->pgesrcvertexid;
        pe->destvertexid = pgeform->pgedestvertexid;
        Assert(pf->src_pf && pf->dest_pf);

        pe->src_quals = build_edge_vertex_link_quals(eletup, pf->factorpos + 1, pf->src_pf->factorpos + 1,
                                                     pe->srcvertexid,
                                                     Anum_pg_propgraph_element_pgesrckey,
                                                     Anum_pg_propgraph_element_pgesrcref,
                                                     Anum_pg_propgraph_element_pgesrceqop);
        pe->dest_quals = build_edge_vertex_link_quals(eletup, pf->factorpos + 1, pf->dest_pf->factorpos + 1,
                                                      pe->destvertexid,
                                                      Anum_pg_propgraph_element_pgedestkey,
                                                      Anum_pg_propgraph_element_pgedestref,
                                                      Anum_pg_propgraph_element_pgedesteqop);
    }

    ReleaseSysCache(eletup);
    return pe;
}

static List *
get_labels_for_expr(Oid propgraphid, Node *labelexpr)
{
    List *label_oids;

    if (!labelexpr) {
        Relation rel;
        SysScanDesc scan;
        ScanKeyData key[1];
        HeapTuple tup;

        label_oids = NIL;
        rel = table_open(PropgraphLabelRelationId, AccessShareLock);
        ScanKeyInit(&key[0],
                    Anum_pg_propgraph_label_pglpgid,
                    BTEqualStrategyNumber, F_OIDEQ,
                    ObjectIdGetDatum(propgraphid));
        scan = systable_beginscan(rel, PropgraphLabelGraphNameIndexId, true, NULL, 1, key);
        while (HeapTupleIsValid(tup = systable_getnext(scan))) {
            label_oids = lappend_oid(label_oids, HeapTupleGetOid(tup));
        }
        systable_endscan(scan);
        table_close(rel, AccessShareLock);
    } else if (IsA(labelexpr, GraphLabelRef)) {
        GraphLabelRef *glr = castNode(GraphLabelRef, labelexpr);
        label_oids = list_make1_oid(glr->labelid);
    } else if (IsA(labelexpr, BoolExpr)) {
        BoolExpr *be = castNode(BoolExpr, labelexpr);
        ListCell *lc;
        label_oids = NIL;
        foreach (lc, be->args) {
            label_oids = list_concat_unique_oid(
                label_oids, get_labels_for_expr(propgraphid, (Node *) lfirst(lc)));
        }
    } else {
        elog(ERROR, "unsupported label expression node: %d", (int) nodeTag(labelexpr));
        label_oids = NIL;
    }

    return label_oids;
}

static List *
get_path_elements_for_path_factor(Oid propgraphid, struct path_factor *pf)
{
    List *label_oids = get_labels_for_expr(propgraphid, pf->labelexpr);
    List *elem_oids_seen = NIL;
    List *pf_elem_oids = NIL;
    List *path_elements = NIL;
    List *unresolved_labels = NIL;
    Relation rel;
    SysScanDesc scan;
    ScanKeyData key[1];
    HeapTuple tup;

    Assert(pf->kind == VERTEX_PATTERN || IS_EDGE_PATTERN(pf->kind));

    rel = table_open(PropgraphElementLabelRelationId, AccessShareLock);
    foreach_oid(labeloid, label_oids) {
        bool found = false;

        ScanKeyInit(&key[0],
                    Anum_pg_propgraph_element_label_pgellabelid,
                    BTEqualStrategyNumber, F_OIDEQ,
                    ObjectIdGetDatum(labeloid));
        scan = systable_beginscan(rel, PropgraphElementLabelLabelIndexId, true, NULL, 1, key);
        while (HeapTupleIsValid(tup = systable_getnext(scan))) {
            Form_pg_propgraph_element_label label_elem = (Form_pg_propgraph_element_label) GETSTRUCT(tup);
            Oid elem_oid = label_elem->pgelelid;

            if (!list_member_oid(elem_oids_seen, elem_oid)) {
                struct path_element *pe = create_pe_for_element(pf, elem_oid);
                if (pe) {
                    path_elements = lappend(path_elements, pe);
                    pf_elem_oids = lappend_oid(pf_elem_oids, elem_oid);
                    found = true;
                }
                elem_oids_seen = lappend_oid(elem_oids_seen, elem_oid);
            } else if (list_member_oid(pf_elem_oids, elem_oid)) {
                found = true;
            }
        }

        if (!found) {
            if (!pf->labelexpr) {
                unresolved_labels = lappend_oid(unresolved_labels, labeloid);
            } else {
                ereport(ERROR,
                        (errcode(ERRCODE_UNDEFINED_OBJECT),
                         errmsg("no property graph element of type \"%s\" has label \"%s\" associated with it in property graph \"%s\"",
                                pf->kind == VERTEX_PATTERN ? "vertex" : "edge",
                                get_propgraph_label_name(labeloid),
                                get_rel_name(propgraphid))));
            }
        }

        systable_endscan(scan);
    }
    table_close(rel, AccessShareLock);

    pf->labeloids = list_difference_oid(label_oids, unresolved_labels);
    return path_elements;
}

struct replace_property_refs_context {
    Oid propgraphid;
    const List *mappings;
};

static Node *
replace_property_refs_mutator(Node *node, void *ctx)
{
    struct replace_property_refs_context *context = (struct replace_property_refs_context *) ctx;

    if (node == NULL) {
        return NULL;
    }
    if (IsA(node, Var)) {
        Var *var = (Var *) node;
        Var *newvar = (Var *) copyObject(var);
        newvar->varlevelsup++;
        return (Node *) newvar;
    } else if (IsA(node, GraphPropertyRef)) {
        GraphPropertyRef *gpr = (GraphPropertyRef *) node;
        Node *n = NULL;
        struct path_element *found_mapping = NULL;
        struct path_factor *mapping_factor = NULL;
        List *unrelated_labels = NIL;

        foreach_ptr(struct path_element, m, context->mappings) {
            if (m->path_factor->variable && strcmp(gpr->elvarname, m->path_factor->variable) == 0) {
                found_mapping = m;
                break;
            }
        }

        Assert(found_mapping);
        mapping_factor = found_mapping->path_factor;

        foreach_oid(labeloid, mapping_factor->labeloids) {
            Oid elem_labelid = GetSysCacheOid2(PROPGRAPHELEMENTLABELELEMENTLABEL,
                                               ObjectIdGetDatum(found_mapping->elemoid),
                                               ObjectIdGetDatum(labeloid));

            if (OidIsValid(elem_labelid)) {
                HeapTuple tup = SearchSysCache2(PROPGRAPHLABELPROP,
                                                ObjectIdGetDatum(elem_labelid),
                                                ObjectIdGetDatum(gpr->propid));

                if (!HeapTupleIsValid(tup)) {
                    continue;
                }

                n = (Node *) stringToNode(TextDatumGetCString(
                    graph_syscache_getattr_notnull(PROPGRAPHLABELPROP, tup,
                                                   Anum_pg_propgraph_label_property_plpexpr)));
                ChangeVarNodes(n, 1, mapping_factor->factorpos + 1, 0);
                ReleaseSysCache(tup);
            } else {
                unrelated_labels = lappend_oid(unrelated_labels, labeloid);
            }
        }

        if (!n) {
            bool prop_associated = false;

            foreach_oid(loid, unrelated_labels) {
                if (is_property_associated_with_label(loid, gpr->propid)) {
                    prop_associated = true;
                    break;
                }
            }

            if (prop_associated) {
                n = get_element_property_expr(found_mapping->elemoid, gpr->propid,
                                              mapping_factor->factorpos + 1);
                if (!n) {
                    n = (Node *) makeNullConst(gpr->typeId, gpr->typmod, gpr->collation);
                }
            }
        }

        if (!n) {
            ereport(ERROR,
                    (errcode(ERRCODE_UNDEFINED_OBJECT),
                     errmsg("property \"%s\" for element variable \"%s\" not found",
                            get_propgraph_property_name(gpr->propid), mapping_factor->variable)));
        }

        return n;
    }

    return expression_tree_mutator(node, replace_property_refs_mutator, ctx);
}

static Node *
replace_property_refs(Oid propgraphid, Node *node, const List *mappings)
{
    struct replace_property_refs_context context;
    context.mappings = mappings;
    context.propgraphid = propgraphid;
    return replace_property_refs_mutator(node, &context);
}

static List *
build_edge_vertex_link_quals(HeapTuple edgetup, int edgerti, int refrti, Oid refid,
                             AttrNumber catalog_key_attnum, AttrNumber catalog_ref_attnum,
                             AttrNumber catalog_eqop_attnum)
{
    List *quals = NIL;
    Form_pg_propgraph_element pgeform;
    Datum datum;
    Datum *d1;
    Datum *d2;
    Datum *d3;
    int n1;
    int n2;
    int n3;
    ParseState *pstate = make_parsestate(NULL);
    HeapTuple reftup;
    Oid refrelid;

    reftup = SearchSysCache1(PROPGRAPHELOID, ObjectIdGetDatum(refid));
    if (!HeapTupleIsValid(reftup)) {
        elog(ERROR, "cache lookup failed for property graph element %u", refid);
    }
    refrelid = ((Form_pg_propgraph_element) GETSTRUCT(reftup))->pgerelid;
    ReleaseSysCache(reftup);

    pgeform = (Form_pg_propgraph_element) GETSTRUCT(edgetup);

    datum = graph_syscache_getattr_notnull(PROPGRAPHELOID, edgetup, catalog_key_attnum);
    graph_deconstruct_int2_array(DatumGetArrayTypeP(datum), &d1, &n1);

    datum = graph_syscache_getattr_notnull(PROPGRAPHELOID, edgetup, catalog_ref_attnum);
    graph_deconstruct_int2_array(DatumGetArrayTypeP(datum), &d2, &n2);

    datum = graph_syscache_getattr_notnull(PROPGRAPHELOID, edgetup, catalog_eqop_attnum);
    graph_deconstruct_oid_array(DatumGetArrayTypeP(datum), &d3, &n3);

    if (n1 != n2) {
        elog(ERROR, "array size key (%d) vs ref (%d) mismatch for element ID %u",
             catalog_key_attnum, catalog_ref_attnum, HeapTupleGetOid(edgetup));
    }
    if (n1 != n3) {
        elog(ERROR, "array size key (%d) vs operator (%d) mismatch for element ID %u",
             catalog_key_attnum, catalog_eqop_attnum, HeapTupleGetOid(edgetup));
    }

    for (int i = 0; i < n1; i++) {
        AttrNumber keyattn = DatumGetInt16(d1[i]);
        AttrNumber refattn = DatumGetInt16(d2[i]);
        Oid eqop = DatumGetObjectId(d3[i]);
        Var *keyvar;
        Var *refvar;
        Oid atttypid;
        int32 atttypmod;
        Oid attcoll;
        HeapTuple tup;
        Form_pg_operator opform;
        List *args;
        Oid actual_arg_types[2];
        Oid declared_arg_types[2];
        OpExpr *linkqual;

        get_atttypetypmodcoll(pgeform->pgerelid, keyattn, &atttypid, &atttypmod, &attcoll);
        keyvar = makeVar(edgerti, keyattn, atttypid, atttypmod, attcoll, 0);
        get_atttypetypmodcoll(refrelid, refattn, &atttypid, &atttypmod, &attcoll);
        refvar = makeVar(refrti, refattn, atttypid, atttypmod, attcoll, 0);

        tup = SearchSysCache1(OPEROID, ObjectIdGetDatum(eqop));
        if (!HeapTupleIsValid(tup)) {
            elog(ERROR, "cache lookup failed for operator %u", eqop);
        }
        opform = (Form_pg_operator) GETSTRUCT(tup);
        Assert(opform->oprkind == 'b' &&
               RegProcedureIsValid(opform->oprcode) &&
               opform->oprresult == BOOLOID &&
               !get_func_retset(opform->oprcode));

        args = list_make2(refvar, keyvar);
        actual_arg_types[0] = exprType((Node *) refvar);
        actual_arg_types[1] = exprType((Node *) keyvar);
        declared_arg_types[0] = opform->oprleft;
        declared_arg_types[1] = opform->oprright;
        make_fn_arguments(pstate, args, actual_arg_types, declared_arg_types);

        linkqual = makeNode(OpExpr);
        linkqual->opno = HeapTupleGetOid(tup);
        linkqual->opfuncid = opform->oprcode;
        linkqual->opresulttype = opform->oprresult;
        linkqual->opretset = false;
        linkqual->args = args;
        linkqual->location = -1;

        ReleaseSysCache(tup);
        quals = lappend(quals, linkqual);
    }

    assign_expr_collations(pstate, (Node *) quals);
    return quals;
}

static bool
is_property_associated_with_label(Oid labeloid, Oid propoid)
{
    Relation rel;
    SysScanDesc scan;
    ScanKeyData key[1];
    HeapTuple tup;
    bool associated = false;

    rel = table_open(PropgraphElementLabelRelationId, AccessShareLock);
    ScanKeyInit(&key[0],
                Anum_pg_propgraph_element_label_pgellabelid,
                BTEqualStrategyNumber, F_OIDEQ,
                ObjectIdGetDatum(labeloid));
    scan = systable_beginscan(rel, PropgraphElementLabelLabelIndexId, true, NULL, 1, key);

    if (HeapTupleIsValid(tup = systable_getnext(scan))) {
        associated = SearchSysCacheExists2(PROPGRAPHLABELPROP,
                                           ObjectIdGetDatum(HeapTupleGetOid(tup)),
                                           ObjectIdGetDatum(propoid));
    }
    systable_endscan(scan);
    table_close(rel, AccessShareLock);

    return associated;
}

static Node *
get_element_property_expr(Oid elemoid, Oid propoid, int rtindex)
{
    Relation rel;
    SysScanDesc scan;
    ScanKeyData key[1];
    HeapTuple labeltup;
    Node *n = NULL;

    rel = table_open(PropgraphElementLabelRelationId, AccessShareLock);
    ScanKeyInit(&key[0],
                Anum_pg_propgraph_element_label_pgelelid,
                BTEqualStrategyNumber, F_OIDEQ,
                ObjectIdGetDatum(elemoid));
    scan = systable_beginscan(rel, PropgraphElementLabelElementLabelIndexId, true, NULL, 1, key);

    while (HeapTupleIsValid(labeltup = systable_getnext(scan))) {
        HeapTuple proptup = SearchSysCache2(PROPGRAPHLABELPROP,
                                            ObjectIdGetDatum(HeapTupleGetOid(labeltup)),
                                            ObjectIdGetDatum(propoid));

        if (!HeapTupleIsValid(proptup)) {
            continue;
        }
        n = (Node *) stringToNode(TextDatumGetCString(
            graph_syscache_getattr_notnull(PROPGRAPHLABELPROP, proptup,
                                           Anum_pg_propgraph_label_property_plpexpr)));
        ChangeVarNodes(n, 1, rtindex, 0);

        ReleaseSysCache(proptup);
        break;
    }
    systable_endscan(scan);
    table_close(rel, AccessShareLock);

    return n;
}
