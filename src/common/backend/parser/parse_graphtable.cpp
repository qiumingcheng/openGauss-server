/*-------------------------------------------------------------------------
 *
 * parse_graphtable.cpp
 *    Parsing of GRAPH_TABLE (ported directly from PG19 parse_graphtable.c).
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/genam.h"
#include "access/htup.h"
#include "catalog/pg_propgraph_label.h"
#include "catalog/pg_propgraph_property.h"
#include "graph/graph_compat.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "parser/parse_clause.h"
#include "parser/parse_collate.h"
#include "parser/parse_graphtable.h"
#include "parser/parse_node.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/relcache.h"
#include "utils/syscache.h"

static const char *
get_gep_kind_name(GraphElementPatternKind gepkind)
{
    switch (gepkind) {
        case VERTEX_PATTERN:
            return "vertex";
        case EDGE_PATTERN_LEFT:
            return "edge pointing left";
        case EDGE_PATTERN_RIGHT:
            return "edge pointing right";
        case EDGE_PATTERN_ANY:
            return "edge pointing any direction";
        case PAREN_EXPR:
            return "nested path pattern";
    }
    return "unknown";
}

/*
 * Transform a property reference (<variable>.<property>) inside GRAPH_TABLE.
 */
Node *
transformGraphTablePropertyRef(ParseState *pstate, ColumnRef *cref)
{
    GraphTableParseState *gpstate = pstate->p_graph_table_pstate;

    if (!gpstate) {
        return NULL;
    }

    if (list_length(cref->fields) == 2) {
        Node *field1 = (Node *) linitial(cref->fields);
        Node *field2 = (Node *) lsecond(cref->fields);
        char *elvarname;
        char *propname;

        if (IsA(field1, A_Star) || IsA(field2, A_Star)) {
            if (pstate->p_expr_kind == EXPR_KIND_SELECT_TARGET) {
                ereport(ERROR,
                        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                         errmsg("\"*\" is not supported here"),
                         parser_errposition(pstate, cref->location)));
            } else {
                ereport(ERROR,
                        (errcode(ERRCODE_SYNTAX_ERROR),
                         errmsg("\"*\" not allowed here"),
                         parser_errposition(pstate, cref->location)));
            }
        }

        elvarname = strVal(field1);
        propname = strVal(field2);

        if (list_member(gpstate->variables, field1)) {
            GraphPropertyRef *gpr;
            HeapTuple pgptup;
            Form_pg_propgraph_property pgpform;

            if (gpstate->cur_gep) {
                if (!gpstate->cur_gep->variable ||
                    strcmp(elvarname, gpstate->cur_gep->variable) != 0) {
                    ereport(ERROR,
                            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                             errmsg("non-local element variable reference is not supported"),
                             parser_errposition(pstate, cref->location)));
                }
            }

            gpr = makeNode(GraphPropertyRef);
            pgptup = SearchSysCache2(PROPGRAPHPROPNAME,
                                     ObjectIdGetDatum(gpstate->graphid),
                                     CStringGetDatum(propname));
            if (!HeapTupleIsValid(pgptup)) {
                ereport(ERROR,
                        (errcode(ERRCODE_SYNTAX_ERROR),
                         errmsg("property \"%s\" does not exist", propname)));
            }
            pgpform = (Form_pg_propgraph_property) GETSTRUCT(pgptup);

            gpr->location = cref->location;
            gpr->elvarname = pstrdup(elvarname);
            gpr->propid = HeapTupleGetOid(pgptup);
            gpr->typeId = pgpform->pgptypid;
            gpr->typmod = pgpform->pgptypmod;
            gpr->collation = pgpform->pgpcollation;

            ReleaseSysCache(pgptup);

            return (Node *) gpr;
        }
    }

    return NULL;
}

static Node *
transformLabelExpr(GraphTableParseState *gpstate, Node *labelexpr)
{
    Node *result;

    if (labelexpr == NULL) {
        return NULL;
    }

    check_stack_depth();

    switch (nodeTag(labelexpr)) {
        case T_ColumnRef: {
            ColumnRef *cref = (ColumnRef *) labelexpr;
            const char *labelname;
            Oid labelid;
            GraphLabelRef *lref;

            Assert(list_length(cref->fields) == 1);
            labelname = strVal(linitial(cref->fields));

            labelid = GetSysCacheOid2(PROPGRAPHLABELNAME,
                                      ObjectIdGetDatum(gpstate->graphid),
                                      CStringGetDatum(labelname));
            if (!OidIsValid(labelid)) {
                ereport(ERROR,
                        (errcode(ERRCODE_UNDEFINED_OBJECT),
                         errmsg("label \"%s\" does not exist in property graph \"%s\"",
                                labelname, get_rel_name(gpstate->graphid))));
            }

            lref = makeNode(GraphLabelRef);
            lref->labelid = labelid;
            lref->location = cref->location;

            result = (Node *) lref;
            break;
        }

        case T_BoolExpr: {
            BoolExpr *be = (BoolExpr *) labelexpr;
            ListCell *lc;
            List *args = NIL;

            foreach (lc, be->args) {
                Node *arg = (Node *) lfirst(lc);
                arg = transformLabelExpr(gpstate, arg);
                args = lappend(args, arg);
            }

            result = (Node *) makeBoolExpr(be->boolop, args, be->location);
            break;
        }

        default:
            elog(ERROR, "unsupported label expression node: %d", (int) nodeTag(labelexpr));
            result = NULL;
            break;
    }

    return result;
}

static Node *
transformGraphElementPattern(ParseState *pstate, GraphElementPattern *gep)
{
    GraphTableParseState *gpstate = pstate->p_graph_table_pstate;

    if (gep->quantifier) {
        int lower = linitial_int(gep->quantifier);
        int upper = lsecond_int(gep->quantifier);

        if (!IS_EDGE_PATTERN(gep->kind) || !gep->labelexpr) {
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("element pattern quantifier is not supported")));
        }
        if (gep->variable || gep->whereClause) {
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("a quantified edge must be anonymous and have no local predicate"),
                     parser_errposition(pstate, gep->location)));
        }
        if (lower == 0) {
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("zero-length edge matches are not supported in GRAPH_TABLE"),
                     errhint("Use graph_paths for paths starting at zero hops."),
                     parser_errposition(pstate, gep->location)));
        }
        if (upper < lower) {
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("graph quantifier upper bound is less than its lower bound"),
                     parser_errposition(pstate, gep->location)));
        }
    }

    Assert(!gpstate->cur_gep);
    gpstate->cur_gep = gep;

    gep->labelexpr = transformLabelExpr(gpstate, gep->labelexpr);
    gep->whereClause = transformWhereClause(pstate, gep->whereClause,
                                            EXPR_KIND_WHERE, "WHERE");
    assign_expr_collations(pstate, gep->whereClause);

    gpstate->cur_gep = NULL;

    return (Node *) gep;
}

static Node *
transformPathTerm(ParseState *pstate, List *path_term)
{
    List *result = NIL;
    GraphElementPattern *prev_gep = NULL;

    foreach_node(GraphElementPattern, gep, path_term) {
        if (gep->kind != VERTEX_PATTERN && !IS_EDGE_PATTERN(gep->kind)) {
            ereport(ERROR,
                    (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                     errmsg("unsupported element pattern kind: \"%s\"", get_gep_kind_name(gep->kind)),
                     parser_errposition(pstate, gep->location)));
        }

        if (IS_EDGE_PATTERN(gep->kind)) {
            if (!prev_gep) {
                ereport(ERROR,
                        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                         errmsg("path pattern cannot start with an edge pattern"),
                         parser_errposition(pstate, gep->location)));
            } else if (prev_gep->kind != VERTEX_PATTERN) {
                ereport(ERROR,
                        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                         errmsg("edge pattern must be preceded by a vertex pattern"),
                         parser_errposition(pstate, gep->location)));
            }
        } else {
            if (prev_gep && !IS_EDGE_PATTERN(prev_gep->kind)) {
                ereport(ERROR,
                        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                         errmsg("adjacent vertex patterns are not supported"),
                         parser_errposition(pstate, gep->location)));
            }
        }

        result = lappend(result, transformGraphElementPattern(pstate, gep));
        prev_gep = gep;
    }

    Assert(prev_gep);

    if (IS_EDGE_PATTERN(prev_gep->kind)) {
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("path pattern cannot end with an edge pattern"),
                 parser_errposition(pstate, prev_gep->location)));
    }

    return (Node *) result;
}

static Node *
transformPathPatternList(ParseState *pstate, List *path_pattern)
{
    List *result = NIL;
    GraphTableParseState *gpstate = pstate->p_graph_table_pstate;

    Assert(gpstate);
    Assert(list_length(path_pattern) > 0);

    foreach_node(List, path_term, path_pattern) {
        foreach_node(GraphElementPattern, gep, path_term) {
            if (gep->variable) {
                gpstate->variables = list_append_unique(gpstate->variables,
                                                        makeString(pstrdup(gep->variable)));
            }
        }
    }

    foreach_node(List, path_term, path_pattern) {
        result = lappend(result, transformPathTerm(pstate, path_term));
    }

    return (Node *) result;
}

Node *
transformGraphPattern(ParseState *pstate, GraphPattern *graph_pattern)
{
    List *path_pattern_list = castNode(List,
                                       transformPathPatternList(pstate, graph_pattern->path_pattern_list));

    graph_pattern->path_pattern_list = path_pattern_list;
    graph_pattern->whereClause = transformWhereClause(pstate, graph_pattern->whereClause,
                                                      EXPR_KIND_WHERE, "WHERE");
    assign_expr_collations(pstate, graph_pattern->whereClause);

    return (Node *) graph_pattern;
}
