/*-------------------------------------------------------------------------
 *
 * parse_graphtable.h
 *    Parsing support for SQL/PGQ GRAPH_TABLE clauses.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PARSE_GRAPHTABLE_H
#define PARSE_GRAPHTABLE_H

#include "nodes/parsenodes.h"
#include "parser/parse_node.h"

extern Node *transformGraphTablePropertyRef(ParseState *pstate, ColumnRef *cref);
extern Node *transformGraphPattern(ParseState *pstate, GraphPattern *graph_pattern);

#endif /* PARSE_GRAPHTABLE_H */
