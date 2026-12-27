/*-------------------------------------------------------------------------
 *
 * rewriteGraphTable.h
 *    Support for rewriting SQL/PGQ GRAPH_TABLE clauses.
 *
 *-------------------------------------------------------------------------
 */
#ifndef REWRITEGRAPHTABLE_H
#define REWRITEGRAPHTABLE_H

#include "nodes/parsenodes.h"

extern Query *rewriteGraphTable(Query *parsetree, int rt_index);

#endif /* REWRITEGRAPHTABLE_H */
