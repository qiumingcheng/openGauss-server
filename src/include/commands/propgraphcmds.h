/*-------------------------------------------------------------------------
 *
 * propgraphcmds.h
 *    Prototypes for property graph DDL commands and catalog removal helpers.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PROPGRAPHCMDS_H
#define PROPGRAPHCMDS_H

#include "catalog/objectaddress.h"
#include "nodes/parsenodes.h"
#include "parser/parse_node.h"

extern ObjectAddress CreatePropGraph(ParseState *pstate, const CreatePropGraphStmt *stmt);
extern ObjectAddress AlterPropGraph(ParseState *pstate, const AlterPropGraphStmt *stmt);
extern void RemovePropGraphElementById(Oid peoid);
extern void RemovePropGraphElementLabelById(Oid ellabeloid);
extern void RemovePropGraphLabelById(Oid labeloid);
extern void RemovePropGraphLabelPropertyById(Oid plpoid);
extern void RemovePropGraphPropertyById(Oid propoid);
extern void RemoveGraphStatisticById(Oid statoid);

#endif /* PROPGRAPHCMDS_H */
