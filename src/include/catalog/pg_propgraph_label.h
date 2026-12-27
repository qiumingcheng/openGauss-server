/*-------------------------------------------------------------------------
 *
 * pg_propgraph_label.h
 *    definition of the "property graph labels" system catalog (pg_propgraph_label)
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_propgraph_label.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_PROPGRAPH_LABEL_H
#define PG_PROPGRAPH_LABEL_H

#include "catalog/genbki.h"

#define PropgraphLabelRelationId 9202
#define PropgraphLabelRelation_Rowtype_Id 9203

CATALOG(pg_propgraph_label,9202) BKI_ROWTYPE_OID(9203) BKI_SCHEMA_MACRO
{
    /* OID of the property graph relation */
    Oid pglpgid;

    /* label name */
    NameData pgllabel;
} FormData_pg_propgraph_label;

typedef FormData_pg_propgraph_label *Form_pg_propgraph_label;

#define Natts_pg_propgraph_label 2
#define Anum_pg_propgraph_label_pglpgid 1
#define Anum_pg_propgraph_label_pgllabel 2

#endif /* PG_PROPGRAPH_LABEL_H */
