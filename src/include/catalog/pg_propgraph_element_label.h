/*-------------------------------------------------------------------------
 *
 * pg_propgraph_element_label.h
 *    definition of the "property graph element labels" system catalog
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_propgraph_element_label.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_PROPGRAPH_ELEMENT_LABEL_H
#define PG_PROPGRAPH_ELEMENT_LABEL_H

#include "catalog/genbki.h"

#define PropgraphElementLabelRelationId 9204
#define PropgraphElementLabelRelation_Rowtype_Id 9205

CATALOG(pg_propgraph_element_label,9204) BKI_ROWTYPE_OID(9205) BKI_SCHEMA_MACRO
{
    /* OID of the label */
    Oid pgellabelid;

    /* OID of the property graph element */
    Oid pgelelid;
} FormData_pg_propgraph_element_label;

typedef FormData_pg_propgraph_element_label *Form_pg_propgraph_element_label;

#define Natts_pg_propgraph_element_label 2
#define Anum_pg_propgraph_element_label_pgellabelid 1
#define Anum_pg_propgraph_element_label_pgelelid 2

#endif /* PG_PROPGRAPH_ELEMENT_LABEL_H */
