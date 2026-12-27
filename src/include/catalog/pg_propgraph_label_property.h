/*-------------------------------------------------------------------------
 *
 * pg_propgraph_label_property.h
 *    definition of the "property graph label properties" system catalog
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_propgraph_label_property.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_PROPGRAPH_LABEL_PROPERTY_H
#define PG_PROPGRAPH_LABEL_PROPERTY_H

#include "catalog/genbki.h"

#define PropgraphLabelPropertyRelationId 9208
#define PropgraphLabelPropertyRelation_Rowtype_Id 9209

CATALOG(pg_propgraph_label_property,9208) BKI_ROWTYPE_OID(9209) BKI_SCHEMA_MACRO
{
    /* OID of the property */
    Oid plppropid;

    /* OID of the element label */
    Oid plpellabelid;

#ifdef CATALOG_VARLEN /* variable-length fields start here */
    /* property expression */
    pg_node_tree plpexpr;
#endif
} FormData_pg_propgraph_label_property;

typedef FormData_pg_propgraph_label_property *Form_pg_propgraph_label_property;

#define Natts_pg_propgraph_label_property 3
#define Anum_pg_propgraph_label_property_plppropid 1
#define Anum_pg_propgraph_label_property_plpellabelid 2
#define Anum_pg_propgraph_label_property_plpexpr 3

#endif /* PG_PROPGRAPH_LABEL_PROPERTY_H */
