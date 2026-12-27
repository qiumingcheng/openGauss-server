/*-------------------------------------------------------------------------
 *
 * pg_propgraph_property.h
 *    definition of the "property graph properties" system catalog
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_propgraph_property.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_PROPGRAPH_PROPERTY_H
#define PG_PROPGRAPH_PROPERTY_H

#include "catalog/genbki.h"

#define PropgraphPropertyRelationId 9206
#define PropgraphPropertyRelation_Rowtype_Id 9207

CATALOG(pg_propgraph_property,9206) BKI_ROWTYPE_OID(9207) BKI_SCHEMA_MACRO
{
    /* OID of the property graph relation */
    Oid pgppgid;

    /* property name */
    NameData pgpname;

    /* data type of the property */
    Oid pgptypid;

    /* typemod of the property */
    int4 pgptypmod;

    /* collation of the property */
    Oid pgpcollation;
} FormData_pg_propgraph_property;

typedef FormData_pg_propgraph_property *Form_pg_propgraph_property;

#define Natts_pg_propgraph_property 5
#define Anum_pg_propgraph_property_pgppgid 1
#define Anum_pg_propgraph_property_pgpname 2
#define Anum_pg_propgraph_property_pgptypid 3
#define Anum_pg_propgraph_property_pgptypmod 4
#define Anum_pg_propgraph_property_pgpcollation 5

#endif /* PG_PROPGRAPH_PROPERTY_H */
