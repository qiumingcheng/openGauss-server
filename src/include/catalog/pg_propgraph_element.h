/*-------------------------------------------------------------------------
 *
 * pg_propgraph_element.h
 *    definition of the "property graph elements" system catalog (pg_propgraph_element)
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/catalog/pg_propgraph_element.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_PROPGRAPH_ELEMENT_H
#define PG_PROPGRAPH_ELEMENT_H

#include "catalog/genbki.h"

#define PropgraphElementRelationId 9200
#define PropgraphElementRelation_Rowtype_Id 9201

CATALOG(pg_propgraph_element,9200) BKI_ROWTYPE_OID(9201) BKI_SCHEMA_MACRO
{
    /* OID of the property graph relation */
    Oid pgepgid;

    /* OID of the element table */
    Oid pgerelid;

    /* element alias */
    NameData pgealias;

    /* vertex or edge? -- see PGEKIND_* below */
    char pgekind;

    /* for edges: source vertex element OID */
    Oid pgesrcvertexid;

    /* for edges: destination vertex element OID */
    Oid pgedestvertexid;

#ifdef CATALOG_VARLEN /* variable-length fields start here */
    /* element key (column numbers in pgerelid relation) */
    int2 pgekey[1];

    /* for edges: source vertex key (column numbers in pgerelid relation) */
    int2 pgesrckey[1];

    /* for edges: source vertex table referenced columns */
    int2 pgesrcref[1];

    /* for edges: Oids of equality operators for source keys */
    Oid pgesrceqop[1];

    /* for edges: destination vertex key (column numbers in pgerelid relation) */
    int2 pgedestkey[1];

    /* for edges: destination vertex table referenced columns */
    int2 pgedestref[1];

    /* for edges: Oids of equality operators for destination keys */
    Oid pgedesteqop[1];
#endif
} FormData_pg_propgraph_element;

typedef FormData_pg_propgraph_element *Form_pg_propgraph_element;

#define Natts_pg_propgraph_element 13
#define Anum_pg_propgraph_element_pgepgid 1
#define Anum_pg_propgraph_element_pgerelid 2
#define Anum_pg_propgraph_element_pgealias 3
#define Anum_pg_propgraph_element_pgekind 4
#define Anum_pg_propgraph_element_pgesrcvertexid 5
#define Anum_pg_propgraph_element_pgedestvertexid 6
#define Anum_pg_propgraph_element_pgekey 7
#define Anum_pg_propgraph_element_pgesrckey 8
#define Anum_pg_propgraph_element_pgesrcref 9
#define Anum_pg_propgraph_element_pgesrceqop 10
#define Anum_pg_propgraph_element_pgedestkey 11
#define Anum_pg_propgraph_element_pgedestref 12
#define Anum_pg_propgraph_element_pgedesteqop 13

#define PGEKIND_VERTEX 'v'
#define PGEKIND_EDGE 'e'

#endif /* PG_PROPGRAPH_ELEMENT_H */
