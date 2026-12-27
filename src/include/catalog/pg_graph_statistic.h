/*-------------------------------------------------------------------------
 *
 * pg_graph_statistic.h
 *    Independent graph statistics definitions; data lives in
 *    pg_graph_statistic_data (ported from PG19 pg_graph_statistic.h).
 *
 * src/include/catalog/pg_graph_statistic.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_GRAPH_STATISTIC_H
#define PG_GRAPH_STATISTIC_H

#include "catalog/genbki.h"

#define GraphStatisticRelationId 9234
#define GraphStatisticRelation_Rowtype_Id 9235

#define int8 int64
CATALOG(pg_graph_statistic,9234) BKI_ROWTYPE_OID(9235) BKI_SCHEMA_MACRO
{
    Oid gstowner;
    int2 gstkind;
    Oid gstprovider;
    Oid gstgraphid;
    Oid gstedgeid;
    Oid gstindexid;
    Oid gstrole;
    int8 gstgeneration;

#ifdef CATALOG_VARLEN /* variable-length fields start here */
    bytea gstscope;
    bytea gstdependencies;
    jsonb gstoptions;
#endif
} FormData_pg_graph_statistic;
#undef int8

typedef FormData_pg_graph_statistic *Form_pg_graph_statistic;

#define Natts_pg_graph_statistic 11
#define Anum_pg_graph_statistic_gstowner 1
#define Anum_pg_graph_statistic_gstkind 2
#define Anum_pg_graph_statistic_gstprovider 3
#define Anum_pg_graph_statistic_gstgraphid 4
#define Anum_pg_graph_statistic_gstedgeid 5
#define Anum_pg_graph_statistic_gstindexid 6
#define Anum_pg_graph_statistic_gstrole 7
#define Anum_pg_graph_statistic_gstgeneration 8
#define Anum_pg_graph_statistic_gstscope 9
#define Anum_pg_graph_statistic_gstdependencies 10
#define Anum_pg_graph_statistic_gstoptions 11

#endif /* PG_GRAPH_STATISTIC_H */
