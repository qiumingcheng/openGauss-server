/*-------------------------------------------------------------------------
 *
 * pg_graph_statistic_data.h
 *    Typed, versioned graph statistic payloads; one active generation is
 *    published atomically (ported from PG19 pg_graph_statistic_data.h).
 *
 * src/include/catalog/pg_graph_statistic_data.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_GRAPH_STATISTIC_DATA_H
#define PG_GRAPH_STATISTIC_DATA_H

#include "catalog/genbki.h"

#define GraphStatisticDataRelationId 9236
#define GraphStatisticDataRelation_Rowtype_Id 9237

#define int8 int64
CATALOG(pg_graph_statistic_data,9236) BKI_WITHOUT_OIDS BKI_ROWTYPE_OID(9237) BKI_SCHEMA_MACRO
{
    Oid gstdstatid;
    int8 gstdgeneration;
    int2 gstdmetric;
    int2 gstdformat;

#ifdef CATALOG_VARLEN /* variable-length fields start here */
    jsonb gstdkey;
    jsonb gstdmetadata;
    bytea gstdpayload;
#endif
} FormData_pg_graph_statistic_data;
#undef int8

typedef FormData_pg_graph_statistic_data *Form_pg_graph_statistic_data;

#define Natts_pg_graph_statistic_data 7
#define Anum_pg_graph_statistic_data_gstdstatid 1
#define Anum_pg_graph_statistic_data_gstdgeneration 2
#define Anum_pg_graph_statistic_data_gstdmetric 3
#define Anum_pg_graph_statistic_data_gstdformat 4
#define Anum_pg_graph_statistic_data_gstdkey 5
#define Anum_pg_graph_statistic_data_gstdmetadata 6
#define Anum_pg_graph_statistic_data_gstdpayload 7

#endif /* PG_GRAPH_STATISTIC_DATA_H */
