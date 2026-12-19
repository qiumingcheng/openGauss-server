/* Read-only display information for a native lake ForeignScan. */
#ifndef ACCESS_OG_LAKE_EXPLAIN_H
#define ACCESS_OG_LAKE_EXPLAIN_H

#include "nodes/pg_list.h"

struct ForeignScanState;

struct LakeExplainScanInfo {
    const char* method;
    const char* indexName;
    List* indexCond;
    List* orderBy;
    List* filter;
};

/* Other FDWs and native partition parents do not use this plan layout. */
extern bool LakeGetExplainScanInfo(ForeignScanState* node, LakeExplainScanInfo* info);
/* Pack discards the mapping from selected rows to the original batch. */
extern void LakeExplainVectorSelection(ForeignScanState* node, const bool* selected);

#endif
