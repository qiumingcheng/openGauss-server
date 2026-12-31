/* Private graph_adj readers. Call only on a scan from GetGgcGraphAdjProvider().
 * No provider ABI extension: external providers continue to return TIDs. */
#ifndef GRAPH_ADJ_PROVIDER_H
#define GRAPH_ADJ_PROVIDER_H

#include "access/graphadj.h"
#include "access/itup.h"
#include "graph/graph_provider.h"

extern Relation GgcGraphAdjIndex(GgcAdjScanV2 *scan);
/* Borrowed index tuple is valid only until the next advance or rescan. */
extern IndexTuple GgcGraphAdjRead(GgcAdjScanV2 *scan, GgcAdjItemV2 *item);
extern uint32 GgcGraphAdjReadEndpoints(GgcAdjScanV2 *scan, int64 *keys, uint64 *slots,
                                      uint32 capacity);
#endif
