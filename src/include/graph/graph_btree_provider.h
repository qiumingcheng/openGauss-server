/* Ordinary non-covering / covering endpoint B-tree & UBTree (RCR/PCR) provider. */
#ifndef GRAPH_BTREE_PROVIDER_H
#define GRAPH_BTREE_PROVIDER_H

#include "graph/graph_provider.h"

#define GGC_BTREE_MAX_ENDPOINTS 1024U
#define GGC_BTREE_MIN_WORK_BYTES (128 * 1024U)

extern const GgcAdjProviderV2 *GetGgcBtreeAdjProvider(void);
extern const GgcIndexLeaseOps *GetGgcBtreeIndexLeaseOps(void);
extern const GgcProviderSetupOps *GetGgcBtreeProviderSetupOps(void);
extern uint64 GgcBtreeGetArrayScans(const GgcAdjScanV2 *scan);
extern bool GgcBtreeSetRangeProbe(GgcAdjScanV2 *scan, bool enabled);

#endif /* GRAPH_BTREE_PROVIDER_H */
