/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef OG_DSTORE_PX_EXEC_H
#define OG_DSTORE_PX_EXEC_H
#ifdef OG_DSTORE_MULTIWRITE_V3
#include "executor/dstore_px_plan.h"
#include "nodes/execnodes.h"

/* Only ExecInitAgg allocates this extension. No change to AggState ABI. */
struct DstorePxAggState {
    AggState agg;
    bool evaluated;
    DstorePxPartial* rows;
    uint32 count;
    uint32 next;
    uint64 localRows;
    uint64 remoteRows;
    uint64 execution;
    uint64 generation;
    uint32 planBytes;
    uint32 windowBytes;
    uint32 frameBytes;
    bool hit;
    bool localOnly;
    bool drained;
    uint64 batches;
    uint64 dataBytes;
    bool shuffled;
    uint64 xchgSentBatches;
    uint64 xchgSentBytes;
    uint64 xchgRecvBatches;
    uint64 xchgRecvBytes;
    uint64 xchgMaxTargetRows;
    uint32 xchgTargets;
    uint32 xchgEosDone;
    uint32 xchgEosTotal;

    /* Only the materialized result outlives the local team and the read
     * grant. Neither a resumed fetch nor a rewind may acquire another G. */
    const DstorePxPartial* NextPartial()
    {
        return rows && next < count ? &rows[next++] : nullptr;
    }

    bool Rewind()
    {
        if (!rows || agg.ss.ps.chgParam)
            return false;
        next = 0;
        return true;
    }
};

bool DstorePxNext(DstorePxAggState* state, TupleTableSlot** slot);
#endif
#endif
