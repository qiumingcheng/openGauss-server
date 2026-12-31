/*-------------------------------------------------------------------------
 * graph_meet.h
 *    Join two fixed WALK streams at their common terminal vertex.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_MEET_H
#define GRAPH_MEET_H

#include "graph/graph_fixed.h"

typedef struct GgcMeetState GgcMeetState;

static inline Size
GgcMeetRowBytes(uint32 right_hops)
{
    return (2 * right_hops + 1) * sizeof(int64) + 2 * sizeof(uint32);
}

extern GgcMeetState *GgcMeetBegin(GgcFixedState *left, GgcFixedState *right,
                                  uint32 left_hops, uint32 right_hops,
                                  Size hash_budget, bool key_only);
extern bool GgcMeetNext(GgcMeetState *state, GgcFixedResult *result);
extern bool GgcMeetKeyOnly(const GgcMeetState *state);
extern bool GgcMeetNextKey(GgcMeetState *state, int64 *key);
extern uint64 GgcMeetVertexChecks(const GgcMeetState *state);

extern void GgcFixedCheckMeetScope(const GgcFixedState *state);
extern bool GgcFixedCanDeferMeet(GgcFixedState *left, GgcFixedState *right);
extern void GgcFixedEnableMeetFast(GgcFixedState *state, bool edge_index_only,
                                   bool seek_hint, bool batch_route,
                                   bool int8_cmp);
extern bool GgcFixedNextMeetCandidate(GgcFixedState *state, int64 *key);
extern uint32 GgcFixedNextMeetCandidates(GgcFixedState *state, int64 *keys,
                                         uint32 max_keys);
extern bool GgcFixedMeetVisible(GgcFixedState *state, int64 key);
#define GGC_MEET_MATCH_BATCH 512U
extern bool GgcFixedCanBatchMeetChecks(const GgcFixedState *state);
extern void GgcFixedMeetVisibleBatch(GgcFixedState *state, const int64 *keys,
                                    uint32 count, bool *visible);

extern void GgcMeetRescan(GgcMeetState *state);
extern void GgcMeetEnd(GgcMeetState *state);
extern uint64 GgcMeetBatches(const GgcMeetState *state);
extern uint64 GgcMeetRows(const GgcMeetState *state);

#endif /* GRAPH_MEET_H */
