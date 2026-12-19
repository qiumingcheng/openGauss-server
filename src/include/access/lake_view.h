/* Native writes through a registered GV view. SELECT never needs a write context. */
#ifndef OG_LAKE_VIEW_H
#define OG_LAKE_VIEW_H

#include "postgres.h"
#include "nodes/parsenodes.h"

struct ResultRelInfo;
struct ModifyTableState;
struct RelationData;
struct TupleTableSlot;
struct EPQState;
struct EState;

#define LAKE_VIEW_ID "gv_view_row_id"
#define LAKE_VIEW_OLD "gv_view_old"
extern bool LakeViewTarget(RelationData* view);
extern void LakeViewExpand(Query* action, RelationData* view, RangeTblEntry* input);
extern bool LakeViewScan(const RangeTblEntry* rte);
extern void LakeViewJunk(Query* query, RelationData* view, Index input);
extern void LakeViewBegin(ModifyTableState* node, ResultRelInfo* info, int eflags);
extern void LakeViewEnd(ResultRelInfo* info);
extern bool LakeViewWriting(const ResultRelInfo* info);
extern bool LakeViewRecheck(EState* estate, ResultRelInfo* info, TupleTableSlot** value,
    TupleTableSlot** planSlot, EPQState* epq, ModifyTableState* node);
extern bool LakeViewMergeRetry(ResultRelInfo* info, TupleTableSlot** checked);
extern void LakeViewMergeDiscard(ResultRelInfo* info);
extern TupleTableSlot* LakeViewWrite(ResultRelInfo* info, TupleTableSlot* value, CmdType command);
extern uint64 LakeViewRechecks(ResultRelInfo* info);
#endif
