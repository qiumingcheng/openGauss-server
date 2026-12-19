/* Native writes through a registered GV view. SELECT never needs a write context. */
#ifndef OG_LAKE_VIEW_H
#define OG_LAKE_VIEW_H

#include "postgres.h"
#include "nodes/parsenodes.h"

struct RelationData;

#define LAKE_VIEW_ID "gv_view_row_id"
#define LAKE_VIEW_OLD "gv_view_old"
extern bool LakeViewTarget(RelationData* view);
extern void LakeViewExpand(Query* action, RelationData* view, RangeTblEntry* input);
extern bool LakeViewScan(const RangeTblEntry* rte);
extern void LakeViewJunk(Query* query, RelationData* view, Index input);
#endif
