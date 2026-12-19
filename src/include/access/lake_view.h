/* Native writes through a registered GV view. SELECT never needs a write context. */
#ifndef OG_LAKE_VIEW_H
#define OG_LAKE_VIEW_H

#include "postgres.h"
#include "nodes/parsenodes.h"

struct RelationData;

extern bool LakeViewTarget(RelationData* view);
#endif
