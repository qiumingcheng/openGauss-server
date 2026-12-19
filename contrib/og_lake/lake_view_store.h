/* Statement-local storage adapter for native writes through a GV view. */
#ifndef OG_LAKE_VIEW_STORE_H
#define OG_LAKE_VIEW_STORE_H

#include "postgres.h"
#include "executor/tuptable.h"
#include "utils/relcache.h"

struct LakeViewStore;

extern const char* LakeViewTriggerId(Relation view);
extern LakeViewStore* LakeViewStoreOpen(Relation view, MemoryContext parent, bool insertsOnly = false);
extern void LakeViewStoreClose(LakeViewStore* store);

#endif
