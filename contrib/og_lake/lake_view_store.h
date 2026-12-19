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
extern void LakeViewStoreInsert(LakeViewStore* store, TupleTableSlot* newrow);
/* Both slots use the public view's descriptor. False means the row vanished.
 * changed is based on MVCC visibility, including same-value replacements. */
extern bool LakeViewStoreLockLatest(LakeViewStore* store, int64 rowId,
    TupleTableSlot* scanned, TupleTableSlot* latest, bool* changed);
/* A null newrow means DELETE. Requires a successful lock of this same row. */
extern void LakeViewStoreModify(LakeViewStore* store, int64 rowId, TupleTableSlot* newrow);

#endif
