/* Native GV storage adapter. The public relation remains the native FDW. */
#ifndef OG_LAKE_GV_H
#define OG_LAKE_GV_H

#include "postgres.h"
#include "utils/snapshot.h"
#include "lake_locator.h"
#include "executor/tuptable.h"

struct LakeGvState;
struct LakeInlineRowIdentity;
struct LakeInlineBinding;
struct LakeTxnTable;
struct LakeDeltaSize;
struct LakeSourceStats;

extern double LakeGvEstimate(LakeInlineBinding* binding, Snapshot snapshot, LakeDeltaSize* delta);
extern void LakeGvStats(LakeGvState* gv, LakeSourceStats* stats);

extern bool LakeGvHost(Oid relationOid);
/* A current read never substitutes a transaction-bound historical view. */
extern LakeTxnTable* LakeTxnReadCurrentTable(Oid relationOid, Snapshot snapshot);
extern int64 LakeStageGvInsert(LakeTxnTable* target, const char* query, int64 rowIdLimit);
extern LakeGvState* LakeGvOpen(LakeTxnTable* table, bool writing, CommandId cid);
extern void LakeGvClose(LakeGvState* gv);
extern void LakeGvRescan(LakeGvState* gv);
extern bool LakeGvRead(LakeGvState* gv, Datum* values, bool* nulls, LakeInlineRowIdentity* identity);
extern void LakeGvInsert(LakeGvState* gv, TupleTableSlot* slot);
extern bool LakeGvLatest(LakeGvState* gv, const LakeRowLocator* scanned,
    TupleTableSlot* slot, LakeRowLocator* latest, bool* changed);
extern void LakeGvModify(LakeGvState* gv, const LakeRowLocator* locator, TupleTableSlot* slot);
extern void LakeGvRejectUnsupported(Oid relationOid, const char* operation);

#endif
