/* Private DML helpers shared by native foreign tables and partition parents. */
#ifndef OG_LAKE_MODIFY_H
#define OG_LAKE_MODIFY_H

#include "lake_locator.h"
#include "nodes/execnodes.h"

struct LakeEPQTarget {
    TupleTableSlot* row;
    TupleDesc scan;
    const LakeRowLocator* locator;
    AttrNumber locator_attnum;
};

extern void LakeAddModifyTargets(Query* query, RangeTblEntry* rte);
extern AttrNumber LakeFindModifyJunk(List* targetlist, const char* name, Oid expectedType);
extern bool LakeRecheckUpdatedRow(EState* estate, ResultRelInfo* info, TupleTableSlot** valueSlot,
    TupleTableSlot** planSlot, EPQState* epq, ModifyTableState* node, const LakeEPQTarget& target);

#endif
