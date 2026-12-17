/* Native lake write planning. Never retain the borrowed scan binding in a plan. */
#ifndef ACCESS_OG_LAKE_MODIFY_COST_H
#define ACCESS_OG_LAKE_MODIFY_COST_H

#include "postgres.h"
#include "nodes/pg_list.h"

struct ExplainState;
struct LakeInlineBinding;
struct ModifyTable;
struct ModifyTableState;
struct PlannerInfo;
struct RelOptInfo;
struct SpecialJoinInfo;

/* Planner-local, shared by the join paths and the eventual ModifyTable. */
struct LakeMergeCardinality {
    bool valid;
    double matched;
    double sourceOnly;
    double targetOnly;
};

extern LakeMergeCardinality* LakePlanMergeCardinality(const RelOptInfo* target);
extern void LakeEstimateMergeJoinRows(PlannerInfo* root, RelOptInfo* join, SpecialJoinInfo* info);

extern const LakeInlineBinding* LakePlanTargetBinding(const RelOptInfo* rel, double* physicalVersions, double* checkCost);
extern bool LakePlanPartitionTargetCost(const RelOptInfo* rel, double* versions, double* fileRows, double* checkCost);
extern List* LakePlanPartitionModifyCost(PlannerInfo* root, ModifyTable* plan, Index rti, int subplanIndex);
extern void LakeExplainModifyCost(ModifyTableState* state, ExplainState* es);

#endif
