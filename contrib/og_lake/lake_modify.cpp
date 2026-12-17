/* Native ForeignModify callbacks; only the user's outer transaction publishes. */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "lake_txn_private.h"
#include "lake_index_private.h"
#include "lake_row_lock.h"
#include "lake_native_partition.h"
#include "access/heapam.h"
#include "access/transam.h"
#include "access/datavec/diskann.h"
#include "access/og_lake.h"
#include "access/og_lake_modify_cost.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_statistic.h"
#include "catalog/pg_type.h"
#include "commands/explain.h"
#include "executor/executor.h"
#include "executor/exec/execMerge.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "nodes/makefuncs.h"
#include "nodes/plannodes.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/cost.h"
#include "optimizer/plancat.h"
#include "optimizer/var.h"
#include "parser/parsetree.h"
#include "pgxc/pgxc.h"
#include "utils/datum.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/selfuncs.h"
#include "utils/snapmgr.h"
#include "utils/spccache.h"
#include "utils/typcache.h"
#include <cmath>
#include <cfloat>

static const int LAKE_MODIFY_LOCATOR_VERSION = 2;
static const int LAKE_MODIFY_PRIVATE_VERSION = 3; /* Locator ABI 2 plus numeric write estimates. */

struct LakeSeenVersion { uint64 source; uint64 row_id; uint64 begin_snapshot; uint64 token; uint64 file_id; uint64 position; };
struct LakeModifyState {
    LakeTxnTable* table;
    LakeTxnTable* prepared_table;
    LakeRowLocator prepared_locator;
    /* Original scan identity is distinct from the fresh locator after EPQ.
     * Only a successful mutation may consume it for command deduplication. */
    LakeRowLocator scanned_locator;
    bool have_scanned_locator;
    TupleTableSlot* latest_slot;
    TupleDesc epq_scan_descriptor;
    bool prepared;
    CmdType operation;
    bool recheck_failed;
    bool recheck_retry;
    TupleTableSlot* retry_slot;
    bool retry_prepared;
    CommandId command_id;
    uint64 statement_token;
    AttrNumber locator_attnum;
    AttrNumber oldrow_attnum;
    HTAB* seen;
    HTAB* seen_rows;
};

struct LakeTargetScan {
    Index rti;
    TupleDesc descriptor;
};

static bool LakeFindTargetScan(PlanState* node, void* argument)
{
    if (node == NULL) return false;
    LakeTargetScan* target = (LakeTargetScan*)argument;
    if (IsA(node->plan, ForeignScan) && ((ForeignScan*)node->plan)->scan.scanrelid == target->rti) {
        target->descriptor = ((ForeignScanState*)node)->ss.ss_ScanTupleSlot->tts_tupleDescriptor;
        return true;
    }
    return planstate_tree_walker(node, LakeFindTargetScan, argument);
}

static void LakeAddForeignUpdateTargets(Query* query, RangeTblEntry* rte, Relation)
{
    LakeRequireWriteVersion(query->commandType);
    if (list_length(query->resultRelations) != 1 || query->hasModifyingCTE)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("native lake modification supports one target and no modifying CTE")));
    Index target = linitial_int(query->resultRelations);
    ListCell* cell = NULL;
    foreach(cell, query->targetList) {
        TargetEntry* entry = (TargetEntry*)lfirst(cell);
        if (entry->resjunk && entry->resname != NULL &&
            (strcmp(entry->resname, "og_lake_row_locator") == 0 || strcmp(entry->resname, "og_lake_old_row") == 0))
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("duplicate native lake modification target")));
    }
    Var* whole = makeWholeRowVar(rte, target, 0, false);
    FuncExpr* marker = makeFuncExpr(LakeLocatorMarkerOid(false), BYTEAOID, list_make1(copyObject(whole)),
        InvalidOid, InvalidOid, COERCE_EXPLICIT_CALL);
    TargetEntry* locator = makeTargetEntry((Expr*)marker, list_length(query->targetList) + 1,
        pstrdup("og_lake_row_locator"), true);
    locator->rtindex = target;
    query->targetList = lappend(query->targetList, locator);
    TargetEntry* oldrow = makeTargetEntry((Expr*)whole, list_length(query->targetList) + 1,
        pstrdup("og_lake_old_row"), true);
    oldrow->rtindex = target;
    query->targetList = lappend(query->targetList, oldrow);
}

static bool LakeReturningHasSystemColumn(Node* node, void*)
{
    if (node == NULL) return false;
    if (IsA(node, Var) && ((Var*)node)->varattno < 0) return true;
    return expression_tree_walker(node, (bool (*)())LakeReturningHasSystemColumn, NULL);
}

struct LakeWriteActions {
    double inserted;
    double updated;
    double deleted;
    double expressionCost;
};

static double LakeWriteCostValue(double value)
{
    const double limit = DBL_MAX / 1024.0;
    return std::isfinite(value) ? Min(limit, Max(0.0, value)) : limit;
}

/* An ANALYZE histogram excludes MCVs and normally contains only bucket
 * boundaries. Its length alone is not the number of distinct keys. */
struct LakeMergeKeys {
    Datum* values;
    int count;
    double rows;
    double nonnull;
};

static bool LakeReadMergeKeys(PlannerInfo* root, Var* var, Oid sortOp, LakeMergeKeys* keys)
{
    RelOptInfo* rel = root->simple_rel_array[var->varno];
    RangeTblEntry* rte = planner_rt_fetch(var->varno, root);
    if (rte->rtekind != RTE_RELATION || rte->inh || rte->tablesample || rte->timecapsule ||
        rte->ispartrel || rte->securityQuals || rel->reloptkind != RELOPT_BASEREL ||
        rel->baserestrictinfo || rel->rows != rel->tuples || rel->rows < 2)
        return false;

    VariableStatData data;
    examine_variable(root, (Node*)var, 0, &data);
    bool usable = false;
    if (data.acl_ok && HeapTupleIsValid(data.statsTuple)) {
        Form_pg_statistic stats = (Form_pg_statistic)GETSTRUCT(data.statsTuple);
        double nonnull = rint(rel->rows * (1.0 - stats->stanullfrac));
        if (nonnull >= 2 && nonnull <= rel->rows && rint(-stats->stadistinct * rel->rows) == nonnull &&
            !get_attstatsslot(data.statsTuple, data.atttype, data.atttypmod, STATISTIC_KIND_MCV,
                InvalidOid, NULL, NULL, NULL, NULL, NULL) &&
            get_attstatsslot(data.statsTuple, data.atttype, data.atttypmod, STATISTIC_KIND_HISTOGRAM,
                sortOp, NULL, &keys->values, &keys->count, NULL, NULL)) {
            keys->rows = rel->rows;
            keys->nonnull = nonnull;
            usable = keys->count >= 2 && keys->count <= nonnull;
        }
    }
    ReleaseVariableStats(data);
    return usable;
}

/* Widen the endpoints before subtraction. Unsigned distance also handles
 * a bigint interval crossing zero without signed overflow. */
static double LakeIntegerSpan(int64 low, int64 high)
{
    return high < low ? 0 : (double)((uint64)high - (uint64)low) + 1;
}

static int64 LakeIntegerKey(Oid type, Datum value)
{
    if (type == INT8OID)
        return DatumGetInt64(value);
    return type == INT4OID ? DatumGetInt32(value) : DatumGetInt16(value);
}

static bool LakeMergeOverlap(const LakeMergeKeys& a, const LakeMergeKeys& b,
    Oid type, Oid coll, double* matched)
{
    if (a.count != a.nonnull || b.count != b.nonnull) {
        /* Even with fewer buckets, distinct integer keys can fill the
         * entire range. Do not interpolate across holes in a sparse set. */
        if (type != INT2OID && type != INT4OID && type != INT8OID)
            return false;
        int64 amin = LakeIntegerKey(type, a.values[0]);
        int64 amax = LakeIntegerKey(type, a.values[a.count - 1]);
        int64 bmin = LakeIntegerKey(type, b.values[0]);
        int64 bmax = LakeIntegerKey(type, b.values[b.count - 1]);
        if (LakeIntegerSpan(amin, amax) != a.nonnull || LakeIntegerSpan(bmin, bmax) != b.nonnull)
            return false;
        *matched = LakeIntegerSpan(Max(amin, bmin), Min(amax, bmax));
        return true;
    }

    /* Each sorted histogram contains all its non-null values exactly once. */
    FmgrInfo* cmp = &lookup_type_cache(type, TYPECACHE_CMP_PROC_FINFO)->cmp_proc_finfo;
    int common = 0;
    for (int i = 0, j = 0; i < a.count && j < b.count;) {
        int order = DatumGetInt32(FunctionCall2Coll(cmp, coll, a.values[i], b.values[j]));
        if (order == 0)
            ++common;
        if (order <= 0)
            ++i;
        if (order >= 0)
            ++j;
    }
    *matched = common;
    return true;
}

/* Equal distinct counts do not imply equal sets. Compute the intersection
 * once, before costing join paths, and keep only the three row counts. */
void LakeEstimateMergeJoinRows(PlannerInfo* root, RelOptInfo* join, SpecialJoinInfo* info)
{
    int target = root->parse->mergeTarget_relation;
    if (target <= 0 || !bms_is_member(target, join->relids) || !bms_equal(join->relids, root->all_baserels) ||
        bms_num_members(join->relids) != 2 || list_length(info->join_quals) != 1 ||
        !IsA(linitial(info->join_quals), OpExpr))
        return;
    LakeMergeCardinality* counts = LakePlanMergeCardinality(root->simple_rel_array[target]);
    if (!counts)
        return;
    OpExpr* eq = (OpExpr*)linitial(info->join_quals);
    if (eq->opno >= FirstNormalObjectId || list_length(eq->args) != 2 ||
        !IsA(linitial(eq->args), Var) || !IsA(lsecond(eq->args), Var))
        return;
    Var* a = (Var*)linitial(eq->args);
    Var* b = (Var*)lsecond(eq->args);
    if (a->varlevelsup || b->varlevelsup || a->varattno <= 0 || b->varattno <= 0 || a->varno == b->varno ||
        !bms_is_member(a->varno, join->relids) || !bms_is_member(b->varno, join->relids) ||
        a->vartype != b->vartype || a->vartype >= FirstNormalObjectId ||
        a->varcollid != eq->inputcollid || b->varcollid != eq->inputcollid)
        return;
    /* ANALYZE sorts with the default collation. Only call the verified
     * built-in comparator for the same strict equality and ordering. */
    if (OidIsValid(eq->inputcollid) && eq->inputcollid != DEFAULT_COLLATION_OID)
        return;
    TypeCacheEntry* type = lookup_type_cache(a->vartype, TYPECACHE_EQ_OPR | TYPECACHE_LT_OPR | TYPECACHE_CMP_PROC);
    if (type->btree_opf >= FirstNormalObjectId || eq->opno != type->eq_opr ||
        !OidIsValid(type->lt_opr) || type->lt_opr >= FirstNormalObjectId ||
        !OidIsValid(type->cmp_proc) || type->cmp_proc >= FirstNormalObjectId ||
        get_opcode(eq->opno) >= FirstNormalObjectId || !op_strict(eq->opno))
        return;

    Var* targetKey = a->varno == (Index)target ? a : b;
    Var* sourceKey = targetKey == a ? b : a;
    LakeMergeKeys dst = {}, src = {};
    double matched;
    if (LakeReadMergeKeys(root, targetKey, type->lt_opr, &dst) &&
        LakeReadMergeKeys(root, sourceKey, type->lt_opr, &src) &&
        LakeMergeOverlap(dst, src, a->vartype, eq->inputcollid, &matched)) {
        bool full = info->jointype == JOIN_FULL;
        bool preserveTarget = bms_is_member(target, info->syn_lefthand);
        counts->matched = matched;
        counts->targetOnly = (full || preserveTarget) ? dst.rows - matched : 0;
        counts->sourceOnly = (full || !preserveTarget) ? src.rows - matched : 0;
        counts->valid = true;
        join->rows = counts->matched + counts->targetOnly + counts->sourceOnly;
    }
    free_attstatsslot(targetKey->vartype, dst.values, dst.count, NULL, 0);
    free_attstatsslot(sourceKey->vartype, src.values, src.count, NULL, 0);
}

/* Estimate the unmatched rows on each preserved side separately. Extra
 * output from a many-to-many join is always matched. */
static double LakeMergeUnmatchedRows(PlannerInfo* root, const RelOptInfo* target,
    double sideRows, bool targetSide)
{
    double fraction = 0.5;
    ListCell* cell = NULL;
    foreach(cell, root->join_info_list) {
        SpecialJoinInfo* info = (SpecialJoinInfo*)lfirst(cell);
        if ((info->jointype != JOIN_LEFT && info->jointype != JOIN_FULL) || target == NULL)
            continue;
        SpecialJoinInfo semi = *info;
        /* FULL preserves the original target-left order. Estimate source
         * coverage in the opposite direction for the INSERT actions. */
        if (info->jointype == JOIN_FULL && !targetSide) {
            semi.min_lefthand = info->min_righthand;
            semi.min_righthand = info->min_lefthand;
            semi.syn_lefthand = info->syn_righthand;
            semi.syn_righthand = info->syn_lefthand;
        }
        if (!bms_equal(target->relids, targetSide ? semi.min_lefthand : semi.min_righthand))
            continue;
        semi.jointype = JOIN_SEMI;
        semi.varratio_cached = false;
        fraction = clauselist_selectivity(root, semi.join_quals, 0, JOIN_SEMI, &semi, false, false);
        break;
    }
    return Max(0.0, sideRows * (1.0 - fraction));
}

static LakeMergeCardinality LakeMergeInputRows(PlannerInfo* root, ModifyTable* plan,
    const RelOptInfo* target, Plan* input, double rows)
{
    const LakeMergeCardinality* counts = LakePlanMergeCardinality(target);
    if (counts && counts->valid)
        return *counts;

    bool keepTarget = false;
    bool keepSource = false;
    ListCell* cell = NULL;
    foreach(cell, plan->mergeActionList) {
        MergeAction* action = (MergeAction*)lfirst(cell);
        keepTarget |= action->bySource;
        keepSource |= action->commandType == CMD_INSERT;
    }
    double sourceRows = rows;
    if (IsA(input, HashJoin) || IsA(input, MergeJoin) || IsA(input, NestLoop)) {
        JoinType type = ((Join*)input)->jointype;
        if (type == JOIN_LEFT)
            sourceRows = outerPlan(input)->plan_rows;
        else if (type == JOIN_RIGHT)
            sourceRows = innerPlan(input)->plan_rows;
        else if (type == JOIN_FULL && target != NULL) {
            /* Hash FULL joins may build on either side. At this point
             * Vars still carry the original relation indexes. */
            Relids outerVars = pull_varnos((Node*)outerPlan(input)->targetlist);
            sourceRows = bms_overlap(outerVars, target->relids) ?
                innerPlan(input)->plan_rows : outerPlan(input)->plan_rows;
            bms_free(outerVars);
        }
    }
    bool empty = target != NULL && target->tuples == 0;
    double unmatched = !keepSource ? 0 : (empty ? rows :
        LakeMergeUnmatchedRows(root, target, sourceRows, false));
    double targetOnly = keepTarget && !empty ?
        LakeMergeUnmatchedRows(root, target, target ? target->rows : rows, true) : 0;
    /* A FULL join estimate can be smaller than the two independent
     * estimates. Bound their sum without preferring one action group. */
    if (unmatched + targetOnly > rows) {
        double scale = rows / (unmatched + targetOnly);
        unmatched *= scale;
        targetOnly *= scale;
    }
    double matched = Max(0.0, rows - unmatched - targetOnly);
    return {true, matched, unmatched, targetOnly};
}

static LakeWriteActions LakeEstimateWriteActions(PlannerInfo* root, ModifyTable* plan,
    const RelOptInfo* target, Plan* input)
{
    LakeWriteActions result = {};
    double rows = LakeWriteCostValue(input->plan_rows);
    /* A constant-false Result still has one estimated row after clamping. */
    if (IsA(input, Result)) {
        Node* qual = ((Result*)input)->resconstantqual;
        if (qual != NULL && IsA(qual, List) && list_length((List*)qual) == 1)
            qual = (Node*)linitial((List*)qual);
        if (qual != NULL && IsA(qual, Const) && ((Const*)qual)->consttype == BOOLOID &&
            (((Const*)qual)->constisnull || !DatumGetBool(((Const*)qual)->constvalue)))
            return result;
    }
    if (plan->operation == CMD_INSERT)
        result.inserted = rows;
    else if (plan->operation == CMD_UPDATE)
        result.updated = rows;
    else if (plan->operation == CMD_DELETE)
        result.deleted = rows;
    else if (plan->operation == CMD_MERGE) {
        LakeMergeCardinality candidates = LakeMergeInputRows(root, plan, target, input, rows);
        ListCell* cell = NULL;
        foreach(cell, plan->mergeActionList) {
            MergeAction* action = (MergeAction*)lfirst(cell);
            double* remaining = action->bySource ? &candidates.targetOnly :
                (action->matched ? &candidates.matched : &candidates.sourceOnly);
            if (*remaining <= 0)
                continue;
            /* WHEN quals are implicit-AND lists after preprocess_expression. */
            double selectivity = 1;
            if (action->qual != NULL) {
                selectivity = IsA(action->qual, List) ?
                    clauselist_selectivity(root, (List*)action->qual, 0, JOIN_INNER, NULL, false, false) :
                    clause_selectivity(root, action->qual, 0, JOIN_INNER, NULL, false, false, false);
            }
            double fired = *remaining * Max(0.0, Min(1.0, selectivity));
            /* Single-node preprocess_targetlist keeps the WHEN expressions
             * separate from the join output. ExecMerge evaluates the guard
             * on surviving candidates, then projects only the selected arm.
             * ON and the source projection are already in the child cost. */
            if (IS_SINGLE_NODE) {
                QualCost cost;
                cost_qual_eval_node(&cost, action->qual, root);
                result.expressionCost += cost.startup + *remaining * cost.per_tuple;
                if (fired > 0 && (action->commandType == CMD_INSERT || action->commandType == CMD_UPDATE)) {
                    cost_qual_eval(&cost, action->targetList, root);
                    result.expressionCost += cost.startup + fired * cost.per_tuple;
                }
            }
            *remaining -= fired;
            if (action->commandType == CMD_INSERT)
                result.inserted += fired;
            else if (action->commandType == CMD_UPDATE)
                result.updated += fired;
            else if (action->commandType == CMD_DELETE)
                result.deleted += fired;
        }
    }
    return result;
}

struct LakeWriteIndexes {
    int count;
    int graphs;
    double graph_cost;
};

/* INSERT has no target scan. Resolve only attached inline indexes by the
 * host relation key. Building file segments is separate maintenance. */
static LakeWriteIndexes LakeMaintainedIndexes(Oid relid, Plan* input, CmdType operation, double newRows)
{
    LakeWriteIndexes result = {};
    if (!LakeHasInlineIndexVersion() || !OidIsValid(LakeMetadataOwner()))
        return result;
    (void)LakeIndexCatalog();
    Oid type = OIDOID;
    Datum arg = ObjectIdGetDatum(relid);
    Snapshot snapshot = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
    LakeMetaRows* rows = LakeMetadataQuery(
        "SELECT d.type_oid,c.typmod,c.attnum FROM og_lake_internal.relation_binding r "
        "JOIN og_lake_internal.index_definition d ON d.binding_id=r.binding_id "
        "LEFT JOIN og_lake_internal.column_binding c ON c.binding_id=d.binding_id AND c.column_id=d.column_id "
        "WHERE r.relation_oid=$1 AND d.state='ACTIVE' AND d.inline_index_oid IS NOT NULL",
        1, &type, &arg, NULL, snapshot, true, SPI_OK_SELECT);
    result.count = rows->count;
    for (uint32 i = 0; i < rows->count; ++i) {
        if (DatumGetObjectId(LakeMetadataValue(rows, i, 1, OIDOID)) != VECTOROID)
            continue;
        ++result.graphs;
        bool absent = false;
        int dim = DatumGetInt32(LakeMetadataValue(rows, i, 2, INT4OID, true, &absent));
        int attnum = DatumGetInt32(LakeMetadataValue(rows, i, 3, INT4OID, true, &absent));
        if (operation == CMD_INSERT && !absent && attnum > 0 && attnum <= list_length(input->targetlist)) {
            auto* entry = (TargetEntry*)list_nth(input->targetlist, attnum - 1);
            if (!entry->resjunk && entry->resno == attnum && IsA(entry->expr, Const) &&
                ((Const*)entry->expr)->constisnull)
                continue;
        }
        /* diskanninsert_internal links a vertex, unlike a scalar leaf
         * insertion. Use the native default search breadth as a CPU proxy.
         * Actual graph size, cache hits and future flushes are unknown. */
        double distance = (1.0 + 0.015 * Max(1, dim)) * u_sess->attr.attr_sql.cpu_operator_cost;
        result.graph_cost += newRows * (u_sess->attr.attr_sql.cpu_index_tuple_cost +
            DISKANN_DEFAULT_INDEX_SIZE * distance);
    }
    return result;
}

static double LakeWriteWidth(Relation relation, Plan* input, CmdType operation)
{
    /* Non-INSERT inputs also contain locators, old rows and join columns. */
    double width = getPartitionDataWidth(relation, NULL);
    if (operation != CMD_INSERT)
        return width;
    /* A constant INSERT may have a zero-width Result. Inspect only literals,
     * never evaluate an expression or fetch a TOAST value while planning. */
    double literalBytes = 0;
    ListCell* cell = NULL;
    foreach(cell, input->targetlist) {
        TargetEntry* item = (TargetEntry*)lfirst(cell);
        if (item->resjunk)
            continue;
        if (!IsA(item->expr, Const))
            return Max(width, (double)input->plan_width);
        Const* value = (Const*)item->expr;
        if (!value->constisnull)
            literalBytes += datumGetSize(value->constvalue, value->constbyval, value->constlen);
    }
    return input->targetlist != NIL ? literalBytes : width;
}

static const char* const LAKE_WRITE_LABELS[] = {
    "Lake Write Cost", "Lake Journal Cost", "Lake Row Lock Cost", "Lake Publish Cost",
    "Lake Index Maintenance Cost", "Lake Partition Routing Cost", "Lake Insert Rows",
    "Lake Update Rows", "Lake Delete Rows", "Lake Row Width", "Lake Maintained Indexes",
    "Lake File Row Fraction", "Lake Latest Row Checks", "Lake Latest Row Check Cost", "Lake Graph Maintenance Cost"
};

static List* LakeCostModify(PlannerInfo* root, ModifyTable* plan, Index rti, int subplanIndex,
    Relation relation, bool partitioned)
{
    Plan* input = (Plan*)list_nth(plan->plans, subplanIndex);
    RelOptInfo* target = root->simple_rel_array != NULL && rti < (Index)root->simple_rel_array_size ?
        root->simple_rel_array[rti] : NULL;
    LakeWriteActions rows = LakeEstimateWriteActions(root, plan, target, input);
    double newRows = rows.inserted + rows.updated;
    double oldRows = rows.updated + rows.deleted;
    double mutations = rows.inserted + oldRows;
    double versions = 0;
    double oneCheck = 0;
    double fileRows = 0;
    const LakeInlineBinding* binding = partitioned || target == NULL ? NULL :
        LakePlanTargetBinding(target, &versions, &oneCheck);
    bool leafCost = partitioned && target != NULL &&
        LakePlanPartitionTargetCost(target, &versions, &fileRows, &oneCheck);
    if (binding != NULL) {
        for (int i = 0; i < binding->file_count; ++i)
            fileRows += (double)binding->files[i].record_count;
    }
    double fileFraction = fileRows > 0 ? fileRows / Max(versions, fileRows) : 0;
    double fileEnds = oldRows * fileFraction;
    double inlineEnds = oldRows - fileEnds;
    bool local = !partitioned && (binding != NULL ? binding->identity.kind == LAKE_TABLE_LOCAL :
        LakeTxnFindCreatedTable(RelationGetRelid(relation), false) != NULL);
    LakeWriteIndexes indexes = {};
    if (!partitioned && !local)
        indexes = LakeMaintainedIndexes(RelationGetRelid(relation), input, plan->operation, newRows);
    double width = LakeWriteWidth(relation, input, plan->operation);
    double columns = RelationGetDescr(relation)->natts;
    double tuple = u_sess->attr.attr_sql.cpu_tuple_cost;
    double op = u_sess->attr.attr_sql.cpu_operator_cost;
    double index = u_sess->attr.attr_sql.cpu_index_tuple_cost;
    double sequential = 0;
    get_tablespace_page_costs(InvalidOid, NULL, &sequential);
    /* One journal entry per action, payload only for live versions. Charge
     * a tuple copy per page of memory, never a second read of the input. */
    double payload = width + (double)SizeofHeapTupleHeader;
    double journalBytes = mutations * (sizeof(LakeTxnRow) + sizeof(LakeTxnIdentity)) + newRows * payload;
    double journal = LakeWriteCostValue(rows.expressionCost + mutations * (tuple + op) + newRows * columns * op +
        journalBytes / BLCKSZ * tuple);
    /* LakeTxnResolveLatestRow checks uniqueness to EOF for each committed
     * locator even without a concurrent change. This is an additional read
     * under a fresh snapshot, with no user quals, projection, or index path.
     * A marked parent checks one leaf. Use the selected-leaf average there.
     * Journal-only rows bypass the lock. Mixed private rows are unknown. */
    double checks = oldRows > 0 && !local && LakeRowLocksEnabled() ? oldRows : 0;
    if (checks > 0 && partitioned && !leafCost && target != NULL) {
        double leaves = Max(1, target->partItrs);
        oneCheck = (target->pages * sequential + target->tuples * (2 * tuple + 4 * op)) / leaves;
    }
    double checkCost = checks > 0 ? LakeWriteCostValue(checks * oneCheck) : 0;
    /* Locator deduplication, ensure row head, then lock by logical ID.
     * Blocking time, conflicts and EPQ retries cannot be predicted here. */
    double locks = LakeWriteCostValue(oldRows * 2 * op + checks * 2 * (index + tuple + op) + checkCost);
    /* Marginal publish work. Ending a delta row updates its MVCC tuple;
     * a file row emits a compact (file, position, snapshot) delete. INSERT
     * may switch to a direct file at transaction end, so estimate logical
     * append bytes, not an assumed codec, flush, or a full commit per SQL. */
    double versionBytes = payload + 3 * sizeof(int64);
    double markBytes = SizeofHeapTupleHeader + 3 * sizeof(int64);
    double publish = LakeWriteCostValue((newRows + oldRows) * tuple + oldRows * (index + 2 * op) +
        ((newRows + inlineEnds) * versionBytes + fileEnds * markBytes) / BLCKSZ * sequential);
    double maintenance = LakeWriteCostValue((newRows + inlineEnds) * (indexes.count - indexes.graphs) *
        (index + op) + indexes.graph_cost);
    double routing = partitioned ? LakeWriteCostValue(mutations * (tuple + op)) : 0;
    double total = LakeWriteCostValue(journal + locks + publish + maintenance + routing);
    plan->plan.total_cost += total;

    /* Copyable plan data only. EXPLAIN must not query the catalogs again. */
    const double values[] = {total, journal, locks, publish, maintenance, routing,
        rows.inserted, rows.updated, rows.deleted, width, (double)indexes.count, fileFraction, checks, checkCost, indexes.graph_cost};
    static_assert(lengthof(values) == lengthof(LAKE_WRITE_LABELS), "lake write estimate layout");
    List* result = list_make1(makeInteger(LAKE_MODIFY_PRIVATE_VERSION));
    for (Size i = 0; i < lengthof(values); ++i)
        result = lappend(result, makeFloat(psprintf("%.17e", values[i])));
    return result;
}

List* LakePlanPartitionModifyCost(PlannerInfo* root, ModifyTable* plan, Index rti, int subplanIndex)
{
    RangeTblEntry* rte = rt_fetch(rti, root->parse->rtable);
    if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_RELATION || list_length(plan->plans) != 1 ||
        (plan->operation != CMD_INSERT && plan->operation != CMD_UPDATE && plan->operation != CMD_DELETE))
        return NIL;
    Relation relation = heap_open(rte->relid, NoLock);
    List* result = NIL;
    if (LakeHasNativePartitionMarker(relation))
        result = LakeCostModify(root, plan, rti, subplanIndex, relation, true);
    heap_close(relation, NoLock);
    return result;
}

static List* LakePlanForeignModifyImpl(PlannerInfo* root, ModifyTable* plan, Index rti, int subplanIndex)
{
    LakeCheckQueryPermissions(root->parse);
    if ((plan->operation != CMD_INSERT && plan->operation != CMD_UPDATE && plan->operation != CMD_DELETE &&
         plan->operation != CMD_MERGE) ||
        plan->upsertAction != UPSERT_NONE || root->parse->hasModifyingCTE || list_length(root->parse->resultRelations) != 1)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("native lake supports single-target INSERT, UPDATE, DELETE and MERGE without UPSERT or modifying CTE")));
    LakeRequireWriteVersion(plan->operation);
    if (plan->returningLists != NIL &&
        LakeReturningHasSystemColumn((Node*)list_nth(plan->returningLists, subplanIndex), NULL))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("native lake RETURNING does not expose heap system columns")));
    Relation relation = heap_open(getrelid(rti, root->parse->rtable), NoLock);
    List* result = LakeCostModify(root, plan, rti, subplanIndex, relation, false);
    heap_close(relation, NoLock);
    return result;
}

static List* LakePlanForeignModify(PlannerInfo* root, ModifyTable* plan, Index rti, int subplanIndex)
{
    int fastScope = LakeEnterFastValidationScope();
    List* volatile result = NIL;
    PG_TRY();
    {
        result = LakePlanForeignModifyImpl(root, plan, rti, subplanIndex);
    }
    PG_CATCH();
    {
        LakeLeaveFastValidationScope(fastScope);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LakeLeaveFastValidationScope(fastScope);
    return result;
}

static bool LakeHasWriteEstimate(List* data)
{
    if (list_length(data) != lengthof(LAKE_WRITE_LABELS) + 1 || linitial(data) == NULL ||
        !IsA(linitial(data), Integer) || intVal(linitial(data)) != LAKE_MODIFY_PRIVATE_VERSION)
        return false;
    ListCell* cell = NULL;
    for_each_cell(cell, lnext(list_head(data))) {
        if (lfirst(cell) == NULL || !IsA(lfirst(cell), Float))
            return false;
    }
    return true;
}

void LakeExplainModifyCost(ModifyTableState* state, ExplainState* es)
{
    ModifyTable* plan = (ModifyTable*)state->ps.plan;
    ResultRelInfo* target = state->resultRelInfo;
    if (target == NULL || list_length(plan->fdwPrivLists) != 1 || linitial(plan->fdwPrivLists) == NULL)
        return;
    if ((target->ri_FdwRoutine == NULL || target->ri_FdwRoutine->PlanForeignModify != LakePlanForeignModify) &&
        !LakeHasNativePartitionMarker(target->ri_RelationDesc))
        return;
    List* data = (List*)linitial(plan->fdwPrivLists);
    if (!LakeHasWriteEstimate(data))
        return;
    ListCell* cell = NULL;
    int field = 0;
    for_each_cell(cell, lnext(list_head(data))) {
        ExplainPropertyFloat(LAKE_WRITE_LABELS[field++], floatVal(lfirst(cell)), 4, es);
    }
}

static AttrNumber LakeFindJunk(List* targetlist, const char* name, Oid expectedType)
{
    AttrNumber number = ExecFindJunkAttributeInTlist(targetlist, name);
    if (!AttributeNumberIsValid(number))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("native lake junk target %s was lost", name)));
    ListCell* cell = NULL;
    foreach(cell, targetlist) {
        TargetEntry* entry = (TargetEntry*)lfirst(cell);
        if (entry->resno == number && entry->resjunk && exprType((Node*)entry->expr) == expectedType) return number;
    }
    ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg("native lake junk target %s has the wrong type", name)));
    return InvalidAttrNumber;
}

static void LakeBeginForeignModifyImpl(ModifyTableState* node, ResultRelInfo* info, List* privateData, int subplanIndex, int eflags)
{
    if (node!=NULL) LakeCheckExecutorPermissions(node->ps.state);
    if (eflags & EXEC_FLAG_EXPLAIN_ONLY) return;
    if (node == NULL || StreamThreadAmI() ||
        (node->operation != CMD_INSERT && node->operation != CMD_UPDATE && node->operation != CMD_DELETE &&
         node->operation != CMD_MERGE))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported native lake modification execution mode")));
    if (node->operation == CMD_MERGE && !LakeRowLocksEnabled())
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("native lake MERGE requires row-lock support")));
    bool legacyPlan = list_length(privateData) == 1 && linitial(privateData) != NULL &&
        IsA(linitial(privateData), Integer) && intVal(linitial(privateData)) == LAKE_MODIFY_LOCATOR_VERSION;
    if (!legacyPlan && !LakeHasWriteEstimate(privateData))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported native lake modification plan version")));
    EState* estate = node->ps.state;
    LakeTxnTable* table = LakeTxnReadStatementTable(RelationGetRelid(info->ri_RelationDesc), estate->es_snapshot);
    LakeTxnCheckModify(table, info->ri_RelationDesc, node->operation);
    MemoryContext previous = MemoryContextSwitchTo(estate->es_query_cxt);
    LakeModifyState* state = (LakeModifyState*)palloc0(sizeof(LakeModifyState));
    state->table = table;
    state->operation = node->operation;
    state->command_id = estate->es_output_cid;
    state->statement_token = LakeTxnNextStatementToken();
    if (node->operation != CMD_INSERT) {
        List* targetlist = node->mt_plans[subplanIndex]->plan->targetlist;
        state->locator_attnum = LakeFindJunk(targetlist, "og_lake_row_locator", BYTEAOID);
        state->oldrow_attnum = LakeFindJunk(targetlist, "og_lake_old_row", RelationGetDescr(info->ri_RelationDesc)->tdtypeid);
        HASHCTL control;
        errno_t rc = memset_s(&control, sizeof(control), 0, sizeof(control));
        securec_check(rc, "", "");
        control.keysize = sizeof(LakeSeenVersion); control.entrysize = sizeof(LakeSeenVersion);
        control.hcxt = estate->es_query_cxt;
        state->seen = hash_create("Native lake statement old versions", 128, &control, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
        if (LakeRowLocksEnabled()) {
            control.keysize = sizeof(int64); control.entrysize = sizeof(int64);
            state->seen_rows = hash_create("Native lake statement logical rows", 128, &control,
                HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
            state->latest_slot = MakeSingleTupleTableSlot(table->descriptor);
            LakeTargetScan target = {info->ri_RangeTableIndex, NULL};
            (void)LakeFindTargetScan(node->mt_plans[subplanIndex], &target);
            /* A MERGE target scan is the inner side of the join and uses the
             * base business-row descriptor.  The whole-row value and row
             * locator are produced by the join targetlist.  UPDATE/DELETE
             * keep the traditional N+2 scan tuple. */
            int business_attrs = table->descriptor->natts;
            bool complete_scan = target.descriptor != NULL &&
                (target.descriptor->natts == business_attrs + 2 ||
                 (node->operation == CMD_MERGE && target.descriptor->natts == business_attrs));
            if (!complete_scan)
                ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("native lake RC update requires a complete target scan tuple (got %d attributes, expected %d)",
                        target.descriptor == NULL ? 0 : target.descriptor->natts,
                        business_attrs + 2)));
            state->epq_scan_descriptor = CreateTupleDescCopy(target.descriptor);
        }
    }
    info->ri_FdwState = state;
    MemoryContextSwitchTo(previous);
}

static void LakeBeginForeignModify(ModifyTableState* node, ResultRelInfo* info, List* privateData, int subplanIndex, int eflags)
{
    int fastScope = LakeEnterFastValidationScope();
    PG_TRY();
    {
        LakeBeginForeignModifyImpl(node, info, privateData, subplanIndex, eflags);
    }
    PG_CATCH();
    {
        LakeLeaveFastValidationScope(fastScope);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LakeLeaveFastValidationScope(fastScope);
}

/* CopyFrom has no ModifyTableState/ForeignModify plan. Its parser, column
 * permissions and line callback remain authoritative. Initialize the same
 * INSERT state used by the ordinary native FDW callbacks, once per command. */
static void LakeBeginCopyFromImpl(EState* estate,ResultRelInfo* info,CommandId commandId)
{
    if(estate==NULL||info==NULL||info->ri_RelationDesc==NULL||
       !LakeIsNativeForeignRelation(info->ri_RelationDesc)||StreamThreadAmI()||
       commandId==InvalidCommandId||info->ri_FdwState!=NULL)
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("unsupported native lake COPY execution context")));
    /* CopyFrom captured commandId before these SPI/policy checks. */
    LakeRequireCopyVersion();
    LakeCheckExecutorPermissions(estate);
    Snapshot snapshot=ActiveSnapshotSet()?GetActiveSnapshot():GetTransactionSnapshot();
    LakeTxnTable* table=LakeTxnReadStatementTable(RelationGetRelid(info->ri_RelationDesc),snapshot);
    LakeTxnCheckModify(table,info->ri_RelationDesc,CMD_INSERT);
    MemoryContext previous=MemoryContextSwitchTo(estate->es_query_cxt);
    LakeModifyState* state=(LakeModifyState*)palloc0(sizeof(LakeModifyState));
    state->table=table;state->command_id=commandId;state->statement_token=LakeTxnNextStatementToken();
    info->ri_FdwState=state;
    MemoryContextSwitchTo(previous);
    /* EndForeignModify releases the normal read view. Existing transaction/
     * subtransaction abort removes the view and journal rows on ERROR; there
     * is no independent commit, row-SQL expansion or exception swallowing. */
}

void LakeBeginCopyFrom(EState* estate,ResultRelInfo* info,CommandId commandId)
{
    int fastScope = LakeEnterFastValidationScope();
    PG_TRY();
    {
        LakeBeginCopyFromImpl(estate, info, commandId);
    }
    PG_CATCH();
    {
        LakeLeaveFastValidationScope(fastScope);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LakeLeaveFastValidationScope(fastScope);
}

static LakeModifyState* LakeModifyStateFor(ResultRelInfo* info)
{
    LakeModifyState* state = (LakeModifyState*)info->ri_FdwState;
    if (state == NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("native lake modification was not initialized")));
    return state;
}

static void LakeReleasePreparedTarget(LakeModifyState* state)
{
    if (state->prepared_table != NULL && state->prepared_table != state->table)
        LakeTxnReleaseReadView(state->prepared_table);
    state->prepared_table = NULL;
    state->prepared = false;
    state->have_scanned_locator = false;
}

static TupleTableSlot* LakeExecForeignInsert(EState*, ResultRelInfo* info, TupleTableSlot* slot, TupleTableSlot*)
{
    LakeModifyState* state = LakeModifyStateFor(info);
    LakeTxnAppend(state->table, slot, state->command_id, state->statement_token);
    return slot;
}

static bool LakeReadOldLocator(LakeModifyState* state, TupleTableSlot* planSlot, LakeRowLocator* locator)
{
    if (state->prepared) {
        *locator = state->prepared_locator;
        LakeValidateInlineLocator(locator, state->prepared_table, LakeTxnNonce(), state->command_id);
        return true;
    }
    bool isnull = false;
    Datum value = ExecGetJunkAttribute(planSlot, state->locator_attnum, &isnull);
    if (isnull)
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("native lake old row locator is NULL")));
    *locator = LakeDecodeRowLocator(value);
    LakeValidateInlineLocator(locator, state->table, LakeTxnNonce(), state->command_id);
    LakeSeenVersion key = {locator->source, (uint64)locator->row_id, locator->begin_snapshot,
        locator->local_version_token, locator->file_id, locator->file_row_position};
    bool found = false;
    (void)hash_search(state->seen, &key, HASH_FIND, &found);
    if (found) {
        if (state->operation == CMD_MERGE)
            ereport(ERROR, (errcode(ERRCODE_CARDINALITY_VIOLATION),
                errmsg("MERGE command cannot affect a native lake row a second time"),
                errhint("Ensure that not more than one source row matches any one target row.")));
        return false;
    }
    state->scanned_locator = *locator;
    state->have_scanned_locator = true;
    return true;
}

/* An EPQ-rejected join candidate did not modify its target. Keep it eligible
 * for another original join row which can pass the fresh SQL qualification.
 * This also serves legacy callbacks without the RC recheck entry. */
static void LakeRememberModifiedTarget(LakeModifyState* state)
{
    if (!state->have_scanned_locator)
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("native lake modified target lost its original scan identity")));
    const LakeRowLocator* locator = &state->scanned_locator;
    LakeSeenVersion key = {locator->source, (uint64)locator->row_id, locator->begin_snapshot,
        locator->local_version_token, locator->file_id, locator->file_row_position};
    (void)hash_search(state->seen, &key, HASH_ENTER, NULL);
    if (state->seen_rows != NULL && locator->source != LAKE_LOCATOR_TXN)
        (void)hash_search(state->seen_rows, &locator->row_id, HASH_ENTER, NULL);
}

/* A FULL join can emit source-only rows before the injected target.
 * Only a slot with a valid locator describes the latest target row. */
static TupleTableSlot* LakeMergeNextTarget(EPQState* epqstate, AttrNumber locator)
{
    for (;;) {
        TupleTableSlot* checked = EvalPlanQualNext(epqstate);
        if (TupIsNull(checked))
            return NULL;
        bool missing = false;
        (void)ExecGetJunkAttribute(checked, locator, &missing);
        if (!missing)
            return checked;
    }
}

/* Reprobe the original statement snapshot. A target-only row has no
 * source row mark, and a changed key may match a different source row. */
static TupleTableSlot* LakeMergeProbeSource(EPQState* epqstate, Index target, AttrNumber locator)
{
    ListCell* cell = NULL;
    foreach(cell, epqstate->arowMarks) {
        Index rti = ((ExecAuxRowMark*)lfirst(cell))->rowmark->rti;
        if (rti != target) {
            EvalPlanQualSetTuple(epqstate, rti, NULL);
            epqstate->estate->es_epqTupleSet[rti - 1] = false;
        }
    }
    return LakeMergeNextTarget(epqstate, locator);
}

static bool LakeMergeHasSource(TupleTableSlot* slot, AttrNumber marker)
{
    if (TupIsNull(slot))
        return false;
    bool missing = false;
    (void)ExecGetJunkAttribute(slot, marker, &missing);
    return !missing;
}

/* The row head carries only synchronization. Its tuple and TM status never
 * substitute for fetching the latest lake business version and locator. */
bool LakeRecheckModifyTarget(EState* estate, ResultRelInfo* info,
    TupleTableSlot** valueSlot, TupleTableSlot** planSlot,
    EPQState* epqstate, ModifyTableState* node)
{
    if(info&&LakeHasNativePartitionMarker(info->ri_RelationDesc))
        return LakeNativePartitionRecheckMutation(estate,info,valueSlot,planSlot,epqstate,node);
    if (info == NULL || info->ri_FdwRoutine == NULL ||
        !LakeIsNativeForeignRelation(info->ri_RelationDesc) || !LakeRowLocksEnabled()) return true;
    LakeModifyState* state = LakeModifyStateFor(info);
    if (node != NULL && node->operation == CMD_MERGE && state->retry_prepared) {
        /* The previous EPQ supplied a fresh joined tuple and locator.  Let
         * the retried action consume that prepared target without validating
         * it against the statement's old read view a second time. */
        state->retry_prepared = false;
        return true;
    }
    state->recheck_failed = false;
    state->recheck_retry = false;
    state->retry_slot = NULL;
    LakeReleasePreparedTarget(state);
    if (node == NULL || (node->operation != CMD_UPDATE && node->operation != CMD_DELETE && node->operation != CMD_MERGE) ||
        planSlot == NULL || TupIsNull(*planSlot) || state->latest_slot == NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("native lake RC modification target was not initialized")));
    LakeRowLocator scanned;
    if (!LakeReadOldLocator(state, *planSlot, &scanned)) {
        state->recheck_failed = true;
        return false;
    }
    if (scanned.source == LAKE_LOCATOR_TXN) {
        state->prepared_locator = scanned;
        state->prepared_table = state->table;
        state->prepared = true;
        return true;
    }
    bool alreadySeen = false;
    (void)hash_search(state->seen_rows, &scanned.row_id, HASH_FIND, &alreadySeen);
    if (alreadySeen) {
        if (node->operation == CMD_MERGE)
            ereport(ERROR, (errcode(ERRCODE_CARDINALITY_VIOLATION),
                errmsg("MERGE command cannot affect a native lake row a second time"),
                errhint("Ensure that not more than one source row matches any one target row.")));
        return false; /* Same command must not update its own output. */
    }
    LakeLockLogicalRow(state->table, scanned.row_id);
    ExecClearTuple(state->latest_slot);
    LakeRowLocator latest;
    LakeTxnTable* latestTable = NULL;
    if (!LakeTxnResolveLatestRow(state->table, scanned.row_id, state->command_id,
        state->latest_slot, &latest, &latestTable)) {
        state->recheck_failed = true;
        return false;
    }
    if (latestTable == NULL)
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("native lake latest row has no read binding")));
    LakeValidateInlineLocator(&latest, latestTable, LakeTxnNonce(), state->command_id);

    if (latest.source == LAKE_LOCATOR_TXN || latest.begin_snapshot != scanned.begin_snapshot) {
        /* EPQ consumes the target scan tuple layout captured at begin. MERGE
         * may use the base N-column scan, while UPDATE/DELETE include the
         * whole business row and refreshed locator as N+2 attributes. */
        MemoryContext caller = MemoryContextSwitchTo(GetPerTupleMemoryContext(estate));
        int columns = state->table->descriptor->natts;
        int scan_attrs = state->epq_scan_descriptor->natts;
        if (scan_attrs != columns && scan_attrs != columns + 2)
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                errmsg("native lake RC update has an unsupported target scan tuple shape")));
        Datum* values = (Datum*)palloc0(sizeof(Datum) * scan_attrs);
        bool* nulls = (bool*)palloc0(sizeof(bool) * scan_attrs);
        tableam_tslot_getallattrs(state->latest_slot);
        for (int i = 0; i < columns; ++i) {
            values[i] = state->latest_slot->tts_values[i];
            nulls[i] = state->latest_slot->tts_isnull[i];
        }
        HeapTuple business = heap_form_tuple(state->table->descriptor, values, nulls);
        if (scan_attrs == columns + 2) {
            values[columns] = HeapTupleGetDatum(business);
            values[columns + 1] = PointerGetDatum(LakeEncodeRowLocator(&latest));
        }
        HeapTuple injected = heap_form_tuple(state->epq_scan_descriptor, values, nulls);
        MemoryContextSwitchTo(caller);
        volatile bool installed = false;
        TupleTableSlot* checked = NULL;
        AttrNumber sourceMarker = node->operation == CMD_MERGE ?
            info->ri_mergeState->sourceMarker : InvalidAttrNumber;
        bool checkSource = AttributeNumberIsValid(sourceMarker);
        bool targetOnly = checkSource && !LakeMergeHasSource(*planSlot, sourceMarker);
        PG_TRY();
        {
            EvalPlanQualBegin(epqstate, estate);
            EvalPlanQualSetTuple(epqstate, info->ri_RangeTableIndex, injected);
            installed = true;
            if (targetOnly) {
                checked = LakeMergeProbeSource(epqstate, info->ri_RangeTableIndex, state->locator_attnum);
            } else {
                EvalPlanQualFetchRowMarks(epqstate);
                checked = checkSource ? LakeMergeNextTarget(epqstate, state->locator_attnum) :
                    EvalPlanQualNext(epqstate);
            }
            if (checkSource && (node->mt_merge_subcommands & MERGE_INSERT) &&
                (targetOnly || !LakeMergeHasSource(checked, sourceMarker))) {
                /* If the original match was lost, check the new key against
                 * the entire source, not just the old partner. A source-only
                 * INSERT for that key can already be in the private journal.
                 * Restart the statement instead of publishing both rows. */
                TupleTableSlot* probe = checked;
                if (!targetOnly) {
                    EvalPlanQualBegin(epqstate, estate);
                    probe = LakeMergeProbeSource(epqstate, info->ri_RangeTableIndex, state->locator_attnum);
                    checked = NULL;
                }
                if (LakeMergeHasSource(probe, sourceMarker))
                    ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("concurrent target update changed the source match in native lake MERGE"),
                        errhint("Retry the transaction with a fresh snapshot.")));
            }
            if (!TupIsNull(checked)) (void)ExecMaterializeSlot(checked);
            EvalPlanQualSetTuple(epqstate, info->ri_RangeTableIndex, NULL);
            installed = false;
        }
        PG_CATCH();
        {
            MemoryContextSwitchTo(caller);
            if (installed) EvalPlanQualSetTuple(epqstate, info->ri_RangeTableIndex, NULL);
            PG_RE_THROW();
        }
        PG_END_TRY();
        if (TupIsNull(checked)) {
            if (latestTable != state->table) LakeTxnReleaseReadView(latestTable);
            state->recheck_failed = true;
            return false;
        }
        /* A MERGE EPQ plan is an outer join.  A non-NULL result can still
         * represent NOT MATCHED when the refreshed target side is NULL.
         * Treat the missing locator as a rejected MATCHED candidate so the
         * caller can run the NOT MATCHED action list. */
        if (node->operation == CMD_MERGE) {
            bool locator_is_null = false;
            (void)ExecGetJunkAttribute(checked, state->locator_attnum, &locator_is_null);
            /* Do not run a target-only action on a newly matched row. */
            bool nowTargetOnly = checkSource && !LakeMergeHasSource(checked, sourceMarker);
            if (locator_is_null || nowTargetOnly != targetOnly) {
                if (latestTable != state->table) LakeTxnReleaseReadView(latestTable);
                state->recheck_failed = true;
                return false;
            }
            /* The matched action was projected before the row lock.  If EPQ
             * refreshed the target, restart action selection with the fresh
             * joined tuple so WHEN predicates and target references are
             * evaluated against the committed version. */
            state->retry_slot = checked;
            state->recheck_retry = true;
            state->prepared_locator = latest;
            state->prepared_table = latestTable;
            state->prepared = true;
            state->retry_prepared = true;
            return false;
        }
        *planSlot = checked;
        if (node->operation == CMD_UPDATE) {
            if (valueSlot == NULL || info->ri_junkFilter == NULL)
                ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("native lake EPQ update has no value slot")));
            *valueSlot = ExecFilterJunk(info->ri_junkFilter, checked);
        }
    }
    state->prepared_locator = latest;
    state->prepared_table = latestTable;
    state->prepared = true;
    return true;
}

bool LakeMergeRecheckFailed(ResultRelInfo* info)
{
    if (info == NULL || info->ri_FdwRoutine == NULL ||
        !LakeIsNativeForeignRelation(info->ri_RelationDesc))
        return false;
    LakeModifyState* state = LakeModifyStateFor(info);
    return state != NULL && state->operation == CMD_MERGE && state->recheck_failed;
}

bool LakeMergeRecheckRetry(ResultRelInfo* info, TupleTableSlot** slot)
{
    if (info == NULL || info->ri_FdwRoutine == NULL ||
        !LakeIsNativeForeignRelation(info->ri_RelationDesc))
        return false;
    LakeModifyState* state = LakeModifyStateFor(info);
    if (state == NULL || state->operation != CMD_MERGE || !state->recheck_retry)
        return false;
    if (slot != NULL)
        *slot = state->retry_slot;
    state->retry_slot = NULL;
    state->recheck_retry = false;
    return true;
}

void LakeMergeRecheckDiscard(ResultRelInfo* info)
{
    if (info == NULL || info->ri_FdwRoutine == NULL ||
        !LakeIsNativeForeignRelation(info->ri_RelationDesc))
        return;
    LakeModifyState* state = LakeModifyStateFor(info);
    if (state->operation == CMD_MERGE && state->retry_prepared) {
        LakeReleasePreparedTarget(state);
        state->retry_prepared = false;
    }
}

static TupleTableSlot* LakeExecForeignUpdate(EState*, ResultRelInfo* info, TupleTableSlot* slot, TupleTableSlot* planSlot)
{
    LakeModifyState* state = LakeModifyStateFor(info);
    LakeRowLocator locator;
    if (!LakeReadOldLocator(state, planSlot, &locator)) return NULL;
    LakeTxnModifyRow(state->prepared ? state->prepared_table : state->table,
        &locator, slot, state->command_id, state->statement_token);
    LakeRememberModifiedTarget(state);
    LakeReleasePreparedTarget(state);
    return slot;
}

static TupleTableSlot* LakeExecForeignDelete(EState* estate, ResultRelInfo* info, TupleTableSlot* slot, TupleTableSlot* planSlot)
{
    LakeModifyState* state = LakeModifyStateFor(info);
    LakeRowLocator locator;
    if (!LakeReadOldLocator(state, planSlot, &locator)) return NULL;
    bool isnull = false;
    Datum oldrow = ExecGetJunkAttribute(planSlot, state->oldrow_attnum, &isnull);
    if (isnull) ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("native lake old business row is NULL")));
    HeapTupleHeader header = DatumGetHeapTupleHeader(oldrow);
    if (HeapTupleHeaderGetTypeId(header) != state->table->descriptor->tdtypeid)
        ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg("native lake old business row type changed")));
    HeapTupleData tuple;
    errno_t rc = memset_s(&tuple, sizeof(tuple), 0, sizeof(tuple));
    securec_check(rc, "", "");
    tuple.t_len = HeapTupleHeaderGetDatumLength(header); tuple.t_data = header;
    ItemPointerSetInvalid(&tuple.t_self);
    MemoryContext previous = MemoryContextSwitchTo(GetPerTupleMemoryContext(estate));
    HeapTuple copy = heap_copytuple(&tuple);
    MemoryContextSwitchTo(previous);
    LakeTxnModifyRow(state->prepared ? state->prepared_table : state->table,
        &locator, NULL, state->command_id, state->statement_token);
    LakeRememberModifiedTarget(state);
    LakeReleasePreparedTarget(state);
    ExecStoreTuple(copy, slot, InvalidBuffer, false);
    return slot;
}

static void LakeEndForeignModify(EState*, ResultRelInfo* info)
{
    LakeModifyState* state = (LakeModifyState*)info->ri_FdwState;
    if (state != NULL) {
        LakeReleasePreparedTarget(state);
        if (state->latest_slot != NULL) ExecDropSingleTupleTableSlot(state->latest_slot);
        LakeTxnReleaseReadView(state->table);
    }
    info->ri_FdwState = NULL;
}
static int LakeIsForeignRelUpdatable(Relation)
{
    LakeRequireAccessPolicy();
    return (1 << CMD_INSERT) | (1 << CMD_UPDATE) | (1 << CMD_DELETE);
}

void LakeInstallModifyCallbacks(FdwRoutine* routine)
{
    routine->AddForeignUpdateTargets = LakeAddForeignUpdateTargets;
    routine->PlanForeignModify = LakePlanForeignModify;
    routine->BeginForeignModify = LakeBeginForeignModify;
    routine->ExecForeignInsert = LakeExecForeignInsert;
    routine->ExecForeignUpdate = LakeExecForeignUpdate;
    routine->ExecForeignDelete = LakeExecForeignDelete;
    routine->EndForeignModify = LakeEndForeignModify;
    routine->IsForeignRelUpdatable = LakeIsForeignRelUpdatable;
}
