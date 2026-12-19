/*
 * Write through a GV business view, keeping its public ACL and the original
 * read-side view rules. Physical access and admission checks on storage
 * objects live in lake_view_store.cpp.
 */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "access/heapam.h"
#include "access/tableam.h"
#include "access/lake_view.h"
#include "access/sysattr.h"
#include "access/transam.h"
#include "catalog/dependency.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_trigger.h"
#include "commands/extension.h"
#include "commands/trigger.h"
#include "executor/executor.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "parser/parsetree.h"
#include "rewrite/rewriteHandler.h"
#include "rewrite/rewriteManip.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "lake_view_store.h"

/* One combined trigger is the original local fixture. The GV layout has
 * one trigger per event. Never bypass a subset, a user trigger, or an
 * UPDATE OF trigger. The UUID is checked against table_info at execution. */
const char* LakeViewTriggerId(Relation view)
{
    TriggerDesc* desc = view->trigdesc;
    if (!desc || (desc->numtriggers != 1 && desc->numtriggers != 3))
        return NULL;
    const int events = TRIGGER_TYPE_INSERT | TRIGGER_TYPE_UPDATE | TRIGGER_TYPE_DELETE;
    const int flags = TRIGGER_TYPE_ROW | TRIGGER_TYPE_INSTEAD;
    Trigger* first = desc->triggers;
    int seen = 0;
    for (int i = 0; i < desc->numtriggers; ++i) {
        Trigger* t = &desc->triggers[i];
        int event = t->tgtype & events;
        if (t->tgtype != (flags | event) || t->tgenabled != TRIGGER_FIRES_ON_ORIGIN ||
            t->tgqual || t->tgnargs != 1 || t->tgnattr || t->tgfoid != first->tgfoid ||
            strcmp(t->tgargs[0], first->tgargs[0]) != 0 || (seen & event))
            return NULL;
        if (desc->numtriggers == 1) {
            if (strcmp(t->tgname, "gv_view_dml") != 0)
                return NULL;
        } else {
            const char* prefix = event == TRIGGER_TYPE_INSERT ? "i_trigger_" :
                event == TRIGGER_TYPE_UPDATE ? "u_trigger_" :
                event == TRIGGER_TYPE_DELETE ? "d_trigger_" : NULL;
            if (!prefix || strncmp(t->tgname, prefix, strlen(prefix)) != 0 ||
                strcmp(t->tgname + strlen(prefix), t->tgargs[0]) != 0)
                return NULL;
        }
        seen |= event;
    }
    if (seen != events)
        return NULL;
    Oid ext = get_extension_oid("og_lake_gv_view", true);
    if (!OidIsValid(ext) || getExtensionOfObject(ProcedureRelationId, first->tgfoid) != ext)
        return NULL;
    char* name = get_func_name(first->tgfoid);
    return name && strcmp(name, "gv_view_legacy_dml") == 0 ? first->tgargs[0] : NULL;
}

bool LakeViewTarget(Relation view)
{
#ifdef ENABLE_MULTIPLE_NODES
    return false;
#else
    return view && view->rd_rel->relkind == RELKIND_VIEW && u_sess->attr.attr_sql.enable_native_lake_dml &&
        u_sess->attr.attr_common.SessionReplicationRole != SESSION_REPLICATION_ROLE_REPLICA &&
        LakeViewTriggerId(view) != NULL;
#endif
}

static void InvalidViewPlan(const char* detail)
{
    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        errmsg("invalid GV view write plan: %s", detail)));
}

/* In the original fixture the public rule projects a private UNION ALL view.
 * Look up its dependency by OID. Neither table name nor trigger spelling
 * alone is sufficient to turn a generic view into a native target. */
static Index CheckProjection(Query* rule, Relation view)
{
    int n = RelationGetDescr(view)->natts;
    if (!rule || !rule->jointree || list_length(rule->jointree->fromlist) != 1 ||
        !IsA(linitial(rule->jointree->fromlist), RangeTblRef) || rule->jointree->quals ||
        rule->limitCount || rule->limitOffset || rule->groupClause || rule->havingQual ||
        rule->distinctClause || rule->setOperations || rule->hasSubLinks || rule->cteList ||
        rule->sortClause || rule->rowMarks || list_length(rule->targetList) != n)
        InvalidViewPlan("public view must project the business columns of the registered inner view");
    Index source = ((RangeTblRef*)linitial(rule->jointree->fromlist))->rtindex;
    RangeTblEntry* inner = rt_fetch(source, rule->rtable);
    if (inner->rtekind != RTE_RELATION || inner->relkind != RELKIND_VIEW)
        InvalidViewPlan("missing private input");
    Relation rel = relation_open(inner->relid, AccessShareLock);
    TupleDesc desc = RelationGetDescr(rel);
    Query* input = get_view_query(rel);
    if (rel->rd_rel->relowner != view->rd_rel->relowner ||
        RelationGetNamespace(rel) != RelationGetNamespace(view) ||
        desc->natts != n + 1 || desc->attrs[n].atttypid != INT8OID ||
        strcmp(NameStr(desc->attrs[n].attname), "_row_id") != 0 ||
        !input || !input->setOperations || !IsA(input->setOperations, SetOperationStmt) ||
        ((SetOperationStmt*)input->setOperations)->op != SETOP_UNION ||
        !((SetOperationStmt*)input->setOperations)->all)
        InvalidViewPlan("inner view lost its UNION ALL or row identity");
    ListCell* cell = NULL;
    int att = 0;
    foreach (cell, rule->targetList) {
        TargetEntry* tle = (TargetEntry*)lfirst(cell);
        Var* var = (Var*)tle->expr;
        ++att;
        if (!IsA(var, Var) || (Index)var->varno != source || var->varattno != att ||
            var->varlevelsup || tle->resjunk || tle->resno != att ||
            strcmp(NameStr(desc->attrs[att - 1].attname), NameStr(view->rd_att->attrs[att - 1].attname)) != 0)
            InvalidViewPlan("unexpected target projection");
    }
    relation_close(rel, NoLock);
    return source;
}

/* Deliberately longer than a SQL identifier, and internal to the RTE.
 * Alias text alone must never authorize a write. */
static const char* const VIEW_ROW_MARKER =
    "*GV native write target identity / private attribute for single-row recheck*";

bool LakeViewScan(const RangeTblEntry* rte)
{
    if (!rte || rte->rtekind != RTE_SUBQUERY || rte->relkind != RELKIND_VIEW ||
        !rte->eref || !rte->eref->colnames)
        return false;
    Value* last = (Value*)llast(rte->eref->colnames);
    return last && IsA(last, String) && strcmp(strVal(last), VIEW_ROW_MARKER) == 0;
}

/* Append a private column only to the write target's copy of the public
 * rule. This preserves the exact public filters and OLD permission RTE.
 * Neither a second scan nor a join on non-unique business values is needed.
 * BindMembers validates both stored rules against the active generation. */
static Index ExpandTargetUnion(Query* query, Node* node, AttrNumber width)
{
    if (node && IsA(node, SetOperationStmt)) {
        SetOperationStmt* op = (SetOperationStmt*)node;
        if (op->op != SETOP_UNION || !op->all || list_length(op->colTypes) != width)
            InvalidViewPlan("expected a business UNION ALL");
        Index first = ExpandTargetUnion(query, op->larg, width);
        (void)ExpandTargetUnion(query, op->rarg, width);
        op->colTypes = lappend_oid(op->colTypes, INT8OID);
        op->colTypmods = lappend_int(op->colTypmods, -1);
        op->colCollations = lappend_oid(op->colCollations, InvalidOid);
        return first;
    }
    if (!node || !IsA(node, RangeTblRef))
        InvalidViewPlan("missing target branch");
    Index index = ((RangeTblRef*)node)->rtindex;
    RangeTblEntry* entry = rt_fetch(index, query->rtable);
    Query* arm = entry->subquery;
    if (entry->rtekind != RTE_SUBQUERY || !arm || list_length(arm->rtable) != 1 ||
        list_length(arm->targetList) != width || arm->setOperations ||
        arm->hasAggs || arm->groupClause || arm->distinctClause || arm->hasWindowFuncs)
        InvalidViewPlan("unexpected target branch");
    RangeTblEntry* source = rt_fetch(1, arm->rtable);
    AttrNumber key = source->rtekind == RTE_RELATION ? get_attnum(source->relid, "row_id") : InvalidAttrNumber;
    if (key <= 0 || get_atttype(source->relid, key) != INT8OID)
        InvalidViewPlan("missing branch row_id");
    source->selectedCols = bms_add_member(source->selectedCols, key - FirstLowInvalidHeapAttributeNumber);
    arm->targetList = lappend(arm->targetList, makeTargetEntry(
        (Expr*)makeVar(1, key, INT8OID, -1, InvalidOid, 0), width + 1, pstrdup(VIEW_ROW_MARKER), false));
    entry->eref->colnames = lappend(entry->eref->colnames, makeString(pstrdup(VIEW_ROW_MARKER)));
    return index;
}

void LakeViewExpand(Query* rule, Relation view, RangeTblEntry* input)
{
    AttrNumber id = RelationGetDescr(view)->natts + 1;
    Index source;
    if (view->trigdesc->numtriggers == 3) {
        source = ExpandTargetUnion(rule, rule->setOperations, id - 1);
    } else {
        source = CheckProjection(rule, view);
        RangeTblEntry* inner = rt_fetch(source, rule->rtable);
        inner->selectedCols = bms_add_member(inner->selectedCols, id - FirstLowInvalidHeapAttributeNumber);
    }
    Var* var = makeVar(source, id, INT8OID, -1, InvalidOid, 0);
    rule->targetList = lappend(rule->targetList,
        makeTargetEntry((Expr*)var, id, pstrdup(VIEW_ROW_MARKER), false));
    input->eref = (Alias*)copyObject(input->eref);
    input->eref->colnames = lappend(input->eref->colnames, makeString(pstrdup(VIEW_ROW_MARKER)));
}

/* Build OLD explicitly: a whole-row reference to the expanded input would
 * otherwise include the private identity in the public composite. */
void LakeViewJunk(Query* query, Relation view, Index input)
{
    TupleDesc desc = RelationGetDescr(view);
    if (query->hasModifyingCTE || list_length(query->resultRelations) != 1)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("GV writes require one target")));
    RowExpr* old = makeNode(RowExpr);
    old->row_typeid = view->rd_rel->reltype;
    old->row_format = COERCE_IMPLICIT_CAST;
    old->location = -1;
    for (int j = 0; j < desc->natts; ++j) {
        Form_pg_attribute col = &desc->attrs[j];
        old->args = lappend(old->args, makeVar(input, j + 1, col->atttypid,
            col->atttypmod, col->attcollation, 0));
    }
    Var* rowid = makeVar(input, desc->natts + 1, INT8OID, -1, InvalidOid, 0);
    int next = list_length(query->targetList) + 1;
    TargetEntry* key = makeTargetEntry((Expr*)rowid, next, pstrdup(LAKE_VIEW_ID), true);
    TargetEntry* before = makeTargetEntry((Expr*)old, next + 1, pstrdup(LAKE_VIEW_OLD), true);
    key->rtindex = before->rtindex = input;
    query->targetList = lappend(lappend(query->targetList, key), before);
}
