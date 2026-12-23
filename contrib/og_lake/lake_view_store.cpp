/*
 * Private Delta/Delete adapter for a GV double view. The statement holds the
 * public view lock across catalog validation, target reads, EPQ and writeback.
 * The adapter resolves logical row IDs to physical tuples. A snapshot file
 * offset, application key and the position of row_id in a tuple can all change.
 */
#include "postgres.h"
#include "../../integration/dstore/row_protocol.h"
namespace OgDstore {
extern void rowFresh(bool);
}
#include "knl/knl_variable.h"
#include "lake_view_store.h"
#include "lake_txn_private.h"
#include "lake_gv.h"
#include "access/genam.h"
#include "access/hash.h"
#include "access/heapam.h"
#include "access/og_lake.h"
#include "access/relscan.h"
#include "access/tableam.h"
#include "access/ustore/knl_uheap.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_depend.h"
#include "catalog/pg_index.h"
#include "catalog/pg_namespace.h"
#include "catalog/pg_rewrite.h"
#include "catalog/pg_type.h"
#include "commands/extension.h"
#include "commands/sec_rls_cmds.h"
#include "commands/sequence.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "rewrite/prs2lock.h"
#include "rewrite/rewriteHandler.h"
#include "storage/buf/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/shmem.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/jsonb.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"
#include "utils/sec_rls_utils.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

struct ViewRange {
    int64 first;
    int64 upper;
};

struct StagedFile {
    char* path;
    bool covered;
};

/* The executor and the cross-generation write rules never see a heap tuple
 * or TID. A GV port replaces these methods with its Table AM implementation,
 * including maintenance of all indexes and version checks for EPQ. */
struct ViewHeap;
struct ViewBase {
    Relation rel;
    AttrNumber key;
    ViewHeap* access;
    bool uniqueKey;

    void Open(LakeViewStore* store);
    void Close();
    void CheckFirstAllocation(int64 id);
    bool Contains(int64 id, Snapshot snap);
    bool LockLatest(int64 id, Snapshot fresh, TupleTableSlot* latest, bool* changed);
    void Write(Datum* values, bool* nulls, bool update);
    void Remove();
};

struct LakeViewStore {
    Relation view;
    Oid owner;
    Oid ns;
    Oid sequence;
    const char* uuid;
    bool parallelViews;    /* independent public and row-bearing UNION ALL rules */
    bool insertsOnly;
    Snapshot original;
    int64 suffix;
    bool frozen;
    int64 tableId;
    int64 snapshotId;
    int64 rowIdFloor;
    int64 allocationFloor;
    uint64 lockPrefix;
    ViewRange* ranges;
    int nranges;
    ViewBase delta;
    ViewBase deleted;
    int* columnMap;
    Datum* values;
    bool* nulls;
    bool locked;
    int64 lockedId;
    bool inDelta;
    bool guardedMap;
    Size mapBytes;
};

static void InvalidViewStorage(const char* reason)
{
    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        errmsg("invalid GV view storage: %s", reason)));
}

static AttrNumber Column(Relation rel, const char* name, Oid type)
{
    AttrNumber att = get_attnum(RelationGetRelid(rel), name);
    if (att <= 0 || RelationGetDescr(rel)->attrs[att - 1].atttypid != type)
        InvalidViewStorage(name);
    return att;
}

static Datum Field(Relation rel, Tuple tuple, const char* name, Oid type)
{
    bool absent = false;
    Datum d = tableam_tops_tuple_getattr(tuple, Column(rel, name, type), RelationGetDescr(rel), &absent);
    if (absent)
        InvalidViewStorage(name);
    return d;
}

static Relation ViewCatalog(LakeViewStore* store, const char* name)
{
    Oid ns = get_namespace_oid("lake_catalog", false);
    Oid relid = get_relname_relid(name, ns);
    if (!OidIsValid(relid) || getExtensionOfObject(RelationRelationId, relid) != get_extension_oid("og_lake_gv", false))
        InvalidViewStorage(name);
    Relation rel = relation_open(relid, AccessShareLock);
    if (rel->rd_rel->relkind != RELKIND_RELATION || rel->rd_rel->relowner != store->owner)
        InvalidViewStorage(name);
    return rel;
}

static void NameKeys(Relation view, Relation rel, ScanKey keys, const char* ns, const char* table)
{
    ScanKeyInit(keys, Column(rel, ns, TEXTOID), BTEqualStrategyNumber, F_TEXTEQ,
        CStringGetTextDatum(get_namespace_name(RelationGetNamespace(view))));
    ScanKeyInit(keys + 1, Column(rel, table, TEXTOID), BTEqualStrategyNumber, F_TEXTEQ,
        CStringGetTextDatum(RelationGetRelationName(view)));
    keys[0].sk_collation = keys[1].sk_collation = DEFAULT_COLLATION_OID;
}

/* table_info has a numeric PK and a separate UNIQUE(namespace, table_name).
 * Other catalogs use the name pair itself as a key or as a key prefix. */
static SysScanDesc CatalogScan(LakeViewStore* store, Relation rel, Snapshot snapshot,
    const char* field = "table_name")
{
    if (!RelationIsAstoreFormat(rel))
        InvalidViewStorage("unexpected catalog access method");
    ScanKeyData keys[2];
    if (field) {
        NameKeys(store->view, rel, keys, "namespace", field);
    } else {
        /* The snapshot directory uses (table_id, snapshot_id), not names. */
        ScanKeyInit(keys, Column(rel, "table_id", INT8OID), BTEqualStrategyNumber,
            F_INT8EQ, Int64GetDatum(store->tableId));
        ScanKeyInit(keys + 1, Column(rel, "snapshot_id", INT8OID), BTEqualStrategyNumber,
            F_INT8EQ, Int64GetDatum(store->snapshotId));
    }
    Oid index = InvalidOid;
    List* indexes = RelationGetIndexList(rel);
    ListCell* cell = NULL;
    foreach (cell, indexes) {
        Relation i = index_open(lfirst_oid(cell), AccessShareLock);
        Form_pg_index spec = i->rd_index;
        if (spec->indisvalid && spec->indisunique && spec->indnatts >= 2 &&
            spec->indkey.values[0] == keys[0].sk_attno && spec->indkey.values[1] == keys[1].sk_attno &&
            i->rd_rel->relam == BTREE_AM_OID && RelationGetIndexPredicate(i) == NIL)
            index = RelationGetRelid(i);
        index_close(i, AccessShareLock);
        if (OidIsValid(index))
            break;
    }
    list_free(indexes);
    if (!OidIsValid(index))
        InvalidViewStorage("missing catalog key");
    return systable_beginscan(rel, index, true, snapshot, 2, keys);
}

/* Check both versions: a waiter with a pre-cutover snapshot must never send
 * old candidates to a new generation after the view is replaced in place. */
static HeapTuple RegisteredRow(LakeViewStore* store, Relation rel, const char* field = "table_name")
{
    SysScanDesc scan = CatalogScan(store, rel, store->original, field);
    HeapTuple row = systable_getnext(scan);
    if (!row)
        InvalidViewStorage(RelationGetRelationName(rel));
    HeapTuple copy = heap_copytuple(row);
    if (systable_getnext(scan))
        InvalidViewStorage("duplicate table registration");
    systable_endscan(scan);
    scan = CatalogScan(store, rel, SnapshotSelf, field);
    row = systable_getnext(scan);
    if (!row || !ItemPointerEquals(&copy->t_self, &row->t_self))
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
            errmsg("GV lake view changed during snapshot acquisition")));
    systable_endscan(scan);
    return copy;
}

static void ReadRegistration(LakeViewStore* store)
{
    /* Same ownership rule as lake_catalog.gv_view_state. A schema with
     * grants to application roles is valid, but its owner must still match. */
    LockDatabaseObject(NamespaceRelationId, store->ns, 0, AccessShareLock);
    HeapTuple schema = SearchSysCache1(NAMESPACEOID, ObjectIdGetDatum(store->ns));
    if (!HeapTupleIsValid(schema) || ((Form_pg_namespace)GETSTRUCT(schema))->nspowner != store->owner)
        InvalidViewStorage("invalid namespace owner");
    ReleaseSysCache(schema);

    Relation rel = ViewCatalog(store, "table_info");
    HeapTuple row = RegisteredRow(store, rel);
    char* uuid = TextDatumGetCString(Field(rel, row, "table_uuid", TEXTOID));
    const char* triggerId = LakeViewTriggerId(store->view);
    if (!triggerId || strcmp(triggerId, uuid) != 0)
        InvalidViewStorage("table UUID mismatch");
    store->uuid = uuid;
    store->parallelViews = store->view->trigdesc->numtriggers == 3;
    if (DatumGetBool(Field(rel, row, "read_only", BOOLOID)))
        ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION), errmsg("GV table is read-only")));
    store->tableId = DatumGetInt64(Field(rel, row, "id", INT8OID));
    store->snapshotId = DatumGetInt64(Field(rel, row, "current_snapshot_id", INT8OID));
    heap_freetuple(row);
    relation_close(rel, AccessShareLock);

    rel = ViewCatalog(store, "lake_table_status");
    row = RegisteredRow(store, rel, "tablename");
    if (DatumGetBool(Field(rel, row, "is_deleted", BOOLOID)) ||
        strcmp(TextDatumGetCString(Field(rel, row, "owner", TEXTOID)), GetUserNameFromId(store->owner)) != 0)
        InvalidViewStorage("deleted table or invalid owner");
    heap_freetuple(row);
    relation_close(rel, AccessShareLock);

    rel = ViewCatalog(store, "table_flush_sequence");
    row = RegisteredRow(store, rel);
    store->suffix = DatumGetInt64(Field(rel, row, "current_suffix_n", INT8OID));
    store->rowIdFloor = DatumGetInt64(Field(rel, row, "next_row_id", INT8OID));
    if (store->suffix < 1 || store->snapshotId < 1 || store->rowIdFloor < 0 ||
        DatumGetInt64(Field(rel, row, "current_snapshot_id", INT8OID)) != store->snapshotId)
        InvalidViewStorage("inconsistent active generation or snapshot");
    heap_freetuple(row);
    relation_close(rel, AccessShareLock);
}

static void CheckPrivateAcl(int cache, HeapTuple tuple, int field, Oid owner, bool allowRead = false)
{
    if (!HeapTupleIsValid(tuple))
        InvalidViewStorage("missing physical catalog entry");
    bool absent = false;
    Datum value = SysCacheGetAttr(cache, tuple, field, &absent);
    if (!absent) {
        Acl* acl = DatumGetAclPCopy(value);
        for (int i = 0; i < ACL_NUM(acl); ++i) {
            const AclItem* entry = &ACL_DAT(acl)[i];
            /* A SELECT grant on Snap is allowed in GV. Never admit grant
             * options, DDL rights or any write access to the private stores. */
            if (entry->ai_grantee != owner && (ACLITEM_GET_RIGHTS(*entry) & ~(allowRead ? ACL_SELECT : 0)))
                ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    errmsg("GV internal object has non-owner grants")));
        }
        pfree(acl);
    }
    ReleaseSysCache(tuple);
}

/* The rewrite rule's relation dependencies are authoritative, including
 * references underneath NOT EXISTS. Names alone do not grant write access. */
static List* ViewDependencies(Relation view)
{
    if (!view->rd_rules || view->rd_rules->numLocks != 1 ||
        view->rd_rules->rules[0]->event != CMD_SELECT)
        InvalidViewStorage("unexpected view rules");
    Relation deps = heap_open(DependRelationId, AccessShareLock);
    ScanKeyData keys[2];
    ScanKeyInit(keys, Anum_pg_depend_classid, BTEqualStrategyNumber, F_OIDEQ,
        ObjectIdGetDatum(RewriteRelationId));
    ScanKeyInit(keys + 1, Anum_pg_depend_objid, BTEqualStrategyNumber, F_OIDEQ,
        ObjectIdGetDatum(view->rd_rules->rules[0]->ruleId));
    SysScanDesc scan = systable_beginscan(deps, DependDependerIndexId, true, NULL, 2, keys);
    List* refs = NIL;
    HeapTuple t;
    while ((t = systable_getnext(scan)) != NULL) {
        Form_pg_depend d = (Form_pg_depend)GETSTRUCT(t);
        if (d->refclassid == RelationRelationId && d->refobjid != RelationGetRelid(view))
            refs = list_append_unique_oid(refs, d->refobjid);
    }
    systable_endscan(scan);
    heap_close(deps, AccessShareLock);
    return refs;
}

static Relation OpenMember(LakeViewStore* store, const char* suffix, List* refs, char kind, LOCKMODE mode)
{
    char* name = kind == RELKIND_VIEW && store->parallelViews ?
        psprintf("lake_inner_%s", store->uuid) : psprintf("%s%s", RelationGetRelationName(store->view), suffix);
    Oid id = get_relname_relid(name, store->ns);
    if (strlen(name) >= NAMEDATALEN || !OidIsValid(id) || (refs && !list_member_oid(refs, id)))
        InvalidViewStorage(name);
    Relation rel = relation_open(id, mode);
    if ((rel->rd_rel->relkind != kind && !(kind == RELKIND_SEQUENCE && RELKIND_IS_SEQUENCE(rel->rd_rel->relkind))) ||
        rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT || rel->rd_rel->relowner != store->owner ||
        RelationGetNamespace(rel) != store->ns || strcmp(RelationGetRelationName(rel), name) != 0 ||
        rel->trigdesc || (kind != RELKIND_VIEW && rel->rd_rules) || rel->rd_rel->relhassubclass ||
        RelationHasRlspolicy(id) || RelationEnableRowSecurity(rel) || RelationForceRowSecurity(rel))
        InvalidViewStorage(name);
    bool allowRead = store->parallelViews && kind == RELKIND_FOREIGN_TABLE;
    CheckPrivateAcl(RELOID, SearchSysCache1(RELOID, ObjectIdGetDatum(id)),
        Anum_pg_class_relacl, store->owner, allowRead);
    if (kind == RELKIND_VIEW || kind == RELKIND_FOREIGN_TABLE) {
        for (int i = 1; i <= RelationGetDescr(rel)->natts; ++i)
            CheckPrivateAcl(ATTNUM, SearchSysCache2(ATTNUM, ObjectIdGetDatum(id), Int16GetDatum(i)),
                Anum_pg_attribute_attacl, store->owner, allowRead);
    }
    return rel;
}

/* Once per command, check the storage-independent shape and privileges. */
static ViewBase OpenBase(LakeViewStore* store, List* refs, bool deletion)
{
    ViewBase base = {};
    char* suffix = psprintf("%s" INT64_FORMAT, deletion ? "_del" : "_dt", store->suffix);
    Relation rel = OpenMember(store, suffix, refs, RELKIND_RELATION, RowExclusiveLock);
    TupleDesc desc = RelationGetDescr(rel);
    base.rel = rel;
    base.key = Column(rel, "row_id", INT8OID);
    if (RelationIsPartitioned(rel) || rel->rd_rel->relhasoids ||
        rel->rd_rel->relchecks || !desc->attrs[base.key - 1].attnotnull ||
        desc->natts != (deletion ? 1 : RelationGetDescr(store->view)->natts + 1) ||
        (desc->constr && desc->constr->has_generated_stored))
        InvalidViewStorage("unsupported internal Delta/Delete layout");
    for (int i = 1; i <= desc->natts; i++)
        CheckPrivateAcl(ATTNUM, SearchSysCache2(ATTNUM, ObjectIdGetDatum(RelationGetRelid(rel)),
            Int16GetDatum(i)), Anum_pg_attribute_attacl, store->owner);

    base.Open(store);
    return base;
}

static void MapPayload(LakeViewStore* store)
{
    TupleDesc source = RelationGetDescr(store->view);
    Relation delta = store->delta.rel;
    TupleDesc dest = RelationGetDescr(delta);
    store->values = (Datum*)palloc0(sizeof(Datum) * dest->natts);
    store->nulls = (bool*)palloc0(sizeof(bool) * dest->natts);
    store->columnMap = (int*)palloc(sizeof(int) * source->natts);
    for (int i = 0; i < source->natts; ++i) {
        Form_pg_attribute a = &source->attrs[i];
        AttrNumber n = Column(delta, NameStr(a->attname), a->atttypid);
        Form_pg_attribute b = &dest->attrs[n - 1];
        if (n == store->delta.key || a->attisdropped || b->attisdropped ||
            b->atttypmod != a->atttypmod || b->attcollation != a->attcollation)
            InvalidViewStorage("incompatible view and delta columns");
        store->columnMap[i] = n - 1;
    }
}

static bool IsFrozen(LakeViewStore* store)
{
    Relation rel = ViewCatalog(store, "flush_state");
    HeapTuple t = RegisteredRow(store, rel);
    if (DatumGetInt64(Field(rel, t, "snapshot_id", INT8OID)) != store->snapshotId)
        InvalidViewStorage("inconsistent publication state");
    char* status = TextDatumGetCString(Field(rel, t, "flush_status", TEXTOID));
    bool frozen = strcmp(status, "running") == 0;
    if (frozen ? (store->suffix < 2 ||
            strcmp(TextDatumGetCString(Field(rel, t, "stage", TEXTOID)), "freeze") != 0)
        : strcmp(status, "idle") != 0)
        InvalidViewStorage("inconsistent publication phase");
    heap_freetuple(t);
    relation_close(rel, AccessShareLock);
    return frozen;
}

/* A dependency set alone would accept a user-replaced view that swaps two
 * payload columns, hides rows or computes a different row ID. Recognize only
 * the projection and deletion masks emitted by gv_view_define. */
static void CheckSelect(Query* query)
{
    if (!query || query->commandType != CMD_SELECT || !query->jointree || query->cteList ||
        query->hasAggs || query->hasWindowFuncs || query->hasTargetSRFs || query->groupClause ||
        query->groupingSets || query->havingQual || query->distinctClause || query->sortClause ||
        query->limitOffset || query->limitCount || query->rowMarks || query->hasRowSecurity)
        InvalidViewStorage("unexpected inner view SELECT");
}

static bool RefersTo(Node* ref, int index)
{
    return ref && IsA(ref, RangeTblRef) && ((RangeTblRef*)ref)->rtindex == index;
}

static void CheckSource(Query* query, Oid expected)
{
    CheckSelect(query);
    if (query->setOperations || list_length(query->rtable) != 1 ||
        list_length(query->jointree->fromlist) != 1 || !RefersTo((Node*)linitial(query->jointree->fromlist), 1))
        InvalidViewStorage("unexpected inner view FROM");
    RangeTblEntry* rte = (RangeTblEntry*)linitial(query->rtable);
    if (rte->rtekind != RTE_RELATION || rte->relid != expected || rte->tablesample || rte->timecapsule ||
        rte->securityQuals || rte->ispartrel)
        InvalidViewStorage("unexpected inner view source");
}

static bool IsSourceColumn(Node* node, AttrNumber att, Index levels)
{
    if (!node || !IsA(node, Var) || att <= 0)
        return false;
    Var* v = (Var*)node;
    return v->varno == 1 && v->varlevelsup == levels && v->varattno == att;
}

static void CheckMask(Node* node, Oid deletion, AttrNumber key)
{
    BoolExpr* neg = (BoolExpr*)node;
    if (!node || !IsA(node, BoolExpr) || neg->boolop != NOT_EXPR || list_length(neg->args) != 1 ||
        !IsA(linitial(neg->args), SubLink))
        InvalidViewStorage("expected NOT EXISTS deletion mask");
    SubLink* link = (SubLink*)linitial(neg->args);
    if (link->subLinkType != EXISTS_SUBLINK || !link->subselect || !IsA(link->subselect, Query))
        InvalidViewStorage("unexpected deletion subquery");
    Query* sub = (Query*)link->subselect;
    CheckSource(sub, deletion);
    OpExpr* eq = (OpExpr*)sub->jointree->quals;
    if (list_length(sub->targetList) != 1 || !IsA(((TargetEntry*)linitial(sub->targetList))->expr, Const) ||
        !eq || !IsA(eq, OpExpr) || get_opcode(eq->opno) != F_INT8EQ || list_length(eq->args) != 2 ||
        !IsSourceColumn((Node*)linitial(eq->args), get_attnum(deletion, "row_id"), 0) ||
        !IsSourceColumn((Node*)lsecond(eq->args), key, 1))
        InvalidViewStorage("unexpected deletion predicate");
}

static void CheckArm(Relation view, Query* query, bool withId, int index, Oid source, Oid mask = InvalidOid,
    Oid older = InvalidOid)
{
    RangeTblEntry* entry = (RangeTblEntry*)list_nth(query->rtable, index - 1);
    if (entry->rtekind != RTE_SUBQUERY)
        InvalidViewStorage("missing inner view branch");
    Query* arm = entry->subquery;
    CheckSource(arm, source);
    TupleDesc desc = RelationGetDescr(view);
    if (list_length(arm->targetList) != desc->natts + (withId ? 1 : 0))
        InvalidViewStorage("unexpected inner view width");
    int i = 0;
    ListCell* cell = NULL;
    foreach (cell, arm->targetList) {
        TargetEntry* target = (TargetEntry*)lfirst(cell);
        const char* name = i < desc->natts ? NameStr(desc->attrs[i].attname) : "row_id";
        if (target->resjunk || !IsSourceColumn((Node*)target->expr, get_attnum(source, name), 0))
            InvalidViewStorage("unexpected inner view projection");
        ++i;
    }
    Node* quals = arm->jointree->quals;
    AttrNumber key = get_attnum(source, "row_id");
    if (OidIsValid(older)) {
        BoolExpr* both = (BoolExpr*)quals;
        if (!quals || !IsA(quals, BoolExpr) || both->boolop != AND_EXPR || list_length(both->args) != 2)
            InvalidViewStorage("expected both deletion masks");
        CheckMask((Node*)linitial(both->args), mask, key);
        CheckMask((Node*)lsecond(both->args), older, key);
    } else if (OidIsValid(mask)) {
        CheckMask(quals, mask, key);
    } else if (quals)
        InvalidViewStorage("unexpected active Delta filter");
}

static Node* CheckUnion(Node* op, int right)
{
    SetOperationStmt* setop = (SetOperationStmt*)op;
    if (!op || !IsA(op, SetOperationStmt) || setop->op != SETOP_UNION || !setop->all ||
        !RefersTo(setop->rarg, right))
        InvalidViewStorage("expected a UNION ALL of GV generations");
    return setop->larg;
}

/* Validate the complete rule, not just its list of relations. A swapped
 * column or a missing deletion mask would otherwise modify the wrong rows. */
static void CheckReadRule(LakeViewStore* store, Relation ruleView, bool withId,
    Oid previousDelta, Oid snap, Oid older)
{
    Relation view = store->view;
    Query* query = get_view_query(ruleView);
    CheckSelect(query);
    int last = store->frozen ? 5 : 4; /* first two RTEs are OLD and NEW */
    int width = view->rd_att->natts + (withId ? 1 : 0);
    if (list_length(query->rtable) != last || query->jointree->quals || query->jointree->fromlist ||
        list_length(query->targetList) != width || ruleView->rd_att->natts != width)
        InvalidViewStorage("unexpected GV view shape");
    Node* first = CheckUnion(query->setOperations, last);
    if (!RefersTo(store->frozen ? CheckUnion(first, 4) : first, 3))
        InvalidViewStorage("invalid GV input order");
    for (int i = 0; i < width; ++i) {
        Form_pg_attribute col = &ruleView->rd_att->attrs[i];
        if (i == view->rd_att->natts) {
            if (strcmp(NameStr(col->attname), "_row_id") != 0 || col->atttypid != INT8OID)
                InvalidViewStorage("missing private row identity");
        } else {
            Form_pg_attribute business = &view->rd_att->attrs[i];
            if (strcmp(NameStr(col->attname), NameStr(business->attname)) != 0 ||
                col->atttypid != business->atttypid || col->atttypmod != business->atttypmod ||
                col->attcollation != business->attcollation)
                InvalidViewStorage("inconsistent public and private columns");
        }
    }
    Oid deletion = RelationGetRelid(store->deleted.rel);
    CheckArm(view, query, withId, 3, RelationGetRelid(store->delta.rel));
    if (store->frozen)
        CheckArm(view, query, withId, 4, previousDelta, deletion);
    CheckArm(view, query, withId, last, snap, deletion, older);
}

static void BindMembers(LakeViewStore* store)
{
    bool frozen = IsFrozen(store);
    store->frozen = frozen;
    List* direct = ViewDependencies(store->view);
    if (list_length(direct) != (store->parallelViews ? (frozen ? 5 : 3) : 1))
        InvalidViewStorage("unexpected public view dependencies");
    Relation inner = OpenMember(store, "_inner", store->parallelViews ? NIL : direct, RELKIND_VIEW, AccessShareLock);
    List* refs = ViewDependencies(inner);
    if (list_length(refs) != (frozen ? 5 : 3))
        InvalidViewStorage("unexpected private view dependencies");
    if (store->parallelViews) {
        ListCell* cell = NULL;
        foreach (cell, refs) {
            if (!list_member_oid(direct, lfirst_oid(cell)))
                InvalidViewStorage("public and private views reference different generations");
        }
    }
    store->delta = OpenBase(store, refs, false);
    store->deleted = OpenBase(store, refs, true);
    Oid previousDelta = InvalidOid;
    Oid older = InvalidOid;
    if (frozen) {
        Relation old = OpenMember(store, psprintf("_dt" INT64_FORMAT, store->suffix - 1), refs,
            RELKIND_RELATION, AccessShareLock);
        previousDelta = RelationGetRelid(old);
        relation_close(old, NoLock);
        old = OpenMember(store, psprintf("_del" INT64_FORMAT, store->suffix - 1), refs,
            RELKIND_RELATION, AccessShareLock);
        older = RelationGetRelid(old);
        relation_close(old, NoLock);
    }
    /* A GV generation number is not an Iceberg snapshot ID. Check the
     * actual view dependency against the current snapshot's local binding. */
    int64 generation = frozen ? store->suffix - 1 : store->suffix;
    Relation snap = OpenMember(store, psprintf("_snap" INT64_FORMAT, generation), refs,
        RELKIND_FOREIGN_TABLE, AccessShareLock);
    Relation snapshots = ViewCatalog(store, "snapshot");
    HeapTuple current = RegisteredRow(store, snapshots, NULL);
    bool absent = false;
    Datum summary = tableam_tops_tuple_getattr(current, Column(snapshots, "summary", JSONBOID),
        RelationGetDescr(snapshots), &absent);
    char* binding = psprintf("{\"relation_oid\":%u}", RelationGetRelid(snap));
    Datum expected = DirectFunctionCall1(jsonb_in, CStringGetDatum(binding));
    /* A local publisher can record an OID, but it is not a GV requirement.
     * When present it must agree with both rules, even in the new layout. */
    bool hasOid = !absent &&
        DatumGetBool(DirectFunctionCall2(jsonb_exists, summary, CStringGetTextDatum("relation_oid")));
    if (!LakeIsNativeForeignRelation(snap) || (!store->parallelViews && !hasOid) ||
        (hasOid && !DatumGetBool(DirectFunctionCall2(jsonb_contains, summary, expected))))
        InvalidViewStorage("unexpected Snap foreign table for current snapshot");
    heap_freetuple(current);
    relation_close(snapshots, AccessShareLock);
    CheckReadRule(store, inner, true, previousDelta, RelationGetRelid(snap), older);
    if (store->parallelViews)
        CheckReadRule(store, store->view, false, previousDelta, RelationGetRelid(snap), older);
    relation_close(snap, NoLock);
    relation_close(inner, NoLock);
    Relation sequence = OpenMember(store, "_row_id_seq", NIL, RELKIND_SEQUENCE, AccessShareLock);
    store->sequence = RelationGetRelid(sequence);
    relation_close(sequence, NoLock);
    MapPayload(store);
}

static void ImportConflict()
{
    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        errmsg("GV row belongs to an unfinished file import"), errhint("Complete the import first.")));
}

static int CompareFirst(const void* a, const void* b)
{
    const ViewRange* left = (const ViewRange*)a;
    const ViewRange* right = (const ViewRange*)b;
    return left->first < right->first ? -1 : (left->first > right->first ? 1 : 0);
}

static int ComparePath(const void* a, const void* b)
{
    return strcmp(((const StagedFile*)a)->path, ((const StagedFile*)b)->path);
}

/* Read the facts once even if a batch import contains many files. */
static void MatchImportRanges(LakeViewStore* store, Snapshot snap, StagedFile* files, int count)
{
    qsort(files, count, sizeof(StagedFile), ComparePath);
    Relation facts = ViewCatalog(store, "_row_range_facts");
    ScanKeyData keys[2];
    NameKeys(store->view, facts, keys, "ns", "table_name");
    TableScanDesc scan = tableam_scan_begin(facts, snap, 2, keys);
    AttrNumber endAtt = Column(facts, "end_snapshot", INT8OID);
    int capacity = 0;
    Tuple t;
    while ((t = tableam_scan_getnexttuple(scan, ForwardScanDirection)) != NULL) {
        CHECK_FOR_INTERRUPTS();
        bool absent = false;
        Datum end = tableam_tops_tuple_getattr(t, endAtt, RelationGetDescr(facts), &absent);
        if (!absent && DatumGetInt64(end) <= store->snapshotId)
            continue;
        StagedFile key = {TextDatumGetCString(Field(facts, t, "file_path", TEXTOID)), false};
        StagedFile* file = (StagedFile*)bsearch(&key, files, count, sizeof(StagedFile), ComparePath);
        pfree(key.path);
        if (!file)
            continue;
        file->covered = true;
        if (capacity == store->nranges) {
            capacity = capacity ? capacity * 2 : 8;
            Size bytes = mul_size(sizeof(ViewRange), capacity);
            store->ranges = (ViewRange*)(store->ranges ? repalloc(store->ranges, bytes) : palloc(bytes));
        }
        ViewRange* r = &store->ranges[store->nranges++];
        r->first = DatumGetInt64(Field(facts, t, "first_row_id", INT8OID));
        r->upper = DatumGetInt64(Field(facts, t, "row_upper", INT8OID));
    }
    tableam_scan_end(scan);
    relation_close(facts, AccessShareLock);
}

/* Under the shared import lock a staged file's ranges cannot change. Only
 * read facts when an import is pending. Unknown ranges must fail closed. */
static void LoadImportRanges(LakeViewStore* store)
{
    Snapshot snap = RegisterSnapshot(GetLatestSnapshot());
    Relation staging = ViewCatalog(store, "_file_staging");
    SysScanDesc pending = CatalogScan(store, staging, snap);
    HeapTuple file;
    StagedFile* files = NULL;
    int count = 0;
    int capacity = 0;
    while ((file = systable_getnext(pending)) != NULL) {
        CHECK_FOR_INTERRUPTS();
        if (capacity == count) {
            capacity = capacity ? capacity * 2 : 8;
            Size bytes = mul_size(sizeof(StagedFile), capacity);
            files = (StagedFile*)(files ? repalloc(files, bytes) : palloc(bytes));
        }
        files[count].path = TextDatumGetCString(Field(staging, file, "file_path", TEXTOID));
        files[count++].covered = false;
    }
    systable_endscan(pending);
    relation_close(staging, AccessShareLock);
    if (count)
        MatchImportRanges(store, snap, files, count);
    UnregisterSnapshot(snap);
    if (!count)
        return;
    for (int i = 0; i < count; i++) {
        if (!files[i].covered)
            ImportConflict();
        pfree(files[i].path);
    }
    pfree(files);
    qsort(store->ranges, store->nranges, sizeof(ViewRange), CompareFirst);
    for (int i = 1; i < store->nranges; i++)
        store->ranges[i].upper = Max(store->ranges[i].upper, store->ranges[i - 1].upper);
}

static void CheckRange(LakeViewStore* store, int64 id)
{
    if (id < 0)
        InvalidViewStorage("negative row_id");
    int left = 0;
    int right = store->nranges;
    while (left < right) {
        int mid = left + (right - left) / 2;
        if (store->ranges[mid].first <= id)
            left = mid + 1;
        else
            right = mid;
    }
    if (left && store->ranges[left - 1].upper > id)
        ImportConflict();
}

static int32 HashName(const char* name)
{
    return DatumGetInt32(DirectFunctionCall1Coll(hashtext, DEFAULT_COLLATION_OID, CStringGetTextDatum(name)));
}

LakeViewStore* LakeViewStoreOpen(Relation view, MemoryContext parent, bool insertsOnly)
{
    MemoryContext old = MemoryContextSwitchTo(parent);
    LakeViewStore* store = (LakeViewStore*)palloc0(sizeof(LakeViewStore));
    store->view = view;
    store->insertsOnly = insertsOnly;
    store->ns = RelationGetNamespace(view);
    store->owner = view->rd_rel->relowner;
    store->original = RegisterSnapshot(GetActiveSnapshot());
    ReadRegistration(store);
    const char* name = RelationGetRelationName(view);
    char* qualified = psprintf("%s.%s", get_namespace_name(store->ns), name);
    store->lockPrefix = (uint64)(uint32)HashName(qualified) << 32;
    /* Follow the importer's order: public view, allocation lock, sequence. */
    DirectFunctionCall1(pg_advisory_xact_lock_shared_int8, Int64GetDatum((int64)HashName(name)));
    BindMembers(store);
    LoadImportRanges(store);
    MemoryContextSwitchTo(old);
    return store;
}

void LakeViewStoreClose(LakeViewStore* store)
{
    if (!store)
        return;
    store->deleted.Close();
    store->delta.Close();
    relation_close(store->deleted.rel, NoLock);
    relation_close(store->delta.rel, NoLock);
    UnregisterSnapshot(store->original);
}

/* Maintenance only. The public view remains locked until publication. Build
 * the cursor from validated members, never from caller-supplied SQL. This
 * streams frozen rows through the existing file writer instead of retaining
 * one journal entry per candidate in the foreground transaction. */
static int64 StageViewSnapshot(Oid host)
{
    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("GV publication requires an administrator")));
    /* The publisher already owns the DDL lock. A standalone call would
     * commit an orphan candidate without advancing the public snapshot. */
    if (!CheckLockRelationOid(host, AccessExclusiveLock))
        InvalidViewStorage("use lake_catalog.publish_view_table to stage and publish together");
    if (IsTransactionBlock() || IsSubTransaction() || !LakeTxnStreamReadEligible())
        return -1;
    LakeRequireAccessPolicy();
    LakeCheckMaskingAdmission();
    Relation view = relation_open(host, AccessExclusiveLock);
    if (view->rd_rel->relkind != RELKIND_VIEW || view->rd_rel->relowner != GetUserId())
        InvalidViewStorage("unexpected publication target");
    LakeViewStore* store = LakeViewStoreOpen(view, CurrentMemoryContext);
    if (!store->frozen)
        InvalidViewStorage("publication requires frozen data");
    Relation dest = OpenMember(store, psprintf("_snap" INT64_FORMAT, store->suffix), NIL,
        RELKIND_FOREIGN_TABLE, AccessExclusiveLock);
    Oid target = RelationGetRelid(dest);
    if (!LakeIsNativeForeignRelation(dest) || LakeGvHost(target))
        InvalidViewStorage("invalid snapshot candidate");

    const char* schema = get_namespace_name(store->ns);
    const char* base = RelationGetRelationName(view);
    int64 previous = store->suffix - 1;
    char* dt = quote_qualified_identifier(schema, psprintf("%s_dt" INT64_FORMAT, base, previous));
    char* del = quote_qualified_identifier(schema, psprintf("%s_del" INT64_FORMAT, base, previous));
    char* snap = quote_qualified_identifier(schema, psprintf("%s_snap" INT64_FORMAT, base, previous));
    StringInfoData payload;
    initStringInfo(&payload);
    for (int i = 0; i < view->rd_att->natts; ++i)
        appendStringInfo(&payload, "%s,", quote_identifier(NameStr(view->rd_att->attrs[i].attname)));
    char* query = psprintf("SELECT %srow_id FROM ONLY %s UNION ALL SELECT %srow_id FROM %s s "
        "WHERE NOT EXISTS (SELECT 1 FROM ONLY %s d WHERE d.row_id=s.row_id) ORDER BY row_id",
        payload.data, dt, payload.data, snap, del);
    Snapshot fresh = RegisterSnapshot(GetLatestSnapshot());
    LakeTxnTable* table = LakeTxnReadCurrentTable(target, fresh);
    UnregisterSnapshot(fresh);
    int64 rows = LakeStageGvInsert(table, query, PG_INT64_MAX);
    if (rows < 0)
        LakeTxnReleaseReadView(table);
    relation_close(dest, NoLock);
    LakeViewStoreClose(store);
    relation_close(view, NoLock);
    return rows;
}

extern "C" Datum og_lake_gv_stage_view(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(og_lake_gv_stage_view);
Datum og_lake_gv_stage_view(PG_FUNCTION_ARGS)
{
    int scope = LakeEnterFastValidationScope();
    int64 rows = -1;
    PG_TRY();
    {
        rows = StageViewSnapshot(PG_GETARG_OID(0));
    }
    PG_CATCH();
    {
        LakeLeaveFastValidationScope(scope);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LakeLeaveFastValidationScope(scope);
    if (rows < 0)
        PG_RETURN_NULL();
    PG_RETURN_INT64(rows);
}

/* Local row storage. An unindexed generation needs a stable
 * per-statement directory. Keep only the physical locator, never the payload. */
struct ViewLocator {
    int64 id;
    ItemPointerData tid;
};

struct ViewDirectory {
    ViewLocator* rows;
    Size count;
    bool built;
    CommandId command;
};

struct ViewHeap {
    LakeViewStore* store;
    CatalogIndexState indexes;
    EState* indexState;
    TupleTableSlot* indexSlot;
    Oid rowIndex;
    ItemPointerData lockedTid;
    MemoryContext context;
    ViewDirectory current;
    ViewDirectory original;
    void* scratch;

    /* Both heap_fetch and UHeapLockTuple require caller-owned row storage.
     * The copy returned by Probe outlives reuse of this page-sized buffer. */
    void* Scratch()
    {
        if (!scratch)
            scratch = MemoryContextAlloc(context, BLCKSZ);
        return scratch;
    }
};

static void RetryUnindexedWrite()
{
    ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
        errmsg("concurrent change to an unindexed GV generation"),
        errhint("Retry the transaction or create a row_id B-tree for concurrent writes.")));
}

void ViewBase::Open(LakeViewStore* store)
{
    bool undo = RelationIsUstoreFormat(rel);
    if (!RelationIsAstoreFormat(rel) && !undo)
        InvalidViewStorage("unsupported internal table access method");
    access = (ViewHeap*)palloc0(sizeof(ViewHeap));
    access->store = store;
    access->context = CurrentMemoryContext;
    access->indexes = CatalogOpenIndexes(rel);
    for (int j = 0; j < access->indexes->ri_NumIndices; ++j) {
        Relation idx = access->indexes->ri_IndexRelationDescs[j];
        Form_pg_index spec = idx->rd_index;
        if (idx->rd_rel->relam != (undo ? UBTREE_AM_OID : BTREE_AM_OID) ||
            !spec->indimmediate || spec->indisexclusion ||
            RelationGetIndexExpressions(idx) != NIL || RelationGetIndexPredicate(idx) != NIL)
            InvalidViewStorage("unsupported internal index definition");
        if (spec->indisready && spec->indisvalid && spec->indnatts == 1 &&
            spec->indkey.values[0] == key && !uniqueKey) {
            access->rowIndex = RelationGetRelid(idx);
            uniqueKey = spec->indisunique;
        }
    }
    if (!store->parallelViews && !uniqueKey)
        InvalidViewStorage("missing unique row_id index");
    /* UBTree needs the executor's old/new index maintenance, including
     * in-place updates. Reuse its state for the entire statement. */
    if (undo && access->indexes->ri_NumIndices > 0) {
        access->indexState = CreateExecutorState();
        access->indexState->es_result_relations = access->indexes;
        access->indexState->es_result_relation_info = access->indexes;
        access->indexState->es_num_result_relations = 1;
        access->indexSlot = MakeSingleTupleTableSlot(RelationGetDescr(rel), false, rel->rd_tam_ops);
    }
    if (!OidIsValid(access->rowIndex) && !store->insertsOnly) {
        /* A mapped TID (or a missing key) must not go stale on lock waits.
         * Take this before any row lock and keep it through transaction end.
         * Never wait on upgrades, or on advisory keys held by a trigger that
         * could be waiting to write this table. */
        if (!ConditionalLockRelation(rel, ShareRowExclusiveLock))
            RetryUnindexedWrite();
        store->guardedMap = true;
    }
}

void ViewBase::Close()
{
    if (access->indexState) {
        ExecDropSingleTupleTableSlot(access->indexSlot);
        FreeExecutorState(access->indexState);
    }
    CatalogCloseIndexes(access->indexes);
}

/* The generated sequence has CACHE 1 and is strictly increasing. Check the
 * entire new allocation range with one lower-bound probe per command. A
 * table without an index needs at most one streaming scan, not a directory. */
void ViewBase::CheckFirstAllocation(int64 id)
{
    if (uniqueKey)
        return;
    bool overlaps = false;
    if (RelationIsUstoreFormat(rel) && !OidIsValid(access->rowIndex)) {
        /* UHeap sequential scans do not evaluate scan keys. */
        TableScanDesc scan = tableam_scan_begin(rel, access->store->original, 0, NULL);
        Tuple row;
        while ((row = tableam_scan_getnexttuple(scan, ForwardScanDirection)) != NULL) {
            CHECK_FOR_INTERRUPTS();
            bool absent = false;
            int64 value = DatumGetInt64(tableam_tops_tuple_getattr(row, key, RelationGetDescr(rel), &absent));
            if (absent || value >= id) {
                overlaps = true;
                break;
            }
        }
        tableam_scan_end(scan);
    } else {
        ScanKeyData lower;
        ScanKeyInit(&lower, key, BTGreaterEqualStrategyNumber, F_INT8GE, Int64GetDatum(id));
        SysScanDesc scan = systable_beginscan(rel, access->rowIndex, OidIsValid(access->rowIndex),
            access->store->original, 1, &lower);
        if (RelationIsUstoreFormat(rel) && !scan->irel)
            InvalidViewStorage("row_id index unavailable during allocation");
        Tuple row = systable_getnext(scan);
        overlaps = row != NULL;
        if (overlaps && RelationIsUstoreFormat(rel))
            UHeapFreeTuple(row);
        systable_endscan(scan);
    }
    if (overlaps)
        ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
            errmsg("GV row_id sequence overlaps an existing Delta row")));
}

static int CompareLocator(const void* left, const void* right)
{
    int64 a = ((const ViewLocator*)left)->id;
    int64 b = ((const ViewLocator*)right)->id;
    return a < b ? -1 : a > b ? 1 : 0;
}

/* At most one scan per required snapshot. The original snapshot distinguishes
 * a deleted Delta row from an immutable row.
 * The combined directory allocation for both tables is bounded by work_mem. */
static void BuildDirectory(ViewBase* base, ViewDirectory* dir, Snapshot snap)
{
    ViewHeap* am = base->access;
    AutoContextSwitch context(am->context);
    Size limit = (Size)u_sess->attr.attr_memory.work_mem * 1024;
    Size capacity = 0;
    TableScanDesc scan = tableam_scan_begin(base->rel, snap, 0, NULL);
    Tuple row;
    while ((row = tableam_scan_getnexttuple(scan, ForwardScanDirection)) != NULL) {
        if (dir->count == capacity) {
            CHECK_FOR_INTERRUPTS();
            Size used = am->store->mapBytes;
            Size available = used < limit ? (limit - used) / sizeof(ViewLocator) : 0;
            Size extra = Min(Max((Size)256, capacity), Min(available, MaxAllocSize / sizeof(ViewLocator) - capacity));
            if (!extra)
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    errmsg("GV row_id directory exceeds the memory limit"),
                    errhint("Create a row_id B-tree or increase work_mem.")));
            capacity += extra;
            Size bytes = capacity * sizeof(ViewLocator);
            dir->rows = (ViewLocator*)(dir->rows ? repalloc(dir->rows, bytes) : palloc(bytes));
            am->store->mapBytes += extra * sizeof(ViewLocator);
        }
        bool absent = false;
        int64 id = DatumGetInt64(tableam_tops_tuple_getattr(row, base->key, RelationGetDescr(base->rel), &absent));
        if (absent || id < 0)
            InvalidViewStorage("invalid row_id in unindexed generation");
        dir->rows[dir->count++] = {id, *tableam_tops_get_t_self(base->rel, row)};
    }
    tableam_scan_end(scan);
    if (dir->count > 1) {
        qsort(dir->rows, dir->count, sizeof(ViewLocator), CompareLocator);
        for (Size i = 1; i < dir->count; ++i) {
            if (dir->rows[i - 1].id == dir->rows[i].id)
                InvalidViewStorage("duplicate visible row_id");
        }
    }
    dir->command = snap->curcid;
    dir->built = true;
}

static ViewLocator* FindLocator(ViewBase* base, int64 id, Snapshot snap)
{
    ViewHeap* am = base->access;
    ViewDirectory* dir = snap == am->store->original ? &am->original : &am->current;
    if (!dir->built)
        BuildDirectory(base, dir, snap);
    /* The relation lock excludes other sessions, but not nested commands
     * in our own session. Never apply a stale negative lookup after one. */
    if (dir->command != snap->curcid)
        RetryUnindexedWrite();
    ViewLocator target = {};
    target.id = id;
    if (!dir->count)
        return NULL;
    return (ViewLocator*)bsearch(&target, dir->rows, dir->count, sizeof(ViewLocator), CompareLocator);
}

static Tuple CopyVersion(Relation rel, Tuple tuple, Buffer buffer, Snapshot original, bool* changed)
{
    if (changed) {
        if (rel->rd_node.spcNode == OgDstore::ROW_SPACE) {
            TransactionId xid = HeapTupleGetRawXmin((HeapTuple)tuple);
            *changed = !TransactionIdIsCurrentTransactionId(xid) &&
                       !CommittedXidVisibleInSnapshot(xid, original, InvalidBuffer);
            return heap_copytuple((HeapTuple)tuple);
        }
        /* This catches a concurrent rewrite even when values compare equal. */
        Assert(original && BufferIsValid(buffer));
        LockBuffer(buffer, BUFFER_LOCK_SHARE);
        *changed = !tableam_tuple_satisfies_snapshot(rel, (HeapTuple)tuple, original, buffer);
        LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
    }
    /* Keep the native tuple layout. Attribute offsets cached by UHeap
     * cannot be used to read a converted HeapTuple. */
    return tableam_tops_copy_tuple(tuple);
}

static Tuple FetchMappedRow(ViewBase* base, ItemPointer tid, Snapshot snap, bool* changed)
{
    ViewHeap* am = base->access;
    Buffer buffer = InvalidBuffer;
    Tuple result;
    if (RelationIsUstoreFormat(base->rel)) {
        UHeapTupleData row = {};
        row.ctid = *tid;
        row.disk_tuple = (UHeapDiskTuple)am->Scratch();
        if (!UHeapFetch(base->rel, snap, &row.ctid, &row, &buffer, false, false))
            RetryUnindexedWrite();
        result = CopyVersion(base->rel, &row, buffer, am->store->original, changed);
    } else {
        HeapTupleData row = {};
        row.tupTableType = HEAP_TUPLE;
        row.t_data = (HeapTupleHeader)am->Scratch();
        row.t_self = *tid;
        if (!heap_fetch(base->rel, snap, &row, &buffer, false, NULL))
            RetryUnindexedWrite();
        result = CopyVersion(base->rel, &row, buffer, am->store->original, changed);
    }
    if (BufferIsValid(buffer))
        ReleaseBuffer(buffer);
    return result;
}

/* Point probes never fall back to repeated scans or reopen Snap files. */
static Tuple Probe(ViewBase* base, int64 id, Snapshot snap, bool* changed = NULL)
{
    ViewHeap* am = base->access;
    if (!OidIsValid(am->rowIndex)) {
        ViewLocator* locator = FindLocator(base, id, snap);
        if (!locator)
            return NULL;
        Tuple result = FetchMappedRow(base, &locator->tid, snap, changed);
        bool absent = false;
        if (DatumGetInt64(tableam_tops_tuple_getattr(result, base->key, RelationGetDescr(base->rel), &absent)) != id || absent)
            RetryUnindexedWrite();
        return result;
    }
    ScanKeyData key;
    ScanKeyInit(&key, base->key, BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(id));
    SysScanDesc scan = systable_beginscan(base->rel, am->rowIndex, true, snap, 1, &key);
    if (!scan->irel)
        InvalidViewStorage("row_id index unavailable during lookup");
    Tuple tuple = systable_getnext(scan);
    Tuple result = tuple ? CopyVersion(base->rel, tuple, scan->iscan->xs_cbuf, am->store->original, changed) : NULL;
    if (tuple && RelationIsUstoreFormat(base->rel))
        UHeapFreeTuple(tuple);
    if (result && !base->uniqueKey && systable_getnext(scan))
        InvalidViewStorage("duplicate visible row_id");
    systable_endscan(scan);
    return result;
}

bool ViewBase::Contains(int64 id, Snapshot snap)
{
    if (!OidIsValid(access->rowIndex))
        return FindLocator(this, id, snap) != NULL;
    Tuple tuple = Probe(this, id, snap);
    if (!tuple)
        return false;
    tableam_tops_free_tuple(tuple);
    return true;
}

/* Both writable paths take the same transaction-scoped advisory lock before
 * inspecting the latest version. Lock the physical version until writeback. */
bool ViewBase::LockLatest(int64 id, Snapshot fresh, TupleTableSlot* latest, bool* changed)
{
    Tuple tuple = Probe(this, id, fresh, changed);
    if (!tuple)
        return false;
    ItemPointer tid = tableam_tops_get_t_self(rel, tuple);
    TM_FailureData failure = {};
    Buffer buffer = InvalidBuffer;
    LockWaitPolicy policy = access->store->guardedMap ? LockWaitSkip : LockWaitBlock;
    TM_Result result;
    if (RelationIsUstoreFormat(rel)) {
        /* UHeap only supports blocking and NOWAIT. Never wait with an
         * unindexed statement directory that can become stale. */
        UHeapTupleData target = {};
        target.ctid = *tid;
        target.disk_tuple = (UHeapDiskTuple)access->Scratch();
        result = tableam_tuple_lock(rel, &target, &buffer, GetCurrentCommandId(false), LockTupleExclusive,
            policy == LockWaitSkip ? LockWaitError : policy, &failure, false, false, false, fresh,
            tid, false);
    } else {
        HeapTupleData target = {};
        target.t_self = *tid;
        result = heap_lock_tuple(rel, &target, &buffer, GetCurrentCommandId(false),
            LockTupleExclusive, policy, false, &failure);
    }
    if (BufferIsValid(buffer))
        ReleaseBuffer(buffer);
    if (result == TM_WouldBlock)
        RetryUnindexedWrite();
    if (result != TM_Ok)
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
            errmsg("GV active row changed outside its logical row lock")));
    access->lockedTid = *tid;
    LakeViewStore* store = access->store;
    TupleDesc desc = RelationGetDescr(rel);
    ExecClearTuple(latest);
    tableam_tops_deform_tuple(tuple, desc, store->values, store->nulls);
    for (int i = 0; i < desc->natts - 1; ++i) {
        latest->tts_values[i] = store->values[store->columnMap[i]];
        latest->tts_isnull[i] = store->nulls[store->columnMap[i]];
    }
    ExecStoreVirtualTuple(latest);
    ExecMaterializeSlot(latest);
    tableam_tops_free_tuple(tuple);
    return true;
}

/* UHeap records old versions in undo. Use the same row and UBTree routines
 * as ModifyTable so a relocated row and an in-place update behave differently. */
static void WriteUstore(ViewBase* base, Datum* values, bool* nulls, bool update)
{
    Relation rel = base->rel;
    ViewHeap* am = base->access;
    Tuple row = tableam_tops_form_tuple(RelationGetDescr(rel), values, nulls, rel->rd_tam_ops);
    TupleTableSlot* old = NULL;
    Bitmapset* modified = NULL;
    bool maintain = true;
    if (update) {
        TM_FailureData failure = {};
        TM_Result rc = tableam_tuple_update(rel, NULL, &am->lockedTid, row, GetCurrentCommandId(true),
            InvalidSnapshot, GetActiveSnapshot(), true, am->indexState ? &old : NULL, &failure, &maintain, &modified);
        if (rc != TM_Ok)
            ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                errmsg("GV Delta row changed during UStore update")));
    } else {
        tableam_tuple_insert(rel, row, GetCurrentCommandId(true), 0, NULL);
    }
    if (am->indexState && maintain) {
        ExecStoreTuple(row, am->indexSlot, InvalidBuffer, false);
        if (update) {
            ExecIndexTuplesState state = {};
            state.estate = am->indexState;
            tableam_tops_exec_update_index_tuples(am->indexSlot, old, rel, NULL, row, &am->lockedTid,
                state, InvalidBktId, modified);
        } else {
            ExecInsertIndexTuples(am->indexSlot, tableam_tops_get_t_self(rel, row), am->indexState,
                NULL, NULL, InvalidBktId, NULL, NULL);
        }
        ExecClearTuple(am->indexSlot);
    }
    if (old)
        ExecDropSingleTupleTableSlot(old);
    bms_free(modified);
    tableam_tops_free_tuple(row);
}

void ViewBase::Write(Datum* values, bool* nulls, bool update)
{
    if (RelationIsUstoreFormat(rel)) {
        WriteUstore(this, values, nulls, update);
        return;
    }
    HeapTuple row = heap_form_tuple(RelationGetDescr(rel), values, nulls);
    if (update)
        simple_heap_update(rel, &access->lockedTid, row);
    else
        simple_heap_insert(rel, row);
    CatalogIndexInsert(access->indexes, row);
    heap_freetuple(row);
}

void ViewBase::Remove()
{
    if (!RelationIsUstoreFormat(rel)) {
        simple_heap_delete(rel, &access->lockedTid);
        return;
    }
    TupleTableSlot* old = NULL;
    TM_FailureData failure = {};
    TM_Result rc = tableam_tuple_delete(rel, &access->lockedTid, GetCurrentCommandId(true),
        InvalidSnapshot, GetActiveSnapshot(), true, access->indexState ? &old : NULL, &failure);
    if (rc != TM_Ok)
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
            errmsg("GV Delta row changed during UStore delete")));
    if (access->indexState) {
        ExecIndexTuplesState state = {};
        state.estate = access->indexState;
        tableam_tops_exec_delete_index_tuples(old, rel, NULL, &access->lockedTid, state, NULL);
    }
    if (old)
        ExecDropSingleTupleTableSlot(old);
}

bool LakeViewStoreLockLatest(LakeViewStore* store, int64 rowId, TupleTableSlot* scanned,
    TupleTableSlot* latest, bool* changed)
{
    store->locked = false;
    *changed = false;
    CheckRange(store, rowId);
    /* Same key as lake_catalog.lake_row_dml_lock_key. Only the lock uses
     * the low 32 bits. All version checks use the complete logical ID. */
    int64 key = (int64)(store->lockPrefix | (uint32)rowId);
    if (store->guardedMap) {
        if (!DatumGetBool(DirectFunctionCall1(pg_try_advisory_xact_lock_int8, Int64GetDatum(key))))
            RetryUnindexedWrite();
    } else {
        DirectFunctionCall1(pg_advisory_xact_lock_int8, Int64GetDatum(key));
    }
    Snapshot fresh = RegisterSnapshot(GetLatestSnapshot());
    bool nativeRows = store->delta.rel->rd_node.spcNode == OgDstore::ROW_SPACE;
    if (nativeRows)
        OgDstore::rowFresh(true);
    store->inDelta = store->delta.LockLatest(rowId, fresh, latest, changed);
    bool found = true;
    if (!store->inDelta) {
        /* A deleted active row leaves no tombstone. Distinguish that case
         * from a surviving immutable row using the original MVCC snapshot. */
        found = !store->deleted.Contains(rowId, fresh);
        if (nativeRows)
            OgDstore::rowFresh(false);
        found = found && !store->delta.Contains(rowId, store->original);
        if (found)
            ExecCopySlot(latest, scanned);
    }
    if (nativeRows)
        OgDstore::rowFresh(false);
    UnregisterSnapshot(fresh);
    store->locked = found;
    store->lockedId = rowId;
    return found;
}

/* Inspect the sequence once, when the statement actually needs a new ID.
 * An unlocked check of last_value would race with ordinary concurrent
 * nextval calls. Only the sequence configuration matters here. */
static void CheckSequenceDirection(Oid oid)
{
    Relation rel = relation_open(oid, AccessShareLock);
    GTM_UUID uuid;
    int128 start, increment, maximum, minimum, cache;
    bool cycle = false;
    char kind = RelationGetRelkind(rel);
    get_sequence_params(rel, &uuid, &start, &increment, &maximum, &minimum, &cache, &cycle,
        kind == RELKIND_LARGE_SEQUENCE || kind == RELKIND_LARGE_SEQUENCE_GSC);
    relation_close(rel, AccessShareLock);
    if (cycle || increment <= 0 || cache != 1)
        ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
            errmsg("GV row_id requires an increasing non-cycling sequence with CACHE 1")));
}

/* Do not evaluate any user expression under the sequence owner's identity. */
static int64 NextRowId(LakeViewStore* store)
{
    if (store->allocationFloor == 0)
        CheckSequenceDirection(store->sequence);
    Oid saved;
    int flags;
    GetUserIdAndSecContext(&saved, &flags);
    volatile int128 id = -1;
    PG_TRY();
    {
        SetUserIdAndSecContext(store->owner, flags | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
        id = nextval_internal(store->sequence);
        SetUserIdAndSecContext(saved, flags);
    }
    PG_CATCH();
    {
        SetUserIdAndSecContext(saved, flags);
        PG_RE_THROW();
    }
    PG_END_TRY();
    /* A generation's index cannot detect an accidental restart into Snap's IDs. */
    if (id < store->rowIdFloor || id >= PG_INT64_MAX)
        InvalidViewStorage("invalid row_id sequence value");
    /* Earlier inserts in this command are invisible to MVCC probes.
     * Gaps from other sessions are valid, repeats and reversals are not. */
    if (id < store->allocationFloor)
        ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION),
            errmsg("GV row_id sequence moved backwards within a statement")));
    if (store->allocationFloor == 0)
        store->delta.CheckFirstAllocation((int64)id);
    store->allocationFloor = (int64)id + 1;
    return (int64)id;
}

static void WriteDelta(LakeViewStore* store, TupleTableSlot* newrow, int64 id, bool update)
{
    TupleDesc desc = RelationGetDescr(store->delta.rel);
    if (TupIsNull(newrow) || newrow->tts_tupleDescriptor->natts < desc->natts - 1)
        InvalidViewStorage("incomplete write tuple");
    tableam_tslot_getallattrs(newrow);
    for (int i = 0; i < desc->natts - 1; ++i) {
        int pos = store->columnMap[i];
        store->values[pos] = newrow->tts_values[i];
        store->nulls[pos] = newrow->tts_isnull[i];
        if (store->nulls[pos] && desc->attrs[pos].attnotnull)
            ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION),
                errmsg("null value in column \"%s\" violates not-null constraint", NameStr(desc->attrs[pos].attname))));
    }
    store->values[store->delta.key - 1] = Int64GetDatum(id);
    store->nulls[store->delta.key - 1] = false;
    store->delta.Write(store->values, store->nulls, update);
}

void LakeViewStoreInsert(LakeViewStore* store, TupleTableSlot* newrow)
{
    int64 id = NextRowId(store);
    CheckRange(store, id);
    WriteDelta(store, newrow, id, false);
}

void LakeViewStoreModify(LakeViewStore* store, int64 rowId, TupleTableSlot* newrow)
{
    if (!store->locked || store->lockedId != rowId)
        InvalidViewStorage("write without a current target row lock");
    store->locked = false;
    if (store->inDelta) {
        if (newrow)
            WriteDelta(store, newrow, rowId, true);
        else
            store->delta.Remove();
        return;
    }
    /* Never commit between the tombstone and the replacement. */
    Datum id = Int64GetDatum(rowId);
    bool absent = false;
    store->deleted.Write(&id, &absent, false);
    if (newrow)
        WriteDelta(store, newrow, rowId, false);
}
