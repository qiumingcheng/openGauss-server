/*
 * Private Delta/Delete adapter for a GV double view. The statement holds the
 * public view lock across catalog validation, target reads, EPQ and writeback.
 * The adapter resolves logical row IDs to physical tuples. A snapshot file
 * offset, application key and the position of row_id in a tuple can all change.
 */
#include "postgres.h"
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
    ViewRange* ranges;
    int nranges;
    ViewBase delta;
    ViewBase deleted;
    int* columnMap;
    Datum* values;
    bool* nulls;
    bool guardedMap;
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

struct ViewHeap {
    LakeViewStore* store;
    CatalogIndexState indexes;
    Oid rowIndex;
    ItemPointerData lockedTid;
    MemoryContext context;
};

static void RetryUnindexedWrite()
{
    ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
        errmsg("concurrent change to an unindexed GV generation"),
        errhint("Retry the transaction or create a row_id B-tree for concurrent writes.")));
}

void ViewBase::Open(LakeViewStore* store)
{
    if (!RelationIsAstoreFormat(rel))
        InvalidViewStorage("unsupported internal table access method");
    access = (ViewHeap*)palloc0(sizeof(ViewHeap));
    access->store = store;
    access->context = CurrentMemoryContext;
    access->indexes = CatalogOpenIndexes(rel);
    for (int j = 0; j < access->indexes->ri_NumIndices; ++j) {
        Relation idx = access->indexes->ri_IndexRelationDescs[j];
        Form_pg_index spec = idx->rd_index;
        if (idx->rd_rel->relam != BTREE_AM_OID || !spec->indimmediate || spec->indisexclusion ||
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
    CatalogCloseIndexes(access->indexes);
}
