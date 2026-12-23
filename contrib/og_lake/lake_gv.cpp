/*
 * Native GV layout for registered, ordinary og_lake tables. Business ACLs and
 * the execution plan belong to the host. Only immutable, owner-checked OIDs
 * from the extension-owned binding can be used for physical access.
 */
#include "postgres.h"
#include "../../integration/dstore/row_protocol.h"
namespace OgDstore {
extern void rowFresh(bool);
}
#include "knl/knl_variable.h"
#include "lake_txn_private.h"
#include "lake_gv.h"
#include "lake_cost.h"
#include "lake_source_stats.h"
#include "lake_inline_reader.h"
#include "lake_row_lock.h"
#include "access/genam.h"
#include "storage/buf/bufmgr.h"
#include "access/heapam.h"
#include "access/tableam.h"
#include "access/og_lake.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/dependency.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_index.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/extension.h"
#include "commands/sequence.h"
#include "executor/executor.h"
#include "executor/spi.h"
#include "commands/sec_rls_cmds.h"
#include "utils/sec_rls_utils.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/rel_gs.h"
#include "utils/relcache.h"
#include "utils/snapmgr.h"
#include "utils/hsearch.h"

extern "C" Datum og_lake_gv_pending_uuid(PG_FUNCTION_ARGS);
extern "C" Datum og_lake_gv_stage_candidate(PG_FUNCTION_ARGS);
extern "C" Datum og_lake_gv_prepare_publish(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(og_lake_gv_prepare_publish);
PG_FUNCTION_INFO_V1(og_lake_gv_pending_uuid);
PG_FUNCTION_INFO_V1(og_lake_gv_stage_candidate);
extern "C" Datum og_lake_gv_lock_host(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(og_lake_gv_lock_host);

static void GvInvalid(const char* detail)
{
    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        errmsg("invalid GV lake table binding: %s", detail)));
}

bool LakeGvHost(Oid relid)
{
    if (!OidIsValid(relid) || get_rel_relkind(relid) != RELKIND_FOREIGN_TABLE)
        return false;
    ListCell* cell = NULL;
    List* options = GetForeignTable(relid)->options;
    foreach (cell, options) {
        DefElem* option = (DefElem*)lfirst(cell);
        if (strcmp(option->defname, "binding_mode") == 0)
            return strcmp(defGetString(option), "gv") == 0;
    }
    return false;
}

/* An OID alone is not proof of a pending lake object. Only this
 * transaction's active, writable GV host can supply a pre-commit UUID. */
Datum og_lake_gv_pending_uuid(PG_FUNCTION_ARGS)
{
    LakeInlineRequireAdministrator();
    Oid oid = PG_GETARG_OID(0);
    LakeTxnTable* table = LakeTxnFindCreatedTable(oid);
    if (table == NULL)
        PG_RETURN_NULL();
    LakeInlineBinding* b = table->binding;
    if (b->identity.kind != LAKE_TABLE_LOCAL || b->relation_oid != oid || b->read_only ||
        !LakeGvHost(oid) || GetForeignTable(oid)->serverid != b->server_oid || !b->table_uuid)
        GvInvalid("unexpected pending host");
    PG_RETURN_TEXT_P(cstring_to_text(b->table_uuid));
}

void LakeGvRejectUnsupported(Oid relid, const char* op)
{
    if (LakeGvHost(relid))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("%s is not available on GV lake hosts", op)));
}

static void GvLockMaintenance(Oid oid, LOCKMODE mode)
{
    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("GV maintenance requires an administrator")));
    Relation host = heap_open(oid, mode);
    if (!LakeIsNativeForeignRelation(host) || host->rd_rel->relowner != GetUserId())
        GvInvalid("maintenance requires an owned native lake relation");
    heap_close(host, NoLock);
}

Datum og_lake_gv_lock_host(PG_FUNCTION_ARGS)
{
    GvLockMaintenance(PG_GETARG_OID(0), AccessExclusiveLock);
    PG_RETURN_VOID();
}

Datum og_lake_gv_prepare_publish(PG_FUNCTION_ARGS)
{
    /* Serialize publishers while allowing reads and writes on the host.
     * The exclusive cutover lock is taken after the file scan. */
    GvLockMaintenance(PG_GETARG_OID(0), ShareUpdateExclusiveLock);
    PG_RETURN_VOID();
}

struct GvHeap {
    Relation rel;
    Oid index;
};

struct LakeGvState {
    LakeTxnTable* table;
    Snapshot snapshot;
    Oid owner;
    Oid ns;
    Oid sequence;
    int natts;
    GvHeap active;
    GvHeap deleted;
    GvHeap frozen;
    GvHeap oldDeleted;
    Relation snap;
    LakeSourceStats* stats;
    LakeTxnTable* fileTable;
    LakeInlineReader* fileReader;
    Datum* values;
    bool* nulls;
    int source;
    TableScanDesc scan;
    MemoryContext context;
    HTAB* masks[2];
    bool probe[2];
    ItemPointerData lockedTid;
    int64 lockedRow;
    bool locked;
};

static Datum GvAttr(Relation rel, HeapTuple tuple, const char* name, Oid type, bool optional = false)
{
    AttrNumber a = get_attnum(RelationGetRelid(rel), name);
    if (a <= 0 || RelationGetDescr(rel)->attrs[a-1].atttypid != type)
        GvInvalid(name);
    bool absent = false;
    Datum d = heap_getattr(tuple, a, RelationGetDescr(rel), &absent);
    if (absent && !optional)
        GvInvalid(name);
    return absent ? (Datum)0 : d;
}

static Relation GvInternal(Oid ns, const char* name, Oid owner)
{
    Oid oid = get_relname_relid(name, ns);
    Oid extension = get_extension_oid("og_lake_gv", true);
    if (!OidIsValid(oid) || !OidIsValid(extension))
        GvInvalid("install og_lake_gv before accessing GV tables");
    Relation rel = heap_open(oid, AccessShareLock);
    if (rel->rd_rel->relkind != RELKIND_RELATION || RelationIsUstoreFormat(rel) || rel->rd_rel->relowner != owner ||
        getExtensionOfObject(RelationRelationId, oid) != extension)
        GvInvalid(name);
    return rel;
}

static Oid GvIndex(Relation rel, AttrNumber key)
{
    List* indexes = RelationGetIndexList(rel);
    Oid selected = InvalidOid;
    ListCell* cell = NULL;
    foreach (cell, indexes) {
        Oid oid = lfirst_oid(cell);
        Relation idx = index_open(oid, AccessShareLock);
        Form_pg_index spec = idx->rd_index;
        if (spec->indisvalid && spec->indisready && spec->indisunique &&
            spec->indnatts == 1 && spec->indkey.values[0] == key &&
            idx->rd_rel->relam == BTREE_AM_OID && RelationGetIndexPredicate(idx) == NIL)
            selected = oid;
        index_close(idx, NoLock);
    }
    list_free(indexes);
    if (!OidIsValid(selected))
        GvInvalid("missing key index");
    return selected;
}

static HeapTuple GvLookup(Relation rel, Oid index, AttrNumber attno, Oid fn,
    Datum key, Snapshot snapshot)
{
    ScanKeyData k;
    ScanKeyInit(&k, attno, BTEqualStrategyNumber, fn, key);
    SysScanDesc scan = systable_beginscan(rel, index, true, snapshot, 1, &k);
    HeapTuple tuple = systable_getnext(scan);
    HeapTuple found = HeapTupleIsValid(tuple) ? heap_copytuple(tuple) : NULL;
    systable_endscan(scan);
    return found;
}

static Relation GvOpenRelation(LakeGvState* gv, Oid oid, char kind, LOCKMODE mode)
{
    Relation rel = relation_open(oid, mode);
    if (RelationGetNamespace(rel) != gv->ns || rel->rd_rel->relowner != gv->owner ||
        (rel->rd_rel->relkind != kind && !(kind == RELKIND_SEQUENCE && rel->rd_rel->relkind == RELKIND_SEQUENCE_GSC)) ||
        rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        rel->trigdesc != NULL || rel->rd_rules != NULL || rel->rd_rel->relhasoids)
        GvInvalid("physical object identity or kind changed");
    return rel;
}

/* Physical rows follow the host descriptor, with exactly one trailing bigint.
 * A delete relation contains only that last field. */
static void GvCheckColumns(LakeGvState* gv, Relation rel, bool deletion)
{
    TupleDesc desc = RelationGetDescr(rel);
    TupleDesc expected = gv->table->descriptor;
    int n = deletion ? 0 : gv->natts;
    if (desc->natts != n+1 || desc->attrs[n].atttypid != INT8OID || desc->attrs[n].attisdropped ||
        strcmp(NameStr(desc->attrs[n].attname), "row_id") != 0)
        GvInvalid("row_id is missing or misplaced");
    for (int i = 0; i < n; ++i) {
        Form_pg_attribute a = &expected->attrs[i];
        Form_pg_attribute b = &desc->attrs[i];
        if (a->attisdropped || b->attisdropped || a->atttypid != b->atttypid ||
            a->atttypmod != b->atttypmod || a->attcollation != b->attcollation ||
            strcmp(NameStr(a->attname), NameStr(b->attname)) != 0)
            GvInvalid("business column definition changed");
    }
}

static GvHeap GvOpenHeap(LakeGvState* gv, Oid id, bool deletion, bool writing)
{
    Relation rel = GvOpenRelation(gv, id, RELKIND_RELATION, writing ? RowExclusiveLock : AccessShareLock);
    if (RelationIsUstoreFormat(rel) || RelationIsPartitioned(rel))
        GvInvalid("GV requires local heap storage");
    List* indexes = RelationGetIndexList(rel);
    int count = list_length(indexes);
    list_free(indexes);
    if (count != 1)
        GvInvalid("expected only the row_id primary key");
    GvCheckColumns(gv, rel, deletion);
    GvHeap result = {rel, GvIndex(rel, RelationGetDescr(rel)->natts)};
    return result;
}

/* Validate the map under the host lock, even if the statement snapshot was
 * taken before a concurrent freeze or publish released that lock. */
static HeapTuple GvMap(Relation map, Oid host, Snapshot snapshot)
{
    Oid index = GvIndex(map, 1);
    HeapTuple visible = GvLookup(map, index, 1, F_OIDEQ, ObjectIdGetDatum(host), snapshot);
    HeapTuple current = GvLookup(map, index, 1, F_OIDEQ, ObjectIdGetDatum(host), SnapshotSelf);
    if (current == NULL && visible == NULL)
        GvInvalid("call lake_catalog.register_table on a committed GV host first");
    if (!visible || !current || !ItemPointerEquals(&visible->t_self, &current->t_self))
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
            errmsg("GV generation changed during snapshot acquisition"), errhint("Retry the transaction.")));
    heap_freetuple(current);
    return visible;
}

static int64 GvSnapshotNumber(Relation map, HeapTuple b)
{
    int64 gen = DatumGetInt64(GvAttr(map, b, "generation", INT8OID));
    bool frozen = OidIsValid(DatumGetObjectId(GvAttr(map, b, "frozen_oid", OIDOID, true)));
    if (gen <= (int64)frozen)
        GvInvalid("invalid generation number");
    return gen - (int64)frozen;
}

/* Only the planner sees this descriptor, never the execution-time binding.
 * Reuse the native page-density and TOAST model for each physical heap.
 * Metadata supplies Parquet sizes without opening the data files. */
double LakeGvEstimate(LakeInlineBinding* binding, Snapshot snapshot, LakeDeltaSize* delta)
{
    Oid host = binding->relation_oid;
    Relation relation = heap_open(host, AccessShareLock);
    Oid owner = relation->rd_rel->relowner;
    heap_close(relation, NoLock);
    Relation map = GvInternal(get_namespace_oid("og_lake_internal", false), "gv_binding", owner);
    HeapTuple b = GvMap(map, host, snapshot);
    int64 generation = GvSnapshotNumber(map, b);
    const char* keys[] = {"active_oid", "frozen_oid", "delete_oid", "frozen_delete_oid"};
    LakeDeltaSize masks = {};
    for (int i = 0; i < 4; ++i) {
        Oid oid = DatumGetObjectId(GvAttr(map, b, keys[i], OIDOID, i % 2 == 1));
        if (OidIsValid(oid)) {
            LakeInlineBinding carrier = {};
            carrier.inline_oid = oid;
            LakeMeasureDelta(&carrier, i < 2 ? delta : &masks);
        }
    }
    binding->inline_oid = DatumGetObjectId(GvAttr(map, b, keys[0], OIDOID));
    binding->inline_sources_loaded = false;
    heap_freetuple(b);
    heap_close(map, AccessShareLock);
    delta->heap_pages += masks.heap_pages;
    delta->io_cost += masks.io_cost + masks.estimated_rows * u_sess->attr.attr_sql.cpu_tuple_cost;
    if (generation == 1)
        return 0;
    Relation files = GvInternal(get_namespace_oid("lake_catalog", false), "datafile", owner);
    ScanKeyData key[2];
    ScanKeyInit(&key[0], get_attnum(RelationGetRelid(files), "table_uuid"),
        BTEqualStrategyNumber, F_TEXTEQ, CStringGetTextDatum(binding->table_uuid));
    ScanKeyInit(&key[1], get_attnum(RelationGetRelid(files), "snapshot_id"),
        BTEqualStrategyNumber, F_INT8EQ, Int64GetDatum(generation));
    key[0].sk_collation = DEFAULT_COLLATION_OID;
    Oid primary = RelationGetPrimaryKeyIndex(files);
    if (!OidIsValid(primary))
        GvInvalid("missing datafile index");
    SysScanDesc scan = systable_beginscan(files, primary, true, snapshot, 2, key);
    HeapTuple tuple;
    int capacity = 0;
    while ((tuple = systable_getnext(scan)) != NULL) {
        if (binding->file_count == capacity) {
            if (capacity >= 65536)
                GvInvalid("too many files in one generation");
            capacity = capacity ? capacity * 2 : 4;
            Size bytes = sizeof(LakeDataFile) * capacity;
            binding->files = (LakeDataFile*)(binding->files ? repalloc(binding->files, bytes) : palloc(bytes));
        }
        LakeDataFile* file = &binding->files[binding->file_count++];
        *file = LakeDataFile();
        file->file_id = binding->file_count;
        file->file_bytes = DatumGetInt64(GvAttr(files, tuple, "file_size_in_bytes", INT8OID));
        file->record_count = DatumGetInt64(GvAttr(files, tuple, "record_count", INT8OID));
        file->row_group_count = -1;
        file->row_id_start_null = true;
    }
    systable_endscan(scan);
    heap_close(files, AccessShareLock);
    return masks.estimated_rows;
}

/* These keys use the documented (namespace, table name) prefix. The
 * registry is an OID cache, not a substitute for GV's visibility flags. */
static HeapTuple GvByName(Relation rel, const char* field, Relation host, Snapshot snapshot)
{
    ScanKeyData key[2];
    Oid oid = RelationGetRelid(rel);
    ScanKeyInit(&key[0], get_attnum(oid, "namespace"), BTEqualStrategyNumber, F_TEXTEQ,
        CStringGetTextDatum(get_namespace_name(RelationGetNamespace(host))));
    ScanKeyInit(&key[1], get_attnum(oid, field), BTEqualStrategyNumber, F_TEXTEQ,
        CStringGetTextDatum(RelationGetRelationName(host)));
    key[0].sk_collation = key[1].sk_collation = DEFAULT_COLLATION_OID;
    Oid index = RelationGetPrimaryKeyIndex(rel);
    if (!OidIsValid(index))
        GvInvalid("missing namespace key");
    SysScanDesc scan = systable_beginscan(rel, index, true, snapshot, 2, key);
    HeapTuple tuple = systable_getnext(scan);
    HeapTuple found = HeapTupleIsValid(tuple) ? heap_copytuple(tuple) : NULL;
    systable_endscan(scan);
    return found;
}

static void GvCheckCatalog(LakeGvState* gv, Relation host, int64 tableId, int64 generation, int64 suffix, bool writing)
{
    Relation info = GvInternal(get_namespace_oid("lake_catalog", false), "table_info", gv->owner);
    HeapTuple tuple = GvLookup(info, GvIndex(info, 1), 1, F_INT8EQ, Int64GetDatum(tableId), gv->snapshot);
    if (tuple == NULL ||
        DatumGetInt64(GvAttr(info, tuple, "current_snapshot_id", INT8OID)) != generation ||
        strcmp(TextDatumGetCString(GvAttr(info, tuple, "table_uuid", TEXTOID)), gv->table->binding->table_uuid) != 0 ||
        strcmp(TextDatumGetCString(GvAttr(info, tuple, "table_name", TEXTOID)), RelationGetRelationName(host)) != 0 ||
        strcmp(TextDatumGetCString(GvAttr(info, tuple, "namespace", TEXTOID)), get_namespace_name(gv->ns)) != 0)
        GvInvalid("catalog identity mismatch");
    if (writing && DatumGetBool(GvAttr(info, tuple, "read_only", BOOLOID)))
        ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION), errmsg("GV table is read-only")));
    heap_freetuple(tuple);
    heap_close(info, AccessShareLock);

    Oid ns = get_namespace_oid("lake_catalog", false);
    Relation status = GvInternal(ns, "lake_table_status", gv->owner);
    tuple = GvByName(status, "tablename", host, gv->snapshot);
    if (!tuple || DatumGetBool(GvAttr(status, tuple, "is_deleted", BOOLOID)))
        GvInvalid("table is missing or marked deleted");
    heap_freetuple(tuple);
    heap_close(status, AccessShareLock);

    Relation seq = GvInternal(ns, "table_flush_sequence", gv->owner);
    tuple = GvByName(seq, "table_name", host, gv->snapshot);
    if (!tuple || DatumGetInt64(GvAttr(seq, tuple, "current_suffix_n", INT8OID)) != suffix ||
        DatumGetInt64(GvAttr(seq, tuple, "current_snapshot_id", INT8OID)) != generation)
        GvInvalid("inconsistent active generation or snapshot");
    heap_freetuple(tuple);
    heap_close(seq, AccessShareLock);

    Relation staging = GvInternal(ns, "_file_staging", gv->owner);
    if (GvByName(staging, "table_name", host, gv->snapshot))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("GV table has an unfinished file import"), errhint("Finish the import before accessing the table.")));
    heap_close(staging, AccessShareLock);
}

LakeGvState* LakeGvOpen(LakeTxnTable* table, bool writing, CommandId cid)
{
    LakeInlineBinding* binding = table->binding;
    if (binding->identity.kind != LAKE_TABLE_PERMANENT || binding->bound_snapshot_read ||
        binding->historical_read || table->stream_readonly ||
        binding->file_count != 0)
        GvInvalid("unsupported host storage or historical read");
    LakeGvState* gv = (LakeGvState*)palloc0(sizeof(LakeGvState));
    gv->context = CurrentMemoryContext;
    gv->table = table;
    gv->natts = table->descriptor->natts;
    gv->snapshot = LakeTxnBusinessSnapshot(table);
    Relation host = heap_open(binding->relation_oid, AccessShareLock);
    gv->owner = host->rd_rel->relowner;
    gv->ns = RelationGetNamespace(host);
    Relation map = GvInternal(get_namespace_oid("og_lake_internal", false), "gv_binding", gv->owner);
    HeapTuple b = GvMap(map, binding->relation_oid, gv->snapshot);
    int64 generation = GvSnapshotNumber(map, b);
    GvCheckCatalog(gv, host, DatumGetInt64(GvAttr(map, b, "table_id", INT8OID)), generation,
        DatumGetInt64(GvAttr(map, b, "generation", INT8OID)), writing);
    gv->active = GvOpenHeap(gv, DatumGetObjectId(GvAttr(map,b,"active_oid",OIDOID)), false, writing);
    gv->deleted = GvOpenHeap(gv, DatumGetObjectId(GvAttr(map,b,"delete_oid",OIDOID)), true, writing);
    Oid frozen = DatumGetObjectId(GvAttr(map,b,"frozen_oid",OIDOID,true));
    if (OidIsValid(frozen)) {
        gv->frozen = GvOpenHeap(gv, frozen, false, false);
        gv->oldDeleted = GvOpenHeap(gv, DatumGetObjectId(GvAttr(map,b,"frozen_delete_oid",OIDOID)), true, false);
    }
    gv->snap = GvOpenRelation(gv, DatumGetObjectId(GvAttr(map,b,"snap_oid",OIDOID)),
        RELKIND_FOREIGN_TABLE, AccessShareLock);
    if (!LakeIsNativeForeignRelation(gv->snap) || LakeGvHost(RelationGetRelid(gv->snap)) ||
        GetForeignTable(RelationGetRelid(gv->snap))->serverid != binding->server_oid)
        GvInvalid("unexpected snapshot relation");
    GvCheckColumns(gv, gv->snap, false);
    gv->sequence = DatumGetObjectId(GvAttr(map,b,"sequence_oid",OIDOID));
    if (writing) {
        Relation seq = GvOpenRelation(gv, gv->sequence, RELKIND_SEQUENCE, AccessShareLock);
        relation_close(seq, NoLock);
    }
    heap_freetuple(b);
    heap_close(map, AccessShareLock);
    heap_close(host, AccessShareLock);
    /* The first snapshot is empty by construction. */
    if (!writing && generation > 1) {
        gv->fileTable = LakeTxnReadCurrentTable(RelationGetRelid(gv->snap), gv->snapshot);
        gv->fileReader = LakeInlineReaderOpen(gv->fileTable, cid);
    }
    gv->values = (Datum*)palloc0(sizeof(Datum)*(gv->natts+1));
    gv->nulls = (bool*)palloc0(sizeof(bool)*(gv->natts+1));
    return gv;
}

static void GvEndScan(LakeGvState* gv)
{
    if (gv->scan != NULL) {
        heap_endscan(gv->scan);
        gv->scan = NULL;
    }
}

void LakeGvClose(LakeGvState* gv)
{
    if (!gv)
        return;
    GvEndScan(gv);
    if (gv->fileReader != NULL)
        LakeInlineReaderClose(gv->fileReader);
    if (gv->fileTable != NULL)
        LakeTxnReleaseReadView(gv->fileTable);
    Relation relations[] = {gv->active.rel, gv->deleted.rel, gv->frozen.rel, gv->oldDeleted.rel, gv->snap};
    for (unsigned i = 0; i < lengthof(relations); i++) {
        if (relations[i] != NULL)
            relation_close(relations[i], NoLock);
    }
    for (int i = 0; i < 2; ++i) {
        if (gv->masks[i])
            hash_destroy(gv->masks[i]);
    }
}

void LakeGvRescan(LakeGvState* gv)
{
    GvEndScan(gv);
    gv->source = 0;
    if (gv->fileReader)
        LakeInlineReaderReScan(gv->fileReader);
}

static bool GvHasDelete(GvHeap deletion, int64 id, Snapshot snapshot)
{
    HeapTuple tuple = GvLookup(deletion.rel, deletion.index, 1, F_INT8EQ, Int64GetDatum(id), snapshot);
    if (!tuple)
        return false;
    heap_freetuple(tuple);
    return true;
}

/* A generation masks only older generations. A replacement in the same
 * generation must survive its own tombstone. Bound memory per scan, then
 * fall back to exact probes of the delete relation's primary key. */
static bool GvMasked(LakeGvState* gv, int level, int64 id)
{
    GvHeap deletion = level == 0 ? gv->deleted : gv->oldDeleted;
    if (deletion.rel == NULL)
        return false;
    if (!gv->masks[level] && !gv->probe[level]) {
        MemoryContext old = MemoryContextSwitchTo(gv->context);
        HASHCTL control = {};
        control.keysize = control.entrysize = sizeof(int64);
        control.hcxt = gv->context;
        HTAB* mask = hash_create("GV snapshot deletes", 128, &control, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
        TableScanDesc scan = heap_beginscan(deletion.rel, gv->snapshot, 0, NULL);
        long budget = Max(128L, (long)u_sess->attr.attr_memory.work_mem * 1024L / 128);
        HeapTuple tuple;
        while ((tuple = heap_getnext(scan, ForwardScanDirection)) != NULL) {
            CHECK_FOR_INTERRUPTS();
            bool absent = false;
            int64 key = DatumGetInt64(heap_getattr(tuple, 1, RelationGetDescr(deletion.rel), &absent));
            if (absent)
                GvInvalid("null delete key");
            if (hash_get_num_entries(mask) >= budget) {
                hash_destroy(mask);
                mask = NULL;
                gv->probe[level] = true;
                break;
            }
            (void)hash_search(mask, &key, HASH_ENTER, NULL);
        }
        heap_endscan(scan);
        gv->masks[level] = mask;
        MemoryContextSwitchTo(old);
    }
    if (gv->probe[level])
        return GvHasDelete(deletion, id, gv->snapshot);
    return hash_search(gv->masks[level], &id, HASH_FIND, NULL) != NULL;
}

static uint64 GvPosition(HeapTuple tuple)
{
    return ((uint64)ItemPointerGetBlockNumber(&tuple->t_self) << 16) |
        ItemPointerGetOffsetNumber(&tuple->t_self);
}

static void GvCopyPayload(LakeGvState* gv, Datum* values, bool* nulls)
{
    for (int i = 0; i < gv->natts; i++) {
        Form_pg_attribute attr = &gv->table->descriptor->attrs[i];
        nulls[i] = gv->nulls[i];
        values[i] = nulls[i] ? (Datum)0 : datumCopy(gv->values[i], attr->attbyval, attr->attlen);
    }
}

void LakeGvStats(LakeGvState* gv, LakeSourceStats* stats)
{
    gv->stats = stats;
    stats->readFiles = gv->fileReader != NULL;
}

bool LakeGvRead(LakeGvState* gv, Datum* values, bool* nulls, LakeInlineRowIdentity* identity)
{
    while (gv->source < 3) {
        CHECK_FOR_INTERRUPTS();
        Relation rel = gv->source == 0 ? gv->active.rel : (gv->source == 1 ? gv->frozen.rel : gv->snap);
        HeapTuple tuple = NULL;
        if (rel == NULL) {
            gv->source++;
            continue;
        }
        if (gv->source == 2 && !gv->fileReader) {
            gv->source++;
            break;
        }
        if (gv->stats)
            gv->stats->enter(gv->source == 2 ? &gv->stats->parquet : &gv->stats->delta);
        if (gv->source < 2) {
            if (!gv->scan) {
                MemoryContext old = MemoryContextSwitchTo(gv->context);
                gv->scan = heap_beginscan(rel, gv->snapshot, 0, NULL);
                MemoryContextSwitchTo(old);
            }
            tuple = heap_getnext(gv->scan, ForwardScanDirection);
            if (!tuple) {
                GvEndScan(gv);
                gv->source++;
                continue;
            }
            heap_deform_tuple(tuple, RelationGetDescr(rel), gv->values, gv->nulls);
        } else {
            LakeInlineRowIdentity file = {};
            if (!LakeInlineReaderNext(gv->fileReader, gv->values, gv->nulls, &file)) {
                gv->source++;
                break;
            }
        }
        int64 id = DatumGetInt64(gv->values[gv->natts]);
        if (gv->nulls[gv->natts] || id < 0 || id >= LAKE_REFERENCE_LOCAL_ID_START)
            GvInvalid("invalid row_id");
        if ((gv->source >= 1 && GvMasked(gv, 0, id)) || (gv->source == 2 && GvMasked(gv, 1, id)))
            continue;
        if (tuple) {
            GvCopyPayload(gv, values, nulls);
        } else {
            /* The nested reader already returns owned per-row datums. */
            for (int i = 0; i < gv->natts; ++i) {
                values[i] = gv->values[i];
                nulls[i] = gv->nulls[i];
            }
        }
        if (identity) {
            *identity = LakeInlineRowIdentity();
            identity->source = LAKE_LOCATOR_GV;
            identity->inline_oid = RelationGetRelid(rel);
            identity->row_id = id;
            if (tuple) {
                identity->file_id = HeapTupleGetRawXmin(tuple);
                identity->file_position = GvPosition(tuple);
            }
        }
        return true;
    }
    return false;
}

/* Only the verified sequence needs owner rights. Never evaluate user
 * expressions, defaults or projections while impersonating its owner. */
static int64 GvNextRowId(LakeGvState* gv)
{
    Oid saved;
    int flags;
    GetUserIdAndSecContext(&saved, &flags);
    volatile int128 id = -1;
    PG_TRY();
    {
        SetUserIdAndSecContext(gv->owner, flags | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
        id = nextval_internal(gv->sequence);
        SetUserIdAndSecContext(saved, flags);
    }
    PG_CATCH();
    {
        SetUserIdAndSecContext(saved, flags);
        PG_RE_THROW();
    }
    PG_END_TRY();
    if (id < 0 || id >= LAKE_REFERENCE_LOCAL_ID_START)
        GvInvalid("row_id sequence exhausted");
    return (int64)id;
}

static void GvWrite(LakeGvState* gv, TupleTableSlot* slot, int64 id, ItemPointer tid)
{
    Relation rel = gv->active.rel;
    tableam_tslot_getallattrs(slot);
    for (int i = 0; i < gv->natts; ++i) {
        gv->values[i] = slot->tts_values[i];
        gv->nulls[i] = slot->tts_isnull[i];
        Form_pg_attribute a = &gv->table->descriptor->attrs[i];
        if (a->attnotnull && gv->nulls[i])
            ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION),
                errmsg("null value in column \"%s\" violates not-null constraint", NameStr(a->attname))));
    }
    gv->values[gv->natts] = Int64GetDatum(id);
    gv->nulls[gv->natts] = false;
    HeapTuple tuple = heap_form_tuple(RelationGetDescr(rel), gv->values, gv->nulls);
    if (tid)
        simple_heap_update(rel, tid, tuple);
    else
        simple_heap_insert(rel, tuple);
    CatalogUpdateIndexes(rel, tuple);
    heap_freetuple(tuple);
}

void LakeGvInsert(LakeGvState* gv, TupleTableSlot* slot)
{
    GvWrite(gv, slot, GvNextRowId(gv), NULL);
}

/* Active rows already have a lockable heap tuple. Hold its buffer pin
 * only until heap_lock_tuple returns. After waiting for an UPDATE, find
 * the successor by stable id instead of following a stale block pointer.
 * The registered statement snapshot protects the original scan. */
static HeapTuple GvLockActive(LakeGvState* gv, int64 id)
{
    for (;;) {
        CHECK_FOR_INTERRUPTS();
        Snapshot fresh = RegisterSnapshot(GetLatestSnapshot());
        HeapTuple tuple = GvLookup(gv->active.rel, gv->active.index, gv->natts + 1,
            F_INT8EQ, Int64GetDatum(id), fresh);
        if (!tuple) {
            UnregisterSnapshot(fresh);
            return NULL;
        }
        HeapTupleData target = {};
        target.t_self = tuple->t_self;
        TM_FailureData failure = {};
        Buffer buffer = InvalidBuffer;
        TM_Result status = heap_lock_tuple(gv->active.rel, &target, &buffer, GetCurrentCommandId(false),
            LockTupleExclusive, LockWaitBlock, false, &failure);
        if (BufferIsValid(buffer))
            ReleaseBuffer(buffer);
        UnregisterSnapshot(fresh);
        if (status == TM_Ok)
            return tuple;
        heap_freetuple(tuple);
        if (status == TM_Deleted || status == TM_SelfModified || status == TM_SelfUpdated)
            return NULL;
        if (status != TM_Updated)
            ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                errmsg("GV delta row changed during concurrent modification")));
    }
}

/* Immutable sources need the host's logical lock until the replacement or
 * tombstone commits. A waiter may then find the row in the active heap.
 * Never move the statement scan itself to the newer snapshot. */
bool LakeGvLatest(LakeGvState* gv, const LakeRowLocator* scanned,
    TupleTableSlot* slot, LakeRowLocator* latest, bool* changed)
{
    Oid active = RelationGetRelid(gv->active.rel);
    int64 id = scanned->row_id;
    if (scanned->source != LAKE_LOCATOR_GV || (scanned->inline_oid != active &&
        scanned->inline_oid != RelationGetRelid(gv->snap) &&
        (!gv->frozen.rel || scanned->inline_oid != RelationGetRelid(gv->frozen.rel))))
        GvInvalid("row does not belong to this generation");
    gv->locked = false;
    // DStore may update a version in place. Acquire the logical lock first,
    // then re-probe both immutable and active sources under a fresh snapshot.
    bool nativeRows = gv->active.rel->rd_node.spcNode == OgDstore::ROW_SPACE;
    if (scanned->inline_oid != active || nativeRows)
        LakeLockLogicalRow(gv->table, id);
    if (nativeRows)
        OgDstore::rowFresh(true);
    *latest = *scanned;
    *changed = false;
    HeapTuple tuple = GvLockActive(gv, id);
    bool found = true;
    if (tuple) {
        latest->inline_oid = active;
        latest->file_id = HeapTupleGetRawXmin(tuple);
        latest->file_row_position = GvPosition(tuple);
        *changed = scanned->inline_oid != active || scanned->file_id != latest->file_id ||
            scanned->file_row_position != latest->file_row_position;
        gv->lockedTid = tuple->t_self;
        if (*changed) {
            heap_deform_tuple(tuple, RelationGetDescr(gv->active.rel), gv->values, gv->nulls);
            GvCopyPayload(gv, slot->tts_values, slot->tts_isnull);
            ExecStoreVirtualTuple(slot);
        }
        heap_freetuple(tuple);
    } else {
        found = scanned->inline_oid != active && !GvHasDelete(gv->deleted, id, GetLatestSnapshot());
    }
    if (nativeRows)
        OgDstore::rowFresh(false);
    gv->locked = found;
    gv->lockedRow = id;
    return found;
}

void LakeGvModify(LakeGvState* gv, const LakeRowLocator* locator, TupleTableSlot* slot)
{
    int64 id = locator->row_id;
    if (!gv->locked || gv->lockedRow != id)
        GvInvalid("missing current row lock");
    gv->locked = false;
    if (locator->inline_oid == RelationGetRelid(gv->active.rel)) {
        if (slot)
            GvWrite(gv, slot, id, &gv->lockedTid);
        else
            simple_heap_delete(gv->active.rel, &gv->lockedTid);
        return;
    }
    Datum key = Int64GetDatum(id);
    bool absent = false;
    Relation rel = gv->deleted.rel;
    HeapTuple deletion = heap_form_tuple(RelationGetDescr(rel), &key, &absent);
    simple_heap_insert(rel, deletion);
    CatalogUpdateIndexes(rel, deletion);
    heap_freetuple(deletion);
    if (slot)
        GvWrite(gv, slot, id, NULL);
}

/* Even when invoked directly by the administrator the helper must not
 * commit a candidate without the corresponding progress marker. */
static void GvRecordCandidate(Oid host, Oid candidate, int64 generation, int64 rows, const char* delta)
{
    Oid types[] = {OIDOID, OIDOID, INT8OID, INT8OID};
    Datum args[] = {ObjectIdGetDatum(host), ObjectIdGetDatum(candidate),
        Int64GetDatum(generation), Int64GetDatum(rows)};
    const char* deltaRows = generation == 1 ? "$4" : psprintf("(SELECT count(*) FROM ONLY %s)", delta);
    char* sql = psprintf("UPDATE lake_catalog.flush_state s SET delta_rows=%s, stage='compact', stage_seq=2, "
        "stage_detail=json_build_object('rows',$4,'direct_file',true)::text::jsonb, updated_at=clock_timestamp() "
        "FROM og_lake_internal.gv_binding b JOIN lake_catalog.table_info t ON t.id=b.table_id "
        "WHERE b.host_oid=$1 AND b.candidate_oid=$2 AND b.generation=$3+1 AND NOT t.read_only "
        "AND t.current_snapshot_id=$3 AND s.namespace=t.namespace AND s.table_name=t.table_name "
        "AND s.stage='freeze' AND s.snapshot_id=$3 AND s.flush_status='running'", deltaRows);
    if (SPI_connect() != SPI_OK_CONNECT)
        GvInvalid("could not open progress update");
    if (SPI_execute_with_args(sql, 4, types, args, NULL, false, 0, NULL) != SPI_OK_UPDATE || SPI_processed != 1)
        GvInvalid("compaction stage changed");
    if (SPI_finish() != SPI_OK_FINISH)
        GvInvalid("could not finish progress update");
}

/* Build only from the frozen sources recorded by this host. In particular
 * never scan the business host: it also exposes the next generation. */
static int64 GvStageCandidate(Oid hostOid)
{
    GvLockMaintenance(hostOid, ShareUpdateExclusiveLock);
    if (!LakeGvHost(hostOid))
        GvInvalid("compaction requires a registered host");
    if (IsTransactionBlock() || IsSubTransaction() || !LakeTxnStreamReadEligible())
        return -1;
    LakeRequireAccessPolicy();
    LakeCheckMaskingAdmission();
    Relation host = heap_open(hostOid, AccessShareLock);
    Relation map = GvInternal(get_namespace_oid("og_lake_internal", false), "gv_binding", GetUserId());
    Snapshot snapshot = GetActiveSnapshot();
    HeapTuple b = GvMap(map, hostOid, snapshot);
    Oid targetOid = DatumGetObjectId(GvAttr(map, b, "candidate_oid", OIDOID));
    Oid snapOid = DatumGetObjectId(GvAttr(map, b, "snap_oid", OIDOID));
    Oid deltaOid = DatumGetObjectId(GvAttr(map, b, "frozen_oid", OIDOID));
    Oid deleteOid = DatumGetObjectId(GvAttr(map, b, "frozen_delete_oid", OIDOID));
    int64 generation = GvSnapshotNumber(map, b);
    heap_freetuple(b);
    heap_close(map, AccessShareLock);

    LakeGvState gv = {};
    gv.owner = GetUserId();
    gv.ns = RelationGetNamespace(host);
    gv.natts = RelationGetDescr(host)->natts;
    gv.snapshot = snapshot;
    Relation target = GvOpenRelation(&gv, targetOid, RELKIND_FOREIGN_TABLE, AccessExclusiveLock);
    Relation snap = GvOpenRelation(&gv, snapOid, RELKIND_FOREIGN_TABLE, AccessShareLock);
    Oid server = GetForeignTable(hostOid)->serverid;
    if (!LakeTrustedForeignServer(server) || !LakeIsNativeForeignRelation(target) || !LakeIsNativeForeignRelation(snap) ||
        targetOid == snapOid || LakeGvHost(targetOid) || LakeGvHost(snapOid) ||
        GetForeignTable(targetOid)->serverid != server || GetForeignTable(snapOid)->serverid != server)
        GvInvalid("unexpected compaction relation");
    /* A maintenance session could have committed candidate rows while we
     * waited for AccessExclusiveLock. Pin a new RC snapshot for the empty
     * check. The frozen input generation still uses the statement snapshot. */
    Snapshot lockedSnapshot = RegisterSnapshot(GetLatestSnapshot());
    LakeTxnTable* candidate = LakeTxnReadCurrentTable(targetOid, lockedSnapshot);
    UnregisterSnapshot(lockedSnapshot);
    LakeTxnTable layout = {};
    layout.descriptor = RelationGetDescr(host);
    gv.table = &layout;
    GvCheckColumns(&gv, target, false);
    GvCheckColumns(&gv, snap, false);
    GvHeap delta = GvOpenHeap(&gv, deltaOid, false, false);
    GvHeap deleted = GvOpenHeap(&gv, deleteOid, true, false);

    Relation sources[] = {target, snap, delta.rel, deleted.rel};
    const char* suffixes[] = {"snap", "snap", "dt", "del"};
    for (unsigned i = 0; i < lengthof(sources); ++i) {
        Relation rel = sources[i];
        /* Match the SQL generation_object check using the already locked
         * relations. The candidate belongs to the next generation. */
        char* expected = psprintf("%s_%s" INT64_FORMAT, RelationGetRelationName(host),
            suffixes[i], generation + (i == 0));
        if (strcmp(RelationGetRelationName(rel), expected) != 0)
            GvInvalid("generation object does not match its binding");
        if (RelationHasRlspolicy(RelationGetRelid(rel)) || RelationEnableRowSecurity(rel) || RelationForceRowSecurity(rel))
            GvInvalid("row security is not supported on physical GV tables");
    }
    const char* ns = get_namespace_name(gv.ns);
    const char* dt = quote_qualified_identifier(ns, RelationGetRelationName(delta.rel));
    const char* del = quote_qualified_identifier(ns, RelationGetRelationName(deleted.rel));
    const char* old = quote_qualified_identifier(ns, RelationGetRelationName(snap));
    /* Generation one has no files by construction, just as in LakeGvOpen. */
    char* query = generation == 1 ? psprintf("SELECT * FROM ONLY %s ORDER BY row_id", dt) :
        psprintf("SELECT s.* FROM ONLY %s s WHERE NOT EXISTS "
                 "(SELECT 1 FROM ONLY %s d WHERE s.row_id=d.row_id) "
                 "UNION ALL SELECT * FROM ONLY %s ORDER BY row_id", old, del, dt);
    int64 rows = LakeStageGvInsert(candidate, query, LAKE_REFERENCE_LOCAL_ID_START);
    if (rows < 0)
        LakeTxnReleaseReadView(candidate);
    else
        GvRecordCandidate(hostOid, targetOid, generation, rows, dt);
    heap_close(deleted.rel, NoLock);
    heap_close(delta.rel, NoLock);
    heap_close(snap, NoLock);
    heap_close(target, NoLock);
    heap_close(host, AccessShareLock);
    return rows;
}

Datum og_lake_gv_stage_candidate(PG_FUNCTION_ARGS)
{
    int scope = LakeEnterFastValidationScope();
    int64 rows = -1;
    PG_TRY();
    {
        rows = GvStageCandidate(PG_GETARG_OID(0));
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
