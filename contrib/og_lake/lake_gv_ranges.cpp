/* Map physical Parquet offsets to the GV row_id stored in the last column.
 * Never infer a file boundary or an offset from the sort order of row_id. */
#include "postgres.h"
#include "knl/knl_variable.h"
#include "lake_txn_private.h"
#include "lake_inline_reader.h"
#include "lake_gv.h"
#include "access/heapam.h"
#include "access/og_lake.h"
#include "catalog/pg_type.h"
#include "commands/sec_rls_cmds.h"
#include "utils/sec_rls_utils.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/tuplestore.h"

extern "C" Datum og_lake_gv_ranges(PG_FUNCTION_ARGS);
PG_FUNCTION_INFO_V1(og_lake_gv_ranges);

struct GvFileRange {
    Datum path;
    int64 first;
    int64 upper;
    int64 offset;
    int64 seen;
};

static void GvEmitRange(Tuplestorestate* store, TupleDesc desc, const LakeDataFile* file, const GvFileRange* run)
{
    Datum values[] = {Int64GetDatum(file->file_id), run->path, Int64GetDatum(run->first),
        Int64GetDatum(run->upper), Int64GetDatum(run->offset), Int64GetDatum(file->record_count),
        Int64GetDatum(file->file_bytes)};
    bool nulls[7] = {};
    tuplestore_putvalues(store, desc, values, nulls);
}

static void GvCollectRanges(LakeTxnTable* table, LakeInlineReader* reader, Tuplestorestate* store, TupleDesc desc)
{
    LakeInlineBinding* binding = table->binding;
    int width = binding->column_count;
    if (binding->historical_read || binding->bound_snapshot_read || width <= 0 ||
        width != table->descriptor->natts || binding->columns[width-1].type != INT8OID ||
        strcmp(binding->columns[width-1].name, "row_id") != 0)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("GV publication requires a current snapshot with trailing bigint row_id")));

    bool* projected = (bool*)palloc0(width * sizeof(bool));
    projected[width-1] = true;
    LakeInlineReaderSetProjected(reader, projected, width);
    Datum* values = (Datum*)palloc0(width * sizeof(Datum));
    bool* nulls = (bool*)palloc0(width * sizeof(bool));
    GvFileRange* runs = (GvFileRange*)palloc0(Max(binding->file_count, 1) * sizeof(GvFileRange));
    for (int i = 0; i < binding->file_count; ++i) {
        LakeDataFile* file = &binding->files[i];
        Size root = strlen(binding->data_root);
        if (file->deletes || file->inline_delete_count || file->record_count <= 0 ||
            !root || strncmp(file->path, binding->data_root, root) != 0 ||
            !file->path[root] || strpbrk(file->path + root, "?#"))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("GV candidate must contain intact native data files")));
        /* Native file admission canonicalizes the absolute path and validates
         * a trailing slash on data_root. Store only the list_files suffix. */
        runs[i].path = CStringGetTextDatum(file->path + root);
    }

    MemoryContext owner = CurrentMemoryContext;
    /* Only the fixed-width row_id is projected. Bound transient reader
     * allocations by a batch and retain the current physical file across it. */
    MemoryContext scratch = AllocSetContextCreate(owner, "GV position scan batch", ALLOCSET_DEFAULT_SIZES);
    LakeDataFile* file = NULL;
    uint32 remaining = 0;
    MemoryContextSwitchTo(scratch);
    for (;;) {
        if (remaining == 0) {
            CHECK_FOR_INTERRUPTS();
            MemoryContextReset(scratch);
            remaining = 512;
        }
        --remaining;
        LakeInlineRowIdentity identity = {};
        if (!LakeInlineReaderNext(reader, values, nulls, &identity))
            break;
        if (identity.source != LAKE_LOCATOR_FILE || nulls[width-1])
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("GV candidate must be fully flushed before publication")));
        if (!file || file->file_id != (int64)identity.file_id)
            file = LakeFindDataFile(binding, (int64)identity.file_id);
        if (file == NULL)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("unbound GV file identity")));
        GvFileRange* run = &runs[file - binding->files];
        int64 id = DatumGetInt64(values[width-1]);
        if (id < 0 || id == PG_INT64_MAX || identity.file_position != (uint64)run->seen ||
            run->seen >= file->record_count)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid GV row identity or file position")));
        if (run->seen == 0 || id != run->upper) {
            if (run->seen != 0) {
                MemoryContextSwitchTo(owner);
                GvEmitRange(store, desc, file, run);
                MemoryContextSwitchTo(scratch);
            }
            run->offset = run->seen;
            run->first = id;
        }
        run->upper = id + 1;
        ++run->seen;
    }
    MemoryContextSwitchTo(owner);
    MemoryContextDelete(scratch);
    for (int i = 0; i < binding->file_count; ++i) {
        if (runs[i].seen != binding->files[i].record_count)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("incomplete GV candidate file coverage")));
        GvEmitRange(store, desc, &binding->files[i], &runs[i]);
    }
}

Datum og_lake_gv_ranges(PG_FUNCTION_ARGS)
{
    LakeInlineRequireAdministrator();
    Oid oid = PG_GETARG_OID(0);
    Relation rel = heap_open(oid, AccessShareLock);
    if (!LakeIsNativeForeignRelation(rel) || LakeGvHost(oid) || rel->rd_rel->relowner != GetUserId() ||
        LakeTxnFindCreatedTable(oid, false))
        ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE), errmsg("expected an owned committed native GV snapshot")));
    /* Publication consumes the verified file descriptors from this same
     * scan. Enforce the file-list admission rules before opening a reader. */
    LakeRejectNativePartitionDDL(rel, "candidate_ranges");
    if (pg_namespace_aclcheck(RelationGetNamespace(rel), GetUserId(), ACL_USAGE) != ACLCHECK_OK ||
        !LakeTrustedForeignServer(GetForeignTable(oid)->serverid) ||
        RelationHasRlspolicy(oid) || RelationEnableRowSecurity(rel) || RelationForceRowSecurity(rel) ||
        rel->rd_rules != NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("GV candidate must be a trusted native snapshot without row security or rules")));
    heap_close(rel, NoLock);
    ReturnSetInfo* result = (ReturnSetInfo*)fcinfo->resultinfo;
    if (!result || !IsA(result, ReturnSetInfo) || !result->econtext || !(result->allowedModes & SFRM_Materialize))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("GV range scan requires materialize mode")));

    MemoryContext caller = MemoryContextSwitchTo(result->econtext->ecxt_per_query_memory);
    TupleDesc desc = NULL;
    if (get_call_result_type(fcinfo, NULL, &desc) != TYPEFUNC_COMPOSITE || !desc || desc->natts != 7)
        ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg("invalid GV range result descriptor")));
    for (int i = 0; i < desc->natts; ++i) {
        if (desc->attrs[i].atttypid != (i == 1 ? TEXTOID : INT8OID))
            ereport(ERROR, (errcode(ERRCODE_DATATYPE_MISMATCH), errmsg("invalid GV range result column type")));
    }
    desc = BlessTupleDesc(CreateTupleDescCopy(desc));
    Tuplestorestate* store = tuplestore_begin_heap(true, false, Max(64, Min(u_sess->attr.attr_memory.work_mem, 1024)));
    MemoryContext work = AllocSetContextCreate(caller, "GV position scan", ALLOCSET_DEFAULT_SIZES);
    LakeTxnTable* volatile table = NULL;
    LakeInlineReader* volatile reader = NULL;
    int scope = LakeEnterFastValidationScope();
    PG_TRY();
    {
        MemoryContextSwitchTo(work);
        table = LakeTxnReadCurrentTable(oid, GetActiveSnapshot());
        reader = LakeInlineReaderOpen(table, GetCurrentCommandId(false));
        GvCollectRanges(table, reader, store, desc);
        LakeInlineReaderClose(reader);
        reader = NULL;
        LakeTxnReleaseReadView(table);
        table = NULL;
        MemoryContextSwitchTo(caller);
        MemoryContextDelete(work);
    }
    PG_CATCH();
    {
        LakeLeaveFastValidationScope(scope);
        MemoryContextSwitchTo(caller);
        if (reader)
            LakeInlineReaderClose(reader);
        if (table)
            LakeTxnReleaseReadView(table);
        MemoryContextDelete(work);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LakeLeaveFastValidationScope(scope);
    tuplestore_donestoring(store);
    result->returnMode = SFRM_Materialize;
    result->setResult = store;
    result->setDesc = desc;
    PG_RETURN_NULL();
}
