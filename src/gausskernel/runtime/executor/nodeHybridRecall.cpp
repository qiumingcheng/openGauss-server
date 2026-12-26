/* -------------------------------------------------------------------------
 * Copyright (c) 2026 Huawei Technologies Co.,Ltd.
 *
 * openGauss is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *
 *          http://license.coscl.org.cn/Mulan PSL2
 *
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 * -------------------------------------------------------------------------
 *
 * src/gausskernel/runtime/executor/nodeHybridRecall.cpp
 *
 * [P0-4] HybridRecall - two-branch recall fusion parent (hybrid recall
 * design doc §8). Serial execution only in this phase: BUILD drains the
 * text branch (lefttree, BM25 Top-K) and the vector branch (righttree,
 * ANN Top-K) into a doc-key dedup hash, computes RRF, keeps the final
 * Top-K in a bounded binary heap with the full deterministic tie-break,
 * then OUTPUT returns one fused row per call. Parallel branch workers
 * (P1) replace the drain source only - the fusion semantics live here
 * and must keep matching the S0 golden (hybrid_recall_baseline.sql).
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include "access/datavec/bm25.h"
#include "access/relscan.h"
#include "access/heapam.h"
#include "access/datavec/vector.h"
#include "access/tableam.h"
#include "access/genam.h"
#include "catalog/pg_am.h"
#include "catalog/pg_opfamily.h"
#include "utils/relcache.h"
#include "storage/buf/bufmgr.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "executor/exec/localStreamPoll.h"
#include "executor/node/nodeHybridRecall.h"
#include "fmgr.h"
#include "access/hash.h"
#include "access/visibilitymap.h"
#include "access/xlog.h"
#include "storage/predicate.h"
#include "lib/binaryheap.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/nodeFuncs.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/snapshot.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/typcache.h"

/*
 * Keep the key type inside the dynahash key.  Custom hash/match callbacks do
 * not receive a caller context, so a self-describing key avoids process- or
 * thread-global callback state when concurrent sessions use different key
 * types.
 */
typedef struct HybridCandKey {
    Datum id;
    Oid type_id;
    Oid collation;
} HybridCandKey;

/* hash table entry: self-describing doc key first, then payload */
typedef struct HybridCandEntry {
    HybridCandKey key;
    HybridCandidate cand;
} HybridCandEntry;

static TupleTableSlot* ExecHybridRecall(PlanState* state);
static void hybrid_validate_options(HybridRecallState* node);

static double hybrid_elapsed_ms(instr_time start, instr_time end)
{
    instr_time elapsed;

    INSTR_TIME_SET_ZERO(elapsed);
    INSTR_TIME_ACCUM_DIFF(elapsed, end, start);
    return INSTR_TIME_GET_MILLISEC(elapsed);
}

static void hybrid_check_candidate_memory(HybridRecallState* node)
{
    Size used = AllocSetContextUsedSpace((AllocSet)node->candidate_cxt);
    uint64 limit = (uint64)u_sess->datavec_ctx.hybrid_recall_max_candidate_memory_kb * 1024;

    if ((uint64)used > limit)
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("HybridRecall candidate memory exceeds configured limit"),
                 errdetail("used=%lu bytes limit=%lu bytes (%d kB)",
                           (unsigned long)used, (unsigned long)limit,
                           u_sess->datavec_ctx.hybrid_recall_max_candidate_memory_kb)));
}

/*
 * Planner-generated HybridRecall targetlists deliberately retain base-table
 * Vars through planning, because openGauss plan-copy/cache processing can
 * restore varattno from the original-column metadata.  Once ExecInit starts,
 * the Plan is final: map each distinct payload column to the positional branch
 * schema (key=1, score=2, payload=3..N) exactly once.  Handmade P0 vehicle
 * plans have a NIL targetlist and continue to use id_resno as a branch resno.
 */
typedef struct HybridVarMapContext {
    HybridRecall* node;
    List* payload_attnos;
} HybridVarMapContext;

static AttrNumber hybrid_map_branch_attno(HybridVarMapContext* context, Var* var)
{
    AttrNumber original_attno = var->varoattno > 0 ? var->varoattno : var->varattno;
    if (var->varlevelsup != 0 || original_attno <= 0)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("hybrid recall V1 cannot map a nonlocal or system-column Var")));

    if (original_attno == context->node->id_resno)
        return 1;

    int payload_index = 0;
    ListCell* lc = NULL;
    foreach (lc, context->payload_attnos) {
        if ((AttrNumber)lfirst_int(lc) == original_attno)
            return (AttrNumber)(3 + payload_index);
        payload_index++;
    }

    context->payload_attnos = lappend_int(context->payload_attnos, original_attno);
    return (AttrNumber)(3 + payload_index);
}

static bool hybrid_map_recheck_vars_walker(Node* expr, HybridVarMapContext* context)
{
    if (expr == NULL)
        return false;
    if (IsA(expr, Var)) {
        Var* var = (Var*)expr;
        var->varno = OUTER_VAR;
        var->varattno = hybrid_map_branch_attno(context, var);
        /* varoattno remains the immutable base-table identity for another
         * ExecInit of the same cached plan. */
        return false;
    }
    return expression_tree_walker(expr, (bool (*)())hybrid_map_recheck_vars_walker, (void*)context);
}

static void hybrid_map_planner_vars(HybridRecall* node)
{
    if (node->plan.targetlist == NIL)
        return;

    HybridVarMapContext context;
    context.node = node;
    context.payload_attnos = NIL;

    ListCell* lc = NULL;
    foreach (lc, node->plan.targetlist) {
        TargetEntry* tle = (TargetEntry*)lfirst(lc);
        if (!IsA(tle->expr, Var))
            continue;

        Var* var = (Var*)tle->expr;
        var->varno = OUTER_VAR;
        var->varattno = hybrid_map_branch_attno(&context, var);
        /* Keep varoattno as the immutable base-table identity.  Cached plans
         * can be executed more than once; the next ExecInit must rebuild the
         * same mapping from original coordinates, not from a prior run's
         * branch position. */
    }

    /* Visible output Vars establish the first payload positions; recursively
     * append and map any columns referenced only by the P2-4 recheck quals. */
    (void)hybrid_map_recheck_vars_walker((Node*)node->recheck_quals, &context);
    list_free(context.payload_attnos);
}

static uint32 hybrid_id_hash(const void* key, Size keysize)
{
    const HybridCandKey* cand_key = (const HybridCandKey*)key;
    if (cand_key->type_id == INT4OID)
        return DatumGetUInt32(hash_uint32(DatumGetUInt32(cand_key->id)));
    TypeCacheEntry* tcache = lookup_type_cache(cand_key->type_id, TYPECACHE_HASH_PROC);
    FmgrInfo fi;

    Assert(OidIsValid(tcache->hash_proc));
    /* hash_proc is a support-function OID; fill a local FmgrInfo rather
     * than assuming the cache keeps a finfo (openGauss TypeCacheEntry
     * only maintains finfos for eq/cmp). */
    fmgr_info(tcache->hash_proc, &fi);
    return DatumGetUInt32(FunctionCall1Coll(&fi, cand_key->collation, cand_key->id));
}

static int hybrid_id_match(const void* key1, const void* key2, Size keysize)
{
    const HybridCandKey* cand_key1 = (const HybridCandKey*)key1;
    const HybridCandKey* cand_key2 = (const HybridCandKey*)key2;
    TypeCacheEntry* tcache;
    FmgrInfo fi;

    if (cand_key1->type_id != cand_key2->type_id || cand_key1->collation != cand_key2->collation)
        return 1;

    if (cand_key1->type_id == INT4OID)
        return DatumGetInt32(cand_key1->id) != DatumGetInt32(cand_key2->id);
    tcache = lookup_type_cache(cand_key1->type_id, TYPECACHE_EQ_OPR);
    Assert(OidIsValid(tcache->eq_opr));
    fmgr_info(get_opcode(tcache->eq_opr), &fi);
    return !DatumGetBool(FunctionCall2Coll(&fi, cand_key1->collation,
                                           cand_key1->id, cand_key2->id));
}

/* three-way doc-key compare via the type's btree procs (never byte order
 * or pointer compares - design doc §3.4) */
static int hybrid_id_cmp(HybridRecallState* node, Datum a, Datum b)
{
    TypeCacheEntry* tcache = node->id_tcache;
    FmgrInfo fi;

    if (tcache->type_id == INT4OID)
        return (DatumGetInt32(a) > DatumGetInt32(b)) - (DatumGetInt32(a) < DatumGetInt32(b));
    fmgr_info(get_opcode(tcache->lt_opr), &fi);
    if (DatumGetBool(FunctionCall2Coll(&fi, node->id_collation, a, b)))
        return -1;
    if (DatumGetBool(FunctionCall2Coll(&fi, node->id_collation, b, a)))
        return 1;
    return 0;
}

/*
 * Full deterministic tie-break, "better" returns positive:
 *   hybrid_score DESC, source_mask DESC, best_branch_rank ASC, doc_id ASC
 * NaN scores are treated as lowest relevance (fixed policy, design doc
 * §8.5; exercised by P0-6 tests).
 */
static int hybrid_cand_better(HybridRecallState* node, const HybridCandidate* a, const HybridCandidate* b)
{
    if (a->hybrid_score > b->hybrid_score)
        return 1;
    if (a->hybrid_score < b->hybrid_score)
        return -1;

    if (a->source_mask != b->source_mask)
        return a->source_mask > b->source_mask ? 1 : -1;

    /* best_branch_rank = the better (smaller) of the ranks actually hit
     * (design doc §3.4); 0 ranks mean the branch missed and never count. */
    uint32 ra = (a->text_rank != 0 && a->vector_rank != 0)
                    ? Min(a->text_rank, a->vector_rank)
                    : (a->text_rank != 0 ? a->text_rank : a->vector_rank);
    uint32 rb = (b->text_rank != 0 && b->vector_rank != 0)
                    ? Min(b->text_rank, b->vector_rank)
                    : (b->text_rank != 0 ? b->text_rank : b->vector_rank);
    if (ra != rb)
        return ra < rb ? 1 : -1;

    return -hybrid_id_cmp(node, a->id, b->id);
}

/* binaryheap keeps the WORST candidate on top so a better challenger can
 * evict it in O(log K); the comparator therefore inverts "better". */
static int hybrid_heap_compare(Datum a, Datum b, void* arg)
{
    HybridRecallState* node = (HybridRecallState*)arg;
    const HybridCandidate* ca = (const HybridCandidate*)DatumGetPointer(a);
    const HybridCandidate* cb = (const HybridCandidate*)DatumGetPointer(b);

    return -hybrid_cand_better(node, ca, cb);
}

/* No expression in these projections may consult the BM25 score table. */
static bool hybrid_rank_only_projection(List* targetlist, bool branch)
{
    bool null_score = false;
    ListCell* lc = NULL;

    if (targetlist == NIL)
        return false;
    foreach (lc, targetlist) {
        TargetEntry* tle = (TargetEntry*)lfirst(lc);
        if (!IsA(tle->expr, Var) && !IsA(tle->expr, Const))
            return false;
        if (tle->resno == 2 && IsA(tle->expr, Const)) {
            Const* value = (Const*)tle->expr;
            null_score = value->constisnull &&
                (value->consttype == FLOAT4OID || value->consttype == FLOAT8OID);
        }
    }
    return !branch || null_score;
}

/* Check both the built-in operator and its resolved implementation. No
 * expression evaluation or unwrapping of casts, Params or function calls. */
static bool hybrid_plain_integer_comparison(const OpExpr* op, Oid type)
{
    static const struct {
        Oid type;
        Oid opno;
        Oid func;
    } allowed[] = {
        {INT2OID, INT2EQOID, F_INT2EQ}, {INT2OID, INT2NEOID, F_INT2NE},
        {INT2OID, INT2LTOID, F_INT2LT}, {INT2OID, INT2LEOID, F_INT2LE},
        {INT2OID, INT2GTOID, F_INT2GT}, {INT2OID, INT2GEOID, F_INT2GE},
        {INT4OID, INT4EQOID, F_INT4EQ}, {INT4OID, INT4NEOID, F_INT4NE},
        {INT4OID, INT4LTOID, F_INT4LT}, {INT4OID, INT4LEOID, F_INT4LE},
        {INT4OID, INT4GTOID, F_INT4GT}, {INT4OID, INT4GEOID, F_INT4GE},
        {INT8OID, INT8EQOID, F_INT8EQ}, {INT8OID, INT8NEOID, F_INT8NE},
        {INT8OID, INT8LTOID, F_INT8LT}, {INT8OID, INT8LEOID, F_INT8LE},
        {INT8OID, INT8GTOID, F_INT8GT}, {INT8OID, INT8GEOID, F_INT8GE}
    };
    for (const auto& entry : allowed) {
        if (type == entry.type && op->opno == entry.opno && op->opfuncid == entry.func)
            return true;
    }
    return false;
}

/* The scan still has base-table Vars. hybrid_map_planner_vars has already
 * mapped the fusion recheck to the branch slot, whose column 2 is the score.
 * Check each list independently and leave both filters in place. */
static bool hybrid_rank_only_integer_quals(List* quals, Index varno)
{
    ListCell* lc = NULL;
    foreach (lc, quals) {
        OpExpr* op = (OpExpr*)lfirst(lc);
        if (op == NULL || !IsA(op, OpExpr) || op->opresulttype != BOOLOID || op->opretset ||
            list_length(op->args) != 2)
            return false;
        Node* a = (Node*)linitial(op->args);
        Node* b = (Node*)lsecond(op->args);
        if (a == NULL || b == NULL)
            return false;
        Var* var = (Var*)(IsA(a, Var) ? a : b);
        Const* value = (Const*)(IsA(a, Var) ? b : a);
        if (!IsA(var, Var) || !IsA(value, Const) || value->constisnull || value->consttype != var->vartype ||
            var->varlevelsup != 0 || var->varno != varno || var->varattno <= 0 ||
            (varno == OUTER_VAR && var->varattno == 2) || !hybrid_plain_integer_comparison(op, var->vartype))
            return false;
    }
    return true;
}

/*
 * A scan-local opt-in, not a session GUC: ordinary BM25 scans must still
 * populate the raw-score table for projections, filters and other consumers.
 * Only the leader can prove a filtered plan safe at both scan and fusion.
 * Partition/bucket scans and arbitrary expressions retain the original path.
 * A fresh descriptor defaults to false; every execution repeats this proof
 * in the owning session, and a rescan of this same plan retains the proof.
 */
static void hybrid_enable_rank_only_bm25_branch(PlanState* limit_state, bool integerFilter = false)
{
    if (limit_state == NULL || !IsA(limit_state, LimitState) || limit_state->righttree != NULL)
        return;

    Plan* limit = limit_state->plan;
    PlanState* scan_state = limit_state->lefttree;
    /* setrefs turns Limit's dummy targetlist into OUTER_VAR references,
     * including its NULL score column.  Limit passes the child's slot through;
     * prove the typed NULL on the actual IndexScan projection below. */
    if (!IsA(limit, Limit) || limit->qual != NIL || limit->initPlan != NIL ||
        !hybrid_rank_only_projection(limit->targetlist, false) ||
        scan_state == NULL || !IsA(scan_state, IndexScanState) ||
        scan_state->lefttree != NULL || scan_state->righttree != NULL)
        return;

    IndexScanState* index_state = (IndexScanState*)scan_state;
    IndexScan* index_plan = (IndexScan*)scan_state->plan;
    Relation heap = index_state->ss.ss_currentRelation;
    if (!IsA(index_plan, IndexScan) || (index_plan->scan.plan.qual != NIL) != integerFilter ||
        !hybrid_rank_only_integer_quals(index_plan->scan.plan.qual, index_plan->scan.scanrelid) ||
        index_plan->scan.plan.initPlan != NIL || index_plan->indexqual != NIL ||
        index_plan->indexqualorig != NIL || index_plan->is_partial ||
        !hybrid_rank_only_projection(index_plan->scan.plan.targetlist, true) ||
        list_length(index_plan->indexorderbyorig) != 1 ||
        index_state->ss.isPartTbl || heap == NULL || RELATION_HAS_BUCKET(heap) ||
        !RelationIsAstoreFormat(heap))
        return;

    /* ORDER BY itself is evaluated by the AM; its runtime query argument
     * must not be an expression that can observe another raw-score lookup. */
    Node* orderby = (Node*)linitial(index_plan->indexorderbyorig);
    if (!IsA(orderby, OpExpr) || list_length(((OpExpr*)orderby)->args) != 2)
        return;
    Node* column = (Node*)linitial(((OpExpr*)orderby)->args);
    Node* query = (Node*)lsecond(((OpExpr*)orderby)->args);
    if (!IsA(column, Var) || !(IsA(query, Const) ||
        (IsA(query, Param) && ((Param*)query)->paramkind == PARAM_EXTERN)))
        return;

    IndexScanDesc scan = index_state->iss_ScanDesc;
    if (scan == NULL || scan->indexRelation == NULL || scan->opaque == NULL ||
        scan->indexRelation->rd_rel->relam != BM25_AM_OID ||
        (integerFilter && (scan->xs_snapshot == NULL || scan->xs_snapshot->satisfies != SNAPSHOT_MVCC)))
        return;

    ((BM25ScanOpaque)scan->opaque)->skipScoreKeys = true;
}

static void hybrid_enable_rank_only_bm25(HybridRecallState* state)
{
    HybridRecall* plan = (HybridRecall*)state->ps.plan;
    if (plan->fusion != HYBRID_FUSION_RRF || plan->text_score_resno != 0 ||
        !hybrid_rank_only_integer_quals(plan->recheck_quals, OUTER_VAR) ||
        plan->plan.qual != NIL || plan->plan.initPlan != NIL ||
        !hybrid_rank_only_projection(plan->plan.targetlist, false))
        return;

    hybrid_enable_rank_only_bm25_branch(state->text_state, plan->recheck_quals != NIL);
}

/*
 * Compact covering projection of ONE ordinary int4 primary index. Index
 * entries only, independent of the query, bound, snapshot and ranking.
 * Missing or ambiguous rows always use the original heap path. All-visible
 * is checked at consumption, exactly as for a native index-only scan.
 */
static const int HYBRID_KEYS_PER_PAGE = 8;
static const BlockNumber HYBRID_KEY_PAGES = 4096;
struct HybridKeys {
    int readers;
    XLogRecPtr lsn;
    RelFileNode heap;
    Oid heapOid;
    Oid pk;
    AttrNumber att;
    AttrNumber flatColumn;
    uint8 used[HYBRID_KEY_PAGES];
    int32 keys[HYBRID_KEY_PAGES][HYBRID_KEYS_PER_PAGE];
    RelFileNode bmNode;
    uint32 docs;
    int32 docKeys[16384];
    ItemPointerData docTids[16384];
};
static HybridKeys sharedHybridKeys;
static THR_LOCAL XLogRecPtr hybridQuietLSN;
static THR_LOCAL unsigned hybridQuietCalls;

/*
 * A conservative filter for a bounded PK range sorted on cosine distance.
 * Fill a key-ordered projection under the same lease as the primary keys.
 * Only accept an entirely all-visible heap. Store no query, bound or ranks.
 * Scan survivors still go through HOT, MVCC, exact cosine and Sort.
 */
static const unsigned HYBRID_FLAT_ROWS = 8192;
struct HybridFlat {
    int dim;
    AttrNumber column;
    unsigned count;
    int32 keys[HYBRID_FLAT_ROWS];
    ItemPointerData tids[HYBRID_FLAT_ROWS];
    alignas(64) uint16 values[4 * 1024 * 1024];
};
static HybridFlat hybridFlat;
extern bool HybridHalfVector(int dim, float* src, uint16* dst);
extern float HybridHalfThreshold(int dim, float* query, const uint16* data, int n, int k, float* scores);

static void hybrid_fill_flat(Relation heap, Relation idx, Snapshot snapshot, AttrNumber column)
{
    HybridFlat* f = &hybridFlat;
    f->count = 0;
    if (column <= 0 || column > heap->rd_att->natts)
        return;
    Form_pg_attribute attr = TupleDescAttr(heap->rd_att, column-1);
    int dim = attr->atttypmod;
    if (attr->atttypid != VECTOROID || dim < 32 || dim > 1024 || dim % 32 != 0)
        return;
    IndexScanDesc scan = index_beginscan(heap, idx, snapshot, 0, 0);
    index_rescan(scan, NULL, 0, NULL, 0);
    Buffer vm = InvalidBuffer;
    ItemPointer tid;
    unsigned i = 0;
    bool ok = true;
    while ((tid = index_getnext_tid(scan, ForwardScanDirection)) != NULL) {
        if ((i & 127) == 0)
            CHECK_FOR_INTERRUPTS();
        if (i == HYBRID_FLAT_ROWS || (i+1)*dim > lengthof(f->values) ||
            !visibilitymap_test(heap, ItemPointerGetBlockNumber(tid), &vm)) {
            ok = false;
            break;
        }
        f->tids[i] = *tid;
        bool current = false;
        HeapTuple t = (HeapTuple)IndexFetchTuple(scan, &current);
        if (!t || current) {
            ok = false;
            break;
        }
        bool isnull;
        f->keys[i] = DatumGetInt32(heap_getattr(t, idx->rd_index->indkey.values[0], heap->rd_att, &isnull));
        Datum d = heap_getattr(t, column, heap->rd_att, &isnull);
        if (isnull || VARATT_IS_EXTERNAL(DatumGetPointer(d)) || VARATT_IS_COMPRESSED(DatumGetPointer(d))) {
            ok = false;
            break;
        }
        Vector* v = DatumGetVector(d);
        if (v->dim != dim || !HybridHalfVector(dim, v->x, f->values + i*dim)) {
            ok = false;
            break;
        }
        ++i;
    }
    if (BufferIsValid(vm))
        ReleaseBuffer(vm);
    index_endscan(scan);
    if (ok) {
        f->dim = dim;
        f->column = column;
        f->count = i;
    }
}

static FuncExpr* hybrid_flat_score(PlanState* v)
{
    if (!v || !IsA(v, LimitState) || !v->lefttree || !IsA(v->lefttree, SortState) ||
        !v->lefttree->lefttree || !IsA(v->lefttree->lefttree, IndexScanState))
        return NULL;
    List* tl = v->lefttree->lefttree->plan->targetlist;
    if (list_length(tl) != 2)
        return NULL;
    FuncExpr* f = (FuncExpr*)((TargetEntry*)lsecond(tl))->expr;
    if (!IsA(f, FuncExpr) || f->funcid != F_COSINE_DISTANCE || list_length(f->args) != 2 ||
        !IsA(linitial(f->args), Var))
        return NULL;
    return f;
}

static bool hybrid_fill_keys(Relation heap, Oid pk, AttrNumber att, Snapshot snapshot, HybridKeys* map, AttrNumber column)
{
    Relation idx = index_open(pk, AccessShareLock);
    bool valid = idx->rd_rel->relam == BTREE_AM_OID && IndexIsValid(idx->rd_index) &&
        idx->rd_index->indisprimary && !idx->rd_index->indcheckxmin &&
        idx->rd_index->indnatts == 1 && idx->rd_index->indkey.values[0] == att &&
        idx->rd_opfamily[0] == INTEGER_BTREE_FAM_OID && idx->rd_indoption[0] == 0 &&
        RelationGetIndexPredicate(idx) == NIL;
    if (valid) {
        IndexScanDesc scan = index_beginscan(heap, idx, snapshot, 0, 0);
        scan->xs_want_itup = true;
        index_rescan(scan, NULL, 0, NULL, 0);
        MemSet(map->used, 0, sizeof(map->used));
        ItemPointer tid;
        unsigned count = 0;
        while ((tid = index_getnext_tid(scan, ForwardScanDirection)) != NULL) {
            if ((++count & 255) == 0)
                CHECK_FOR_INTERRUPTS();
            BlockNumber b = ItemPointerGetBlockNumber(tid);
            uint32 j = ItemPointerGetOffsetNumber(tid) - 1U;
            if (b >= HYBRID_KEY_PAGES || j >= HYBRID_KEYS_PER_PAGE ||
                (map->used[b] & (1U << j)) || !scan->xs_itup || scan->xs_recheck) {
                valid = false;
                break;
            }
            bool isnull = false;
            Datum key = index_getattr(scan->xs_itup, 1, scan->xs_itupdesc, &isnull);
            if (isnull) {
                valid = false;
                break;
            }
            map->keys[b][j] = DatumGetInt32(key);
            map->used[b] |= (1U << j);
        }
        index_endscan(scan);
        if (valid)
            hybrid_fill_flat(heap, idx, snapshot, column);
    }
    index_close(idx, AccessShareLock);
    return valid;
}

/* Translate the same unfiltered projection to BM25 document numbers
 * once. Unmapped/dead entries receive INT_MIN and cannot be excluded. */
static void hybrid_fill_doc_keys(Relation bm, HybridKeys* map)
{
    map->docs = 0;
    BM25MetaPageData meta;
    BM25GetMetaPageInfo(bm, &meta);
    if (meta.nextDocId > lengthof(map->docKeys))
        return;
    Buffer buf = ReadBuffer(bm, meta.entryPageList.documentMetaPage);
    LockBuffer(buf, BUFFER_LOCK_SHARE);
    BM25DocumentMetaPageData head = *BM25PageGetDocMeta(BufferGetPage(buf));
    UnlockReleaseBuffer(buf);
    if (head.docCapacity < meta.nextDocId)
        return;
    BlockNumber block = head.startDocPage;
    const Size offset = BM25PageDocumentAreaOffset(meta.version);
    for (uint32 first = 0; first < meta.nextDocId;) {
        if (!BlockNumberIsValid(block))
            return;
        CHECK_FOR_INTERRUPTS();
        uint32 count = Min(meta.nextDocId - first, (uint32)BM25_DOCUMENT_MAX_COUNT_IN_PAGE);
        buf = ReadBuffer(bm, block);
        LockBuffer(buf, BUFFER_LOCK_SHARE);
        Page page = BufferGetPage(buf);
        for (uint32 i = 0; i < count; ++i) {
            BM25DocumentItem* item = (BM25DocumentItem*)(page + offset + i * BM25_DOCUMENT_ITEM_SIZE);
            int32 key = INT_MIN;
            ItemPointerSetInvalid(&map->docTids[first + i]);
            if (item->isActived && item->docId == first + i) {
                ItemPointer tid = &item->ctid.t_tid;
                map->docTids[first + i] = *tid;
                BlockNumber b = ItemPointerGetBlockNumber(tid);
                uint32 j = ItemPointerGetOffsetNumber(tid) - 1U;
                if (b < HYBRID_KEY_PAGES && j < HYBRID_KEYS_PER_PAGE && (map->used[b] & (1U << j)))
                    key = map->keys[b][j];
            }
            map->docKeys[first + i] = key;
        }
        block = BM25PageGetOpaque(page)->nextblkno;
        UnlockReleaseBuffer(buf);
        first += count;
    }
    map->bmNode = bm->rd_node;
    map->docs = meta.nextDocId;
}

/* Pin through both serial branches. Never wait for another reader or
 * builder, including nested queries. WAL traffic disables reuse. */
static HybridKeys* hybrid_acquire_keys(Relation heap, Relation bm, Oid pk, AttrNumber att, Snapshot snapshot, AttrNumber column)
{
    HybridKeys* map = &sharedHybridKeys;
    int n = __atomic_load_n(&map->readers, __ATOMIC_RELAXED);
    while (n >= 0) {
        if (!__atomic_compare_exchange_n(&map->readers, &n, n+1, true, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED))
            continue;
        XLogRecPtr lsn = GetXLogInsertRecPtr();
        if ((!column || map->flatColumn == column) && map->lsn == lsn && map->pk == pk && map->att == att &&
            map->heapOid == RelationGetRelid(heap) && RelFileNodeEquals(map->heap, heap->rd_node))
            return map;
        __atomic_fetch_sub(&map->readers, 1, __ATOMIC_RELEASE);
        if (lsn != hybridQuietLSN) {
            hybridQuietLSN = lsn;
            hybridQuietCalls = 0;
            return NULL;
        }
        if (++hybridQuietCalls < 16)
            return NULL;
        hybridQuietCalls = 0;
        n = 0;
        if (!__atomic_compare_exchange_n(&map->readers, &n, -1, false, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED))
            return NULL;
        map->pk = InvalidOid;
        PG_TRY();
        {
            bool complete = hybrid_fill_keys(heap, pk, att, snapshot, map, column);
            if (complete)
                hybrid_fill_doc_keys(bm, map);
            if (complete && GetXLogInsertRecPtr() == lsn) {
                map->lsn = lsn;
                map->heap = heap->rd_node;
                map->heapOid = RelationGetRelid(heap);
                map->att = att;
                map->flatColumn = column;
                map->pk = pk;
            }
        }
        PG_CATCH();
        {
            __atomic_store_n(&map->readers, 0, __ATOMIC_RELEASE);
            PG_RE_THROW();
        }
        PG_END_TRY();
        bool valid = OidIsValid(map->pk);
        __atomic_store_n(&map->readers, valid ? 1 : 0, __ATOMIC_RELEASE);
        return valid ? map : NULL;
    }
    return NULL;
}

static inline bool hybrid_find_key(const HybridKeys* keys, BlockNumber b, uint32 off, int32* key)
{
    if (b >= HYBRID_KEY_PAGES || off >= HYBRID_KEYS_PER_PAGE || !(keys->used[b] & (1U << off)))
        return false;
    *key = keys->keys[b][off];
    return true;
}

/* An execution-local superset of live matches. No cross-query state is
 * retained. Compare index root TIDs, never the replacement HOT member. */
struct HybridTidScope {
    IndexScanDesc text;
    IndexScanDesc vector;
    uint8* blocks;
    BlockNumber pages;
    HybridKeys* keys;
    int32 bound;
    bool filter;
    Buffer vm;
    IndexScanDesc flatScan;
    uint16* picks;
    int pos;
    int length;
};
static THR_LOCAL HybridTidScope* activeHybridMask = NULL;
static THR_LOCAL IndexScanDesc hybridAnnScan = NULL;

bool HybridIsSerialAnn(IndexScanDesc scan)
{
    return scan != NULL && scan == hybridAnnScan;
}
static const uint32 HYBRID_TID_BYTES = (MaxHeapTuplesPerPage + 7) / 8;
bool HybridTidMaskEnabled(IndexScanDesc scan)
{
    HybridTidScope* s = activeHybridMask;
    return s && scan && (!s->keys || s->filter) && (scan == s->text || scan == s->vector);
}
bool HybridTidMaskMayMatch(IndexScanDesc scan, ItemPointer tid)
{
    if (!HybridTidMaskEnabled(scan) || !ItemPointerIsValid(tid))
        return true;
    HybridTidScope* s = activeHybridMask;
    BlockNumber b = ItemPointerGetBlockNumber(tid);
    uint32 off = ItemPointerGetOffsetNumber(tid) - 1U;
    if (s->keys) {
        int32 id;
        return !hybrid_find_key(s->keys, b, off, &id) || id <= s->bound;
    }
    if (b >= s->pages || off >= MaxHeapTuplesPerPage)
        return true;
    return (s->blocks[b * HYBRID_TID_BYTES + (off >> 3)] & (1U << (off & 7))) != 0;
}

const ItemPointerData* HybridDocumentTids(IndexScanDesc scan, uint32 limit)
{
    HybridTidScope* s = activeHybridMask;
    if (s && s->text == scan && s->keys && s->keys->docs == limit &&
        RelFileNodeEquals(s->keys->bmNode, scan->indexRelation->rd_node) &&
        s->keys->lsn == GetXLogInsertRecPtr())
        return s->keys->docTids;
    return NULL;
}

bool HybridMarkExcluded(IndexScanDesc scan, uint32 limit, unsigned char* mask)
{
    HybridTidScope* s = activeHybridMask;
    if (!s || s->text != scan || !s->keys || !s->filter || s->keys->docs != limit ||
        !RelFileNodeEquals(s->keys->bmNode, scan->indexRelation->rd_node) ||
        s->keys->lsn != GetXLogInsertRecPtr())
        return false;
    const int32* keys = s->keys->docKeys;
    for (uint32 i = 0; i < limit; i += 8) {
        uint8 bits = 0;
        for (uint32 j = 0; j < Min(limit - i, 8U); j++)
            bits |= (uint8)((keys[i + j] > s->bound) << j);
        mask[i >> 3] |= bits;
    }
    return true;
}

static bool hybrid_key_projection(Plan* plan, AttrNumber att)
{
    if (list_length(plan->targetlist) != 2 || !hybrid_rank_only_projection(plan->targetlist, true))
        return false;
    TargetEntry* id = (TargetEntry*)linitial(plan->targetlist);
    return id->resno == 1 && IsA(id->expr, Var) && ((Var*)id->expr)->vartype == INT4OID &&
        ((Var*)id->expr)->varattno == att;
}

static bool hybrid_key_scope(HybridRecallState* state, HybridTidScope* s)
{
    PlanState* t = state->text_state;
    PlanState* v = state->vector_state;
    if (!t || !IsA(t, LimitState) || !t->lefttree || !IsA(t->lefttree, IndexScanState) ||
        !v || !IsA(v, LimitState) || !v->lefttree ||
        !u_sess->datavec_ctx.hnsw_scan_cache_size || IsolationIsSerializable() ||
        g_instance.attr.attr_storage.nvm_attr.enable_nvm || g_instance.smb_cxt.use_smb || RecoveryInProgress() || ENABLE_DMS || ENABLE_DSS ||
        g_instance.attr.attr_security.enable_tde)
        return false;
    IndexScanState* ti = (IndexScanState*)t->lefttree;
    AnnIndexScanState* vi = IsA(v->lefttree, AnnIndexScanState) ? (AnnIndexScanState*)v->lefttree : NULL;
    IndexScanDesc txt = ti->iss_ScanDesc;
    IndexScanDesc vec = vi ? vi->iss_ScanDesc : NULL;
    Relation heap = ti->ss.ss_currentRelation;
    if (!heap || !txt || heap != txt->heapRelation ||
        !txt->opaque || !txt->xs_snapshot || txt->xs_snapshot->satisfies != SNAPSHOT_MVCC ||
        !txt->indexRelation ||
        txt->indexRelation->rd_rel->relam != BM25_AM_OID ||
        !((BM25ScanOpaque)txt->opaque)->skipScoreKeys || ti->ss.isPartTbl ||
        ti->ss.isVersionScan || RELATION_HAS_BUCKET(heap) ||
        heap->rd_rel->relkind != RELKIND_RELATION || !RelationIsAstoreFormat(heap) ||
        !RelationIsPermanent(heap) || IsSegmentFileNode(heap->rd_node) ||
        heap->rd_rel->relpages <= 0 || heap->rd_rel->relpages > HYBRID_KEY_PAGES ||
        heap->rd_rel->relallvisible == 0 || heap->rd_att->natts > 32)
        return false;
    AttrNumber att = ((HybridRecall*)state->ps.plan)->id_resno;
    Plan* text = t->lefttree->plan;
    Plan* ann = v->lefttree->plan;
    if (att <= 0 || att > heap->rd_att->natts || !hybrid_key_projection(text, att))
        return false;
    if (vec && (heap != vec->heapRelation || txt->xs_snapshot != vec->xs_snapshot ||
        !vec->indexRelation || vec->indexRelation->rd_rel->relam != HNSW_AM_OID ||
        vi->ss.isPartTbl || vi->ss.isVersionScan || !hybrid_key_projection(ann, att) ||
        !equal(text->qual, ann->qual) || ((AnnIndexScan*)ann)->indexqual != NIL ||
        ((AnnIndexScan*)ann)->indexqualorig != NIL || ((AnnIndexScan*)ann)->is_partial))
        vec = NULL;
    if (text->qual) {
        OpExpr* op = (OpExpr*)linitial(text->qual);
        if (list_length(text->qual) != 1 || !IsA(op, OpExpr) || op->opno != INT4LEOID ||
            op->opfuncid != F_INT4LE || !IsA(linitial(op->args), Var) ||
            ((Var*)linitial(op->args))->varattno != att || !IsA(lsecond(op->args), Const))
            return false;
        Const* limit = (Const*)lsecond(op->args);
        if (limit->constisnull || limit->consttype != INT4OID)
            return false;
        s->bound = DatumGetInt32(limit->constvalue);
        s->filter = text->plan_rows <= 0.70 * heap->rd_rel->reltuples;
    }
    Oid pk = RelationGetPrimaryKeyIndex(heap);
    if (!OidIsValid(pk))
        return false;
    s->text = txt;
    s->vector = vec;
    s->vm = InvalidBuffer;
    FuncExpr* score = hybrid_flat_score(v);
    AttrNumber column = score ? ((Var*)linitial(score->args))->varattno : 0;
    s->keys = hybrid_acquire_keys(heap, txt->indexRelation, pk, att, txt->xs_snapshot, column);
    return s->keys != NULL;
}

/* Called after the AM's runtime keys have been initialized. Only the key
 * column is referenced by projection or quals. The regular ExecScan still
 * evaluates both, including the filter, before Limit counts survivors. */
bool HybridReadKeySlot(IndexScanDesc scan, ScanDirection direction, TupleTableSlot* slot, bool* currentWrite)
{
    HybridTidScope* s = activeHybridMask;
    if (!scan || !s || !s->keys || (scan != s->text && scan != s->vector))
        return false;
    ItemPointer tid;
    while ((tid = index_getnext_tid(scan, direction)) != NULL) {
        CHECK_FOR_INTERRUPTS();
        BlockNumber b = ItemPointerGetBlockNumber(tid);
        int32 id;
        if (!scan->xs_recheck && hybrid_find_key(s->keys, b, ItemPointerGetOffsetNumber(tid) - 1U, &id) &&
            s->keys->lsn == GetXLogInsertRecPtr() && visibilitymap_test(scan->heapRelation, b, &s->vm)) {
            PredicateLockPage(scan->heapRelation, b, scan->xs_snapshot);
            ExecClearTuple(slot);
            MemSet(slot->tts_isnull, true, slot->tts_tupleDescriptor->natts * sizeof(bool));
            slot->tts_values[s->keys->att - 1] = Int32GetDatum(id);
            slot->tts_isnull[s->keys->att - 1] = false;
            ExecStoreVirtualTuple(slot);
            return true;
        }
        HeapTuple tuple = (HeapTuple)IndexFetchTuple(scan, currentWrite);
        if (tuple != NULL) {
            ExecStoreTuple(tuple, slot, scan->xs_cbuf, false);
            return true;
        }
    }
    ExecClearTuple(slot);
    return true;
}

static void hybrid_select_flat(HybridRecallState* state, HybridTidScope* scope)
{
    HybridFlat* f = &hybridFlat;
    if (!scope->keys || !scope->filter || !f->count ||
        scope->keys->lsn != GetXLogInsertRecPtr())
        return;
    FuncExpr* score = hybrid_flat_score(state->vector_state);
    if (!score || ((Var*)linitial(score->args))->varattno != f->column)
        return;
    IndexScanState* node = (IndexScanState*)state->vector_state->lefttree->lefttree;
    IndexScanDesc scan = node->iss_ScanDesc;
    IndexScan* plan = (IndexScan*)node->ss.ps.plan;
    if (!scan || !scan->indexRelation || scan->heapRelation != scope->text->heapRelation ||
        scan->xs_snapshot != scope->text->xs_snapshot || plan->indexid != scope->keys->pk ||
        RelationGetRelid(scan->indexRelation) != plan->indexid || list_length(plan->indexqualorig) != 1 ||
        node->ss.isPartTbl || node->ss.isVersionScan)
        return;
    /* Only the exact branch generated by hybrid_plan_branch has
     * vector_ne(column, zero) as its sole residual filter. */
    if (list_length(plan->scan.plan.qual) != 1)
        return;
    FuncExpr* nonzero = (FuncExpr*)linitial(plan->scan.plan.qual);
    if (!IsA(nonzero, FuncExpr) || nonzero->funcid != F_VECTOR_NE || list_length(nonzero->args) != 2 ||
        !IsA(linitial(nonzero->args), Var) || ((Var*)linitial(nonzero->args))->varattno != f->column ||
        !IsA(lsecond(nonzero->args), Const))
        return;
    Const* zero = (Const*)lsecond(nonzero->args);
    if (zero->constisnull || zero->consttype != VECTOROID)
        return;
    Vector* z = DatumGetVector(zero->constvalue);
    if (z->dim != f->dim)
        return;
    for (int i = 0; i < z->dim; i++)
        if (z->x[i] != 0)
            return;
    OpExpr* cond = (OpExpr*)linitial(plan->indexqualorig);
    if (!IsA(cond, OpExpr) || cond->opno != INT4LEOID || list_length(cond->args) != 2 ||
        !IsA(linitial(cond->args), Var) ||
        ((Var*)linitial(cond->args))->varattno != scope->keys->att || !IsA(lsecond(cond->args), Const))
        return;
    Const* bound = (Const*)lsecond(cond->args);
    if (bound->constisnull || DatumGetInt32(bound->constvalue) != scope->bound)
        return;
    Node* arg = (Node*)lsecond(score->args);
    Datum d;
    if (IsA(arg, Const)) {
        Const* c = (Const*)arg;
        if (c->consttype != VECTOROID || c->constisnull)
            return;
        d = c->constvalue;
    } else if (IsA(arg, Param)) {
        Param* p = (Param*)arg;
        ParamListInfo info = node->ss.ps.state->es_param_list_info;
        if (p->paramkind != PARAM_EXTERN || !info || p->paramid < 1 || p->paramid > info->numParams)
            return;
        ParamExternData* value = &info->params[p->paramid-1];
        if (value->ptype != VECTOROID || value->isnull)
            return;
        d = value->value;
    } else
        return;
    Vector* q = DatumGetVector(d);
    int n = 0;
    while ((unsigned)n < f->count && f->keys[n] <= scope->bound)
        ++n;
    int k = state->vector_limit;
    if (q->dim != f->dim || k < 1 || k >= n || n > 4096)
        return;
    float* scores = (float*)palloc(sizeof(float)*n*2);
    float minScore = HybridHalfThreshold(f->dim, q->x, f->values, n, k, scores);
    if (minScore >= -2 && scope->keys->lsn == GetXLogInsertRecPtr()) {
        scope->picks = (uint16*)MemoryContextAlloc(state->candidate_cxt, sizeof(uint16)*n);
        for (int i = 0; i < n; ++i) {
            if (scores[i] >= minScore)
                scope->picks[scope->length++] = i;
        }
        scope->flatScan = scan;
    }
    pfree(scores);
}

bool HybridReadExactSlot(IndexScanDesc scan, TupleTableSlot* slot, bool* currentWrite)
{
    HybridTidScope* s = activeHybridMask;
    if (!scan || !s || s->flatScan != scan)
        return false;
    while (s->pos < s->length) {
        scan->xs_ctup.t_self = hybridFlat.tids[s->picks[s->pos++]];
        HeapTuple tuple = (HeapTuple)IndexFetchTuple(scan, currentWrite);
        if (tuple != NULL) {
            ExecStoreTuple(tuple, slot, scan->xs_cbuf, false);
            return true;
        }
    }
    ExecClearTuple(slot);
    return true;
}

static bool hybrid_build_mask(HybridRecallState* state, HybridTidScope* s)
{
    PlanState* t = state->text_state;
    if (t == NULL || !IsA(t, LimitState) || !t->lefttree || !IsA(t->lefttree, IndexScanState))
        return false;
    IndexScanState* ti = (IndexScanState*)t->lefttree;
    IndexScanDesc txt = ti->iss_ScanDesc;
    if (!txt || !txt->opaque || !txt->xs_snapshot || txt->xs_snapshot->satisfies != SNAPSHOT_MVCC ||
        !txt->indexRelation || txt->indexRelation->rd_rel->relam != BM25_AM_OID ||
        !((BM25ScanOpaque)txt->opaque)->skipScoreKeys)
        return false;
    Relation rel = ti->ss.ss_currentRelation;
    if (!rel || rel != txt->heapRelation || RELATION_HAS_BUCKET(rel) ||
        rel->rd_rel->relkind != RELKIND_RELATION || !RelationIsAstoreFormat(rel) ||
        ti->ss.isPartTbl || !rel->rd_rel->relhasindex)
        return false;
    Plan* plan = t->lefttree->plan;
    if (list_length(plan->qual) != 1 || rel->rd_rel->reltuples <= 0 ||
        plan->plan_rows > 0.70 * rel->rd_rel->reltuples)
        return false;
    OpExpr* op = (OpExpr*)linitial(plan->qual);
    if (!IsA(op, OpExpr) || op->opno != INT4LEOID || op->opfuncid != F_INT4LE ||
        list_length(op->args) != 2 || !IsA(linitial(op->args), Var) || !IsA(lsecond(op->args), Const))
        return false;
    Var* var = (Var*)linitial(op->args);
    Const* maxKey = (Const*)lsecond(op->args);
    if (var->vartype != INT4OID || maxKey->constisnull || maxKey->consttype != INT4OID)
        return false;
    Oid oid = RelationGetPrimaryKeyIndex(rel);
    if (!OidIsValid(oid))
        return false;
    BlockNumber nblocks = RelationGetNumberOfBlocks(rel);
    Size bytes = (Size)nblocks * HYBRID_TID_BYTES;
    if (nblocks == 0 || bytes > 512 * 1024 ||
        bytes > (Size)u_sess->datavec_ctx.hybrid_recall_max_candidate_memory_kb * 128)
        return false;
    Relation idx = index_open(oid, AccessShareLock);
    if (idx->rd_rel->relam != BTREE_AM_OID || !IndexIsValid(idx->rd_index) ||
        !idx->rd_index->indisprimary || idx->rd_index->indcheckxmin ||
        idx->rd_index->indnatts != 1 || idx->rd_index->indkey.values[0] != var->varattno ||
        idx->rd_opfamily[0] != INTEGER_BTREE_FAM_OID || idx->rd_indoption[0] != 0 ||
        RelationGetIndexPredicate(idx) != NIL) {
        index_close(idx, AccessShareLock);
        return false;
    }
    s->blocks = (uint8*)MemoryContextAllocZero(state->candidate_cxt, bytes);
    s->pages = nblocks;
    s->text = txt;
    s->vector = NULL;
    PlanState* v = state->vector_state;
    if (v && IsA(v, LimitState) && v->lefttree && IsA(v->lefttree, AnnIndexScanState)) {
        AnnIndexScanState* vi = (AnnIndexScanState*)v->lefttree;
        IndexScanDesc vec = vi->iss_ScanDesc;
        if (vec && vec->heapRelation == rel && vec->xs_snapshot == txt->xs_snapshot &&
            vec->indexRelation && vec->indexRelation->rd_rel->relam == HNSW_AM_OID &&
            equal(plan->qual, v->lefttree->plan->qual))
            s->vector = vec;
    }
    ScanKeyData key;
    ScanKeyInit(&key, 1, BTLessEqualStrategyNumber, F_INT4LE, maxKey->constvalue);
    IndexScanDesc scan = index_beginscan(rel, idx, txt->xs_snapshot, 1, 0);
    index_rescan(scan, &key, 1, NULL, 0);
    bool valid = true;
    uint32 count = 0;
    ItemPointer tid;
    while ((tid = index_getnext_tid(scan, ForwardScanDirection)) != NULL) {
        if (++count > 65536 || !ItemPointerIsValid(tid)) {
            valid = false;
            break;
        }
        BlockNumber b = ItemPointerGetBlockNumber(tid);
        uint32 off = ItemPointerGetOffsetNumber(tid) - 1U;
        if (b < nblocks && off < MaxHeapTuplesPerPage)
            s->blocks[b * HYBRID_TID_BYTES + (off >> 3)] |= (uint8)(1U << (off & 7));
        if ((count & 255) == 0)
            CHECK_FOR_INTERRUPTS();
    }
    index_endscan(scan);
    index_close(idx, AccessShareLock);
    if (!valid)
        pfree_ext(s->blocks);
    return valid;
}

/*
 * A task worker owns a copy of the branch, not the HybridRecall parent state.
 * Re-prove rank-only use on its initialized descriptor before the first Run.
 * The planner's RRF-only score elision leaves a typed NULL in column 2; the
 * shared branch proof checks it and rejects filters, expression consumers,
 * partitions and non-BM25 scans.  Do not share descriptors or a session GUC
 * with the leader, and do not opt ordinary/recursive Streams into this path.
 */
void ExecEnableHybridRecallWorkerRankOnly(const Stream* stream, PlanState* branch)
{
    if (stream == NULL || !stream->is_task_parallel || stream->task_group_id != 1 ||
        stream->task_branch_id != 0 || stream->type != STREAM_REDISTRIBUTE ||
        stream->smpDesc.distriType != LOCAL_ROUNDROBIN ||
        stream->smpDesc.producerDop != 1 || stream->smpDesc.consumerDop != 1 ||
        stream->is_sorted || stream->sort != NULL || stream->distribute_keys != NIL ||
        stream->scan.plan.qual != NIL || stream->scan.plan.initPlan != NIL ||
        stream->scan.plan.righttree != NULL ||
        !hybrid_rank_only_projection(stream->scan.plan.targetlist, false))
        return;

    hybrid_enable_rank_only_bm25_branch(branch);
}

/* ----------------------------------------------------------------
 *		ExecInitHybridRecall
 * ----------------------------------------------------------------
 */
HybridRecallState* ExecInitHybridRecall(HybridRecall* node, EState* estate, int eflags)
{
    /* Cursor mark/restore and backward scan are out of scope for V1
     * (design doc §1.3); reject them here rather than misbehave later. */
    Assert(!(eflags & (EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK)));

    /* A generic/cached plan can outlive a session-level SET enable_hybrid_recall=off.  Do not
     * execute its branch workers after rollback; callers must replan, while
     * hybrid_search_v2 itself selects legacy SQL before creating a marker. */
    if (!u_sess->attr.attr_sql.enable_hybrid_recall)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("HybridRecall is disabled by enable_hybrid_recall"),
                 errhint("Discard the cached plan or enable HybridRecall before retrying.")));

    if (node->plan.lefttree == NULL || node->plan.righttree == NULL)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall requires both text and vector branch plans")));

    HybridRecallState* state = makeNode(HybridRecallState);
    state->ps.plan = (Plan*)node;
    state->ps.state = estate;
    state->ps.type = T_HybridRecallState;
    state->ps.ExecProcNode = ExecHybridRecall;

    /* lefttree = text branch, righttree = vector branch (design doc §6.2) */
    state->text_state = ExecInitNode(node->plan.lefttree, estate, eflags);
    state->vector_state = ExecInitNode(node->plan.righttree, estate, eflags);
    /* standard PlanState child pointers so explain/planstate walkers
     * (outerPlanState/innerPlanState) see both branches */
    state->ps.lefttree = state->text_state;
    state->ps.righttree = state->vector_state;

    ExecAssignExprContext(estate, &state->ps);
    hybrid_map_planner_vars(node);

    /* P2-4 defensive common-filter recheck.  Vars now address the common
     * branch tuple through OUTER_VAR, including hidden WHERE-only payload. */
    if (estate->es_is_flt_frame)
        state->ps.qual = (List*)ExecInitQualByFlatten(node->recheck_quals, (PlanState*)state);
    else
        state->ps.qual = (List*)ExecInitExprByRecursion((Expr*)node->recheck_quals, (PlanState*)state);

    /*
     * Branch schema contract: children output (doc_id, branch score,
     * payload...); the Plan pins positions via resnos, and the executor
     * validates the actual runtime types instead of guessing by name.
     */
    TupleDesc text_desc = state->text_state->ps_ResultTupleSlot->tts_tupleDescriptor;
    TupleDesc vector_desc = state->vector_state->ps_ResultTupleSlot->tts_tupleDescriptor;

    AttrNumber branch_id_resno = node->plan.targetlist == NIL ? node->id_resno : 1;
    if (branch_id_resno < 1 || branch_id_resno > text_desc->natts || branch_id_resno > vector_desc->natts)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall id_resno %d is outside the branch targetlists", branch_id_resno)));

    Oid id_type = text_desc->attrs[branch_id_resno - 1].atttypid;
    if (vector_desc->attrs[branch_id_resno - 1].atttypid != id_type)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall branches disagree on the doc key type")));

    /* The hash, equality and ordering operators must use the same collation.
     * Keep it in executor state and self-describing hash keys, not the Plan. */
    state->id_collation = text_desc->attrs[branch_id_resno - 1].attcollation;
    if (vector_desc->attrs[branch_id_resno - 1].attcollation != state->id_collation)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall branches disagree on the doc key collation")));
    if (OidIsValid(get_typcollation(id_type)) && !OidIsValid(state->id_collation))
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall requires a collation for the doc key type")));

    /* Score columns are diagnostic only (rank drives fusion), so float4 or
     * float8 are both fine and a missing column (resno 0) is tolerated. */
    if (node->text_score_resno > text_desc->natts ||
        (node->text_score_resno >= 1 &&
         text_desc->attrs[node->text_score_resno - 1].atttypid != FLOAT8OID &&
         text_desc->attrs[node->text_score_resno - 1].atttypid != FLOAT4OID))
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall text branch must supply a float4/float8 score column")));
    if (node->vector_distance_resno > vector_desc->natts ||
        (node->vector_distance_resno >= 1 &&
         vector_desc->attrs[node->vector_distance_resno - 1].atttypid != FLOAT8OID &&
         vector_desc->attrs[node->vector_distance_resno - 1].atttypid != FLOAT4OID))
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall vector branch must supply a float4/float8 distance column")));

    state->id_tcache = lookup_type_cache(id_type,
                                         TYPECACHE_HASH_PROC | TYPECACHE_EQ_OPR | TYPECACHE_LT_OPR);
    if (!OidIsValid(state->id_tcache->hash_proc) || !OidIsValid(state->id_tcache->eq_opr) ||
        !OidIsValid(state->id_tcache->lt_opr))
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall doc key type %u lacks hash/eq/lt operators", id_type)));

    if (node->final_topk == NULL || node->text_candidates == NULL || node->vector_candidates == NULL)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("HybridRecall requires final_topk and both candidate limit expressions")));

    /*
     * Candidate limits are Plan Exprs and must be re-evaluated on every
     * execution (parameterized LIMIT, design doc §7.5); fused values are
     * read at BUILD start.
     */
    state->final_topk_state = ExecInitExpr((Expr*)node->final_topk, (PlanState*)state);
    state->text_candidates_state = ExecInitExpr((Expr*)node->text_candidates, (PlanState*)state);
    state->vector_candidates_state = ExecInitExpr((Expr*)node->vector_candidates, (PlanState*)state);

    /* Result layout: the PLAN targetlist (query tlist, marker already a
     * Const). The executor materializes each entry: Var -> stored candidate
     * tuple attribute, Const -> constant. The vehicle's 5-column contract
     * remains supported when plan->targetlist is NIL (handmade plans). */
    if (node->plan.targetlist != NIL) {
        TupleDesc result_desc = ExecTypeFromTL(node->plan.targetlist, false);
        ExecInitResultTupleSlot(estate, &state->ps);
        ExecSetSlotDescriptor(state->ps.ps_ResultTupleSlot, result_desc);
    } else {
        TupleDesc result_desc;
        result_desc = CreateTemplateTupleDesc(5, false);
        TupleDescInitEntry(result_desc, (AttrNumber)1, "doc_id", id_type, -1, 0);
        TupleDescInitEntryCollation(result_desc, (AttrNumber)1, state->id_collation);
        TupleDescInitEntry(result_desc, (AttrNumber)2, "source_mask", INT4OID, -1, 0);
        TupleDescInitEntry(result_desc, (AttrNumber)3, "text_rank", INT4OID, -1, 0);
        TupleDescInitEntry(result_desc, (AttrNumber)4, "vector_rank", INT4OID, -1, 0);
        TupleDescInitEntry(result_desc, (AttrNumber)5, "hybrid_score", FLOAT8OID, -1, 0);
        ExecInitResultTupleSlot(estate, &state->ps);
        ExecSetSlotDescriptor(state->ps.ps_ResultTupleSlot, result_desc);
    }
    state->ps.ps_ProjInfo = NULL;

    /* Candidates live in a dedicated context so that End/Rescan can drop
     * dedup hash, payload copies and the output array in one shot. */
    state->candidate_cxt = AllocSetContextCreate(estate->es_query_cxt,
                                                 "HybridRecallCandidates",
                                                 ALLOCSET_DEFAULT_MINSIZE,
                                                 ALLOCSET_DEFAULT_INITSIZE,
                                                 ALLOCSET_DEFAULT_MAXSIZE);

    state->phase = HYBRID_PHASE_BUILD;
    state->by_doc_id = NULL;
    state->final_heap = NULL;
    state->output = NULL;
    state->output_count = 0;
    state->output_pos = 0;
    state->text_rows = 0;
    state->vector_rows = 0;
    state->dedup_rows = 0;
    state->final_rows = 0;
    state->actual_parallel = node->parallel_branches &&
        IsA(node->plan.lefttree, Stream) && IsA(node->plan.righttree, Stream);
    state->serial_fallback = false;

    /* Validate during ExecutorStart as well as BUILD.  An outer LIMIT 0 does
     * not call its child, but a parameterized HybridRecall limit must still
     * obey the same non-NULL, positive and candidate-cap contract. */
    hybrid_validate_options(state);
    hybrid_enable_rank_only_bm25(state);

    return state;
}

/* Evaluate one candidate-limit Expr; validate the resource contract.
 * Const limits (the common shape) take a direct fast path - no econtext. */
static int64 hybrid_eval_limit(HybridRecallState* node, Expr* expr, ExprState** expr_state, const char* name)
{
    int64 result;

    if (expr != NULL && IsA(expr, Const) && !((Const*)expr)->constisnull) {
        result = DatumGetInt64(((Const*)expr)->constvalue);
    } else {
        bool is_null = false;
        /* PARAM_EXTERN needs the owning PlanState expression context to
         * reach EState::es_param_list_info.  Passing NULL happened to work
         * for Const-only plans but is invalid for P2-7 generic plans. */
        Datum val = ExecEvalExpr(*expr_state, node->ps.ps_ExprContext, &is_null);

        if (is_null)
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                            errmsg("HybridRecall %s must not be NULL", name)));
        result = DatumGetInt64(val);
    }
    if (result < 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("HybridRecall %s must be non-negative, got %ld", name, result)));
    return result;
}

static void hybrid_validate_options(HybridRecallState* node)
{
    HybridRecall* plan = (HybridRecall*)node->ps.plan;

    node->final_topk = hybrid_eval_limit(node, plan->final_topk, &node->final_topk_state, "final_topk");
    node->text_limit = hybrid_eval_limit(node, plan->text_candidates, &node->text_candidates_state, "text_candidates");
    node->vector_limit = hybrid_eval_limit(node, plan->vector_candidates, &node->vector_candidates_state, "vector_candidates");

    if (node->final_topk < 1)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("HybridRecall final_topk must be >= 1")));
    if (node->final_topk > u_sess->attr.attr_sql.hybrid_recall_max_final_topk)
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("HybridRecall final_topk exceeds configured limit"),
                 errdetail("final_topk=%ld limit=%d",
                           node->final_topk,
                           u_sess->attr.attr_sql.hybrid_recall_max_final_topk)));
    /* A branch cap below the final K cannot produce the final K rows. */
    if (node->text_limit < node->final_topk || node->vector_limit < node->final_topk)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("HybridRecall branch candidate caps must be >= final_topk")));
    if (node->text_limit > u_sess->attr.attr_sql.hybrid_recall_max_candidates_branch ||
        node->vector_limit > u_sess->attr.attr_sql.hybrid_recall_max_candidates_branch)
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("HybridRecall branch candidates exceed configured limit"),
                 errdetail("text=%ld vector=%ld branch_limit=%d",
                           node->text_limit, node->vector_limit,
                           u_sess->attr.attr_sql.hybrid_recall_max_candidates_branch)));
    if (node->text_limit + node->vector_limit >
        u_sess->attr.attr_sql.hybrid_recall_max_candidates_total)
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("HybridRecall total candidates exceed configured limit"),
                 errdetail("text=%ld vector=%ld total_limit=%d",
                           node->text_limit, node->vector_limit,
                           u_sess->attr.attr_sql.hybrid_recall_max_candidates_total)));
    if (!isfinite(plan->rrf_k) || !isfinite(plan->text_weight) || !isfinite(plan->vector_weight) ||
        plan->rrf_k <= 0.0 || plan->text_weight < 0.0 || plan->vector_weight < 0.0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("HybridRecall RRF parameters are invalid")));
}

static double hybrid_get_float_column(TupleTableSlot* slot, AttrNumber resno, bool* isnull)
{
    Datum value = heap_slot_getattr(slot, resno, isnull);
    if (*isnull)
        return 0.0;

    Oid type = slot->tts_tupleDescriptor->attrs[resno - 1].atttypid;
    if (type == FLOAT4OID)
        return (double)DatumGetFloat4(value);
    Assert(type == FLOAT8OID);
    return DatumGetFloat8(value);
}

/* Insert-or-merge one branch row. Rank is the 1-based position inside the
 * branch stream (index order == recall order, design doc §3.4). */
static void hybrid_upsert_candidate(HybridRecallState* node, TupleTableSlot* slot, bool is_text, uint32 rank)
{
    HybridRecall* plan = (HybridRecall*)node->ps.plan;
    /* Stream-delivered slots are lazily deformed (tts_nvalid==0); the
     * canonical accessor deforms on demand - direct tts_values reads
     * are only valid for materialized slots. */
    bool id_isnull = false;
    AttrNumber branch_id_resno = plan->plan.targetlist == NIL ? plan->id_resno : 1;
    Datum id = heap_slot_getattr(slot, branch_id_resno, &id_isnull);
    if (id_isnull)
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                        errmsg("HybridRecall doc key must not be NULL (V1 requires a stable non-null key)"),
                        errdetail("branch=%s natts=%d nvalid=%d id_resno=%d",
                                  is_text ? "text" : "vector",
                                  slot->tts_tupleDescriptor ? slot->tts_tupleDescriptor->natts : -1,
                                  slot->tts_nvalid, branch_id_resno)));

    bool found = false;
    HybridCandKey key;
    key.id = id;
    key.type_id = node->id_tcache->type_id;
    key.collation = node->id_collation;
    HybridCandEntry* entry = (HybridCandEntry*)hash_search(node->by_doc_id, &key, HASH_ENTER, &found);

    if (!found) {
        /* first hit owns the payload copy and the doc-key copy */
        MemoryContext old = MemoryContextSwitchTo(node->candidate_cxt);
        entry->cand.id = !node->id_tcache->typbyval
                             ? datumCopy(id, false, node->id_tcache->typlen)
                             : id;
        entry->cand.id_isnull = false;
        entry->cand.source_mask = 0;
        entry->cand.text_rank = 0;
        entry->cand.vector_rank = 0;
        entry->cand.text_score = 0.0;
        entry->cand.vector_distance = 0.0;
        entry->cand.hybrid_score = 0.0;
        /* Two columns mean only id and the private branch score. The
         * latter is never a payload Var. Keep the owned id and rebuild
         * the common slot only when needed for recheck or projection. */
        bool idOnly = plan->fusion == HYBRID_FUSION_RRF && plan->plan.targetlist != NIL &&
            node->text_state->ps_ResultTupleSlot->tts_tupleDescriptor->natts == 2 &&
            node->vector_state->ps_ResultTupleSlot->tts_tupleDescriptor->natts == 2 &&
            node->id_tcache->type_id == INT4OID;
        entry->cand.tuple = idOnly ? NULL : ExecCopySlotMinimalTuple(slot);
        /* Dynahash copied the transient slot Datum into its key.  Point a
         * pass-by-reference key at the durable candidate-context copy before
         * the branch slot can be reused.  The value and therefore hash bucket
         * are unchanged. */
        entry->key.id = entry->cand.id;
        (void)MemoryContextSwitchTo(old);
        node->dedup_rows++;
        hybrid_check_candidate_memory(node);
    } else {
        /* same-branch duplicate doc key: keep the better (earlier) rank */
        if ((is_text && entry->cand.text_rank != 0) || (!is_text && entry->cand.vector_rank != 0))
            return;
    }

    if (is_text) {
        entry->cand.text_rank = rank;
        entry->cand.source_mask |= 1;
        bool score_null = false;
        if (plan->text_score_resno >= 1) {
            entry->cand.text_score = hybrid_get_float_column(slot, plan->text_score_resno, &score_null);
        }
    } else {
        entry->cand.vector_rank = rank;
        entry->cand.source_mask |= 2;
        bool dist_null = false;
        if (plan->vector_distance_resno >= 1) {
            entry->cand.vector_distance = hybrid_get_float_column(slot, plan->vector_distance_resno, &dist_null);
        }
    }
}

static bool hybrid_drain_next(HybridRecallState* node, PlanState* branch, bool is_text,
                              uint32* rank, int64 cap)
{
    TupleTableSlot* slot = ExecProcNode(branch);
    if (TupIsNull(slot))
        return false;

    (*rank)++;
    /* Bounded candidates are a hard resource contract (design doc
     * §1.4): a branch overflowing its cap is an error, never a silent
     * growth. */
    if ((int64)(*rank) > cap)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("HybridRecall %s branch exceeded its candidate cap %ld",
                               is_text ? "text" : "vector", cap)));

    /* hybrid_upsert_candidate takes an owned copy of each needed Datum
     * or minimal tuple before ExecProcNode can reuse its result slot. */
    hybrid_upsert_candidate(node, slot, is_text, *rank);
    ResetExprContext(node->ps.ps_ExprContext);
    return true;
}

static void hybrid_consume_polled_slot(HybridRecallState* node, PlanState* branch,
                                       bool is_text, uint32* rank, int64 cap)
{
    TupleTableSlot* slot = branch->ps_ResultTupleSlot;

    (*rank)++;
    if ((int64)(*rank) > cap)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("HybridRecall %s branch exceeded its candidate cap %ld",
                               is_text ? "text" : "vector", cap)));

    /* hybrid_upsert_candidate takes an owned copy of each needed Datum
     * or minimal tuple before ExecProcNode can reuse its result slot. */
    hybrid_upsert_candidate(node, slot, is_text, *rank);
    ResetExprContext(node->ps.ps_ExprContext);
}

static void hybrid_drain_branch(HybridRecallState* node, PlanState* branch, bool is_text, uint64* row_counter)
{
    uint32 rank = 0;
    int64 cap = is_text ? node->text_limit : node->vector_limit;

    while (hybrid_drain_next(node, branch, is_text, &rank, cap))
        CHECK_FOR_INTERRUPTS();

    *row_counter = rank;
}

/*
 * Both local Stream producers are already running in separate task workers.
 * Draining one Stream to EOF before touching the other lets the second
 * producer fill its bounded queue and block, turning real worker overlap into
 * nearly serial parent latency.  Consume one candidate from each live Stream
 * per round so both queues keep making progress.  Rank remains independent
 * per branch, therefore RRF and deterministic tie-breaking are unchanged.
 */
static void hybrid_drain_parallel_branches(HybridRecallState* node)
{
    bool text_done = false;
    bool vector_done = false;
    uint32 text_rank = 0;
    uint32 vector_rank = 0;

    if (!IsA(node->text_state, StreamState) || !IsA(node->vector_state, StreamState))
        ereport(ERROR,
                (errcode(ERRCODE_INTERNAL_ERROR),
                 errmsg("parallel HybridRecall requires two local Stream inputs")));

    while (!text_done || !vector_done) {
        /* Once one producer has reached EOF, there is no ready peer to
         * starve. Use the ordinary blocking Stream receiver for the remaining
         * input: its existing semaphore wakes on data/error/finish, avoiding
         * a 50-us polling delay at each bounded-queue handoff. Keep the same
         * per-branch rank and candidate cap, and still consume through EOF. */
        if (text_done) {
            while (hybrid_drain_next(node, node->vector_state, false, &vector_rank, node->vector_limit))
                CHECK_FOR_INTERRUPTS();
            vector_done = true;
            INSTR_TIME_SET_CURRENT(node->vector_end);
            break;
        }
        if (vector_done) {
            while (hybrid_drain_next(node, node->text_state, true, &text_rank, node->text_limit))
                CHECK_FOR_INTERRUPTS();
            text_done = true;
            INSTR_TIME_SET_CURRENT(node->text_end);
            break;
        }

        bool made_progress = false;

        if (!text_done) {
            StreamPollStatus status = ExecPollLocalStream((StreamState*)node->text_state);
            if (status == STREAM_POLL_DATA) {
                hybrid_consume_polled_slot(
                    node, node->text_state, true, &text_rank, node->text_limit);
                made_progress = true;
            } else if (status == STREAM_POLL_FINISH) {
                text_done = true;
                INSTR_TIME_SET_CURRENT(node->text_end);
                made_progress = true;
            }
        }

        if (!vector_done) {
            StreamPollStatus status = ExecPollLocalStream((StreamState*)node->vector_state);
            if (status == STREAM_POLL_DATA) {
                hybrid_consume_polled_slot(
                    node, node->vector_state, false, &vector_rank, node->vector_limit);
                made_progress = true;
            } else if (status == STREAM_POLL_FINISH) {
                vector_done = true;
                INSTR_TIME_SET_CURRENT(node->vector_end);
                made_progress = true;
            }
        }

        if (!made_progress)
            pg_usleep(50L);
        CHECK_FOR_INTERRUPTS();
    }

    node->text_rows = text_rank;
    node->vector_rows = vector_rank;
}

static void hybrid_restore_payload(TupleTableSlot* slot, HybridCandidate* cand)
{
    if (cand->tuple != NULL) {
        ExecStoreMinimalTuple(cand->tuple, slot, false);
        return;
    }
    ExecClearTuple(slot);
    slot->tts_values[0] = cand->id;
    slot->tts_isnull[0] = false;
    slot->tts_values[1] = (Datum)0;
    slot->tts_isnull[1] = true;
    ExecStoreVirtualTuple(slot);
}

static bool hybrid_recheck_candidate(HybridRecallState* node, HybridCandidate* cand)
{
    if (node->ps.qual == NIL)
        return true;

    TupleTableSlot* payload_slot = node->text_state->ps_ResultTupleSlot;
    hybrid_restore_payload(payload_slot, cand);

    ExprContext* econtext = node->ps.ps_ExprContext;
    TupleTableSlot* saved_outer = econtext->ecxt_outertuple;
    econtext->ecxt_outertuple = payload_slot;
    bool passed = ExecQual(node->ps.qual, econtext, false);
    econtext->ecxt_outertuple = saved_outer;
    ResetExprContext(econtext);
    return passed;
}

/* RRF (design doc §3.4): score = sum of weight / (rrf_k + rank) over the
 * branches that hit the doc; missed branches contribute nothing. */
static void hybrid_fuse(HybridRecallState* node)
{
    HybridRecall* plan = (HybridRecall*)node->ps.plan;
    HASH_SEQ_STATUS seq;
    HybridCandEntry* entry = NULL;

    MemoryContext old = MemoryContextSwitchTo(node->candidate_cxt);
    node->final_heap = binaryheap_allocate((int)node->final_topk, hybrid_heap_compare, node);
    (void)MemoryContextSwitchTo(old);
    hybrid_check_candidate_memory(node);

    hash_seq_init(&seq, node->by_doc_id);
    while ((entry = (HybridCandEntry*)hash_seq_search(&seq)) != NULL) {
        HybridCandidate* cand = &entry->cand;

        /* Both branches already applied the filter.  Rechecking the retained
         * expression here is intentionally defensive: it protects semantics
         * across lossy/in-filter AM behavior and future pushdown changes, and
         * runs before the bounded heap so a rejected candidate is replaced by
         * the next valid one rather than shrinking the final Top-K. */
        if (!hybrid_recheck_candidate(node, cand))
            continue;

        cand->hybrid_score = 0.0;
        if (cand->text_rank != 0)
            cand->hybrid_score += plan->text_weight / (plan->rrf_k + (double)cand->text_rank);
        if (cand->vector_rank != 0)
            cand->hybrid_score += plan->vector_weight / (plan->rrf_k + (double)cand->vector_rank);
        /* NaN policy: lowest relevance, never propagates as NaN. */
        if (isnan(cand->hybrid_score))
            cand->hybrid_score = -1.0;

        if (node->final_heap->bh_size < node->final_topk) {
            binaryheap_add(node->final_heap, PointerGetDatum(cand));
        } else if (node->final_heap->bh_size > 0 &&
                   hybrid_cand_better(node, cand,
                                      (HybridCandidate*)DatumGetPointer(binaryheap_first(node->final_heap))) > 0) {
            (void)binaryheap_remove_first(node->final_heap);
            binaryheap_add(node->final_heap, PointerGetDatum(cand));
        }
    }

    /* Pop order runs worst-to-best; reverse into the output array so
     * output_pos walks best-first. */
    int count = (int)node->final_heap->bh_size;
    node->output = (HybridCandidate**)MemoryContextAlloc(node->candidate_cxt,
                                                         count * sizeof(HybridCandidate*));
    hybrid_check_candidate_memory(node);
    for (int i = count - 1; i >= 0; i--)
        node->output[i] = (HybridCandidate*)DatumGetPointer(binaryheap_remove_first(node->final_heap));
    node->output_count = (uint32)count;
    node->final_rows = (uint64)count;
}

static TupleTableSlot* hybrid_store_result(HybridRecallState* node, HybridCandidate* cand)
{
    TupleTableSlot* slot = node->ps.ps_ResultTupleSlot;
    HybridRecall* plan = (HybridRecall*)node->ps.plan;

    ExecClearTuple(slot);
    if (plan->plan.targetlist == NIL) {
        /* vehicle 5-column contract */
        slot->tts_values[0] = cand->id;
        slot->tts_isnull[0] = false;
        slot->tts_values[1] = Int32GetDatum((int32)cand->source_mask);
        slot->tts_isnull[1] = false;
        slot->tts_values[2] = Int32GetDatum((int32)cand->text_rank);
        slot->tts_isnull[2] = false;
        slot->tts_values[3] = Int32GetDatum((int32)cand->vector_rank);
        slot->tts_isnull[3] = false;
        slot->tts_values[4] = Float8GetDatum(cand->hybrid_score);
        slot->tts_isnull[4] = false;
        return ExecStoreVirtualTuple(slot);
    }

    /* Planner path: Vars address the common branch tuple contract; Consts
     * pass through.  The ORDER BY marker TLE keeps its ressortgroupref after
     * becoming a float8 Const sentinel, so only that exact column is replaced
     * by the fused score (never an unrelated user-selected 0::float8). */
    {
        TupleTableSlot* payload_slot = node->text_state->ps_ResultTupleSlot;
        hybrid_restore_payload(payload_slot, cand);

        ListCell* lc = NULL;
        int i = 0;
        foreach (lc, plan->plan.targetlist) {
            TargetEntry* tle = (TargetEntry*)lfirst(lc);
            if (IsA(tle->expr, Var)) {
                Var* v = (Var*)tle->expr;
                bool isnull = false;
                slot->tts_values[i] = heap_slot_getattr(payload_slot, v->varattno, &isnull);
                slot->tts_isnull[i] = isnull;
            } else if (IsA(tle->expr, Const)) {
                Const* c = (Const*)tle->expr;
                if (tle->ressortgroupref != 0 && c->consttype == FLOAT8OID &&
                    c->constbyval && !c->constisnull &&
                    DatumGetFloat8(c->constvalue) == 0.0) {
                    /* the eliminated marker position */
                    slot->tts_values[i] = Float8GetDatum(cand->hybrid_score);
                    slot->tts_isnull[i] = false;
                } else {
                    slot->tts_values[i] = c->constvalue;
                    slot->tts_isnull[i] = c->constisnull;
                }
            } else {
                slot->tts_isnull[i] = true;
            }
            i++;
        }
    }
    /* Candidate memory is owned by candidate_cxt, which lives until End;
     * no per-row copy is needed. */
    return ExecStoreVirtualTuple(slot);
}

/* ----------------------------------------------------------------
 *		ExecHybridRecall
 * ----------------------------------------------------------------
 */
static TupleTableSlot* ExecHybridRecall(PlanState* state)
{
    HybridRecallState* node = (HybridRecallState*)state;

    if (node->phase == HYBRID_PHASE_BUILD) {
        HASHCTL ctl;

        hybrid_validate_options(node);

        errno_t rc = memset_s(&ctl, sizeof(ctl), 0, sizeof(ctl));
        securec_check(rc, "\0", "\0");
        ctl.keysize = sizeof(HybridCandKey);
        ctl.entrysize = sizeof(HybridCandEntry);
        ctl.hash = hybrid_id_hash;
        ctl.match = hybrid_id_match;
        ctl.hcxt = node->candidate_cxt;
        node->by_doc_id = hash_create("HybridRecallCandidates",
                                      256,
                                      &ctl,
                                      HASH_ELEM | HASH_FUNCTION | HASH_COMPARE | HASH_CONTEXT);
        hybrid_check_candidate_memory(node);

        if (node->actual_parallel) {
            INSTR_TIME_SET_CURRENT(node->text_first_tuple);
            node->vector_first_tuple = node->text_first_tuple;
            hybrid_drain_parallel_branches(node);
        } else {
            INSTR_TIME_SET_CURRENT(node->text_first_tuple);
            HybridTidScope scope = {};
            HybridTidScope* previous = activeHybridMask;
            IndexScanDesc previousAnn = hybridAnnScan;
            bool enabled = hybrid_key_scope(node, &scope) || hybrid_build_mask(node, &scope);
            PG_TRY();
            {
                if (enabled)
                    activeHybridMask = &scope;
                hybrid_drain_branch(node, node->text_state, true, &node->text_rows);
                INSTR_TIME_SET_CURRENT(node->text_end);
                /* The serial consumer owns the hash. Drain in rank order
                 * without copying a second full vector batch for replay. */
                INSTR_TIME_SET_CURRENT(node->vector_first_tuple);
                PlanState* v = node->vector_state;
                if (v && IsA(v, LimitState) && v->lefttree && IsA(v->lefttree, AnnIndexScanState))
                    hybridAnnScan = ((AnnIndexScanState*)v->lefttree)->iss_ScanDesc;
                hybrid_select_flat(node, &scope);
                hybrid_drain_branch(node, node->vector_state, false, &node->vector_rows);
                hybridAnnScan = previousAnn;
                INSTR_TIME_SET_CURRENT(node->vector_end);
                activeHybridMask = previous;
            }
            PG_CATCH();
            {
                if (scope.keys)
                    __atomic_fetch_sub(&scope.keys->readers, 1, __ATOMIC_RELEASE);
                hybridAnnScan = previousAnn;
                activeHybridMask = previous;
                PG_RE_THROW();
            }
            PG_END_TRY();
            if (scope.keys) {
                __atomic_fetch_sub(&scope.keys->readers, 1, __ATOMIC_RELEASE);
                if (BufferIsValid(scope.vm))
                    ReleaseBuffer(scope.vm);
            } else if (enabled) {
                pfree(scope.blocks);
            }
        }
        hybrid_fuse(node);
        INSTR_TIME_SET_CURRENT(node->fusion_time);

        if (u_sess->attr.attr_sql.hybrid_recall_log_summary) {
            /* Deliberately exclude query text, vector values, filters and
             * document keys.  The opt-in GUC prevents per-query log noise;
             * errhidestmt prevents the log collector attaching the SQL text. */
            ereport(LOG,
                    (errmsg("HybridRecall execution summary"),
                     errdetail("strategy=%s final_topk=%ld text_rows=%lu vector_rows=%lu "
                               "deduplicated=%lu output_rows=%lu text_drain_ms=%.3f "
                               "vector_drain_ms=%.3f fusion_ms=%.3f",
                               node->actual_parallel ? "parallel" : "serial",
                               node->final_topk,
                               (unsigned long)node->text_rows,
                               (unsigned long)node->vector_rows,
                               (unsigned long)node->dedup_rows,
                               (unsigned long)node->final_rows,
                               hybrid_elapsed_ms(node->text_first_tuple, node->text_end),
                               hybrid_elapsed_ms(node->vector_first_tuple, node->vector_end),
                               hybrid_elapsed_ms(
                                   INSTR_TIME_GET_MICROSEC(node->text_end) >
                                           INSTR_TIME_GET_MICROSEC(node->vector_end) ?
                                       node->text_end : node->vector_end,
                                   node->fusion_time)),
                     errhidestmt(true)));
        }

        node->phase = HYBRID_PHASE_OUTPUT;
    }

    if (node->phase == HYBRID_PHASE_OUTPUT && node->output_pos < node->output_count)
        return hybrid_store_result(node, node->output[node->output_pos++]);

    node->phase = HYBRID_PHASE_DONE;
    return ExecClearTuple(node->ps.ps_ResultTupleSlot);
}

/* ----------------------------------------------------------------
 *		ExecEndHybridRecall
 * ----------------------------------------------------------------
 */
void ExecEndHybridRecall(HybridRecallState* node)
{
    /* End both branch subtrees; Stream-owned shared contexts are released
     * by the StreamNodeGroup lifecycle, not here (design doc §8.7). */
    ExecEndNode(node->text_state);
    ExecEndNode(node->vector_state);

    if (node->candidate_cxt != NULL) {
        MemoryContextDelete(node->candidate_cxt);
        node->candidate_cxt = NULL;
        node->by_doc_id = NULL;
        node->final_heap = NULL;
        node->output = NULL;
    }
}

/* ----------------------------------------------------------------
 *		ExecReScanHybridRecall
 *
 * Full rebuild on rescan: limits are re-evaluated at BUILD start and the
 * candidate context is recreated, so no state from the previous round
 * survives. The generation-id protocol against late stream tuples lands
 * with P1 (design doc §8.8).
 * ----------------------------------------------------------------
 */
void ExecReScanHybridRecall(HybridRecallState* node)
{
    if (node->candidate_cxt != NULL) {
        MemoryContextDelete(node->candidate_cxt);
        node->candidate_cxt = NULL;
    }
    /* Keep rescans under this operator's node context so WLM/operator memory
     * accounting observes the same ownership tree as the first execution. */
    node->candidate_cxt = AllocSetContextCreate(node->ps.nodeContext,
                                                "HybridRecallCandidates",
                                                ALLOCSET_DEFAULT_MINSIZE,
                                                ALLOCSET_DEFAULT_INITSIZE,
                                                ALLOCSET_DEFAULT_MAXSIZE);
    node->by_doc_id = NULL;
    node->final_heap = NULL;
    node->output = NULL;
    node->output_count = 0;
    node->output_pos = 0;
    node->text_rows = 0;
    node->vector_rows = 0;
    node->dedup_rows = 0;
    node->final_rows = 0;
    INSTR_TIME_SET_ZERO(node->text_first_tuple);
    INSTR_TIME_SET_ZERO(node->text_end);
    INSTR_TIME_SET_ZERO(node->vector_first_tuple);
    INSTR_TIME_SET_ZERO(node->vector_end);
    INSTR_TIME_SET_ZERO(node->fusion_time);
    node->phase = HYBRID_PHASE_BUILD;

    ExecReScan(node->text_state);
    ExecReScan(node->vector_state);
}
