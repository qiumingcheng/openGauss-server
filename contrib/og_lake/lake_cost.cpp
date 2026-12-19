#include "postgres.h"
#include "lake_cost.h"
#include "lake_scalar_format.h"
#include "access/datavec/diskannqueryfilter.h"
#include "lake_inline_private.h"
#include "lake_inline_sources.h"
#include "utils/memutils.h"
#include "commands/explain.h"
#include "knl/knl_variable.h"
#include "nodes/makefuncs.h"
#include "utils/builtins.h"
#include <cmath>
#include <cfloat>

/* Finite saturation protects the planner's arithmetic, not a performance
 * preference. Unknown work must not turn into a zero/NaN winning path. */
static const double LAKE_COST_MAX=DBL_MAX/1024.0;
static double LakeCostValue(double x)
{return std::isfinite(x)?Min(LAKE_COST_MAX,Max(0.0,x)):LAKE_COST_MAX;}
static double LakeCostSum(double a,double b)
{return LakeCostValue(LakeCostValue(a)+LakeCostValue(b));}
static double LakeCostProduct(double a,double b)
{return LakeCostValue(LakeCostValue(a)*LakeCostValue(b));}
static double LakeCostPages(double bytes)
{return ceil(LakeCostValue(bytes)/BLCKSZ);}

/* Allocate only work on surviving rows by estimated live population. Even
 * expired versions still consume storage, decoding and visibility checks.
 * Delete objects may include future marks, so this is never a row filter. */
static double LakeFileLiveWeight(const LakeDataFile& file)
{
    double marks = file.inline_delete_count;
    if (file.deletes != NULL)
        marks += file.deletes->record_count;
    return Max(0.0, (double)file.record_count - marks);
}

LakeCostLedger* LakeCostCreate(const LakeInlineBinding* binding, const LakeCostInput& input)
{
    auto* ledger = (LakeCostLedger*)palloc0(sizeof(LakeCostLedger));
    ledger->startup = LakeCostValue(input.startup);
    ledger->visible_rows = LakeCostValue(input.visible_rows);
    ledger->inline_rows = LakeCostValue(input.inline_rows);
    ledger->physical_rows = ledger->inline_rows;
    ledger->seq_page = u_sess->attr.attr_sql.seq_page_cost;
    ledger->random_page = u_sess->attr.attr_sql.random_page_cost;
    ledger->cpu_tuple = u_sess->attr.attr_sql.cpu_tuple_cost;
    ledger->cpu_operator = u_sess->attr.attr_sql.cpu_operator_cost;
    ledger->files = binding->file_count;
    ledger->inline_offset = LakeInlineReadSourceCount(binding) > 0 ? 1 : 0;
    ledger->inline_heap_pages = input.delta.heap_pages;
    ledger->inline_toast_pages = input.delta.toast_pages;
    ledger->inline_io = input.delta.io_cost;
    ledger->projected_columns = input.projected_columns;
    ledger->total_columns = input.total_columns;
    ledger->projected_width = input.projected_width;
    ledger->stats_files = input.stats_files;
    ledger->source = (LakeCostSource*)palloc0(sizeof(LakeCostSource) * Max(1, ledger->files));

    double live = ledger->inline_rows;
    for (int f = 0; f < ledger->files; ++f) {
        ledger->physical_rows += binding->files[f].record_count;
        ledger->source[f].live_weight = LakeFileLiveWeight(binding->files[f]);
        live += ledger->source[f].live_weight;
    }
    double population = live > 0 ? live : Max(1.0, ledger->physical_rows);
    double visibilityUnit = ledger->cpu_tuple + 3 * ledger->cpu_operator;
    double deltaShare = ledger->inline_rows / population;
    ledger->inline_cpu = ledger->inline_rows * visibilityUnit + input.visible_cpu * deltaShare;
    ledger->inline_run = LakeCostValue(ledger->inline_io + ledger->inline_cpu + input.target_cpu * deltaShare);

    for (int f = 0; f < ledger->files; ++f) {
        const LakeDataFile* file = &binding->files[f];
        auto* source = &ledger->source[f];
        source->file_id = file->file_id;
        source->physical_rows = file->record_count;
        source->bytes = input.projected_bytes ? input.projected_bytes[f] : file->file_bytes;
        source->groups = Max(1.0, (double)file->row_group_count);
        source->read_groups = source->groups;
        source->pruned_serial = input.serial_skips && input.serial_skips[f];
        source->explicit_identity = file->row_id_start_null || file->partial_max >= 0;
        double share = (live > 0 ? source->live_weight : source->physical_rows) / population;
        /* One file open/footer page is random. Do not bill it again as data.
         * A missing row-group count means a single indivisible read. */
        source->full_io = Max(0.0, LakeCostPages(source->bytes) - 1) * ledger->seq_page;
        double marks = file->inline_delete_count;
        if (file->deletes != NULL) {
            marks += file->deletes->record_count;
            source->delete_work = ledger->random_page +
                Max(0.0, LakeCostPages(file->deletes->file_bytes) - 1) * ledger->seq_page;
        }
        source->delete_work += marks * (ledger->cpu_tuple + ledger->cpu_operator);
        source->fixed = source->delete_work + ledger->random_page + source->groups * ledger->cpu_operator;
        /* Per-field decoding plus a copy per estimated 64 bytes. Explicit
         * lineage needs extra physical columns even for COUNT(*). */
        int hidden = (file->row_id_start_null ? 1 : 0) + (file->partial_max >= 0 ? 1 : 0);
        source->decode = source->physical_rows * ledger->cpu_operator *
            (input.projected_columns + hidden + (input.projected_width + hidden * sizeof(int64)) / 64.0);
        source->visibility = source->physical_rows * (visibilityUnit + (marks > 0 ? ledger->cpu_operator : 0))
            + input.visible_cpu * share;
        source->output = input.target_cpu * share;
        source->full_cpu = source->decode + source->visibility;
        source->access = LAKE_COST_FULL;
        source->prepare = source->fixed;
        source->run = LakeCostValue(source->full_io + source->full_cpu + source->output);
        source->ann_admissible = input.allow_ann && file->inline_delete_count == 0 && file->deletes == NULL &&
            (file->partial_max < 0 || file->partial_max <= binding->snapshot_id);
    }
    return ledger;
}

LakeCostLedger* LakeCostCopy(const LakeCostLedger* input)
{
    auto* result=(LakeCostLedger*)palloc(sizeof(LakeCostLedger));*result=*input;
    result->source=(LakeCostSource*)palloc(sizeof(LakeCostSource)*Max(1,input->files));
    for(int f=0;f<input->files;++f)result->source[f]=input->source[f];
    return result;
}
void LakeCostFree(LakeCostLedger* ledger)
{
    if (ledger) {
        pfree(ledger->source);
        pfree(ledger);
    }
}

bool LakeCostCover(LakeCostLedger* ledger,int file,int format,uint32 nodes,uint32 chunks,uint32 train)
{
    if(!ledger||file<0||file>=ledger->files||ledger->source[file].covered)return false;
    auto* source=&ledger->source[file];source->covered=true;source->format=format;
    source->graph_nodes=nodes;source->pq_chunks=chunks;source->training_rows=train;return true;
}
/* Expected distinct groups for uniformly scattered hits. This is a
 * planner approximation, not a claim of uniform compressed group sizes. */
static double LakeGroupShare(double groups, double hits)
{
    if (hits <= 1.0)
        return hits / groups;
    return groups <= 1.0 ? 1.0 : -expm1(hits * log1p(-1.0 / groups));
}

static void LakeCostFileHits(LakeCostSource* source, double hits, double lookup)
{
    double groups = LakeGroupShare(source->groups, hits);
    double rows = hits / Max(1.0, source->physical_rows);
    source->prepare = LakeCostSum(source->fixed, lookup);
    source->read_groups = source->groups * groups;
    source->decode *= groups;
    source->run = LakeCostValue(source->full_io * groups + source->decode +
        source->visibility * rows + source->output);
}

void LakeCostScalar(LakeCostLedger* ledger, bool bitmap, double selectivity, double probes)
{
    double sel = std::isfinite(selectivity) ? Max(0.0, Min(1.0, selectivity)) : 1.0;
    probes = Max(1.0, LakeCostValue(probes));
    for (int f = 0; f < ledger->files; ++f) {
        auto* source = &ledger->source[f];
        if (!source->covered)
            continue;
        double rows = source->physical_rows;
        double matched = rows * sel;
        double prepare = 0;
        if (bitmap) {
            /* A bitmap open validates its directory and all postings. */
            double dictionary = Min(rows, 65536.0);
            double bytes = rows * 2.0 + dictionary * 256.0 + 4096.0;
            prepare = ledger->random_page + LakeCostPages(bytes) * ledger->seq_page +
                rows * (ledger->cpu_tuple + 3 * ledger->cpu_operator);
            source->access = LAKE_COST_BITMAP;
        } else {
            /* og_lake_scalar_select reads the lookup directory, then whole
             * selected leaves, and sorts the resulting positions. Charge one
             * seek per probe run, then sequential pages in that run. */
            double capacity = OG_LAKE_SCALAR_PAGE_ROWS;
            double pages = ceil(rows / capacity);
            double leaves = Min(pages, probes + matched / capacity);
            double entries = Min(rows, leaves * capacity);
            double runs = Min(leaves, probes);
            double dataPages = LakeCostPages(entries * 3 * sizeof(int64));
            double lookupPages = LakeCostPages(pages * 128.0);
            double io = (1 + runs) * ledger->random_page +
                (lookupPages + Max(0.0, dataPages - runs)) * ledger->seq_page;
            double comparisons = (pages + entries + probes) * log2(Max(2.0, probes)) +
                matched * log2(Max(2.0, matched));
            prepare = io + comparisons * ledger->cpu_operator +
                matched * u_sess->attr.attr_sql.cpu_index_tuple_cost;
            source->access = LAKE_COST_SORTED;
        }
        LakeCostFileHits(source, matched, prepare);
    }
}

/* Opening the manifest, model and codes incurs fixed work for every PQ
 * segment before it can return its first row. Charge this in native random
 * page cost units. The paired 8k/20k/50k measurements are in the SQL 0.74
 * migration guide. These units estimate latency, not physical pages read. */
static constexpr double LAKE_PQ_OPEN_COST_PAGES = 32.0;

void LakeCostAnn(LakeCostLedger* ledger, const LakeFileAnnCost& ann)
{
    double dim = Max(1, ann.dimension);
    double sel = std::isfinite(ann.selectivity) ? Max(0.0, Min(1.0, ann.selectivity)) : 1.0;
    for (int f = 0; f < ledger->files; ++f) {
        auto* source = &ledger->source[f];
        if (!source->covered || !source->ann_admissible) {
            source->covered = false;
            continue;
        }
        double rows = source->physical_rows;
        double nodes = source->graph_nodes > 0 ? (double)source->graph_nodes : Max(1.0, rows);
        double chunks = source->pq_chunks;
        bool pq = source->format == 2 && source->graph_nodes > 0 && chunks > 0;
        source->unknown_graph = source->graph_nodes == 0;
        source->access = pq ? LAKE_COST_ANN_PQ : LAKE_COST_ANN_CONSERVATIVE;
        double lookup = (pq ? 4.0 + LAKE_PQ_OPEN_COST_PAGES : 6.0) * ledger->random_page;
        double hops = Min(nodes, Max((double)ann.search_beam, 64.0 + sqrt(nodes) * (pq ? 3.0 : 4.0)));
        double op = ledger->cpu_operator;
        double traverse = hops * (pq ? ledger->cpu_tuple * 0.25 + chunks * op * 0.02 :
            ledger->cpu_tuple * 0.5 + dim * op * 0.015);
        /* Native vector arithmetic uses tight loops, not a SQL operator call
         * per coordinate. Rerank the search frontier before limiting output. */
        double rerank = Min(nodes, (double)ann.search_beam) * (ledger->cpu_tuple + (1.0 + dim * 0.015) * op);
        double prepare = lookup + traverse + rerank;
        double hits = Min(rows, (double)ann.emit_limit);
        if (ann.scalar_leaves > 0) {
            /* All three modes open the scalar column stream. PRE forms a
             * whole-file mask, IN probes loaded columns as it visits nodes,
             * POST evaluates only the unfiltered shortlist. */
            double leaves = ann.scalar_leaves;
            double scalarShare = Min(1.0, leaves * 8.0 / Max(8.0, ledger->projected_width));
            double checks = rows;
            if (ann.mode == DISKANN_FILTER_POST) {
                checks = Min(rows, (double)ann.search_beam);
                hits = Min(hits, checks * sel);
            } else {
                if (ann.mode == DISKANN_FILTER_IN)
                    checks = Min(rows, hops);
                hits = Min(hits, rows * sel);
            }
            prepare += source->full_io * scalarShare + (rows + checks) * leaves * op;
        }
        /* Underfill retains the attempted search AND the full-file fallback.
         * Zero surviving PRE positions can be proven by a complete mask. */
        if (hits < ann.minimum && !(hits == 0 && ann.scalar_leaves && ann.mode == DISKANN_FILTER_PRE)) {
            source->prepare = LakeCostSum(source->fixed, prepare);
            source->covered = false;
            source->access = LAKE_COST_FULL;
            continue;
        }
        LakeCostFileHits(source, hits, prepare);
        if (source->explicit_identity) {
            double share = 16.0 / (ledger->projected_width + 16.0);
            double groups = source->read_groups / source->groups;
            source->prepare = LakeCostSum(source->prepare,
                groups * (source->full_io * share + rows * op) + hits * op);
        }
    }
}

LakeCostResult LakeCostFinish(const LakeCostLedger* ledger,int dop,double threadCost)
{
    LakeCostResult result = {};
    double lane[4]={0,0,0,0},prepare[4]={0,0,0,0};
    int participants=dop==2||dop==4?dop:1;
    double inlineRun=ledger->inline_run;
    result.delta_present = ledger->inline_offset != 0;
    result.delta_rows = ledger->inline_rows;
    result.delta_cost = LakeCostSum(inlineRun, ledger->inline_prepare);
    result.projected_columns = ledger->projected_columns;
    result.total_columns = ledger->total_columns;
    result.stats_files = ledger->stats_files;
    result.delta_heap_pages = ledger->inline_heap_pages;
    result.delta_toast_pages = ledger->inline_toast_pages;
    result.delta_prepare = ledger->inline_prepare;
    lane[0] = result.delta_cost;
    prepare[0] = ledger->inline_prepare;
    for(int f=0;f<ledger->files;++f){const auto* source=&ledger->source[f];
        /* All candidate preparation precedes output within its worker. The
         * serial path therefore charges it fully in startup. Parallel work
         * is placed on the actual static lane, never all divided by DOP. */
        result.file_rows += source->physical_rows;
        result.file_groups += source->groups;
        /* Only a serial SELECT evaluates the partition proof. SMP workers
         * retain all files. Output expression work is already selective. */
        if (participants == 1 && source->pruned_serial) {
            ++result.pruned;
            result.file_cost = LakeCostSum(result.file_cost, source->output);
            lane[0] = LakeCostSum(lane[0], source->output);
            continue;
        }
        result.file_live_weight += source->live_weight;
        result.file_access_mask |= 1U << source->access;
        result.projected_bytes += source->bytes;
        double footer = Min(source->bytes, (double)BLCKSZ);
        result.read_bytes += footer + (source->bytes - footer) * source->read_groups / source->groups;
        result.read_groups += source->read_groups;
        result.file_cost = LakeCostSum(result.file_cost, LakeCostSum(source->prepare, source->run));
        result.file_prepare = LakeCostSum(result.file_prepare, source->prepare);
        result.decode = LakeCostSum(result.decode, source->decode);
        result.delete_work = LakeCostSum(result.delete_work, source->delete_work);
        int at=(f+ledger->inline_offset)%participants;
        lane[at]=LakeCostSum(lane[at],LakeCostSum(source->prepare,source->run));
        prepare[at]=LakeCostSum(prepare[at],source->prepare);
        if (source->covered)
            ++result.covered;
        if (source->unknown_graph)
            ++result.unknown_graphs;
    }
    double work=0,initialization=0;for(int p=0;p<participants;++p){
        work=Max(work,lane[p]);initialization=Max(initialization,prepare[p]);}
    double threads=LakeCostProduct(threadCost,participants-1);
    result.thread_cost = threads;
    /* Conservative first-output barrier: charge the slowest lane preparation
     * before LIMIT may prorate remaining work. Preparation already belongs to
     * lane total, so it is NOT added to total a second time. Shared consumer
     * startup and native thread startup are each charged exactly once. */
    result.startup=LakeCostSum(ledger->startup,LakeCostSum(initialization,threads));
    result.total=LakeCostSum(ledger->startup,LakeCostSum(work,threads));
    result.startup=Min(result.startup,result.total);return result;
}

/* Serialize scalar values only. The display describes the winning path,
 * including its own coverage and DOP, and is never read to execute a scan. */
static const char* const LakeCostLabels[] = {
    "Delta Physical Rows", "Parquet Physical Rows", "Parquet Projected Columns", "Parquet Total Columns",
    "Parquet Projected Bytes", "Parquet Column Stats Files", "Delta Scan Cost", "Parquet Scan Cost",
    "Parquet Preparation Cost", "Parquet Decode Cost", "Delete Processing Cost", "Estimated Indexed Files",
    "Lake Thread Startup Cost", "Delta Heap Pages", "Delta Toast Pages", "Delta Preparation Cost",
    "Parquet Row Groups", "Estimated Read Row Groups", "Estimated Pruned Files", "Estimated Parquet Read Bytes"
};

/* Keep the original public fields in place. The trailing Floats are
 * private inputs to the source breakdown, never separate EXPLAIN keys. */
enum LakeCostDisplayField {
    LAKE_DELTA_PHYSICAL = 0, LAKE_FILE_PHYSICAL = 1,
    LAKE_DELTA_TOTAL = 6, LAKE_FILE_TOTAL = 7, LAKE_FILE_STARTUP = 8, LAKE_DELTA_STARTUP = 15,
    LAKE_PRUNED_FILES = 18,
    LAKE_FILE_LIVE_WEIGHT = lengthof(LakeCostLabels), LAKE_FILE_ACCESS_MASK, LAKE_DELTA_PRESENT,
    LAKE_COST_FIELD_COUNT
};

List* LakeCostDisplay(const LakeCostResult& result)
{
    const double values[] = {result.delta_rows, result.file_rows, result.projected_columns, result.total_columns,
        result.projected_bytes, result.stats_files, result.delta_cost, result.file_cost, result.file_prepare,
        result.decode, result.delete_work, (double)result.covered, result.thread_cost,
        result.delta_heap_pages, result.delta_toast_pages, result.delta_prepare, result.file_groups,
        result.read_groups, (double)result.pruned, result.read_bytes,
        result.file_live_weight, (double)result.file_access_mask, (double)result.delta_present};
    static_assert(lengthof(values) == LAKE_COST_FIELD_COUNT, "inconsistent lake scan cost fields");
    List* display = NIL;
    for (Size i = 0; i < lengthof(values); ++i)
        display = lappend(display, makeFloat(psprintf("%.17e", LakeCostValue(values[i]))));
    return display;
}

static bool LakeReadCostDisplay(List* costs, double* values)
{
    if (!IsA(costs, List) || (list_length(costs) != lengthof(LakeCostLabels) &&
        list_length(costs) != LAKE_COST_FIELD_COUNT))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid lake scan cost display")));
    ListCell* cell = NULL;
    int i = 0;
    foreach (cell, costs) {
        if (!lfirst(cell) || !IsA(lfirst(cell), Float))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid lake scan cost value")));
        values[i++] = floatVal(lfirst(cell));
    }
    return i == LAKE_COST_FIELD_COUNT;
}

bool LakeSourceEstimates(List* costs, double planRows, LakeSourceEstimate* delta, LakeSourceEstimate* parquet)
{
    double values[LAKE_COST_FIELD_COUNT];
    /* Older plans lack the population remaining after pruning. */
    if (costs == NIL || !LakeReadCostDisplay(costs, values) || !std::isfinite(planRows))
        return false;

    double mask = values[LAKE_FILE_ACCESS_MASK];
    if (!(mask >= 0 && mask < (1U << (LAKE_COST_ANN_PQ + 1)) && mask == floor(mask)))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid lake file access mask")));
    uint32 access = (uint32)mask;
    *delta = {};
    *parquet = {};
    delta->startup = values[LAKE_DELTA_STARTUP];
    delta->total = values[LAKE_DELTA_TOTAL];
    delta->physical = values[LAKE_DELTA_PHYSICAL];
    delta->present = values[LAKE_DELTA_PRESENT] != 0;
    parquet->startup = values[LAKE_FILE_STARTUP];
    parquet->total = values[LAKE_FILE_TOTAL];
    parquet->physical = values[LAKE_FILE_PHYSICAL];
    parquet->present = access != 0 || values[LAKE_PRUNED_FILES] > 0;
    parquet->full = access & (1U << LAKE_COST_FULL);
    parquet->sorted = access & (1U << LAKE_COST_SORTED);
    parquet->bitmap = access & (1U << LAKE_COST_BITMAP);
    parquet->diskann = access & ((1U << LAKE_COST_ANN_CONSERVATIVE) | (1U << LAKE_COST_ANN_PQ));

    /* Use the same live weights as the planner, excluding pruned files.
     * Split the rounded scan estimate without rounding both halves.
     * Empty inputs do not inherit the planner's one-row floor. */
    double population = delta->physical + values[LAKE_FILE_LIVE_WEIGHT];
    if (population > 0) {
        double rows = std::rint(Max(0.0, planRows));
        delta->rows = std::round(rows * (delta->physical / population));
        parquet->rows = rows - delta->rows;
    }
    return true;
}

void LakeExplainCosts(List* costs, ExplainState* es)
{
    if (costs == NIL)
        return;
    double values[LAKE_COST_FIELD_COUNT];
    (void)LakeReadCostDisplay(costs, values);
    for (Size i = 0; i < lengthof(LakeCostLabels); ++i)
        ExplainPropertyFloat(LakeCostLabels[i], values[i], 4, es);
}
