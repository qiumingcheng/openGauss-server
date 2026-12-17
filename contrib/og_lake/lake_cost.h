/* Planner-only accounting. These images never authorize execution coverage. */
#ifndef OG_LAKE_COST_H
#define OG_LAKE_COST_H
#include "postgres.h"
#include "nodes/pg_list.h"
struct LakeInlineBinding;
struct ExplainState;

struct LakeDeltaSize {
    double heap_pages, toast_pages, io_cost, estimated_rows;
};
/* Each call accumulates one binding's carriers, including historical ones. */
extern void LakeMeasureDelta(const LakeInlineBinding* binding, LakeDeltaSize* size, bool estimateRows = true);

struct LakeCostInput {
    LakeDeltaSize delta;
    double startup, inline_rows, visible_rows, visible_cpu, target_cpu;
    int projected_columns, total_columns;
    double projected_width;
    const double* projected_bytes; /* Aligned with binding->files, or NULL for whole files. */
    int stats_files;
    bool allow_ann;
    const bool* serial_skips;
};

enum LakeCostAccess { LAKE_COST_FULL, LAKE_COST_SORTED, LAKE_COST_BITMAP,
    LAKE_COST_ANN_CONSERVATIVE, LAKE_COST_ANN_PQ };
struct LakeCostSource {
    int64 file_id;
    double physical_rows,bytes,groups,full_io,full_cpu;
    double live_weight;
    double read_groups;
    double decode, visibility, delete_work, fixed, output;
    bool pruned_serial;
    bool covered,ann_admissible,explicit_identity,unknown_graph;
    int format;
    uint32 graph_nodes,pq_chunks,training_rows;
    LakeCostAccess access;
    double prepare,run;
};
struct LakeCostLedger {
    double startup,inline_run,inline_io,seq_page,random_page,cpu_tuple,cpu_operator;
    double visible_rows,physical_rows;
    double inline_rows,inline_heap_pages,inline_toast_pages,inline_cpu,inline_prepare;
    double projected_width;
    int projected_columns,total_columns,stats_files;
    int files,inline_offset;
    LakeCostSource* source;
};
struct LakeCostResult {
    double startup,total;
    int covered,unknown_graphs,pruned;
    double read_bytes;
    double delta_heap_pages,delta_toast_pages,delta_prepare,file_groups,read_groups;
    double delta_rows,file_rows,delta_cost,file_cost,file_prepare,decode,delete_work;
    double projected_bytes,projected_columns,total_columns,stats_files,thread_cost;
    /* EXPLAIN only. File weights and access exclude pruned files. */
    double file_live_weight;
    uint32 file_access_mask;
    bool delta_present;
};
struct LakeSourceEstimate {
    double startup, total, physical, rows;
    bool present; /* A carrier or file exists, even if it has no live rows. */
    /* Parquet only. A partially indexed scan can use multiple methods. */
    bool full, sorted, bitmap, diskann;
};
extern LakeCostLedger* LakeCostCreate(const LakeInlineBinding*, const LakeCostInput&);
extern List* LakeCostDisplay(const LakeCostResult&);
extern bool LakeSourceEstimates(List* costs, double planRows, LakeSourceEstimate* delta, LakeSourceEstimate* parquet);
extern void LakeExplainCosts(List* costs, ExplainState* es);
extern void LakeCostFree(LakeCostLedger*);
extern LakeCostLedger* LakeCostCopy(const LakeCostLedger*);
/* Duplicate metadata cannot increase covered population or its savings. */
extern bool LakeCostCover(LakeCostLedger*,int file,int format=1,uint32 nodes=0,
    uint32 chunks=0,uint32 trainingRows=0);
extern void LakeCostScalar(LakeCostLedger*,bool bitmap,double selectivity,double probes);
/* Reranking and file materialization may visit different numbers of candidates. */
struct LakeFileAnnCost {
    uint32 emit_limit, search_beam, minimum;
    int dimension, scalar_leaves, mode;
    double selectivity;
};
extern void LakeCostAnn(LakeCostLedger*, const LakeFileAnnCost&);
extern LakeCostResult LakeCostFinish(const LakeCostLedger*,int dop=1,
    double threadCost=0);
#endif
