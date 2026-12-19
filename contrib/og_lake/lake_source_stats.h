/* Local, per-scan measurements for EXPLAIN (ANALYZE, VERBOSE). */
#ifndef OG_LAKE_SOURCE_STATS_H
#define OG_LAKE_SOURCE_STATS_H
#include "postgres.h"
#include "executor/instrument.h"
#include "nodes/pg_list.h"
struct ExplainState;
struct ForeignScanState;
struct LakeStreamWorker;

struct LakeSourceActual {
    double rows, startup, total;
    uint64 loops;
    bool visited, produced;
};

struct LakeSourceStats {
    LakeSourceActual delta, parquet;
    LakeSourceActual* active;
    instr_time start;
    bool timing;
    bool instrumented;
    bool readFiles;
    bool fileRow;
    /* A vector batch contains at most one contiguous Parquet range,
     * between inline rows and transaction-local rows. */
    int fileBegin, fileEnd;

    void enter(LakeSourceActual* source);
    void pause();
    void recordOutput(const Instrumentation* instr, bool vector);
    void rescan();
    void fileRange(int first, int end);
};

extern void LakeExplainSources(ForeignScanState* node, ExplainState* es, List* costs,
    LakeSourceStats* stats, List* index = NIL, const char* name = "");
extern LakeSourceStats* LakeStreamWorkerStats(LakeStreamWorker* worker);
extern bool LakeStreamSourceTotals(ForeignScanState* node, LakeSourceStats* totals);
#endif
