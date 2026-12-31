/* Native bidirectional Ustore adjacency index. */
#ifndef GRAPHADJ_H
#define GRAPHADJ_H

#include "access/genam.h"

/* Existence probe for eligible DISTINCT endpoint walks. The caller checks
 * graph/ACL scope and supplies a nonblocking membership callback. */
extern bool GraphAdjBatchExists(Relation index, Snapshot snapshot, uint64 generation, int dir, const int64 *keys,
                         uint32 nkeys, const uint64 *hints, bool *found, uint64 *slots,
                         bool (*contains)(int64, void *), void *ctx, uint64 *examined);

/* Native entry points, called after the usual index AM checks. */
extern bool GraphAdjInsert(Relation rel, Datum *values, const bool *isnull, ItemPointer tid);
extern bool GraphAdjDelete(Relation rel, Datum *values, ItemPointer tid, bool rollback);

/* AM entry points */
extern Datum graphadjhandler(PG_FUNCTION_ARGS);
extern Datum graphadjbuild(PG_FUNCTION_ARGS);
extern Datum graphadjbuildempty(PG_FUNCTION_ARGS);
extern Datum graphadjinsert(PG_FUNCTION_ARGS);
extern Datum graphadjdelete(PG_FUNCTION_ARGS);
extern Datum graphadjbulkdelete(PG_FUNCTION_ARGS);
extern Datum graphadjvacuumcleanup(PG_FUNCTION_ARGS);
extern Datum graphadjcostestimate(PG_FUNCTION_ARGS);
extern Datum graphadjoptions(PG_FUNCTION_ARGS);
extern Datum graphadjvalidate(PG_FUNCTION_ARGS);
extern Datum graphadjbeginscan(PG_FUNCTION_ARGS);
extern Datum graphadjrescan(PG_FUNCTION_ARGS);
extern Datum graphadjgettuple(PG_FUNCTION_ARGS);
extern Datum graphadjendscan(PG_FUNCTION_ARGS);

struct GgcAdjProviderV2;
struct GgcProviderSetupOps;
struct GgcIndexMetadataOps;
extern const struct GgcAdjProviderV2 *GetGgcGraphAdjProvider(void);
extern const struct GgcProviderSetupOps *GetGgcGraphAdjProviderSetupOps(void);
extern const struct GgcIndexMetadataOps *GetGgcGraphAdjMetadataOps(void);

#endif /* GRAPHADJ_H */
