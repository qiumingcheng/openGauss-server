/* Restricted physical scan/aggregate fragment for DStore multi-writer PX. */
#ifndef DSTORE_PX_PLAN_H
#define DSTORE_PX_PLAN_H

#include <stddef.h>
#include <stdint.h>

struct PlannedStmt;
struct ParamListInfoData;
struct RelationData;
struct Agg;
struct AggState;
struct TupleTableSlot;
struct Query;

constexpr size_t DSTORE_PX_MAX_COLS = 16; /* V3 heap columns */
constexpr size_t DSTORE_PX_MAX_OPS = 64;
constexpr size_t DSTORE_PX_MAX_PARAMS = 16;
constexpr size_t DSTORE_PX_PLAN_BYTES = 1024; /* maximum encoded size */

enum class DstorePxResult { OK, TXN, SOURCE, EFFECT, CONTEXT, EXPR, SHAPE, AGG, CAPABILITY };
enum class DstorePxOp : uint8_t {
    Column = 1, Int, Bool, NullInt, NullBool, ParamInt, ParamBool,
    Eq, Ne, Lt, Le, Gt, Ge, BoolEq, And, Or, Not, IsNull, IsNotNull
};

struct DstorePxColumn {
    uint8_t type; /* V3 column type ID */
    uint8_t nullable;
};

struct DstorePxInstruction {
    DstorePxOp op;
    int32_t arg; /* 1-based heap attribute, literal or external parameter ID */
};

struct DstorePxParam {
    uint16_t slot;
    uint8_t kind; /* P4: 1 = int4, 2 = bool */
    uint8_t isNull;
    int32_t value;
};

/* Execution-local. Only the codec below may put this on the wire. Identity
 * of the registered catalog and execution grant travel in the envelope. */
struct DstorePxPlan {
    uint32_t dbNode;
    uint32_t relNode;
    uint8_t colCount;
    uint8_t countStar;
    uint8_t groupAttr; /* 1-based heap attributes, zero if absent */
    uint8_t sumAttr;
    uint8_t opCount;
    uint8_t paramCount;
    DstorePxColumn cols[DSTORE_PX_MAX_COLS];
    DstorePxInstruction ops[DSTORE_PX_MAX_OPS];
    DstorePxParam params[DSTORE_PX_MAX_PARAMS];
};

struct DstorePxPartial {
    int64_t count;
    int64_t sum;
    int32_t key;
    bool keyNull;
    bool hasSum;
};

/* V1 physical fragment. No SQL, function names, pointers or native Datums. */
bool DstorePxPlanEncode(const DstorePxPlan& plan, void* bytes, size_t capacity, size_t* len);
bool DstorePxPlanDecode(const void* bytes, size_t len, DstorePxPlan* plan);
bool DstorePxWithinBounds(const DstorePxPlan& plan, uint64_t upperRows);
/* One producer after EOS and CLOSED. matched is the sum of partial COUNTs,
 * which is absent for SUM-only fragments. A scalar always emits one row. */
inline bool DstorePxCheckCounts(const DstorePxPlan& plan, uint64_t scanned, uint64_t matched, uint64_t groups)
{
    if (matched > scanned || (!plan.countStar && matched) ||
        (plan.countStar && !plan.opCount && matched != scanned))
        return false;
    if (!plan.groupAttr)
        return groups == 1;
    if (plan.countStar)
        return groups <= matched && (groups || !matched);
    return groups <= scanned && (groups || !scanned || plan.opCount);
}

bool DstorePxAccumulate(const DstorePxPlan& plan, const void* raw, size_t len,
    DstorePxPartial* out, bool* matched);
bool DstorePxMerge(const DstorePxPartial& delta, DstorePxPartial* dst);

/* V1 DATA payload including nrows. Integers in network order. */
uint32_t DstorePxRowsPerBatch(const DstorePxPlan& plan, size_t payloadBytes, uint32_t maximum);
bool DstorePxPartialEncode(const DstorePxPlan& plan, const DstorePxPartial* rows, uint32_t count,
    void* bytes, size_t capacity, size_t* len);
bool DstorePxPartialDecode(const DstorePxPlan& plan, const void* bytes, size_t len,
    DstorePxPartial* rows, uint32_t capacity, uint32_t* count);

/* The caller owns all scratch storage. Provide capacity rows and twice as
 * many slots. Capacity must be a power of two. A scalar needs just one row.
 * Dynamic callers may start at a small initial capacity and double on demand
 * via GrowFn up to maxCapacity while keeping existing row indices stable.
 * Keep the validated plan unchanged until the last Add/Merge. On failure
 * discard the run; a full group table is never a partial success. */
class DstorePxGroups {
public:
    static constexpr uint32_t MAX_SOURCE_GROUPS = 65536;
    static constexpr uint32_t INITIAL_DYNAMIC_GROUPS = 64;
    using SourceSeen = uint8_t[MAX_SOURCE_GROUPS / 8];
    using GrowFn = bool (*)(void* ctx, uint32_t oldCap, uint32_t newCap, uint32_t size,
        DstorePxPartial** rowsInOut, uint32_t** slotsInOut);

    bool Init(const DstorePxPlan& plan, DstorePxPartial* rows, uint32_t* slots, uint32_t capacity);
    bool InitDynamic(const DstorePxPlan& plan, DstorePxPartial* rows, uint32_t* slots,
        uint32_t initialCapacity, uint32_t maxCapacity, GrowFn grow, void* growCtx);
    bool Add(const void* raw, size_t len);
    /* One zeroed bitmap per pre-aggregated source, shared across its DATA
     * batches. Local raw rows and independent lane merges omit the bitmap. */
    bool Merge(const DstorePxPartial& delta, SourceSeen* seen = nullptr);
    uint32_t Size() const { return m_size; }
    uint32_t Capacity() const { return m_capacity; }
    const DstorePxPartial* Rows() const { return m_rows; }
    DstorePxPartial* Rows() { return m_rows; }
    bool Finish(const Agg* agg); /* QC only, before calling DstorePxProject */
private:
    bool RehashGrow();
    const DstorePxPlan* m_plan;
    DstorePxPartial* m_rows;
    uint32_t* m_slots;
    uint32_t m_capacity;
    uint32_t m_maxCapacity;
    uint32_t m_size;
    GrowFn m_grow;
    void* m_growCtx;
};

/* QC must retain ordinary ACL, query-origin and transaction checks; the
 * receiver also checks its local relation and registered V3 binding. */
enum DstorePxMode { DSTORE_PX_OFF, DSTORE_PX_AUTO, DSTORE_PX_FORCE, DSTORE_PX_SMP };
struct DstorePxChoice {
    int mode;
    int requested;
    int dop; /* chosen lanes per participant, zero keeps the local plan */
    double localCost;
    double pxCost;
    const char* reason;
};
DstorePxChoice DstorePxChoose(PlannedStmt* stmt);
RelationData* DstorePxScanRelation(AggState* agg);
DstorePxResult DstorePxCheckQuery(const Query* query);
DstorePxResult DstorePxBuildPlan(PlannedStmt* stmt, ParamListInfoData* params,
    RelationData* relation, DstorePxPlan* plan);
bool DstorePxCheckRelation(const DstorePxPlan& plan, RelationData* relation);
/* The original AggState owns all output expressions, including HAVING.
 * NULL means the global HAVING clause suppressed this group. */
TupleTableSlot* DstorePxProject(AggState* state, const DstorePxPartial& row);

#endif
