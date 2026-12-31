/*
 * Replay the actual preprocessed NodeTag inventory at four classifier inputs.
 * Each candidate starts from a well-formed COUNT(*) query and a simple scan.
 * Link this standalone test with nodes/list.cpp and --gc-sections.
 */
#include <iostream>
#include <string>
#include "../gausskernel/runtime/executor/dstore_px_plan.cpp"

namespace {
#define VERIFY(test) do { if (!(test)) { fprintf(stderr, "failed at %d: %s\n", __LINE__, #test); exit(1); } } while (0)
#ifdef __SANITIZE_ADDRESS__
const char* const mode = "asan_ubsan";
#else
const char* const mode = "release";
#endif
using Decision = DstorePxResult;
constexpr Oid tableId = 16402;
constexpr Oid indexId = 16403;
HeapTupleData indexTuple = {};
alignas(8) unsigned char tupleBytes[256] = {};
bool pinned = false;

struct Args {
    ListCell cells[2] = {};
    List list = {};
    explicit Args(void* first, void* second = nullptr)
    {
        list.type = T_List;
        list.length = second ? 2 : 1;
        list.head = &cells[0];
        list.tail = &cells[list.length - 1];
        cells[0].data.ptr_value = first;
        cells[0].next = second ? &cells[1] : nullptr;
        cells[1].data.ptr_value = second;
    }
};

struct Sample {
    RangeTblEntry rte = {};
    RangeTblRef ref = {};
    FromExpr join = {};
    Query query = {};
    Aggref count = {};
    TargetEntry first = {};
    TargetEntry extra = {};
    Args table{&rte}, from{&ref}, targets{&first}, pair{&first, &extra};

    Sample()
    {
        rte.type = T_RangeTblEntry;
        rte.rtekind = RTE_RELATION;
        rte.relid = tableId;
        rte.relkind = RELKIND_RELATION;
        rte.requiredPerms = ACL_SELECT;
        ref.type = T_RangeTblRef;
        ref.rtindex = 1;
        join.type = T_FromExpr;
        join.fromlist = &from.list;
        count.xpr.type = T_Aggref;
        count.aggfnoid = COUNTOID;
        count.aggtype = count.aggtrantype = INT8OID;
        count.agghas_collectfn = count.aggstar = true;
        count.aggkind = AGGKIND_NORMAL;
        first.xpr.type = extra.xpr.type = T_TargetEntry;
        first.expr = (Expr*)&count;
        first.resno = 1;
        extra.resno = 2;
        query.type = T_Query;
        query.commandType = CMD_SELECT;
        query.jointree = &join;
        query.hasAggs = true;
        query.targetList = &targets.list;
        query.rtable = &table.list;
        VERIFY(DstorePxCheckQuery(&query) == Decision::OK);
    }

    bool Root(NodeTag tag)
    {
        query.type = tag;
        auto result = DstorePxCheckQuery(&query);
        VERIFY(result == Decision::OK || result == Decision::SHAPE);
        if (result == Decision::OK) {
            query.commandType = CMD_UPDATE;
            VERIFY(DstorePxCheckQuery(&query) == Decision::SHAPE);
            query.commandType = CMD_SELECT;
        }
        query.type = T_Query;
        return result == Decision::OK;
    }

    bool Filter(NodeTag tag)
    {
        // Only the seven admitted operand shapes need typed payloads. Every
        // other case tests dispatch before any payload may be inspected.
        Expr other = {};
        other.type = tag;
        Const c = {};
        c.xpr.type = T_Const;
        c.consttype = BOOLOID;
        c.constlen = 1;
        c.constbyval = true;
        Args one(&c), two(&c, &c);
        Var v = {};
        v.xpr.type = T_Var;
        v.varno = v.varattno = 1;
        v.vartype = BOOLOID;
        Param p = {};
        p.xpr.type = T_Param;
        p.paramkind = PARAM_EXTERN;
        p.paramid = 1;
        p.paramtype = BOOLOID;
        OpExpr op = {};
        op.xpr.type = T_OpExpr;
        op.opno = BooleanEqualOperator;
        op.opfuncid = F_BOOLEQ;
        op.opresulttype = BOOLOID;
        op.args = &two.list;
        NullTest n = {};
        n.xpr.type = T_NullTest;
        n.arg = (Expr*)&c;
        n.nulltesttype = IS_NULL;
        BooleanTest b = {};
        b.xpr.type = T_BooleanTest;
        b.arg = (Expr*)&c;
        b.booltesttype = IS_UNKNOWN;
        BoolExpr logic = {};
        logic.xpr.type = T_BoolExpr;
        logic.boolop = NOT_EXPR;
        logic.args = &one.list;

        join.quals = (Node*)&other;
        for (Node* node : {(Node*)&c, (Node*)&v, (Node*)&p, (Node*)&op, (Node*)&n, (Node*)&b, (Node*)&logic})
            if (nodeTag(node) == tag)
                join.quals = node;
        auto result = DstorePxCheckQuery(&query);
        VERIFY(result == Decision::OK || result == Decision::EXPR);
        if (result == Decision::OK) {
            c.constlen = 8;
            v.varattno = 0;
            p.paramkind = PARAM_EXEC;
            VERIFY(DstorePxCheckQuery(&query) == Decision::EXPR);
        }
        join.quals = nullptr;
        return result == Decision::OK;
    }

    bool Projection(NodeTag tag)
    {
        Expr other = {};
        other.type = tag;
        extra.expr = &other;
        Aggref agg = count;
        FuncExpr f = {};
        f.xpr.type = T_FuncExpr;
        f.funcid = F_DRANDOM;
        f.funcresulttype = FLOAT8OID;
        if (tag == T_Aggref)
            extra.expr = (Expr*)&agg;
        if (tag == T_FuncExpr)
            extra.expr = (Expr*)&f;
        // In this ungrouped query a Var is rejected before resolving its slot.
        query.targetList = &pair.list;
        auto result = DstorePxCheckQuery(&query);
        VERIFY(result == Decision::OK || result == Decision::AGG);
        if (result == Decision::OK) {
            agg.aggstar = false;
            f.funcretset = true;
            VERIFY(DstorePxCheckQuery(&query) == Decision::AGG);
        }
        query.targetList = &targets.list;
        return result == Decision::OK;
    }
};

bool ScanRoot(NodeTag tag)
{
    Fragment p = {};
    p.dbNode = p.colCount = p.countStar = 1;
    p.relNode = tableId;
    p.cols[0].type = PX_I4;
    Inputs in{p, nullptr, false};
    Scan candidate = {};
    Scan* scan = &candidate;
    IndexScan index = {};
    IndexOnlyScan only = {};
    BitmapHeapScan heap = {};
    BitmapIndexScan bitmap = {};
    Var col = {};
    col.xpr.type = T_Var;
    col.varno = col.varattno = 1;
    col.vartype = INT4OID;
    TargetEntry target = {};
    target.xpr.type = T_TargetEntry;
    target.resno = 1;
    target.expr = (Expr*)&col;
    Args targets(&target);
    if (tag == T_IndexScan) {
        index.indexid = indexId;
        scan = &index.scan;
    } else if (tag == T_IndexOnlyScan) {
        only.indexid = indexId;
        only.indextlist = &targets.list;
        scan = &only.scan;
    } else if (tag == T_BitmapHeapScan) {
        bitmap.scan.plan.type = T_BitmapIndexScan;
        bitmap.scan.scanrelid = 1;
        bitmap.indexid = indexId;
        heap.scan.plan.lefttree = &bitmap.scan.plan;
        scan = &heap.scan;
    }
    scan->plan.type = tag;
    scan->scanrelid = 1;
    bool accepted = ScanInput(&scan->plan, tableId, in);
    if (accepted) {
        VERIFY(Valid(p));
        scan->scanrelid = 2;
        VERIFY(!ScanInput(&scan->plan, tableId, in));
    }
    VERIFY(!pinned);
    return accepted;
}
} // namespace

// Minimal one-column int4 index lookup for the three index scan controls.
// The bitmap control has no predicates. No nonempty trees are compared here.
bool equal(const void* a, const void* b)
{
    VERIFY(!a && !b);
    return true;
}

HeapTuple SearchSysCache1(int cache, Datum key)
{
    VERIFY(!pinned && cache == INDEXRELID && DatumGetObjectId(key) == indexId);
    pinned = true;
    indexTuple.t_data = (HeapTupleHeader)tupleBytes;
    indexTuple.t_data->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
    auto form = (Form_pg_index)GETSTRUCT(&indexTuple);
    form->indrelid = tableId;
    form->indisvalid = form->indisready = true;
    form->indnatts = form->indkey.values[0] = 1;
    return &indexTuple;
}

void ReleaseSysCache(HeapTuple tuple)
{
    VERIFY(pinned && tuple == &indexTuple);
    pinned = false;
}

Datum SysCacheGetAttr(int cache, HeapTuple tuple, AttrNumber field, bool* isNull)
{
    VERIFY(pinned && cache == INDEXRELID && tuple == &indexTuple);
    alignas(8) static unsigned char storage[128] = {};
    if (field == Anum_pg_index_indclass) {
        auto classes = reinterpret_cast<oidvector*>(storage);
        classes->values[0] = INT4_BTREE_OPS_OID;
        *isNull = false;
        return PointerGetDatum(classes);
    }
    if (field == Anum_pg_index_indoption) {
        alignas(8) static unsigned char options[128] = {};
        *isNull = false;
        return PointerGetDatum(options);
    }
    VERIFY(field == Anum_pg_index_indpred || field == Anum_pg_index_indexprs);
    *isNull = true;
    return 0;
}

int main()
{
    std::string role, name;
    unsigned value;
    VERIFY(std::cin >> role);
    VERIFY(role == "A_QC" || role == "B_QC");
    while (std::cin >> name) {
        VERIFY(std::cin >> value);
        VERIFY(value <= T_InferenceElem);
        NodeTag tag = static_cast<NodeTag>(value);
        Sample sample;
        bool root = sample.Root(tag);
        bool filter = sample.Filter(tag);
        bool upper = sample.Projection(tag);
        bool scan = ScanRoot(tag);
        std::cout << role << " " << mode << " " << name << " " << value << " "
                  << root << filter << upper << scan << "\n";
    }
    VERIFY(std::cin.eof());
}
