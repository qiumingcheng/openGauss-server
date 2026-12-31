/*
 * Offline replay of one endpoint's exported PX signatures. The driver checks
 * the SQL catalog columns and supplies whitespace-separated values on stdin.
 * Link with nodes/list.cpp and --gc-sections. Compile the actual private
 * guards here so the test needs no backend hooks or running SQL service.
 */
#include <iostream>
#include <string>
#include "../gausskernel/runtime/executor/dstore_px_plan.cpp"

namespace {
struct TextValue {
    alignas(8) char bytes[80] = {};
    Datum Set(const std::string& s)
    {
        if (s.size() > sizeof(bytes) - VARHDRSZ)
            abort();
        SET_VARSIZE(bytes, VARHDRSZ + s.size());
        memcpy(VARDATA(bytes), s.data(), s.size());
        return PointerGetDatum(bytes);
    }
};

struct CatalogEntry {
    HeapTupleData tuple = {};
    alignas(8) unsigned char storage[512] = {};
    TextValue value[2];
    bool nulls[2] = {};
    int cache = -1;
    Oid oid = 0;
    int pins = 0;
    bool missing = false;

    void Read(int id)
    {
        cache = id;
        tuple.t_data = reinterpret_cast<HeapTupleHeader>(storage);
        tuple.t_data->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
        std::cin >> oid;
        std::string name, source;
        if (cache == PROCOID) {
            auto p = (Form_pg_proc)GETSTRUCT(&tuple);
            Oid args[2];
            std::cin >> p->pronamespace >> name >> args[0] >> args[1] >> p->prorettype >> p->provolatile
                >> p->proisstrict >> p->proretset >> p->prosecdef >> p->prolang >> p->provariadic
                >> p->proiswindow >> p->proisagg >> p->pronargs >> source;
            memcpy(p->proargtypes.values, args, sizeof(args));
            value[0].Set(source);
        } else if (cache == OPEROID) {
            auto o = (Form_pg_operator)GETSTRUCT(&tuple);
            std::cin >> o->oprnamespace >> name >> o->oprleft >> o->oprright >> o->oprresult >> o->oprcode;
        } else {
            auto a = (Form_pg_aggregate)GETSTRUCT(&tuple);
            a->aggfnoid = oid;
            std::cin >> a->aggtransfn >> a->aggcollectfn >> a->aggfinalfn >> a->aggsortop >> a->aggtranstype;
            for (int i = 0; i < 2; ++i) {
                std::cin >> source;
                nulls[i] = source == "NULL";
                value[i].Set(source);
            }
            std::cin >> a->aggkind >> a->aggnumdirectargs;
        }
        if (!std::cin)
            abort();
    }
};

CatalogEntry entries[23 + 10 + 2];
RegProcedure hashProc = F_HASHINT4;
unsigned rejected = 0;
unsigned qc = 0;
unsigned catalogLine = 0;
#ifdef __SANITIZE_ADDRESS__
const char* const mode = "asan_ubsan";
#else
const char* const mode = "release";
#endif
#define VERIFY(test) do { if (!(test)) { fprintf(stderr, "failed at %d: %s\n", __LINE__, #test); exit(1); } } while (0)

void Reject(bool accepted)
{
    VERIFY(!accepted);
    ++rejected;
}

void Record(const char* table, Oid oid, const char* policy, Oid target = InvalidOid)
{
    VERIFY(rejected > 0);
    for (const auto& entry : entries)
        VERIFY(!entry.pins);
    std::cout << (qc ? "B_QC" : "A_QC") << " " << catalogLine << " " << mode << " " << table << ":" << oid;
    if (target)
        std::cout << "->" << target;
    std::cout << " " << policy << " " << rejected << std::endl;
    rejected = 0;
}

struct ArgList {
    ListCell cells[2] = {};
    List list = {};
    explicit ArgList(void* first, void* second = nullptr)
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

Fragment AllSignatures()
{
    Fragment p = {};
    p.dbNode = p.relNode = p.groupAttr = p.sumAttr = p.countStar = 1;
    p.colCount = 2;
    p.cols[0].type = PX_I4;
    p.cols[1].type = PX_BOOL;
    for (Op op : {Op::Eq, Op::Ne, Op::Lt, Op::Le, Op::Gt, Op::Ge, Op::BoolEq}) {
        p.ops[p.opCount++] = {Op::Column, op == Op::BoolEq ? 2 : 1};
        p.ops[p.opCount++] = {op == Op::BoolEq ? Op::Bool : Op::Int, 1};
        p.ops[p.opCount++] = {op, 0};
        if (p.opCount > 3)
            p.ops[p.opCount++] = {Op::And, 0};
    }
    VERIFY(Valid(p) && Signatures(p));
    return p;
}

template<typename T, typename U>
void Change(const Fragment& p, T& field, U value)
{
    T original = field;
    field = value;
    Reject(Signatures(p));
    field = original;
    VERIFY(Signatures(p));
}

void CheckFilter(Oid oid, Form_pg_operator op)
{
    Var v = {};
    v.xpr.type = T_Var;
    v.varno = v.varattno = 1;
    v.vartype = op->oprleft;
    Const c = {};
    c.xpr.type = T_Const;
    c.consttype = op->oprright;
    c.constbyval = true;
    c.constlen = c.consttype == BOOLOID ? 1 : 4;
    c.constvalue = Int32GetDatum(1);
    ArgList args(&v, &c);
    OpExpr expr = {};
    expr.xpr.type = T_OpExpr;
    expr.opno = oid;
    expr.opfuncid = op->oprcode;
    expr.opresulttype = op->oprresult;
    expr.args = &args.list;
    Fragment p = {};
    p.dbNode = p.relNode = p.colCount = p.countStar = 1;
    p.cols[0].type = ColumnId(v.vartype);
    auto compile = [&](bool query) {
        p.opCount = 0;
        Inputs in{p, nullptr, query};
        return in.Filter((Expr*)&expr);
    };
    VERIFY(compile(true) && compile(false) && p.opCount == 3 && Signatures(p));
    uint8_t bytes[DSTORE_PX_PLAN_BYTES];
    size_t size;
    Fragment peer = {};
    VERIFY(DstorePxPlanEncode(p, bytes, sizeof(bytes), &size));
    VERIFY(DstorePxPlanDecode(bytes, size, &peer) && Signatures(peer));
    // Preserve the operand types but change the final comparison in both forms.
    p.ops[2].op = v.vartype == BOOLOID ? Op::Eq : Op::BoolEq;
    bytes[size - 5] = static_cast<uint8_t>(p.ops[2].op);
    Reject(DstorePxPlanDecode(bytes, size, &peer));
    Reject(DstorePxPlanEncode(p, bytes, sizeof(bytes), &size));
    expr.opfuncid = InvalidOid;
    VERIFY(compile(true));
    Reject(compile(false));
    expr.opfuncid = F_HASHINT4;
    Reject(compile(true));
    expr.opfuncid = op->oprcode;
    c.constlen = 8;
    Reject(compile(false));
}

void CheckCatalog(const Fragment& p, CatalogEntry& row)
{
    Change(p, row.missing, true);
    if (row.cache == PROCOID) {
        auto proc = (Form_pg_proc)GETSTRUCT(&row.tuple);
        Change(p, proc->pronamespace, 0);
        Change(p, proc->prolang, 0);
        Change(p, proc->proretset, true);
        Change(p, proc->provariadic, 23);
        Change(p, proc->prosecdef, true);
        Change(p, proc->proiswindow, true);
        Change(p, proc->provolatile, 'v');
        Change(p, proc->proisagg, !proc->proisagg);
        Change(p, proc->proisstrict, !proc->proisstrict);
        Change(p, proc->prorettype, 0);
        Change(p, proc->pronargs, 3);
        for (int i = 0; i < proc->pronargs; ++i)
            Change(p, proc->proargtypes.values[i], 0);
        Change(p, row.nulls[0], true);
        Change(p, row.value[0].bytes[VARHDRSZ], '?');
        if (row.oid == F_HASHINT4)
            Change(p, hashProc, 0);
    } else if (row.cache == OPEROID) {
        auto op = (Form_pg_operator)GETSTRUCT(&row.tuple);
        Change(p, op->oprnamespace, 0);
        Change(p, op->oprcode, 0);
        Change(p, op->oprleft, 0);
        Change(p, op->oprright, 0);
        Change(p, op->oprresult, 0);
        CheckFilter(row.oid, op);
    } else {
        auto agg = (Form_pg_aggregate)GETSTRUCT(&row.tuple);
        Change(p, agg->aggtransfn, 0);
        Change(p, agg->aggcollectfn, 0);
        Change(p, agg->aggfinalfn, 1);
        Change(p, agg->aggsortop, 1);
        Change(p, agg->aggtranstype, 0);
        Change(p, agg->aggkind, AGGKIND_ORDERED_SET);
        Change(p, agg->aggnumdirectargs, 1);
        for (int i = 0; i < 2; ++i) {
            Change(p, row.nulls[i], !row.nulls[i]);
            if (!row.nulls[i])
                Change(p, row.value[i].bytes[VARHDRSZ], '1');
        }
    }
}

void CheckColumn(Oid type, int len, uint8_t expected)
{
    Fragment p = {};
    p.dbNode = p.relNode = p.colCount = p.countStar = 1;
    p.cols[0].type = ColumnId(type);
    VERIFY(p.cols[0].type == expected);
    if (expected) {
        // Use the exported type width and a one-byte short varlena for inline columns.
        uint8_t row[40] = {};
        memcpy(row + 8, &OgDstore::ROW_MAGIC, 4);
        row[18] = 1;
        row[22] = 24;
        row[24] = len == -1 ? 3 : 1;
        VERIFY(len == -1 || (len > 0 && len <= 8));
        size_t bytes = 24 + (len == -1 ? 1 : len);
        Partial out;
        bool matched;
        VERIFY(DstorePxAccumulate(p, row, bytes, &out, &matched) && matched && out.count == 1);
        Reject(DstorePxAccumulate(p, row, bytes - 1, &out, &matched));
    }
    Var v = {};
    v.xpr.type = T_Var;
    v.varno = v.varattno = 1;
    v.vartype = type;
    Inputs in{p, nullptr, false};
    bool scalar = type == INT4OID || type == BOOLOID;
    if (scalar) {
        VERIFY(in.Filter((Expr*)&v, 0, type));
        if (type == INT4OID)
            VERIFY(in.Emit(Op::IsNull));
        VERIFY(Valid(p));
        Reject(in.Filter((Expr*)&v, 0, type == INT4OID ? BOOLOID : INT4OID));
        p.cols[0].type = PX_I8;
        Reject(Valid(p));
    } else {
        Reject(in.Filter((Expr*)&v, 0, InvalidOid));
        if (!p.cols[0].type)
            Reject(Valid(p));
        else
            VERIFY(Valid(p));
        VERIFY(in.Emit(Op::Column, 1) && in.Emit(Op::IsNull));
        Reject(Valid(p));
    }
    Record("pg_type", type, scalar ? "scalar" : p.cols[0].type ? "skip" : "no_column");
}

void CheckExpression(CatalogEntry& row)
{
    auto proc = (Form_pg_proc)GETSTRUCT(&row.tuple);
    FuncExpr f = {};
    f.xpr.type = T_FuncExpr;
    f.funcid = row.oid;
    f.funcresulttype = proc->prorettype;
    Const c = {};
    c.xpr.type = T_Const;
    c.consttype = proc->proargtypes.values[0];
    ArgList args(&c);
    TextValue value;
    if (proc->pronargs == 1) {
        c.constvalue = value.Set("TimeZone");
        f.args = &args.list;
    }
    Fragment p = {};
    Inputs in{p, nullptr, true};
    VERIFY(FinalOnly(&f));
    Reject(in.Filter((Expr*)&f));
    if (f.args) {
        c.constvalue = value.Set("DateStyle");
        Reject(FinalOnly(&f));
        c.constvalue = value.Set("TimeZone");
    }
    f.funcresulttype = INT4OID;
    Reject(FinalOnly(&f));
    Record("pg_proc", row.oid, "qc_final");
}

void CheckLimit(Oid fn, Oid arg, Oid result, bool cast)
{
    FuncExpr f = {};
    f.xpr.type = T_FuncExpr;
    f.funcid = fn;
    f.funcresulttype = result;
    Const c = {};
    c.xpr.type = T_Const;
    c.consttype = arg;
    c.constvalue = Int32GetDatum(1);
    c.constlen = 4;
    c.constbyval = true;
    ArgList args(&c);
    f.args = &args.list;
    VERIFY(LimitOne((Node*)&f));
    Reject(FinalOnly(&f));
    c.constvalue = Int32GetDatum(2);
    Reject(LimitOne((Node*)&f));
    c.constvalue = Int32GetDatum(1);
    f.funcid = 0;
    Reject(LimitOne((Node*)&f));
    if (cast)
        Record("pg_cast", arg, "limit_one", result);
    else
        Record("pg_proc", fn, "limit_one");
}

// The int8 comparisons belong to QC HAVING. int4 >= int8 must stay local.
void CheckWide(const CatalogEntry& row, Oid opno, Oid fn, Oid left, Oid right, Oid result)
{
    Var v = {};
    v.xpr.type = T_Var;
    v.varno = v.varattno = 1;
    v.vartype = left;
    Const c = {};
    c.xpr.type = T_Const;
    c.consttype = right;
    c.constlen = right == INT8OID ? 8 : 4;
    c.constbyval = true;
    c.constvalue = Int64GetDatum(left == INT4OID ? INT64_C(4294967297) : 1);
    OpExpr op = {};
    op.xpr.type = T_OpExpr;
    op.opno = opno;
    op.opfuncid = fn;
    op.opresulttype = result;
    ArgList args(&v, &c);
    op.args = &args.list;
    Fragment p = {};
    Inputs in{p, nullptr, true};
    Reject(in.Filter((Expr*)&op));
    const char* table = row.cache == PROCOID ? "pg_proc" : "pg_operator";
    if (left == INT4OID) {
        // Use the corresponding int4 constant and comparison as the control.
        c.consttype = INT4OID;
        c.constlen = 4;
        c.constvalue = Int32GetDatum(1);
        op.opno = INT4GEOID;
        op.opfuncid = F_INT4GE;
        VERIFY(in.Filter((Expr*)&op));
        Record(table, row.oid, "local");
    } else {
        Aggref count = {};
        count.xpr.type = T_Aggref;
        count.aggfnoid = COUNTOID;
        count.aggtype = count.aggtrantype = left;
        count.agghas_collectfn = count.aggstar = true;
        count.aggkind = AGGKIND_NORMAL;
        args.cells[0].data.ptr_value = &count;
        VERIFY(Having((Node*)&op, in));
        op.opfuncid = 0;
        Reject(Having((Node*)&op, in));
        op.opfuncid = fn;
        c.constlen = 1;
        Reject(Having((Node*)&op, in));
        Record(table, row.oid, "qc_having");
    }
}

void Replay(const Fragment& p, CatalogEntry& row)
{
    if (row.cache == PROCOID) {
        auto proc = (Form_pg_proc)GETSTRUCT(&row.tuple);
        if (proc->provolatile != 'i')
            return CheckExpression(row);
        Oid* args = proc->proargtypes.values;
        if (row.oid == F_INT48)
            return CheckLimit(row.oid, args[0], proc->prorettype, false);
        if (row.oid == F_INT8GT || row.oid == F_INT84GT || row.oid == F_INT48GE)
            return CheckWide(row, row.oid == F_INT8GT ? INT8GTOID : row.oid == F_INT84GT ? INT84GTOID : INT48GEOID,
                row.oid, args[0], args[1], proc->prorettype);
    } else if (row.cache == OPEROID) {
        auto op = (Form_pg_operator)GETSTRUCT(&row.tuple);
        if (op->oprleft == INT8OID || op->oprright == INT8OID)
            return CheckWide(row, row.oid, op->oprcode, op->oprleft, op->oprright, op->oprresult);
    }
    CheckCatalog(p, row);
    Record(row.cache == PROCOID ? "pg_proc" : row.cache == OPEROID ? "pg_operator" : "pg_aggregate",
        row.oid, "signature");
}
} // namespace

// Replay only the columns and lookups used by the F1 signature guards.
// pg_amproc was not exported. Model the expected hash linkage and a mismatch.
bool get_op_hash_functions(Oid op, RegProcedure* lhs, RegProcedure* rhs)
{
    *lhs = *rhs = hashProc;
    return op == INT4EQOID;
}

HeapTuple SearchSysCache1(int cache, Datum key)
{
    for (auto& row : entries) {
        if (row.cache == cache && row.oid == DatumGetObjectId(key) && !row.missing) {
            ++row.pins;
            return &row.tuple;
        }
    }
    return nullptr;
}

void ReleaseSysCache(HeapTuple tuple)
{
    for (auto& row : entries) {
        if (tuple == &row.tuple) {
            VERIFY(row.pins > 0);
            --row.pins;
            return;
        }
    }
    abort();
}

Datum SysCacheGetAttr(int cache, HeapTuple tuple, AttrNumber field, bool* isNull)
{
    for (auto& row : entries) {
        if (tuple != &row.tuple)
            continue;
        VERIFY(row.cache == cache && row.pins > 0);
        *isNull = false;
        if (cache == AGGFNOID) {
            auto a = (Form_pg_aggregate)GETSTRUCT(tuple);
            if (field == Anum_pg_aggregate_aggkind)
                return CharGetDatum(a->aggkind);
            if (field == Anum_pg_aggregate_aggnumdirectargs)
                return Int16GetDatum(a->aggnumdirectargs);
            VERIFY(field == Anum_pg_aggregate_agginitval || field == Anum_pg_aggregate_agginitcollect);
        } else {
            VERIFY(cache == PROCOID && field == Anum_pg_proc_prosrc);
        }
        int i = cache == AGGFNOID && field == Anum_pg_aggregate_agginitcollect;
        *isNull = row.nulls[i];
        return PointerGetDatum(row.value[i].bytes);
    }
    abort();
}

int main()
{
    VERIFY(std::cin >> qc >> catalogLine);
    VERIFY(qc < 2 && catalogLine > 0);
    for (unsigned i = 0; i < lengthof(entries); ++i)
        entries[i].Read(i < 23 ? PROCOID : i < 33 ? OPEROID : AGGFNOID);
    Fragment p = AllSignatures();
    for (auto& row : entries)
        Replay(p, row);
    for (unsigned i = 0; i < 12; ++i) {
        Oid type;
        int len, expected;
        VERIFY(std::cin >> type >> len >> expected);
        CheckColumn(type, len, expected);
    }
    Oid arg, result, fn;
    VERIFY(std::cin >> arg >> result >> fn);
    CheckLimit(fn, arg, result, true);
    std::string trailing;
    VERIFY(!(std::cin >> trailing) && std::cin.eof());
}
