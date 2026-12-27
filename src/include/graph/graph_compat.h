/*-------------------------------------------------------------------------
 *
 * graph_compat.h
 *    PG19 -> openGauss (C++11 + Ustore/UBTree) compatibility helpers for
 *    the native graph B-tree / UBTree multi-hop engine.
 *
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_COMPAT_H
#define GRAPH_COMPAT_H

#include "postgres.h"

#include "catalog/pg_type.h"
#include "access/heapam.h"
#include "nodes/pg_list.h"
#include "utils/array.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/syscache.h"

/* Typed allocation macros matching PG16+ style in C++ */
#ifndef palloc_object
#define palloc_object(type) ((type *) palloc(sizeof(type)))
#endif
#ifndef palloc0_object
#define palloc0_object(type) ((type *) palloc0(sizeof(type)))
#endif
#ifndef palloc_array
#define palloc_array(type, count) ((type *) palloc(sizeof(type) * (size_t) (count)))
#endif
#ifndef palloc0_array
#define palloc0_array(type, count) ((type *) palloc0(sizeof(type) * (size_t) (count)))
#endif
#ifndef repalloc_array
#define repalloc_array(ptr, type, count) ((type *) repalloc((ptr), sizeof(type) * (size_t) (count)))
#endif

/* PG17+ typed foreach macros implemented via C++11 range-for (supports break/continue cleanly) */
template <typename T>
struct GraphPtrListRange {
    const List *lst;
    struct Iter {
        ListCell *lc;
        bool operator!=(const Iter &o) const { return lc != o.lc; }
        void operator++() { lc = lnext(lc); }
        T *operator*() const { return (T *) lfirst(lc); }
    };
    Iter begin() const { return Iter{ list_head(lst) }; }
    Iter end() const { return Iter{ NULL }; }
};

struct GraphOidListRange {
    const List *lst;
    struct Iter {
        ListCell *lc;
        bool operator!=(const Iter &o) const { return lc != o.lc; }
        void operator++() { lc = lnext(lc); }
        Oid operator*() const { return lfirst_oid(lc); }
    };
    Iter begin() const { return Iter{ list_head(lst) }; }
    Iter end() const { return Iter{ NULL }; }
};

struct GraphIntListRange {
    const List *lst;
    struct Iter {
        ListCell *lc;
        bool operator!=(const Iter &o) const { return lc != o.lc; }
        void operator++() { lc = lnext(lc); }
        int operator*() const { return lfirst_int(lc); }
    };
    Iter begin() const { return Iter{ list_head(lst) }; }
    Iter end() const { return Iter{ NULL }; }
};

#ifndef foreach_node
#define foreach_node(type, var, lst) for (type *var : GraphPtrListRange<type>{ (lst) })
#endif
#ifndef foreach_ptr
#define foreach_ptr(type, var, lst) for (type *var : GraphPtrListRange<type>{ (lst) })
#endif
#ifndef foreach_oid
#define foreach_oid(var, lst) for (Oid var : GraphOidListRange{ (lst) })
#endif
#ifndef foreach_int
#define foreach_int(var, lst) for (int var : GraphIntListRange{ (lst) })
#endif

static inline List *
graph_list_delete_last(List *list)
{
    if (list == NIL) {
        return NIL;
    }
    return list_truncate(list, list_length(list) - 1);
}

static inline Datum
graph_syscache_getattr_notnull(int cacheId, HeapTuple tup, AttrNumber attnum)
{
    bool isnull = false;
    Datum d = SysCacheGetAttr(cacheId, tup, attnum, &isnull);
    if (isnull) {
        elog(ERROR, "unexpected NULL attribute %d in syscache %d", (int) attnum, cacheId);
    }
    return d;
}

#ifndef table_open
#define table_open(relid, lockmode) heap_open((relid), (lockmode))
#endif
#ifndef table_close
#define table_close(rel, lockmode) heap_close((rel), (lockmode))
#endif

/* Bit utilities */
static inline int
graph_rightmost_one_pos64(uint64 word)
{
    Assert(word != 0);
    return __builtin_ctzll(word);
}

static inline int
graph_popcount64(uint64 word)
{
    return __builtin_popcountll(word);
}

static inline uint32
graph_prevpower2_32(uint32 num)
{
    Assert(num > 0);
    return ((uint32) 1U) << (31 - __builtin_clz(num));
}

/* MemoryContext total bytes accounting (1:1 map to openGauss GetMemoryTotalSpace) */
static inline Size
graph_mcxt_mem_allocated(MemoryContext context, bool recurse)
{
    return GetMemoryTotalSpace(context, recurse);
}

/* Safe typed array construction (openGauss construct_array_builtin only handles CSTRINGOID!) */
static inline ArrayType *
graph_construct_int8_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, INT8OID, sizeof(int64), FLOAT8PASSBYVAL, 'd');
}

static inline ArrayType *
graph_construct_int2_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, INT2OID, sizeof(int16), true, 's');
}

static inline ArrayType *
graph_construct_oid_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, OIDOID, sizeof(Oid), true, 'i');
}

static inline ArrayType *
graph_construct_text_array(Datum *elems, int nelems)
{
    return construct_array(elems, nelems, TEXTOID, -1, false, 'i');
}

static inline void
graph_deconstruct_int2_array(ArrayType *arr, Datum **elemsp, int *nelemsp)
{
    bool *nulls = NULL;
    deconstruct_array(arr, INT2OID, sizeof(int16), true, 's', elemsp, &nulls, nelemsp);
    if (nulls != NULL) {
        pfree(nulls);
    }
}

static inline void
graph_deconstruct_oid_array(ArrayType *arr, Datum **elemsp, int *nelemsp)
{
    bool *nulls = NULL;
    deconstruct_array(arr, OIDOID, sizeof(Oid), true, 'i', elemsp, &nulls, nelemsp);
    if (nulls != NULL) {
        pfree(nulls);
    }
}

static inline void
graph_deconstruct_int8_array(ArrayType *arr, Datum **elemsp, bool **nullsp, int *nelemsp)
{
    deconstruct_array(arr, INT8OID, sizeof(int64), FLOAT8PASSBYVAL, 'd', elemsp, nullsp, nelemsp);
}

static inline void
graph_deconstruct_text_array(ArrayType *arr, Datum **elemsp, bool **nullsp, int *nelemsp)
{
    deconstruct_array(arr, TEXTOID, -1, false, 'i', elemsp, nullsp, nelemsp);
}

/* openGauss Jsonb lookup wrapper (PG19 getKeyJsonValueFromContainer equivalent) */
static inline JsonbValue *
graph_jsonb_get_key(JsonbSuperHeader sheader, const char *keyval, int keylen, JsonbValue *res)
{
    JsonbValue kval;
    JsonbValue *found;

    kval.type = jbvString;
    kval.string.val = (char *) keyval;
    kval.string.len = keylen;

    found = findJsonbValueFromSuperHeader(sheader, JB_FOBJECT, NULL, &kval);
    if (found == NULL) {
        return NULL;
    }
    if (res != NULL) {
        *res = *found;
        pfree(found);
        return res;
    }
    return found;
}

#endif /* GRAPH_COMPAT_H */
