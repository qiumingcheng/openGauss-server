/* SPDX-License-Identifier: MulanPSL-2.0 */
#include "postgres.h"
#include "executor/dstore_px_cache.h"
#include "libcomm/dstore_px_wire.h"
#include "tcop/pquery.h"
#include "utils/portal.h"
#include "utils/plancache.h"
#include "catalog/catversion.h"
#include <atomic>
#include <cstring>
#include <pthread.h>

#ifdef OG_DSTORE_MULTIWRITE_V3
namespace DstorePxCache {
namespace {
using DstorePxWire::Get;
using DstorePxWire::Put;
static_assert(sizeof(CachedPlanSource) == 384 && offsetof(CachedPlanSource, dstorePxSource) == 4 &&
    offsetof(CachedPlanSource, raw_parse_tree) == 8, "incompatible CachedPlanSource ABI");
static_assert(sizeof(PortalData) == 344 && offsetof(PortalData, posOverflow) == 170 &&
    offsetof(PortalData, dstorePxKind) == 171 && offsetof(PortalData, dstorePxSource) == 172 &&
    offsetof(PortalData, portalPos) == 176, "incompatible Portal ABI");

#define PX_STRING_INNER(x) #x
#define PX_STRING(x) PX_STRING_INNER(x)
constexpr char BUILD[] = "DStorePX-F1/1:" PX_STRING(PG_VERSION_NUM) ":" PX_STRING(CATALOG_VERSION_NO);
#undef PX_STRING
#undef PX_STRING_INNER
constexpr size_t BUILD_LEN = sizeof(BUILD) - 1;
constexpr size_t KEY_LEN = 24;
constexpr size_t PREFIX = 8 + BUILD_LEN;
static_assert(BUILD_LEN <= 128 && MAX_BODY >= 2 + DSTORE_PX_MAX_PARAMS * 12 +
    2 + KEY_LEN + PREFIX + DSTORE_PX_PLAN_BYTES, "V1 P4/P5 ceiling");

enum Phase : uint8_t {
    Initial, Sent, NeedTemplate, Waiting, Filled, Validating, Complete, Invalid
};
std::atomic<uint32_t> sources(0);
std::atomic<uint64_t> numbers(0);

/* Exhaustion disables caching. Never recycle an earlier identity. */
template<typename T> T Next(std::atomic<T>& n)
{
    T old = n.load(std::memory_order_relaxed);
    while (old != static_cast<T>(-1)) {
        if (n.compare_exchange_weak(old, old + 1, std::memory_order_relaxed))
            return old + 1;
    }
    return 0;
}

bool Same(const Scope& a, const Scope& b)
{
    return a.qcBoot == b.qcBoot && a.peerBoot == b.peerBoot && a.memberEpoch == b.memberEpoch &&
        a.system == b.system && a.owner == b.owner && a.local == b.local && a.remote == b.remote &&
        a.database == b.database && a.relid == b.relid && a.user == b.user && a.sessionUser == b.sessionUser &&
        !memcmp(a.digest, b.digest, sizeof(a.digest));
}

bool Same(const Key& a, const Key& b)
{
    return a.source == b.source && a.generation == b.generation && a.id == b.id;
}

bool Same(const DstorePxPlan& a, const DstorePxPlan& b)
{
    if (a.dbNode != b.dbNode || a.relNode != b.relNode || a.colCount != b.colCount ||
        a.countStar != b.countStar || a.sumAttr != b.sumAttr || a.groupAttr != b.groupAttr ||
        a.opCount != b.opCount || a.paramCount != b.paramCount)
        return false;
    for (unsigned i = 0; i < a.colCount; ++i) {
        if (a.cols[i].type != b.cols[i].type || a.cols[i].nullable != b.cols[i].nullable)
            return false;
    }
    for (unsigned i = 0; i < a.opCount; ++i) {
        if (a.ops[i].op != b.ops[i].op || a.ops[i].arg != b.ops[i].arg)
            return false;
    }
    for (unsigned i = 0; i < a.paramCount; ++i) {
        if (a.params[i].slot != b.params[i].slot || a.params[i].kind != b.params[i].kind)
            return false;
    }
    return true;
}

/* Each lookup takes a private copy. No slot points into a Portal, a query
 * or an allocator. Eviction never invalidates an in-flight copy. */
struct Entry {
    Scope scope;
    Key key;
    uint64_t age;
    uint64_t lastReady;
    bool available;
    DstorePxPlan shape;
    size_t length;
    uint8_t bytes[DSTORE_PX_PLAN_BYTES];
};
constexpr unsigned SETS = 16;
constexpr unsigned WAYS = 4;
struct Table {
    pthread_mutex_t lock;
    uint64_t clock;
    Entry sets[SETS][WAYS];
};
Table coordinator = {PTHREAD_MUTEX_INITIALIZER, 0, {}};
Table participant = {PTHREAD_MUTEX_INITIALIZER, 0, {}};
static_assert(sizeof(Table) * 2 <= 256 * 1024, "F1 template budget per instance");

class LockedSet {
public:
    LockedSet(Table& table, const Exchange& x) : m_table(table)
    {
        pthread_mutex_lock(&table.lock);
        /* Index only. Compare scope and identity in full before use. */
        const uint64_t hash = x.key.source * 7 + x.key.generation;
        m_set = table.sets[hash % SETS];
    }
    ~LockedSet() { pthread_mutex_unlock(&m_table.lock); }

    Entry* Lookup(const Exchange& x, bool remote)
    {
        for (unsigned i = 0; i < WAYS; ++i) {
            Entry& e = m_set[i];
            if (!e.key.id || e.key.source != x.key.source || e.key.generation != x.key.generation)
                continue;
            if (remote ? (e.scope.qcBoot == x.scope.qcBoot && e.key.id == x.key.id) :
                (Same(e.scope, x.scope) && Same(e.shape, x.shape))) {
                e.age = ++m_table.clock;
                return &e;
            }
        }
        return nullptr;
    }

    void Publish(const Exchange& x)
    {
        Entry* target = m_set;
        for (unsigned i = 1; i < WAYS; ++i) {
            if (m_set[i].age < target->age)
                target = &m_set[i];
        }
        target->scope = x.scope;
        target->key = x.key;
        target->shape = x.shape;
        target->length = x.length;
        memcpy(target->bytes, x.bytes, x.length);
        target->age = ++m_table.clock;
        target->available = false;
        target->lastReady = 0;
    }
private:
    Table& m_table;
    Entry* m_set;
};

void Origin(Exchange& x, PlannedStmt* stmt)
{
    Portal portal = ActivePortal;
    if (!stmt || !portal || list_length(portal->stmts) != 1 || linitial(portal->stmts) != stmt)
        return;
    CachedPlan* cp = portal->cplan;
    if (!cp || cp->magic != CACHEDPLAN_MAGIC || !cp->is_valid || cp->is_oneshot ||
        !cp->is_saved || cp->generation < 1 || list_length(cp->stmt_list) != 1)
        return;
    PlannedStmt* original = (PlannedStmt*)linitial(cp->stmt_list);
    if (!original || !IsA(original, PlannedStmt) || original->dstorePxEligible != 1 || stmt->dstorePxEligible != 1 ||
        original->transientPlan || stmt->transientPlan)
        return;
    x.kind = static_cast<Kind>(portal->dstorePxKind);
    if (!portal->dstorePxSource || !x.scope.qcBoot ||
        (x.kind != GENERIC && x.kind != ADAPTIVE && x.kind != SHARED) ||
        (x.kind == SHARED) != cp->isShared() || (x.kind == ADAPTIVE) != cp->is_candidate)
        return;
    /* Never register a potentially parameter-specialized shape. Each
     * external parameter must still occur as a typed slot in F1. */
    const int count = portal->portalParams ? portal->portalParams->numParams : 0;
    if (count != x.shape.paramCount)
        return;
    for (int i = 0; i < count; ++i) {
        if (x.shape.params[i].slot != i + 1)
            return;
    }
    x.key.source = portal->dstorePxSource;
    x.key.generation = cp->generation;
}

void Reuse(Exchange& x, const Entry& e)
{
    x.key = e.key;
    x.length = e.length;
    memcpy(x.bytes, e.bytes, e.length);
    x.mode = e.available ? REF : FULL;
}

bool LookupOrBuild(Exchange& x)
{
    if (x.key.source && (x.sequence = Next(numbers)) != 0) {
        LockedSet set(coordinator, x);
        const Entry* e = set.Lookup(x, false);
        if (e) {
            Reuse(x, *e);
            return true;
        }
    }
    if (!DstorePxPlanEncode(x.shape, x.bytes, sizeof(x.bytes), &x.length))
        return false;
    if (!x.sequence || !(x.key.id = Next(numbers))) {
        x.mode = ONCE;
        x.key = {};
        return true;
    }
    /* Resolve concurrent cold misses without encoding under the lock. */
    LockedSet set(coordinator, x);
    const Entry* e = set.Lookup(x, false);
    if (e)
        Reuse(x, *e);
    else {
        set.Publish(x);
        x.mode = FULL;
    }
    return true;
}

bool ValidScope(const Scope& s)
{
    return ((s.qcBoot != 0) == (s.peerBoot != 0)) && s.memberEpoch && s.system && s.owner <= 1 &&
        s.local && s.remote && s.database && s.relid && s.user && s.sessionUser;
}

void WriteKey(uint8_t* p, const Key& k)
{
    Put(p, k.source, 8);
    Put(p + 8, k.generation, 8);
    Put(p + 16, k.id, 8);
}

Key ReadKey(const uint8_t* p)
{
    return {Get(p, 8), Get(p + 8, 8), Get(p + 16, 8)};
}

void WriteTemplate(const Exchange& x, uint8_t* p)
{
    Put(p, BUILD_LEN, 4);
    memcpy(p + 4, BUILD, BUILD_LEN);
    Put(p + 4 + BUILD_LEN, x.length, 4);
    memcpy(p + PREFIX, x.bytes, x.length);
}

bool ReadTemplate(Exchange& x, const uint8_t* p, size_t len)
{
    if (len <= PREFIX || len > PREFIX + DSTORE_PX_PLAN_BYTES || Get(p, 4) != BUILD_LEN ||
        memcmp(p + 4, BUILD, BUILD_LEN) || Get(p + 4 + BUILD_LEN, 4) != len - PREFIX)
        return false;
    x.length = len - PREFIX;
    memcpy(x.bytes, p + PREFIX, x.length);
    if (!DstorePxPlanDecode(x.bytes, x.length, &x.shape))
        return false;
    for (int i = 0; i < x.shape.paramCount; ++i) {
        if (!x.shape.params[i].isNull || x.shape.params[i].value)
            return false;
    }
    return true;
}

size_t ValueSize(const DstorePxParam& p)
{
    return p.isNull ? 0 : p.kind == 1 ? 4 : 1;
}

bool ReadParams(Exchange& x, const uint8_t*& p, const uint8_t* end)
{
    if (end - p < 2 || Get(p, 2) > DSTORE_PX_MAX_PARAMS)
        return false;
    x.count = Get(p, 2);
    p += 2;
    for (int i = 0; i < x.count; ++i) {
        if (end - p < 8)
            return false;
        DstorePxParam& b = x.bindings[i];
        b.slot = Get(p, 2);
        b.kind = p[2];
        b.isNull = p[3];
        const size_t n = Get(p + 4, 4);
        p += 8;
        if (!b.slot || (i && b.slot <= x.bindings[i - 1].slot) ||
            (b.kind != 1 && b.kind != 2) || b.isNull > 1 || n != ValueSize(b) || n > (size_t)(end - p))
            return false;
        b.value = static_cast<int32_t>(Get(p, n));
        if (b.kind == 2 && b.value > 1)
            return false;
        p += n;
    }
    return true;
}

bool Instantiate(Exchange& x, DstorePxPlan* out)
{
    if (x.count != x.shape.paramCount || x.scope.database != x.shape.dbNode)
        return false;
    DstorePxPlan current = x.shape;
    for (int i = 0; i < x.count; ++i) {
        if (current.params[i].slot != x.bindings[i].slot || current.params[i].kind != x.bindings[i].kind)
            return false;
        current.params[i] = x.bindings[i];
    }
    if (!DstorePxWithinBounds(current, 0))
        return false;
    *out = current;
    x.phase = Validating;
    return true;
}
} // namespace

uint32_t NewSource()
{
    return Next(sources);
}

void Forget(uint32_t source, int generation)
{
    if (!source)
        return;
    pthread_mutex_lock(&coordinator.lock);
    for (auto& set : coordinator.sets) {
        for (Entry& e : set) {
            if (e.key.source == source && (!generation || e.key.generation == (uint64_t)generation))
                e = {};
        }
    }
    pthread_mutex_unlock(&coordinator.lock);
}

/* Stamp the original plan after the portal owns its reference. No
 * pointer to a potentially shorter-lived plan source is retained. */
void Attach(Portal portal, CachedPlanSource* source)
{
    portal->dstorePxSource = 0;
    portal->dstorePxKind = SINGLE;
    CachedPlan* cp = portal->cplan;
    if (!cp || !source || source->magic != CACHEDPLANSOURCE_MAGIC || cp->magic != CACHEDPLAN_MAGIC ||
        !source->is_valid || !source->is_saved || source->is_oneshot || !source->is_complete ||
        !cp->is_saved || !cp->is_valid || cp->is_oneshot || cp->generation <= 0)
        return;
    if (cp == source->cplan) {
        portal->dstorePxKind = CUSTOM;
        return;
    }
    if (!source->dstorePxSource || !source->gpc.status.IsValid())
        return;
    if (cp->isShared()) {
        if (cp != source->gplan || !source->gpc.status.InShareTable() ||
            source->gpc.status.InShareTableInvalidList() || !source->gpc.key ||
            source->gpc.status.GetRefCount() <= 0 || cp->global_refcount <= 0)
            return;
        portal->dstorePxKind = SHARED;
    } else if (!source->gpc.status.IsPrivatePlan()) {
        /* Includes unpublished GPC candidates and GPC_UNSHARED. */
        return;
    } else if (cp->is_candidate) {
        const PlanManager* manager = source->planManager;
        if (!manager || !manager->is_valid || !cp->cpi || cp->cpi->plan != cp ||
            cp->cpi->status == ADPT_PLAN_KNOCKOUT || !list_member_ptr(manager->candidatePlans, cp))
            return;
        portal->dstorePxKind = ADAPTIVE;
    } else {
        if (source->planManager || cp != source->gplan)
            return;
        portal->dstorePxKind = GENERIC;
    }
    portal->dstorePxSource = source->dstorePxSource;
}

bool Prepare(Exchange& x, const Scope& scope, PlannedStmt* stmt, const DstorePxPlan& current,
    uint8_t* body, size_t capacity, size_t* len)
{
    if (x.phase != Initial || !body || !len || !ValidScope(scope) || scope.database != current.dbNode ||
        !DstorePxWithinBounds(current, 0))
        return false;
    x.phase = Invalid;
    x.scope = scope;
    x.shape = current;
    size_t p4 = 2;
    for (int i = 0; i < current.paramCount; ++i) {
        p4 += 8 + ValueSize(current.params[i]);
        x.shape.params[i].isNull = 1;
        x.shape.params[i].value = 0;
    }
    Origin(x, stmt);
    if (!LookupOrBuild(x))
        return false;
    x.p5Bytes = 2 + (x.mode == ONCE ? 0 : KEY_LEN) + (x.mode == REF ? 0 : PREFIX + x.length);
    if (p4 + x.p5Bytes > capacity)
        return false;
    Put(body, current.paramCount, 2);
    uint8_t* p = body + 2;
    for (int i = 0; i < current.paramCount; ++i) {
        const DstorePxParam& b = current.params[i];
        const size_t n = ValueSize(b);
        Put(p, b.slot, 2);
        p[2] = b.kind;
        p[3] = b.isNull;
        Put(p + 4, n, 4);
        Put(p + 8, b.value, n);
        p += 8 + n;
    }
    Put(p, x.mode, 2);
    p += 2;
    if (x.mode != ONCE) {
        WriteKey(p, x.key);
        p += KEY_LEN;
    }
    if (x.mode != REF)
        WriteTemplate(x, p);
    *len = p4 + x.p5Bytes;
    x.phase = Sent;
    return true;
}

Result Accept(Exchange& x, const Scope& scope, const uint8_t* body, size_t len, DstorePxPlan* out)
{
    if (x.phase != Initial || !body || len > MAX_BODY || !out || !ValidScope(scope))
        return Result::REJECT;
    x.phase = Invalid;
    x.scope = scope;
    const uint8_t* end = body + len;
    const uint8_t* p = body;
    if (!ReadParams(x, p, end) || end - p < 2)
        return Result::REJECT;
    x.p5Bytes = end - p;
    const uint16_t mode = Get(p, 2);
    p += 2;
    if (mode != ONCE && mode != FULL && mode != REF)
        return Result::REJECT;
    x.mode = static_cast<Mode>(mode);
    if (x.mode != ONCE) {
        if (!scope.qcBoot || (size_t)(end - p) < KEY_LEN)
            return Result::REJECT;
        x.key = ReadKey(p);
        p += KEY_LEN;
        if (!x.key.id || !x.key.source || !x.key.generation)
            return Result::REJECT;
    }
    if (x.mode == REF) {
        if (p != end)
            return Result::REJECT;
        LockedSet set(participant, x);
        const Entry* e = set.Lookup(x, true);
        if (!e) {
            x.phase = NeedTemplate;
            return Result::MISS;
        }
        if (!Same(x.scope, e->scope))
            return Result::REJECT;
        x.shape = e->shape;
        x.status = 2;
    } else {
        if (!ReadTemplate(x, p, end - p))
            return Result::REJECT;
        if (x.mode == FULL) {
            LockedSet set(participant, x);
            const Entry* e = set.Lookup(x, true);
            if (e && (!Same(x.scope, e->scope) || !Same(x.shape, e->shape)))
                return Result::REJECT;
        }
    }
    return Instantiate(x, out) ? Result::OK : Result::REJECT;
}

bool Miss(Exchange& x, uint64_t assignment, uint8_t* body32)
{
    if (x.phase != NeedTemplate || !assignment || !body32)
        return false;
    Put(body32, assignment, 8);
    WriteKey(body32 + 8, x.key);
    x.assignment = assignment;
    x.phase = Waiting;
    return true;
}

bool Fill(Exchange& x, uint64_t assignment, const uint8_t* miss, size_t missLen,
    uint8_t* body, size_t capacity, size_t* len)
{
    if (x.phase != Sent || x.mode != REF)
        return false;
    x.phase = Invalid;
    const size_t size = MISS_BYTES + PREFIX + x.length;
    if (!assignment || !miss || !body || !len || size > capacity || missLen != MISS_BYTES ||
        Get(miss, 8) != assignment || !Same(x.key, ReadKey(miss + 8)))
        return false;
    Put(body, assignment, 8);
    WriteKey(body + 8, x.key);
    WriteTemplate(x, body + MISS_BYTES);
    x.fillBytes = *len = size;
    x.phase = Filled;
    return true;
}

bool AcceptFill(Exchange& x, uint64_t assignment, const uint8_t* body, size_t len, DstorePxPlan* out)
{
    if (x.phase != Waiting)
        return false;
    x.phase = Invalid;
    if (x.assignment != assignment || !out || !body || len <= MISS_BYTES || len > MAX_BODY ||
        Get(body, 8) != assignment || !Same(x.key, ReadKey(body + 8)) ||
        !ReadTemplate(x, body + MISS_BYTES, len - MISS_BYTES))
        return false;
    x.fillBytes = len;
    return Instantiate(x, out);
}

bool Ready(Exchange& x, uint8_t* suffix25, size_t* len)
{
    if (x.phase != Validating || !len || (!suffix25 && x.mode != ONCE))
        return false;
    x.phase = Invalid;
    if (x.mode != ONCE) {
        /* Publish only after storage binding and signature revalidation. */
        if (x.status != 2) {
            LockedSet set(participant, x);
            Entry* e = set.Lookup(x, true);
            if (e && (!Same(x.scope, e->scope) || !Same(x.shape, e->shape)))
                return false;
            if (!e)
                set.Publish(x);
            x.status = 1;
        }
        WriteKey(suffix25, x.key);
        suffix25[KEY_LEN] = x.status;
    }
    *len = x.mode == ONCE ? 0 : READY_BYTES;
    x.phase = Complete;
    return true;
}

bool Confirm(Exchange& x, const uint8_t* suffix, size_t len)
{
    const bool direct = x.mode == REF && x.phase == Sent;
    if (x.phase != Sent && x.phase != Filled)
        return false;
    x.phase = Invalid;
    if (x.mode == ONCE) {
        if (len)
            return false;
    } else {
        if (!suffix || len != READY_BYTES || !Same(x.key, ReadKey(suffix)))
            return false;
        x.status = suffix[KEY_LEN];
        if (direct ? x.status != 2 : x.status > 1)
            return false;
        LockedSet set(coordinator, x);
        Entry* e = set.Lookup(x, false);
        /* Ignore delayed receipts for evicted or retired generations. */
        if (e && Same(x.key, e->key) && x.sequence > e->lastReady) {
            e->lastReady = x.sequence;
            e->available = x.status != 0;
        }
    }
    x.phase = Complete;
    return true;
}
} // namespace DstorePxCache
#endif
