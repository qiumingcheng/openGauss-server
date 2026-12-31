/*-------------------------------------------------------------------------
 * graph_meet.cpp
 *    Bounded hash join of two fixed graph expansions (incl. 24-byte
 *    Graph Meet Key Only midpoint optimization).
 *    Directly ported from PG19 graph_meet.c.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "graph/graph_compat.h"
#include "graph/graph_meet.h"
#include "miscadmin.h"
#include "utils/hashfn.h"
#include "utils/memutils.h"

typedef struct MeetKey
{
    int64       id;
    uint32      copies;
    bool        checked;
    bool        visible;
} MeetKey;

struct GgcMeetState
{
    MemoryContext context;
    GgcFixedState *left;
    GgcFixedState *right;
    uint32      left_hops;
    uint32      right_hops;

    int64      *records;
    uint32     *links;
    uint32     *buckets;
    Size        row_bytes;
    uint32      stride;
    uint32      capacity;
    uint32      allocated;
    uint32      count;
    uint32      match;
    bool        left_seen;
    bool        right_done;
    bool        finished;

    int64      *vertices;
    int64      *edges;
    GgcFixedResult output;

    bool        key_only;
    MeetKey   **left_hits;      /* points into the current right hash batch */
    uint32      hit_count;
    uint32      hit_pos;
    uint32      pending;
    int64       current_key;
    uint64      vertex_checks;
    uint64      batches;
    uint64      rows;
};

GgcMeetState *
GgcMeetBegin(GgcFixedState *left, GgcFixedState *right,
             uint32 left_hops, uint32 right_hops, Size hash_budget, bool key_only)
{
    MemoryContext context;
    GgcMeetState *state;
    uint32      hops;
    bool       *nulls;

    if (!left || !right || left == right || !left_hops || !right_hops ||
        left_hops > PG_INT16_MAX || right_hops > PG_INT16_MAX)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid graph meet inputs")));

    context = AllocSetContextCreate(CurrentMemoryContext,
                                    "fixed graph meet", ALLOCSET_SMALL_SIZES);
    state = (GgcMeetState *) MemoryContextAllocZero(context, sizeof(*state));
    state->context = context;
    state->left = left;
    state->right = right;
    state->left_hops = left_hops;
    state->right_hops = right_hops;
    static_assert(sizeof(MeetKey) % sizeof(int64) == 0, "unaligned graph meet key");
    state->key_only = key_only && GgcFixedCanDeferMeet(left, right);
    state->stride = state->key_only ? sizeof(MeetKey) / sizeof(int64) : 2 * right_hops + 1;
    state->row_bytes = state->key_only ? sizeof(MeetKey) + 2 * sizeof(uint32) :
        GgcMeetRowBytes(right_hops);
    state->capacity = (uint32) (Min(hash_budget, MaxAllocSize) / state->row_bytes);
    if (state->capacity == 0)
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("graph meet hash budget cannot hold one binding")));

    if (state->key_only)
        return state;

    hops = left_hops + right_hops;
    state->vertices = (int64 *) MemoryContextAlloc(context, (hops + 1) * sizeof(int64));
    state->edges = (int64 *) MemoryContextAlloc(context, hops * sizeof(int64));
    state->output.hop_count = hops;
    state->output.vertices = state->vertices;
    state->output.edges = state->edges;
    state->output.payloads = (const Datum *) MemoryContextAllocZero(context, hops * sizeof(Datum));
    nulls = (bool *) MemoryContextAlloc(context, hops * sizeof(bool));
    memset(nulls, true, hops * sizeof(bool));
    state->output.payload_nulls = nulls;
    return state;
}

static MeetKey *
meet_find_key(GgcMeetState *state, int64 key, uint32 bucket)
{
    MeetKey    *keys = (MeetKey *) state->records;

    for (uint32 pos = state->buckets[bucket]; pos; pos = state->links[pos - 1])
    {
        CHECK_FOR_INTERRUPTS();
        if (keys[pos - 1].id == key)
            return &keys[pos - 1];
    }
    return NULL;
}

static bool
meet_build(GgcMeetState *state)
{
    uint32      r = state->right_hops;
    uint32      n = 0;

    if (state->key_only)
    {
        int64       batch[512];

        while (!state->right_done && n < state->capacity)
        {
            uint32      want = Min((uint32) lengthof(batch), state->capacity - n);
            uint32      got;
            MeetKey    *keys;

            CHECK_FOR_INTERRUPTS();
            got = GgcFixedNextMeetCandidates(state->right, batch, want);
            if (got == 0)
            {
                state->right_done = true;
                break;
            }
            if (n + got > state->allocated)
            {
                uint32      alloc = state->allocated ? state->allocated : Min(state->capacity, 256U);
                Size        bytes;

                while (alloc < n + got)
                    alloc = alloc <= state->capacity / 2 ? alloc * 2 : state->capacity;
                alloc = Min(alloc, state->capacity);
                state->allocated = alloc;
                bytes = (Size) state->allocated * state->row_bytes;
                if (state->records)
                    state->records = (int64 *) repalloc(state->records, bytes);
                else
                    state->records = (int64 *) MemoryContextAlloc(state->context, bytes);
            }
            keys = (MeetKey *) state->records;
            for (uint32 i = 0; i < got; i++)
            {
                keys[n].id = batch[i];
                keys[n].copies = 1;
                keys[n].checked = false;
                keys[n].visible = false;
                n++;
            }
        }
    }
    else
    while (!state->right_done && n < state->capacity)
    {
        GgcFixedResult row;
        int64      *record;

        CHECK_FOR_INTERRUPTS();
        if (!GgcFixedNext(state->right, &row))
        {
            state->right_done = true;
            break;
        }
        if (row.hop_count != r)
            elog(ERROR, "unexpected right graph meet path length");

        if (n == state->allocated)
        {
            Size        bytes;

            state->allocated = Min(state->capacity, n ? 2 * n : 16U);
            bytes = state->allocated * state->row_bytes;
            if (state->records)
                state->records = (int64 *) repalloc(state->records, bytes);
            else
                state->records = (int64 *) MemoryContextAlloc(state->context, bytes);
        }
        record = state->records + n * state->stride;
        record[0] = row.vertices[r];
        for (uint32 i = 0; i < r; i++)
        {
            record[1 + i] = row.vertices[r - 1 - i];
            record[1 + r + i] = row.edges[r - 1 - i];
        }
        n++;
    }
    if (!n)
        return false;

    /* Fast-arm eligibility is established by the executor after Begin. */
    if (state->key_only && !state->left_hits && n >= 64 &&
        GgcFixedCanBatchMeetChecks(state->left))
        state->left_hits = (MeetKey **) MemoryContextAlloc(state->context,
            GGC_MEET_MATCH_BATCH * sizeof(MeetKey *));
    state->count = n;
    state->links = (uint32 *) (state->records + n * state->stride);
    state->buckets = state->links + n;
    MemSet(state->buckets, 0, n * sizeof(uint32));
    for (uint32 i = n; i > 0; i--)
    {
        int64       key = state->key_only ? ((MeetKey *) state->records)[i - 1].id :
            state->records[(i - 1) * state->stride];
        uint32      bucket = (uint32) (murmurhash64((uint64) key) % n);

        CHECK_FOR_INTERRUPTS();
        if (state->key_only)
        {
            MeetKey    *prior = meet_find_key(state, key, bucket);

            if (prior)
            {
                prior->copies++;
                continue;
            }
        }
        state->links[i - 1] = state->buckets[bucket];
        state->buckets[bucket] = i;
    }

    if (state->left_seen)
        GgcFixedRescan(state->left);
    state->left_seen = false;
    state->batches++;
    return true;
}

/* Consume only already covered keys, keeping the full left bag and its
 * order. Each distinct matched midpoint needs a single visibility probe
 * per hash batch. Never rebuild the hash until these pointers are drained. */
static MeetKey *
meet_next_hit(GgcMeetState *state)
{
    int64       batch[GGC_MEET_MATCH_BATCH];
    MeetKey    *unchecked[GGC_MEET_MATCH_BATCH];
    bool        visible[GGC_MEET_MATCH_BATCH];

    while (state->hit_pos == state->hit_count)
    {
        CHECK_FOR_INTERRUPTS();
        uint32 got = GgcFixedNextMeetCandidates(state->left, batch, lengthof(batch));
        if (!got)
            return NULL;
        state->left_seen = true;
        state->hit_pos = state->hit_count = 0;
        uint32 probes = 0;
        for (uint32 i = 0; i < got; ++i)
        {
            int64 id = batch[i];
            MeetKey *entry = meet_find_key(state, id,
                (uint32) (murmurhash64((uint64) id) % state->count));
            if (!entry)
                continue;
            if (!entry->checked)
            {
                /* Compact into the consumed prefix of the input buffer. */
                batch[probes] = id;
                unchecked[probes++] = entry;
                entry->checked = true;
            }
            state->left_hits[state->hit_count++] = entry;
        }
        if (probes)
        {
            if (probes == 1)
                visible[0] = GgcFixedMeetVisible(state->left, batch[0]);
            else
                GgcFixedMeetVisibleBatch(state->left, batch, probes, visible);
            for (uint32 i = 0; i < probes; ++i)
                unchecked[i]->visible = visible[i];
            state->vertex_checks += probes;
        }
    }
    return state->left_hits[state->hit_pos++];
}

bool
GgcMeetNextKey(GgcMeetState *state, int64 *key)
{
    Assert(state->key_only);
    GgcFixedCheckMeetScope(state->left);
    while (!state->finished && !state->pending)
    {
        MeetKey    *entry;
        int64       id;

        CHECK_FOR_INTERRUPTS();
        if (!state->count && !meet_build(state))
            break;
        if (state->left_hits)
        {
            entry = meet_next_hit(state);
            if (!entry)
            {
                if (!state->left_seen || state->right_done)
                    break;
                state->count = 0;
                continue;
            }
            if (entry->visible)
            {
                state->current_key = entry->id;
                state->pending = entry->copies;
            }
            continue;
        }
        if (!GgcFixedNextMeetCandidate(state->left, &id))
        {
            if (!state->left_seen || state->right_done)
                break;
            state->count = 0;
            continue;
        }
        state->left_seen = true;
        entry = meet_find_key(state, id, (uint32) (murmurhash64((uint64) id) % state->count));
        if (!entry)
            continue;
        if (!entry->checked)
        {
            entry->visible = GgcFixedMeetVisible(state->left, id);
            entry->checked = true;
            state->vertex_checks++;
        }
        if (entry->visible)
        {
            state->current_key = id;
            state->pending = entry->copies;
        }
    }
    if (!state->pending)
    {
        state->finished = true;
        return false;
    }
    state->pending--;
    state->rows++;
    *key = state->current_key;
    return true;
}

bool
GgcMeetKeyOnly(const GgcMeetState *state)
{
    return state->key_only;
}

uint64
GgcMeetVertexChecks(const GgcMeetState *state)
{
    return state->vertex_checks;
}

bool
GgcMeetNext(GgcMeetState *state, GgcFixedResult *result)
{
    uint32      l = state->left_hops;
    uint32      r = state->right_hops;

    Assert(!state->key_only);
    while (!state->finished)
    {
        GgcFixedResult left;

        CHECK_FOR_INTERRUPTS();
        if (state->match)
        {
            uint32      index = state->match - 1;
            int64      *record = state->records + index * state->stride;

            state->match = state->links[index];
            if (record[0] != state->vertices[l])
                continue;

            memcpy(state->vertices + l + 1, record + 1, r * sizeof(int64));
            memcpy(state->edges + l, record + 1 + r, r * sizeof(int64));
            state->output.binding_ordinal = ++state->rows;
            state->output.prefix_ordinal = state->rows;
            *result = state->output;
            return true;
        }

        if (!state->count && !meet_build(state))
            break;
        if (!GgcFixedNext(state->left, &left))
        {
            if (!state->left_seen || state->right_done)
                break;
            state->count = 0;
            continue;
        }
        state->left_seen = true;
        if (left.hop_count != l)
            elog(ERROR, "unexpected left graph meet path length");
        state->match = state->buckets[(uint32) (murmurhash64((uint64) left.vertices[l]) %
                                      state->count)];
        if (state->match)
        {
            memcpy(state->vertices, left.vertices, (l + 1) * sizeof(int64));
            memcpy(state->edges, left.edges, l * sizeof(int64));
        }
    }
    state->finished = true;
    return false;
}

void
GgcMeetRescan(GgcMeetState *state)
{
    state->count = state->match = state->pending = 0;
    state->hit_pos = state->hit_count = 0;
    state->left_seen = state->right_done = state->finished = false;
    GgcFixedRescan(state->left);
    GgcFixedRescan(state->right);
}

void
GgcMeetEnd(GgcMeetState *state)
{
    if (state)
        MemoryContextDelete(state->context);
}

uint64
GgcMeetBatches(const GgcMeetState *state)
{
    return state ? state->batches : 0;
}

uint64
GgcMeetRows(const GgcMeetState *state)
{
    return state ? state->rows : 0;
}
