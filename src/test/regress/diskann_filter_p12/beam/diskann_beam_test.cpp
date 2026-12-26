// Independent ordered-set oracle for the production DiskANN query beam.
// verify_diskann_beam.py extracts the implementation into a temporary include.
#ifdef NDEBUG
#error "Compile the differential test with assertions enabled"
#endif
#include <algorithm>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <map>
#include <random>
#include <set>
#include <utility>
#include <vector>

using BlockNumber = uint32_t;
static std::vector<void*> allocations;
static void* palloc(size_t size)
{
    void* memory = std::malloc(size);
    assert(memory != nullptr);
    allocations.push_back(memory);
    return memory;
}

#define Assert(expr) assert(expr)
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define ereport(level, detail) ((void)0)
#include "actual_diskann_beam.inc"

using Key = std::pair<float, BlockNumber>;
static Key key(const DiskAnnBeamNode* n)
{
    return {n->distance, n->id};
}

static uint64_t cases, attempts, expansions, deadNodes, refined, skipped, pendingEvictions, expandedEvictions;
static uint64_t replays, partitions;

struct Trial {
    DiskAnnQueryBeam beam = {};
    const int width;
    const int reserve;
    int capacity;
    uint32_t sequence = 0;
    int steps = 0;
    bool extended = false;
    std::map<Key, bool> active;
    std::set<Key> pending;
    std::set<Key> overflow; // Keep every discarded pending node. No partition or slot reuse here.
    std::set<BlockNumber> expanded;

    Trial(int width, int reserve) : width(width), reserve(reserve), capacity(width)
    {
        assert(allocations.empty());
        beam.init(width, reserve);
        cases++;
    }

    ~Trial()
    {
        for (void* ptr : allocations)
            std::free(ptr);
        allocations.clear();
    }

    void check() const
    {
        assert(beam.expanded == steps && beam.capacity == capacity);
        assert(beam.active.count == static_cast<int>(active.size()));
        assert(beam.pending.count == static_cast<int>(pending.size()));
        assert(beam.active.count <= capacity);
        if (!pending.empty())
            assert(key(beam.pending.items[0]) == *pending.begin());
        if (!active.empty())
            assert(key(beam.active.items[0]) == active.rbegin()->first);
    }

    void audit() const
    {
        check();
        for (int i = 0; i < beam.active.count; ++i) {
            auto* n = beam.active.items[i];
            assert(n->active_pos == i && active.at(key(n)) == n->late);
            assert((n->pending_pos >= 0) == (pending.count(key(n)) == 1));
            if (n->pending_pos >= 0) {
                assert(n->pending_pos < beam.pending.count);
                assert(beam.pending.items[n->pending_pos] == n);
            }
            assert(i == 0 || key(n) < key(beam.active.items[(i - 1) / 2]));
        }
        for (int i = 0; i < beam.pending.count; ++i) {
            auto* n = beam.pending.items[i];
            assert(n->pending_pos == i && pending.count(key(n)) == 1);
            assert(i == 0 || key(beam.pending.items[(i - 1) / 2]) < key(n));
        }
        if (!extended && reserve > 0) {
            // The first reserve entries must be recoverable even after many compactions.
            assert(beam.deferred >= 0 && beam.deferred < 2 * reserve);
            std::set<Key> actual;
            for (int i = 0; i < beam.deferred; ++i) {
                Key k = key(beam.active.items[width + i]);
                assert(actual.insert(k).second && overflow.count(k) == 1);
            }
            size_t keep = std::min(overflow.size(), static_cast<size_t>(reserve));
            assert(actual.size() >= keep);
            auto wanted = overflow.begin();
            for (size_t i = 0; i < keep; ++i)
                assert(actual.count(*wanted++) == 1);
        }
    }

    void discover(float distance)
    {
        // Real callers already deduplicate block IDs. Keep ties frequent, IDs nonmonotonic.
        BlockNumber id = (++sequence) * 2654435761U;
        Key k(distance, id);
        int previous = beam.deferred;
        beam.insert(id, distance);
        if (beam.deferred < previous)
            partitions++;
        attempts++;
        active.emplace(k, steps > capacity / 2);
        pending.insert(k);
        if (static_cast<int>(active.size()) > capacity) {
            Key worst = active.rbegin()->first;
            active.erase(worst);
            if (pending.erase(worst)) {
                if (worst != k)
                    pendingEvictions++;
                if (!extended && reserve)
                    overflow.insert(worst);
            } else {
                expandedEvictions++;
            }
        }
        check();
    }

    void expand(bool dead = false)
    {
        assert(!pending.empty());
        auto* next = beam.pending.items[0];
        Key expected = *pending.begin();
        assert(key(next) == expected);
        assert(expanded.insert(next->id).second);
        ++steps;
        ++beam.expanded;
        expansions++;
        beam.pending.erase(next);
        pending.erase(expected);
        if (dead) {
            beam.active.erase(next);
            active.erase(expected);
            deadNodes++;
        }
        check();
    }

    void drain()
    {
        while (!pending.empty())
            expand();
    }

    bool refine()
    {
        assert(pending.empty());
        audit();
        int half = capacity / 2;
        int late = 0;
        int n = 0;
        for (const auto& entry : active) {
            if (n++ == half)
                break;
            late += entry.second;
        }
        int totalLate = 0;
        for (const auto& entry : active)
            totalLate += entry.second;
        bool expected = !extended && !overflow.empty() &&
            static_cast<int>(active.size()) == capacity && (late > half / 32 || totalLate > capacity / 8);
        bool got = beam.refine();
        assert(got == expected);
        if (expected) {
            extended = true;
            capacity += (late > half / 10) ? reserve : std::min(reserve, capacity * 3);
            ++refined;
            // Replay only the globally closest spare entries, independent of heap layout.
            for (const Key& k : overflow) {
                if (static_cast<int>(active.size()) == capacity)
                    break;
                assert(expanded.count(k.second) == 0);
                active.emplace(k, steps > capacity / 2);
                pending.insert(k);
                ++replays;
            }
        } else {
            skipped++;
        }
        audit();
        return got;
    }

    void finish()
    {
        drain();
        audit();
        int count = beam.finish();
        assert(count == static_cast<int>(active.size()));
        int i = 0;
        for (auto& entry : active)
            assert(key(beam.active.items[i++]) == entry.first);
    }
};

// Check both cutoffs, including exact threshold values and odd widths.
// Force empty, partial, exactly full and repeatedly compacted replay tails.
static void boundary(int width, int reserve, int late, int discarded, bool shrink)
{
    Trial t(width, reserve);
    for (int i = 0; i < width - late; ++i)
        t.discover(100.f + i);
    for (int i = 0; i <= width / 2; ++i)
        t.expand();
    for (int i = 0; i < late; ++i)
        t.discover(0.f);
    for (int i = 0; i < discarded; ++i)
        t.discover(2000.f + i % 3);
    if (shrink)
        t.expand(true);
    t.drain();
    bool expected = !shrink && reserve && discarded && late > (width / 2) / 32;
    assert(t.refine() == expected);
    if (expected) {
        // New discoveries can displace both queued and already expanded members.
        t.expand();
        for (int i = 0; i < width + reserve + 1; ++i)
            t.discover(-1.f);
        t.drain();
        assert(!t.refine());
    }
    t.finish();
}

static void randomized(int width, int reserve, std::mt19937& rng)
{
    Trial t(width, reserve);
    int total = width * 2 + 200;
    for (int i = 0; i < total; ++i) {
        if (!t.pending.empty() && rng() % 4 == 0)
            t.expand(rng() % 5 == 0);
        float priority = static_cast<float>(static_cast<int>(rng() % 17) - 8);
        if (i % 13 == 0)
            priority = std::numeric_limits<float>::infinity();
        if (i % 29 == 0)
            priority = -0.f;
        t.discover(priority);
        if (i % 4096 == 127)
            t.audit();
    }
    t.drain();
    if (t.refine()) {
        for (int i = 0; i < 32 && !t.pending.empty(); ++i) {
            t.expand(i % 7 == 0);
            t.discover(-static_cast<float>(i));
        }
        t.drain();
        assert(!t.refine());
    }
    t.finish();
}

int main(int argc, char** argv)
{
    assert(argc == 2);
    std::mt19937 rng(std::strtoul(argv[1], nullptr, 10));
    Trial(1, 0).finish();
    for (int width : {20, 21, 63, 160, 512}) {
        for (int reserve : {1, 3, 37, 128}) {
            for (int late : {0, width / 64, width / 64 + 1, width / 20, width / 20 + 1}) {
                for (int discarded : {0, 1, reserve - 1, reserve, 2 * reserve - 1, 2 * reserve, 7 * reserve + 1})
                    boundary(width, reserve, late, discarded, false);
                boundary(width, reserve, late, 7 * reserve + 1, true);
            }
        }
    }
    for (int width : {1, 2, 3, 7, 16, 33, 95, 256, 512, 1536, 2560, 4096, 8192, 32767, 32768}) {
        randomized(width, 0, rng);
        if (width < 32768)
            randomized(width, std::min(32768 - width, 7 * width), rng);
    }
    assert(pendingEvictions && expandedEvictions && partitions && deadNodes && refined && skipped);
    std::cout << "{\"status\":\"PASS\",\"trials\":" << cases << ",\"discoveries\":" << attempts
              << ",\"expansions\":" << expansions << ",\"dead_removed\":" << deadNodes
              << ",\"pending_evictions\":" << pendingEvictions << ",\"expanded_evictions\":" << expandedEvictions
              << ",\"refinements\":" << refined << ",\"refine_skips\":" << skipped
              << ",\"deferred_replays\":" << replays << "}\n";
}
