/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef OG_DSTORE_PX_CACHE_H
#define OG_DSTORE_PX_CACHE_H

#include "executor/dstore_px_plan.h"

struct CachedPlanSource;
struct PortalData;

/* V1 P4 + P5. All byte counts exclude the enclosing libcomm header.
 * The caller owns transaction, grant, assignment ID and deadline checks.
 * No pointers or resource pins escape a call, including error paths. */
namespace DstorePxCache {
constexpr size_t MAX_BODY = 2048;
constexpr size_t MISS_BYTES = 32;
constexpr size_t READY_BYTES = 25;

enum class Result { OK, MISS, REJECT };
enum Mode : uint8_t { ONCE = 1, FULL, REF };
enum Kind : uint8_t { SINGLE, CUSTOM, GENERIC, SHARED, ADAPTIVE };

struct Scope {
    uint64_t qcBoot, peerBoot; /* both zero when F1_CACHE_V1 was not negotiated */
    uint64_t memberEpoch, system, owner, local, remote;
    uint64_t digest[4];
    uint32_t database, relid, user, sessionUser;
};

struct Key {
    uint64_t source, generation, id;
};

struct Exchange {
    Scope scope;
    Key key;
    Kind kind;
    Mode mode;
    uint8_t status; /* READY suffix: 0 not cached, 1 installed, 2 hit */
    uint8_t phase;
    uint8_t count;
    uint64_t sequence; /* local ordering of availability receipts */
    size_t p5Bytes;
    size_t fillBytes;
    uint64_t assignment;
    DstorePxPlan shape; /* immutable template; no bound values */
    DstorePxParam bindings[DSTORE_PX_MAX_PARAMS]; /* this request only */
    size_t length;
    uint8_t bytes[DSTORE_PX_PLAN_BYTES];
};

/* Zero-initialize a new Exchange on each side for each execution. */
bool Prepare(Exchange& x, const Scope& scope, PlannedStmt* stmt, const DstorePxPlan& current,
    uint8_t* body, size_t capacity, size_t* len);
Result Accept(Exchange& x, const Scope& scope, const uint8_t* body, size_t len, DstorePxPlan* out);
bool Miss(Exchange& x, uint64_t assignment, uint8_t* body32);
bool Fill(Exchange& x, uint64_t assignment, const uint8_t* miss, size_t missLen,
    uint8_t* body, size_t capacity, size_t* len);
bool AcceptFill(Exchange& x, uint64_t assignment, const uint8_t* body, size_t len, DstorePxPlan* out);
/* Only call Ready after the local relation, signatures, permissions and
 * read grant have been revalidated. Confirm after the normal READY checks. */
bool Ready(Exchange& x, uint8_t* suffix25, size_t* len);
bool Confirm(Exchange& x, const uint8_t* suffix, size_t len);

/* Called from the native plan lifecycle, never while handing a reference
 * from GetCachedPlan to PortalDefineQuery. */
uint32_t NewSource();
void Forget(uint32_t source, int generation = 0);
void Attach(PortalData* portal, CachedPlanSource* source);
} // namespace DstorePxCache
#endif
