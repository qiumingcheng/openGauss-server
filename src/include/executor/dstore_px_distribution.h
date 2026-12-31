/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef OG_DSTORE_PX_DISTRIBUTION_H
#define OG_DSTORE_PX_DISTRIBUTION_H

#include "postgres.h"
#include "access/hash.h"
#include "executor/dstore_px_local.h"
#include "px/dstore_px.h"

namespace DstorePxDistribution {
/* Query-local mapping, not a wire struct. V1 fixes hashint4, int4eq,
 * alternating A/B buckets and equal per-member DOP. Only prechecked bare
 * int4 attributes qualify. Changes to these rules require a new version. */
constexpr uint32_t INT4_V1 = 1;
enum class Policy : uint8_t { Group = 1, InnerRepartition, InnerBroadcastBuild };
enum class Input : uint8_t { Group, Probe, Build };
struct Mapping {
    uint32_t version;
    Policy policy;
    uint8_t dop;
    uint8_t firstAttr; /* 1-based group or probe attribute */
    uint8_t buildAttr; /* zero for Group */
};

using Targets = uint32_t;
static_assert(2 * DstorePxLocal::MAX_LOCAL_LANES < 32, "target mask width");
static_assert(BUCKETDATALEN == 16384, "review mapping version before changing the bucket count");

class Router {
public:
    /* Executed before START. The caller validates each grant against its
     * own scan and retains both pins. Comparing roots does not acquire G. */
    bool Bind(const Mapping& local, const Mapping& peer, const DstorePx::Token& first,
        const DstorePx::Token* build = nullptr)
    {
        m_dop = 0; /* A failed rebind must not leave the previous mapping usable. */
        if (local.version != INT4_V1 || peer.version != local.version || peer.policy != local.policy ||
            peer.dop != local.dop || peer.firstAttr != local.firstAttr || peer.buildAttr != local.buildAttr ||
            !local.dop || local.dop > DstorePxLocal::MAX_LOCAL_LANES || (local.dop & (local.dop - 1)) ||
            !ValidKey(first, local.firstAttr, local.dop))
            return false;
        switch (local.policy) {
            case Policy::Group:
                if (build || local.buildAttr)
                    return false;
                break;
            case Policy::InnerRepartition:
            case Policy::InnerBroadcastBuild:
                if (!build || !ValidKey(*build, local.buildAttr, local.dop) || !SameView(first, *build))
                    return false;
                break;
            default:
                return false;
        }
        m_dop = local.dop;
        m_policy = local.policy;
        m_owner = first.owner;
        return true;
    }

    /* Source indices follow the token (QC first). Target bits follow
     * StreamProducer::m_disQuickLocator, A0 B0 A1 B1 ... for either QC.
     * A zero mask on success discards a strict inner join's NULL key.
     * A false return is an execution error, never a filter decision. */
    bool Route(Input input, unsigned source, int32_t key, bool isNull, Targets& targets) const
    {
        targets = 0;
        if (source >= 2 * m_dop)
            return false;
        if (m_policy == Policy::Group) {
            if (input != Input::Group)
                return false;
        } else {
            if (input != Input::Probe && input != Input::Build)
                return false;
            if (isNull)
                return true;
            if (m_policy == Policy::InnerBroadcastBuild) {
                /* Only build rows are replicated. Each probe stays on its
                 * original range reader, even for a B-led execution. */
                const unsigned slot = source < m_dop ? m_owner : 1 - m_owner;
                targets = input == Input::Build ? (1U << (2 * m_dop)) - 1 : Target(slot, source % m_dop);
                return true;
            }
        }

        /* hashint4's own primitive. For the alternating bucket map, the
         * parity of StreamProducer::NodeLocalizer's abs(hash) is hash & 1.
         * ThreadLocalizer uses the bits above the bucket. No signed abs. */
        const uint32_t hash = isNull ? 0 : DatumGetUInt32(hash_uint32(static_cast<uint32_t>(key)));
        const unsigned lane = (hash / BUCKETDATALEN) % m_dop;
        targets = Target(hash & 1U, lane);
        return true;
    }

private:
    static Targets Target(unsigned slot, unsigned lane)
    {
        return 1U << (slot + 2 * lane);
    }

    static bool ValidKey(const DstorePx::Token& t, unsigned attr, unsigned dop)
    {
        if (!DstorePx::Valid(t) || t.local != dop || t.remote != dop || !attr || attr > t.schema.columns)
            return false;
        constexpr uint64_t int4Type = 2; /* DStore V3 DSTORE_COL_INT4 */
        const uint64_t type = t.schema.attrs[attr - 1];
        return type == int4Type || type == (int4Type | (1U << 8));
    }

    static bool SameView(const DstorePx::Token& x, const DstorePx::Token& y)
    {
        /* Distinct relations may have different cuts, lease slots and nonces.
         * NativeMember::PxCatalog supplies one digest for the whole V3 catalog. */
        const DstorePx::Root& a = x.root;
        const DstorePx::Root& b = y.root;
        return x.execution == y.execution && x.owner == y.owner && x.memberEpoch == y.memberEpoch &&
            x.schema.db == y.schema.db && memcmp(x.schema.digest, y.schema.digest, sizeof(x.schema.digest)) == 0 &&
            a.system == b.system && a.epoch == b.epoch && a.generation == b.generation &&
            a.lastA == b.lastA && a.lastB == b.lastB && a.records == b.records && a.previous == b.previous &&
            a.pages == b.pages && a.directoryCrc == b.directoryCrc;
    }

    unsigned m_dop = 0;
    unsigned m_owner = 0;
    Policy m_policy = Policy::Group;
};
} // namespace DstorePxDistribution
#endif
