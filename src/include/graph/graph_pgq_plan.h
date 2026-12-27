/*-------------------------------------------------------------------------
 * Versioned SQL/PGQ plan metadata and validated runtime descriptions.
 * Uses native GraphExpand instead of PG19 CustomScan.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_PGQ_PLAN_H
#define GRAPH_PGQ_PLAN_H

#include "graph/graph_fixed.h"
#include "graph/graph_stats.h"
#include "nodes/plannodes.h"

#define GGC_PGQ_PLAN_VERSION 1

enum
{
    PGQ_JOIN_BASE_FIELDS = 17,
    PGQ_JOIN_INPUTS = PGQ_JOIN_BASE_FIELDS,
    PGQ_JOIN_MATCHES,
    PGQ_JOIN_ANCHOR,
    PGQ_JOIN_TRIED,
    PGQ_JOIN_BUDGET,
    PGQ_JOIN_LIMITED,
    PGQ_JOIN_SEARCH_FIELDS,
    PGQ_JOIN_TRANSITIONS = PGQ_JOIN_SEARCH_FIELDS,
    PGQ_JOIN_STATES,
    PGQ_JOIN_ROUNDS,
    PGQ_JOIN_DIRECT,
    PGQ_JOIN_IDP_FIELDS,
    PGQ_JOIN_MEET = PGQ_JOIN_IDP_FIELDS,
    PGQ_JOIN_RIGHT_KEY,
    PGQ_JOIN_MEET_FIELDS
};

typedef enum GgcPgqOutputKind
{
    GGC_PGQ_OUTPUT_VERTEX = 1,
    GGC_PGQ_OUTPUT_EDGE,
    GGC_PGQ_OUTPUT_PAYLOAD,
    GGC_PGQ_OUTPUT_FILTER_ONLY,
    GGC_PGQ_OUTPUT_PROPERTY
} GgcPgqOutputKind;

typedef struct GgcPgqOutputMapping
{
    GgcPgqOutputKind kind;
    int         position;
    bool        typbyval;
    int16       typlen;
    AttrNumber  attribute;
} GgcPgqOutputMapping;

typedef struct GgcPgqLocalColumn
{
    AttrNumber  column;
    AttrNumber  attribute;
} GgcPgqLocalColumn;

typedef struct GgcPgqLocalMapping
{
    int         count;
    GgcPgqLocalColumn *columns;
} GgcPgqLocalMapping;

typedef struct GgcPgqPropertySpec
{
    Index       rti;
    Oid         relation;
    Oid         index;
    GgcPgqOutputKind kind;
    int         position;
    AttrNumber  key_attribute;
} GgcPgqPropertySpec;

typedef struct GgcPgqJoinMetadata
{
    GgcStatsState logical_state;
    GgcStatsState physical_state;
    GgcStatsState cost_state;
    bool        uncertainty_unknown;
    bool        calibrated;
    uint64      logical_generation;
    uint64      physical_generation;
    uint64      cost_generation;
    uint32      cost_profile_version;
    int         covered_relids;
    int         consumed_quals;
    int         required_outer;
    Index       request_rti;
    Index      *stage_rtis;
    Index      *vertex_rtis;
    bool        has_binding_positions;
    uint32     *input_positions;
    int32      *match_positions;
    int         anchor_position;
    int         candidates;
    int         candidate_budget;
    bool        enumeration_limited;
    int         idp_transitions;
    int         idp_states;
    int         idp_rounds;
    bool        direct_idp;
    int         meet_position;
    AttrNumber  meet_attnum;
} GgcPgqJoinMetadata;

typedef struct GgcPgqPlan
{
    uint32      version;
    bool        join_mode;
    bool        endpoint_set;
    int         pause_ms;
    int         wrapper_mode;
    bool        has_factor_budget;
    Size        factor_bytes;
    uint32      stage_count;
    uint32      stage_specs;
    GgcFixedStagePlan *stages;
    GgcFixedAccessPlan *reverse_access;
    bool        has_reverse;
    GgcFixedExecOptions options;
    GgcPgqJoinMetadata join;
    int         output_count;
    GgcPgqOutputMapping *outputs;
    int         local_count;
    GgcPgqLocalMapping *locals;
    int         property_count;
    GgcPgqPropertySpec *properties;
} GgcPgqPlan;

extern List *GgcPgqEncodeFixedPlan(List *payload);
extern GgcPgqPlan *GgcPgqDecodeFixedPlan(const GraphExpand *scan);

typedef struct GgcPgqNativeParam
{
    int         id;
    int         column;
    Oid         type;
} GgcPgqNativeParam;

typedef struct GgcPgqNativeStage
{
    int         column_count;
    int        *columns;
    int         parameter_count;
    GgcPgqNativeParam *parameters;
    List       *quals;
} GgcPgqNativeStage;

typedef struct GgcPgqNativePlan
{
    uint32      version;
    int         hops;
    int         stage_count;
    int         column_count;
    GgcPgqNativeStage *stages;
    int         parameter_count;
    GgcPgqNativeParam *parameters;
} GgcPgqNativePlan;

extern List *GgcPgqEncodeNativePlan(List *columns, List *parameters, int hops);
extern GgcPgqNativePlan *GgcPgqDecodeNativePlan(const GraphExpand *scan);
extern void GgcPgqValidateNativeParams(const GgcPgqNativePlan *plan,
                                       int nParamExec);

#endif /* GRAPH_PGQ_PLAN_H */
