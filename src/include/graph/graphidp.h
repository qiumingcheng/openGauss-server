/*-------------------------------------------------------------------------
 * graphidp.h
 *    Bounded search for connected, single-anchor graph expansion orders.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPHIDP_H
#define GRAPHIDP_H

#define GGC_IDP_MAX_EDGES       64
#define GGC_IDP_MAX_VERTICES    (GGC_IDP_MAX_EDGES + 1)
#define GGC_IDP_MAX_PLANS       GGC_IDP_MAX_VERTICES
#define GGC_IDP_MAX_STATES      262144

typedef struct GgcIdpVertex
{
    int         id;
    bool        can_start;
    double      rows;
    double      cost;
} GgcIdpVertex;

typedef struct GgcIdpStep
{
    bool        enabled;
    double      fanout;
    double      selectivity;
    double      vertex_selectivity;
    double      lookup_cost;
    double      tuple_cost;
    double      closure_selectivity;
} GgcIdpStep;

typedef struct GgcIdpEdge
{
    int         from;
    int         to;
    GgcIdpStep  forward;
    GgcIdpStep  reverse;
} GgcIdpEdge;

typedef struct GgcIdpRequest
{
    const GgcIdpVertex *vertices;
    const GgcIdpEdge *edges;
    int         nvertices;
    int         nedges;
    int         max_plans;
    int         max_states;
    int         max_depth;
} GgcIdpRequest;

typedef struct GgcIdpPlan
{
    int         anchor;
    double      rows;
    double      cost;
    int        *order;
    bool       *reverse;
} GgcIdpPlan;

typedef struct GgcIdpResult
{
    int         nplans;
    int         attempts;
    int         states;
    int         rounds;
    bool        complete;
    bool        limited;
    bool        shortlist_limited;
    GgcIdpPlan *plans;
} GgcIdpResult;

extern bool GgcGraphIdpSearch(const GgcIdpRequest *request, GgcIdpResult *result);

#endif /* GRAPHIDP_H */
