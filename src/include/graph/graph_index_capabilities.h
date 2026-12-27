/* Access-shape contracts shared by graph costing and execution. */
#ifndef GRAPH_INDEX_CAPABILITIES_H
#define GRAPH_INDEX_CAPABILITIES_H

static inline bool
GgcBtreeArrayIndexEligible(int nkeycolumns, bool descending)
{
    return nkeycolumns == 1 && !descending;
}

#endif /* GRAPH_INDEX_CAPABILITIES_H */
