/*-------------------------------------------------------------------------
 * graph_session_cache.h
 *    Session-scoped reuse of idle index scan workspaces for graph sessions.
 *
 *    The cache lives in the per-session graph optimizer state, so it moves
 *    with the session under the thread pool and never needs thread-local
 *    storage. Catalog reuse also requires enable_graph_btree and compatible
 *    private allocation contexts. It never creates graph state on its own.
 *-------------------------------------------------------------------------
 */
#ifndef GRAPH_SESSION_CACHE_H
#define GRAPH_SESSION_CACHE_H

#include "postgres.h"

#define GGC_UBT_WORKSPACE_CACHE_SIZE 4

/*
 * Returns an idle workspace already reparented under target, or NULL.  Only
 * contexts of the same memory session are ever relinked (thread pool safety).
 */
extern void *GgcSessionUbtWorkspacePop(MemoryContext target);
/* Takes ownership of an idle workspace; returns false if the caller must free it. */
extern bool GgcSessionUbtWorkspacePush(void *workspace, MemoryContext workspace_context);

/* One catalog btree scratch block, separate from UBTree tuple storage. */
extern void *GgcSessionCatalogWorkspacePop(MemoryContext target);
extern bool GgcSessionCatalogWorkspacePush(void *workspace, MemoryContext workspace_context);

#endif /* GRAPH_SESSION_CACHE_H */
