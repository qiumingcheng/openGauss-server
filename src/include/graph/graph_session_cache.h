/*-------------------------------------------------------------------------
 * graph_session_cache.h
 *    Session-scoped reuse of idle UBTree scan workspaces for graph sessions.
 *
 *    The cache lives in the per-session graph optimizer state, so it moves
 *    with the session under the thread pool and never needs thread-local
 *    storage.  Sessions that never planned a graph query keep the original
 *    allocate/free behaviour.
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

#endif /* GRAPH_SESSION_CACHE_H */
