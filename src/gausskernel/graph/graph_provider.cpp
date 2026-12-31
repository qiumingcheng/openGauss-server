/*-------------------------------------------------------------------------
 * graph_provider.cpp
 *    Thread-safe adjacency-provider registry for openGauss.
 *    Built-in UBTree (RCR & PCR) / BTree provider resolves lock-free with
 *    zero heap allocations or shared mutable state.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/graphadj.h"
#include "catalog/pg_am.h"
#include "graph/graph_compat.h"
#include "graph/graph_btree_provider.h"
#include "graph/graph_provider.h"
#include "miscadmin.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

static bool
reject_scope(GgcRejectReason *reason, GgcRejectReason value)
{
    if (reason)
        *reason = value;
    return false;
}

bool
GgcAdjScopeValid(const GgcOpenRequestV2 *r, GgcRejectReason *reason)
{
    Oid         role;
    int         security;
    MemoryContext ancestor;

    if (!r || r->struct_size != sizeof(*r) ||
        r->abi_version != GGC_ADJ_ABI_VERSION)
        return reject_scope(reason, GGC_REJECT_ABI);
    if (!r->estate || !r->scan_context || !r->resource_owner ||
        r->resource_owner != t_thrd.utils_cxt.CurrentResourceOwner)
        return reject_scope(reason, GGC_REJECT_RESOURCE);
    for (ancestor = r->scan_context; ancestor;
         ancestor = MemoryContextGetParent(ancestor))
        if (ancestor == r->estate->es_query_cxt)
            break;
    if (!ancestor)
        return reject_scope(reason, GGC_REJECT_RESOURCE);
    if (!r->snapshot || !IsMVCCSnapshot(r->snapshot) ||
        r->snapshot->regd_count == 0 ||
        r->estate->es_snapshot != r->snapshot ||
        r->snapshot->curcid != r->command_id ||
        GetCurrentCommandId(false) != r->command_id)
        return reject_scope(reason, GGC_REJECT_SNAPSHOT);
    GetUserIdAndSecContext(&role, &security);
    if (r->effective_role != role || r->security_context != security)
        return reject_scope(reason, GGC_REJECT_SECURITY);
    return true;
}

typedef struct GgcRegisteredAdjProvider
{
    const GgcAdjProviderV2 *provider;
    const GgcIndexLeaseOps *lease;
    const GgcProviderSetupOps *setup;
    const GgcIndexMetadataOps *metadata;
} GgcRegisteredAdjProvider;

static List **
session_provider_list(void)
{
    if (u_sess->exec_cxt.graph_exec_cxt == NULL)
    {
        MemoryContext old = MemoryContextSwitchTo(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_EXECUTOR));
        u_sess->exec_cxt.graph_exec_cxt = palloc0(sizeof(List *));
        MemoryContextSwitchTo(old);
    }
    return (List **) u_sess->exec_cxt.graph_exec_cxt;
}

static bool
valid_provider(const GgcAdjProviderV2 *provider)
{
    return provider != NULL &&
        provider->struct_size == sizeof(GgcAdjProviderV2) &&
        provider->abi_version == GGC_ADJ_ABI_VERSION &&
        provider->identity.struct_size == sizeof(GgcProviderRef) &&
        provider->identity.abi_version == GGC_ADJ_ABI_VERSION &&
        NameStr(provider->identity.name)[0] != '\0' &&
        memchr(NameStr(provider->identity.name), '\0', NAMEDATALEN) != NULL &&
        provider->validate != NULL && provider->begin_batch != NULL &&
        provider->getnext_batch != NULL && provider->rescan != NULL &&
        provider->end != NULL;
}

const GgcAdjProviderV2 *
GgcGetIndexAdjProvider(Relation index)
{
    if (index == NULL || index->rd_rel == NULL)
        return NULL;
    if (OID_IS_BTREE(index->rd_rel->relam))
        return GetGgcBtreeAdjProvider();
    if (index->rd_rel->relam == GRAPHADJ_AM_OID)
        return GetGgcGraphAdjProvider();
    return NULL;
}

void
GgcRegisterAdjProvider(const GgcAdjProviderV2 *provider)
{
    List **listp;
    MemoryContext old;
    GgcRegisteredAdjProvider *entry;

    if (provider == GetGgcBtreeAdjProvider())
        return;
    if (!valid_provider(provider))
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("invalid graph adjacency provider registration")));
    listp = session_provider_list();
    foreach_ptr(GgcRegisteredAdjProvider, existing, *listp)
    {
        if (GgcProviderRefEqual(&existing->provider->identity,
                                &provider->identity))
        {
            if (existing->provider == provider)
                return;
            ereport(ERROR,
                    (errcode(ERRCODE_DUPLICATE_OBJECT),
                     errmsg("graph adjacency provider \"%s\" is already registered",
                            NameStr(provider->identity.name))));
        }
    }

    old = MemoryContextSwitchTo(SESS_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_EXECUTOR));
    entry = palloc0_object(GgcRegisteredAdjProvider);
    entry->provider = provider;
    *listp = lappend(*listp, entry);
    MemoryContextSwitchTo(old);
}

void
GgcRegisterIndexLease(const GgcAdjProviderV2 *provider,
                      const GgcIndexLeaseOps *ops)
{
    List **listp;

    if (!ops || ops->struct_size != sizeof(*ops) ||
        ops->version != GGC_INDEX_LEASE_VERSION || !ops->begin || !ops->finish)
        elog(ERROR, "invalid graph index lease registration");
    if (provider == GetGgcBtreeAdjProvider())
    {
        if (ops != GetGgcBtreeIndexLeaseOps())
            elog(ERROR, "graph index lease already registered");
        return;
    }
    GgcRegisterAdjProvider(provider);
    listp = session_provider_list();
    foreach_ptr(GgcRegisteredAdjProvider, entry, *listp)
    {
        if (entry->provider != provider)
            continue;
        if (entry->lease && entry->lease != ops)
            elog(ERROR, "graph index lease already registered");
        entry->lease = ops;
        return;
    }
    elog(ERROR, "graph index lease provider is not registered");
}

const GgcIndexLeaseOps *
GgcGetIndexLease(const GgcAdjProviderV2 *provider)
{
    List **listp;

    if (provider == GetGgcBtreeAdjProvider())
        return GetGgcBtreeIndexLeaseOps();
    if (u_sess->exec_cxt.graph_exec_cxt == NULL)
        return NULL;
    listp = session_provider_list();
    foreach_ptr(GgcRegisteredAdjProvider, entry, *listp)
        if (entry->provider == provider)
            return entry->lease;
    return NULL;
}

void
GgcRegisterProviderSetup(const GgcAdjProviderV2 *provider,
                         const GgcProviderSetupOps *ops)
{
    List **listp;

    if (!ops || ops->struct_size != sizeof(*ops) ||
        ops->version != GGC_PROVIDER_SETUP_VERSION || !ops->validate_open)
        elog(ERROR, "invalid graph provider setup registration");
    if (provider == GetGgcBtreeAdjProvider())
    {
        if (ops != GetGgcBtreeProviderSetupOps())
            elog(ERROR, "graph provider setup already registered");
        return;
    }
    GgcRegisterAdjProvider(provider);
    listp = session_provider_list();
    foreach_ptr(GgcRegisteredAdjProvider, entry, *listp)
    {
        if (entry->provider != provider)
            continue;
        if (entry->setup && entry->setup != ops)
            elog(ERROR, "graph provider setup already registered");
        entry->setup = ops;
        return;
    }
    elog(ERROR, "graph setup provider is not registered");
}

const GgcProviderSetupOps *
GgcGetProviderSetup(const GgcAdjProviderV2 *provider)
{
    List **listp;

    if (provider == GetGgcBtreeAdjProvider())
        return GetGgcBtreeProviderSetupOps();
    if (provider == GetGgcGraphAdjProvider())
        return GetGgcGraphAdjProviderSetupOps();
    if (u_sess->exec_cxt.graph_exec_cxt == NULL)
        return NULL;
    listp = session_provider_list();
    foreach_ptr(GgcRegisteredAdjProvider, entry, *listp)
        if (entry->provider == provider)
            return entry->setup;
    return NULL;
}

void
GgcRegisterIndexMetadata(const GgcAdjProviderV2 *provider,
                         const GgcIndexMetadataOps *ops)
{
    List **listp;

    if (!ops || ops->struct_size != sizeof(*ops) ||
        ops->version != GGC_INDEX_METADATA_VERSION || !ops->build_generation)
        elog(ERROR, "invalid graph index metadata registration");
    GgcRegisterAdjProvider(provider);
    listp = session_provider_list();
    foreach_ptr(GgcRegisteredAdjProvider, entry, *listp)
    {
        if (entry->provider != provider)
            continue;
        if (entry->metadata && entry->metadata != ops)
            elog(ERROR, "graph index metadata already registered");
        entry->metadata = ops;
        return;
    }
    elog(ERROR, "graph index metadata provider is not registered");
}

bool
GgcGetIndexBuildGeneration(Relation index, uint64 *generation)
{
    const GgcAdjProviderV2 *provider = GgcGetIndexAdjProvider(index);
    List **listp;

    *generation = 0;
    if (!provider)
        return false;
    if (!(provider->capabilities & GGC_CAP_BUILD_GENERATION))
        return true;
    if (provider == GetGgcGraphAdjProvider())
    {
        *generation = GetGgcGraphAdjMetadataOps()->build_generation(index);
        return true;
    }
    if (u_sess->exec_cxt.graph_exec_cxt == NULL)
        return false;
    listp = session_provider_list();
    foreach_ptr(GgcRegisteredAdjProvider, entry, *listp)
    {
        if (entry->provider == provider && entry->metadata)
        {
            *generation = entry->metadata->build_generation(index);
            return true;
        }
    }
    return false;
}

void
GgcUnregisterAdjProvider(const GgcAdjProviderV2 *provider)
{
    List **listp;
    ListCell *cell;
    ListCell *prev = NULL;

    if (provider == GetGgcBtreeAdjProvider() || u_sess->exec_cxt.graph_exec_cxt == NULL)
        return;
    listp = session_provider_list();
    foreach(cell, *listp)
    {
        GgcRegisteredAdjProvider *entry = (GgcRegisteredAdjProvider *) lfirst(cell);

        if (entry->provider == provider)
        {
            *listp = list_delete_cell(*listp, cell, prev);
            pfree(entry);
            return;
        }
        prev = cell;
    }
}

const GgcAdjProviderV2 *
GgcResolveAdjProvider(Relation index, const GgcProviderRef *reference,
                      GgcRejectReason *reason)
{
    const GgcAdjProviderV2 *provider;

    if (reason)
        *reason = GGC_ACCEPT;
    if (reference == NULL || reference->struct_size != sizeof(GgcProviderRef) ||
        reference->abi_version != GGC_ADJ_ABI_VERSION ||
        NameStr(reference->name)[0] == '\0' ||
        memchr(NameStr(reference->name), '\0', NAMEDATALEN) == NULL)
    {
        if (reason)
            *reason = GGC_REJECT_ABI;
        return NULL;
    }
    provider = GgcGetIndexAdjProvider(index);
    if (provider && GgcProviderRefEqual(reference, &provider->identity))
        return provider;
    if (GgcProviderRefEqual(reference, &GetGgcBtreeAdjProvider()->identity))
        return GetGgcBtreeAdjProvider();
    if (u_sess->exec_cxt.graph_exec_cxt != NULL)
    {
        List **listp = session_provider_list();
        foreach_ptr(GgcRegisteredAdjProvider, entry, *listp)
        {
            if (GgcProviderRefEqual(reference, &entry->provider->identity))
                return entry->provider;
        }
    }
    if (reason)
        *reason = GGC_REJECT_CAPABILITY;
    return NULL;
}
