/* Included inside OgDstore after the pinned V3 RowState declaration.
 * The postmaster publishes one native extension slot before entering PM_RUN.
 * Neither the extension array nor its entries may be cached on a pool thread. */
static uint32 pooledRowSlot = UINT32_MAX;
static THR_LOCAL RowState localRowState = {-1, 0, false, false, false, 0, NULL, false, InvalidCommandId};

static void initPooledRows()
{
    const char* enabled = getenv("OG_DSTORE_V3_POOLED_SESSIONS");
    if (ENABLE_THREAD_POOL && enabled && strcmp(enabled, "1") == 0 &&
        __atomic_load_n(&pooledRowSlot, __ATOMIC_ACQUIRE) == UINT32_MAX) {
        const uint32 slot = pg_atomic_fetch_add_u32(&g_instance.extensionNum, 1);
        __atomic_store_n(&pooledRowSlot, slot, __ATOMIC_RELEASE);
        ereport(LOG, (errmsg("DStore V3 pooled row sessions enabled for testing")));
    }
}

/* Also called at transaction end by non-client threads. Never grow the
 * array, register callbacks or create a RowState from a commit hook. */
static inline RowState* findRowState()
{
    if (!ENABLE_THREAD_POOL)
        return &localRowState;
    const uint32 slot = __atomic_load_n(&pooledRowSlot, __ATOMIC_ACQUIRE);
    if (!u_sess || slot >= u_sess->attr.attr_common.extension_session_vars_array_size ||
        !u_sess->attr.attr_common.extension_session_vars_array)
        return NULL;
    return static_cast<RowState*>(u_sess->attr.attr_common.extension_session_vars_array[slot]);
}

static inline bool rowIsFresh()
{
    const RowState* state = findRowState();
    return state && state->fresh;
}

/* ShutdownPostgres normally aborts the transaction first. On abnormal
 * teardown close only this session's socket. Never decide a staged write,
 * touch transaction memory, or look up the worker's current session here. */
static void closePooledRows(std::shared_ptr<void> arg)
{
    RowState* state = static_cast<RowState*>(arg.get());
    if (state->fd >= 0) {
        close(state->fd);
        state->fd = -1;
    }
}

static RowState* createPooledRows()
{
    const uint32 slot = __atomic_load_n(&pooledRowSlot, __ATOMIC_ACQUIRE);
    if (slot == UINT32_MAX || !u_sess || !IS_THREAD_POOL_WORKER || !IS_THREAD_POOL_SESSION ||
        !u_sess->self_mem_cxt || !u_sess->attr.attr_common.extension_session_vars_array)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unsupported DStore row session")));

    RepallocSessionVarsArrayIfNecessary();
    if (slot >= u_sess->attr.attr_common.extension_session_vars_array_size)
        ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore session slot unavailable")));
    MemoryContext owner = u_sess->self_mem_cxt;
    RowState* state = static_cast<RowState*>(MemoryContextAllocZero(owner, sizeof(RowState)));
    state->fd = -1;
    state->boundCid = InvalidCommandId;
    auto* cleanup = new (MemoryContextAlloc(owner, sizeof(MemoryContextCallback))) MemoryContextCallback();
    cleanup->func = closePooledRows;
    cleanup->arg = std::shared_ptr<void>(std::shared_ptr<void>(), state);
    MemoryContextRegisterResetCallback(owner, cleanup);
    u_sess->attr.attr_common.extension_session_vars_array[slot] = state;
    return state;
}

static void rowFinish(XactEvent event, void* arg);
static void rowSubFinish(SubXactEvent event, SubTransactionId, SubTransactionId, void* arg);

/* Register before the first mutable access, including rowFresh/EPQ. Both
 * callback lists belong to u_sess and migrate with the logical session. */
static RowState& useRowState()
{
    RowState* state = findRowState();
    if (!state)
        state = createPooledRows();
    if (!state->registered) {
        RegisterXactCallback(rowFinish, state);
        PG_TRY();
        {
            RegisterSubXactCallback(rowSubFinish, state);
        }
        PG_CATCH();
        {
            UnregisterXactCallback(rowFinish, state);
            PG_RE_THROW();
        }
        PG_END_TRY();
        state->registered = true;
    }
    return *state;
}
