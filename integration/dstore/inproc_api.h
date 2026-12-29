// Pure C-ABI interface between gaussdb (C++11 ABI=0) and libog_dstore_inproc.so
// (C++11 ABI=1, linking libogdstore.a privately with -fvisibility=hidden).
// Contains ONLY POD types so both sides are 100% binary-compatible.
#ifndef OG_DSTORE_INPROC_API_H
#define OG_DSTORE_INPROC_API_H

#include <stdint.h>
#include "row_protocol.h"

#ifdef __cplusplus
extern "C" {
#endif

#define OG_DSTORE_INPROC_ABI_VERSION 5u

struct OgDstoreInprocApi {
    uint32_t abi_version;
    uint32_t reserved;

    // Initialize DStore StorageInstance once inside the gaussdb process.
    // Safe to call concurrently from multiple backends (idempotent once-init).
    // Returns 0 on success, non-zero errno-like code on failure.
    int (*init_engine)(const char *store_dir, const char *tenant_json, uint64_t expected_system_id);

    // Cleanly shut down DStore (flushes dirty page tx, stops background workers,
    // calls ShutdownInstance). Called by postmaster on fast/smart shutdown.
    void (*shutdown_engine)(void);

    // Attach/detach the calling OS backend thread to DStore StorageSession.
    void *(*attach_session)(void);
    void (*detach_session)(void *sess);

    // Mixed-transaction crash recovery: returns 0 if none pending, >0 if xid pending, <0 on error.
    int (*check_pending_xid)(void *sess, uint64_t *out_xid);
    int (*resolve_pending_xid)(void *sess, uint64_t xid, int commit);

    // Execute any RowCommand directly in-process with zero IPC/SHM/futex/worker hop.
    // Returns 0 on transport/engine success (command status in out_reply->code), <0 on fatal error.
    int (*exec_row)(void *sess,
                    const OgDstore::RowCommand *cmd,
                    const void *req_buf, uint32_t req_len,
                    void *resp_buf, uint32_t resp_cap,
                    OgDstore::RowReply *out_reply,
                    uint32_t *out_resp_len,
                    uint32_t *out_resp_more);

    // Execute an og_dstore page-mode request directly in-process (zero Unix socket).
    // Returns 0 on success (status in out_resp->error), <0 on fatal error.
    int (*exec_page)(const OgDstore::Request *req, void *page_buf, OgDstore::Response *out_resp);

    // Wave 9/10 ultra-thin direct fast paths (bypass RowCommand/RowIOBuf/switch/header packing):
    // 1. Single-key INT8 equality forward index+heap lookup (W4/W4b/W5/W8/W10/W11 RO)
    int (*lookup_int8_eq_fast)(void *sess,
                               uint32_t db, uint32_t idx_rel, uint32_t heap_rel,
                               int64_t key, uint32_t cid, uint32_t flags,
                               uint64_t scan_id,
                               void *resp_buf, uint32_t resp_cap,
                               uint32_t *out_resp_len, uint32_t *out_resp_more);

    // 2. Direct single-copy fused UPDATE (W8a/W8b/W9/W11 RW): copies pg_tup_data ONCE & patches writer+ROW_MAGIC
    int (*update_row_fast)(void *sess,
                           uint32_t db, uint32_t rel, uint64_t tid,
                           uint32_t cid, uint32_t flags,
                           const OgDstore::IndexUpdateSpec *specs, uint32_t nidx,
                           const void *pg_tup_data, uint32_t tup_len, uint64_t writer_xid,
                           OgDstore::RowReply *out_reply);

    // 3. Direct fused single-row INSERT + index + optional commit (W3a/W3b)
    int (*insert_row_fast)(void *sess,
                           uint32_t db, uint32_t rel, uint32_t cid, uint32_t flags,
                           const OgDstore::IndexKeySpec *specs, uint32_t nidx,
                           const void *encoded_tup, uint32_t tup_len,
                           OgDstore::RowReply *out_reply);

    // 4. Direct fused DELETE + index + optional commit (W10)
    int (*delete_row_fast)(void *sess,
                           uint32_t db, uint32_t rel, uint64_t tid,
                           uint32_t cid, uint32_t flags,
                           const OgDstore::IndexKeySpec *specs, uint32_t nidx,
                           OgDstore::RowReply *out_reply);

    // 5. Direct SeqScan chunk (W7/W12: bypasses api_exec_row dispatch & overhead)
    int (*seq_scan_fast)(void *sess,
                         uint32_t db, uint32_t rel, uint32_t cid, uint32_t flags,
                         uint64_t scan_id, int is_first,
                         void *resp_buf, uint32_t resp_cap,
                         uint32_t *out_resp_len, uint32_t *out_resp_more);
};

typedef const struct OgDstoreInprocApi *(*OgDstoreGetApiFn)(void);

#ifdef __cplusplus
}
#endif

#endif // OG_DSTORE_INPROC_API_H
