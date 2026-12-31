/*
 * V3 uses a transaction-scoped worker socket, the shared heap and compound
 * B-tree, and a durable STAGE tied to the SQL XID for every dirty transaction.
 * build_multiwrite.sh supplies the pinned adapter. Use the current RowOp
 * definition throughout gaussdb, including here, and check its V3 prefix.
 */
#include "commands/extension.h"
#include "utils/atomic.h"
#include "row_protocol.h"
#include "dstore_row.inc" /* generated in the private build directory */

namespace OgDstore {
static_assert(ROW_MAGIC == 0x524F5701 && OPEN == 100 && SCAN == 101 && FETCH == 102 &&
              INSERT_ROW == 103 && UPDATE_ROW == 104 && DELETE_ROW == 105 && LOCK_ROW == 106 &&
              SAVE == 107 && ROLLBACK_TO == 108 && RELEASE_SAVE == 109 && COMMIT_TX == 110 &&
              ABORT_TX == 111 && NEWEST == 112 && INDEX_ADD == 113 && INDEX_REMOVE == 114 &&
              INDEX_LOOKUP == 115 && STAGE == 116 && RECOVER_COMMIT == 117 && RECOVER_ABORT == 118,
              "DStore V3 socket ABI changed");

static void rowScanReset(TableScanDesc desc, bool release)
{
    RowScan *scan = rowScan(desc);
    if (release) {
        if (scan->pxActive && !scan->pxEof) {
            DstorePxStreamEndScan(scan->pxPlanNodeId, scan->pxScanned, false);
            scan->pxEof = true;
        }
        MemoryContextDelete(scan->memory);
        return;
    }
    if (scan->pxCached) {
        scan->next = list_head(scan->tuples);
        return;
    }
    if (scan->pxActive && !scan->pxEof) {
        DstorePxStreamEndScan(scan->pxPlanNodeId, scan->pxScanned, false);
        scan->pxEof = true;
    }
    MemoryContextReset(scan->memory);
    scan->tuples = NIL;
    scan->next = NULL;
    scan->started = false;
    scan->pxActive = false;
    scan->pxEof = false;
    scan->pxBuf = NULL;
    scan->pxTuple = NULL;
    scan->pxTupleCap = 0;
    scan->pxFd = -1;
    scan->pxScanned = 0;
}

/* The socket protocol checks latestRowCommit on every snapshot bind and
 * sends each change synchronously. It has no deferred batch to flush. */
void noteLocalRead() {}
void flushWritesOnCci() {}
}

/* Postmaster calls these hooks in both builds. Never load a single-node
 * engine into the multi-writer server. */
extern "C" void og_dstore_init_inproc(void)
{
    const char *lib = getenv("OG_DSTORE_INPROC_LIB");
    if (lib != NULL && lib[0] != '\0')
        ereport(FATAL, (errmsg("DStore V3 multi-writer requires an external worker")));
    OgDstore::initPooledRows();
}

extern "C" void og_dstore_shutdown_inproc(void) {}
