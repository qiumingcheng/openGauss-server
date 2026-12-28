/* Single-node DStore storage manager (Wave 1: persistent per-backend socket).
 * Eliminates socket()+connect()+SO_PEERCRED+close() on every 8KB page op.
 */
#include "access/xlog.h"
#include "storage/buf/bufpage.h"
#include "storage/ipc.h"
#include <sys/socket.h>
#include <sys/un.h>
#include "../../../../integration/dstore/protocol.h"
#include "../../../../integration/dstore/row_protocol.h"
#include "../../../../integration/dstore/inproc_api.h"

namespace OgDstore {
extern const OgDstoreInprocApi *getInprocApi();
static_assert(BLCKSZ == PAGE_BYTES, "DStore requires 8 KiB pages");
static constexpr int MANAGER = 4;

static THR_LOCAL int pageFd = -1;
static THR_LOCAL bool pageExitRegistered = false;

static void closePageFd(int, Datum)
{
    if (pageFd >= 0) {
        close(pageFd);
        pageFd = -1;
    }
}

static bool transferBytes(int fd, char *data, size_t length, bool output)
{
    while (length > 0) {
        ssize_t done = output ? send(fd, data, length, MSG_NOSIGNAL) : recv(fd, data, length, 0);
        if (done < 0 && errno == EINTR)
            continue;
        if (done <= 0) {
            if (done == 0)
                errno = EPIPE;
            return false;
        }
        data += done;
        length -= done;
    }
    return true;
}

static bool ensurePageConnected()
{
    if (pageFd >= 0)
        return true;
    struct sockaddr_un addr = {};
    addr.sun_family = AF_UNIX;
    int rc = snprintf_s(addr.sun_path, sizeof(addr.sun_path), sizeof(addr.sun_path) - 1,
                        "%s/%s", t_thrd.proc_cxt.DataDir, SOCKET_NAME);
    securec_check_ss(rc, "", "");
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0)
        return false;
    struct timeval timeout = {30, 0};
    struct ucred peer = {};
    socklen_t peerSize = sizeof(peer);
    Request hello = {GetSystemIdentifier(), PAGE_PERSIST_MAGIC, (Operation)0, {0, 0, 0}, 0};
    Response ack = {};
    bool ok = setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
              setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0 &&
              connect(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0 &&
              getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &peerSize) == 0 && peer.uid == geteuid() &&
              transferBytes(fd, (char *)&hello, sizeof(hello), true) &&
              transferBytes(fd, (char *)&ack, sizeof(ack), false) &&
              ack.magic == PAGE_PERSIST_MAGIC && ack.error == 0;
    if (!ok) {
        close(fd);
        return false;
    }
    pageFd = fd;
    if (!pageExitRegistered) {
        on_proc_exit(closePageFd, 0);
        pageExitRegistered = true;
    }
    return true;
}

static Response request(const RelFileNodeBackend &node, ForkNumber forkNum, Operation op,
                        BlockNumber block = 0, char *page = NULL)
{
    Request q = {GetSystemIdentifier(), MAGIC, op, {node.node.dbNode, node.node.relNode, (int32)forkNum}, block};
    Response reply = {};
    bool ok = false;
    int saved = 0;

    // Fast in-process path (zero Unix socket, zero dstore_worker process)
    const OgDstoreInprocApi *api = getInprocApi();
    if (api != NULL) {
        ok = (api->exec_page(&q, page, &reply) == 0 && reply.magic == MAGIC);
        saved = ok ? 0 : EIO;
    } else {
        // Retry reconnect once for idempotent read/meta ops if worker restarted cleanly
        int attempts = (op == WRITE || op == EXTEND) ? 1 : 2;
        for (int a = 0; a < attempts; ++a) {
            if (!ensurePageConnected()) {
                saved = errno;
                continue;
            }
            ok = transferBytes(pageFd, (char *)&q, sizeof(q), true) &&
                 ((op != WRITE && op != EXTEND) || transferBytes(pageFd, page, BLCKSZ, true)) &&
                 transferBytes(pageFd, (char *)&reply, sizeof(reply), false) && reply.magic == MAGIC &&
                 (op != READ || reply.error != 0 || transferBytes(pageFd, page, BLCKSZ, false));
            saved = errno;
            if (ok)
                break;
            close(pageFd);
            pageFd = -1;
        }
    }

    if (ok && op == WRITE && reply.error == ENOENT && check_unlink_rel_hashtbl(node.node, forkNum))
        return reply;
    if (!ok || (reply.error != 0 && !(op == READ && reply.error == ENODATA))) {
        errno = ok ? (int)reply.error : (saved ? saved : EIO);
        ereport(op == UNLINK ? WARNING : ERROR,
            (errcode(ERRCODE_IO_ERROR), errmsg("DStore operation %u failed for %u/%u fork %d block %u: %m",
                (unsigned)op, node.node.dbNode, node.node.relNode, (int)forkNum, block)));
    }
    return reply;
}

static void createFork(SMgrRelation rel, ForkNumber forkNum, bool redo)
{
    if (RelFileNodeBackendIsTemp(rel->smgr_rnode) || rel->smgr_rnode.node.opt != DefaultFileNodeOpt)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("DStore does not support temporary or compressed files")));
    mdcreate(rel, forkNum, redo);
    request(rel->smgr_rnode, forkNum, redo ? REDO_CREATE : CREATE);
}

static bool existsFork(SMgrRelation rel, ForkNumber forkNum, BlockNumber)
{
    return request(rel->smgr_rnode, forkNum, EXISTS).value != 0;
}

static void removeFork(const RelFileNodeBackend &node, ForkNumber forkNum, bool redo, BlockNumber seg)
{
    mdunlink(node, forkNum, redo, seg);
    request(node, forkNum, UNLINK);
}

static void extendFork(SMgrRelation rel, ForkNumber forkNum, BlockNumber block, char *page, bool)
{
    request(rel->smgr_rnode, forkNum, EXTEND, block, page);
}

static SMGR_READ_STATUS readPage(SMgrRelation rel, ForkNumber forkNum, BlockNumber block, char *page)
{
    if (request(rel->smgr_rnode, forkNum, READ, block, page).error == ENODATA)
        return SMGR_RD_NO_BLOCK;
    return PageIsVerified((Page)page, block) ? SMGR_RD_OK : SMGR_RD_CRC_ERROR;
}

static void readBatch(SMgrRelation rel, ForkNumber forkNum, BlockNumber block, int count, char *page)
{
    for (int i = 0; i < count; ++i) {
        if (readPage(rel, forkNum, block + i, page + (Size)i * BLCKSZ) != SMGR_RD_OK)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DStore block %u", block + i)));
    }
}

static void writePage(SMgrRelation rel, ForkNumber forkNum, BlockNumber block, const char *page, bool)
{
    request(rel->smgr_rnode, forkNum, WRITE, block, const_cast<char *>(page));
}

static BlockNumber sizeFork(SMgrRelation rel, ForkNumber forkNum)
{
    return request(rel->smgr_rnode, forkNum, SIZE).value;
}

static void truncateFork(SMgrRelation rel, ForkNumber forkNum, BlockNumber blocks)
{
    request(rel->smgr_rnode, forkNum, TRUNCATE, blocks);
}

static void syncFork(SMgrRelation rel, ForkNumber forkNum)
{
    request(rel->smgr_rnode, forkNum, SYNC);
}

static void prefetch(SMgrRelation, ForkNumber, BlockNumber) {}
static void writeback(SMgrRelation, ForkNumber, BlockNumber, BlockNumber, RelFileNode) {}
static void rejectAio(SMgrRelation, ForkNumber, AioDispatchDesc_t **, int32)
{
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("DStore requires synchronous I/O")));
}
}
