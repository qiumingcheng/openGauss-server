// Persistent page-mode storage manager + SHM row-session acceptor.
// Page mode now supports persistent per-backend sockets, cached HeapScanHandler,
// batched dirty-page DStore WAL commits (flushed on SYNC or every 64 pages),
// and zero hot-path stderr logging unless OG_DSTORE_TRACE=1.
#include <array>
#include <set>
#include <sys/socket.h>
#include <sys/un.h>
#include <signal.h>
#include <poll.h>
#include "protocol.h"
namespace ds = OgDstore;

struct RecordKey {
    uint32_t magic;
    ds::File file;
    uint32_t block;
    uint32_t part;
};
using Pair = std::array<ItemPointerData, 2>;
struct Fork {
    ItemPointerData descriptor{};
    std::map<uint32_t, Pair> pages;
    uint32_t size() const { return pages.empty() ? 0 : pages.rbegin()->first + 1; }
};
static std::map<ds::File, Fork> directory;
static bool pageTxOpen = false;
static uint32_t pageDirtyCount = 0;
static std::set<std::pair<ds::File, uint32_t>> pageDirtyBlocks;
constexpr size_t HALF = ds::PAGE_BYTES / 2;
static uint64_t systemId;
static volatile sig_atomic_t exiting;
static void finish(int) { exiting = 1; }

static std::string encode(ds::File file, uint32_t block, uint32_t part, const char *bytes)
{
    RecordKey key{ds::MAGIC, file, block, part};
    std::string data(reinterpret_cast<const char *>(&key), sizeof(key));
    if (bytes) data.append(bytes, HALF);
    return data;
}

static void loadDirectory()
{
    begin();
    size_t count = 0;
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        auto scan = heap::CreateHeapScanHandler(&relation);
        require(scan != nullptr, "create scan");
        CHECK_DS(heap::BeginScan(scan, thrd->GetActiveTransaction()->GetSnapshot()));
        FailureInfo failure;
        while (auto tuple = heap::SeqScan(scan, &failure)) {
            auto data = decode(tuple);
            RecordKey key;
            require(data.size() >= sizeof(key), "short record");
            memcpy(&key, data.data(), sizeof(key));
            require(key.magic == ds::MAGIC && key.part < 2, "invalid key");
            auto &file = directory[key.file];
            bool descriptor = key.block == UINT32_MAX;
            require(data.size() == sizeof(key) + (descriptor ? 0 : HALF), "invalid record length");
            auto &tid = descriptor ? file.descriptor : file.pages[key.block][key.part];
            require(!tid.m_placeHolder, "duplicate record");
            tid = TupleInterface::GetCtid(tuple);
            ++count;
        }
        require(failure.reason == HeapHandlerFailureReason::UNKNOWN, "DStore SeqScan failed");
        heap::EndScan(scan);
        heap::DestroyHeapScanHandler(scan);
    }
    CHECK_DS(tx::CommitTrxCommand());
    for (const auto &file : directory) {
        require(file.second.descriptor.m_placeHolder, "missing fork descriptor");
        for (const auto &block : file.second.pages)
            require(block.second[0].m_placeHolder && block.second[1].m_placeHolder, "incomplete page");
    }
    fprintf(stderr, "SeqScan rebuilt directory from %zu DStore tuples, %zu forks\n", count, directory.size());
}

static void flushPageTx()
{
    if (pageTxOpen) {
        CHECK_DS(tx::CommitTrxCommand());
        pageTxOpen = false;
        pageDirtyCount = 0;
        pageDirtyBlocks.clear();
    }
}

static void ensurePageTx()
{
    if (!pageTxOpen) {
        begin();
        pageTxOpen = true;
    }
}

static void readBlock(ds::File key, uint32_t block, Pair pair, char *buf)
{
    auto scan = heap::CreateHeapScanHandler(&relation);
    require(scan != nullptr, "create fetch");
    CHECK_DS(heap::BeginScan(scan, thrd->GetActiveTransaction()->GetSnapshot()));
    for (uint32_t i = 0; i < 2; ++i) {
        HeapTuple *tuple = heap::FetchTuple(scan, pair[i]);
        require(tuple != nullptr, "DStore FetchTuple");
        auto record = decode(tuple);
        auto prefix = encode(key, block, i, nullptr);
        require(record.size() == prefix.size() + HALF && record.compare(0, prefix.size(), prefix) == 0,
                "DStore TID does not match block key");
        memcpy(buf + HALF * i, record.data() + prefix.size(), HALF);
    }
    heap::EndScan(scan);
    heap::DestroyHeapScanHandler(scan);
}

static ItemPointerData replaceRecord(ItemPointerData old, const std::string &value)
{
    HeapUpdateContext ctx;
    ctx.oldCtid = old;
    ctx.newTuple = form(value);
    ctx.needReturnOldTup = false;
    ctx.snapshot = *thrd->GetActiveTransaction()->GetSnapshot();
    ctx.cid = tx::GetCurCid();
    CHECK_DS(heap::Update(&relation, &ctx));
    return ctx.newCtid;
}

static void eraseRecord(ItemPointerData tid)
{
    HeapDeleteContext ctx;
    ctx.ctid = tid;
    ctx.needReturnTup = false;
    ctx.snapshot = *thrd->GetActiveTransaction()->GetSnapshot();
    ctx.cid = tx::GetCurCid();
    CHECK_DS(heap::Delete(&relation, &ctx));
}

static void truncateFork(Fork &file, uint32_t size)
{
    auto first = file.pages.lower_bound(size);
    for (auto pos = first; pos != file.pages.end(); ++pos)
        for (auto tid : pos->second) eraseRecord(tid);
    file.pages.erase(first, file.pages.end());
}

static ds::Response processPage(const ds::Request &q, char *buffer)
{
    ds::Response result{ds::MAGIC, 0, 0};
    auto pos = directory.find(q.file);
    bool found = pos != directory.end();
    if (q.op == ds::EXISTS) {
        result.value = found;
        return result;
    }
    if (q.op == ds::SIZE) {
        if (found) result.value = pos->second.size();
        else result.error = ENOENT;
        return result;
    }
    if (q.op == ds::SYNC) {
        flushPageTx();
        if (found) result.value = pos->second.size();
        else result.error = ENOENT;
        return result;
    }
    if (q.op == ds::CREATE || q.op == ds::REDO_CREATE) {
        if (found) {
            if (q.op == ds::CREATE) result.error = EEXIST;
            return result;
        }
    } else if (q.op != ds::UNLINK && !found) {
        result.error = ENOENT;
        return result;
    }
    if (q.op == ds::READ && q.block >= pos->second.size()) {
        result.error = ENODATA;
        return result;
    }
    if ((q.op == ds::EXTEND || q.op == ds::WRITE) && q.block == UINT32_MAX) {
        result.error = EFBIG;
        return result;
    }

    if (pageDirtyCount > 0) {
        bool needPreFlush = (q.op == ds::READ || q.op == ds::TRUNCATE || q.op == ds::UNLINK);
        if (!needPreFlush && (q.op == ds::WRITE || q.op == ds::EXTEND)) {
            if (pageDirtyBlocks.count({q.file, q.block}) != 0)
                needPreFlush = true;
        }
        if (needPreFlush)
            flushPageTx();
    }

    ensurePageTx();
    const char *action = nullptr;
    bool mustFlush = false;
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        if (q.op == ds::CREATE || q.op == ds::REDO_CREATE) {
            directory[q.file].descriptor = appendRecord(encode(q.file, UINT32_MAX, 0, nullptr));
            action = "InsertFork";
            mustFlush = true;
        } else if (q.op == ds::UNLINK) {
            auto it = directory.lower_bound({q.file.db, q.file.rel, -1});
            while (it != directory.end() && it->first.db == q.file.db && it->first.rel == q.file.rel) {
                if (q.file.fork == -1 || it->first.fork == q.file.fork) {
                    truncateFork(it->second, 0);
                    eraseRecord(it->second.descriptor);
                    it = directory.erase(it);
                } else ++it;
            }
            action = "DeleteFork";
            mustFlush = true;
        } else if (q.op == ds::TRUNCATE) {
            truncateFork(pos->second, q.block);
            action = "DeleteRange";
            mustFlush = true;
        } else if (q.op == ds::READ) {
            auto &pages = pos->second.pages;
            auto page = pages.find(q.block);
            if (page == pages.end()) memset(buffer, 0, ds::PAGE_BYTES);
            else readBlock(q.file, q.block, page->second, buffer);
            action = "FetchTuple";
        } else if (q.op == ds::WRITE || q.op == ds::EXTEND) {
            auto &pages = pos->second.pages;
            bool update = pages.count(q.block) != 0;
            auto &pair = pages[q.block];
            for (uint32_t i = 0; i < 2; ++i) {
                auto data = encode(q.file, q.block, i, buffer + HALF * i);
                pair[i] = update ? replaceRecord(pair[i], data) : appendRecord(data);
            }
            tx::IncreaseCommandCounter();
            pageDirtyBlocks.insert({q.file, q.block});
            ++pageDirtyCount;
            if (pageDirtyCount >= 64)
                mustFlush = true;
            action = update ? "Update" : "Insert";
        } else {
            throw std::runtime_error("unsupported RPC");
        }
    }
    if (mustFlush)
        flushPageTx();
    if (g_trace)
        fprintf(stderr, "%s db=%u rel=%u fork=%d block=%u\n", action, q.file.db, q.file.rel, q.file.fork, q.block);
    return result;
}

static bool transfer(int fd, void *data, size_t size, bool output)
{
    char *p = static_cast<char *>(data);
    while (size) {
        ssize_t n = output ? send(fd, p, size, MSG_NOSIGNAL) : recv(fd, p, size, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        p += n;
        size -= n;
    }
    return true;
}

static bool recvRequestWithOptionalFd(int fd, ds::Request &q, int &receivedFd)
{
    receivedFd = -1;
    struct iovec iov{&q, sizeof(q)};
    alignas(struct cmsghdr) char cbuf[CMSG_SPACE(sizeof(int))] = {};
    struct msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf;
    msg.msg_controllen = sizeof(cbuf);
    ssize_t n;
    do {
        n = recvmsg(fd, &msg, MSG_CMSG_CLOEXEC);
    } while (n < 0 && errno == EINTR);
    if (n <= 0)
        return false;
    for (struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr; cmsg = CMSG_NXTHDR(&msg, cmsg)) {
        if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS &&
            cmsg->cmsg_len >= CMSG_LEN(sizeof(int))) {
            memcpy(&receivedFd, CMSG_DATA(cmsg), sizeof(int));
        }
    }
    size_t got = static_cast<size_t>(n);
    if (got < sizeof(q)) {
        if (!transfer(fd, reinterpret_cast<char *>(&q) + got, sizeof(q) - got, false)) {
            if (receivedFd >= 0) close(receivedFd);
            receivedFd = -1;
            return false;
        }
    }
    return true;
}

#include "row_engine.inc"

// Handle one incoming page request on a persistent page socket (returns false if closed)
static bool handlePersistentPageReq(int fd)
{
    ds::Request q;
    char buffer[ds::PAGE_BYTES];
    if (!transfer(fd, &q, sizeof(q), false))
        return false;
    if (q.system != systemId || q.magic != ds::MAGIC || q.op < ds::CREATE || q.op > ds::REDO_CREATE)
        return false;
    if ((q.op == ds::WRITE || q.op == ds::EXTEND) && !transfer(fd, buffer, sizeof(buffer), false))
        return false;
    auto result = processPage(q, buffer);
    if (!transfer(fd, &result, sizeof(result), true))
        return false;
    if (!result.error && q.op == ds::READ && !transfer(fd, buffer, sizeof(buffer), true))
        return false;
    return true;
}

static void serve(const std::string &pgdata)
{
    loadDirectory();
    loadRowCatalogs();
    startCatalogAllocator();

    const auto path = pgdata + "/" + ds::SOCKET_NAME;
    sockaddr_un addr{};
    require(path.size() < sizeof(addr.sun_path), "socket path too long");
    addr.sun_family = AF_UNIX;
    memcpy(addr.sun_path, path.c_str(), path.size() + 1);
    int server = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    require(server >= 0, "socket");
    struct stat status{};
    if (lstat(path.c_str(), &status) == 0) {
        require(S_ISSOCK(status.st_mode) && status.st_uid == geteuid(), "refusing to replace non-socket");
        require(connect(server, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0 &&
                errno == ECONNREFUSED && unlink(path.c_str()) == 0, "active DStore socket");
    }
    require(bind(server, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0 && listen(server, 128) == 0,
            "listen on private socket");
    signal(SIGTERM, finish);
    signal(SIGINT, finish);
    fprintf(stderr, "ready system=%lu pid=%d\n", systemId, getpid());

    // Multiplex listener + persistent page-mode backend sockets via poll()
    std::vector<int> pageClients;
    while (!exiting) {
        std::vector<pollfd> pfds;
        pfds.reserve(1 + pageClients.size());
        pfds.push_back({server, POLLIN, 0});
        for (int pfd : pageClients)
            pfds.push_back({pfd, POLLIN, 0});
        int ready = poll(pfds.data(), pfds.size(), 50);
        if (ready == 0) {
            if (pageDirtyCount > 0)
                flushPageTx();
            continue;
        }
        if (ready < 0)
            continue;

        // 1. Existing persistent page-mode clients
        for (size_t i = pageClients.size(); i > 0; --i) {
            if (pfds[i].revents & (POLLIN | POLLHUP | POLLERR)) {
                int cfd = pageClients[i - 1];
                if (!handlePersistentPageReq(cfd)) {
                    close(cfd);
                    pageClients.erase(pageClients.begin() + (i - 1));
                }
            }
        }

        // 2. New incoming connections
        if (pfds[0].revents & POLLIN) {
            int fd = accept4(server, nullptr, nullptr, SOCK_CLOEXEC);
            if (fd < 0) continue;
            struct ucred peer{};
            socklen_t len = sizeof(peer);
            timeval timeout{30, 0};
            if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) || peer.uid != geteuid() ||
                setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) ||
                setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout))) {
                close(fd);
                continue;
            }
            ds::Request q;
            int shmFd = -1;
            if (!recvRequestWithOptionalFd(fd, q, shmFd) || q.system != systemId) {
                if (shmFd >= 0) close(shmFd);
                close(fd);
                continue;
            }
            if (q.magic == ds::SHM_MAGIC && static_cast<uint32_t>(q.op) == ds::OPEN && shmFd >= 0) {
                startShmRowSession(fd, shmFd);
                close(fd); // startShmRowSession dup'd fd
                continue;
            }
            if (shmFd >= 0) close(shmFd);
            if (q.magic == ds::PAGE_PERSIST_MAGIC) {
                ds::Response ok{ds::PAGE_PERSIST_MAGIC, 0, 0};
                if (transfer(fd, &ok, sizeof(ok), true))
                    pageClients.push_back(fd);
                else
                    close(fd);
                continue;
            }
            // Legacy single-shot page request fallback
            if (q.magic == ds::MAGIC && q.op >= ds::CREATE && q.op <= ds::REDO_CREATE) {
                char buffer[ds::PAGE_BYTES];
                bool ok = true;
                if (q.op == ds::WRITE || q.op == ds::EXTEND)
                    ok = transfer(fd, buffer, sizeof(buffer), false);
                if (ok) {
                    auto res = processPage(q, buffer);
                    if (transfer(fd, &res, sizeof(res), true) && !res.error && q.op == ds::READ)
                        transfer(fd, buffer, sizeof(buffer), true);
                }
            }
            close(fd);
        }
    }

    for (int cfd : pageClients) close(cfd);
    flushPageTx();
    close(server);
    unlink(path.c_str());
    stopRowSessions();
    stopCatalogAllocator();
    destroyRowCatalogs();
}
