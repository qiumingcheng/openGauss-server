// All access to the persistent heap is serialized by this session. The
// directory contains only physical TIDs and is reconstructed by SeqScan.
// A fork descriptor uses InvalidBlockNumber. Each 8K image spans two heap
// records to fit on DStore pages. One DStore transaction replaces both.
#include <array>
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

static ds::Response process(const ds::Request &q, char *buffer)
{
    ds::Response result{ds::MAGIC, 0, 0};
    auto pos = directory.find(q.file);
    bool found = pos != directory.end();
    if (q.op == ds::EXISTS) {
        result.value = found;
        return result;
    }
    if (q.op == ds::SIZE || q.op == ds::SYNC) {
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
    begin();
    const char *action = nullptr;
    {
        AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
        if (q.op == ds::CREATE || q.op == ds::REDO_CREATE) {
            directory[q.file].descriptor = appendRecord(encode(q.file, UINT32_MAX, 0, nullptr));
            action = "InsertFork";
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
        } else if (q.op == ds::TRUNCATE) {
            truncateFork(pos->second, q.block);
            action = "DeleteRange";
        } else if (q.op == ds::READ) {
            auto &pages = pos->second.pages;
            auto page = pages.find(q.block);
            if (page == pages.end()) memset(buffer, 0, ds::PAGE_BYTES); // sparse extension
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
            action = update ? "Update" : "Insert";
        } else throw std::runtime_error("unsupported RPC");
    }
    // On engine failure the process exits. Never reuse a speculative TID
    // directory after abort or acknowledge before synchronous WAL commit.
    CHECK_DS(tx::CommitTrxCommand());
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

#include "row_engine.inc"

static void handle(int fd)
{
    struct ucred peer{};
    socklen_t len = sizeof(peer);
    timeval timeout{10, 0};
    if (getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &len) || peer.uid != geteuid() ||
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout))) return;
    ds::Request q;
    char buffer[ds::PAGE_BYTES];
    if (!transfer(fd, &q, sizeof(q), false) || q.system != systemId) return;
    if (q.magic == ds::ROW_MAGIC && static_cast<uint32_t>(q.op) == ds::OPEN) {
        startRowSession(fd, q.block);
        return;
    }
    if (q.magic != ds::MAGIC || q.op < ds::CREATE || q.op > ds::REDO_CREATE) return;
    if ((q.op == ds::WRITE || q.op == ds::EXTEND) && !transfer(fd, buffer, sizeof(buffer), false)) return;
    auto result = process(q, buffer);
    if (transfer(fd, &result, sizeof(result), true) && !result.error && q.op == ds::READ)
        transfer(fd, buffer, sizeof(buffer), true);
}

static void serve(const std::string &pgdata)
{
    loadDirectory();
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
    while (!exiting) {
        pollfd wait{server, POLLIN, 0};
        if (poll(&wait, 1, 200) <= 0) continue;
        int fd = accept4(server, nullptr, nullptr, SOCK_CLOEXEC);
        if (fd < 0 && errno == EINTR) continue;
        require(fd >= 0, "accept");
        handle(fd);
        close(fd);
    }
    close(server);
    unlink(path.c_str());
    stopRowSessions();
}
