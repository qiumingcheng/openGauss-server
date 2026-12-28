// Single-node commit protocol for mixed (openGauss + DStore) transactions.
// Pure-DStore transactions bypass this file protocol and commit directly via
// DStore's concurrent WAL engine. Mixed transactions retain full crash-safe
// manifest staging and dedicated-heap commit markers.
#include <zlib.h>
struct Change {
    ds::RowCommand op;
    uint64_t result;
    size_t offset;
    uint32_t len;
};
struct RowJournal {
    std::vector<Change> changes;
    std::vector<char> payload;
    std::map<uint32_t, std::pair<size_t, size_t>> savepoints;
    const Change *redo = nullptr;
    std::map<uint64_t, uint64_t> tids;
    uint64_t xid = 0;
    bool skipCapture = false;
    void reset()
    {
        changes.clear();
        payload.clear();
        savepoints.clear();
        redo = nullptr;
        tids.clear();
        xid = 0;
        skipCapture = false;
    }
    void capture(const ds::RowCommand &q, uint64_t tid, const char *data, uint32_t len)
    {
        if (skipCapture)
            return;
        if (!redo) {
            ds::RowCommand clean = q;
            clean.bytes = len;
            clean.param &= ~ds::FLAG_MASK_HIGH;
            size_t off = payload.size();
            if (len)
                payload.insert(payload.end(), data, data + len);
            changes.push_back({clean, tid, off, len});
        } else if (q.op == ds::INSERT_ROW || q.op == ds::UPDATE_ROW) {
            tids[redo->result] = tid;
        }
    }
};
static thread_local RowJournal *journal;
static std::mutex decision;

static void syncDirectory()
{
    int fd = open(g_storeDir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    require(fd >= 0 && fsync(fd) == 0 && close(fd) == 0, "sync decision directory");
}

static bool pending()
{
    if (access(storePath("decision").c_str(), F_OK) == 0)
        return true;
    require(errno == ENOENT, "inspect pending transaction");
    return false;
}

static void endDecision()
{
    require(unlink(storePath("decision").c_str()) == 0, "remove decision");
    syncDirectory();
}

static void appendNumber(std::string &s, uint64_t value)
{
    s.append(reinterpret_cast<const char *>(&value), sizeof(value));
}

static std::string marker(uint64_t xid)
{
    std::string m("DStore commit ");
    appendNumber(m, systemId);
    appendNumber(m, xid);
    return m;
}

static StorageRelationData markersHeap{};
static SysClassTupDef markersSys{};

static void addMarker(uint64_t xid)
{
    AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
    ItemPointerData tid;
    CHECK_DS(heap::Insert(&markersHeap, form(marker(xid)), tid, tx::GetCurCid()));
}

static bool hasMarker(uint64_t xid)
{
    AutoMemCxtSwitch scope(thrd->GetTransactionMemoryContext());
    auto scan = heap::CreateHeapScanHandler(&markersHeap);
    require(scan != nullptr, "scan decision markers");
    CHECK_DS(heap::BeginScan(scan, thrd->GetActiveTransaction()->GetSnapshot()));
    FailureInfo failure;
    bool applied = false;
    auto value = marker(xid);
    while (auto t = heap::SeqScan(scan, &failure)) {
        if (decode(t) == value) {
            applied = true;
            break;
        }
    }
    heap::EndScan(scan);
    heap::DestroyHeapScanHandler(scan);
    require(failure.reason == HeapHandlerFailureReason::UNKNOWN, "marker scan failed");
    return applied;
}

static uint64_t checksum(const std::string &s)
{
    require(s.size() < (1ULL << 30), "decision exceeds local limit");
    return crc32(0, reinterpret_cast<const Bytef *>(s.data()), s.size());
}

static void stage(uint64_t xid)
{
    require(!journal->skipCapture, "mixed transaction cannot skip journal");
    require(!pending() && xid >= 3, "unresolved DStore transaction");
    std::string s;
    s.reserve(64 + journal->changes.size() * 128);
    appendNumber(s, ds::ROW_MAGIC);
    appendNumber(s, systemId);
    appendNumber(s, xid);
    for (const auto &c : journal->changes) {
        s.append(reinterpret_cast<const char *>(&c.op), sizeof(c.op));
        appendNumber(s, c.result);
        if (c.len)
            s.append(journal->payload.data() + c.offset, c.len);
    }
    appendNumber(s, checksum(s));
    std::string nextPath = storePath("decision.next");
    std::string finalPath = storePath("decision");
    int fd = open(nextPath.c_str(), O_CREAT | O_TRUNC | O_WRONLY | O_CLOEXEC | O_NOFOLLOW, 0600);
    require(fd >= 0, "create decision");
    ssize_t n = write(fd, s.data(), s.size());
    bool ok = n == static_cast<ssize_t>(s.size()) && fsync(fd) == 0;
    int ret = close(fd);
    require(ok && ret == 0 && rename(nextPath.c_str(), finalPath.c_str()) == 0, "persist decision");
    syncDirectory();
    journal->xid = xid;
    addMarker(xid);
    if (g_trace)
        fprintf(stderr, "RowStage xid=%lu operations=%zu bytes=%zu\n", xid, journal->changes.size(), s.size());
}

static uint64_t readDecision()
{
    int fd = open(storePath("decision").c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    require(fd >= 0, "read decision");
    std::string s;
    char buf[8192];
    ssize_t count;
    while ((count = read(fd, buf, sizeof(buf))) > 0 && s.size() < (1ULL << 30))
        s.append(buf, count);
    require(close(fd) == 0 && count == 0 && s.size() >= 32, "truncated decision");
    uint64_t crc;
    memcpy(&crc, s.data() + s.size() - 8, 8);
    s.resize(s.size() - 8);
    require(checksum(s) == crc, "decision checksum mismatch");
    size_t i = 0;
    auto get = [&](void *target, size_t size) {
        require(i + size <= s.size(), "decision field length");
        memcpy(target, s.data() + i, size);
        i += size;
    };
    uint64_t magic, system, xid;
    get(&magic, 8);
    get(&system, 8);
    get(&xid, 8);
    require(magic == ds::ROW_MAGIC && system == systemId && xid >= 3, "wrong decision identity");
    journal->changes.clear();
    journal->payload.clear();
    while (i < s.size()) {
        Change c{};
        get(&c.op, sizeof(c.op));
        get(&c.result, 8);
        require(c.op.bytes <= ds::MAX_ROW, "decision row size");
        c.offset = journal->payload.size();
        c.len = c.op.bytes;
        if (c.len) {
            require(i + c.len <= s.size(), "decision payload length");
            journal->payload.insert(journal->payload.end(), s.data() + i, s.data() + i + c.len);
            i += c.len;
        }
        journal->changes.push_back(c);
    }
    return xid;
}
