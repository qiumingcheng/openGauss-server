/* SPDX-License-Identifier: MulanPSL-2.0
 * DStore development pair: four single-direction streams over libcomm.
 * A network callback may deliver a socket only to an already registered
 * backend or a bounded queue owned by running individual BGWORKERs.
 */
#ifdef OG_DSTORE_MULTIWRITE_V3
#include <arpa/inet.h>
#include <time.h>
#include <sys/random.h>
#include "postgres.h"
#include "knl/knl_variable.h"
#include "miscadmin.h"
#include "mb/pg_wchar.h"
#include "pgstat.h"
#include "optimizer/streamplan.h"
#include "libpq/pqsignal.h"
#include "tcop/tcopprot.h"
#include "postmaster/bgworker.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "utils/snapmgr.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/pmsignal.h"
#include "distributelayer/streamCore.h"
#include "distributelayer/streamConsumer.h"
#include "pgxc/pgxc.h"
#include "libcomm/dstore_px_comm.h"
#include "libcomm_common.h"
#include "libcomm/dstore_px_wire.h"
#include "libcomm/dstore_px_ext_wire.h"
#include "executor/dstore_px_flow.h"

/* bgworker.cpp defines this overload in both builds, though the existing
 * non-Neon header declares only the old BackgroundWorker* overload. */
extern bool RegisterBackgroundWorker(BgWorkerContext* bwc, int flag);
/* A transport-only build deliberately cannot enable automatic execution. */
extern void PxExecuteRemoteFragment(PxComm* conn, uint64 execId) __attribute__((weak));
extern void DstorePxStartLocalPool(const char* database, const char* user) __attribute__((weak));

namespace wire = DstorePxWire;
namespace extwire = DstorePxExtWire;
namespace member = DstorePxMembership;
namespace {
constexpr uint32 PX_KEY = 0x50580000U;
constexpr uint64 CACHE_F1_V1 = UINT64_C(0x5058463143414301);  // PX F1 cache protocol v1
constexpr int MAX_LINKS = 32;
constexpr int MAX_REQUESTS = 32;
constexpr int MAX_WORKERS = 8;
constexpr uint32 INTERRUPT_CHECK_MS = 25;
constexpr uint32 MAX_TIMEOUT_MS = 600000;
constexpr uint32 WORKER_TIMEOUT_MS = 30000;
constexpr int PORT_MIN = 1024;
constexpr int PORT_MAX = 65535;

struct Pair {
    char local[INET_ADDRSTRLEN];
    char peer[INET_ADDRSTRLEN];
    char peerNames[MAX_LINKS][NAMEDATALEN];
    in_addr peerAddr;
    int control;
    int data;
    uint64 boot;
    bool cache;
    char membership[MAXPGPATH];
    int workers;
    int capacity;
    char database[NAMEDATALEN];
    char user[NAMEDATALEN];
};
static Pair pairConfig;
static int localSlot = -1;
static const char* const nodeNames[] = {"dstore_px_0", "dstore_px_1"};
static uint64 established[2] = {0, 0};

/* Physical link selection is libcomm's. One slow link may hold its own
 * current grant but never a lock or another link's scheduling position. */
using SendQueue = wire::SendQueue<wire::SendEvent>;
static wire::SendEvent sendEvents[MAX_REQUESTS];
static SendQueue sendQueues[MAX_LINKS];

struct Pending {
    SendQueue::Turn writer;
    uint64 id;
    bool qc;
    volatile Latch* latch;
    gsocket sockets[wire::LANES];
    gsocket producers[wire::LANES];
    ThreadId backend;
    uint64 extra[wire::LANES];
    uint64 queuedAt;
    uint64 order;
    ThreadId pid;
    uint64 query;
    gsocket bulk;
    uint64 generation;
    uint64 peerBoot;
    bool registered;
    bool revoked;
};

static pthread_mutex_t pendingLock = PTHREAD_MUTEX_INITIALIZER;
static Pending requests[MAX_REQUESTS];
constexpr int RETIRED_QC_IDS = 1024;
static wire::ExecIdSequence qcExecSeq = {0, 1};
static uint64 retiredQcIds[RETIRED_QC_IDS];
static uint32 retiredQcCursor;
/* No dynamic allocations or database access on the libcomm receiver.
 * All queue and latch operations use pendingLock. In-flight connections
 * and captured requests are private to their assigned backend. */
struct Receiver {
    volatile Latch* latch;
    bool idle;
    Pending* claim;
    PxComm conn;
};
static Receiver pool[MAX_WORKERS];
static uint64 nextOrder;
static int online;
static int admitted;

/* The admission snapshot is deliberately separate from the storage grant.
 * A libcomm mailbox is provisional until the receiving backend has seen
 * PREPARE. After registration a planned drain cannot move any ranges. */
static member::View membership;
static member::ReadCache membershipCache;
static uint64 closedThrough;
static uint64 knownPeer;
static pthread_mutex_t publicationLock = PTHREAD_MUTEX_INITIALIZER;

static bool Managed()
{
    return pairConfig.membership[0] != '\0';
}

/* Unlink under pendingLock before clearing or reusing the request. */
static void DropWriter(Pending* req)
{
    wire::SendEvent* next = SendQueue::Drop(req->writer);
    if (next)
        next->Notify();
}

static void CountRequests(PxCommMembership& result, const Pending* request)
{
    for (const Pending& entry : requests) {
        if (entry.writer.queue)
            ++result.senders;
        if (entry.registered) {
            if (entry.qc) {
                ++result.coordinators;
            } else {
                ++result.participants;
            }
            /* Do not reopen over a previously observed unfinished drain. */
            if (entry.generation <= closedThrough) {
                result.eligible = false;
            }
        } else if (entry.id != 0 && &entry != request) {
            ++result.pending;
        }
    }
}

/* Serialize local observations and admission. No file I/O in a libcomm
 * callback, no filesystem operations or ereports while holding pendingLock.
 * The authoritative publication is the operator's atomic rename. */
static bool ObserveMembership(Pending* request, PxCommMembership* status, bool* declined = nullptr)
{
    member::View view = {};
    PxCommMembership result = {};
    pthread_mutex_lock(&publicationLock);
    bool valid = member::ReadCached(pairConfig.membership, &view, &membershipCache);
    pthread_mutex_lock(&pendingLock);
    valid = valid && membership.CanAdvance(view);
    if (!valid) {
        membershipCache.valid = false;
    }
    // Check the old peer identity before a new publication clears knownPeer.
    // A revoked or already admitted request cannot become a clean decline.
    if (declined && valid && request && !request->qc && !request->registered && !request->revoked &&
        request->peerBoot && (!knownPeer || knownPeer == request->peerBoot) &&
        view.DrainingAfter(request->generation, localSlot)) {
        request->revoked = true;
        *declined = true;
    }
    bool changed = valid && membership.generation != view.generation;
    if (changed) {
        membership = view;
        knownPeer = 0;
        if (!view.Eligible()) {
            closedThrough = view.generation;
        }
    }
    result.view = membership;
    result.eligible = valid && membership.Eligible();
    CountRequests(result, request);
    const bool accepting = result.eligible;
    if (request != NULL && accepting) {
        if (request->qc) {
            request->generation = view.generation;
            request->peerBoot = knownPeer;
        } else {
            result.eligible = request->generation == view.generation && !request->revoked &&
                !request->registered && request->peerBoot != 0 &&
                (knownPeer == 0 || request->peerBoot == knownPeer);
            if (result.eligible) {
                knownPeer = request->peerBoot;
            }
        }
        /* A rejected duplicate PREPARE must not release the first one.
         * Only the backend close/exit path may remove its registration. */
        if (result.eligible) {
            request->registered = true;
        }
    }
    pthread_mutex_unlock(&pendingLock);
    pthread_mutex_unlock(&publicationLock);
    if (!valid) {
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("missing, unsafe, invalid or stale DStore PX membership publication")));
    }
    if (changed) {
        ereport(LOG, (errmsg("DStore PX membership generation=%lu eligible=%d local=%u remote=%u pending=%u",
            view.generation, accepting, result.coordinators, result.participants, result.pending)));
    }
    if (status != NULL) {
        *status = result;
    }
    return result.eligible;
}

static void WakeReceiver()
{
    for (int i = 0; i < pairConfig.workers; ++i) {
        if (pool[i].idle) {
            pool[i].idle = false;
            SetLatch(pool[i].latch);
            return;
        }
    }
}

static Pending* OldestQueued()
{
    Pending* head = NULL;
    for (Pending& request : requests) {
        if (request.order != 0 && (head == NULL || request.order < head->order)) {
            head = &request;
        }
    }
    return head;
}

static bool PrivateAddress(uint32 address)
{
    return (address >> 24) == 10 || (address >> 20) == 0xac1 || (address >> 16) == 0xc0a8;
}

static int DecimalSetting(const char* name, int fallback)
{
    const char* value = getenv(name);
    if (value == NULL) {
        return fallback;
    }
    if (*value == '\0' || strlen(value) > 5 || strspn(value, "0123456789") != strlen(value)) {
        return -1;
    }
    return static_cast<int>(strtol(value, NULL, 10));
}

static uint64 ClockMillis()
{
    timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        ereport(ERROR, (errmsg("could not read DStore PX monotonic clock")));
    }
    return static_cast<uint64>(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

static uint32 Remaining(uint64 deadline)
{
    CHECK_FOR_INTERRUPTS();
    uint64 now = ClockMillis();
    if (now >= deadline) {
        ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX exchange timed out")));
    }
    return static_cast<uint32>(deadline - now);
}

static int Seconds(uint64 deadline)
{
    /* gs_connect does not interpret zero as a nonblocking call. */
    return static_cast<int>((Remaining(deadline) + 999) / 1000);
}

static void WaitBackend(uint32 ms)
{
    int flags = WaitLatch(&t_thrd.proc->procLatch, WL_LATCH_SET | WL_POSTMASTER_DEATH | WL_TIMEOUT, ms);
    if (flags & WL_POSTMASTER_DEATH) {
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("postmaster exited during DStore PX exchange")));
    }
    CHECK_FOR_INTERRUPTS();
}

static bool ValidPeerName(const char* name)
{
    for (int i = 0; i < g_instance.attr.attr_network.comm_link_num; ++i) {
        if (strncmp(name, pairConfig.peerNames[i], NAMEDATALEN) == 0) {
            return true;
        }
    }
    return false;
}

/* FATAL skips the caller's PG_CATCH. Keep mailbox handles, never pointers
 * into a transaction memory context, for the backend exit callback. */
static void BackendExit(int code, Datum arg)
{
    for (Pending& req : requests) {
        Pending abandoned = {};
        pthread_mutex_lock(&pendingLock);
        if (req.backend == t_thrd.proc_cxt.MyProcPid && req.backend != 0) {
            DropWriter(&req);
            abandoned = req;
            if (req.qc && req.id != 0) {
                retiredQcIds[retiredQcCursor++ % RETIRED_QC_IDS] = req.id;
            }
            req = Pending{};
        }
        pthread_mutex_unlock(&pendingLock);
        if (abandoned.backend != 0) {
            for (int i = 0; i < wire::LANES; ++i) {
                gs_close_gsocket(&abandoned.sockets[i]);
                gs_close_gsocket(&abandoned.producers[i]);
            }
        }
    }
}

static Pending* Register(uint64 id, bool qc)
{
    if (id == 0) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("DStore PX execution id must be non-zero")));
    }
    static THR_LOCAL bool cleanupRegistered = false;
    if (!cleanupRegistered) {
        on_shmem_exit(BackendExit, 0);
        cleanupRegistered = true;
    }
    Pending* slot = NULL;
    bool retired = false;
    pthread_mutex_lock(&pendingLock);
    if (qc) {
        for (int j = 0; j < RETIRED_QC_IDS; ++j) {
            if (retiredQcIds[j] == id) {
                retired = true;
                break;
            }
        }
    }
    for (int i = 0; !retired && i < MAX_REQUESTS; ++i) {
        if (requests[i].id == id && requests[i].qc == qc) {
            slot = NULL;
            break;
        }
        if (requests[i].id == 0 && slot == NULL) {
            slot = &requests[i];
        }
    }
    if (slot != NULL) {
        slot->id = id;
        slot->backend = t_thrd.proc_cxt.MyProcPid;
        slot->qc = qc;
        slot->latch = &t_thrd.proc->procLatch;
    }
    pthread_mutex_unlock(&pendingLock);
    if (retired) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("DStore PX execution id %lu already retired in this boot generation", id)));
    }
    if (slot == NULL) {
        ereport(ERROR, (errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
            errmsg("DStore PX execution already active or no registration slot available")));
    }
    return slot;
}
} // namespace

bool PxCommGetMembership(PxCommMembership* status)
{
    if (!Managed() || status == NULL) {
        return false;
    }
    (void)ObserveMembership(NULL, status);
    return true;
}

int PxCommSlot()
{
    return localSlot;
}

const char* PxCommLocalHost()
{
    return pairConfig.local;
}

const char* PxCommNodeName()
{
    return nodeNames[localSlot];
}

/* The development pair uses only explicit internal IPs and existing libcomm
 * listeners. SQL listen_addresses, authentication and SPQ remain untouched. */
bool PxCommConfigure()
{
    const char* slot = getenv("OG_DSTORE_PX_SLOT");
    if (slot == NULL) {
        return false;
    }
    const char* local = getenv("OG_DSTORE_PX_LOCAL");
    const char* peer = getenv("OG_DSTORE_PX_PEER");
    in_addr localAddr;
    int links = g_instance.attr.attr_network.comm_link_num;
    if ((strcmp(slot, "0") != 0 && strcmp(slot, "1") != 0) || local == NULL || peer == NULL ||
        inet_pton(AF_INET, local, &localAddr) != 1 || inet_pton(AF_INET, peer, &pairConfig.peerAddr) != 1 ||
        links < 1 || links > MAX_LINKS || g_instance.attr.attr_network.comm_max_stream < 3) {
        ereport(FATAL, (errmsg("invalid DStore PX pair configuration")));
    }
    uint32 a = ntohl(localAddr.s_addr);
    uint32 b = ntohl(pairConfig.peerAddr.s_addr);
    bool loopback = a == INADDR_LOOPBACK && b == INADDR_LOOPBACK;
    if (!loopback && (!PrivateAddress(a) || (a >> 8) != (b >> 8) || a == b ||
        (a & 255) == 0 || (b & 255) == 0 || (a & 255) == 255 || (b & 255) == 255)) {
        ereport(FATAL, (errmsg("DStore PX requires two private addresses on one isolated subnet or loopback")));
    }
    int control = g_instance.attr.attr_network.comm_control_port;
    int data = g_instance.attr.attr_network.comm_sctp_port;
    pairConfig.control = DecimalSetting("OG_DSTORE_PX_PEER_CTRL", control);
    pairConfig.data = DecimalSetting("OG_DSTORE_PX_PEER_DATA", data);
    if (control < PORT_MIN || data < PORT_MIN || control == data ||
        pairConfig.control < PORT_MIN || pairConfig.control > PORT_MAX ||
        pairConfig.data < PORT_MIN || pairConfig.data > PORT_MAX || pairConfig.control == pairConfig.data ||
        (loopback && (pairConfig.control == control || pairConfig.control == data ||
                      pairConfig.data == control || pairConfig.data == data))) {
        ereport(FATAL, (errmsg("invalid or overlapping DStore PX libcomm ports")));
    }
    errno_t rc = strcpy_s(pairConfig.local, sizeof(pairConfig.local), local);
    securec_check(rc, "", "");
    rc = strcpy_s(pairConfig.peer, sizeof(pairConfig.peer), peer);
    securec_check(rc, "", "");
    const char* file = getenv("OG_DSTORE_PX_MEMBERSHIP");
    if (file != NULL) {
        if (file[0] != '/' || strlen(file) >= MAXPGPATH || file[strlen(file) - 1] == '/') {
            ereport(FATAL, (errmsg("DStore PX membership requires an absolute file path")));
        }
        rc = strcpy_s(pairConfig.membership, MAXPGPATH, file);
        securec_check(rc, "", "");
    }
    const char* cache = getenv("OG_DSTORE_PX_PLAN_CACHE");
    pairConfig.cache = cache != NULL && strcmp(cache, "1") == 0;
    if (cache != NULL && !pairConfig.cache && strcmp(cache, "0") != 0) {
        ereport(FATAL, (errmsg("invalid DStore PX plan cache configuration")));
    }
    if ((pairConfig.cache || Managed()) &&
        (getrandom(&pairConfig.boot, sizeof(uint64), 0) != sizeof(uint64) || pairConfig.boot == 0)) {
        ereport(FATAL, (errmsg("could not obtain DStore PX startup identity")));
    }
    const char* db = getenv("OG_DSTORE_PX_DATABASE");
    const char* user = getenv("OG_DSTORE_PX_USER");
    if (db != NULL || user != NULL) {
        if (db == NULL || user == NULL || *db == '\0' || *user == '\0' ||
            strlen(db) >= NAMEDATALEN || strlen(user) >= NAMEDATALEN || PxExecuteRemoteFragment == NULL) {
            ereport(FATAL, (errmsg("DStore PX automatic worker requires a database, role and linked executor")));
        }
        pairConfig.workers = DecimalSetting("OG_DSTORE_PX_WORKERS", 1);
        /* Every admission needs two logical streams per direction.
         * Keep at least half the registry for locally initiated QCs. */
        int streams = g_instance.attr.attr_network.comm_max_stream;
        pairConfig.capacity = Min(MAX_REQUESTS / 2, (streams - 1) / wire::LANES);
        if (pairConfig.workers < 1 || pairConfig.workers > MAX_WORKERS || pairConfig.workers > pairConfig.capacity) {
            ereport(FATAL, (errmsg("invalid DStore PX worker count or insufficient libcomm streams")));
        }
        rc = strcpy_s(pairConfig.database, NAMEDATALEN, db);
        securec_check(rc, "", "");
        rc = strcpy_s(pairConfig.user, NAMEDATALEN, user);
        securec_check(rc, "", "");
    }
    int me = slot[0] - '0';
    for (int i = 0; i < links; ++i) {
        int n = sprintf_s(pairConfig.peerNames[i], NAMEDATALEN, "%d_%s", i, nodeNames[1 - me]);
        securec_check_ss(n, "", "");
    }
    /* Tiny control records must not wait behind delayed ACKs on the
     * independent control channel. This server has no other remote mode. */
    gs_set_no_delay(true);
    qcExecSeq.Reset(static_cast<uint64>(me + 1) << 48, 1);
    pthread_mutex_lock(&publicationLock);
    membershipCache = {};
    pthread_mutex_unlock(&publicationLock);
    pthread_mutex_lock(&pendingLock);
    errno_t zrc = memset_s(retiredQcIds, sizeof(retiredQcIds), 0, sizeof(retiredQcIds));
    securec_check(zrc, "", "");
    retiredQcCursor = 0;
    pthread_mutex_unlock(&pendingLock);
    localSlot = me;
    return true;
}

uint64 PxCommNextExecId()
{
    uint64 id = 0;
    if (!qcExecSeq.Allocate(&id) || id == 0) {
        ereport(ERROR, (errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
            errmsg("DStore PX execution id sequence exhausted")));
    }
    return id;
}

bool PxCommAllowPeer(const struct sockaddr* address)
{
    return localSlot < 0 || (address->sa_family == AF_INET &&
        reinterpret_cast<const sockaddr_in*>(address)->sin_addr.s_addr == pairConfig.peerAddr.s_addr);
}

void PxCommRecordConnection(bool control)
{
    (void)__atomic_add_fetch(&established[control ? 0 : 1], 1, __ATOMIC_RELAXED);
}

void PxCommPhysicalCounts(uint64* control, uint64* data)
{
    *control = __atomic_load_n(&established[0], __ATOMIC_RELAXED);
    *data = __atomic_load_n(&established[1], __ATOMIC_RELAXED);
}

bool PxCommOwnsStream(TcpStreamKey key)
{
    return localSlot >= 0 && pairConfig.workers != 0 && key.queryId != 0 && (key.planNodeId & ~3U) == PX_KEY;
}

/* CTRL_CONN_REQUEST leaves extra_info unused on a single-direction
 * stream. Keep both the libcomm ABI and V1 frame sequence unchanged.
 * Old peers send zero. Each endpoint offers its own capabilities on
 * CONTROL and a random per-postmaster incarnation identifier on BULK. */
uint64 PxCommRequestInfo(TcpStreamKey key)
{
    if (pairConfig.boot == 0 || (key.planNodeId & ~3U) != PX_KEY) {
        return 0;
    }
    if ((key.planNodeId & 1) == wire::BULK) {
        return pairConfig.boot;
    }
    if (!Managed()) {
        return CACHE_F1_V1;
    }
    /* The reverse logical connection echoes the frozen admission identity.
     * Do not reread policy on behalf of an already registered coordinator. */
    uint64 generation = 0;
    pthread_mutex_lock(&pendingLock);
    for (const Pending& req : requests) {
        if (req.id == key.queryId && req.qc == ((key.planNodeId & 2) == 0)) {
            generation = req.generation;
            break;
        }
    }
    pthread_mutex_unlock(&pendingLock);
    return (pairConfig.cache ? member::MANAGED_F1_V1 : member::MANAGED_V1) | generation;
}

bool PxCommDispatch(TcpStreamKey key, StreamConnInfo info)
{
    return PxCommDispatchRequest(key, info, 0);
}

bool PxCommDispatchRequest(TcpStreamKey key, StreamConnInfo info, uint64 extra)
{
    if ((key.planNodeId & 0xffff0000U) != PX_KEY) {
        return StreamConsumer::wakeUpConsumerCallBack(key, info);
    }
    const gsocket socket = info.port.libcomm_layer.gsock;
    if (localSlot < 0 || key.queryId == 0 || key.planNodeId > PX_KEY + 3 ||
        key.producerSmpId != static_cast<uint32>(1 - localSlot) || key.consumerSmpId != static_cast<uint32>(localSlot) ||
        socket.type != GSOCK_CONSUMER || socket.sid == 0 || !ValidPeerName(info.nodeName)) {
        return false;
    }
    bool accepted = false;
    const bool qc = (key.planNodeId & 2) != 0;
    const unsigned lane = key.planNodeId & 1;
    uint64 tag = extra & ~member::MAX_GENERATION;
    bool managed = tag == member::MANAGED_V1 || tag == member::MANAGED_F1_V1;
    if (lane == wire::CONTROL && (managed != Managed() || (managed && !(extra & member::MAX_GENERATION)))) {
        return false;
    }
    pthread_mutex_lock(&pendingLock);
    Pending* match = NULL;
    Pending* available = NULL;
    for (int i = 0; i < MAX_REQUESTS; ++i) {
        Pending& req = requests[i];
        if (req.id == key.queryId && req.qc == qc) {
            match = &req;
            break;
        }
        if (req.id == 0) {
            available = &req;
        }
    }
    /* Reject known obsolete arrivals before taking a worker slot. Newer
     * generations are provisional until the backend rechecks the file
     * on PREPARE. The callback never blocks on the administrator's file. */
    uint64 offered = extra & member::MAX_GENERATION;
    bool obsolete = managed && (offered < membership.generation ||
        (offered == membership.generation && !membership.Eligible()));
    if (match == NULL && !qc && lane == wire::CONTROL && online > 0 &&
        !obsolete && admitted < pairConfig.capacity && available != NULL) {
        timespec now;
        if (clock_gettime(CLOCK_MONOTONIC, &now) == 0) {
            match = available;
            match->id = key.queryId;
            match->queuedAt = static_cast<uint64>(now.tv_sec) * 1000 + now.tv_nsec / 1000000;
            match->order = ++nextOrder;
            ++admitted;
            WakeReceiver();
        }
    }
    if (match != NULL && (match->latch != NULL || match->order != 0) &&
        match->sockets[lane].type == GSOCK_INVALID) {
        match->sockets[lane] = socket;
        match->extra[lane] = extra;
        if (match->latch != NULL) {
            SetLatch(match->latch);
        }
        accepted = true;
    }
    pthread_mutex_unlock(&pendingLock);
    /* Returning false lets libcomm release the rejected consumer mailbox. */
    return accepted;
}

/* The QC releases CONTROL after consuming CLOSED. Releasing BULK before
 * the worker unregisters, however, means abandonment. Wake a running SQL
 * fragment, not just a backend currently polling a mailbox. Match both the
 * mailbox incarnation and the local query id so a delayed interrupt cannot
 * affect the worker's next request. */
void PxCommStreamClosed(TcpStreamKey key, int node, int stream, uint16 version)
{
    if (key.planNodeId != (PX_KEY | wire::BULK) && (!Managed() || key.planNodeId != PX_KEY)) {
        return;
    }
    ThreadId pid = 0;
    uint64 query = 0;
    pthread_mutex_lock(&pendingLock);
    for (Pending& request : requests) {
        if (request.id != key.queryId || request.qc) {
            continue;
        }
        const gsocket& socket = request.sockets[key.planNodeId & 1];
        if (Managed() && !request.registered && socket.idx == node && socket.sid == stream &&
            socket.ver == version) {
            request.revoked = true;
        }
        if (key.planNodeId == (PX_KEY | wire::BULK) && request.pid != 0 && request.bulk.idx == node &&
            request.bulk.sid == stream && request.bulk.ver == version) {
            pid = request.pid;
            query = request.query;
            request.pid = 0;
            request.query = 0;
            break;
        }
    }
    pthread_mutex_unlock(&pendingLock);
    if (u_sess != NULL && pid != 0 && query != 0 && pid != t_thrd.proc_cxt.MyProcPid) {
        uint64 saved = u_sess->stream_cxt.stop_query_id;
        GsSignalCheckType check = t_thrd.sig_cxt.gs_sigale_check_type;
        u_sess->stream_cxt.stop_query_id = query;
        t_thrd.sig_cxt.gs_sigale_check_type = SIGNAL_CHECK_EXECUTOR_STOP;
        (void)gs_signal_send(pid, SIGINT, 1);
        t_thrd.sig_cxt.gs_sigale_check_type = check;
        u_sess->stream_cxt.stop_query_id = saved;
    }
}

struct PxIncoming : wire::FrameCursor {
    uint8* body;
};

struct PxCommState {
    uint64 id;
    uint64 deadline;
    uint64 peerBoot;
    uint32 dataFrameLimit; /* zero until this QC has submitted START */
    bool qc;
    bool ready;
    bool aborting;
    bool controlWriting;
    bool controlReading;
    bool extExchange; /* always false for v1; enabled via PxCommEnableExtExchange */
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    bool testConsumed;
#endif
    Pending* request;
    int shifts[wire::LANES];
    bool continuing;
    gsocket outgoing[wire::LANES];
    gsocket incoming[wire::LANES];
    uint64 seq[wire::LANES];
    PxIncoming frames[wire::LANES];
    uint8* block;
    MemoryContext context;
};

namespace {
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
#include "../../../test/dstore_px_receive_fixture.h"
#endif

static void ConnectOutgoing(PxCommState* state)
{
    /* Register control first. Every call gets a fresh logical mailbox.
     * Libcomm chooses the physical link and verifies it before reuse. */
    for (int i = 0; i < wire::LANES; ++i) {
        libcommaddrinfo address = {};
        libcommaddrinfo* target = &address;
        address.host = pairConfig.peer;
        address.ctrl_port = pairConfig.control;
        address.listen_port = pairConfig.data;
        address.nodeIdx = 1 - localSlot;
        address.streamKey.queryId = state->id;
        address.streamKey.planNodeId = PX_KEY | (state->qc ? 0U : 2U) | static_cast<uint32>(i);
        address.streamKey.producerSmpId = localSlot;
        address.streamKey.consumerSmpId = 1 - localSlot;
        errno_t rc = strcpy_s(address.nodename, NAMEDATALEN, nodeNames[1 - localSlot]);
        securec_check(rc, "", "");
        int result = gs_connect(&target, 1, Seconds(state->deadline));
        state->outgoing[i] = address.gs_sock;
        /* Only this backend and its own exit callback use producers. */
        state->request->producers[i] = address.gs_sock;
        state->shifts[i] = address.shift;
        if (result != 0 || address.gs_sock.type != GSOCK_PRODUCER || address.gs_sock.sid == 0 ||
            address.shift < 0 || address.shift >= MAX_LINKS) {
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                errmsg("DStore PX libcomm channel %d failed to connect", i)));
        }
    }
}

/* The original libcomm accept precedes the callback. If a peer refuses a
 * request it closes the mailbox, without setting our backend latch. Never
 * sleep until the full SQL deadline on that path. Do not acquire a mailbox
 * lock while holding the admission lock. */
static bool Alive(const gsocket& sock)
{
    if (sock.type == GSOCK_INVALID) {
        return true;
    }
    if (sock.type == GSOCK_PRODUCER) {
        p_mailbox* box = &P_MAILBOX(sock.idx, sock.sid);
        LIBCOMM_PTHREAD_MUTEX_LOCK(&box->sinfo_lock);
        bool valid = gs_check_mailbox(box->local_version, sock.ver) && box->state != MAIL_CLOSED;
        LIBCOMM_PTHREAD_MUTEX_UNLOCK(&box->sinfo_lock);
        return valid;
    }
    c_mailbox* box = &C_MAILBOX(sock.idx, sock.sid);
    LIBCOMM_PTHREAD_MUTEX_LOCK(&box->sinfo_lock);
    bool valid = gs_check_mailbox(box->local_version, sock.ver) && box->state != MAIL_CLOSED;
    LIBCOMM_PTHREAD_MUTEX_UNLOCK(&box->sinfo_lock);
    return valid;
}

static void WaitIncoming(PxCommState* state)
{
    Pending* req = state->request;
    for (;;) {
        ResetLatch(&t_thrd.proc->procLatch);
        uint32 remaining = Remaining(state->deadline);
        pthread_mutex_lock(&pendingLock);
        gsocket control = req->sockets[wire::CONTROL];
        bool complete = control.type == GSOCK_CONSUMER &&
                        req->sockets[wire::BULK].type == GSOCK_CONSUMER;
        bool identity = true;
        if (complete) {
            /* A callback cannot publish anything to this entry after handoff. */
            req->latch = NULL;
            uint64 controlInfo = req->extra[wire::CONTROL];
            uint64 boot = req->extra[wire::BULK];
            if (Managed()) {
                uint64 offered = controlInfo & member::MAX_GENERATION;
                identity = boot != 0 && boot != pairConfig.boot && !req->revoked;
                if (state->qc) {
                    identity = identity && req->generation == offered &&
                        (req->peerBoot == 0 || req->peerBoot == boot);
                    if (identity && offered == membership.generation) {
                        identity = knownPeer == 0 || knownPeer == boot;
                        if (identity) {
                            knownPeer = boot;
                        }
                    }
                } else {
                    req->generation = offered;
                }
                req->peerBoot = boot;
            }
            if (pairConfig.cache && (controlInfo == CACHE_F1_V1 ||
                (controlInfo & ~member::MAX_GENERATION) == member::MANAGED_F1_V1)) {
                state->peerBoot = boot;
            }
            for (int i = 0; i < wire::LANES; ++i) {
                state->incoming[i] = req->sockets[i];
            }
        }
        pthread_mutex_unlock(&pendingLock);
        if (!identity || !Alive(control) || (state->qc && (!Alive(state->outgoing[wire::CONTROL]) ||
            !Alive(state->outgoing[wire::BULK])))) {
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                errmsg("DStore PX registration rejected or peer disconnected")));
        }
        if (complete) {
            return;
        }
        WaitBackend(Min(remaining, INTERRUPT_CHECK_MS));
    }
}

static void Open(PxComm* conn, uint64 execId, uint32 timeoutMs, bool qc, Receiver* worker = NULL)
{
    bool reserved = qc && conn != NULL && conn->state != NULL && conn->state->id == execId &&
        !conn->state->ready && conn->state->qc && conn->state->request != NULL && conn->state->request->registered;
    if (conn == NULL || (conn->state != NULL && !reserved) || execId == 0 || timeoutMs == 0 ||
        timeoutMs > MAX_TIMEOUT_MS) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid DStore PX exchange parameters")));
    }
    if (localSlot < 0 || !IsUnderPostmaster || t_thrd.proc == NULL || IS_SPQ_COORDINATOR ||
        IOV_DATA_SIZE < wire::HEADER || IOV_DATA_SIZE > 1024 * 1024) {
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX requires a dedicated backend on a configured multi-write pair")));
    }
    PxCommState* state = reserved ? conn->state : static_cast<PxCommState*>(palloc0(sizeof(PxCommState)));
    state->id = execId;
    state->qc = qc;
    state->context = CurrentMemoryContext;
    state->deadline = ClockMillis() + timeoutMs;
    /* One full receive block and a separate first-block send buffer. */
    state->block = static_cast<uint8*>(palloc(2 * IOV_DATA_SIZE));
    conn->state = state;
    PG_TRY();
    {
        if (worker != NULL) {
            Assert(worker->claim != NULL && worker->claim->id == execId && !qc);
            state->request = worker->claim;
            worker->claim = NULL;
            state->deadline = state->request->queuedAt + timeoutMs;
        } else if (!reserved) {
            state->request = Register(execId, qc);
        }
        if (qc) {
            ConnectOutgoing(state);
        }
        WaitIncoming(state);
        if (!qc) {
            ConnectOutgoing(state);
        }
        (void)Remaining(state->deadline);
        state->ready = true;
    }
    PG_CATCH();
    {
        PxCommClose(conn);
        PG_RE_THROW();
    }
    PG_END_TRY();
}

static PxCommState* Active(PxComm* conn)
{
    if (conn == NULL || conn->state == NULL || !conn->state->ready) {
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_DOES_NOT_EXIST), errmsg("DStore PX channel is not open")));
    }
    return conn->state;
}

/* A receive always consumes one full libcomm block. Keep a separate cursor
 * per lane so control can overtake a partially received PREPARE or DATA. */
static void ReadBlock(PxCommState* state, wire::Lane lane)
{
    PxIncoming* frame = &state->frames[lane];
    /* If validation or allocation raises ERROR we cannot continue reading
     * this stream during cleanup. No unverified header may appear complete. */
    if (lane == wire::CONTROL) {
        state->controlReading = true;
    }
    int n = gs_recv(&state->incoming[lane], state->block, static_cast<int>(IOV_DATA_SIZE));
    if (n < 0 && errno == ECOMMTCPNODATA) {
        state->controlReading = false;
        return;
    }
    if (n <= 0 || static_cast<unsigned long>(n) > IOV_DATA_SIZE) {
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("DStore PX receive failed")));
    }
    // Only DATA or EOS can arrive on this SQL lane. Reject even partial
    // headers before START. Transport probes have no SQL lifecycle.
    if (state->qc && pairConfig.workers && lane == wire::BULK && !state->dataFrameLimit)
        ereport(ERROR, (errcode(ERRCODE_PROTOCOL_VIOLATION), errmsg("DStore PX result before START")));
    uint32 skip;
    const bool fed = state->extExchange
        ? extwire::FeedDual(*frame, state->block, static_cast<uint32>(n), lane, !state->qc, state->id,
            pairConfig.workers != 0, skip)
        : frame->Feed(state->block, static_cast<uint32>(n), lane, !state->qc, state->id,
            pairConfig.workers != 0, skip);
    if (!fed) {
        ereport(ERROR, (errcode(ERRCODE_PROTOCOL_VIOLATION),
            errmsg("incompatible or malformed DStore PX frame")));
    }
    if (frame->used >= wire::HEADER && pairConfig.workers) {
        const bool isV1Data = (frame->header[2] == wire::TRIAL_VERSION && frame->header[3] == wire::DATA);
        const bool isExtData = (state->extExchange && frame->header[2] == extwire::EXT_VERSION &&
            frame->header[3] == extwire::EXT_XCHG_DATA);
        if ((isV1Data || isExtData) && frame->length + wire::HEADER > state->dataFrameLimit) {
            ereport(ERROR, (errcode(ERRCODE_PROTOCOL_VIOLATION),
                errmsg("DStore PX DATA exceeds agreed frame size")));
        }
    }
    uint32 count = static_cast<uint32>(n) - skip;
    if (count != 0) {
        if (frame->body == NULL) {
            frame->body = static_cast<uint8*>(MemoryContextAlloc(state->context, frame->length));
        }
        uint32 offset = frame->used - wire::HEADER - count;
        errno_t rc = memcpy_s(frame->body + offset, frame->length - offset, state->block + skip, count);
        securec_check(rc, "", "");
    }
    /* Validate a FAILURE once, before either the receiver or a blocked
     * sender can interpret its SQLSTATE. */
    if (frame->Complete() && frame->header[2] == wire::TRIAL_VERSION && frame->header[3] == wire::FAILURE &&
        (!wire::ValidFailure(frame->body, frame->length) ||
         !pg_verify_mbstr(PG_UTF8, reinterpret_cast<const char*>(frame->body + wire::FAILURE_PREFIX),
             frame->length - wire::FAILURE_PREFIX, true))) {
        ereport(ERROR, (errcode(ERRCODE_PROTOCOL_VIOLATION), errmsg("invalid DStore PX failure frame")));
    }
    state->controlReading = false;
}

static void WaitControlClose(PxCommState* state)
{
    int ret;
    do {
        int flag = 0;
        uint32 remaining = Remaining(state->deadline);
        ret = PxCommWaitPoll(&state->incoming[wire::CONTROL], 1, &flag, Min(remaining, INTERRUPT_CHECK_MS), true);
    } while (ret == 0);
    if (ret != -2) {
        (void)Remaining(state->deadline);
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("DStore PX final drain failed")));
    }
}

/* A peer can withhold quota while sending a control reply. */
static void WaitForQuota(PxCommState* state)
{
    /* A peer can cancel while withholding quota for the bulk lane. Do not
     * lose an ordinary response that raced the sender. */
    PxIncoming* ctrl = &state->frames[wire::CONTROL];
    if (!ctrl->Complete()) {
        ReadBlock(state, wire::CONTROL);
    }
    if (!state->aborting && ctrl->Complete() && ctrl->header[2] == wire::TRIAL_VERSION) {
        if (ctrl->header[3] == wire::FAILURE) {
            const wire::FailureInfo failure(ctrl->body);
            ereport(ERROR, (errcode(failure.Cancelled() ? ERRCODE_QUERY_CANCELED : ERRCODE_DATA_EXCEPTION),
                errmsg("DStore PX peer failed at stage %u (SQLSTATE %s)", failure.stage, failure.sqlstate)));
        }
        if (ctrl->header[3] == wire::CANCEL)
            ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("DStore PX peer aborted the exchange")));
    }
    ResetLatch(&t_thrd.proc->procLatch);
    uint32 delay = Remaining(state->deadline);
    WaitBackend(Min(delay, 2U));
}
} // namespace

void PxCommAccept(PxComm* conn, uint64 execId, uint32 timeoutMs)
{
    Open(conn, execId, timeoutMs, false);
}

bool PxCommAdmit(PxComm* conn, uint64 execId)
{
    if (localSlot < 0 || !IsUnderPostmaster || t_thrd.proc == NULL || conn == NULL ||
        conn->state != NULL || execId == 0) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid DStore PX admission")));
    }
    if (!Managed()) {
        return true;
    }
    PxCommState* state = static_cast<PxCommState*>(palloc0(sizeof(PxCommState)));
    state->id = execId;
    state->qc = true;
    state->request = Register(execId, true);
    conn->state = state;
    bool granted = ObserveMembership(state->request, NULL);
    if (!granted) {
        PxCommClose(conn);
    }
    return granted;
}

bool PxCommPeerDraining(const PxComm* conn, uint64 execId, uint64 root, bool declined)
{
    if (!Managed())
        return false;
    const PxCommState* state = conn ? conn->state : NULL;
    if (!state || !state->qc || !state->request || state->id != execId || (state->deadline != 0) != declined ||
        state->ready || state->aborting || state->dataFrameLimit || localSlot < 0 || localSlot > 1)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX invalid coordinator during drain")));
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
    if (!declined)
        PxTestBound(execId, root, false);
#else
    (void)root;
#endif
    PxCommMembership status = {};
    (void)ObserveMembership(NULL, &status);
    pthread_mutex_lock(&pendingLock);
    const Pending& request = *state->request;
    const bool live = request.id == execId && request.qc && request.registered &&
        !request.revoked && request.generation && membership.generation == status.view.generation;
    // Only a single transition out of the accepted pair is conclusive.
    // An old, skipped, offline, or ambiguous view cannot authorize handoff.
    const bool draining = live && status.view.DrainingAfter(request.generation, 1 - localSlot);
    pthread_mutex_unlock(&pendingLock);
    if (!live)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX admission changed during drain")));
    return draining;
}

void PxCommConnect(PxComm* conn, uint64 execId, uint32 timeoutMs)
{
    if (Managed() && conn != NULL && conn->state == NULL && !PxCommAdmit(conn, execId)) {
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX admission is closed")));
    }
    Open(conn, execId, timeoutMs, true);
}

bool PxCommPlanCache(const PxComm* conn, uint64* qcBoot, uint64* peerBoot)
{
    if (qcBoot == NULL || peerBoot == NULL || qcBoot == peerBoot) {
        return false;
    }
    *qcBoot = *peerBoot = 0;
    const PxCommState* state = conn != NULL ? conn->state : NULL;
    if (state == NULL || !state->ready || pairConfig.boot == 0 || state->peerBoot == 0 ||
        pairConfig.boot == state->peerBoot) {
        return false;
    }
    *qcBoot = state->qc ? pairConfig.boot : state->peerBoot;
    *peerBoot = state->qc ? state->peerBoot : pairConfig.boot;
    return true;
}

/* Use the registration slot rather than a backend SIGUSR1/self-pipe
 * round trip for every 32 KiB handoff. Snapshot only after a failed
 * attempt, while pendingLock still excludes a concurrent queue advance. */
static uint32 SendAllowance(PxCommState* state, SendQueue& queue, uint8 opcode, uint32 block)
{
    wire::SendEvent& event = sendEvents[state->request - requests];
    for (;;) {
        pthread_mutex_lock(&pendingLock);
        uint32 bytes = queue.Acquire(state->request->writer, &event, opcode, block);
        uint32 observed = bytes ? 0 : event.Snapshot();
        pthread_mutex_unlock(&pendingLock);
        if (bytes)
            return bytes;
        uint32 remaining = Remaining(state->deadline);
        int result = event.Wait(observed, Min(remaining, INTERRUPT_CHECK_MS));
        CHECK_FOR_INTERRUPTS();
        if (result && result != EAGAIN && result != EINTR && result != ETIMEDOUT)
            ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR), errmsg("DStore PX sender wait failed (%d)", result)));
        if (result == ETIMEDOUT && !PostmasterIsAlive())
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("postmaster exited during DStore PX exchange")));
    }
}

static void YieldSender(PxCommState* state)
{
    pthread_mutex_lock(&pendingLock);
    DropWriter(state->request);
    pthread_mutex_unlock(&pendingLock);
    state->continuing = false;
}

static void SendFrame(PxComm* conn, uint8 opcode, const void* body, uint32 size, bool more)
{
    PxCommState* state = Active(conn);
    wire::Lane lane = wire::Stream(opcode, state->qc);
    if (lane == wire::LANES || size > wire::Limit(lane, state->qc) || (size != 0 && body == NULL) ||
        (pairConfig.workers != 0 && !wire::TrialLength(opcode, size)) ||
        (state->aborting && opcode != wire::CANCEL && opcode != wire::FAILURE && opcode != wire::CLOSED) ||
        state->seq[lane] == UINT64_MAX) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid outgoing DStore PX frame")));
    }
    if (state->continuing && opcode != wire::DATA)
        YieldSender(state);
    SendQueue& queue = sendQueues[state->shifts[lane]];
    /* Separate from the receive buffer: quota waits may poll the other lane. */
    uint8* first = state->block + IOV_DATA_SIZE;
    const uint32 firstSize = Min(size + wire::HEADER, static_cast<uint32>(IOV_DATA_SIZE));
    wire::Encode(first, opcode, size, state->id, state->seq[lane]);
    const uint8* bytes = static_cast<const uint8*>(body);
    if (firstSize > wire::HEADER) {
        errno_t rc = memcpy_s(first + wire::HEADER, IOV_DATA_SIZE - wire::HEADER, bytes, firstSize - wire::HEADER);
        securec_check(rc, "", "");
    }
    /* An interrupted CONTROL write cannot be restarted with a new frame. */
    state->controlWriting = lane == wire::CONTROL;
    if (opcode == wire::CLOSED && !state->qc && state->request != NULL) {
        /* Disarm BULK-close SIGINT before transmitting CLOSED and calling
         * WaitControlClose(state) so QC's subsequent BULK close after
         * receiving CLOSED cannot send a stale SIGINT while the worker
         * finishes CommitTransactionCommand(). */
        pthread_mutex_lock(&pendingLock);
        state->request->pid = 0;
        state->request->query = 0;
        pthread_mutex_unlock(&pendingLock);
    }
    uint32 sent = 0;
    while (sent < wire::HEADER + size) {
        const uint8* ptr;
        uint32 amount;
        if (sent < firstSize) {
            ptr = first + sent;
            amount = firstSize - sent;
        } else {
            ptr = bytes + (sent - wire::HEADER);
            amount = Min(wire::HEADER + size - sent, static_cast<uint32>(IOV_DATA_SIZE));
        }
        amount = SendAllowance(state, queue, opcode, amount);
        int n = gs_send(&state->outgoing[lane], reinterpret_cast<char*>(const_cast<uint8*>(ptr)),
                        static_cast<int>(amount), Seconds(state->deadline), false);
        int cause = errno;
        uint32 actual = n > 0 && static_cast<uint32>(n) <= amount ? static_cast<uint32>(n) : 0;
        pthread_mutex_lock(&pendingLock);
        wire::SendEvent* next = queue.Finish(actual, more || sent + actual < wire::HEADER + size);
        pthread_mutex_unlock(&pendingLock);
        /* Static event lifetime allows waking outside the queue lock.
         * An intervening close or reuse only causes a harmless recheck. */
        if (next)
            next->Notify();
        if (n == -2 || n == 0) {
            WaitForQuota(state);
            continue;
        }
        if (!actual) {
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                errmsg("DStore PX send failed opcode=%u sent=%u attempted=%u rc=%d cause=%d",
                    (unsigned)opcode, sent, amount, n, cause)));
        }
        sent += actual;
    }
    state->continuing = more;
    ++state->seq[lane];
    state->controlWriting = false;
    if (pairConfig.workers && opcode == wire::START)
        state->dataFrameLimit = static_cast<uint32>(wire::Get(bytes + 12, 4));
    if (opcode == wire::CLOSED) {
        state->ready = false;
        /* gs_send means submitted, not dequeued. A producer-side close now
         * could discard the peer's unread CLOSED block. Keep both outgoing
         * streams alive until QC retires its control sender after consuming
         * that block. Only QC uses the actual CLOSED frame as a receipt. */
        WaitControlClose(state);
    }
}

void PxCommSend(PxComm* conn, uint8 opcode, const void* body, uint32 size)
{
    SendFrame(conn, opcode, body, size, false);
}

void PxCommSendData(PxComm* conn, const void* body, uint32 size, bool more)
{
    SendFrame(conn, wire::DATA, body, size, more);
}

void PxCommEnableExtExchange(PxComm* conn, uint32 frameLimit)
{
    PxCommState* state = Active(conn);
    if (state->aborting || frameLimit < wire::MIN_FRAME || frameLimit > wire::BLOCK_LIMIT ||
        (frameLimit & (frameLimit - 1)) != 0 ||
        (state->dataFrameLimit != 0 && state->dataFrameLimit != frameLimit)) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("invalid DStore PX extended exchange parameters")));
    }
    state->dataFrameLimit = frameLimit;
    state->extExchange = true;
}

void PxCommSendExt(PxComm* conn, uint8 extOp, const void* body, uint32 size, bool more)
{
    PxCommState* state = Active(conn);
    if (!state->extExchange) {
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("DStore PX extended exchange is not enabled")));
    }
    const wire::Lane lane = extwire::ExtStream(extOp);
    if (lane == wire::LANES || state->aborting || size > extwire::ExtLimit(lane) ||
        (size != 0 && body == NULL) ||
        (pairConfig.workers != 0 && !extwire::ExtTrialLength(extOp, size)) ||
        (extOp == extwire::EXT_XCHG_DATA && state->dataFrameLimit &&
            wire::HEADER + size > state->dataFrameLimit) ||
        state->seq[lane] == UINT64_MAX) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("invalid outgoing extended DStore PX frame")));
    }
    if (state->continuing && extOp != extwire::EXT_XCHG_DATA)
        YieldSender(state);
    SendQueue& queue = sendQueues[state->shifts[lane]];
    /* Map extended opcodes onto v1 SendQueue priority classes without touching frozen dstore_px_flow.h. */
    const uint8 schedOp = (lane == wire::BULK) ? static_cast<uint8>(wire::DATA) : static_cast<uint8>(wire::CREDIT);
    uint8* first = state->block + IOV_DATA_SIZE;
    const uint32 firstSize = Min(size + wire::HEADER, static_cast<uint32>(IOV_DATA_SIZE));
    extwire::EncodeExtHeader(first, extOp, size, state->id, state->seq[lane]);
    const uint8* bytes = static_cast<const uint8*>(body);
    if (firstSize > wire::HEADER) {
        errno_t rc = memcpy_s(first + wire::HEADER, IOV_DATA_SIZE - wire::HEADER, bytes, firstSize - wire::HEADER);
        securec_check(rc, "", "");
    }
    state->controlWriting = (lane == wire::CONTROL);
    uint32 sent = 0;
    while (sent < wire::HEADER + size) {
        const uint8* ptr;
        uint32 amount;
        if (sent < firstSize) {
            ptr = first + sent;
            amount = firstSize - sent;
        } else {
            ptr = bytes + (sent - wire::HEADER);
            amount = Min(wire::HEADER + size - sent, static_cast<uint32>(IOV_DATA_SIZE));
        }
        amount = SendAllowance(state, queue, schedOp, amount);
        int n = gs_send(&state->outgoing[lane], reinterpret_cast<char*>(const_cast<uint8*>(ptr)),
                        static_cast<int>(amount), Seconds(state->deadline), false);
        int cause = errno;
        uint32 actual = n > 0 && static_cast<uint32>(n) <= amount ? static_cast<uint32>(n) : 0;
        pthread_mutex_lock(&pendingLock);
        wire::SendEvent* next = queue.Finish(actual, more || sent + actual < wire::HEADER + size);
        pthread_mutex_unlock(&pendingLock);
        if (next)
            next->Notify();
        if (n == -2 || n == 0) {
            WaitForQuota(state);
            continue;
        }
        if (!actual) {
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                errmsg("DStore PX extended send failed extOp=%u sent=%u attempted=%u rc=%d cause=%d",
                    (unsigned)extOp, sent, amount, n, cause)));
        }
        sent += actual;
    }
    state->continuing = more && (extOp == extwire::EXT_XCHG_DATA);
    ++state->seq[lane];
    state->controlWriting = false;
}

bool PxCommBeginAbort(PxComm* conn, uint64 execId, uint32 timeoutMs)
{
    PxCommState* state = conn ? conn->state : NULL;
    if (!state || !execId || !timeoutMs || state->id != execId || !state->ready || state->aborting ||
        state->controlWriting || state->controlReading) {
        return false;
    }
    /* No new exchange, no renewed lease, no extension after expiry. Keep
     * normal interrupt checks and postmaster-death handling during cleanup. */
    state->aborting = true;
    /* ERROR can interrupt either a queue wait or an outstanding gs_send. */
    YieldSender(state);
    if (!state->qc) {
        /* Already unwinding. A later BULK close must not interrupt the
         * receipt exchange or the next fragment on this receiver. */
        pthread_mutex_lock(&pendingLock);
        state->request->pid = 0;
        state->request->query = 0;
        pthread_mutex_unlock(&pendingLock);
    }
    uint64 now = ClockMillis();
    state->deadline = Min(state->deadline, now + Min(timeoutMs, 250U));
    return now < state->deadline;
}

static bool ReceiveFrame(PxComm* conn, uint8* opcode, void* buf, uint32 capacity, uint32* size,
    bool controlOnly, bool wait, bool* declined = nullptr)
{
    PxCommState* state = Active(conn);
    if (declined)
        *declined = false;
    if (opcode == NULL || size == NULL || (capacity != 0 && buf == NULL) || (!controlOnly && state->aborting)) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid DStore PX receive buffer")));
    }
    if (state->continuing)
        YieldSender(state);
    const int lanes = controlOnly ? 1 : wire::LANES;
    bool attempted = false;
    for (;;) {
        (void)Remaining(state->deadline);
        for (int i = 0; i < lanes; ++i) {
            PxIncoming* frame = &state->frames[i];
            if (!frame->Complete()) {
                continue;
            }
            if (frame->header[2] != wire::TRIAL_VERSION) {
                /* During abort control drain, discard any in-flight 0x83 control
                 * frame queued ahead of terminal CANCEL or CLOSED(1). */
                if (state->extExchange && controlOnly && state->aborting &&
                    frame->header[2] == extwire::EXT_VERSION &&
                    (frame->header[3] == extwire::EXT_XCHG_CREDIT ||
                     frame->header[3] == extwire::EXT_STREAM_READY ||
                     frame->header[3] == extwire::EXT_STREAM_STOP ||
                     frame->header[3] == extwire::EXT_STREAM_ERROR)) {
                    pfree_ext(frame->body);
                    ++frame->seq;
                    frame->used = 0;
                    frame->length = 0;
                    continue;
                }
                ereport(ERROR, (errcode(ERRCODE_PROTOCOL_VIOLATION),
                    errmsg("unexpected extended DStore PX frame on v1 receive")));
            }
            if (frame->header[3] == wire::PREPARE && Managed()) {
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
                if (declined)
                    PxTestBound(state->id, state->request->generation, true);
#endif
                if (!ObserveMembership(state->request, NULL, declined) && !(declined && *declined))
                    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("DStore PX PREPARE rejected by current membership")));
            }
            if (frame->length > capacity) {
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("DStore PX receive buffer too small")));
            }
#ifdef DSTORE_PX_TEST_WIRE_FAULTS
            if (!controlOnly) {
                auto action = PxTestReceiveBody(state, frame);
                if (action == PxTestDelivery::Skip) {
                    pfree_ext(frame->body);
                    ++frame->seq;
                    frame->used = frame->length = 0;
                    continue;
                }
                if (action == PxTestDelivery::Repeat) {
                    errno_t rc = memcpy_s(buf, capacity, frame->body, frame->length);
                    securec_check(rc, "", "");
                    *opcode = frame->header[3];
                    *size = frame->length;
                    return true; // retain one local copy for the next read
                }
            }
#endif
            if (frame->length > 0) {
                errno_t rc = memcpy_s(buf, capacity, frame->body, frame->length);
                securec_check(rc, "", "");
                pfree_ext(frame->body);
            }
            *opcode = frame->header[3];
            *size = frame->length;
            if (*opcode == wire::CLOSED) {
                state->ready = false;
                /* Release our producer first. Do not retire the consumer
                 * until the peer has completed its final gs_send, including
                 * the producer mailbox version check after the OS write. */
                gs_close_gsocket(&state->outgoing[wire::CONTROL]);
                WaitControlClose(state);
            }
            ++frame->seq;
            frame->used = 0;
            frame->length = 0;
            return true;
        }

        if (!wait) {
            if (attempted) {
                return false;
            }
            attempted = true;
            ReadBlock(state, wire::CONTROL);
            continue;
        }
        int ready[wire::LANES] = {};
        uint32 remaining = Remaining(state->deadline);
        int n = PxCommWaitPoll(state->incoming, lanes, ready, Min(remaining, INTERRUPT_CHECK_MS), false);
        if (n < 0) {
            (void)Remaining(state->deadline);
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("DStore PX peer closed or poll failed")));
        }
        if (n == 0 && controlOnly && state->qc && state->aborting &&
            state->outgoing[wire::BULK].type == GSOCK_PRODUCER) {
            /* CANCEL is already on CONTROL. A participant waiting for a
             * relation lock cannot poll that lane. After one poll interval,
             * retire only the now-unused PREPARE producer. Its versioned
             * close wakes that exact worker while CONTROL stays usable.
             * A close on its own never counts as an acknowledgement. */
            gs_close_gsocket(&state->outgoing[wire::BULK]);
        }
        if (n > 0) {
            for (int i = 0; i < lanes; ++i) {
                if (ready[i] == WAIT_POLL_FLAG_GOT) {
                    ReadBlock(state, static_cast<wire::Lane>(i));
                    break;
                }
            }
        }
    }
}

void PxCommReceive(PxComm* conn, uint8* opcode, void* buf, uint32 capacity, uint32* size, bool* declined)
{
    (void)ReceiveFrame(conn, opcode, buf, capacity, size, false, true, declined);
}

bool PxCommReceiveControl(PxComm* conn, uint8* opcode, void* buf, uint32 capacity, uint32* size, bool wait)
{
    return ReceiveFrame(conn, opcode, buf, capacity, size, true, wait);
}

bool PxCommTryReceiveAny(PxComm* conn, uint8* version, uint8* opcode, void* buf, uint32 capacity,
    uint32* size, uint32 waitMs)
{
    PxCommState* state = Active(conn);
    if (version == NULL || opcode == NULL || size == NULL ||
        (capacity != 0 && buf == NULL) || state->aborting) {
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
            errmsg("invalid DStore PX receive buffer")));
    }
    if (state->continuing)
        YieldSender(state);
    (void)Remaining(state->deadline);
    const uint64 now0 = ClockMillis();
    const uint64 stopAt = Min(state->deadline, now0 + static_cast<uint64>(waitMs));

    auto deliverReady = [&]() -> bool {
        /* Strictly prioritize CONTROL (0) over BULK (1). */
        for (int i = 0; i < wire::LANES; ++i) {
            PxIncoming* frame = &state->frames[i];
            if (!frame->Complete())
                continue;
            if (frame->length > capacity) {
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    errmsg("DStore PX receive buffer too small")));
            }
            if (frame->length > 0) {
                errno_t rc = memcpy_s(buf, capacity, frame->body, frame->length);
                securec_check(rc, "", "");
                pfree_ext(frame->body);
            }
            *version = frame->header[2];
            *opcode = frame->header[3];
            *size = frame->length;
            if (*version == wire::TRIAL_VERSION && *opcode == wire::CLOSED) {
                state->ready = false;
                gs_close_gsocket(&state->outgoing[wire::CONTROL]);
                WaitControlClose(state);
            }
            ++frame->seq;
            frame->used = 0;
            frame->length = 0;
            return true;
        }
        return false;
    };

    for (;;) {
        if (deliverReady())
            return true;
        /* Drain any already-queued non-blocking blocks, prioritizing CONTROL. */
        for (int i = 0; i < wire::LANES; ++i) {
            PxIncoming* frame = &state->frames[i];
            while (!frame->Complete()) {
                const uint32 before = frame->used;
                ReadBlock(state, static_cast<wire::Lane>(i));
                if (frame->used == before)
                    break;
            }
            if (frame->Complete())
                break;
        }
        if (deliverReady())
            return true;

        (void)Remaining(state->deadline);
        if (waitMs == 0)
            return false;
        const uint64 now = ClockMillis();
        if (now >= stopAt)
            return false;
        const uint32 slice = Min(static_cast<uint32>(stopAt - now), INTERRUPT_CHECK_MS);
        int ready[wire::LANES] = {};
        /* Never pass slice == 0 to PxCommWaitPoll (GsWaitPoll falls back to 1s gs_poll). */
        int n = PxCommWaitPoll(state->incoming, wire::LANES, ready, Max(slice, 1U), false);
        if (n < 0) {
            (void)Remaining(state->deadline);
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                errmsg("DStore PX peer closed or poll failed")));
        }
        if (n > 0) {
            for (int i = 0; i < wire::LANES; ++i) {
                if (ready[i] == WAIT_POLL_FLAG_GOT) {
                    ReadBlock(state, static_cast<wire::Lane>(i));
                    break;
                }
            }
        }
    }
}

void PxCommClose(PxComm* conn)
{
    if (conn == NULL || conn->state == NULL) {
        return;
    }
    PxCommState* state = conn->state;
    conn->state = NULL;
    Pending* req = state->request;
    const uint64 execId = state->id;
    PxCommMembership after = {};
    if (req != NULL) {
        pthread_mutex_lock(&pendingLock);
        DropWriter(req);
        for (int i = 0; i < wire::LANES; ++i) {
            if (req->sockets[i].type != GSOCK_INVALID) {
                state->incoming[i] = req->sockets[i];
            }
        }
        if (req->queuedAt != 0) {
            --admitted;
        }
        if (req->qc && req->id != 0) {
            retiredQcIds[retiredQcCursor++ % RETIRED_QC_IDS] = req->id;
        }
        *req = Pending{};
        CountRequests(after, NULL);
        pthread_mutex_unlock(&pendingLock);
    }
    /* Closing a logical stream must never invalidate the shared physical pair. */
    for (int i = 0; i < wire::LANES; ++i) {
        gs_close_gsocket(&state->incoming[i]);
        gs_close_gsocket(&state->outgoing[i]);
        pfree_ext(state->frames[i].body);
    }
    pfree_ext(state->block);
    pfree(state);
    if (req && !t_thrd.proc_cxt.proc_exit_inprogress) {
        ereport(DEBUG1, (errmodule(MOD_EXECUTOR),
            errmsg("DStore PX retired exec=%lu active=%u pending=%u senders=%u", execId,
                after.coordinators + after.participants, after.pending, static_cast<unsigned>(after.senders))));
    }
}

namespace {
/* Close outside pendingLock. A worker can fail before Open takes ownership
 * (including palloc failure), or exit with unclaimed requests in the FIFO. */
static void ReleaseClaim(Receiver* worker, bool exiting)
{
    PxCommClose(&worker->conn);
    Pending dropped[MAX_REQUESTS / 2];
    int count = 0;
    pthread_mutex_lock(&pendingLock);
    if (worker->claim != NULL) {
        dropped[count++] = *worker->claim;
        *worker->claim = Pending{};
        worker->claim = NULL;
        --admitted;
    }
    if (exiting && worker->latch != NULL) {
        worker->latch = NULL;
        worker->idle = false;
        --online;
        if (online == 0) {
            for (Pending& req : requests) {
                if (req.order != 0) {
                    dropped[count++] = req;
                    req = Pending{};
                    --admitted;
                }
            }
        } else if (OldestQueued() != NULL) {
            WakeReceiver();
        }
    }
    pthread_mutex_unlock(&pendingLock);
    for (int i = 0; i < count; ++i) {
        for (gsocket& sock : dropped[i].sockets) {
            gs_close_gsocket(&sock);
        }
    }
}

static void StopWorker(int code, Datum arg)
{
    ReleaseClaim(&pool[DatumGetInt32(arg)], true);
}

static bool AwaitRequest(Receiver* worker)
{
    while (g_instance.status == NoShutdown && g_instance.demotion == NoDemote && pmState == PM_RUN) {
        ResetLatch(&t_thrd.proc->procLatch);
        CHECK_FOR_INTERRUPTS();
        pthread_mutex_lock(&pendingLock);
        worker->claim = OldestQueued();
        worker->idle = worker->claim == NULL;
        if (worker->claim != NULL) {
            worker->claim->order = 0;
            worker->claim->latch = worker->latch;
        }
        pthread_mutex_unlock(&pendingLock);
        if (worker->claim != NULL) {
            return true;
        }
        WaitBackend(1000);
    }
    return false;
}

static void RunRequest(Receiver* worker)
{
    PxComm& workerConn = worker->conn;
    const uint64 execId = worker->claim->id;
    int statementTimeout = u_sess->attr.attr_common.StatementTimeout;
    uint32 timeout = statementTimeout > 0 ? Min(static_cast<uint32>(statementTimeout), WORKER_TIMEOUT_MS) :
        WORKER_TIMEOUT_MS;
    Open(&workerConn, execId, timeout, false, worker);
    SetCurrentStatementStartTimestamp();
    if (!enable_sig_alarm(Remaining(workerConn.state->deadline), true)) {
        ereport(ERROR, (errmsg("could not set DStore PX worker timeout")));
    }
    u_sess->debug_query_id = generate_unique_id64(&gt_queryId);
    pgstat_report_queryid(u_sess->debug_query_id);
    pgstat_report_activity(STATE_RUNNING, "DStore PX fragment");
    Pending* request = workerConn.state->request;
    pthread_mutex_lock(&pendingLock);
    request->pid = t_thrd.proc_cxt.MyProcPid;
    request->query = u_sess->debug_query_id;
    request->bulk = workerConn.state->incoming[wire::BULK];
    pthread_mutex_unlock(&pendingLock);
    if (!Alive(request->bulk)) {
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("DStore PX coordinator disconnected")));
    }
    StartTransactionCommand();
    u_sess->attr.attr_common.XactReadOnly = true;
    PushActiveSnapshot(GetTransactionSnapshot());
    PxExecuteRemoteFragment(&workerConn, execId);
    PopActiveSnapshot();
    CommitTransactionCommand();
    (void)disable_sig_alarm(true);
    /* Reset query identity before clearing QueryCancelPending so no late
     * interrupt from this fragment can match or leak into the next request. */
    u_sess->debug_query_id = 0;
    __atomic_signal_fence(__ATOMIC_SEQ_CST);
    t_thrd.int_cxt.QueryCancelPending = false;
    pgstat_report_queryid(0);
    PxCommClose(&workerConn);
}

/* Generic BGWORKER ignores SIGUSR1. The resident receiver, like the WAL
 * writer, needs the self-pipe wakeup when SetLatch races entry to poll. */
static void WorkerLatchSignal(SIGNAL_ARGS)
{
    int saved = errno;
    latch_sigusr1_handler();
    errno = saved;
}

/* The BGWORKER framework has already initialized the designated database and
 * session user. Never select either using fields supplied by the peer. */
static void WorkerMain(const BgWorkerContext* context)
{
    MemoryContext idle = CurrentMemoryContext;
    MemoryContext task = AllocSetContextCreate(idle, "DStore PX request", ALLOCSET_DEFAULT_MINSIZE,
        ALLOCSET_DEFAULT_INITSIZE, ALLOCSET_DEFAULT_MAXSIZE);
    /* BGWORKER has no frontend MessageContext or diagnostic masking
     * context. The SQL executor and SPI error callbacks require both. */
    t_thrd.mem_cxt.msg_mem_cxt = task;
    t_thrd.mem_cxt.mask_password_mem_cxt = AllocSetContextCreate(t_thrd.top_mem_cxt, "MaskPasswordCtx",
        ALLOCSET_DEFAULT_MINSIZE, ALLOCSET_DEFAULT_INITSIZE, ALLOCSET_DEFAULT_MAXSIZE);
    int index = *static_cast<int*>(context->bgshared);
    Receiver* worker = &pool[index];
    on_shmem_exit(StopWorker, Int32GetDatum(index));
    (void)gspqsignal(SIGINT, StatementCancelHandler);
    (void)gspqsignal(SIGUSR1, WorkerLatchSignal);
    pgstat_report_appname("DStore PX receiver");
    pthread_mutex_lock(&pendingLock);
    worker->latch = &t_thrd.proc->procLatch;
    ++online;
    pthread_mutex_unlock(&pendingLock);
    ereport(LOG, (errmsg("DStore PX receiver ready on slot %d, worker %d, capacity %d",
        localSlot, index, pairConfig.capacity)));
    for (;;) {
        u_sess->debug_query_id = 0;
        __atomic_signal_fence(__ATOMIC_SEQ_CST);
        t_thrd.int_cxt.QueryCancelPending = false;
        pgstat_report_queryid(0);
        pgstat_report_activity(STATE_IDLE, NULL);
        PG_TRY();
        {
            if (!AwaitRequest(worker)) {
                PG_TRY_RETURN();
            }
            MemoryContextSwitchTo(task);
            RunRequest(worker);
        }
        PG_CATCH();
        {
            HOLD_INTERRUPTS();
            u_sess->debug_query_id = 0;
            __atomic_signal_fence(__ATOMIC_SEQ_CST);
            t_thrd.int_cxt.QueryCancelPending = false;
            (void)disable_sig_alarm(true);
            t_thrd.int_cxt.QueryCancelPending = false;
            t_thrd.storage_cxt.timeIsPausing = false;
            t_thrd.storage_cxt.restimems = -1;
            MemoryContextSwitchTo(idle);
            EmitErrorReport();
            ReleaseClaim(worker, false);
            AbortCurrentTransaction();
            FlushErrorState();

            /* PG_TRY uses sigsetjmp(..., 0). Cancelling a heavyweight
             * lock wait can longjmp out of the signal handler with SIGUSR2
             * still blocked. Restore both masks before rejoining the pool,
             * as for an autovacuum worker recovering from an ERROR. */
            gs_signal_setmask(&t_thrd.libpq_cxt.UnBlockSig, NULL);
            (void)gs_signal_unblock_sigusr2();
            RESUME_INTERRUPTS();
        }
        PG_END_TRY();
        MemoryContextSwitchTo(idle);
        MemoryContextResetAndDeleteChildren(task);
    }
}
} // namespace

void PxCommStartWorker()
{
    /* PM_RUN is revisited every loop. A startup failure must never fall
     * back to a more privileged identity. */
    static bool started = false;
    if (started || pairConfig.database[0] == '\0') {
        return;
    }
    for (int i = 0; i < pairConfig.workers; ++i) {
        MemoryContext old = MemoryContextSwitchTo(INSTANCE_GET_MEM_CXT_GROUP(MEMORY_CONTEXT_STORAGE));
        BgWorkerContext* context = static_cast<BgWorkerContext*>(palloc0(sizeof(BgWorkerContext)));
        context->databaseName = pstrdup(pairConfig.database);
        context->userName = pstrdup(pairConfig.user);
        context->flag = BGWORKER_FLAG_INDIVIDUAL_THREAD;
        context->main_entry = WorkerMain;
        context->bgshared = palloc(sizeof(int));
        *static_cast<int*>(context->bgshared) = i;
        MemoryContextSwitchTo(old);
        if (!RegisterBackgroundWorker(context, BGWORKER_FLAG_INDIVIDUAL_THREAD)) {
            pfree(context->databaseName);
            pfree(context->userName);
            pfree(context->bgshared);
            pfree(context);
            ereport(FATAL, (errmsg("could not register DStore PX receiver")));
        }
    }
    if (DstorePxStartLocalPool != NULL) {
        DstorePxStartLocalPool(pairConfig.database, pairConfig.user);
    }
    started = true;
}
#endif
