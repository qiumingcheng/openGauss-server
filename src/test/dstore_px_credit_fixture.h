/* SPDX-License-Identifier: MulanPSL-2.0
 * Disposable-pair instrumentation only. Hold the first merged batch before
 * QC returns credit. The producer reports from the actual credit wait loop,
 * without changing the wire, credit accounting, or cancellation handler. */
static void PxTestCredit(const Run* run, uint32 nextBytes)
{
    const char* enabled = getenv("OG_DSTORE_PX_TEST_WIRE");
    if (!enabled || strcmp(enabled, "1") || access("/bench/disposable-test-only", F_OK))
        return;
    char gate[128];
    int rc = snprintf_s(gate, sizeof(gate), sizeof(gate) - 1,
        "/bench/nodes/px-credit-%lu.wait", run->grant.execution);
    securec_check_ss(rc, "", "");
    if (access(gate, F_OK))
        return;
    const Wire::Flow& flow = run->flow;
    char path[160], proof[160];
    rc = snprintf_s(path, sizeof(path), sizeof(path) - 1, "%s.%s", gate, nextBytes ? "blocked" : "merged");
    securec_check_ss(rc, "", "");
    const int size = snprintf_s(proof, sizeof(proof), sizeof(proof) - 1, "%lu %d %lu %lu %lu %u %u %u\n",
        run->grant.execution, PxCommSlot(), flow.batches, flow.bytes, flow.consumed,
        flow.Window(), flow.FrameLimit(), nextBytes);
    securec_check_ss(size, "", "");
    int fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    Require(fd >= 0, "credit test receipt");
    ssize_t n = write(fd, proof, size);
    Require(!close(fd) && n == size, "credit test marker");
    if (nextBytes)
        return;
    TimestampTz start = GetCurrentTimestamp();
    while (!access(gate, F_OK)) {
        CHECK_FOR_INTERRUPTS();
        Require(!TimestampDifferenceExceeds(start, GetCurrentTimestamp(), 5000), "credit test timeout");
        pg_usleep(1000L);
    }
}

/* Hold the participant at a named lifecycle stage (attach/scan/confirm) on
 * a disposable pair so M-08 tests can terminate QC and inspect live DSS
 * ledger state without guessing timing or exposing any bearer nonce. */
static void PxTestRemoteStage(const Run* run, const char* stage)
{
    const char* enabled = getenv("OG_DSTORE_PX_TEST_WIRE");
    if (!enabled || strcmp(enabled, "1") || access("/bench/disposable-test-only", F_OK) || !t_thrd.proc_cxt.DataDir)
        return;
    char waitPath[MAXPGPATH], boundPath[MAXPGPATH], line[128];
    int rc = snprintf_s(waitPath, sizeof(waitPath), sizeof(waitPath) - 1,
        "%s/px_remote_%s.wait", t_thrd.proc_cxt.DataDir, stage);
    securec_check_ss(rc, "", "");
    if (access(waitPath, F_OK) != 0)
        return;
    rc = snprintf_s(boundPath, sizeof(boundPath), sizeof(boundPath) - 1,
        "%s/px_remote_%s.bound", t_thrd.proc_cxt.DataDir, stage);
    securec_check_ss(rc, "", "");
    int len = snprintf_s(line, sizeof(line), sizeof(line) - 1, "%lu %lu %lu %lu\n",
        run->grant.execution, run->grant.slot, run->grant.root.generation, run->scanned);
    securec_check_ss(len, "", "");
    int fd = open(boundPath, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    Require(fd >= 0, "remote stage test receipt");
    ssize_t written = write(fd, line, len);
    Require(!close(fd) && written == len, "remote stage test marker");
    TimestampTz start = GetCurrentTimestamp();
    while (!access(waitPath, F_OK)) {
        if (t_thrd.int_cxt.ProcDiePending)
            CHECK_FOR_INTERRUPTS();
        Require(!TimestampDifferenceExceeds(start, GetCurrentTimestamp(), 15000), "remote stage test timeout");
        pg_usleep(1000L);
    }
    Require(errno == ENOENT, "remote stage test wait");
    CHECK_FOR_INTERRUPTS();
}

/* Disposable-pair test hook only: overwrite the outgoing PREPARE wire frame's
 * memberEpoch word with a real earlier CMS epoch (while keeping QC's local
 * grant intact for clean release) to prove live peer worker rejection. */
static void PxTestStaleEpoch(Run* run)
{
    const char* enabled = getenv("OG_DSTORE_PX_TEST_WIRE");
    if (!enabled || strcmp(enabled, "1") || access("/bench/disposable-test-only", F_OK))
        return;
    char path[128];
    int rc = snprintf_s(path, sizeof(path), sizeof(path) - 1,
        "/bench/nodes/px-test-%lu-stale_epoch", run->grant.execution);
    securec_check_ss(rc, "", "");
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0)
        return;
    char buf[64] = {};
    ssize_t n = read(fd, buf, sizeof(buf) - 1);
    (void)close(fd);
    (void)unlink(path);
    Require(n > 0, "stale epoch test marker");
    char* end = nullptr;
    unsigned long long epoch = strtoull(buf, &end, 10);
    Require(end != buf && epoch > 0, "stale epoch test value");
    Wire::Put(run->frame + 16 + 3 * 8, static_cast<uint64_t>(epoch), 8);
    ereport(DEBUG1, (errmodule(MOD_EXECUTOR),
        errmsg("DStore PX test stale_epoch exec=%lu epoch=%llu", run->grant.execution, epoch)));
}
