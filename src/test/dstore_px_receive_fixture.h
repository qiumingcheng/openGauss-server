/* SPDX-License-Identifier: MulanPSL-2.0
 * Private V3 test build only. Model delivery to the QC after decoding an
 * ordinary frame. Do not change the sender, libcomm or network data. */
enum class PxTestDelivery { Pass, Skip, Repeat };

static PxTestDelivery PxTestReceiveBody(PxCommState* state, PxIncoming* frame)
{
    const char* test = getenv("OG_DSTORE_PX_TEST_WIRE");
    if (!state->qc || state->aborting || state->testConsumed || !test || strcmp(test, "1") ||
        access("/bench/disposable-test-only", F_OK))
        return PxTestDelivery::Pass;

    struct Scenario {
        const char* name;
        uint8 op;
        PxTestDelivery delivery;
    };
    const Scenario cases[] = {{"ready_lanes", wire::READY, PxTestDelivery::Pass},
        {"drop_ready", wire::READY, PxTestDelivery::Skip},
        {"missing_batch", wire::DATA, PxTestDelivery::Skip}, {"repeat_batch", wire::DATA, PxTestDelivery::Repeat},
        {"incomplete_eos", wire::EOS, PxTestDelivery::Pass}, {"closed_rows", wire::CLOSED, PxTestDelivery::Pass}};
    for (const Scenario& item : cases) {
        if (item.op != frame->header[3])
            continue;
        char path[128];
        int rc = snprintf_s(path, sizeof(path), sizeof(path)-1, "/bench/nodes/px-test-%lu-%s", state->id, item.name);
        securec_check_ss(rc, "", "");
        if (access(path, F_OK))
            continue;
        state->testConsumed = true;
        ereport(DEBUG1, (errmodule(MOD_EXECUTOR),
            errmsg("DStore PX test delivery exec=%lu case=%s", state->id, item.name)));
        if (item.op == wire::READY && frame->length >= 16)
            wire::Put(frame->body + 8, 0, 8);
        else if (item.op == wire::EOS && frame->length >= 29)
            frame->body[28] = 0;
        else if (item.op == wire::CLOSED && frame->length == wire::CLOSED_BYTES)
            wire::Put(frame->body + 9, 0, 8);
        return item.delivery;
    }
    return PxTestDelivery::Pass;
}

/* Pause either the QC before connect (root generation), or the participant
 * after receiving PREPARE but before registration (roster generation). */
static void PxTestBound(uint64 execution, uint64 generation, bool participant)
{
    const char* test = getenv("OG_DSTORE_PX_TEST_WIRE");
    if (!test || strcmp(test, "1") || access("/bench/disposable-test-only", F_OK))
        return;
    char waitPath[MAXPGPATH], boundPath[MAXPGPATH];
    int rc = snprintf_s(waitPath, sizeof(waitPath), sizeof(waitPath) - 1,
        participant ? "%s/px_prepare.wait" : "%s/px_handoff.wait", t_thrd.proc_cxt.DataDir);
    securec_check_ss(rc, "", "");
    if (access(waitPath, F_OK) != 0)
        return;
    rc = snprintf_s(boundPath, sizeof(boundPath), sizeof(boundPath) - 1,
        participant ? "%s/px_prepare.bound" : "%s/px_handoff.bound", t_thrd.proc_cxt.DataDir);
    securec_check_ss(rc, "", "");
    char line[80];
    int len = snprintf_s(line, sizeof(line), sizeof(line) - 1, "%lu %lu\n", execution, generation);
    securec_check_ss(len, "", "");
    int fd = open(boundPath, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        ereport(ERROR, (errmsg("DStore PX test BOUND receipt already present or unavailable")));
    ssize_t written = write(fd, line, len);
    if (close(fd) || written != len)
        ereport(ERROR, (errmsg("DStore PX test BOUND receipt failed")));
    TimestampTz start = GetCurrentTimestamp();
    while (!access(waitPath, F_OK)) {
        CHECK_FOR_INTERRUPTS();
        if (TimestampDifferenceExceeds(start, GetCurrentTimestamp(), 5000))
            ereport(ERROR, (errmsg("DStore PX test BOUND wait expired")));
        pg_usleep(1000L);
    }
    if (errno != ENOENT)
        ereport(ERROR, (errmsg("DStore PX test BOUND wait failed")));
    if (participant)
        return;
    // Dedicated regression only. Exercise this session's normal backend
    // exit callbacks with local readers attached and no remote dispatch.
    char exitPath[MAXPGPATH];
    rc = snprintf_s(exitPath, sizeof(exitPath), sizeof(exitPath) - 1,
        "%s/px_owner_exit.test", t_thrd.proc_cxt.DataDir);
    securec_check_ss(rc, "", "");
    if (access(exitPath, F_OK) == 0)
        ereport(FATAL, (errcode(ERRCODE_ADMIN_SHUTDOWN),
            errmsg("DStore PX test owner exit at BOUND")));
}
