/* SPDX-License-Identifier: MulanPSL-2.0 */
#ifndef DSTORE_PX_COMM_H
#define DSTORE_PX_COMM_H

#ifdef OG_DSTORE_MULTIWRITE_V3
#include "libcomm/libcomm.h"
#include "libcomm/dstore_px_membership.h"

/*
 * Each connection belongs to one authenticated backend. Initialize to {} and
 * call PxCommClose both on success and from PG_CATCH, before resetting the
 * owning memory context. I/O errors, cancellation and deadline expiry raise
 * ERROR. The timeout is for the entire exchange, including rendezvous.
 */
struct PxCommState;
struct PxComm {
    PxCommState* state;
};

/* Optional two-node admission. Call before acquiring a DStore statement
 * root. Only false permits choosing the original local path. A successful
 * admission belongs to conn until PxCommClose, including error exits. */
extern uint64 PxCommNextExecId();
extern bool PxCommAdmit(PxComm* conn, uint64 execId);
/* Before connect, or after the first reply explicitly declined PREPARE.
 * No START, plan repair, ambiguous loss or retry is allowed. */
extern bool PxCommPeerDraining(const PxComm* conn, uint64 execId, uint64 root, bool declined);
struct PxCommMembership {
    DstorePxMembership::View view;
    uint32 coordinators;
    uint32 participants;
    uint32 pending;
    bool eligible;
    uint16 senders;  /* queued or currently writing */
};
extern bool PxCommGetMembership(PxCommMembership* status);

extern int PxCommSlot();
extern void PxCommAccept(PxComm* conn, uint64 execId, uint32 timeoutMs);
extern void PxCommConnect(PxComm* conn, uint64 execId, uint32 timeoutMs);
extern void PxCommSend(PxComm* conn, uint8 opcode, const void* body, uint32 size);
/* Pass more only for an immediately runnable next DATA frame. This keeps
 * the remainder of this query's turn across small frames. Any receive,
 * quota wait, abort or close relinquishes the turn. */
extern void PxCommSendData(PxComm* conn, const void* body, uint32 size, bool more);
/* Opt-in PX-10/PX-11 extended full-duplex exchange (wire version 0x83).
 * Never enabled on v1 runs; reuses existing SendQueue DRR and WaitPoll. */
extern void PxCommEnableExtExchange(PxComm* conn, uint32 frameLimit);
extern void PxCommSendExt(PxComm* conn, uint8 extOp, const void* body, uint32 size, bool more);
extern bool PxCommTryReceiveAny(PxComm* conn, uint8* version, uint8* opcode, void* buf,
    uint32 capacity, uint32* size, uint32 waitMs);
/* Only the participant's initial PREPARE may opt into a drain receipt.
 * If declined, validate the envelope, send CLOSED(2) and stop before binding. */
extern void PxCommReceive(PxComm* conn, uint8* opcode, void* buf, uint32 capacity, uint32* size,
    bool* declined = nullptr);
/* Control-only receive. With wait=false, inspect at most one more block.
 * False means no complete control frame yet. Never dequeues BULK. */
extern bool PxCommReceiveControl(PxComm* conn, uint8* opcode, void* buf, uint32 capacity, uint32* size, bool wait);
/* On exception only, before PxCommClose. True permanently narrows this
 * execution to terminal control traffic with a shorter deadline. False
 * means close immediately. Cleanup I/O can still raise ERROR. */
extern bool PxCommBeginAbort(PxComm* conn, uint64 execId, uint32 timeoutMs);
extern void PxCommClose(PxComm* conn);

/* Optional cache identity, normalized to (coordinator, participant) on
 * either endpoint. False means the caller must send the complete plan. */
extern bool PxCommPlanCache(const PxComm* conn, uint64* qcBoot, uint64* peerBoot);

/* Successful physical channel establishments since postmaster startup. */
extern void PxCommPhysicalCounts(uint64* control, uint64* data);

/* Postmaster startup and libcomm callbacks. No SQL is run on network threads. */
extern bool PxCommConfigure();
extern void PxCommStartWorker();
extern const char* PxCommLocalHost();
extern const char* PxCommNodeName();
extern bool PxCommAllowPeer(const struct sockaddr* address);
extern bool PxCommDispatch(TcpStreamKey key, StreamConnInfo info);
extern bool PxCommDispatchRequest(TcpStreamKey key, StreamConnInfo info, uint64 extra);
extern bool PxCommOwnsStream(TcpStreamKey key);
extern uint64 PxCommRequestInfo(TcpStreamKey key);
extern void PxCommStreamClosed(TcpStreamKey key, int node, int stream, uint16 version);
extern int PxCommWaitPoll(gsocket* sockets, int count, int* ready, uint32 millis, bool closeExpected);
extern void PxCommRecordConnection(bool control);
#endif

#endif
