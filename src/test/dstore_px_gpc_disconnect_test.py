#!/usr/bin/env python3
# SPDX-License-Identifier: MulanPSL-2.0
"""Regression test for thread-pool + GPC concentrated disconnect SIGSEGV.

Reproduces the run01/run03 failure mode on a standalone isolated openGauss
instance with enable_thread_pool=on, enable_global_plancache=on, and
client_min_messages=debug1: closing 12 pooled sessions in a burst previously
triggered a NULL dereference in OgRecordOperator::report_duplicate via
sess_exit -> InstrUpdateUserLogCounter -> old_secure_write after
og_record_time_cleanup freed u_sess->stat_cxt.og_record_stat.
"""
import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time


def parse_args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--og-home", type=Path, required=True, help="openGauss install root (with bin/gaussdb, bin/gs_initdb, lib/)")
    p.add_argument("--py-path", type=Path, default=None, help="Optional PYTHONPATH containing psycopg2")
    p.add_argument("--rounds", type=int, default=6)
    p.add_argument("--sessions", type=int, default=12)
    p.add_argument("--port", type=int, default=59433)
    return p.parse_args()


def main():
    args = parse_args()
    if args.py_path:
        sys.path.insert(0, str(args.py_path))
    import psycopg2

    og = args.og_home.resolve(strict=True)
    work = Path(tempfile.mkdtemp(prefix="gvpx-disc-"))
    sock = Path(tempfile.mkdtemp(prefix="gvpx-sock-", dir="/tmp"))
    sock.chmod(0o700)
    pgdata = work / "pgdata"
    pglog = work / "pglog"
    tmp = work / "tmp"
    pglog.mkdir(mode=0o700)
    tmp.mkdir(mode=0o700)
    env = dict(
        os.environ,
        GAUSSHOME=str(og),
        GAUSSLOG=str(pglog),
        HOME=str(tmp),
        TMPDIR=str(tmp),
        LD_LIBRARY_PATH=f"{og}/lib:{og}/lib/postgresql",
        OG_DSTORE_V3_POOLED_SESSIONS="1",
    )
    proc = None
    try:
        subprocess.run(
            [str(og / "bin/gs_initdb"), "-D", str(pgdata), "-U", "qiumc",
             "-w", "TestPass@123", "--nodename=single_node"],
            env=env, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        cmd = [
            str(og / "bin/gaussdb"), "-D", str(pgdata), "-p", str(args.port), "-M", "normal",
            "-c", f"data_directory={pgdata}",
            "-c", f"unix_socket_directory={sock}",
            "-c", "unix_socket_permissions=0700",
            "-c", "listen_addresses= ",
            "-c", "max_connections=40",
            "-c", "enable_thread_pool=on",
            "-c", "enable_global_plancache=on",
            "-c", "thread_pool_attr=8, 1, (nobind)",
            "-c", "job_queue_processes=0",
            "-c", "autovacuum=off",
            "-c", "logging_collector=on",
            "-c", f"log_directory={pglog}",
        ]
        with (work / "stdout.log").open("wb") as fp:
            proc = subprocess.Popen(cmd, env=env, stdout=fp, stderr=subprocess.STDOUT)

        def connect():
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(f"gaussdb exited early rc={proc.returncode}")
                try:
                    db = psycopg2.connect(dbname="postgres", user="qiumc", host=str(sock), port=args.port)
                    db.autocommit = True
                    return db
                except psycopg2.OperationalError:
                    time.sleep(0.15)
            raise TimeoutError("gaussdb did not become ready")

        db0 = connect()
        with db0.cursor() as cur:
            cur.execute("CREATE TABLE public.px_orders(id int4 primary key, region_id int4, amount_cents int4, paid bool)")
            cur.execute("INSERT INTO public.px_orders VALUES (1,17,120,true),(2,17,80,true),(3,42,100,true),(4,99,null,true)")
        db0.close()

        for r in range(args.rounds):
            with ExitStack() as stack:
                sessions = []
                for _ in range(args.sessions):
                    db = connect()
                    stack.callback(db.close)
                    with db.cursor() as cur:
                        cur.execute(
                            "set statement_timeout=30000; set enable_opfusion=off; "
                            "set client_min_messages=debug1; set dstore_px_mode=force; "
                            "set plan_cache_mode=force_generic_plan"
                        )
                    sessions.append(db)
                prep = (
                    "prepare px_pool(int) as select count(*),sum(amount_cents) "
                    "from public.px_orders where region_id=$1 and paid=true"
                )
                for db in sessions:
                    with db.cursor() as cur:
                        cur.execute(prep)
                        for key, want in ((17, (2, 200)), (42, (1, 100)), ("NULL", (0, None))):
                            cur.execute(f"execute px_pool({key})")
                            got = cur.fetchall()
                            if got != [want]:
                                raise RuntimeError(f"round {r} key {key} mismatch {got} != {[want]}")
            time.sleep(0.15)
            if proc.poll() is not None:
                raise RuntimeError(f"gaussdb crashed after disconnect burst round {r}: rc={proc.returncode}")

        # Abrupt socket drop without Terminate ('X') to exercise EPOLLHUP/KNL_SESS_CLOSE,
        # including an active uncommitted UPDATE (holding row lock on id=1) and INSERT.
        conns = []
        for idx in range(args.sessions):
            db = connect()
            with db.cursor() as cur:
                cur.execute("set client_min_messages=debug1")
                if idx == 0:
                    cur.execute("begin")
                    cur.execute("update public.px_orders set amount_cents=amount_cents+50 where id=1")
                    cur.execute("insert into public.px_orders values (999,42,7,true)")
                else:
                    cur.execute("select 1")
                    cur.fetchall()
            conns.append(db)

        abrupt_ok = 0
        for idx, db in enumerate(conns):
            dup = socket.fromfd(db.fileno(), socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                dup.shutdown(socket.SHUT_RDWR)
                abrupt_ok += 1
            finally:
                dup.close()
        if abrupt_ok != args.sessions:
            raise RuntimeError(f"abrupt shutdown count mismatch: {abrupt_ok} != {args.sessions}")
        for db in conns:
            try:
                db.close()
            except Exception:
                pass
        time.sleep(0.3)
        if proc.poll() is not None:
            raise RuntimeError(f"gaussdb crashed after abrupt drop: rc={proc.returncode}")

        # Fresh post-disconnect connection (single-attempt, zero retry) must succeed,
        # see rolled-back baseline, and immediately acquire the row lock on id=1.
        probe = psycopg2.connect(dbname="postgres", user="qiumc", host=str(sock), port=args.port, connect_timeout=3)
        probe.autocommit = True
        with probe.cursor() as cur:
            cur.execute("set lockwait_timeout=3000; set update_lockwait_timeout=3000")
            cur.execute("select count(*) from public.px_orders")
            if cur.fetchall() != [(4,)]:
                raise RuntimeError("post-disconnect count mismatch (uncommitted insert leaked)")
            cur.execute("select amount_cents from public.px_orders where id=1")
            if cur.fetchall() != [(120,)]:
                raise RuntimeError("post-disconnect amount mismatch (uncommitted update leaked)")
            cur.execute("select count(*) from public.px_orders where id=999")
            if cur.fetchall() != [(0,)]:
                raise RuntimeError("post-disconnect uncommitted key 999 still visible")
            cur.execute("begin")
            try:
                cur.execute("update public.px_orders set amount_cents=121 where id=1")
                cur.execute("select amount_cents from public.px_orders where id=1")
                if cur.fetchall() != [(121,)]:
                    raise RuntimeError("post-disconnect immediate update failed")
                cur.execute("insert into public.px_orders values (999,42,77,true)")
                cur.execute("select id, amount_cents from public.px_orders where id=999")
                if cur.fetchall() != [(999, 77)]:
                    raise RuntimeError("post-disconnect immediate re-insert 999 failed")
            finally:
                cur.execute("rollback")
            cur.execute("select amount_cents from public.px_orders where id=1")
            if cur.fetchall() != [(120,)]:
                raise RuntimeError("post-probe baseline mismatch")
            cur.execute("select count(*) from public.px_orders where id=999")
            if cur.fetchall() != [(0,)]:
                raise RuntimeError("post-probe key 999 rollback mismatch")
        probe.close()

        proc.send_signal(signal.SIGINT)
        rc = proc.wait(timeout=30)
        if rc != 0:
            raise RuntimeError(f"unclean SIGINT shutdown rc={rc}")
        proc = None

        logs = "\n".join(p.read_text(errors="replace") for p in sorted(pglog.glob("*.log")))
        for bad in ("Broken pipe", "Bad file descriptor", "PANIC"):
            if bad in logs:
                raise RuntimeError(f"unexpected {bad!r} in pglog after disconnect")
        print(
            f"PASS gpc_disconnect_regression rounds={args.rounds} sessions={args.sessions} "
            f"abrupt_ok={abrupt_ok} uncommitted_abrupt_cleanup_ok=1 clean_shutdown=0",
            flush=True,
        )
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)
        shutil.rmtree(sock, ignore_errors=True)
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
