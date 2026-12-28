#!/usr/bin/env python3
"""
Permanent timeout-guarded multi-thread concurrency regression for openGauss
Ustore + UBTree (RCR & PCR) native graph B-tree (Bugs #P8-003, #P8-006, #P8-007).

Covers:
  1) 5-thread M6 REPEATABLE READ differential concurrency (RCR & PCR) with:
     - Verified same-snapshot Seq Scan (exact 322-row check, prevents common-mode errors)
     - Alternating GraphRoute(btree) / GraphRoute(relational) execution order
     - EXPLAIN plan verification for btree, relational, and Seq Scan
     - Full worker lifecycle exception/live/completed checks (any error or hang = FAIL)
  2) 5-thread UBTree PCR concurrent DELETE+INSERT + non-rightmost split + empty-page
     unlink + space reclamation stress (verifies zero BufferContentLock deadlocks
     and exact row preservation across IOS / ISC / SEQ).

Usage:
  GAUSSHOME=... OG_GRAPH_SOCK=... OG_GRAPH_PORT=55810 OG_GRAPH_DB=idp_ldbc \
    timeout 120s python3 -u src/test/regress/graph_ustore_p8_concurrency.py
"""
import ctypes
import os
import subprocess
import sys
import threading
import time
from collections import Counter

GAUSSHOME = os.environ["GAUSSHOME"]
GSQL = os.path.join(GAUSSHOME, "bin", "gsql")
SOCK = os.environ["OG_GRAPH_SOCK"]
PORT = int(os.environ.get("OG_GRAPH_PORT", "55810"))
DB = os.environ.get("OG_GRAPH_DB", "idp_ldbc")

libpq = ctypes.CDLL(os.path.join(GAUSSHOME, "lib", "libpq.so.5"))
libpq.PQconnectdb.argtypes = [ctypes.c_char_p]
libpq.PQconnectdb.restype = ctypes.c_void_p
libpq.PQstatus.argtypes = [ctypes.c_void_p]
libpq.PQstatus.restype = ctypes.c_int
libpq.PQerrorMessage.argtypes = [ctypes.c_void_p]
libpq.PQerrorMessage.restype = ctypes.c_char_p
libpq.PQfinish.argtypes = [ctypes.c_void_p]
libpq.PQexec.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
libpq.PQexec.restype = ctypes.c_void_p
libpq.PQresultStatus.argtypes = [ctypes.c_void_p]
libpq.PQresultStatus.restype = ctypes.c_int
libpq.PQntuples.argtypes = [ctypes.c_void_p]
libpq.PQntuples.restype = ctypes.c_int
libpq.PQnfields.argtypes = [ctypes.c_void_p]
libpq.PQnfields.restype = ctypes.c_int
libpq.PQgetvalue.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_int]
libpq.PQgetvalue.restype = ctypes.c_char_p
libpq.PQclear.argtypes = [ctypes.c_void_p]
libpq.PQresultErrorMessage.argtypes = [ctypes.c_void_p]
libpq.PQresultErrorMessage.restype = ctypes.c_char_p


class Conn:
    def __init__(self):
        self.c = libpq.PQconnectdb(f"host={SOCK} port={PORT} dbname={DB}".encode())
        if libpq.PQstatus(self.c) != 0:
            err = libpq.PQerrorMessage(self.c).decode(errors="replace")
            libpq.PQfinish(self.c)
            raise RuntimeError(f"PQconnectdb failed: {err}")
        self.q("SET statement_timeout = '8s'; SET lockwait_timeout = '8s'")

    def q(self, sql):
        r = libpq.PQexec(self.c, sql.encode())
        st = libpq.PQresultStatus(r)
        rows = []
        if st == 2:
            nt = libpq.PQntuples(r)
            nf = libpq.PQnfields(r)
            for i in range(nt):
                rows.append(tuple(libpq.PQgetvalue(r, i, j).decode() for j in range(nf)))
        if st not in (1, 2):
            e = libpq.PQresultErrorMessage(r).decode(errors="replace")
            libpq.PQclear(r)
            raise RuntimeError(f"SQL ({st}): {e}\n{sql}")
        libpq.PQclear(r)
        return rows

    def close(self):
        if self.c:
            libpq.PQfinish(self.c)
            self.c = None


def expected_edges(dst9001):
    edges = [
        (1, 1, 2), (2, 1, 2), (3, 2, 3), (4, 3, 5), (5, 3, 5),
        (6, 5, 6), (7, 5, 6), (8, 6, 7), (9, 7, 8),
        (9001, 3, dst9001), (9002, 5, 6), (9500, 3, 5),
    ]
    edges.extend((i, 6, 7) for i in range(100, 400))
    edges.extend((i, 7, 8) for i in range(400, 410))
    return edges


FIXTURES = {dst: Counter(expected_edges(dst)) for dst in (5, 6)}
COUNTS = {5: {5: 79464}, 6: {5: 59598}}


def check_pair(on_rows, off_rows, seq_rows):
    rows = Counter(tuple(map(int, row)) for row in seq_rows)
    matches = [dst for dst, fixture in FIXTURES.items() if fixture == rows]
    if not matches:
        closest = min(FIXTURES.values(), key=lambda e: sum((e - rows).values()))
        raise AssertionError(
            f"invalid snapshot missing={list((closest - rows).items())[:5]} "
            f"extra={list((rows - closest).items())[:5]}"
        )
    valid = [COUNTS[matches[0]]]
    if dict(on_rows) != dict(off_rows) or dict(on_rows) not in valid:
        raise AssertionError(f"on={dict(on_rows)} off={dict(off_rows)} expected={valid}")


def checked_worker(name, fn, stop, errors, *args):
    def run():
        try:
            fn(*args)
        except BaseException as ex:
            errors.append((name, repr(ex)))
            stop.set()
    return threading.Thread(name=name, target=run)


def check_workers(threads, errors, completed, expected_n=5, timeout=20.0):
    deadline = time.monotonic() + timeout
    for t in threads:
        t.join(max(0.0, deadline - time.monotonic()))
    live = [t.name for t in threads if t.is_alive()]
    missing = [t.name for t in threads if completed.get(t.name, 0) <= 0]
    if errors or live or missing or len(threads) != expected_n:
        raise AssertionError(f"errors={errors[:5]} live={live} no_completed_round={missing} completed={completed}")


def m6_sql(src_id, dst_id, route):
    return (
        f"/*+ GraphRoute({route}) */ SELECT * FROM GRAPH_TABLE(g MATCH "
        f"(v0 IS v WHERE v0.id={src_id})-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)"
        f"-[e3 IS e]->(v3 IS v)-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v)"
        f"-[e6 IS e]->(v6 IS v WHERE v6.id={dst_id}) COLUMNS(v3.id AS midpoint)) gt"
    )


PREP_SQL = (
    "PREPARE p8_m6_prep(bigint, bigint) AS "
    "/*+ GraphRoute(btree) */ SELECT * FROM GRAPH_TABLE(g MATCH "
    "(v0 IS v WHERE v0.id=$1)-[e1 IS e]->(v1 IS v)-[e2 IS e]->(v2 IS v)"
    "-[e3 IS e]->(v3 IS v)-[e4 IS e]->(v4 IS v)-[e5 IS e]->(v5 IS v)"
    "-[e6 IS e]->(v6 IS v WHERE v6.id=$2) COLUMNS(v3.id AS midpoint)) gt"
)


def test_m6_5thread_rr(mode, duration=4.0):
    schema = f"p8_perm_m6_{mode}"
    c = Conn()
    try:
        c.q(f"DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}")
        c.q(f"SET search_path = {schema}, pg_catalog")
        c.q("CREATE TABLE v(id bigint NOT NULL) WITH (storage_type=ustore)")
        c.q(f"CREATE UNIQUE INDEX v_pk ON v USING ubtree(id) WITH (index_type={mode})")
        c.q("CREATE TABLE e(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL) WITH (storage_type=ustore)")
        c.q(f"CREATE UNIQUE INDEX e_pk ON e USING ubtree(id) WITH (index_type={mode})")
        c.q(f"CREATE INDEX e_src ON e USING ubtree(src) INCLUDE(dst, id) WITH (index_type={mode})")
        c.q(f"CREATE INDEX e_dst ON e USING ubtree(dst) INCLUDE(src, id) WITH (index_type={mode})")
        c.q(
            "CREATE PROPERTY GRAPH g VERTEX TABLES (v KEY (id) LABEL v PROPERTIES (id)) "
            "EDGE TABLES (e KEY (id) SOURCE KEY (src) REFERENCES v (id) "
            "DESTINATION KEY (dst) REFERENCES v (id) LABEL e PROPERTIES (id, src, dst))"
        )
        vs_base = list(range(1, 20))
        es_base = [(1, 1, 2), (2, 1, 2), (3, 2, 3), (4, 3, 4), (5, 3, 5), (6, 4, 6), (7, 5, 6), (8, 6, 7), (9, 7, 8)]
        es_base.extend((100 + g, 6, 7) for g in range(300))
        es_base.extend((400 + g, 7, 8) for g in range(10))
        c.q("INSERT INTO v VALUES " + ",".join(f"({x})" for x in vs_base))
        c.q("INSERT INTO e VALUES " + ",".join(f"({i},{s},{d})" for i, s, d in es_base))
        c.q("ANALYZE v")
        c.q("ANALYZE e")
        c.q("BEGIN")
        c.q("UPDATE e SET dst = 5 WHERE id = 4")
        c.q("UPDATE e SET src = 5 WHERE id = 6")
        c.q("DELETE FROM v WHERE id = 4")
        c.q("INSERT INTO e VALUES (9001, 3, 5), (9002, 5, 6)")
        c.q("SAVEPOINT sp_drop; DELETE FROM e WHERE id = 1; DELETE FROM v WHERE id = 5; ROLLBACK TO SAVEPOINT sp_drop")
        c.q("COMMIT")
        c.q("ANALYZE v")
        c.q("ANALYZE e")
        c.q("REINDEX TABLE e")
        c.q("INSERT INTO e VALUES (9500, 3, 5)")
        c.q("DROP INDEX e_src")
        c.q(f"CREATE INDEX e_src ON e USING ubtree(src) INCLUDE(dst, id) WITH (index_type={mode})")

        # Plan verification
        c.q("SET enable_graph_btree = on; SET enable_graph_idp = on")
        exp_on = "\n".join(r[0] for r in c.q("EXPLAIN " + m6_sql(1, 8, "btree")))
        assert "Graph Route: btree" in exp_on, exp_on
        c.q("SET enable_graph_btree = off")
        exp_off = "\n".join(r[0] for r in c.q("EXPLAIN " + m6_sql(1, 8, "relational")))
        assert "Graph Route: relational" in exp_off, exp_off
        c.q("SET enable_seqscan = on; SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off")
        exp_seq = "\n".join(r[0] for r in c.q("EXPLAIN SELECT id, src, dst FROM e"))
        assert "Seq Scan" in exp_seq, exp_seq
        c.q(f"RESET ALL; SET statement_timeout = '8s'; SET lockwait_timeout = '8s'; SET search_path = {schema}, pg_catalog")

        stop_ev = threading.Event()
        errors = []
        completed = {}

        def reader(tid):
            name = f"reader{tid}"
            rc = Conn()
            try:
                rc.q(f"SET search_path = {schema}, pg_catalog; SET enable_graph_btree = on; SET enable_graph_idp = on")
                if tid % 2 == 0:
                    rc.q("SET work_mem = '64kB'")
                rc.q(PREP_SQL)
                rounds = 0
                while not stop_ev.is_set():
                    rc.q("BEGIN ISOLATION LEVEL REPEATABLE READ")
                    if rounds % 2 == 0:
                        on_r = Counter(int(r[0]) for r in rc.q("EXECUTE p8_m6_prep(1, 8)"))
                        rc.q("SET LOCAL enable_graph_btree = off")
                        off_r = Counter(int(r[0]) for r in rc.q(m6_sql(1, 8, "relational")))
                    else:
                        rc.q("SET LOCAL enable_graph_btree = off")
                        off_r = Counter(int(r[0]) for r in rc.q(m6_sql(1, 8, "relational")))
                        rc.q("SET LOCAL enable_graph_btree = on")
                        on_r = Counter(int(r[0]) for r in rc.q("EXECUTE p8_m6_prep(1, 8)"))
                    rc.q("SET LOCAL enable_seqscan = on; SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off; SET LOCAL enable_bitmapscan = off")
                    seq_r = rc.q("SELECT id, src, dst FROM e")
                    rc.q("COMMIT")
                    check_pair(on_r, off_r, seq_r)
                    rounds += 1
                    completed[name] = rounds
            finally:
                rc.close()

        def writer():
            name = "writer"
            wc = Conn()
            try:
                wc.q(f"SET search_path = {schema}, pg_catalog")
                k = 0
                while not stop_ev.is_set():
                    wc.q("BEGIN")
                    if k % 3 == 0:
                        wc.q(f"UPDATE e SET dst = {5 if k % 2 == 0 else 6} WHERE id = 9001")
                    elif k % 3 == 1:
                        wc.q("DELETE FROM e WHERE id = 9002; INSERT INTO e VALUES (9002, 5, 6)")
                    else:
                        wc.q("SAVEPOINT s; INSERT INTO e VALUES (9999, 3, 5); ROLLBACK TO SAVEPOINT s")
                    wc.q("ROLLBACK" if k % 5 == 0 else "COMMIT")
                    k += 1
                    completed[name] = k
            finally:
                wc.close()

        threads = [checked_worker(f"reader{i}", reader, stop_ev, errors, i) for i in range(4)]
        threads.append(checked_worker("writer", writer, stop_ev, errors))
        for t in threads:
            t.start()
        stop_ev.wait(timeout=duration)
        stop_ev.set()
        check_workers(threads, errors, completed, timeout=20.0)
        print(f"[PASS] m6_5thread_rr_{mode}: completed={completed}", flush=True)
    finally:
        try:
            c.q(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        except Exception:
            pass
        c.close()


def test_pcr_split_unlink_deadlock_freedom(duration=6.0):
    schema = "p8_perm_pcr_deadlock"
    c = Conn()
    try:
        c.q(f"DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}")
        c.q(f"SET search_path = {schema}, pg_catalog")
        c.q("CREATE TABLE e(id bigint NOT NULL, src bigint NOT NULL, dst bigint NOT NULL) WITH (storage_type=ustore)")
        c.q("CREATE UNIQUE INDEX e_pk ON e USING ubtree(id) WITH (index_type=pcr)")
        c.q("CREATE INDEX e_src ON e USING ubtree(src) INCLUDE(dst, id) WITH (index_type=pcr)")
        c.q("INSERT INTO e SELECT g, 1, g FROM generate_series(1, 300) g")
        c.q("INSERT INTO e SELECT 10000+g, 10, g FROM generate_series(1, 300) g")
        c.q("INSERT INTO e VALUES (5001, 5, 1), (5002, 5, 2)")
        c.q("INSERT INTO e SELECT 6000+g, 5, g FROM generate_series(1, 150) g")
        c.q("ANALYZE e")

        stop_ev = threading.Event()
        errors = []
        completed = {}

        def reader(tid):
            name = f"reader{tid}"
            rc = Conn()
            try:
                rc.q(f"SET search_path = {schema}, pg_catalog; SET enable_opfusion = off")
                rounds = 0
                while not stop_ev.is_set():
                    rc.q("BEGIN ISOLATION LEVEL REPEATABLE READ")
                    rc.q("SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = on; SET LOCAL enable_indexscan = off")
                    ios1 = rc.q("SELECT id, dst FROM e WHERE src = 5 ORDER BY id")
                    if rounds % 5 == 0:
                        time.sleep(0.02)
                    ios2 = rc.q("SELECT id, dst FROM e WHERE src = 5 ORDER BY id")
                    rc.q("SET LOCAL enable_indexonlyscan = off; SET LOCAL enable_seqscan = on")
                    seq2 = rc.q("SELECT id, dst FROM e WHERE src = 5 ORDER BY id")
                    rc.q("COMMIT")
                    if ios1 != seq2 or ios2 != seq2 or len(seq2) != 152:
                        raise AssertionError(f"row mismatch ios1={len(ios1)} ios2={len(ios2)} seq2={len(seq2)}")
                    rounds += 1
                    completed[name] = rounds
                    if rounds % 20 == 0:
                        time.sleep(0.05)
            finally:
                rc.close()

        def writer():
            name = "writer"
            wc = Conn()
            try:
                wc.q(f"SET search_path = {schema}, pg_catalog")
                k = 0
                while not stop_ev.is_set():
                    wc.q("BEGIN")
                    wc.q("DELETE FROM e WHERE id BETWEEN 6001 AND 6150")
                    wc.q("INSERT INTO e SELECT 6000+g, 5, g FROM generate_series(1, 150) g")
                    wc.q("COMMIT")
                    k += 1
                    completed[name] = k
            finally:
                wc.close()

        threads = [checked_worker(f"reader{i}", reader, stop_ev, errors, i) for i in range(4)]
        threads.append(checked_worker("writer", writer, stop_ev, errors))
        for t in threads:
            t.start()
        stop_ev.wait(timeout=duration)
        stop_ev.set()
        check_workers(threads, errors, completed, timeout=20.0)
        print(f"[PASS] pcr_split_unlink_deadlock_freedom: completed={completed}", flush=True)
    finally:
        try:
            c.q(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        except Exception:
            pass
        c.close()


def test_pcr_crbuf_pin_leak_no_hang():
    """Bug #P8-008 permanent regression:
    Drain past CR_BUFFER_NUM (12,800) with repeated 2-pass RR PCR scans that
    trigger PBRCR->PCR mode switch (goto choose_scan_mode) on cached pages,
    ensuring zero CRBuffer pin leaks and zero CRBufferRecycle() infinite spins.
    """
    schema = "p8_perm_crbuf_leak"
    c = Conn()
    try:
        c.q(f"DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}")
        c.q(f"SET search_path = {schema}, pg_catalog")
        c.q("CREATE TABLE t(k int NOT NULL, v int NOT NULL, pad text) WITH (storage_type=ustore)")
        c.q("CREATE TABLE tick(x int) WITH (storage_type=ustore)")
        c.q("INSERT INTO tick VALUES (0)")
        c.q("INSERT INTO t SELECT g, g, repeat('a', 280) FROM generate_series(1, 5000) g")
        c.q("CREATE INDEX t_pcr_idx ON t USING ubtree(k) INCLUDE(v, pad) WITH (index_type=pcr)")
        c.q("CREATE TABLE t1(k int NOT NULL, v int NOT NULL) WITH (storage_type=ustore)")
        c.q("INSERT INTO t1 SELECT g, g FROM generate_series(1, 25) g")
        c.q("CREATE INDEX t1_pcr_idx ON t1 USING ubtree(k) WITH (index_type=pcr)")
        c.q("ANALYZE t")
        c.q("ANALYZE t1")

        # Build single session script: 65 * ~217 = ~14,105 bulk + 300 1-page tail > 12,800
        lines = [
            f"SET search_path = {schema}, pg_catalog;",
            "SET statement_timeout = '10s';",
            "SET enable_seqscan = off;",
            "SET enable_bitmapscan = off;",
            "SET enable_indexonlyscan = off;",
        ]
        for rnd in range(1, 66):
            lines.append(f"UPDATE tick SET x = {rnd};")
            lines.append("BEGIN ISOLATION LEVEL REPEATABLE READ;")
            lines.append("SELECT count(*) FROM t WHERE k >= 1;")
            lines.append("SELECT count(*) FROM t WHERE k >= 1;")
            lines.append("COMMIT;")
        for rnd in range(1, 301):
            lines.append(f"UPDATE tick SET x = {1000 + rnd};")
            lines.append("BEGIN ISOLATION LEVEL REPEATABLE READ;")
            lines.append("SELECT count(*) FROM t1 WHERE k >= 1;")
            lines.append("SELECT count(*) FROM t1 WHERE k >= 1;")
            lines.append("COMMIT;")

        t0 = time.time()
        proc = subprocess.Popen(
            [GSQL, "-h", SOCK, "-p", str(PORT), "-d", DB, "-X", "-v", "ON_ERROR_STOP=1"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            out, err = proc.communicate(input="\n".join(lines), timeout=30)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise AssertionError("Bug #P8-008 regression: PCR CRBufferRecycle hung (>30s)")
        if proc.returncode != 0:
            raise AssertionError(f"Bug #P8-008 regression failed rc={proc.returncode}: {err[-500:]}")
        print(f"[PASS] pcr_crbuf_pin_leak_no_hang: 65 bulk + 300 tail rounds (>14,400 CR pages) in {time.time() - t0:.2f}s", flush=True)
    finally:
        try:
            c.q(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        except Exception:
            pass
        c.close()


if __name__ == "__main__":
    test_m6_5thread_rr("rcr", duration=3.5)
    test_m6_5thread_rr("pcr", duration=4.5)
    test_pcr_split_unlink_deadlock_freedom(duration=6.0)
    test_pcr_crbuf_pin_leak_no_hang()
    print("ALL P8 CONCURRENCY REGRESSIONS PASSED!", flush=True)
