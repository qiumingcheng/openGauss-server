#!/usr/bin/env python3
"""
Isolated, same-instance performance benchmark comparing:
  1. ustore       : openGauss native Ustore + UBTree
  2. astore       : openGauss native Astore + B-tree (ABI control group)
  3. dstore_row   : DStore row-level path (TABLESPACE og_dstore_row, OID 16238)
  4. dstore_page  : DStore page-level smgr path (TABLESPACE og_dstore, OID 16237)

All four engines share the exact same isolated gaussdb process (port 55860),
schema, data distribution, and measurement harness.
"""
import concurrent.futures
import getpass
import json
import os
import random
import statistics
import subprocess
import sys
import time
import psycopg2

HOST = os.environ["PGHOST"]
PORT = int(os.environ["PGPORT"])
DB = os.environ.get("PGDATABASE", "postgres")
USER = os.environ.get("PGUSER", getpass.getuser())
OUT_DIR = os.environ.get("OUT_DIR") or (
    os.path.join(os.environ["B"], "results") if "B" in os.environ else os.getcwd()
)
os.makedirs(OUT_DIR, exist_ok=True)

ENGINES = [
    ("ustore",      "WITH (storage_type=ustore)"),
    ("astore",      "WITH (storage_type=astore)"),
    ("dstore_row",  "WITH (storage_type=astore) TABLESPACE og_dstore_row"),
    ("dstore_page", "WITH (storage_type=astore) TABLESPACE og_dstore"),
]

N_ROWS = 50_000
N_AUTOCOMMIT_INS = 300
N_PK_POINT = 3_000
N_SEC_POINT = 1_500
N_RANGE_Q = 150
N_SEQ_RUNS = 8
N_AUTOCOMMIT_UPD = 300
N_BATCH_UPD = 5_000
N_AUTOCOMMIT_DEL = 200
CONC_DURATION = 4.0


def connect(autocommit=True, sync_commit="on"):
    conn = psycopg2.connect(host=HOST, port=PORT, dbname=DB, user=USER)
    conn.autocommit = autocommit
    with conn.cursor() as cur:
        cur.execute("SET enable_default_ustore_table = off")
        cur.execute("SET enable_opfusion = off")
        cur.execute("SET query_dop = 1")
        cur.execute(f"SET synchronous_commit = {sync_commit}")
    return conn


def check_mem_guard(min_avail_mb=1024):
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                avail_mb = int(line.split()[1]) // 1024
                if avail_mb < min_avail_mb:
                    raise RuntimeError(f"MEMORY GUARD TRIGGERED: MemAvailable={avail_mb}MB < {min_avail_mb}MB")
                return avail_mb
    return -1


def sample_host_and_rss():
    load1, load5, load15 = os.getloadavg()
    avail_mb = check_mem_guard()
    rss = {}
    pgdata = os.environ.get("PGDATA", "")
    store_dir = os.environ.get("OG_DSTORE_STORE_DIR") or (
        os.path.join(os.environ["R"], "store") if "R" in os.environ else ""
    )
    pidfile = os.path.join(pgdata, "postmaster.pid") if pgdata else ""
    if os.path.exists(pidfile):
        gpid = int(open(pidfile).readline().strip())
        try:
            with open(f"/proc/{gpid}/status") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        rss["gaussdb_mb"] = round(int(line.split()[1]) / 1024.0, 1)
        except OSError:
            pass
    # Find our private dstore_worker by cwd
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            if os.readlink(f"/proc/{entry}/cwd") == store_dir:
                comm = open(f"/proc/{entry}/comm").read().strip()
                if comm == "dstore_worker":
                    with open(f"/proc/{entry}/status") as f:
                        for line in f:
                            if line.startswith("VmRSS:"):
                                rss["dstore_worker_mb"] = round(int(line.split()[1]) / 1024.0, 1)
        except OSError:
            pass
    return {"load1": round(load1, 2), "avail_mb": avail_mb, **rss}


def pct(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int((len(s) * p + 99) // 100) - 1))
    return s[idx]


def summarize_lats(lats_ms, total_s):
    n = len(lats_ms)
    return {
        "n": n,
        "total_s": round(total_s, 4),
        "qps": round(n / total_s, 2) if total_s > 0 else 0.0,
        "avg_ms": round(statistics.mean(lats_ms), 4) if n else 0.0,
        "p50_ms": round(pct(lats_ms, 50), 4),
        "p95_ms": round(pct(lats_ms, 95), 4),
        "p99_ms": round(pct(lats_ms, 99), 4),
    }


def explain_plan(cur, sql, params=None):
    cur.execute("EXPLAIN (ANALYZE, COSTS OFF) " + sql, params)
    return "\n".join(r[0] for r in cur.fetchall())


def run_suite():
    results = {
        "meta": {
            "n_rows": N_ROWS,
            "host_start": sample_host_and_rss(),
            "build_note": "openGauss 7.0.0-RC3 Debug (-O0) + dstore_worker Release (same binary for all 4 engines)",
        },
        "engines": {},
        "plans": {},
    }

    conn = connect(autocommit=True, sync_commit="on")
    cur = conn.cursor()
    cur.execute("SELECT version()")
    results["meta"]["version"] = cur.fetchone()[0]
    cur.execute("SELECT oid, spcname FROM pg_tablespace WHERE spcname IN ('og_dstore', 'og_dstore_row') ORDER BY oid")
    results["meta"]["tablespaces"] = cur.fetchall()
    print(f"=== Connected: {results['meta']['version']} ===")
    print(f"=== Tablespaces: {results['meta']['tablespaces']} ===")
    print(f"=== Host start: {results['meta']['host_start']} ===", flush=True)

    # Clean schema
    cur.execute("DROP SCHEMA IF EXISTS bench CASCADE")
    cur.execute("CREATE SCHEMA bench")

    # Deterministic random keys
    rng = random.Random(20261228)
    pk_ids = [rng.randint(1, N_ROWS) for _ in range(N_PK_POINT)]
    sec_ks = [rng.randint(1, N_ROWS // 10) for _ in range(N_SEC_POINT)]
    range_starts = [rng.randint(1, max(1, N_ROWS // 10 - 15)) for _ in range(N_RANGE_Q)]
    upd_ids = [rng.randint(1, N_ROWS) for _ in range(N_AUTOCOMMIT_UPD)]

    for eng, clause in ENGINES:
        check_mem_guard()
        print(f"\n>>> Benchmarking engine: {eng} ({clause})", flush=True)
        tname = f"bench.t_{eng}"
        r = {}
        plans = {}

        # 0. Create table
        cur.execute(f"CREATE TABLE {tname} (id bigint PRIMARY KEY, k bigint NOT NULL, val bigint NOT NULL, pad text NOT NULL) {clause}")

        # W1: Bulk load 50,000 rows in 1 txn
        t0 = time.perf_counter()
        cur.execute(f"""
            INSERT INTO {tname}
            SELECT g, ((g * 7919) % {N_ROWS // 10}) + 1, g * 3,
                   'payload_' || lpad(g::text, 8, '0') || '_' || repeat('x', 64)
            FROM generate_series(1, {N_ROWS}) AS g
        """)
        t1 = time.perf_counter()
        r["W1_bulk_insert_50k"] = {
            "rows": N_ROWS,
            "total_s": round(t1 - t0, 4),
            "rows_per_s": round(N_ROWS / (t1 - t0), 1),
        }
        print(f"  W1 Bulk INSERT 50k: {r['W1_bulk_insert_50k']['total_s']}s ({r['W1_bulk_insert_50k']['rows_per_s']} rows/s)", flush=True)

        # W1b: CHECKPOINT flush cost right after 50k load
        t0 = time.perf_counter()
        cur.execute("CHECKPOINT")
        t1 = time.perf_counter()
        r["W1b_checkpoint_after_50k"] = {"total_s": round(t1 - t0, 4)}
        print(f"  W1b CHECKPOINT flush: {r['W1b_checkpoint_after_50k']['total_s']}s", flush=True)

        # W2: Secondary index build on k
        t0 = time.perf_counter()
        cur.execute(f"CREATE INDEX idx_{eng}_k ON {tname}(k)")
        t1 = time.perf_counter()
        cur.execute(f"ANALYZE {tname}")
        r["W2_create_index_50k"] = {"total_s": round(t1 - t0, 4)}
        print(f"  W2 CREATE INDEX 50k: {r['W2_create_index_50k']['total_s']}s", flush=True)

        # Warmup cache
        cur.execute(f"SELECT count(*), sum(val) FROM {tname}")
        cnt, sm = cur.fetchone()
        assert cnt == N_ROWS, f"{eng}: expected {N_ROWS}, got {cnt}"

        # W3a: Single-row autocommit INSERT (synchronous_commit=on)
        cur.execute("SET synchronous_commit = on")
        lats = []
        base_id = N_ROWS + 1000
        t_start = time.perf_counter()
        for i in range(N_AUTOCOMMIT_INS):
            gid = base_id + i
            s = time.perf_counter()
            cur.execute(f"INSERT INTO {tname} VALUES (%s, %s, %s, %s)", (gid, (gid % 5000) + 1, gid, "auto_" + "y" * 64))
            lats.append((time.perf_counter() - s) * 1000.0)
        r["W3a_autocommit_insert_sync_on"] = summarize_lats(lats, time.perf_counter() - t_start)
        print(f"  W3a Autocommit INSERT (sync=on):  {r['W3a_autocommit_insert_sync_on']['qps']} TPS, avg={r['W3a_autocommit_insert_sync_on']['avg_ms']}ms, p95={r['W3a_autocommit_insert_sync_on']['p95_ms']}ms", flush=True)

        # W3b: Single-row autocommit INSERT (synchronous_commit=off)
        cur.execute("SET synchronous_commit = off")
        lats = []
        base_id2 = N_ROWS + 10000
        t_start = time.perf_counter()
        for i in range(N_AUTOCOMMIT_INS):
            gid = base_id2 + i
            s = time.perf_counter()
            cur.execute(f"INSERT INTO {tname} VALUES (%s, %s, %s, %s)", (gid, (gid % 5000) + 1, gid, "auto_" + "z" * 64))
            lats.append((time.perf_counter() - s) * 1000.0)
        r["W3b_autocommit_insert_sync_off"] = summarize_lats(lats, time.perf_counter() - t_start)
        cur.execute("SET synchronous_commit = on")
        print(f"  W3b Autocommit INSERT (sync=off): {r['W3b_autocommit_insert_sync_off']['qps']} TPS, avg={r['W3b_autocommit_insert_sync_off']['avg_ms']}ms, p95={r['W3b_autocommit_insert_sync_off']['p95_ms']}ms", flush=True)

        # W4: PK Point Lookup (prepared + index scan)
        cur.execute(f"PREPARE pk_q_{eng}(bigint) AS SELECT id, val, pad FROM {tname} WHERE id = $1")
        for pid in pk_ids[:100]:
            cur.execute(f"EXECUTE pk_q_{eng}(%s)", (pid,))
            cur.fetchone()
        plans["W4_pk_point"] = explain_plan(cur, f"EXECUTE pk_q_{eng}(%s)", (pk_ids[0],))
        lats = []
        t_start = time.perf_counter()
        for pid in pk_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE pk_q_{eng}(%s)", (pid,))
            row = cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
            assert row is not None and row[0] == pid
        r["W4_pk_point_1c"] = summarize_lats(lats, time.perf_counter() - t_start)
        print(f"  W4 PK Point Lookup (1c autocommit): {r['W4_pk_point_1c']['qps']} QPS, avg={r['W4_pk_point_1c']['avg_ms']}ms, p95={r['W4_pk_point_1c']['p95_ms']}ms", flush=True)

        # W4b: PK Point Lookup inside ONE single transaction (isolates per-txn socket connect/close overhead!)
        cur.execute("BEGIN")
        lats_tx = []
        t_start = time.perf_counter()
        for pid in pk_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE pk_q_{eng}(%s)", (pid,))
            row = cur.fetchone()
            lats_tx.append((time.perf_counter() - s) * 1000.0)
            assert row is not None and row[0] == pid
        cur.execute("COMMIT")
        r["W4b_pk_point_1c_in_txn"] = summarize_lats(lats_tx, time.perf_counter() - t_start)
        print(f"  W4b PK Point Lookup (1c in-txn):    {r['W4b_pk_point_1c_in_txn']['qps']} QPS, avg={r['W4b_pk_point_1c_in_txn']['avg_ms']}ms, p95={r['W4b_pk_point_1c_in_txn']['p95_ms']}ms", flush=True)

        # W5: Secondary Index Point Lookup (~10 rows fetched per key)
        cur.execute("SET enable_seqscan = off")
        cur.execute("SET enable_bitmapscan = off")
        cur.execute(f"PREPARE sec_q_{eng}(bigint) AS SELECT id, val, pad FROM {tname} WHERE k = $1")
        for sk in sec_ks[:50]:
            cur.execute(f"EXECUTE sec_q_{eng}(%s)", (sk,))
            cur.fetchall()
        plans["W5_sec_point"] = explain_plan(cur, f"EXECUTE sec_q_{eng}(%s)", (sec_ks[0],))
        lats = []
        tot_rows = 0
        t_start = time.perf_counter()
        for sk in sec_ks:
            s = time.perf_counter()
            cur.execute(f"EXECUTE sec_q_{eng}(%s)", (sk,))
            rows = cur.fetchall()
            lats.append((time.perf_counter() - s) * 1000.0)
            tot_rows += len(rows)
        r["W5_sec_idx_lookup_1c"] = summarize_lats(lats, time.perf_counter() - t_start)
        r["W5_sec_idx_lookup_1c"]["avg_rows"] = round(tot_rows / len(sec_ks), 2)
        print(f"  W5 SecIdx Lookup (~10r, 1c):      {r['W5_sec_idx_lookup_1c']['qps']} QPS, avg={r['W5_sec_idx_lookup_1c']['avg_ms']}ms, p95={r['W5_sec_idx_lookup_1c']['p95_ms']}ms", flush=True)

        # W6: Secondary Index Range Scan (~100 rows per query)
        cur.execute(f"PREPARE rng_q_{eng}(bigint, bigint) AS SELECT count(*), sum(val) FROM {tname} WHERE k BETWEEN $1 AND $2")
        for rs in range_starts[:10]:
            cur.execute(f"EXECUTE rng_q_{eng}(%s, %s)", (rs, rs + 9))
            cur.fetchone()
        plans["W6_range_scan"] = explain_plan(cur, f"EXECUTE rng_q_{eng}(%s, %s)", (range_starts[0], range_starts[0] + 9))
        lats = []
        t_start = time.perf_counter()
        for rs in range_starts:
            s = time.perf_counter()
            cur.execute(f"EXECUTE rng_q_{eng}(%s, %s)", (rs, rs + 9))
            cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
        r["W6_range_scan_100r"] = summarize_lats(lats, time.perf_counter() - t_start)
        cur.execute("SET enable_seqscan = on")
        cur.execute("SET enable_bitmapscan = on")
        print(f"  W6 Range Scan (~100r, 1c):        {r['W6_range_scan_100r']['qps']} QPS, avg={r['W6_range_scan_100r']['avg_ms']}ms, p95={r['W6_range_scan_100r']['p95_ms']}ms", flush=True)

        # W7: Full Sequential Scan (50,600 rows)
        cur.execute("SET enable_indexscan = off")
        cur.execute("SET enable_indexonlyscan = off")
        cur.execute("SET enable_bitmapscan = off")
        cur.execute(f"SELECT count(*), sum(val) FROM {tname}")
        cur.fetchone()
        plans["W7_seq_scan"] = explain_plan(cur, f"SELECT count(*), sum(val) FROM {tname}")
        lats = []
        t_start = time.perf_counter()
        for _ in range(N_SEQ_RUNS):
            s = time.perf_counter()
            cur.execute(f"SELECT count(*), sum(val) FROM {tname}")
            cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
        r["W7_seq_scan_50k"] = summarize_lats(lats, time.perf_counter() - t_start)
        cur.execute("SET enable_indexscan = on")
        cur.execute("SET enable_indexonlyscan = on")
        cur.execute("SET enable_bitmapscan = on")
        print(f"  W7 SeqScan 50k (1c):              {r['W7_seq_scan_50k']['qps']} QPS, avg={r['W7_seq_scan_50k']['avg_ms']}ms, p95={r['W7_seq_scan_50k']['p95_ms']}ms", flush=True)

        # W8a: Single-row autocommit UPDATE by PK (non-indexed col val, sync=on)
        cur.execute("SET synchronous_commit = on")
        cur.execute(f"PREPARE upd_q_{eng}(bigint) AS UPDATE {tname} SET val = val + 1 WHERE id = $1")
        plans["W8_pk_update"] = explain_plan(cur, f"EXECUTE upd_q_{eng}(%s)", (upd_ids[0],))
        lats = []
        t_start = time.perf_counter()
        for uid in upd_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE upd_q_{eng}(%s)", (uid,))
            lats.append((time.perf_counter() - s) * 1000.0)
        r["W8a_autocommit_update_pk_sync_on"] = summarize_lats(lats, time.perf_counter() - t_start)
        print(f"  W8a Autocommit UPDATE PK (on):    {r['W8a_autocommit_update_pk_sync_on']['qps']} TPS, avg={r['W8a_autocommit_update_pk_sync_on']['avg_ms']}ms, p95={r['W8a_autocommit_update_pk_sync_on']['p95_ms']}ms", flush=True)

        # W8b: Single-row autocommit UPDATE by PK (sync=off)
        cur.execute("SET synchronous_commit = off")
        lats = []
        t_start = time.perf_counter()
        for uid in upd_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE upd_q_{eng}(%s)", (uid,))
            lats.append((time.perf_counter() - s) * 1000.0)
        r["W8b_autocommit_update_pk_sync_off"] = summarize_lats(lats, time.perf_counter() - t_start)
        cur.execute("SET synchronous_commit = on")
        print(f"  W8b Autocommit UPDATE PK (off):   {r['W8b_autocommit_update_pk_sync_off']['qps']} TPS, avg={r['W8b_autocommit_update_pk_sync_off']['avg_ms']}ms, p95={r['W8b_autocommit_update_pk_sync_off']['p95_ms']}ms", flush=True)

        # W9: Batch UPDATE 5,000 rows in single transaction
        t0 = time.perf_counter()
        cur.execute(f"UPDATE {tname} SET val = val + 1 WHERE id BETWEEN 1 AND {N_BATCH_UPD}")
        t1 = time.perf_counter()
        r["W9_batch_update_5k"] = {
            "rows": N_BATCH_UPD,
            "total_s": round(t1 - t0, 4),
            "rows_per_s": round(N_BATCH_UPD / (t1 - t0), 1),
        }
        print(f"  W9 Batch UPDATE 5k (1 txn):       {r['W9_batch_update_5k']['total_s']}s ({r['W9_batch_update_5k']['rows_per_s']} rows/s)", flush=True)

        # W10: Single-row autocommit DELETE (200 rows from base_id2)
        lats = []
        t_start = time.perf_counter()
        for i in range(N_AUTOCOMMIT_DEL):
            gid = base_id2 + i
            s = time.perf_counter()
            cur.execute(f"DELETE FROM {tname} WHERE id = %s", (gid,))
            lats.append((time.perf_counter() - s) * 1000.0)
        r["W10_autocommit_delete_pk"] = summarize_lats(lats, time.perf_counter() - t_start)
        print(f"  W10 Autocommit DELETE PK (on):    {r['W10_autocommit_delete_pk']['qps']} TPS, avg={r['W10_autocommit_delete_pk']['avg_ms']}ms", flush=True)

        # W11a: Concurrent PK Point Lookup (4 threads & 8 threads, 4s each)
        for nthr in (4, 8):
            def ro_worker(tid):
                c = connect(autocommit=True, sync_commit="on")
                wc = c.cursor()
                wc.execute(f"PREPARE pq(bigint) AS SELECT id, val, pad FROM {tname} WHERE id = $1")
                lrng = random.Random(1000 + tid)
                end_t = time.perf_counter() + CONC_DURATION
                wlats = []
                while time.perf_counter() < end_t:
                    pid = lrng.randint(1, N_ROWS)
                    s = time.perf_counter()
                    wc.execute("EXECUTE pq(%s)", (pid,))
                    wc.fetchone()
                    wlats.append((time.perf_counter() - s) * 1000.0)
                c.close()
                return wlats

            t0 = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(max_workers=nthr) as ex:
                all_l = [x for sub in ex.map(ro_worker, range(nthr)) for x in sub]
            tot = time.perf_counter() - t0
            r[f"W11_conc_ro_{nthr}t"] = summarize_lats(all_l, tot)
            print(f"  W11 RO {nthr}t:                       {r[f'W11_conc_ro_{nthr}t']['qps']} QPS, p95={r[f'W11_conc_ro_{nthr}t']['p95_ms']}ms", flush=True)

        # W11b: Concurrent PK UPDATE (4 threads, disjoint ID ranges to avoid row lock contention; retries on 40001 counted!)
        def rw_worker(tid):
            c = connect(autocommit=True, sync_commit="on")
            wc = c.cursor()
            wc.execute(f"PREPARE uq(bigint) AS UPDATE {tname} SET val = val + 1 WHERE id = $1")
            lo = tid * 10000 + 1
            hi = lo + 9999
            lrng = random.Random(2000 + tid)
            end_t = time.perf_counter() + CONC_DURATION
            wlats = []
            retries = 0
            while time.perf_counter() < end_t:
                uid = lrng.randint(lo, hi)
                s = time.perf_counter()
                try:
                    wc.execute("EXECUTE uq(%s)", (uid,))
                    wlats.append((time.perf_counter() - s) * 1000.0)
                except psycopg2.Error as e:
                    if getattr(e, "pgcode", None) == "40001":
                        retries += 1
                    else:
                        raise
            c.close()
            return wlats, retries

        t0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            outs = list(ex.map(rw_worker, range(4)))
        tot = time.perf_counter() - t0
        all_l = [x for w, _ in outs for x in w]
        tot_retries = sum(rt for _, rt in outs)
        r["W11_conc_rw_4t"] = summarize_lats(all_l, tot)
        r["W11_conc_rw_4t"]["serialization_40001_retries"] = tot_retries
        print(f"  W11 RW 4t (disjoint PKs):         {r['W11_conc_rw_4t']['qps']} TPS, p95={r['W11_conc_rw_4t']['p95_ms']}ms, 40001_retries={tot_retries}", flush=True)

        r["host_after"] = sample_host_and_rss()
        results["engines"][eng] = r
        results["plans"][eng] = plans

    # W12: Shared-heap scan pollution test for dstore_row
    # Create a tiny 100-row table in og_dstore_row while 50k rows from t_dstore_row sit in the SAME DStore row heap!
    print("\n>>> W12: DStore-Row shared-heap scan overhead test (100-row table alongside 50k-row table)", flush=True)
    w12 = {}
    for eng, clause in [("ustore", "WITH (storage_type=ustore)"), ("dstore_row", "WITH (storage_type=astore) TABLESPACE og_dstore_row")]:
        t_small = f"bench.small_{eng}"
        cur.execute(f"CREATE TABLE {t_small} (id bigint PRIMARY KEY, val bigint) {clause}")
        cur.execute(f"INSERT INTO {t_small} SELECT g, g FROM generate_series(1, 100) g")
        cur.execute("SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;")
        cur.execute(f"SELECT count(*), sum(val) FROM {t_small}")
        cur.fetchone()
        lats = []
        t_start = time.perf_counter()
        for _ in range(20):
            s = time.perf_counter()
            cur.execute(f"SELECT count(*), sum(val) FROM {t_small}")
            cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
        w12[eng] = summarize_lats(lats, time.perf_counter() - t_start)
        cur.execute("SET enable_indexscan = on; SET enable_indexonlyscan = on; SET enable_bitmapscan = on;")
        print(f"  W12 SeqScan 100-row table ({eng}): avg={w12[eng]['avg_ms']}ms, QPS={w12[eng]['qps']}", flush=True)
    results["W12_shared_heap_small_table_seqscan"] = w12

    results["meta"]["host_end"] = sample_host_and_rss()
    conn.close()

    out_path = os.path.join(OUT_DIR, "bench_results.json")
    with open(out_path, "w") as f:
        json.dump(results, f, indent=2)
    print(f"\n=== ALL BENCHMARKS DONE! Saved to {out_path} ===", flush=True)


if __name__ == "__main__":
    run_suite()
