#!/usr/bin/env python3
"""
Interleaved head-to-head Release (-O2) benchmark comparing:
  ustore vs astore vs dstore_row vs dstore_page
Runs each workload back-to-back across all 4 engines within seconds of each other
so host load swings cannot bias any single engine.
"""
import array
import concurrent.futures
import getpass
import json
import os
import random
import statistics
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
OUT_FILE = os.environ.get("BENCH_OUT_FILE", "interleaved_final_release.json")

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


def connect(sync_commit="on"):
    conn = psycopg2.connect(host=HOST, port=PORT, dbname=DB, user=USER)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET enable_default_ustore_table = off")
        cur.execute("SET enable_opfusion = off")
        cur.execute("SET query_dop = 1")
        cur.execute(f"SET synchronous_commit = {sync_commit}")
    return conn


def summarize(lats_ms, wall_s):
    s = sorted(lats_ms)
    n = len(s)
    return {
        "n": n,
        "qps": round(n / wall_s, 2),
        "avg_ms": round(statistics.mean(s), 4),
        "p95_ms": round(s[min(n - 1, int(n * 0.95))], 4),
    }


def _w11_ro_proc_worker(args):
    tid, eng = args
    cc = connect("on")
    cr = cc.cursor()
    cr.execute(f"PREPARE r_{tid}(bigint) AS SELECT id, val FROM bench_il.t_{eng} WHERE id = $1")
    r2 = random.Random(1000 + tid)
    end = time.perf_counter() + CONC_DURATION
    ls = array.array("d")
    while time.perf_counter() < end:
        pid = r2.randint(1, N_ROWS)
        s = time.perf_counter()
        cr.execute(f"EXECUTE r_{tid}(%s)", (pid,))
        cr.fetchone()
        ls.append((time.perf_counter() - s) * 1000.0)
    cc.close()
    return ls.tobytes()


def main():
    rng = random.Random(20261228)
    pk_ids = [rng.randint(1, N_ROWS) for _ in range(N_PK_POINT)]
    sec_ks = [rng.randint(1, N_ROWS // 10) for _ in range(N_SEC_POINT)]
    range_starts = [rng.randint(1, N_ROWS // 10 - 15) for _ in range(N_RANGE_Q)]
    upd_ids = [rng.randint(1, N_ROWS) for _ in range(N_AUTOCOMMIT_UPD)]

    conn = connect("on")
    cur = conn.cursor()
    cur.execute("DROP SCHEMA IF EXISTS bench_il CASCADE; CREATE SCHEMA bench_il;")

    res = {e: {} for e, _ in ENGINES}
    print(f"=== Interleaved Release Benchmark (load1={os.getloadavg()[0]:.2f}) ===", flush=True)

    # Create tables
    for eng, clause in ENGINES:
        cur.execute(f"CREATE TABLE bench_il.t_{eng} (id bigint PRIMARY KEY, k bigint NOT NULL, val bigint NOT NULL, pad text NOT NULL) {clause}")

    # W1 Bulk INSERT 50k
    print("\n--- W1 Bulk INSERT 50k ---", flush=True)
    for eng, _ in ENGINES:
        t0 = time.perf_counter()
        cur.execute(f"""
            INSERT INTO bench_il.t_{eng}
            SELECT g, ((g * 7919) % {N_ROWS // 10}) + 1, g * 3,
                   'payload_' || lpad(g::text, 8, '0') || '_' || repeat('x', 64)
            FROM generate_series(1, {N_ROWS}) AS g
        """)
        dt = time.perf_counter() - t0
        res[eng]["W1_bulk_insert_50k"] = {"total_s": round(dt, 4), "rows_per_s": round(N_ROWS / dt, 1)}
        print(f"  {eng:11s}: {dt:.4f}s ({N_ROWS/dt:.1f} r/s)", flush=True)

    # W2 CREATE INDEX 50k
    print("\n--- W2 CREATE INDEX 50k ---", flush=True)
    for eng, _ in ENGINES:
        t0 = time.perf_counter()
        cur.execute(f"CREATE INDEX idx_{eng}_k ON bench_il.t_{eng}(k)")
        dt = time.perf_counter() - t0
        cur.execute(f"ANALYZE bench_il.t_{eng}")
        res[eng]["W2_create_index_50k"] = {"total_s": round(dt, 4)}
        print(f"  {eng:11s}: {dt:.4f}s", flush=True)

    # Warmup & row count verify
    for eng, _ in ENGINES:
        cur.execute(f"SELECT count(*), sum(val) FROM bench_il.t_{eng}")
        cnt, _ = cur.fetchone()
        assert cnt == N_ROWS, f"{eng}: {cnt}"
        cur.execute(f"PREPARE pk_q_{eng}(bigint) AS SELECT id, val, pad FROM bench_il.t_{eng} WHERE id = $1")
        cur.execute(f"PREPARE sec_q_{eng}(bigint) AS SELECT id, val, pad FROM bench_il.t_{eng} WHERE k = $1")
        cur.execute(f"PREPARE rng_q_{eng}(bigint, bigint) AS SELECT count(*), sum(val) FROM bench_il.t_{eng} WHERE k BETWEEN $1 AND $2")
        cur.execute(f"PREPARE upd_q_{eng}(bigint) AS UPDATE bench_il.t_{eng} SET val = val + 1 WHERE id = $1")

    # W3a Autocommit INSERT (sync=on)
    print("\n--- W3a Autocommit INSERT (sync=on) ---", flush=True)
    cur.execute("SET synchronous_commit = on")
    for eng, _ in ENGINES:
        lats = []
        t0 = time.perf_counter()
        for i in range(N_AUTOCOMMIT_INS):
            gid = N_ROWS + 1000 + i
            s = time.perf_counter()
            cur.execute(f"INSERT INTO bench_il.t_{eng} VALUES (%s, %s, %s, %s)", (gid, (gid % 5000) + 1, gid, "auto_" + "y" * 64))
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W3a_ins_sync_on"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W3a_ins_sync_on']['qps']} TPS (avg={res[eng]['W3a_ins_sync_on']['avg_ms']}ms)", flush=True)

    # W3b Autocommit INSERT (sync=off)
    print("\n--- W3b Autocommit INSERT (sync=off) ---", flush=True)
    cur.execute("SET synchronous_commit = off")
    for eng, _ in ENGINES:
        lats = []
        t0 = time.perf_counter()
        for i in range(N_AUTOCOMMIT_INS):
            gid = N_ROWS + 10000 + i
            s = time.perf_counter()
            cur.execute(f"INSERT INTO bench_il.t_{eng} VALUES (%s, %s, %s, %s)", (gid, (gid % 5000) + 1, gid, "auto_" + "z" * 64))
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W3b_ins_sync_off"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W3b_ins_sync_off']['qps']} TPS (avg={res[eng]['W3b_ins_sync_off']['avg_ms']}ms)", flush=True)
    cur.execute("SET synchronous_commit = on")

    # W4 PK Point (1c autocommit)
    print("\n--- W4 PK Point Lookup (1c autocommit) ---", flush=True)
    for eng, _ in ENGINES:
        for pid in pk_ids[:100]:
            cur.execute(f"EXECUTE pk_q_{eng}(%s)", (pid,)); cur.fetchone()
        lats = []
        t0 = time.perf_counter()
        for pid in pk_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE pk_q_{eng}(%s)", (pid,))
            row = cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
            assert row and row[0] == pid
        res[eng]["W4_pk_point_1c"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W4_pk_point_1c']['qps']} QPS (avg={res[eng]['W4_pk_point_1c']['avg_ms']}ms)", flush=True)

    # W4b PK Point (1c in-txn)
    print("\n--- W4b PK Point Lookup (1c in-txn) ---", flush=True)
    for eng, _ in ENGINES:
        cur.execute("BEGIN")
        lats = []
        t0 = time.perf_counter()
        for pid in pk_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE pk_q_{eng}(%s)", (pid,))
            row = cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
            assert row and row[0] == pid
        cur.execute("COMMIT")
        res[eng]["W4b_pk_point_intxn"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W4b_pk_point_intxn']['qps']} QPS (avg={res[eng]['W4b_pk_point_intxn']['avg_ms']}ms)", flush=True)

    # W5 SecIdx Lookup (~10r)
    print("\n--- W5 SecIdx Lookup (~10r, 1c) ---", flush=True)
    cur.execute("SET enable_seqscan = off; SET enable_bitmapscan = off;")
    for eng, _ in ENGINES:
        for sk in sec_ks[:50]:
            cur.execute(f"EXECUTE sec_q_{eng}(%s)", (sk,)); cur.fetchall()
        lats = []
        t0 = time.perf_counter()
        for sk in sec_ks:
            s = time.perf_counter()
            cur.execute(f"EXECUTE sec_q_{eng}(%s)", (sk,))
            cur.fetchall()
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W5_sec_idx_10r"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W5_sec_idx_10r']['qps']} QPS (avg={res[eng]['W5_sec_idx_10r']['avg_ms']}ms)", flush=True)

    # W6 Range Scan (~100r)
    print("\n--- W6 Range Scan (~100r, 1c) ---", flush=True)
    for eng, _ in ENGINES:
        for rs in range_starts[:10]:
            cur.execute(f"EXECUTE rng_q_{eng}(%s, %s)", (rs, rs + 9)); cur.fetchone()
        lats = []
        t0 = time.perf_counter()
        for rs in range_starts:
            s = time.perf_counter()
            cur.execute(f"EXECUTE rng_q_{eng}(%s, %s)", (rs, rs + 9))
            cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W6_range_100r"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W6_range_100r']['qps']} QPS (avg={res[eng]['W6_range_100r']['avg_ms']}ms)", flush=True)
    cur.execute("SET enable_seqscan = on; SET enable_bitmapscan = on;")

    # W7 SeqScan 50k
    print("\n--- W7 SeqScan 50k (1c) ---", flush=True)
    cur.execute("SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;")
    for eng, _ in ENGINES:
        cur.execute(f"SELECT count(*), sum(val) FROM bench_il.t_{eng}"); cur.fetchone()
        lats = []
        t0 = time.perf_counter()
        for _ in range(N_SEQ_RUNS):
            s = time.perf_counter()
            cur.execute(f"SELECT count(*), sum(val) FROM bench_il.t_{eng}")
            cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W7_seq_scan_50k"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W7_seq_scan_50k']['qps']} QPS (avg={res[eng]['W7_seq_scan_50k']['avg_ms']}ms)", flush=True)
    cur.execute("SET enable_indexscan = on; SET enable_indexonlyscan = on; SET enable_bitmapscan = on;")

    # W8a UPDATE PK (sync=on)
    print("\n--- W8a Autocommit UPDATE PK (sync=on) ---", flush=True)
    cur.execute("SET synchronous_commit = on")
    for eng, _ in ENGINES:
        lats = []
        t0 = time.perf_counter()
        for uid in upd_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE upd_q_{eng}(%s)", (uid,))
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W8a_upd_sync_on"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W8a_upd_sync_on']['qps']} TPS (avg={res[eng]['W8a_upd_sync_on']['avg_ms']}ms)", flush=True)

    # W8b UPDATE PK (sync=off)
    print("\n--- W8b Autocommit UPDATE PK (sync=off) ---", flush=True)
    cur.execute("SET synchronous_commit = off")
    for eng, _ in ENGINES:
        lats = []
        t0 = time.perf_counter()
        for uid in upd_ids:
            s = time.perf_counter()
            cur.execute(f"EXECUTE upd_q_{eng}(%s)", (uid,))
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W8b_upd_sync_off"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W8b_upd_sync_off']['qps']} TPS (avg={res[eng]['W8b_upd_sync_off']['avg_ms']}ms)", flush=True)
    cur.execute("SET synchronous_commit = on")

    # W9 Batch UPDATE 5k
    print("\n--- W9 Batch UPDATE 5k (1 txn) ---", flush=True)
    for eng, _ in ENGINES:
        t0 = time.perf_counter()
        cur.execute(f"UPDATE bench_il.t_{eng} SET val = val + 1 WHERE id BETWEEN 1 AND {N_BATCH_UPD}")
        dt = time.perf_counter() - t0
        res[eng]["W9_batch_upd_5k"] = {"total_s": round(dt, 4), "rows_per_s": round(N_BATCH_UPD / dt, 1)}
        print(f"  {eng:11s}: {dt:.4f}s ({N_BATCH_UPD/dt:.1f} r/s)", flush=True)

    # W10 DELETE PK (sync=on)
    print("\n--- W10 Autocommit DELETE PK (sync=on) ---", flush=True)
    for eng, _ in ENGINES:
        lats = []
        t0 = time.perf_counter()
        for i in range(N_AUTOCOMMIT_DEL):
            s = time.perf_counter()
            cur.execute(f"DELETE FROM bench_il.t_{eng} WHERE id = %s", (N_ROWS + 10000 + i,))
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W10_del_sync_on"] = summarize(lats, time.perf_counter() - t0)
        print(f"  {eng:11s}: {res[eng]['W10_del_sync_on']['qps']} TPS (avg={res[eng]['W10_del_sync_on']['avg_ms']}ms)", flush=True)

    # W11 RO 4t / 8t (ProcessPoolExecutor avoids Python single-process GIL ceiling at ~85k QPS!)
    for nthr in (4, 8):
        print(f"\n--- W11 RO {nthr}t ---", flush=True)
        for eng, _ in ENGINES:
            with concurrent.futures.ProcessPoolExecutor(nthr) as ex:
                t0 = time.perf_counter()
                outs = list(ex.map(_w11_ro_proc_worker, [(i, eng) for i in range(nthr)]))
                wall_s = time.perf_counter() - t0
            all_l = array.array("d")
            for chunk in outs:
                all_l.frombytes(chunk)
            res[eng][f"W11_ro_{nthr}t"] = summarize(all_l, wall_s)
            print(f"  {eng:11s}: {res[eng][f'W11_ro_{nthr}t']['qps']} QPS (p95={res[eng][f'W11_ro_{nthr}t']['p95_ms']}ms)", flush=True)

    # W11 RW 4t (disjoint PKs, sync=on)
    print("\n--- W11 RW 4t (disjoint PKs, sync=on) ---", flush=True)
    for eng, _ in ENGINES:
        def rw_w(tid, eng=eng):
            cc = connect("on"); cr = cc.cursor()
            cr.execute(f"PREPARE u_{tid}(bigint) AS UPDATE bench_il.t_{eng} SET val = val + 1 WHERE id = $1")
            r2 = random.Random(2000 + tid)
            lo = tid * 10000 + 1; hi = (tid + 1) * 10000
            end = time.perf_counter() + CONC_DURATION
            ls = []; retries = 0
            while time.perf_counter() < end:
                pid = r2.randint(lo, hi)
                s = time.perf_counter()
                try:
                    cr.execute(f"EXECUTE u_{tid}(%s)", (pid,))
                    ls.append((time.perf_counter() - s) * 1000.0)
                except psycopg2.Error as e:
                    if e.pgcode == "40001": retries += 1
                    else: raise
            cc.close()
            return ls, retries
        t0 = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(4) as ex:
            outs = list(ex.map(rw_w, range(4)))
        all_l = [x for w, _ in outs for x in w]
        retries = sum(rt for _, rt in outs)
        res[eng]["W11_rw_4t"] = summarize(all_l, time.perf_counter() - t0)
        res[eng]["W11_rw_4t"]["retries_40001"] = retries
        print(f"  {eng:11s}: {res[eng]['W11_rw_4t']['qps']} TPS (p95={res[eng]['W11_rw_4t']['p95_ms']}ms, 40001={retries})", flush=True)

    # W12 Small-table SeqScan (100 rows alongside 50k-row table)
    print("\n--- W12 Small-table 100r SeqScan ---", flush=True)
    for eng, clause in [("ustore", "WITH (storage_type=ustore)"), ("dstore_row", "WITH (storage_type=astore) TABLESPACE og_dstore_row")]:
        cur.execute(f"CREATE TABLE bench_il.small_{eng}(id bigint PRIMARY KEY, val bigint) {clause}")
        cur.execute(f"INSERT INTO bench_il.small_{eng} SELECT g, g FROM generate_series(1, 100) g")
        cur.execute("SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;")
        cur.execute(f"SELECT count(*), sum(val) FROM bench_il.small_{eng}"); cur.fetchone()
        lats = []
        t0 = time.perf_counter()
        for _ in range(30):
            s = time.perf_counter()
            cur.execute(f"SELECT count(*), sum(val) FROM bench_il.small_{eng}"); cur.fetchone()
            lats.append((time.perf_counter() - s) * 1000.0)
        res[eng]["W12_small_seqscan"] = summarize(lats, time.perf_counter() - t0)
        cur.execute("SET enable_indexscan = on; SET enable_indexonlyscan = on; SET enable_bitmapscan = on;")
        print(f"  {eng:11s}: {res[eng]['W12_small_seqscan']['qps']} QPS (avg={res[eng]['W12_small_seqscan']['avg_ms']}ms)", flush=True)

    conn.close()
    out_path = os.path.join(OUT_DIR, OUT_FILE)
    with open(out_path, "w") as out_fp:
        json.dump({"load1_end": round(os.getloadavg()[0], 2), "engines": res}, out_fp, indent=2)
    print(f"\n=== INTERLEAVED FINAL BENCHMARK SAVED TO {out_path} ===", flush=True)


if __name__ == "__main__":
    main()
