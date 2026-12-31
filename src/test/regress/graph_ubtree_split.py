"""Stress bigint UBTree leaf splits with equal keys and out-of-order batches."""
from concurrent.futures import ThreadPoolExecutor
from graph_adj_v10 import check, connect, plan, SCHEMA


def writer(worker):
    c = connect()
    try:
        for batch in range(40):
            # Increasing groups, repeated tuples across workers and reversed order.
            base = 256 * batch
            order = range(256) if batch % 3 else reversed(range(256))
            rows = []
            for offset in order:
                seq = base + offset
                endpoint = -11 if batch % 5 == 0 else seq // 4
                rows.append(f"({worker * 10240 + seq},{endpoint},{(seq * 313 + worker) % 257})")
            c.q("INSERT INTO split_edges VALUES " + ",".join(rows))
    finally:
        c.close()


def verify(c, expected):
    for key, index in (("src", "split_src"), ("dst", "split_dst")):
        for where in (f"{key} >= -11", f"{key} = 0", f"{key} = -11", f"{key} BETWEEN 60 AND 205"):
            sql = "SELECT id,src,dst FROM split_edges WHERE " + where
            c.q("SET enable_seqscan=on; SET enable_indexscan=off; SET enable_indexonlyscan=off")
            reference = sorted(c.q(sql))
            if ">=" in where:
                check(len(reference) == expected, (where, len(reference), expected))
            c.q("SET enable_seqscan=off; SET enable_indexscan=on; SET enable_indexonlyscan=on")
            sql = sql.replace("SELECT ", f"SELECT /*+ indexonlyscan(split_edges {index}) */ ", 1)
            p = plan(c, sql)
            check("Index Only Scan using " + index in p, p)
            rows = sorted(c.q(sql))
            check(rows == reference, (where, len(reference), len(rows)))


def run(c):
    c.q("SET enable_bitmapscan=off")
    c.q("CREATE TABLE split_edges(id bigint NOT NULL,src bigint NOT NULL,dst bigint NOT NULL) "
        "WITH(storage_type=ustore)")
    c.q("CREATE INDEX split_src ON split_edges USING ubtree(src) INCLUDE(dst,id)")
    c.q("CREATE INDEX split_dst ON split_edges USING ubtree(dst) INCLUDE(src,id)")
    c.q("INSERT INTO split_edges VALUES(-1,-11,0)")
    c.q("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    check(c.q("SELECT count(*) FROM split_edges") == [('1',)], "wrong seed")
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(writer, range(4)))
    check(c.q("SELECT count(*) FROM split_edges WHERE src >= -11") == [('1',)], "snapshot changed")
    c.q("COMMIT")
    c.q("ANALYZE split_edges")
    verify(c, 40961)
    c.q("BEGIN")
    c.q("SAVEPOINT keep_rows")
    c.q("DELETE FROM split_edges WHERE src=-11")
    c.q("ROLLBACK TO SAVEPOINT keep_rows")
    c.q("UPDATE split_edges SET src=0 WHERE dst=77")
    c.q("DELETE FROM split_edges WHERE dst=12")
    c.q("COMMIT")
    c.q("VACUUM ANALYZE split_edges")
    expected = 40961 - sum((seq * 313 + worker) % 257 == 12
                           for worker in range(4) for seq in range(10240))
    verify(c, expected)
    print("PASS concurrent split writes, 40961 rows, two covering indexes, 16 result comparisons, "
          "snapshot, savepoint, update, delete and vacuum")


if __name__ == "__main__":
    conn = connect()
    conn.q("CREATE SCHEMA " + SCHEMA)
    try:
        run(conn)
    finally:
        try:
            conn.q("ROLLBACK")
            conn.q("DROP SCHEMA " + SCHEMA + " CASCADE")
        finally:
            conn.close()
