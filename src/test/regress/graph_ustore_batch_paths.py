#!/usr/bin/env python3
"""SQL/PGQ parameter and Ustore INSERT checks. Use the P8 connection variables
GAUSSHOME, OG_GRAPH_SOCK, OG_GRAPH_PORT, OG_GRAPH_DB on a dedicated test DB.
Use --baseline only to compare results on a server without batch planning.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
import re
import secrets
import time

from graph_ustore_p8_concurrency import Conn


def insert(rows):
    return "INSERT INTO e(id,src,dst) VALUES " + ",".join(
        "(%d,%d,%d)" % row for row in rows)


def expect_duplicate(conn, stmt):
    try:
        conn.q(stmt)
    except RuntimeError as exc:
        if 'duplicate key' not in str(exc).lower():
            raise
        return
    raise AssertionError("duplicate key accepted")


def check_edges(c, expected):
    rows = c.q("SELECT id,src,dst FROM e ORDER BY id")
    assert [tuple(map(int, row)) for row in rows] == sorted(expected)
    for vertex, direction, pos in [(2, 'out', 1), (7, 'in', 2), (3, 'out', 1)]:
        paths = c.q("SELECT edge_ids[1], end_vertex FROM pg_catalog.graph_paths("
                    f"'g'::regclass,'e',{vertex}::bigint,NULL::bigint,1,1,"
                    f"'paths','walk','{direction}',1) ORDER BY 1")
        want = sorted((r[0], r[3-pos]) for r in expected if r[pos] == vertex)
        assert [tuple(map(int, row)) for row in paths] == want, direction


def check_reads(c, baseline):
    c.q("SET plan_cache_mode=force_generic_plan")
    c.q("SET work_mem='4MB'")
    query = """SELECT DISTINCT z FROM GRAPH_TABLE(g MATCH
        (a IS v WHERE a.id=$1)-[x IS e]->(b IS v)-[y IS e]->(d IS v)
        COLUMNS(d.id AS z)) AS gt"""
    inverse = query.replace('-[x IS e]->', '<-[x IS e]-').replace(
        '-[y IS e]->', '<-[y IS e]-')
    for name, stmt, k, v in [('outp', query, 'src', 'dst'),
                              ('inp', inverse, 'dst', 'src')]:
        c.q(f"PREPARE {name}(bigint) AS {stmt}")
        for anchor in (1, 7, 989999, 'NULL', 1):
            rows = c.q(f"EXECUTE {name}({anchor})")
            want = c.q(f"SELECT DISTINCT y.{v} FROM e x JOIN e y ON x.{v}=y.{k} "
                       f"WHERE x.{k}={anchor}::bigint")
            assert sorted(rows) == sorted(want), (name, anchor)
        if not baseline:
            anchor = 1 if name == 'outp' else 7
            plan = '\n'.join(r[0] for r in c.q(
                f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) EXECUTE {name}({anchor})"))
            assert 'Graph Prefix Representation: exact-k WALK endpoint sets' in plan, plan
            assert re.search(r'Stage 2 Array Probes: edge_batches=[1-9]', plan), plan
    # Reject both a missing intermediate vertex and missing final vertices.
    # The prepared scan must see our DELETE, then see the rows again on rollback.
    c.q("BEGIN")
    c.q("DELETE FROM v WHERE id=3 OR id BETWEEN 4200 AND 4455")
    rows = c.q("EXECUTE outp(1)")
    want = c.q("SELECT DISTINCT y.dst FROM e x JOIN e y ON x.dst=y.src "
               "JOIN v m ON m.id=x.dst JOIN v z ON z.id=y.dst WHERE x.src=1")
    assert sorted(rows) == sorted(want)
    c.q("ROLLBACK")
    assert len(c.q("EXECUTE outp(1)")) > len(rows)
    # Do not discard a second distinct parameter on the source or a real edge filter.
    for n, pred in enumerate(('x.src=$2', 'x.id<$2', 'x.dst=$2')):
        stmt = query.replace('[x IS e]', f'[x IS e WHERE {pred}]')
        c.q(f"PREPARE filter{n}(bigint,bigint) AS {stmt}")
        for val in (1, 2, 100, 'NULL'):
            rows = c.q(f"EXECUTE filter{n}(1,{val})")
            clause = pred.replace('$2', str(val)+'::bigint')
            want = c.q("SELECT DISTINCT y.dst FROM e x JOIN e y ON x.dst=y.src "
                       f"WHERE x.src=1 AND {clause}")
            assert sorted(rows) == sorted(want), (pred, val)
    c.q("SET work_mem='96MB'")
    # No DISTINCT: repeated paths and parallel edges must survive.
    c.q("PREPARE bag(bigint) AS " + query.replace('SELECT DISTINCT', 'SELECT'))
    rows = c.q("EXECUTE bag(1)")
    assert sorted(rows) == sorted(c.q(
        "SELECT y.dst FROM e x JOIN e y ON x.dst=y.src WHERE x.src=1"))


def wait_for_pk_conflict(c, writer, task):
    # UBTreeCheckUnique waits for a ShareLock on the inserting transaction.
    # A pending Python future alone could just mean the worker hasn't run.
    query = f"""SELECT 1 FROM pg_catalog.pg_locks w
        JOIN pg_catalog.pg_locks h ON w.transactionid = h.transactionid
        WHERE w.locktype = 'transactionid' AND h.locktype = 'transactionid'
          AND w.sessionid = {writer} AND h.sessionid = pg_catalog.pg_current_sessid()
          AND w.mode = 'ShareLock' AND NOT w.granted
          AND h.mode = 'ExclusiveLock' AND h.granted LIMIT 1"""
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if task.done():
            task.result()
            raise AssertionError("conflicting writer completed before lock release")
        if c.q(query):
            return
        time.sleep(0.01)
    raise AssertionError(f"no conflicting transaction lock observed for session {writer}")


def check_conflicts(c, other, expected):
    rows = [(50000+i, 2, 7) for i in range(300)]
    for index in (10, 275):
        clash = rows.copy()
        clash[index] = rows[0]
        expect_duplicate(c, insert(clash))
    expect_duplicate(c, insert(rows + [expected[0]]))
    check_edges(c, expected)
    c.q("BEGIN")
    c.q(insert(rows))
    check_edges(c, expected + rows)
    c.q("ROLLBACK")
    check_edges(c, expected)
    writer = int(other.q("SELECT pg_catalog.pg_current_sessid()")[0][0])
    with ThreadPoolExecutor(max_workers=1) as pool:
        for release in ('COMMIT', 'ROLLBACK'):
            c.q("BEGIN")
            c.q(insert([rows[-1]]))
            if release == 'COMMIT':
                task = pool.submit(expect_duplicate, other, insert(rows))
            else:
                task = pool.submit(other.q, insert(rows))
            try:
                wait_for_pk_conflict(c, writer, task)
            except BaseException:
                # Release the blocker before the pool waits for its worker.
                c.q("ROLLBACK")
                raise
            c.q(release)
            task.result(timeout=10)
            check_edges(c, expected + ([rows[-1]] if release == 'COMMIT' else rows))
            c.q("DELETE FROM e WHERE id>=50000")
    check_edges(c, expected)


def check_fallbacks(c, expected):
    c.q("CREATE SEQUENCE seen_expr START 1 CACHE 1")
    # A duplicate on the first row must fail before the second side effect.
    expr = ",".join(f"({i},nextval('seen_expr'),7)" for i in range(1, 33))
    expect_duplicate(c, "INSERT INTO e(id,src,dst) VALUES " + expr)
    assert c.q("SELECT currval('seen_expr')") == [('1',)]
    c.q("BEGIN")
    c.q("SAVEPOINT before_batch")
    rows = [(60000+i, 2, 7) for i in range(200)]
    expect_duplicate(c, insert(rows + [expected[0]]))
    c.q("ROLLBACK TO SAVEPOINT before_batch")
    check_edges(c, expected)
    got = c.q(insert(rows) + " RETURNING id")
    assert sorted(int(r[0]) for r in got) == [r[0] for r in rows]
    c.q("ROLLBACK")
    check_edges(c, expected)
    # Force a second unique index on a table with otherwise eligible columns.
    c.q("CREATE TABLE u(id bigint PRIMARY KEY,src bigint NOT NULL,"
        "dst bigint NOT NULL UNIQUE) WITH(storage_type=ustore)")
    c.q("CREATE INDEX ux ON u USING ubtree(src) INCLUDE(dst,id)")
    bad = [(i, 2, i % 160) for i in range(1, 201)]
    expect_duplicate(c, insert(bad).replace('INTO e(', 'INTO u('))
    assert c.q("SELECT count(*) FROM u") == [('0',)]


def exercise(layout, baseline):
    schema = f"graph_batch_{os.getpid()}_{secrets.token_hex(4)}"
    c, other = Conn(), Conn()
    created = False
    try:
        c.q(f"CREATE SCHEMA {schema}")
        created = True
        for d in (c, other):
            d.q(f"SET search_path={schema},public")
            d.q("SET enable_graph_btree=on")
        c.q("CREATE TABLE v(id bigint PRIMARY KEY) WITH(storage_type=ustore)")
        c.q("INSERT INTO v SELECT generate_series(1,9000)")
        c.q("CREATE TABLE e(id bigint PRIMARY KEY,src bigint NOT NULL,"
            "dst bigint NOT NULL) WITH(storage_type=ustore)")
        if layout == 'adj':
            c.q("CREATE INDEX ga ON e USING graph_adj(src,dst) INCLUDE(id)")
        else:
            c.q("CREATE INDEX fwd ON e USING ubtree(src) INCLUDE(dst,id)")
            c.q("CREATE INDEX rev ON e USING ubtree(dst) INCLUDE(src,id)")
        c.q("CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id) LABEL v) "
            "EDGE TABLES(e KEY(id) SOURCE KEY(src) REFERENCES v(id) "
            "DESTINATION KEY(dst) REFERENCES v(id) LABEL e)")
        expected = [(1, 1, 2), (2, 1, 3), (3, 1, 2), (4, 2, 7), (5, 3, 7), (6, 2, 2)]
        expected.extend((20+i, 2+i%2, 8000-i) for i in range(6000))
        expected.extend((10000+i, 2, 7) for i in range(512))
        # Spread input keys so a generic plan can cost a selective anchor lookup.
        expected.extend((20000+i, i, i+1) for i in range(1000, 8000))
        for i in range(0, len(expected), 200):
            c.q(insert(expected[i:i+200]))
        c.q("ANALYZE v")
        c.q("ANALYZE e")
        check_edges(c, expected)
        check_reads(c, baseline)
        check_conflicts(c, other, expected)
        check_fallbacks(c, expected)
        print('PASS', layout, 'parameter reuse, visibility, rollback, concurrent conflicts, fallbacks')
    finally:
        other.close()
        try:
            if created:
                c.q('ROLLBACK')
                c.q(f"DROP SCHEMA {schema} CASCADE")
        finally:
            c.close()


if __name__ == '__main__':
    if not __debug__:
        raise RuntimeError("assertions must be enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', action='store_true')
    args = parser.parse_args()
    for am in ('btree', 'adj'):
        exercise(am, args.baseline)
