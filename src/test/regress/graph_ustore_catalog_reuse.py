#!/usr/bin/env python3
"""Check catalog btree workspace lifetime on a dedicated thread-pool instance.

Use the GAUSSHOME, OG_GRAPH_SOCK, OG_GRAPH_PORT and OG_GRAPH_DB settings
from graph_ustore_p8_concurrency.py. Run with access to gs_session_memory_context
and at least eight client connections plus the observer. Four workers suffice.
"""
from concurrent.futures import ThreadPoolExecutor
import secrets
import time

from graph_ustore_p8_concurrency import Conn


def setup(observer, schema):
    observer.q(f"SET search_path = {schema},public")
    observer.q("CREATE TABLE v(id bigint PRIMARY KEY) WITH(storage_type=ustore)")
    observer.q("INSERT INTO v SELECT generate_series(1,300)")
    observer.q("CREATE TABLE e(id bigint PRIMARY KEY,src bigint NOT NULL,"
               "dst bigint NOT NULL) WITH(storage_type=ustore)")
    observer.q("CREATE INDEX ga ON e USING graph_adj(src,dst) INCLUDE(id)")
    observer.q("INSERT INTO e SELECT i,i,i+1 FROM generate_series(1,299) i")
    observer.q("CREATE PROPERTY GRAPH g VERTEX TABLES(v KEY(id) LABEL v) "
               "EDGE TABLES(e KEY(id) SOURCE KEY(src) REFERENCES v(id) "
               "DESTINATION KEY(dst) REFERENCES v(id) LABEL e)")
    observer.q("ANALYZE v")
    observer.q("ANALYZE e")


def worker(conn, offset, schema):
    conn.q(f"SET search_path = {schema},public")
    conn.q("SET enable_graph_btree = on")
    conn.q("SET plan_cache_mode = force_generic_plan")
    conn.q("PREPARE hop(bigint) AS SELECT z FROM GRAPH_TABLE(g MATCH "
           "(a IS v WHERE a.id=$1)-[x IS e]->(b IS v)-[y IS e]->(d IS v) "
           "COLUMNS(d.id AS z)) AS gt")
    conn.q("PREPARE edge_sum(bigint) AS SELECT coalesce(sum(dst),0) FROM e WHERE src=$1")
    sid = conn.q("SELECT pg_current_sessid()")[0][0]
    workers = set()
    for i in range(16):
        key = offset * 16 + i + 1
        assert conn.q(f"EXECUTE hop({key})") == [(str(key + 2),)]
        assert conn.q(f"EXECUTE edge_sum({key})") == [(str(key + 1),)]
        current, tid, count = conn.q("SELECT pg_current_sessid(),pg_backend_pid(),count(*) "
                                     "FROM pg_class WHERE oid='e'::regclass")[0]
        assert current == sid and count == '1'
        workers.add(tid)
        if i in (0, 8):
            try:
                conn.q("SELECT 1 / (oid::int-oid::int) FROM pg_class WHERE oid=1259")
            except RuntimeError as exc:
                if 'division by zero' not in str(exc).lower():
                    raise
            else:
                raise AssertionError("expected division error while scanning pg_class")
    return sid, len(workers)


def check_round(observer, schema):
    def workspaces():
        rows = observer.q("SELECT sessid FROM gs_session_memory_context "
                          "WHERE contextname='Catalog btree scan workspace'")
        return [row[0].rsplit('.', 1)[-1] for row in rows if row[0].rsplit('.', 1)[-1] in sessions]

    clients = []
    try:
        for _ in range(8):
            clients.append(Conn())
        with ThreadPoolExecutor(max_workers=len(clients)) as pool:
            tasks = [pool.submit(worker, c, i, schema) for i, c in enumerate(clients)]
            results = [t.result(timeout=60) for t in tasks]
        sessions = {sid for sid, _ in results}
        assert len(sessions) == len(clients)
        actual = workspaces()
        assert sorted(actual) == sorted(sessions), (sessions, actual)
        print("workers by session", [n for _, n in results])
    finally:
        for conn in clients:
            conn.close()
    deadline = time.monotonic() + 5
    while workspaces():
        if time.monotonic() > deadline:
            raise AssertionError("catalog workspace survived disconnect")
        time.sleep(0.1)


def main():
    if not __debug__:
        raise RuntimeError("assertions must be enabled")
    observer = Conn()
    schema = 'graph_catalog_' + secrets.token_hex(6)
    try:
        assert observer.q("SHOW enable_thread_pool") == [('on',)]
        observer.q(f"CREATE SCHEMA {schema}")
        try:
            setup(observer, schema)
            for _ in range(2):
                check_round(observer, schema)
        finally:
            observer.q(f"DROP SCHEMA {schema} CASCADE")
    finally:
        observer.close()
    print("PASS 16 sessions, 256 query groups, 32 error recoveries, two teardown checks")


if __name__ == '__main__':
    main()
