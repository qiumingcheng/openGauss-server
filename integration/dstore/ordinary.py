"""Exercise the native DStore smgr on a private, identified openGauss instance."""
import concurrent.futures
import json
import os
from pathlib import Path
import secrets
import time

import psycopg2

def connect():
    session = psycopg2.connect(dbname="postgres", connect_timeout=10)
    session.autocommit = True
    with session.cursor() as c:
        c.execute("SELECT current_setting('data_directory'),current_setting('port')")
        if c.fetchone() != (os.environ["PGDATA"], os.environ["PGPORT"]):
            raise RuntimeError("server mismatch")
        c.execute("SET enable_default_ustore_table=off; SET statement_timeout=30000;"
                  "SET default_transaction_isolation='read committed'; SET query_dop=1")
    return session

def run(db, sql):
    with db.cursor() as c:
        c.execute(sql)
        return c.fetchall() if c.description else c.statusmessage

def expect(value, expected):
    if value != expected:
        raise AssertionError((value, expected))
    print("PASS", str(value)[:200], flush=True)

def test():
    db = connect()
    other = connect()
    prefix = "ds_" + secrets.token_hex(4)
    print("schema", prefix, flush=True)
    def q(sql):
        print(sql, flush=True)
        return run(db, sql)
    def b(sql):
        return run(other, sql)
    q(f"CREATE SCHEMA {prefix}")
    try:
        q(f"SET search_path={prefix},public")
        b(f"SET search_path={prefix},public")
        q("CREATE TABLE a(i int primary key, v int) WITH(storage_type=astore)")
        q("CREATE TABLE u(i int primary key, v int) WITH(storage_type=ustore)")
        q("CREATE TABLE d(i int primary key USING INDEX TABLESPACE og_dstore, v int, note text) TABLESPACE og_dstore")
        q("INSERT INTO a VALUES(1,10)")
        q("INSERT INTO u VALUES(1,10)")
        q("INSERT INTO d SELECT i,i*10,CASE WHEN i%2=0 THEN NULL ELSE 'd-'||i END FROM generate_series(1,1000) i")
        q("CREATE INDEX d_v ON d(v) TABLESPACE og_dstore")
        q("ANALYZE d")
        expect(q("SELECT count(*),sum(v),count(note) FROM d"), [(1000,5005000,500)])
        expect(q("SELECT count(*) FROM pg_class WHERE relnamespace=(SELECT oid FROM pg_namespace WHERE nspname=current_schema()) "
                 "AND relname IN ('d','d_pkey','d_v') AND reltablespace=16237"), [(3,)])
        q("SET enable_seqscan=off; SET enable_bitmapscan=off")
        plan=q("EXPLAIN (ANALYZE,COSTS OFF) SELECT note FROM d WHERE v=110")
        print(plan)
        expect(any("Index Scan" in row[0] and "d_v" in row[0] for row in plan), True)
        expect(q("SELECT note FROM d WHERE v=110"), [("d-11",)])
        q("BEGIN")
        for table in ["a","u","d"]:
            q(f"UPDATE {table} SET v=30 WHERE i=1")
        q("SAVEPOINT first_change")
        q("UPDATE d SET v=80 WHERE i=1")
        q("DELETE FROM d WHERE i=11")
        q("ROLLBACK TO first_change")
        expect(q("SELECT v FROM d WHERE i IN (1,11) ORDER BY i"), [(30,),(110,)])
        expect(b("SELECT v FROM d WHERE i=1"), [(10,)])
        q("COMMIT")
        mixed = "SELECT a.v,u.v,d.v FROM a JOIN u USING(i) JOIN d USING(i) WHERE i=1"
        expect(b(mixed), [(30,30,30)])
        q("BEGIN")
        for table in ["d","u","a"]:
            q(f"DELETE FROM {table} WHERE i=1")
        q("ROLLBACK")
        expect(b(mixed), [(30,30,30)])
        q("BEGIN")
        q("UPDATE a SET v=80; UPDATE u SET v=80; UPDATE d SET v=80 WHERE i=1")
        try:
            q("INSERT INTO d VALUES(1,80,NULL)")
            raise AssertionError("duplicate accepted")
        except psycopg2.Error as err:
            expect(err.pgcode,"23505")
        q("ROLLBACK")
        expect(b(mixed), [(30,30,30)])
        b("BEGIN ISOLATION LEVEL REPEATABLE READ")
        expect(b("SELECT v FROM d WHERE i=1"), [(30,)])
        q("UPDATE d SET v=31 WHERE i=1")
        expect(b("SELECT v FROM d WHERE i=1"), [(30,)])
        b("COMMIT")
        expect(b("SELECT v FROM d WHERE i=1"), [(31,)])
        waiter=b("SELECT pg_backend_pid()")[0][0]
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            for condition,count in [("v=31",0), ("v>=31",1)]:
                q("BEGIN")
                try:
                    q("UPDATE d SET v=v+1 WHERE i=1")
                    future=pool.submit(b, "UPDATE d SET v=v+100 WHERE i=1 AND "+condition)
                    for _ in range(150):
                        if run(db,"SELECT count(*) FROM pg_locks WHERE NOT granted AND pid="+str(waiter))[0][0]:
                            break
                        if future.done():
                            raise AssertionError(future.result())
                        time.sleep(.02)
                    else:
                        raise AssertionError("no row lock wait")
                    q("COMMIT")
                finally:
                    if not future.done():
                        run(db,"ROLLBACK")
                expect(future.result(), "UPDATE "+str(count))
        expect(q("SELECT v FROM d WHERE i=1"), [(133,)])
        expect(q("SELECT note FROM d WHERE v=133"), [("d-1",)])
        q("ALTER TABLE d ADD COLUMN extra int DEFAULT 9")
        q("ALTER TABLE d RENAME TO live")
        expect(q("SELECT count(*) FROM live WHERE extra=9"), [(1000,)])
        q("BEGIN; TRUNCATE live")
        expect(q("SELECT count(*) FROM live"), [(0,)])
        q("ROLLBACK")
        q("DELETE FROM live WHERE i>800")
        q("VACUUM ANALYZE live")
        q("REINDEX TABLE live")
        expect(q("SELECT count(*),sum(v) FROM live"), [(800,3204123)])
        q("CREATE TABLE recycle(x int) TABLESPACE og_dstore")
        q("INSERT INTO recycle VALUES(3)")
        q("CHECKPOINT")
        q("DROP TABLE recycle")
        q("CREATE TABLE recycle(x int) TABLESPACE og_dstore")
        expect(q("SELECT * FROM recycle"), [])
        q("BEGIN; CREATE TABLE cancel_ddl(i int) TABLESPACE og_dstore; ROLLBACK")
        expect(q("SELECT count(*) FROM pg_class WHERE relname='cancel_ddl'"), [(0,)])
        q("CHECKPOINT")
        for item in q("SELECT oid,relfilenode,pg_relation_filepath(oid) FROM pg_class WHERE oid='live'::regclass"):
            print(item)
            expect((Path(os.environ['PGDATA'])/item[2]).stat().st_size,0)
        print("PASS ordinary",prefix,flush=True)
    finally:
        other.close()
        db.close()

if __name__ == "__main__":
    test()
