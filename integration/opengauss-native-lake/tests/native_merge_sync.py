#!/usr/bin/env python3
"""Isolated native lake MERGE regression for SQL 0.75.

Supply PGHOST (local socket), PGPORT, PGUSER, PGDATA and a private --work
directory on the server. Run with psycopg2. Each run creates new databases
and a private storage directory and keeps them for inspection.
"""
import argparse
import concurrent.futures
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import tempfile
import time
import traceback
import xml.etree.ElementTree as ET

import psycopg2
from psycopg2.extras import register_default_json

from native_cost_ledger import unique_object

SHAPE = '(id int, txt text, flag int)'
PARTITION_SHAPE = '(shard int,id int,val int)'
OPTIONS = " SERVER lake_srv OPTIONS(binding_mode 'create',lake_schema 'main')"
STAR = ' WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *'
SYNC = STAR + ' WHEN NOT MATCHED BY SOURCE THEN DELETE'
CASES = ['basic', 'actions', 'explain', 'mapping', 'nulls', 'errors', 'legacy', 'epq', 'mixed', 'partition', 'batch',
         'micro', 'large']


def connect(db):
    conn = psycopg2.connect(dbname=db, connect_timeout=10)
    conn.autocommit = True
    with conn.cursor() as c:
        c.execute("SET default_transaction_isolation='read committed'; SET statement_timeout=180000; "
                  "SET query_dop=1; SET enable_default_ustore_table=off")
    return conn


def run(conn, statement, params=None):
    with conn.cursor() as c:
        c.execute(statement, params)
        return c.fetchall() if c.description else c.statusmessage


class Suite:
    def __init__(self, args):
        self.args = args
        self.root = Path(tempfile.mkdtemp(prefix='merge-', dir=args.work.resolve()))
        self.token = secrets.token_hex(5)
        self.db = 'lake_merge_' + self.token
        self.owner = 'merge_owner_' + self.token
        self.admin = connect('postgres')
        server = run(self.admin, "SELECT version(),current_setting('port'),current_setting('data_directory'),"
                                 "pg_postmaster_start_time()::text")[0]
        if Path(server[2]).resolve() != Path(os.environ['PGDATA']).resolve() or server[1] != os.environ['PGPORT']:
            raise RuntimeError('server identity mismatch')
        self.result = dict(server=server, database=self.db, root=str(self.root), checks=[],
                           script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
        self.log = (self.root / 'commands.jsonl').open('x', buffering=1)
        print(self.root, flush=True)
        run(self.admin, f'CREATE DATABASE {self.db}')
        run(self.admin, f"CREATE ROLE {self.owner} NOLOGIN NOINHERIT PASSWORD 'Og1!{secrets.token_hex(14)}'")
        self.conn = connect(self.db)
        self.setup('0.75', 'data')

    def setup(self, version, folder):
        self.q(f"CREATE EXTENSION og_lake VERSION '{version}'")
        self.q(f"SELECT og_lake.configure_internal_owner('{self.owner}')")
        run(self.conn, "SELECT og_lake.create_catalog('lake_srv','lake_meta',%s,NULL)", (str(self.root / folder),))

    def q(self, statement, conn=None):
        start = time.perf_counter()
        event = dict(sql=statement, session=(conn or self.conn).get_backend_pid())
        try:
            value = run(conn or self.conn, statement)
            event['result'] = value
            return value
        except psycopg2.Error as e:
            event.update(state=e.pgcode, error=str(e))
            raise
        finally:
            event['ms'] = round((time.perf_counter() - start) * 1000, 3)
            self.log.write(json.dumps(event, default=str) + '\n')

    def check(self, name, got, want, kind='positive'):
        ok = got == want
        self.result['checks'].append(dict(name=name, passed=ok, actual=got, expected=want, kind=kind))
        if not ok:
            raise AssertionError(f'{name}: got {got!r}, want {want!r}')

    def reject(self, name, statement, state):
        try:
            self.q(statement)
        except psycopg2.Error as e:
            self.check(name, e.pgcode, state, 'expected rejection')
        else:
            self.check(name, 'accepted', state, 'expected rejection')

    def lake(self, name, shape=SHAPE):
        self.q(f'CREATE FOREIGN TABLE {name} {shape}' + OPTIONS)
        self.q(f"SELECT og_lake.set_option('{name}'::regclass,'data_inlining_row_limit','50000')")

    def rows(self, table):
        return self.q(f'SELECT * FROM {table} ORDER BY 1,2,3')

    def basic(self):
        self.lake('dst')
        q = self.q
        q("INSERT INTO dst VALUES (1,'a',10),(2,'b',20),(3,'c',30)")
        q('CREATE TABLE src(flag int, extra text, txt text, id int)')
        q("INSERT INTO src VALUES (21,'ignored','B',2),(31,NULL,'C',3),(41,'extra','D',4)")
        merge = 'MERGE INTO dst t USING src s ON (t.id=s.id)'
        plan = q('EXPLAIN (VERBOSE, COSTS ON) ' + merge + SYNC)
        self.check('plan preserves both sides', any('Full Join' in s or 'Full Outer Join' in s for s, in plan), True)
        self.check('reordered columns, extra source, full sync', q(merge + SYNC), 'MERGE 4')
        expected = [(2,'B',21),(3,'C',31),(4,'D',41)]
        self.check('full sync contents', self.rows('dst'), expected)
        q('DELETE FROM src WHERE id<>2')
        q(merge + " WHEN NOT MATCHED BY SOURCE AND flag=31 THEN UPDATE SET txt=txt||'-stale', flag=flag+1"
                  " WHEN NOT MATCHED BY SOURCE THEN DELETE")
        self.check('target-only first matching action', self.rows('dst'), [(2,'B',21),(3,'C-stale',32)])
        q('TRUNCATE src')
        q(merge + SYNC)
        self.check('empty source deletes all', self.rows('dst'), [])
        q("INSERT INTO src VALUES (21,'ignored','B',2),(31,NULL,'C',3),(41,'extra','D',4)")
        q(merge + SYNC)
        self.check('empty target inserts all', self.rows('dst'), expected)
        q('BEGIN')
        q('DELETE FROM src')
        q(merge + SYNC)
        self.check('private deletes', self.rows('dst'), [])
        q('ROLLBACK')
        self.check('explicit rollback', self.rows('dst'), expected)

    def actions(self):
        self.lake('act')
        q = self.q
        q("INSERT INTO act SELECT i,'old',i FROM generate_series(1,8) i")
        q("CREATE TABLE feed AS SELECT i AS id,'new'::text AS txt,i*10 AS flag FROM generate_series(3,11) i")
        merge = 'MERGE INTO act t USING feed s ON (t.id=s.id)'
        q(merge + """
            WHEN MATCHED AND s.id=3 THEN DELETE
            WHEN NOT MATCHED BY SOURCE AND t.flag>0 THEN UPDATE SET txt='offline' WHERE t.id=1
            WHEN MATCHED AND t.flag=4 THEN DO NOTHING
            WHEN NOT MATCHED AND s.id=9 THEN DO NOTHING
            WHEN MATCHED THEN UPDATE SET * WHERE s.id<=6
            WHEN NOT MATCHED BY SOURCE THEN DELETE
            WHEN MATCHED THEN UPDATE SET flag=t.flag+1,txt=s.txt||'-alt' WHERE t.id<>8
            WHEN NOT MATCHED AND s.id=10 THEN INSERT *
            WHEN NOT MATCHED THEN INSERT (id,flag,txt) VALUES(s.id,5,'fallback')""")
        self.check('conditional actions, suffix, skips, fallback', self.rows('act'),
                   [(1,'offline',1),(4,'old',4),(5,'new',50),(6,'new',60),(7,'new-alt',8),
                    (8,'old',8),(10,'new',100),(11,'fallback',5)])
        before = self.rows('act')
        q("INSERT INTO feed VALUES (5,'again',1)")
        self.reject('duplicate update', merge + SYNC, '21000')
        self.check('duplicate update statement rollback', self.rows('act'), before)
        self.reject('duplicate delete', merge + ' WHEN MATCHED THEN DELETE', '21000')
        self.check('duplicate delete statement rollback', self.rows('act'), before)
        q('BEGIN')
        q("INSERT INTO act VALUES (99,'other',0)")
        self.reject('duplicate in transaction', merge + STAR, '21000')
        q('ROLLBACK')
        self.check('transaction rolls back earlier DML', self.rows('act'), before)
        q('BEGIN')
        q("INSERT INTO act VALUES (99,'private',1)")
        q("INSERT INTO feed VALUES (99,'one',1),(99,'two',2)")
        self.reject('duplicate on private target', merge + ' WHEN MATCHED AND t.id=99 THEN UPDATE SET *', '21000')
        q('ROLLBACK')
        self.check('private target rollback', self.rows('act'), before)
        q("DELETE FROM feed WHERE txt='again'")
        q("DELETE FROM act WHERE id=11")
        q(merge + " WHEN MATCHED AND t.id=1 THEN DELETE WHEN NOT MATCHED AND s.id=11 THEN INSERT DEFAULT VALUES")
        self.check('default values', q('SELECT count(*) FROM act WHERE id IS NULL'), [(1,)])

    def nulls(self):
        q = self.q
        self.lake('nullable')
        q("INSERT INTO nullable VALUES (1,'old',1),(2,'other',2)")
        q('CREATE TABLE null_src (id int, txt text, flag int)')
        q('INSERT INTO null_src VALUES(NULL,NULL,NULL)')
        merge = 'MERGE INTO nullable t USING null_src s'
        q(merge + " ON (t.id=COALESCE(s.id,1)) WHEN MATCHED THEN UPDATE SET txt='found' "
                  "WHEN NOT MATCHED BY SOURCE THEN DELETE")
        self.check('all-null row still matches', self.rows('nullable'), [(1,'found',1)])
        q(merge + " ON (t.id=s.id)" + SYNC)
        self.check('all-null source can be inserted', self.rows('nullable'), [(None,None,None)])
        q(merge + " ON (t.id=s.id) WHEN MATCHED THEN DELETE WHEN NOT MATCHED BY SOURCE THEN UPDATE SET txt='orphan'")
        self.check('null keys do not match by equality', self.rows('nullable'), [(None,'orphan',None)])
        q("MERGE INTO nullable t USING (SELECT 'ok'::text AS txt,1 AS flag,3 AS id) s ON (t.id=s.id)" + SYNC)
        self.check('constant subquery source', self.rows('nullable'), [(3,'ok',1)])
        q("MERGE INTO nullable t USING (SELECT 4 AS id,'up'::text AS txt,2 AS flag UNION ALL "
          "SELECT 3,'new',7) s ON (t.id=s.id)" + SYNC)
        self.check('union all source', self.rows('nullable'), [(3,'new',7),(4,'up',2)])

    def errors(self):
        q = self.q
        self.lake('guard')
        q("INSERT INTO guard VALUES(1,'safe',0)")
        q("CREATE TABLE guard_src AS SELECT 1 id,'x'::text txt,1 flag,4 extra")
        merge = 'MERGE INTO guard t USING guard_src s ON (t.id=s.id) '
        for name, action, state in [
                ('source in target condition', 'WHEN NOT MATCHED BY SOURCE AND s.flag=1 THEN DELETE','42P01'),
                ('source in target update', 'WHEN NOT MATCHED BY SOURCE THEN UPDATE SET txt=s.txt','42P01'),
                ('unqualified source-only column', 'WHEN NOT MATCHED BY SOURCE THEN UPDATE SET flag=extra','42703'),
                ('source in target WHERE', 'WHEN NOT MATCHED BY SOURCE THEN DELETE WHERE s.id>1','42P01'),
                ('target in insert', 'WHEN NOT MATCHED THEN INSERT (id) VALUES(t.id)','42P01'),
                ('target in source condition', 'WHEN NOT MATCHED AND t.id=1 THEN INSERT *','42P01'),
                ('no source for star', 'WHEN NOT MATCHED BY SOURCE THEN UPDATE SET *','42P10'),
                ('wrong action', 'WHEN NOT MATCHED BY SOURCE THEN INSERT *','42601'),
                ('unreachable target branch', 'WHEN NOT MATCHED BY SOURCE THEN DELETE '
                 'WHEN NOT MATCHED BY SOURCE AND flag=0 THEN UPDATE SET flag=3','42601'),
                ('explicit ON key restriction', 'WHEN MATCHED THEN UPDATE SET id=s.id','42P10')]:
            self.reject(name, merge + action, state)
        for name, columns, state in [
                ('missing column', 'id,txt', '42703'),
                ('ambiguous name', 'id,txt,flag,flag','42702'),
                ('incompatible type', "id,txt,point(1,2) AS flag",'42804')]:
            for action in ['WHEN MATCHED THEN UPDATE SET *','WHEN NOT MATCHED THEN INSERT *']:
                self.reject(name + ' ' + action, 'MERGE INTO guard t USING (SELECT ' + columns +
                            ' FROM guard_src) s ON (t.id=s.id) ' + action, state)
        self.reject('correlated source in BY SOURCE update', merge +
                    'WHEN NOT MATCHED BY SOURCE THEN UPDATE SET txt=(SELECT s.txt)', '42P01')
        self.reject('two unconditional target-only actions', merge +
                    'WHEN NOT MATCHED BY SOURCE THEN DELETE WHEN NOT MATCHED BY SOURCE THEN UPDATE SET flag=0',
                    '42601')
        self.check('failed statements leave target intact', self.rows('guard'), [(1,'safe',0)])

    def explain(self):
        q = self.q
        self.lake('plan_dst')
        self.lake('plan_src')
        q("INSERT INTO plan_dst VALUES (1,'a',10),(2,'b',20)")
        q("SELECT og_lake.flush('plan_dst'::regclass)")
        q("INSERT INTO plan_dst VALUES (3,'c',30)")
        q("INSERT INTO plan_src VALUES (2,'B',200),(3,'C',300),(4,'D',400)")
        q('ANALYZE plan_dst')
        q('ANALYZE plan_src')
        before = self.rows('plan_dst')
        merge = 'MERGE INTO plan_dst t USING plan_src s ON (t.id=s.id)'
        sync = merge + ' WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE THEN DELETE'

        def actions(plan):
            return [line.strip() for line, in plan if line.strip().startswith('Merge Action:')]

        simple = ['Merge Action: WHEN NOT MATCHED THEN INSERT',
                  'Merge Action: WHEN NOT MATCHED BY SOURCE THEN DELETE']
        self.check('unconditional actions', actions(q('EXPLAIN ' + sync)), simple)
        q('BEGIN')
        plan = q('EXPLAIN (ANALYZE, VERBOSE) ' + sync)
        self.check('analyzed actions', actions(plan), simple)
        self.check('actual writes independent of estimates',
                   [s.strip() for s, in plan if s.strip().startswith(('Merge Inserted:', 'Merge Deleted:'))],
                   ['Merge Inserted: 1', 'Merge Deleted: 1'])
        self.check('actual insert and delete', self.rows('plan_dst'), [(2,'b',20),(3,'c',30),(4,'D',400)])
        q('ROLLBACK')
        self.check('analyzed sync rolled back', self.rows('plan_dst'), before)

        mixed = merge + """
            WHEN MATCHED AND s.id=3 THEN DELETE
            WHEN NOT MATCHED BY SOURCE AND t.flag>0 THEN UPDATE SET flag=0 WHERE t.id=1
            WHEN MATCHED AND t.flag=20 THEN DO NOTHING
            WHEN NOT MATCHED AND s.id=9 THEN DO NOTHING
            WHEN MATCHED THEN UPDATE SET * WHERE s.id<=6
            WHEN NOT MATCHED BY SOURCE THEN DELETE
            WHEN NOT MATCHED THEN INSERT *"""
        expected = [
            dict(Match='MATCHED', Condition='(s.id = 3)', Action='DELETE'),
            dict(Match='NOT MATCHED BY SOURCE', Condition='((t.flag > 0) AND (t.id = 1))', Action='UPDATE'),
            dict(Match='MATCHED', Condition='(t.flag = 20)', Action='DO NOTHING'),
            dict(Match='NOT MATCHED', Condition='(s.id = 9)', Action='DO NOTHING'),
            dict(Match='MATCHED', Condition='(s.id <= 6)', Action='UPDATE'),
            dict(Match='NOT MATCHED BY SOURCE', Action='DELETE'),
            dict(Match='NOT MATCHED', Action='INSERT')]
        text = ['Merge Action: WHEN ' + a['Match'] + (' AND ' + a['Condition'] if 'Condition' in a else '') +
                ' THEN ' + a['Action'] for a in expected]
        for opts in ['', '(VERBOSE)', '(COSTS OFF)']:
            self.check('ordered WHEN clauses ' + opts, actions(q(f'EXPLAIN {opts} ' + mixed)), text)

        # Reject duplicate keys before psycopg2 can silently keep just the last value.
        register_default_json(self.conn, loads=lambda raw: json.loads(raw, object_pairs_hook=unique_object))
        q('BEGIN')
        root = q('EXPLAIN (ANALYZE, VERBOSE, TIMING OFF, FORMAT JSON) ' + mixed)[0][0][0]['Plan']
        self.check('ordered JSON actions', root['Merge Actions'], expected)
        self.check('skip contributes no writes', [root['Merge ' + k] for k in ('Inserted','Updated','Deleted')]
                   + [root['Actual Rows']], [1,1,1,3])
        q('ROLLBACK')
        self.check('mixed rollback', self.rows('plan_dst'), before)
        skip = merge + ' WHEN MATCHED THEN DO NOTHING WHEN NOT MATCHED THEN DO NOTHING'
        root = q('EXPLAIN (ANALYZE, COSTS OFF, FORMAT JSON) ' + skip)[0][0][0]['Plan']
        self.check('unconditional skips', root['Merge Actions'],
                   [dict(Match=m, Action='DO NOTHING') for m in ('MATCHED', 'NOT MATCHED')])
        self.check('all skipped', [root['Merge ' + k] for k in ('Inserted','Updated','Deleted')], [0,0,0])

        xml = ET.fromstring(q('EXPLAIN (FORMAT XML) ' + mixed)[0][0])
        self.check('ordered XML actions', [unique_object((f.tag.split('}')[-1], f.text) for f in arm)
                   for arm in xml.findall('.//{*}Merge-Actions/{*}Merge-Action')], expected)
        yaml = q('EXPLAIN (FORMAT YAML) ' + mixed)[0][0]
        self.check('ordered YAML actions', [s.strip() for s in yaml.splitlines()
                   if s.strip().startswith(('- Match:', 'Condition:', 'Action:'))],
                   [('- ' if k == 'Match' else '') + k + ': ' + json.dumps(v) for a in expected for k,v in a.items()])

    def legacy(self):
        q = self.q
        self.lake('old_lake')
        q('CREATE TABLE old_heap ' + SHAPE)
        q("CREATE TABLE old_src AS SELECT i id, 'fresh'::text txt, i flag FROM generate_series(2,3) i")
        for name in ['old_heap', 'old_lake']:
            q(f"INSERT INTO {name} VALUES (1,'old',0),(2,'old',0)")
            merge = f'MERGE INTO {name} t USING old_src s ON (t.id=s.id)'
            plan = q('EXPLAIN ' + merge + ' WHEN MATCHED AND t.flag<s.flag THEN UPDATE SET txt=s.txt'
                     ' WHEN NOT MATCHED AND s.id>0 THEN INSERT VALUES(s.id,s.txt,s.flag)')
            labels = [s.strip() for s, in plan if s.strip().startswith(('Update Cond:', 'Insert Cond:', 'Merge Action:'))]
            self.check(name + ' explicit conditional plan', labels,
                       ['Update Cond: (t.flag < s.flag)', 'Insert Cond: (s.id > 0)'] if name == 'old_heap' else
                       ['Merge Action: WHEN MATCHED AND (t.flag < s.flag) THEN UPDATE',
                        'Merge Action: WHEN NOT MATCHED AND (s.id > 0) THEN INSERT'])
            q(merge + ' WHEN MATCHED THEN UPDATE SET txt=s.txt, flag=s.flag'
                      ' WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.txt,s.flag)')
            self.check(name + ' explicit actions', self.rows(name), [(1,'old',0),(2,'fresh',2),(3,'fresh',3)])
            q(merge + ' WHEN MATCHED AND t.id=2 THEN DO NOTHING WHEN MATCHED THEN DELETE')
            self.check(name + ' existing delete, skip', self.rows(name), [(1,'old',0),(2,'fresh',2)])
            if name == 'old_heap':
                self.reject('heap star guard', merge + STAR, '0A000')
                self.reject('heap BY SOURCE guard', merge + ' WHEN NOT MATCHED BY SOURCE THEN DELETE', '0A000')

    def epq(self):
        self.lake('conflict')
        q = self.q
        q('CREATE TABLE live_src ' + SHAPE)
        q("INSERT INTO live_src VALUES (10,'from source',8)")
        merge = 'MERGE INTO conflict t USING live_src s ON (t.id=s.id) '
        refresh = ("WHEN MATCHED AND t.flag=1 THEN UPDATE SET txt=t.txt||'-first',flag=t.flag+1 "
                   "WHEN MATCHED THEN UPDATE SET txt='fallback'")
        source_only = ' WHEN NOT MATCHED THEN INSERT *'
        missing = ' WHEN NOT MATCHED BY SOURCE THEN DELETE'
        gone = ("WHEN NOT MATCHED BY SOURCE AND flag=1 THEN UPDATE SET txt=txt||'-gone',flag=flag+1 "
                "WHEN NOT MATCHED BY SOURCE THEN DELETE")
        holder, waiter = connect(self.db), connect(self.db)
        pid = q('SELECT pg_backend_pid()', waiter)[0][0]
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as worker:
                for name, key, change, actions, expected in [
                    ('matched reselect', 10, 'flag=1', refresh, [(10,'holder-first',2)]),
                    ('matched delete reselect', 10, 'flag=1', 'WHEN MATCHED AND t.flag=1 THEN DELETE ' + refresh,
                     []),
                    ('matched no action', 10, 'flag=1', "WHEN MATCHED AND t.flag=0 THEN UPDATE SET txt='stale'",
                     [(10,'holder',1)]),
                    ('deleted becomes insert', 10, None, STAR, [(10,'from source',8)]),
                    ('moved becomes insert', 10, 'id=11', STAR, [(10,'from source',8),(11,'holder',0)]),
                    ('full join lost target', 10, None, SYNC, [(10,'from source',8)]),
                    ('full join lost key', 10, 'id=11', SYNC, [(10,'from source',8),(11,'holder',0)]),
                    ('full join reselect', 10, 'flag=1', refresh + source_only + missing, [(10,'holder-first',2)]),
                    ('target-only reselect', 20, 'flag=1', gone, [(20,'holder-gone',2)]),
                    ('target-only full reselect', 20, 'flag=1', source_only + gone,
                     [(10,'from source',8),(20,'holder-gone',2)]),
                    ('target-only deleted', 20, None, SYNC, [(10,'from source',8)]),
                    ('target-only now matches', 20, 'id=10', gone, [(10,'holder',0)]),
                    ('target-only no action', 20, 'flag=1',
                     'WHEN NOT MATCHED BY SOURCE AND flag=0 THEN DELETE', [(20,'holder',1)]),
                    ('collision from target-only', 20, 'id=10', SYNC, [(10,'holder',0)]),
                    ('collision from matched', 10, 'id=11', SYNC, [(11,'holder',0)])]:
                    if name == 'collision from matched':
                        q("INSERT INTO live_src VALUES (11,'another',9)")
                    q('DELETE FROM conflict')
                    q(f"INSERT INTO conflict VALUES({key},'before',0)")
                    if name in ('full join reselect', 'target-only full reselect'):
                        q("SELECT og_lake.flush('conflict'::regclass)")
                    q('BEGIN', holder)
                    try:
                        update = "UPDATE conflict SET txt='holder'," + change if change else 'DELETE FROM conflict'
                        q(update + f' WHERE id={key}', holder)
                        pending = worker.submit(self.q, merge + actions, waiter)
                        limit = time.monotonic() + 12
                        locks = []
                        while not pending.done() and time.monotonic() < limit:
                            locks = run(self.conn, 'SELECT locktype,mode FROM pg_locks WHERE pid=%s AND NOT granted',
                                        (pid,))
                            if locks:
                                break
                            time.sleep(.025)
                        q('COMMIT', holder)
                    finally:
                        if not holder.closed:
                            run(holder, 'ROLLBACK')
                    if name.startswith('collision'):
                        try:
                            pending.result(timeout=60)
                        except psycopg2.Error as e:
                            self.check(name + ' serialization failure', e.pgcode, '40001', 'expected rejection')
                        else:
                            raise AssertionError('concurrent key change published a duplicate')
                    else:
                        pending.result(timeout=60)
                    self.result.setdefault('locks', {})[name] = locks
                    self.check(name + ' observed lock wait', bool(locks), True)
                    self.check(name, self.rows('conflict'), expected)
                    if name.startswith('collision'):
                        q(merge + actions, waiter)
                        self.check(name + ' retry', self.rows('conflict'), self.rows('live_src'))
        finally:
            holder.close()
            waiter.close()

    def mixed(self):
        q = self.q
        self.lake('hybrid')
        self.lake('hybrid_src')
        for tbl, lo, hi in [('hybrid',1,12), ('hybrid_src',4,15)]:
            q(f"INSERT INTO {tbl} SELECT i,'file-{tbl}',i FROM generate_series({lo},{hi},2) i")
            q(f"SELECT og_lake.flush('{tbl}'::regclass)")
            q(f"INSERT INTO {tbl} SELECT i,'delta-{tbl}',i FROM generate_series({lo+1},{hi},2) i")
            plan = '\n'.join(s for s, in q(f'EXPLAIN (VERBOSE) SELECT * FROM {tbl}'))
            for field in ('Delta Physical Rows', 'Parquet Physical Rows'):
                self.check(tbl + ' ' + field, field + ': 6' in plan, True)
        stmt = 'MERGE INTO hybrid t USING hybrid_src s ON (t.id=s.id)' + SYNC
        q(stmt)
        expected = [(i,'file-hybrid_src' if i%2 == 0 else 'delta-hybrid_src',i) for i in range(4,16)]
        self.check('mixed source and target equality', self.rows('hybrid'), expected)
        q("SELECT og_lake.flush('hybrid'::regclass)")
        self.check('sync survives flush', self.rows('hybrid'), expected)
        q(stmt)
        self.check('second sync idempotent contents', self.rows('hybrid'), expected)

    def batch(self):
        q = self.q
        n = self.args.rows
        self.lake('big')
        q(f"INSERT INTO big SELECT i,'old',-1 FROM generate_series(1,{n//2}) i")
        q("SELECT og_lake.flush('big'::regclass)")
        q(f"INSERT INTO big SELECT i,'old',-1 FROM generate_series({n//2+1},{n}) i")
        q(f"CREATE TABLE snapshot_feed AS SELECT i AS id,('v'||i)::text AS txt, i%17 AS flag "
          f"FROM generate_series({n//4+1},{n+n//4}) i")
        q('ANALYZE snapshot_feed')
        q('ANALYZE big')
        statement = 'MERGE INTO big t USING snapshot_feed s ON (t.id=s.id)' + SYNC
        q('EXPLAIN (VERBOSE) ' + statement)
        start = time.perf_counter()
        status = q(statement)
        self.result['batch'] = dict(source=n, target=n, inserted=n//4, deleted=n//4,
                                    updated=n-n//4, seconds=time.perf_counter()-start)
        self.check('batch affected', status, 'MERGE ' + str(n+n//4))
        self.check('batch row count', q('SELECT count(*) FROM big'), [(n,)])
        self.check('batch multiset equality', q('SELECT count(*) FROM ((SELECT * FROM big EXCEPT ALL '
              'SELECT * FROM snapshot_feed) UNION ALL (SELECT * FROM snapshot_feed EXCEPT ALL SELECT * FROM big)) d'),
              [(0,)])

    def micro(self):
        q = self.q
        self.lake('micro')
        q('CREATE TABLE changes ' + SHAPE)
        expected = {}
        timings = []
        for epoch in range(self.args.batches):
            start = epoch * 7
            q('TRUNCATE changes')
            q(f"INSERT INTO changes SELECT i,'batch-{epoch}',(i+{epoch})%5 FROM generate_series({start},{start+31}) i")
            before = time.perf_counter()
            q("MERGE INTO micro t USING changes s ON (t.id=s.id) "
              "WHEN MATCHED AND s.flag=0 THEN DELETE WHEN MATCHED AND s.flag=1 THEN DO NOTHING "
              "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED AND s.flag<>0 THEN INSERT *")
            timings.append(time.perf_counter() - before)
            for i in range(start, start+32):
                flag = (i+epoch)%5
                if flag == 0:
                    expected.pop(i, None)
                elif flag != 1 or i not in expected:
                    expected[i] = (i, f'batch-{epoch}', flag)
            if epoch%5 == 4:
                q("SELECT og_lake.flush('micro'::regclass)")
            self.check(f'microbatch {epoch+1}', self.rows('micro'), sorted(expected.values()))
        self.result['micro'] = dict(batches=len(timings), per_batch=32, rows=len(expected), seconds=timings)

    @contextmanager
    def partition_fixture(self, two_file_rows=False):
        # Use the actual two-leaf binding path from native_lake_costs.py.
        db = 'merge_part_' + self.token
        run(self.admin, f'CREATE DATABASE {db}')
        main, self.conn = self.conn, connect(db)
        self.result['partition_database'] = db
        try:
            self.setup('0.35', 'partition')
            q = self.q
            q('CREATE TABLE parent ' + PARTITION_SHAPE + ' PARTITION BY RANGE(shard) '
              '(PARTITION part_low VALUES LESS THAN(10),PARTITION part_high VALUES LESS THAN(20))')
            q('ALTER TABLE parent ENABLE ROW MOVEMENT')
            leaves, sources = [], []
            for name, shard in [('part_low',1),('part_high',11)]:
                self.lake(name, PARTITION_SHAPE)
                q(f'INSERT INTO {name} VALUES({shard},{shard},0)')
                if shard == 1:
                    if two_file_rows:
                        q(f'INSERT INTO {name} VALUES(2,2,0)')
                    q(f"SELECT og_lake.flush('{name}'::regclass)")
                leaves.append(q("SELECT oid FROM pg_partition WHERE parentid='parent'::regclass "
                                f"AND parttype='p' AND relname='{name}'")[0][0])
                sources.append(q(f"SELECT table_id FROM lake_meta.ducklake_table WHERE table_name='{name}' "
                                 "AND end_snapshot IS NULL")[0][0])
                q('DROP FOREIGN TABLE ' + name)
            q("ALTER EXTENSION og_lake UPDATE TO '0.75'")
            q("SELECT og_lake.bind_native_partition_readonly('parent'::regclass,'lake_srv'::name,"
              f"ARRAY{leaves}::oid[],ARRAY{sources}::bigint[])")
            q("SELECT og_lake.enable_native_partition_insert('parent'::regclass)")
            yield db
        finally:
            self.conn.close()
            self.conn = main

    def partition(self):
        with self.partition_fixture():
            q = self.q
            before = [(1,1,0),(11,11,0)]
            self.check('bound two-leaf fixture', self.rows('parent'), before)
            merge = "MERGE INTO parent t USING (SELECT 1 shard,1 id,3 val) s ON (t.id=s.id)"
            self.reject('partition parent guard', merge + SYNC, '0A000')
            self.check('no partition writes', self.rows('parent'), before)
            self.lake('from_parts', PARTITION_SHAPE)
            self.reject('direct lake parent source guard',
                        'MERGE INTO from_parts t USING (SELECT * FROM parent) s ON (t.id=s.id)' + SYNC, '0A000')
            self.check('rejected source leaves target empty', self.rows('from_parts'), [])
            q('CREATE TABLE staged_parts AS SELECT * FROM parent')
            q('MERGE INTO from_parts t USING staged_parts s ON (t.id=s.id)' + SYNC)
            self.check('materialized two-leaf source', self.rows('from_parts'), before)

    def large(self):
        # Deliberately separate source cardinality from write cardinality.
        # Only every tenth source row is admitted to the insert action.
        q = self.q
        self.lake('large_dst')
        q("INSERT INTO large_dst SELECT i,'old',-1 FROM generate_series(-9,10) i")
        q("CREATE TABLE large_src AS SELECT i id,('v'||i)::text txt,i%17 AS flag FROM generate_series(1,1000000) i")
        q('ANALYZE large_src')
        statement = ('MERGE INTO large_dst t USING large_src s ON (t.id=s.id) WHEN MATCHED THEN UPDATE SET * '
                     'WHEN NOT MATCHED AND s.id%10=0 THEN INSERT * WHEN NOT MATCHED BY SOURCE THEN DELETE')
        q('EXPLAIN (VERBOSE) ' + statement)
        start = time.perf_counter()
        status = q(statement)
        self.result['large'] = dict(source=1000000, target=20, inserted=99999, deleted=10,
                                    updated=10, seconds=time.perf_counter()-start)
        self.check('large affected', status, 'MERGE 100019')
        self.check('large exact keys and payloads', q("SELECT count(*),count(DISTINCT id),"
                   "sum(CASE WHEN (id BETWEEN 1 AND 1000000 AND (id<=10 OR id%10=0) "
                   "AND txt='v'||id AND flag=id%17) THEN 0 ELSE 1 END) FROM large_dst"), [(100009,100009,0)])

    def mapping(self):
        self.lake('mapped')
        q = self.q
        q("INSERT INTO mapped VALUES(1,'old',1),(2,'old',2)")
        q("MERGE INTO mapped t USING (VALUES(4::smallint,1,'new'::text), (8::smallint,3,'added'::text)) "
          "s(flag,id,txt) ON (t.id=s.id)" + SYNC)
        self.check('values aliases and coercion', self.rows('mapped'), [(1,'new',4),(3,'added',8)])
        q('CREATE TABLE alternate AS SELECT id AS old_id,id+10 AS id,txt,flag FROM mapped')
        q('MERGE INTO mapped t USING alternate s ON (t.id=s.old_id)' + SYNC)
        self.check('star includes writable ON columns', self.rows('mapped'), [(11,'new',4),(13,'added',8)])
        q('MERGE INTO mapped t USING (SELECT * FROM mapped WHERE id=11) s ON (t.id=s.id)' + SYNC)
        self.check('self source snapshot', self.rows('mapped'), [(11,'new',4)])
        q('MERGE INTO mapped t USING (SELECT * FROM alternate WHERE false) s ON (t.id=s.id)' + SYNC)
        self.check('constant false source', self.rows('mapped'), [])
        q('SET enable_hashjoin=off')
        try:
            stmt = 'MERGE INTO mapped t USING alternate s ON (t.id=s.id)' + SYNC
            q("INSERT INTO mapped VALUES(11,'old',0),(12,'orphan',0)")
            plan = q('EXPLAIN (VERBOSE) ' + stmt)
            self.check('merge join chosen', any('Merge Full Join' in s for s, in plan), True)
            q(stmt)
            self.check('merge join sync', self.rows('mapped'), [(11,'new',4),(13,'added',8)])
        finally:
            q('RESET enable_hashjoin')
        self.lake('quoted_dst', '(id int, "MixedCase" text, qty int)')
        q("""MERGE INTO quoted_dst t USING (SELECT 7 qty, 'quoted'::text AS "MixedCase", 1 id) s
             ON t.id=s.id""" + SYNC)
        self.check('quoted source columns', self.rows('quoted_dst'), [(1,'quoted',7)])
        self.reject('quoted name mismatch',
                    "MERGE INTO quoted_dst t USING (SELECT 7 qty,'x' AS mixedcase,1 id) s ON t.id=s.id" + SYNC,
                    '42703')
        q("CREATE TABLE staged(flag int,txt text,id int)")
        q("INSERT INTO staged VALUES (4,'new',11),(8,'added',13)")
        self.reject('non-equality full join limit',
                    'MERGE INTO mapped t USING staged s ON t.id>s.id' + SYNC, '0A000')
        self.check('unsupported join leaves rows untouched', self.rows('mapped'), [(11,'new',4),(13,'added',8)])

    def execute(self):
        self.result['cases'] = {}
        for case in self.args.cases:
            first = len(self.result['checks'])
            start = time.perf_counter()
            try:
                getattr(self, case)()
                print(case, 'OK', flush=True)
            except Exception as exc:
                traceback.print_exc()
                self.result.setdefault('failures', {})[case] = str(exc)
                if self.conn.closed:
                    break
                self.q('ROLLBACK')
            finally:
                checks = self.result['checks'][first:]
                self.result['cases'][case] = dict(checks=len(checks), seconds=time.perf_counter()-start,
                                                 rejections=sum(c['kind']=='expected rejection' for c in checks),
                                                 passed=case not in self.result.get('failures', {}))
                self.args.output.write_text(json.dumps(self.result, indent=2, default=str) + '\n')
        if self.result.get('failures'):
            raise SystemExit(1)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=4000)
    parser.add_argument('--batches', type=int, default=20)
    parser.add_argument('--cases', nargs='+', choices=CASES, default=CASES)
    args = parser.parse_args()
    if not os.environ.get('PGHOST', '').startswith('/') or args.output.exists():
        parser.error('use a local socket and a fresh output path')
    if args.rows < 4 or args.rows % 4 or args.batches < 1:
        parser.error('rows must be a positive multiple of 4 and batches must be positive')
    Suite(args).execute()
