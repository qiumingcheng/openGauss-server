#!/usr/bin/env python3
"""Native GV layout tests for a private SQL 0.75 cluster with og_lake_gv.

Set PGHOST (socket directory), PGPORT, PGDATA, PGUSER. Pass an existing
private --work directory and a new --output JSON path. Each invocation
creates a fresh database. The database, files and SQL log are retained.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import time

import psycopg2

from native_merge_sync import SHAPE, STAR, SYNC, Suite, connect, run


CASES = ['catalog', 'basic', 'merge', 'merge_matrix', 'freeze', 'empty', 'epq', 'publication', 'stale', 'acl', 'guards', 'ranges', 'mixed', 'differential', 'typed', 'batch', 'bulk_publish']
CATALOG = (
    'namespace table_info schema schema_field column_attributes snapshot datafile '
    'table_flush_sequence lake_table_status _file_staging _row_range_facts flush_jobs '
    'flush_state table_properties file_cache partition_spec partition_field partition'
).split()


def wait_for_lock(observer, ids, future):
    """Require the waiting request and the holder to refer to the same lock."""
    deadline = time.monotonic() + 12
    while not future.done() and time.monotonic() < deadline:
        locks = run(observer, """
            SELECT h.pid,w.pid,w.locktype,w.mode,w.transactionid::text,w.relation,w.page,w.tuple,
                   w.classid,w.objid,w.objsubid
              FROM pg_locks w JOIN pg_locks h ON w.locktype=h.locktype
             WHERE h.pid=%s AND w.pid=%s AND h.granted AND NOT w.granted
               AND ((w.locktype IN ('transactionid','subtransactionid') AND w.transactionid=h.transactionid)
                 OR (w.locktype='tuple' AND w.database=h.database AND w.relation=h.relation
                     AND w.page=h.page AND w.tuple=h.tuple)
                 OR (w.locktype='relation' AND w.database=h.database AND w.relation=h.relation
                     AND w.mode='AccessExclusiveLock' AND h.mode='AccessShareLock')
                 OR (w.locktype='advisory' AND w.database=h.database AND w.classid=h.classid
                     AND w.objid=h.objid AND w.objsubid=h.objsubid))""", ids)
        if locks and not future.done():
            return locks
        time.sleep(.025)
    if future.done():
        raise AssertionError(f'second session did not wait: {future.result()}')
    raise AssertionError('no matching lock wait observed')


class GvSuite(Suite):
    def lake(self, name, shape=SHAPE):
        self.q(f"CREATE FOREIGN TABLE public.{name} {shape} SERVER lake_srv "
               "OPTIONS(binding_mode 'gv',lake_schema 'main')")
        self.q(f"SELECT lake_catalog.register_table('public.{name}'::regclass)")

    def host(self, name):
        self.lake(name)

    def merge_matrix(self):
        # Reuse the ordinary native MERGE suite without changing the SQL
        # or its expected results. Only the storage factory differs.
        for case in (Suite.basic, Suite.actions, Suite.mapping, Suite.nulls, Suite.errors):
            case(self)

    def binding(self, name, generation, frozen):
        active = f'public.{name}_dt{generation}'
        delete = f'public.{name}_del{generation}'
        snap = f'public.{name}_snap{generation - int(frozen)}'
        phase = 'frozen' if frozen else 'published'
        self.check(f'{name} generation {generation} {phase}', self.q(f"""
            SELECT generation, active_oid='{active}'::regclass, delete_oid='{delete}'::regclass,
                   snap_oid='{snap}'::regclass, sequence_oid='public.{name}_row_id_seq'::regclass,
                   frozen_oid IS NOT NULL, frozen_delete_oid IS NOT NULL
              FROM og_lake_internal.gv_binding WHERE host_oid='public.{name}'::regclass"""),
                   [(generation, True, True, True, True, frozen, frozen)])
        self.check(f'{name} row_id indexes {generation} {phase}', self.q(f"""
            SELECT count(DISTINCT i.indrelid)
              FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
             WHERE i.indrelid IN ('{active}'::regclass,'{delete}'::regclass)
               AND i.indisvalid AND i.indisready AND a.attname='row_id'"""), [(2,)])

    def catalog(self):
        q = self.q
        self.host('orders')
        tables = q("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                   "WHERE n.nspname='lake_catalog' AND c.relkind='r'")
        self.check('required catalog relations', sorted(set(CATALOG) - {t for t, in tables}), [])
        self.binding('orders', 1, False)
        self.check('native entry and physical objects', sorted(q("""
            SELECT relname, relkind FROM pg_class
             WHERE relnamespace=(SELECT oid FROM pg_namespace WHERE nspname='public')
             AND relname IN ('orders','orders_dt1','orders_del1','orders_snap1')""")),
                   [('orders','f'),('orders_del1','r'),('orders_dt1','r'),('orders_snap1','f')])
        self.check('no business row triggers', q("SELECT count(*) FROM pg_trigger "
                   "WHERE tgrelid='public.orders'::regclass AND NOT tgisinternal"), [(0,)])
        self.check('column mapping', q("""
            SELECT f.attribute_name FROM lake_catalog.schema_field f JOIN lake_catalog.table_info t
              ON t.id=f.table_id AND t.current_schema_id=f.schema_id
             WHERE t.namespace='public' AND t.table_name='orders' ORDER BY f.attribute_id"""),
                   [('id',),('txt',),('flag',)])
        self.check('live status', q("SELECT is_deleted FROM lake_catalog.lake_table_status "
                   "WHERE namespace='public' AND tablename='orders'"), [(False,)])
        self.reject('registration is unique', "SELECT lake_catalog.register_table('orders'::regclass)", '42710')
        q('CREATE TABLE gv_plain (id int)')
        self.reject('ordinary heap rejected', "SELECT lake_catalog.register_table('gv_plain'::regclass)", '42809')
        self.check('empty host', self.rows('orders'), [])

    def basic(self):
        q = self.q
        self.host('gv_active')
        q("INSERT INTO gv_active VALUES (1,'first',1)")
        self.check('first row can have identity zero', q('SELECT id,row_id FROM gv_active_dt1'), [(1,0)])
        q("INSERT INTO gv_active VALUES (2,NULL,0),(2,NULL,0)")
        self.check('duplicate data has distinct identities',
                   q("SELECT count(DISTINCT row_id) FROM gv_active_dt1 WHERE id=2"), [(2,)])
        self.check('update identical rows once each', q("UPDATE gv_active SET flag=flag+1 WHERE txt IS NULL"),
                   'UPDATE 2')
        original = [(1,'first',1),(2,None,1),(2,None,1)]
        self.check('logical columns and multiplicity', self.rows('gv_active'), original)
        q('BEGIN')
        try:
            q("UPDATE gv_active SET txt='private' WHERE id=1")
            q('SAVEPOINT gv_before')
            q("INSERT INTO gv_active VALUES (3,'abort',0)")
            rolled_back = q('SELECT row_id FROM gv_active_dt1 WHERE id=3')[0][0]
            self.check('delete duplicate rows', q('DELETE FROM gv_active WHERE id=2'), 'DELETE 2')
            self.check('read own changes', self.rows('gv_active'), [(1,'private',1),(3,'abort',0)])
            with closing(connect(self.db)) as other:
                self.check('other session sees no uncommitted rows',
                           self.q('SELECT * FROM gv_active ORDER BY id', other), original)
            q('ROLLBACK TO SAVEPOINT gv_before')
            self.check('savepoint', self.rows('gv_active'), [(1,'private',1)] + original[1:])
        finally:
            q('ROLLBACK')
        self.check('rollback of prior update', self.rows('gv_active'), original)
        q('DELETE FROM gv_active WHERE id=1')
        q("INSERT INTO gv_active VALUES (1,'first',1)")
        new_id = q('SELECT row_id FROM gv_active_dt1 WHERE id=1')[0][0]
        self.check('reinsert and sequence rollback leave distinct identities', new_id > rolled_back, True)
        self.check('no active tombstones', q('SELECT count(*) FROM gv_active_del1'), [(0,)])

    def merge(self):
        q = self.q
        self.host('gv_target')
        q("INSERT INTO gv_target VALUES (1,'a',1),(2,'b',2)")
        q('CREATE TABLE gv_feed ' + SHAPE)
        q("INSERT INTO gv_feed VALUES (1,'new',10),(3,'extra',30)")
        merge = 'MERGE INTO gv_target t USING gv_feed s ON (t.id=s.id)'
        statement = merge + ' WHEN MATCHED THEN UPDATE SET txt=s.txt,flag=t.flag+s.flag' \
                            ' WHEN NOT MATCHED THEN INSERT VALUES (s.id,s.txt,s.flag)'
        plan = q('EXPLAIN (VERBOSE) ' + statement)
        self.check('explicit update and insert branches',
                   sum('Merge Action:' in line for line, in plan), 2)
        self.check('merge affected', q(statement), 'MERGE 2')
        before = [(1,'new',11),(2,'b',2),(3,'extra',30)]
        self.check('merge contents', self.rows('gv_target'), before)
        q("INSERT INTO gv_feed VALUES (1,'conflict',40)")
        self.reject('same original target twice', merge + STAR, '21000')
        self.check('failed merge is atomic', self.rows('gv_target'), before)
        q("DELETE FROM gv_feed WHERE txt='conflict'")
        self.check('merge full synchronization', q(merge + SYNC), 'MERGE 3')
        self.check('target-only deletion', self.rows('gv_target'), [(1,'new',10),(3,'extra',30)])

    def start_freeze(self, name, generation):
        self.q(f"SELECT lake_catalog.freeze('{name}'::regclass)")
        self.binding(name, generation, True)
        self.phase(name, generation, 'running', 'freeze')

    def phase(self, name, generation, status, stage):
        self.check(f'{name} generation {generation} phase {stage}', self.q(f"""
            SELECT flush_status,stage FROM lake_catalog.flush_state
             WHERE namespace='public' AND table_name='{name}'"""), [(status,stage)])

    def compact_publish(self, name, generation, count):
        self.check(f'{name} compact frozen rows {generation}',
                   self.q(f"SELECT lake_catalog.compact('{name}'::regclass)"), [(count,)])
        self.reject(f'{name} cannot compact twice {generation}',
                    f"SELECT lake_catalog.compact('{name}'::regclass)", '55000')
        self.phase(name, generation, 'running', 'compact')
        self.q(f"SELECT og_lake.flush('{name}_snap{generation}'::regclass)")
        self.check(f'{name} publish {generation}',
                   self.q(f"SELECT lake_catalog.publish('{name}'::regclass)"), [(generation,)])
        self.binding(name, generation, False)
        self.phase(name, generation, 'idle', 'publish')

    def freeze(self):
        q = self.q
        self.host('gv_cycle')
        q("INSERT INTO gv_cycle VALUES (1,'a',1),(2,'b',2),(3,'c',3)")
        initial = dict(q('SELECT id,row_id FROM gv_cycle_dt1'))
        q("PREPARE gv_lookup(int) AS SELECT txt,flag FROM gv_cycle WHERE id=$1")
        self.check('cached plan before freeze', q('EXECUTE gv_lookup(1)'), [('a',1)])
        self.start_freeze('gv_cycle', 2)
        q("UPDATE gv_cycle SET txt='A' WHERE id=1")
        q('DELETE FROM gv_cycle WHERE id=2')
        q("INSERT INTO gv_cycle VALUES (4,'d',4)")
        self.check('new delta keeps identity', q('SELECT row_id FROM gv_cycle_dt2 WHERE id=1'), [(initial[1],)])
        fourth = q('SELECT row_id FROM gv_cycle_dt2 WHERE id=4')[0][0]
        self.check('sequence continues after freeze', fourth > max(initial.values()), True)
        self.check('first tombstones', sorted(q('SELECT row_id FROM gv_cycle_del2')),
                   sorted([(initial[1],),(initial[2],)]))
        expected = [(1,'A',1),(3,'c',3),(4,'d',4)]
        self.check('frozen update and delete', self.rows('gv_cycle'), expected)
        self.compact_publish('gv_cycle', 2, 3)
        self.check('published old rows still filtered', self.rows('gv_cycle'), expected)
        self.check('cached plan after publish', q('EXECUTE gv_lookup(1)'), [('A',1)])
        self.check('snapshot with original identity',
                   dict(q('SELECT id,row_id FROM gv_cycle_snap2')), initial)
        self.check('snapshot metadata', q("""
            SELECT sum(f.record_count)::bigint FROM lake_catalog.table_info t
              JOIN lake_catalog.datafile f ON f.table_uuid=t.table_uuid AND f.snapshot_id=t.current_snapshot_id
             WHERE t.namespace='public' AND t.table_name='gv_cycle'"""), [(3,)])

        # One row already has an old tombstone and a newer frozen version.
        self.start_freeze('gv_cycle', 3)
        self.check('old tombstone only filters snapshot', self.rows('gv_cycle'), expected)
        q("INSERT INTO gv_cycle VALUES (5,'e',5)")
        q("MERGE INTO gv_cycle t USING (VALUES(1,'A2'::text,11),(3,'C2',33),(5,'E2',55)) s(id,txt,flag) "
          "ON (t.id=s.id) WHEN MATCHED THEN UPDATE SET txt=s.txt,flag=s.flag")
        q('DELETE FROM gv_cycle WHERE id=4')
        expected = [(1,'A2',11),(3,'C2',33),(5,'E2',55)]
        self.check('three sources in one merge', self.rows('gv_cycle'), expected)
        self.check('both generations keep original ids',
                   dict(q('SELECT id,row_id FROM gv_cycle_dt3 WHERE id<5')), {1:initial[1],3:initial[3]})
        self.check('new tombstones suppress frozen and snapshot', sorted(q('SELECT row_id FROM gv_cycle_del3')),
                   sorted([(initial[1],),(initial[3],),(fourth,)]))
        self.compact_publish('gv_cycle', 3, 3)
        self.check('post-publish filters', self.rows('gv_cycle'), expected)
        self.check('historical snapshot unchanged', q('SELECT * FROM gv_cycle_snap2 ORDER BY id'),
                   [(1,'a',1,initial[1]),(2,'b',2,initial[2]),(3,'c',3,initial[3])])
        self.check('frozen inputs retired', q("""
            SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
             WHERE n.nspname='public' AND c.relname IN
             ('gv_cycle_dt1','gv_cycle_del1','gv_cycle_dt2','gv_cycle_del2')"""), [(0,)])
        self.check('snapshot parents and record counts', q("""
            SELECT s.snapshot_id,s.parent_snapshot_id,(s.summary->>'rows')::bigint
              FROM lake_catalog.snapshot s JOIN lake_catalog.table_info t ON t.id=s.table_id
             WHERE t.namespace='public' AND t.table_name='gv_cycle' AND s.snapshot_id>1
             ORDER BY s.snapshot_id"""), [(2,1,3),(3,2,3)])
        self.check('history and current file ranges with a gap at deleted id', q("""
            SELECT r.begin_snapshot,r.end_snapshot,r.first_row_id,r.row_upper,r.row_offset,r.has_physical_row_id
              FROM lake_catalog._row_range_facts r JOIN lake_catalog.datafile f
                ON f.file_path=r.file_path AND f.snapshot_id=r.begin_snapshot
             WHERE r.ns='public' AND r.table_name='gv_cycle'
             ORDER BY r.begin_snapshot,r.first_row_id"""),
                   [(2,3,initial[1],initial[3]+1,0,True),
                    (3,None,initial[1],initial[1]+1,0,True),
                    (3,None,initial[3],fourth+1,1,True)])
        self.check('rebound prepared lookup', q('EXECUTE gv_lookup(1)'), [('A2',11)])
        self.check('delete updated row', q('DELETE FROM gv_cycle WHERE id=1'), 'DELETE 1')
        self.check('deleting delta never resurrects old snapshot', self.rows('gv_cycle'), expected[1:])
        q('DEALLOCATE gv_lookup')

    def empty(self):
        q = self.q
        self.host('gv_empty')
        self.reject('no pending generation', "SELECT lake_catalog.publish('gv_empty'::regclass)", '55000')
        self.start_freeze('gv_empty', 2)
        self.reject('double freeze', "SELECT lake_catalog.freeze('gv_empty'::regclass)", '55000')
        self.reject('cannot publish before compact', "SELECT lake_catalog.publish('gv_empty'::regclass)", '55000')
        self.compact_publish('gv_empty', 2, 0)
        self.reject('no duplicate publication', "SELECT lake_catalog.publish('gv_empty'::regclass)", '55000')
        self.check('empty generation', self.rows('gv_empty'), [])

    @contextmanager
    def sessions(self):
        with closing(connect(self.db)) as a, closing(connect(self.db)) as b, ThreadPoolExecutor(1) as worker:
            for conn in (a, b):
                run(conn, 'SET statement_timeout=30000')
            # Read PIDs before dispatching. Fetching from a blocked connection
            # here would deadlock the test until statement_timeout.
            ids = tuple(run(conn, 'SELECT pg_backend_pid()')[0][0] for conn in (a, b))

            def contend(label, first, second, expected, rollback=False):
                run(a, 'BEGIN')
                try:
                    self.q(first, a)
                    waiting = worker.submit(self.q, second, b)
                    self.result['waits'][label] = wait_for_lock(self.conn, ids, waiting)
                    run(a, 'ROLLBACK' if rollback else 'COMMIT')
                except BaseException:
                    if not a.closed:
                        run(a, 'ROLLBACK')
                    raise
                self.check(label, waiting.result(timeout=35), expected)

            yield contend

    def epq(self):
        self.host('gv_wait')
        self.q("INSERT INTO gv_wait VALUES (1,'hit',10),(2,'other',0)")
        with self.sessions() as contend:
            # Restarting the whole statement would incorrectly add id=2 to the candidates.
            contend('update 10 to 30 to 31',
                    'UPDATE gv_wait SET flag=CASE WHEN id=1 THEN 30 ELSE 20 END',
                    'UPDATE gv_wait SET flag=flag+1 WHERE flag>=10 RETURNING id,flag', [(1,31)])
            self.check('no new candidate', self.rows('gv_wait'), [(1,'hit',31),(2,'other',20)])
            contend('delete predicate lost', 'UPDATE gv_wait SET flag=40 WHERE id=1',
                    'DELETE FROM gv_wait WHERE id=1 AND flag=31', 'DELETE 0')
            contend('rollback of blocker', 'DELETE FROM gv_wait WHERE id=1',
                    'UPDATE gv_wait SET flag=flag+1 WHERE id=1 RETURNING flag', [(41,)], True)
            contend('merge recomputes matched expression', 'UPDATE gv_wait SET flag=50 WHERE id=1',
                    'MERGE INTO gv_wait t USING (SELECT 1 id,100 flag) s ON (t.id=s.id) '
                    'WHEN MATCHED THEN UPDATE SET flag=t.flag+s.flag', 'MERGE 1')
            self.check('merge uses latest target', self.rows('gv_wait'), [(1,'hit',150),(2,'other',20)])
            self.start_freeze('gv_wait', 2)
            contend('frozen update moves to active then rechecks',
                    'UPDATE gv_wait SET flag=200 WHERE id=1',
                    'UPDATE gv_wait SET flag=flag+1 WHERE id=1 RETURNING flag', [(201,)])
            self.compact_publish('gv_wait', 2, 2)
            self.check('untouched row now in snapshot', self.rows('gv_wait'), [(1,'hit',201),(2,'other',20)])
            contend('snapshot delete suppresses waiting update',
                    'DELETE FROM gv_wait WHERE id=2',
                    'UPDATE gv_wait SET flag=flag+1 WHERE id=2 RETURNING flag', [])
            self.check('no resurrection after snapshot wait', self.rows('gv_wait'), [(1,'hit',201)])

    def publication(self):
        q = self.q
        self.host('gv_publish')
        q("INSERT INTO gv_publish VALUES (1,'frozen',1)")
        q('BEGIN')
        try:
            q("SELECT lake_catalog.freeze('gv_publish'::regclass)")
        finally:
            q('ROLLBACK')
        self.binding('gv_publish', 1, False)
        self.check('freeze rollback removed job', q("SELECT count(*) FROM lake_catalog.flush_jobs "
                   "WHERE table_name='public/gv_publish'"), [(0,)])
        self.start_freeze('gv_publish', 2)
        self.check('compact before publisher wait', q("SELECT lake_catalog.compact('gv_publish'::regclass)"), [(1,)])
        q("SELECT og_lake.flush('gv_publish_snap2'::regclass)")
        q("INSERT INTO gv_publish VALUES (2,'active',2)")
        publish = "SELECT lake_catalog.publish('gv_publish'::regclass)"
        q('BEGIN')
        try:
            self.check('publish inside transaction', q(publish), [(2,)])
        finally:
            q('ROLLBACK')
        self.binding('gv_publish', 2, True)
        self.phase('gv_publish', 2, 'running', 'compact')
        self.check('publish rollback restored frozen table', q('SELECT id FROM gv_publish_dt1'), [(1,)])
        self.check('publish rollback removed file ranges', q("SELECT count(*) FROM lake_catalog._row_range_facts "
                   "WHERE ns='public' AND table_name='gv_publish'"), [(0,)])
        label = 'publication waits for open reader'
        oid = q("SELECT 'public.gv_publish'::regclass::oid")[0][0]
        with self.sessions() as contend:
            contend(label, 'SELECT * FROM gv_publish ORDER BY id', publish, [(2,)])
        self.check('publication blocked on host', any(row[2] == 'relation' and row[5] == oid
                   for row in self.result['waits'][label]), True)
        self.binding('gv_publish', 2, False)
        self.check('publication preserved intervening insert', self.rows('gv_publish'),
                   [(1,'frozen',1),(2,'active',2)])

    def stale(self):
        # An old transaction can pin a snapshot without locking the business host.
        q = self.q
        self.host('gv_old')
        q("INSERT INTO gv_old VALUES (1,'initial',1)")
        with closing(connect(self.db)) as old, closing(connect(self.db)) as reader:
            for session in (old, reader):
                run(session, 'BEGIN ISOLATION LEVEL REPEATABLE READ')
                q('SELECT count(*) FROM lake_catalog.namespace', session)
            self.start_freeze('gv_old', 2)
            self.check('stale transaction frozen count', q("SELECT lake_catalog.compact('gv_old'::regclass)"), [(1,)])
            try:
                q("INSERT INTO gv_old VALUES (2,'late',2)", old)
            except psycopg2.Error as exc:
                self.check('writes require read committed', exc.pgcode in ('40001','0A000'), True)
            else:
                raise AssertionError('repeatable read writer unexpectedly accepted')
            finally:
                run(old, 'ROLLBACK')
            self.check('old writer never entered frozen input', q('SELECT id FROM gv_old_dt1'), [(1,)])
            q("SELECT og_lake.flush('gv_old_snap2'::regclass)")
            q("INSERT INTO gv_old VALUES (3,'new',3)")
            q("SELECT lake_catalog.publish('gv_old'::regclass)")
            try:
                self.check('historical read after publication', q('SELECT * FROM gv_old', reader), [(1,'initial',1)])
            except psycopg2.Error as exc:
                self.check('stale read rejected by isolation or generation check',
                           exc.pgcode == '40001' or (exc.pgcode == '0A000' and 'READ COMMITTED' in str(exc)), True)
            finally:
                run(reader, 'ROLLBACK')
        self.check('fresh read after publication', self.rows('gv_old'), [(1,'initial',1),(3,'new',3)])

    def acl(self):
        self.host('gv_secure')
        q = self.q
        role = 'gv_app_' + self.token
        password = 'Og2!' + secrets.token_hex(14)
        run(self.admin, f"CREATE ROLE {role} NOLOGIN NOINHERIT PASSWORD '{password}'")
        q(f'GRANT USAGE ON SCHEMA public TO {role}')
        q(f'GRANT USAGE ON FOREIGN SERVER lake_srv TO {role}')
        q(f'GRANT SELECT ON gv_secure TO {role}')
        run(self.conn, f"SET ROLE {role} PASSWORD '{password}'")
        try:
            self.check('public read', self.rows('gv_secure'), [])
            self.reject('read-only role cannot write', "INSERT INTO gv_secure VALUES (1,'deny',1)", '42501')
            self.reject('delta read blocked', 'SELECT * FROM gv_secure_dt1', '42501')
            self.reject('delta write blocked', 'DELETE FROM gv_secure_dt1', '42501')
            self.reject('tombstone write blocked', 'INSERT INTO gv_secure_del1 VALUES (0)', '42501')
            self.reject('snapshot write blocked', 'DELETE FROM gv_secure_snap1', '42501')
        finally:
            run(self.conn, 'RESET ROLE')
        q(f'GRANT INSERT,UPDATE,DELETE ON gv_secure TO {role}')
        run(self.conn, f"SET ROLE {role} PASSWORD '{password}'")
        try:
            q("INSERT INTO gv_secure VALUES (1,'write',1)")
            self.check('role updates host', q('UPDATE gv_secure SET flag=2 RETURNING flag'), [(2,)])
            self.reject('grant on host does not grant delta', 'DELETE FROM gv_secure_dt1', '42501')
            self.check('role deletes host', q('DELETE FROM gv_secure'), 'DELETE 1')
        finally:
            run(self.conn, 'RESET ROLE')

        q("INSERT INTO gv_secure VALUES (2,'snapshot',2),(3,'delete',3)")
        self.start_freeze('gv_secure', 2)
        self.compact_publish('gv_secure', 2, 2)
        run(self.conn, f"SET ROLE {role} PASSWORD '{password}'")
        try:
            self.check('host grant allows Parquet read', self.rows('gv_secure'),
                       [(2,'snapshot',2),(3,'delete',3)])
            self.reject('grant does not expose published snapshot', 'SELECT * FROM gv_secure_snap2', '42501')
            self.reject('grant does not expose sequence', "SELECT nextval('gv_secure_row_id_seq')", '42501')
            self.check('role replaces snapshot row', q('UPDATE gv_secure SET flag=4 WHERE id=2'), 'UPDATE 1')
            self.check('role hides snapshot row', q('DELETE FROM gv_secure WHERE id=3'), 'DELETE 1')
            self.check('role sees merged result', self.rows('gv_secure'), [(2,'snapshot',4)])
        finally:
            run(self.conn, 'RESET ROLE')

    def differential(self):
        """Replay the same deterministic operations on a heap and the native host."""
        import random
        rnd = random.Random(260319)
        q = self.q
        self.host('gv_diff')
        q('CREATE TABLE heap_diff ' + SHAPE)
        q('CREATE TABLE source_diff ' + SHAPE)
        for table in ('gv_diff', 'heap_diff'):
            q(f"INSERT INTO {table} SELECT i,md5(i::text),i%5 FROM generate_series(1,120) i")
        for step in range(90):
            if step in (10, 40, 70):
                self.start_freeze('gv_diff', 2 + step // 30)
            if step in (19, 49, 79):
                count = q("SELECT lake_catalog.compact('gv_diff'::regclass)")[0][0]
                self.check(f'nonempty candidate {step}', count > 0, True)
            if step in (23, 53, 83):
                gen = 2 + step // 30
                q(f"SELECT og_lake.flush('gv_diff_snap{gen}'::regclass)")
                self.check(f'differential publish {step}', q("SELECT lake_catalog.publish('gv_diff'::regclass)"), [(gen,)])
            a, b = rnd.randint(1, 160), rnd.randint(2, 9)
            action = rnd.randrange(5)
            if action == 0:
                sql = f"INSERT INTO {{}} VALUES ({200+step},NULL,{a})"
            elif action == 1:
                sql = f"UPDATE {{}} SET txt=coalesce(txt,'')||'a',flag=flag+1 WHERE id%{b}=1"
            elif action == 2:
                sql = f"DELETE FROM {{}} WHERE id BETWEEN {a} AND {a+b}"
            elif action == 3:
                sql = f"UPDATE {{}} SET flag=NULL WHERE flag={b} AND id%2=0"
            else:
                q('TRUNCATE source_diff')
                q(f"INSERT INTO source_diff SELECT i,md5(i::text),{step} FROM generate_series({a},{a+b}) i")
                sql = ('MERGE INTO {} t USING source_diff s ON (t.id=s.id) '
                       'WHEN MATCHED THEN UPDATE SET flag=s.flag,txt=s.txt '
                       'WHEN NOT MATCHED THEN INSERT VALUES(s.id,s.txt,s.flag)')
            q('BEGIN')
            try:
                actual = q(sql.format('gv_diff'))
                expected = q(sql.format('heap_diff'))
                self.check(f'row count {step}', actual, expected)
                # Preserve duplicates and compare full values, including NULL.
                diff = q('SELECT count(*) FROM ((SELECT * FROM gv_diff EXCEPT ALL SELECT * FROM heap_diff) '
                         'UNION ALL (SELECT * FROM heap_diff EXCEPT ALL SELECT * FROM gv_diff)) d')
                self.check(f'rows {step}', diff, [(0,)])
            except BaseException:
                q('ROLLBACK')
                raise
            q('ROLLBACK' if step % 11 == 0 else 'COMMIT')
        self.check('committed result', self.rows('gv_diff'), self.rows('heap_diff'))

    def guards(self):
        q = self.q
        self.host('gv_guard')
        q("INSERT INTO gv_guard VALUES (1,'protected',7)")
        for i, statement in enumerate((
            'ALTER FOREIGN TABLE gv_guard ADD COLUMN extra int',
            'ALTER FOREIGN TABLE gv_guard RENAME TO renamed',
            'TRUNCATE gv_guard_dt1',
            'DROP TABLE gv_guard_del1',
            'ALTER TABLE gv_guard_dt1 RENAME TO renamed',
            'DROP SEQUENCE gv_guard_row_id_seq',
            'DROP FOREIGN TABLE gv_guard_snap1',
            'DROP FOREIGN TABLE gv_guard',
        )):
            self.reject(f'bound object protected {i+1}', statement, '2BP01')
        self.reject('legacy flush blocked', "SELECT og_lake.flush('gv_guard'::regclass)", '0A000')
        for name, setup, command, state in (
            ('read only', "UPDATE lake_catalog.table_info SET read_only=true WHERE table_name='gv_guard'",
             'DELETE FROM gv_guard', '25006'),
            ('dropped', "UPDATE lake_catalog.lake_table_status SET is_deleted=true WHERE tablename='gv_guard'",
             'SELECT * FROM gv_guard', '55000'),
            ('stale generation', "UPDATE lake_catalog.table_flush_sequence SET current_suffix_n=42 "
             "WHERE table_name='gv_guard'", 'UPDATE gv_guard SET flag=1', '55000'),
            ('import', "INSERT INTO lake_catalog._file_staging(table_name,namespace,file_path,status) "
             "VALUES('gv_guard','public','pending',0)", "INSERT INTO gv_guard VALUES (2,NULL,1)", '55000'),
        ):
            q('BEGIN')
            try:
                q(setup)
                self.reject(name, command, state)
            finally:
                q('ROLLBACK')
        self.check('all guards preserve contents', self.rows('gv_guard'), [(1,'protected',7)])
        q("CREATE FOREIGN TABLE gv_reserved(id int,row_id bigint) SERVER lake_srv "
          "OPTIONS(binding_mode 'gv',lake_schema 'main')")
        self.reject('reserved row identifier',
                    "SELECT lake_catalog.register_table('gv_reserved'::regclass)", '0A000')
        self.reject('no fallback to empty stream', 'SELECT * FROM gv_reserved', '55000')
        q('DROP FOREIGN TABLE gv_reserved')

    def ranges(self):
        q = self.q
        # Supply two independently committed physical files, with gaps and
        # descending row ids. Sorting logical ids cannot recover the offsets.
        q("CREATE FOREIGN TABLE gv_raw (id int, row_id bigint) SERVER lake_srv "
          "OPTIONS(binding_mode 'create',lake_schema 'main')")
        q("SELECT og_lake.set_option('gv_raw'::regclass,'data_inlining_row_limit','1')")
        q('INSERT INTO gv_raw VALUES (1,100),(2,101),(3,20)')
        q('INSERT INTO gv_raw VALUES (4,50),(5,57),(6,58)')
        files = q("SELECT count(*) FROM og_lake.list_files('gv_raw'::regclass)")
        self.check('two data files', files, [(2,)])
        sql = "SELECT first_row_id,row_upper,row_offset,record_count FROM " \
              "lake_catalog.candidate_ranges('gv_raw'::regclass) ORDER BY first_row_id"
        self.check('physical positions across files', q(sql),
                   [(20,21,2,3),(50,51,0,3),(57,59,1,3),(100,102,0,3)])
        q("SELECT og_lake.set_option('gv_raw'::regclass,'data_inlining_row_limit','500')")
        q('INSERT INTO gv_raw VALUES (7,201)')
        self.reject('unflushed tail is rejected', sql, '55000')

    def mixed(self):
        q = self.q
        self.host('gv_compare')
        q('CREATE TABLE reference_rows ' + SHAPE)
        for name in ('gv_compare', 'reference_rows'):
            q(f"INSERT INTO {name} SELECT i,repeat(md5(i::text),300),i%11 FROM generate_series(1,40) i")
        self.start_freeze('gv_compare', 2)
        for name in ('gv_compare', 'reference_rows'):
            q(f"UPDATE {name} SET txt=txt||'x' WHERE id%4=0")
            q(f"DELETE FROM {name} WHERE id%7=0")
        self.compact_publish('gv_compare', 2, 40)
        for name in ('gv_compare', 'reference_rows'):
            q(f"INSERT INTO {name} SELECT i,NULL,i%9 FROM generate_series(41,80) i")
        self.check('TOAST values and nulls across sources',
                   q("SELECT id,md5(txt),flag FROM gv_compare ORDER BY id"),
                   q("SELECT id,md5(txt),flag FROM reference_rows ORDER BY id"))
        q('SET enable_hashjoin=off')
        q('SET enable_mergejoin=off')
        q('SET enable_material=off')
        try:
            self.check('rescan join', q('SELECT count(*) FROM (VALUES(1),(4),(41),(80)) x(i) '
                       'JOIN gv_compare g ON i=id'), [(4,)])
        finally:
            q('RESET enable_hashjoin')
            q('RESET enable_mergejoin')
            q('RESET enable_material')
        plan = q('EXPLAIN (VERBOSE, ANALYZE) SELECT * FROM gv_compare')
        self.check('GV row estimate visible', any('GV Delta heap' in s for s, in plan), True)
        self.check('both sources returned rows', any('Parquet' in s for s, in plan)
                   and any('Delta' in s for s, in plan), True)
        self.check('join of two host scans', q('SELECT count(*) FROM gv_compare a JOIN gv_compare b '
                   'ON a.id=b.id AND a.flag=b.flag'), [(75,)])
        q("MERGE INTO gv_compare t USING reference_rows s ON(t.id=s.id) "
          "WHEN MATCHED AND s.id=80 THEN DELETE WHEN MATCHED THEN DO NOTHING")
        self.check('merge skips the remaining rows', q('SELECT count(*) FROM gv_compare'), [(74,)])

    def typed(self):
        from io import StringIO
        q = self.q
        q("CREATE FOREIGN TABLE gv_typed (id int NOT NULL, amount numeric(12,2), cancelled bool, "
          "note text DEFAULT 'new') SERVER lake_srv OPTIONS(binding_mode 'gv',lake_schema 'main')")
        q("SELECT lake_catalog.register_table('gv_typed'::regclass)")
        q("INSERT INTO gv_typed(id,amount) VALUES (1,3.75),(2,5.25)")
        with self.conn.cursor() as cur:
            cur.copy_expert('COPY gv_typed (id,amount,note) FROM STDIN',
                            StringIO('3\t12.50\tthree\n4\t-7.50\tfour\n'))
        self.reject('typed not null', 'INSERT INTO gv_typed(id) VALUES (NULL)', '23502')
        sql = "SELECT id,amount::text,cancelled,note FROM gv_typed ORDER BY id"
        expected = [(1, '3.75', None, 'new'), (2, '5.25', None, 'new'),
                    (3, '12.50', None, 'three'), (4, '-7.50', None, 'four')]
        self.check('default and copy', q(sql), expected)
        self.start_freeze('gv_typed', 2)
        self.compact_publish('gv_typed', 2, 4)
        self.check('decimal and NULL round trip', q(sql), expected)
        q('UPDATE gv_typed SET cancelled=true,amount=amount-1 WHERE id=3')
        self.check('typed replacement', q("SELECT amount::text,cancelled FROM gv_typed WHERE id=3"),
                   [('11.50', True)])
        q('ANALYZE gv_typed')
        self.check('analyze visible count', q("SELECT reltuples::int FROM pg_class WHERE oid="
                   "'gv_typed'::regclass"), [(4,)])
        plan = q('EXPLAIN (VERBOSE) SELECT * FROM gv_typed')
        self.check('analyzed plan', 'rows=4 ' in plan[0][0], True)

    def bulk_publish(self):
        """Force two bounded native flushes and interrupt a compaction transaction."""
        q = self.q
        self.host('gv_files')
        q("INSERT INTO gv_files SELECT i,'x',i FROM generate_series(1,300000) i")
        self.start_freeze('gv_files', 2)
        q("SELECT og_lake.set_option('gv_files_snap2'::regclass,'data_inlining_row_limit','400000')")
        step = "SELECT lake_catalog.compact('gv_files'::regclass,50000)"
        publish = "SELECT lake_catalog.publish('gv_files'::regclass)"
        flush = "SELECT og_lake.flush('gv_files_snap2'::regclass)"
        self.reject('negative batch size', "SELECT lake_catalog.compact('gv_files'::regclass,-1)", '22023')
        self.check('first batch', q(step), [(-1,)])
        self.reject('incomplete candidate cannot publish', publish, '55000')
        q('BEGIN')
        try:
            self.check('rolled back batch', q(step), [(-1,)])
        finally:
            q('ROLLBACK')
        self.check('rollback preserves progress', q('SELECT count(*) FROM gv_files_snap2'), [(50000,)])
        for i in range(2, 7):
            self.check(f'resumed batch {i}', q(step), [(-1,)])
        self.check('all rows copied', q(step), [(300000,)])
        q(flush)
        files = "SELECT count(*) FROM og_lake.list_files('gv_files_snap2'::regclass)"
        self.check('one file and an inline tail', q(files), [(1,)])
        self.reject('tail cannot be lost', publish, '55000')
        self.check('failed publication left old rows readable',
                   q('SELECT count(*),sum(id)::bigint FROM gv_files'), [(300000,45000150000)])
        q('UPDATE gv_files SET flag=-1 WHERE id IN (1,262144,262145,300000)')
        q('DELETE FROM gv_files WHERE id IN (2,262146)')
        q("INSERT INTO gv_files VALUES (300001,'extra',10)")
        q(flush)
        self.check('two flushed files', q(files), [(2,)])
        self.check('two-file publication', q(publish), [(2,)])
        self.check('published result', q("SELECT count(*),sum(id)::bigint FROM gv_files"),
                   [(299999,45000150000-2-262146+300001)])
        self.check('concurrent generation retained',
                   q('SELECT id,flag FROM gv_files WHERE id IN (1,2,262144,262145,262146,300000,300001) ORDER BY id'),
                   [(1,-1),(262144,-1),(262145,-1),(300000,-1),(300001,10)])
        self.check('file counts', q("SELECT count(*),sum(record_count)::bigint FROM lake_catalog.datafile "
                   "WHERE table_name='public/gv_files'"), [(2,300000)])
        self.check('file ranges', q("SELECT count(DISTINCT file_path),sum(row_upper-first_row_id)::bigint "
                   "FROM lake_catalog._row_range_facts WHERE table_name='gv_files' AND end_snapshot IS NULL"),
                   [(2,300000)])
        self.check('physical id round trip', q("SELECT count(*) FROM gv_files_snap2 WHERE row_id<>id-1"), [(0,)])

    def batch(self):
        self.host('gv_many')
        q, n = self.q, self.args.rows
        q(f"INSERT INTO gv_many SELECT i, 'x', i FROM generate_series(1,{n}) i")
        q('BEGIN')
        try:
            self.check('batch update count', q('UPDATE gv_many SET flag=flag+1'), f'UPDATE {n}')
            self.check('batch identity and values', q('SELECT count(*),count(DISTINCT row_id),'
                       'sum(flag)::bigint FROM gv_many_dt1'), [(n,n,n*(n+3)//2)])
            self.check('batch delete count', q('DELETE FROM gv_many'), f'DELETE {n}')
            self.check('full delete', self.rows('gv_many'), [])
        finally:
            q('ROLLBACK')
        self.check('batch rollback', q('SELECT count(*),sum(flag)::bigint FROM gv_many'),
                   [(n,n*(n+1)//2)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--cases', nargs='+', choices=CASES, default=CASES)
    parser.add_argument('--rows', type=int, default=1000)
    args = parser.parse_args()
    if not os.environ.get('PGHOST', '').startswith('/') or not args.work.is_dir() or args.output.exists():
        parser.error('use a local socket, a private work directory and a fresh output file')
    if args.rows <= 0 or len(set(args.cases)) != len(args.cases):
        parser.error('positive row count and distinct case names required')
    s = GvSuite(args)
    s.result.update(status='fail', waits={}, rows=args.rows, gv_script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        s.q('CREATE EXTENSION IF NOT EXISTS og_lake_gv')
        s.execute()
        s.result['status'] = 'pass'
    except Exception as error:
        s.result['error'] = str(error)
        raise
    finally:
        s.conn.close()
        s.admin.close()
        s.log.close()
        args.output.write_text(json.dumps(s.result, indent=2, default=str) + '\n')
        print(s.result['status'], len(s.result['waits']), 'waits,', len(s.result['checks']), 'checks', flush=True)


if __name__ == '__main__':
    main()
