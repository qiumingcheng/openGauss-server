#!/usr/bin/env python3
"""GV-shaped sibling views, event-specific triggers and mixed-mode row locks.

Use the private Release node and the arguments documented in native_gv_view.py.
Inherit the ordinary write, plan and EPQ assertions unchanged; only the relation
factory and the way trigger calls are observed differ between the two layouts.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import os
import statistics
import time
from pathlib import Path
import uuid

import psycopg2

from native_gv_layout import wait_for_lock
from native_gv_view import ACTIONS, COLUMNS, TURN_OFF, TURN_ON, ViewSuite
from native_merge_sync import connect, run


CASES = ['layout', 'switch', 'prepared', 'observe', 'whole', 'aliases', 'duplicate',
         'columns', 'privileges', 'binding', 'cycle', 'freeze', 'versions', 'row_keys',
         'reverse_wait', 'merge_wait', 'mixed', 'merge', 'transaction', 'evolution', 'epq',
         'joined_epq', 'merge_epq', 'concurrency', 'insert_race', 'guards', 'returning', 'indexes',
         'suffix', 'differential', 'publish_guard', 'optional_binding', 'identity_guards', 'unindexed',
         'grant_evolution', 'change_oid', 'ddl_wait']


class AlignedSuite(ViewSuite):
    def inner(self, table):
        return self.identity(table)[1]

    def lake(self, name, shape=COLUMNS, layout=None):
        layout = layout or self.args.layout
        self.q(TURN_ON)
        storage = getattr(self.args, 'storage', None)
        options = f' WITH (storage_type={storage})' if storage else ''
        self.q(f'CREATE TABLE public.{name}_template {shape}{options}')
        self.q(f"SELECT lake_catalog.create_view_table('public','{name}',"
               f"'public.{name}_template'::regclass,'{layout}')")

    def snapshot_delete(self):
        """Time a single native DELETE on a published three-integer lake."""
        q, n = self.q, self.args.rows
        self.lake('a_pure', '(id integer, amount integer, flag integer)')
        storage = self.args.storage or 'astore'
        key_am = 'ubtree' if storage == 'ustore' else 'btree'
        for gen in range(1, 4):
            if gen > 1:
                self.freeze_table('a_pure')
                self.publish('a_pure', gen)
            dt, de = f'a_pure_dt{gen}', f'a_pure_del{gen}'
            pair = f"('public.{dt}'::regclass, 'public.{de}'::regclass)"
            self.check(f'generation {gen} storage', q(
                f"SELECT relname, 'storage_type={storage}'=ANY(reloptions) "
                f"FROM pg_class WHERE oid IN {pair} ORDER BY 1"), [(de, True), (dt, True)])
            indexed = [de, dt] if self.args.layout == 'gv' else [de]
            self.check(f'generation {gen} index layout', q(f"""
                SELECT h.relname, am.amname, a.attname, i.indnatts, i.indisunique,
                       i.indisvalid AND i.indisready
                  FROM pg_index i JOIN pg_class h ON h.oid=i.indrelid
                  JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam
                  JOIN pg_attribute a ON a.attrelid=h.oid AND a.attnum=i.indkey[0]
                 WHERE h.oid IN {pair} ORDER BY 1"""),
                [(t, key_am, 'row_id', 1, False, True) for t in indexed])
            if gen == 2:
                self.check('load', q(f'INSERT INTO a_pure SELECT g,g,1 FROM generate_series(1,{n}) g'),
                           f'INSERT 0 {n}')
        self.check('empty Delta and Delete', q(
            'SELECT (SELECT count(*) FROM a_pure_dt3), (SELECT count(*) FROM a_pure_del3)'), [(0, 0)])
        files = "SELECT data_file, data_file_size_bytes FROM og_lake.list_files('a_pure_snap3'::regclass) ORDER BY 1"
        original = q(files)
        self.check('published Parquet', bool(original), True)
        sql = 'DELETE FROM a_pure'
        self.check('native write', 'Lake View Write: Native' in self.plan(sql), True)
        totals = 'SELECT count(*),count(DISTINCT id),sum(amount),sum(flag) FROM a_pure'
        expected = [(n, n, n*(n+1)//2, n)]
        self.check('visible before deletion', q(totals), expected)
        start = time.perf_counter()
        status = run(self.conn, sql)
        self.result['snapshot_delete'] = dict(rows=n, seconds=time.perf_counter()-start, storage=storage)
        self.check('delete count', status, f'DELETE {n}')
        with closing(connect(self.db)) as peer:
            self.check('committed view and markers', q(
                'SELECT (SELECT count(*) FROM a_pure), (SELECT count(*) FROM a_pure_dt3), '
                'count(*),count(DISTINCT row_id),min(row_id),max(row_id) FROM a_pure_del3', peer),
                [(0, 0, n, n, 0, n-1)])
            self.check('unchanged snapshot', q(totals + '_snap3', peer), expected)
            self.check('unchanged files', q(files, peer), original)

    def calls(self, table):
        # All three triggers share one extension function. Count the function once.
        return self.q(f"""
            SELECT coalesce(pg_stat_get_xact_function_calls(t.tgfoid),0)
              FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
             WHERE t.tgrelid='public.{table}'::regclass AND p.proname='gv_view_legacy_dml'
             LIMIT 1""")[0][0]

    def identity(self, name):
        value = self.q("SELECT table_uuid FROM lake_catalog.table_info "
                       f"WHERE namespace='public' AND table_name='{name}'")[0][0]
        self.check(name + ' canonical UUID', value, str(uuid.UUID(value)))
        return value, f'public."lake_inner_{value}"'

    def layout(self):
        q = self.q
        self.lake('a_layout')
        uid, inner = self.identity('a_layout')
        # ROW | INSTEAD OF | INSERT, DELETE or UPDATE, respectively.
        self.check('independent trigger events and UUIDs', q(
            "SELECT tgname,tgtype FROM pg_trigger WHERE tgrelid='a_layout'::regclass ORDER BY tgtype"),
            [(op + '_trigger_' + uid, kind) for op, kind in (('i', 69), ('d', 73), ('u', 81))])
        for view in ('public.a_layout', inner):
            refs = q(f"""SELECT DISTINCT c.relname
                        FROM pg_rewrite r JOIN pg_depend d ON d.objid=r.oid
                        JOIN pg_class c ON c.oid=d.refobjid
                        WHERE r.ev_class='{view}'::regclass AND r.ev_class<>c.oid
                          AND d.classid='pg_rewrite'::regclass AND d.refclassid='pg_class'::regclass
                        ORDER BY 1""")
            self.check(view + ' depends directly on its three members', refs,
                       [('a_layout_del1',), ('a_layout_dt1',), ('a_layout_snap1',)])
        self.reject('private identity hidden', 'SELECT _row_id FROM a_layout', '42703')
        q("INSERT INTO a_layout VALUES (1,10,'same'),(1,10,'same'),(2,NULL,NULL)")
        self.check('duplicate payloads have distinct identities',
                   q(f'SELECT id,_row_id FROM {inner} ORDER BY 2'), [(1,0), (1,1), (2,2)])
        self.check('update both without reverse lookup', q(
            'UPDATE a_layout SET amount=amount+1 WHERE id=1'), 'UPDATE 2')
        q('CREATE INDEX a_layout_amount ON a_layout_dt1(amount)')
        q('SET enable_seqscan=off')
        try:
            update = 'UPDATE a_layout SET amount=12 WHERE amount=11'
            plan = self.plan(update, True)
            self.check('target index scan', 'a_layout_amount' in plan, True)
            self.check('native target with index', 'Lake View Write: Native' in plan, True)
            self.check('secondary values removed', q('SELECT id FROM a_layout_dt1 WHERE amount=11'), [])
            self.check('index update preserves both identities',
                       q('SELECT row_id FROM a_layout_dt1 WHERE amount=12 ORDER BY 1'), [(0,), (1,)])
        finally:
            q('RESET enable_seqscan')
        self.check('null row deleted', q('DELETE FROM a_layout WHERE amount IS NULL'), 'DELETE 1')

    def privileges(self):
        q = self.q
        self.lake('a_acl')
        _, inner = self.identity('a_acl')
        role = 'aligned_app_' + self.token
        with self.application(role) as (app, denied):
            q(f'GRANT SELECT, INSERT ON a_acl TO {role}')
            q(f'GRANT SELECT ON a_acl_snap1 TO {role}')
            denied('view-only access to row identity', f'SELECT * FROM {inner}')
            denied('app cannot change delta', 'UPDATE a_acl_dt1 SET amount=0')
            denied('app cannot record a tombstone', 'INSERT INTO a_acl_del1 VALUES(1)')
            denied('app cannot allocate private IDs', "SELECT nextval('a_acl_row_id_seq')")
            self.check('Snap SELECT grant permits normal insert',
                       q('INSERT INTO a_acl(id,amount) VALUES(1,10)', app), 'INSERT 0 1')
            merge = 'MERGE INTO a_acl t USING (SELECT 2 id,15 amount) s ON t.id=s.id' + ACTIONS
            denied('MERGE checks unused UPDATE privilege', merge)
            q(f'GRANT UPDATE ON a_acl TO {role}')
            self.check('allowed MERGE', q(merge, app), 'MERGE 1')
            q('PREPARE acl_plan AS UPDATE a_acl SET amount=amount+1 WHERE id=1', app)
            for switch in (TURN_OFF, TURN_ON):
                q(switch, app)
                self.check(switch + ' write as application', q('EXECUTE acl_plan', app), 'UPDATE 1')
                q(f'REVOKE UPDATE ON a_acl FROM {role}')
                denied(switch + ' revoked cached plan', 'EXECUTE acl_plan')
                q(f'GRANT UPDATE ON a_acl TO {role}')
            denied('app cannot write Snap', 'DELETE FROM a_acl_snap1')
            q('BEGIN')
            try:
                q(f'GRANT UPDATE ON a_acl_snap1 TO {role}')
                self.reject('write grant on private snapshot', 'UPDATE a_acl SET amount=0', '42501')
            finally:
                q('ROLLBACK')
        self.check('only allowed writes', self.rows('a_acl'), [(1,12,None), (2,15,None)])

    def binding(self):
        """Reject silent changes, even when the set of dependent relations is unchanged."""
        q = self.q
        self.lake('a_guard')
        uid, inner = self.identity('a_guard')
        q('INSERT INTO a_guard VALUES(1,10,NULL)')
        q('PREPARE guard_inc AS UPDATE a_guard SET amount=amount+1')
        self.check('original plan', q('EXECUTE guard_inc'), 'UPDATE 1')
        for label, ddl in (
            ('public filter', """CREATE OR REPLACE VIEW a_guard AS
                SELECT id,amount,note FROM a_guard_dt1 WHERE id<>1
                UNION ALL SELECT id,amount,note FROM a_guard_snap1 s
                WHERE NOT EXISTS(SELECT 1 FROM a_guard_del1 d WHERE d.row_id=s.row_id)"""),
            ('incorrect private identity', f"""CREATE OR REPLACE VIEW {inner} AS
                SELECT id,amount,note,row_id+1 AS _row_id FROM a_guard_dt1
                UNION ALL SELECT id,amount,note,row_id FROM a_guard_snap1 s
                WHERE NOT EXISTS(SELECT 1 FROM a_guard_del1 d WHERE d.row_id=s.row_id)"""),
            ('wrong private deletion mask', f"""CREATE OR REPLACE VIEW {inner} AS
                SELECT id,amount,note,row_id AS _row_id FROM a_guard_dt1
                UNION ALL SELECT id,amount,note,row_id FROM a_guard_snap1 s
                WHERE NOT EXISTS(SELECT 1 FROM a_guard_del1 d WHERE d.row_id<>s.row_id)"""),
            ('catalog UUID differs', "UPDATE lake_catalog.table_info SET table_uuid=gen_random_uuid()::text "
                                      "WHERE table_name='a_guard'"),
        ):
            q('BEGIN')
            try:
                q(ddl)
                self.reject(label, 'EXECUTE guard_inc', '55000')
            finally:
                q('ROLLBACK')
        q('BEGIN')
        try:
            # An unrelated function behind exactly the expected trigger name must run.
            q("""CREATE FUNCTION aligned_audit() RETURNS trigger LANGUAGE plpgsql AS $fn$
                 BEGIN RAISE EXCEPTION 'custom trigger invoked' USING ERRCODE='P0001'; END $fn$""")
            q(f'DROP TRIGGER "u_trigger_{uid}" ON a_guard')
            q(f'CREATE TRIGGER "u_trigger_{uid}" INSTEAD OF UPDATE ON a_guard '
              f"FOR EACH ROW EXECUTE PROCEDURE aligned_audit('{uid}')")
            self.reject('forged system trigger remains a user trigger', 'EXECUTE guard_inc', 'P0001')
        finally:
            q('ROLLBACK')
            q('DEALLOCATE guard_inc')
        self.check('rejected plans left no side effects', self.rows('a_guard'), [(1,11,None)])

    def cycle(self):
        q = self.q
        self.lake('a_cycle', "(id int NOT NULL, note text DEFAULT 'fresh')")
        _, inner = self.identity('a_cycle')
        q('INSERT INTO a_cycle(id) VALUES(1)')
        self.freeze_table('a_cycle')
        self.publish('a_cycle', 2)
        q('INSERT INTO a_cycle VALUES(2,NULL)')
        q("PREPARE cycle_edit AS UPDATE a_cycle SET note=note||'!' WHERE id=1")
        oid_sql = f"SELECT 'a_cycle'::regclass::oid, '{inner}'::regclass::oid"
        before = q(oid_sql)[0]
        q("SELECT lake_catalog.add_view_column('a_cycle'::regclass,'amount','int'::regtype,'42')")
        after = q(oid_sql)[0]
        self.check('public view survives column addition', after[0], before[0])
        self.check('replacement of private view', after[1] != before[1], True)
        self.check('active row id physically precedes new column', q(
            "SELECT attname FROM pg_attribute WHERE attrelid='a_cycle_dt2'::regclass "
            "AND attnum>0 AND NOT attisdropped ORDER BY attnum"), [('id',), ('note',), ('row_id',), ('amount',)])
        self.check('new default across Delta and Snap', self.rows('a_cycle'), [(1,'fresh',42), (2,None,42)])
        self.check('prepared statement after column addition', q('EXECUTE cycle_edit'), 'UPDATE 1')
        q(TURN_OFF)
        q('INSERT INTO a_cycle(id,amount) VALUES(3,NULL)')
        q('INSERT INTO a_cycle(id) VALUES(4)')
        q(TURN_ON)
        self.freeze_table('a_cycle')
        self.check('freeze reuses view OIDs', q(oid_sql), [after])
        self.check('old tombstone does not suppress replacement',
                   q('EXECUTE cycle_edit'), 'UPDATE 1')
        self.check('new mask for frozen row', q('SELECT row_id FROM a_cycle_del3'), [(0,)])
        self.publish('a_cycle', 3)
        self.check('cached plan follows new relation', q('EXECUTE cycle_edit'), 'UPDATE 1')
        q('DEALLOCATE cycle_edit')
        self.check('defaults, explicit NULLs and logical IDs after publish',
                   q(f'SELECT * FROM {inner} ORDER BY id'),
                   [(1,'fresh!!!',42,0), (2,None,42,1), (3,'fresh',None,2), (4,'fresh',42,3)])
        self.check('ordinary row ID indexes after publication', q("""
            SELECT c.relname,i.indisunique,a.attname FROM pg_index i
            JOIN pg_class c ON c.oid=i.indrelid
            JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
            WHERE c.relname IN ('a_cycle_dt3','a_cycle_del3')
            AND i.indisready AND i.indisvalid ORDER BY 1"""),
            [('a_cycle_del3',False,'row_id'), ('a_cycle_dt3',False,'row_id')])

    def optional_binding(self):
        """Do not depend on the local publisher's extra JSON field."""
        q = self.q
        self.lake('a_snapoid')
        update = ("UPDATE lake_catalog.snapshot SET summary={} WHERE table_id="
                  "(SELECT id FROM lake_catalog.table_info WHERE namespace='public' AND table_name='a_snapoid')")
        q("INSERT INTO a_snapoid VALUES(1,10,'a')")
        q("PREPARE edit_snap AS UPDATE a_snapoid SET amount=amount+1")
        for i, summary in enumerate(("NULL", "'{}'::jsonb")):
            q(update.format(summary))
            for switch in (TURN_ON, TURN_OFF):
                q(switch)
                self.check('no optional OID ' + switch, q('EXECUTE edit_snap'), 'UPDATE 1')
            self.check('both paths agree ' + str(i), self.rows('a_snapoid'), [(1,12+2*i,'a')])
        q(TURN_ON)
        q('BEGIN')
        try:
            q(update.format("""'{"relation_oid":1}'::jsonb"""))
            self.reject('conflicting OID never ignored', 'EXECUTE edit_snap', '55000')
        finally:
            q('ROLLBACK')
        self.freeze_table('a_snapoid')
        self.publish('a_snapoid', 2)
        self.check('revalidated without old summary', q('EXECUTE edit_snap'), 'UPDATE 1')
        q('DEALLOCATE edit_snap')
        self.check('one version after publish', self.rows('a_snapoid'), [(1,15,'a')])

    def identity_guards(self):
        """Simulate corrupt internal records and an accidental sequence reset."""
        q = self.q
        for name, layout in [('a_indexed','gv'), ('a_unindexed','gv_no_dt_index')]:
            self.lake(name, layout=layout)
            seq = name + '_row_id_seq'
            q(f'ALTER SEQUENCE {seq} MAXVALUE 1 CYCLE')
            for switch in (TURN_ON, TURN_OFF):
                q(switch)
                self.reject(layout + switch + ' refuse cycling', f'INSERT INTO {name}(id) VALUES(1),(2),(3)', '23505')
                self.check('cycle did not leave partial rows', self.rows(name), [])
            q(f'ALTER SEQUENCE {seq} NO MAXVALUE NO CYCLE')
            q(f"SELECT setval('{seq}',0,false)")
            q(TURN_ON)
            q(f'INSERT INTO {name}(id,amount) VALUES(1,10),(2,20)')
            for switch in (TURN_ON, TURN_OFF):
                q(switch)
                q(f"SELECT setval('{seq}',0,false)")
                self.reject(layout + switch + ' duplicate sequence', f'INSERT INTO {name}(id) VALUES(3)', '23505')
            q(TURN_ON)
            q(f"SELECT setval('{seq}',0,false)")
            self.reject('watermark catches reset before freeze',
                        f"SELECT lake_catalog.freeze_view_table('{name}'::regclass)", '55000')
            q(f"SELECT setval('{seq}',2,false)")
            q('BEGIN')
            try:
                q(f'INSERT INTO {name}_dt1(id,amount,row_id) VALUES(99,999,0)')
                self.reject('never use first duplicate for UPDATE',
                            f'UPDATE {name} SET amount=0 WHERE id=1', '55000')
            finally:
                q('ROLLBACK')
            self.check('failed mutation intact', self.rows(name), [(1,10,None),(2,20,None)])
            self.freeze_table(name)
            self.check('frozen update', q(f'UPDATE {name} SET amount=11 WHERE id=1'), 'UPDATE 1')
            self.publish(name, 2)
            self.check('post-publish IUD', q(f'DELETE FROM {name} WHERE id=2'), 'DELETE 1')
            self.check('surviving identity', q(f'SELECT id,amount,_row_id FROM {self.inner(name)}'), [(1,11,0)])

    def probes(self):
        """Same indexed business lookup, with and without a row_id lookup path."""
        q, n = self.q, self.args.rows
        self.lake('a_probe', layout='gv_no_dt_index')
        q(f"INSERT INTO a_probe SELECT i,i,'probe' FROM generate_series(1,{n}) i")
        q('CREATE INDEX a_probe_business ON a_probe_dt1(id)')
        q('ANALYZE a_probe_dt1')
        q('SET enable_seqscan=off')
        try:
            timings = self.result['probes'] = {}
            for indexed in (False, True):
                if indexed:
                    q('CREATE INDEX a_probe_identity ON a_probe_dt1(row_id)')
                label = 'btree' if indexed else 'unindexed'
                sql = f'UPDATE a_probe SET amount=amount+1 WHERE id={n}'
                self.check('business key index ' + label, 'a_probe_business' in self.plan(sql), True)
                samples = []
                for trial in range(6):
                    q('BEGIN')
                    try:
                        start = time.perf_counter()
                        status = q(sql)
                        elapsed = (time.perf_counter() - start)*1000
                        self.check(label + ' count', status, 'UPDATE 1')
                        self.check(label + ' actual identity',
                                   q(f'SELECT amount,row_id FROM a_probe_dt1 WHERE id={n}'), [(n+1,n-1)])
                        if trial:
                            samples.append(elapsed)
                    finally:
                        q('ROLLBACK')
                timings[label] = dict(milliseconds=samples, median_ms=statistics.median(samples))
        finally:
            q('RESET enable_seqscan')
        self.check('no persistent write', q(f'SELECT amount FROM a_probe WHERE id={n}'), [(n,)])

    def unindexed(self):
        q = self.q
        self.lake('a_map', layout='gv_no_dt_index')
        q('INSERT INTO a_map(id,amount) SELECT i,i FROM generate_series(1,6000) i')
        q('CREATE INDEX a_map_business ON a_map_dt1(id)')
        q("SET work_mem='64kB'")
        try:
            self.check('streaming insert needs no full directory', q(
                'INSERT INTO a_map(id,amount) VALUES (6001,6001)'), 'INSERT 0 1')
            self.reject('directory cannot overrun work_mem', 'UPDATE a_map SET amount=-1 WHERE id=1', '54000')
        finally:
            q('RESET work_mem')
        with closing(connect(self.db)) as peer:
            q('BEGIN', peer)
            try:
                q('LOCK TABLE a_map_dt1 IN ROW EXCLUSIVE MODE', peer)
                self.reject('unindexed conflict before mutation',
                            'UPDATE a_map SET amount=-1 WHERE id=1', '40001')
                self.check('insert needs no lock upgrade',
                           q('INSERT INTO a_map(id,amount) VALUES(6002,6002)'), 'INSERT 0 1')
            finally:
                q('ROLLBACK', peer)
        self.check('no conflict partials', q('SELECT count(*),min(amount) FROM a_map'), [(6002,1)])
        q('PREPARE map_inc AS UPDATE a_map SET amount=amount+1 WHERE id=1')
        self.check('successful retry', q('EXECUTE map_inc'), 'UPDATE 1')
        q('CREATE INDEX a_map_rid ON a_map_dt1(row_id)')
        q("SET work_mem='64kB'")
        try:
            self.check('new btree picked up by prepared plan', q('EXECUTE map_inc'), 'UPDATE 1')
            q('DROP INDEX a_map_rid')
            self.reject('stale btree cannot be reused', 'EXECUTE map_inc', '54000')
        finally:
            q('RESET work_mem')
        self.freeze_table('a_map')
        self.check('business index did not enable a new row index', q(
            "SELECT count(*) FROM pg_index WHERE indrelid='a_map_dt2'::regclass"), [(0,)])
        self.check('prepared writes to next generation', q('EXECUTE map_inc'), 'UPDATE 1')
        self.publish('a_map', 2)
        self.check('rollover row identity', q('SELECT id,amount,row_id FROM a_map_dt2'), [(1,4,0)])
        q('DEALLOCATE map_inc')

    def grant_evolution(self):
        q = self.q
        self.lake('a_grant', '(id int,amount int)')
        role = 'aligned_evo_' + self.token
        with self.application(role) as (app, denied):
            q(f'GRANT SELECT,UPDATE,INSERT ON a_grant TO {role}')
            q('INSERT INTO a_grant VALUES(1,10)', app)
            q('PREPARE app_inc AS UPDATE a_grant SET amount=amount+1 WHERE id=1', app)
            self.check('before ADD COLUMN', q('EXECUTE app_inc', app), 'UPDATE 1')
            q("SELECT lake_catalog.add_view_column('a_grant'::regclass,'extra','int'::regtype,'17')")
            for switch in (TURN_OFF, TURN_ON):
                q(switch, app)
                self.check('grants after column change ' + switch, q('EXECUTE app_inc', app), 'UPDATE 1')
                denied('no DELETE granted after column change', 'DELETE FROM a_grant')
            self.check('default and permissions retained', q('SELECT * FROM a_grant', app), [(1,13,17)])

    def change_oid(self):
        """A GV DDL can replace both public and private OIDs after adding a column."""
        q = self.q
        self.lake('a_rebind')
        _, inner = self.identity('a_rebind')
        q('INSERT INTO a_rebind(id,amount) VALUES(1,10)')
        q('PREPARE rebind AS UPDATE a_rebind SET amount=amount+1 WHERE id=1')
        self.check('original prepared write', q('EXECUTE rebind'), 'UPDATE 1')
        ids = f"SELECT 'a_rebind'::regclass::oid,'{inner}'::regclass::oid"
        before = q(ids)[0]
        q('BEGIN')
        try:
            q("SELECT lake_catalog.add_view_column('a_rebind'::regclass,'new_col','int'::regtype,'8')")
            sql = q("SELECT pg_get_viewdef('a_rebind'::regclass)")[0][0]
            triggers = q("SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid='a_rebind'::regclass")
            q('DROP VIEW a_rebind RESTRICT')
            q('CREATE VIEW public.a_rebind AS ' + sql)
            q('ALTER VIEW public.a_rebind ALTER COLUMN new_col SET DEFAULT 8')
            for (trigger,) in triggers:
                q(trigger)
            q('COMMIT')
        finally:
            if self.conn.get_transaction_status() != 0:
                q('ROLLBACK')
        after = q(ids)[0]
        self.check('both OIDs replaced', all(a != b for a, b in zip(before, after)), True)
        self.check('rebound native plan', 'Lake View Write: Native' in self.plan('EXECUTE rebind'), True)
        self.check('write on new OID', q('EXECUTE rebind'), 'UPDATE 1')
        q(TURN_OFF)
        self.check('trigger on new OID', q('EXECUTE rebind'), 'UPDATE 1')
        q('DEALLOCATE rebind')
        self.check('same row, new column', q(f'SELECT id,amount,new_col,_row_id FROM {inner}'), [(1,13,8,0)])

    def ddl_wait(self):
        q = self.q
        self.lake('a_ddl')
        q('INSERT INTO a_ddl(id,amount) VALUES(1,1)')
        q('PREPARE ddl_inc AS UPDATE a_ddl SET amount=amount+1 WHERE id=1')
        with closing(connect(self.db)) as ddl, closing(connect(self.db)) as observer, ThreadPoolExecutor(1) as pool:
            ids = tuple(run(c, 'SELECT pg_backend_pid()')[0][0] for c in (self.conn, ddl))
            for switch, action in [(TURN_ON,'freeze'), (TURN_OFF,'publish')]:
                q(switch)
                q('BEGIN')
                try:
                    self.check('write before ' + action, q('EXECUTE ddl_inc'), 'UPDATE 1')
                    q('SELECT id FROM a_ddl')
                    future = pool.submit(q, f"SELECT lake_catalog.{action}_view_table('a_ddl'::regclass)", ddl)
                    waits = wait_for_lock(observer, ids, future)
                    self.result['waits'][action + ' behind active writer'] = waits
                    self.check('DDL waits on public relation ' + action, any(r[2]=='relation' for r in waits), True)
                    q('COMMIT')
                finally:
                    if self.conn.get_transaction_status() != 0:
                        q('ROLLBACK')
                future.result(timeout=35)
        q(TURN_ON)
        self.check('new generation used', q('EXECUTE ddl_inc'), 'UPDATE 1')
        self.check('no lost or repeated increment', q('SELECT id,amount FROM a_ddl'), [(1,4)])
        self.check('latest row in new Delta', q('SELECT amount,row_id FROM a_ddl_dt2'), [(4,0)])
        q('DEALLOCATE ddl_inc')

    def row_keys(self):
        """Test the documented 32-bit key, not just agreement between two local implementations."""
        q = self.q
        self.lake('a_keys')
        high = 2**32 + 7
        for number in (0, 2**32-1, 2**32, high):
            self.check('lock key for ' + str(number), q(f"""
                SELECT lake_catalog.lake_row_dml_lock_key('public','a_keys',{number}::bigint)
                 = (hashtext('public.a_keys')::bigint << 32) + {number % 2**32}::bigint"""), [(True,)])
        q("SELECT setval('a_keys_row_id_seq',7,false)")
        q("INSERT INTO a_keys VALUES(1,10,'low')")
        q(f"SELECT setval('a_keys_row_id_seq',{high},false)")
        q("INSERT INTO a_keys VALUES(2,10,'high')")
        self.freeze_table('a_keys')
        self.publish('a_keys', 2)
        with self.sessions() as contend:
            contend('legacy Snap to native Delta',
                    'UPDATE a_keys SET amount=30 WHERE id=2',
                    'UPDATE a_keys SET amount=amount+1 WHERE id=2', None, legacy=True, rechecks=1)
            self.check('latest target was used', q('SELECT row_id,amount FROM a_keys_dt2'), [(high,31)])
            self.check('only one snapshot marker', q('SELECT * FROM a_keys_del2'), [(high,)])
            contend('same key but different logical rows',
                    'UPDATE a_keys SET amount=11 WHERE id=1',
                    'UPDATE a_keys SET amount=amount+1 WHERE id=2', None, legacy=True, rechecks=0)
            contend('legacy invalidated native DELETE predicate',
                    'UPDATE a_keys SET amount=33 WHERE id=2',
                    'DELETE FROM a_keys WHERE amount=32', 'DELETE 0', legacy=True)
            contend('legacy deleted and reinserted business key',
                    ['DELETE FROM a_keys WHERE id=2', "INSERT INTO a_keys VALUES(2,33,'high')"],
                    'UPDATE a_keys SET amount=-1 WHERE id=2', 'UPDATE 0', legacy=True)
        self.check('64-bit identity survives lock-key collision and reinsert',
                   q('SELECT id,amount,row_id FROM a_keys_dt2 ORDER BY id'), [(1,11,7), (2,33,high+1)])
        self.check('no older image resurrected', self.rows('a_keys'), [(1,11,'low'), (2,33,'high')])

    def reverse_wait(self):
        """Native holder, old trigger waiting on the same immutable Snap row."""
        q = self.q
        self.lake('a_reverse')
        q("SELECT setval('a_reverse_row_id_seq',4294967296,false)")
        q("INSERT INTO a_reverse VALUES(1,10,'original')")
        self.freeze_table('a_reverse')
        self.publish('a_reverse', 2)
        with closing(connect(self.db)) as old, ThreadPoolExecutor(1) as pool:
            q(TURN_OFF, old)
            q('SET statement_timeout=30000', old)
            ids = tuple(run(c, 'SELECT pg_backend_pid()')[0][0] for c in (self.conn, old))
            with closing(connect(self.db)) as observer:
                q('BEGIN')
                try:
                    q('UPDATE a_reverse SET amount=20')
                    waiter = pool.submit(q, 'UPDATE a_reverse SET amount=amount+1', old)
                    waits = wait_for_lock(observer, ids, waiter)
                    self.result['waits']['native blocks old trigger'] = waits
                    self.check('trigger waits on logical key', any(r[2] == 'advisory' for r in waits), True)
                    q('COMMIT')
                finally:
                    if self.conn.get_transaction_status() != 0:
                        q('ROLLBACK')
                try:
                    waiter.result(timeout=35)
                except psycopg2.Error as exc:
                    self.check('legacy conflict', exc.pgcode, '40001', 'expected rejection')
                else:
                    raise AssertionError('old trigger overwrote newer image')
            self.check('legacy retry succeeds', q('UPDATE a_reverse SET amount=amount+1', old), 'UPDATE 1')
        self.check('no stale update after lock wait', self.rows('a_reverse'), [(1,21,'original')])
        self.check('one marker across both paths', q('SELECT row_id FROM a_reverse_del2'), [(2**32,)])

    def merge_wait(self):
        q = self.q
        self.lake('a_merge')
        self.lake('a_feed')
        q('INSERT INTO a_merge(id,amount) VALUES(1,10)')
        q('INSERT INTO a_feed(id,amount) VALUES(1,5)')
        self.freeze_table('a_merge')
        self.publish('a_merge', 2)
        merge = 'MERGE INTO a_merge t USING a_feed s ON t.id=s.id'
        with self.sessions() as contend:
            contend('MERGE preserves original GV view source',
                    'UPDATE a_merge SET amount=30', merge + ACTIONS, None,
                    observer='UPDATE a_feed SET amount=90', legacy=True, rechecks=1)
            self.check('old source and latest target', self.rows('a_merge'), [(1,35,None)])
            contend('MERGE action condition changed',
                    'UPDATE a_merge SET amount=50', merge +
                    ' WHEN MATCHED THEN UPDATE SET amount=s.amount WHERE t.amount=35'
                    ' WHEN NOT MATCHED THEN INSERT(id,amount) VALUES(s.id,s.amount)', 'MERGE 0', legacy=True)
            contend('MERGE match lost', 'UPDATE a_merge SET id=2', merge + ACTIONS, '40001', legacy=True)
        self.check('no fallback insert', self.rows('a_merge'), [(2,50,None)])
        q('INSERT INTO a_feed(id,amount) VALUES(2,3)')
        self.check('existing plus missing target', q(merge + ACTIONS), 'MERGE 2')
        self.check('one match and one new row', self.rows('a_merge'), [(1,90,None), (2,53,None)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--layout', choices=['gv', 'gv_no_dt_index'], default='gv')
    parser.add_argument('--storage', choices=['astore', 'ustore'], help='Storage type of the lake template')
    parser.add_argument('--rows', type=int, default=1000)
    parser.add_argument('--cases', nargs='+', choices=CASES+['batch', 'snapshot_batch', 'snapshot_delete', 'probes'],
                        default=CASES)
    args = parser.parse_args()
    if not os.environ.get('PGHOST', '').startswith('/') or not args.work.is_dir() or args.output.exists():
        parser.error('use a local socket, a private work directory and a fresh output file')
    if args.rows < 1 or (args.layout == 'gv_no_dt_index' and
                         set(args.cases) - {'batch', 'snapshot_batch', 'snapshot_delete', 'mixed'}):
        parser.error('positive --rows required, gv_no_dt_index supports batch, snapshot_batch, snapshot_delete and mixed')
    if len(set(args.cases)) != len(args.cases):
        parser.error('distinct cases required')
    suite = AlignedSuite(args)
    suite.result.update(status='fail', waits={}, layout=args.layout, rows=args.rows,
                        aligned_script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        suite.q('CREATE EXTENSION og_lake_gv_view')
        suite.execute()
        suite.result['status'] = 'pass'
    except Exception as exc:
        suite.result['error'] = str(exc)
        raise
    finally:
        suite.conn.close()
        suite.admin.close()
        suite.log.close()
        args.output.write_text(json.dumps(suite.result, indent=2, default=str) + '\n')
        print(suite.result['status'], len(suite.result['waits']), 'waits,',
              len(suite.result['checks']), 'checks', flush=True)


if __name__ == '__main__':
    main()
