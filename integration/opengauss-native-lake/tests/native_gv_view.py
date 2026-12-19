#!/usr/bin/env python3
"""Regression for the optional GV dual-view write path on a private SQL 0.75 node.

Export PGHOST (socket directory), PGPORT, PGUSER and PGDATA for the local
isolated server. Pass an existing --work directory and a new --output file.
The Suite harness leaves its dedicated database and SQL journal for review.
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

from native_gv_layout import wait_for_lock
from native_merge_sync import Suite, connect, run

CASES = ['basic', 'settings', 'switch', 'prepared', 'whole', 'aliases', 'merge', 'mixed', 'duplicate', 'transaction', 'freeze',
         'evolution', 'typed', 'wide', 'epq', 'versions', 'joined_epq', 'merge_epq', 'concurrency', 'insert_race',
         'guards', 'acl', 'columns', 'replica', 'ordinary', 'observe',
         'template', 'returning', 'indexes', 'suffix', 'imports', 'differential', 'batch', 'snapshot_batch', 'publish_guard']
COLUMNS = '(id int, amount int, note text)'
TURN_ON = 'SET enable_native_lake_dml=on'
TURN_OFF = 'SET enable_native_lake_dml=off'
ACTIONS = (' WHEN MATCHED THEN UPDATE SET amount=t.amount+s.amount'
           ' WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.id,s.amount)')


class ViewSuite(Suite):
    def lake(self, name, shape=COLUMNS):
        self.q(TURN_ON)
        self.q(f'CREATE TABLE public.{name}_template {shape}')
        self.q(f"SELECT lake_catalog.create_view_table('public','{name}',"
               f"'public.{name}_template'::regclass)")

    def inner(self, table):
        return table + '_inner'

    def plan(self, statement, analyze=False):
        opts = 'VERBOSE, COSTS OFF' + (', ANALYZE' if analyze else '')
        return '\n'.join(s for s, in self.q(f'EXPLAIN ({opts}) {statement}'))

    def freeze_table(self, name):
        self.q(f"SELECT lake_catalog.freeze_view_table('public.{name}'::regclass)")

    def publish(self, name, generation):
        self.q(f"SELECT lake_catalog.publish_view_table('public.{name}'::regclass)")
        self.q(f"SELECT og_lake.flush('public.{name}_snap{generation}'::regclass)")

    def calls(self, table):
        return self.q(f"""
            SELECT coalesce(pg_stat_get_xact_function_calls(tgfoid),0)
              FROM pg_trigger
             WHERE tgrelid='public.{table}'::regclass AND tgname='gv_view_dml'""")[0][0]

    def basic(self):
        q = self.q
        self.lake('v_basic')
        self.check('public and internal views, delta, deletes and snapshot', q("""
            SELECT relname,relkind FROM pg_class
             WHERE relnamespace=(SELECT oid FROM pg_namespace WHERE nspname='public')
               AND relname IN ('v_basic','v_basic_inner','v_basic_dt1','v_basic_del1','v_basic_snap1')
             ORDER BY relname"""),
                   [('v_basic','v'), ('v_basic_del1','r'), ('v_basic_dt1','r'),
                    ('v_basic_inner','v'), ('v_basic_snap1','f')])
        self.check('no gv_binding for public view', q("""
            SELECT count(*) FROM og_lake_internal.gv_binding WHERE host_oid='v_basic'::regclass"""), [(0,)])
        self.reject('hidden id is not a business column', 'SELECT _row_id FROM v_basic', '42703')
        self.check('insert count', q("INSERT INTO v_basic VALUES(7,10,'a'),(7,10,'a'),(8,20,'b')"),
                   'INSERT 0 3')
        self.check('public column count and duplicates', self.rows('v_basic'),
                   [(7,10,'a'), (7,10,'a'), (8,20,'b')])
        self.check('internal ids include zero', q('SELECT _row_id FROM v_basic_inner ORDER BY 1'),
                   [(0,), (1,), (2,)])
        self.check('identical rows each updated once', q('UPDATE v_basic SET amount=amount+1 WHERE id=7'),
                   'UPDATE 2')
        self.check('identity preserved', q('SELECT row_id,amount FROM v_basic_dt1 ORDER BY 1'),
                   [(0,11), (1,11), (2,20)])
        self.check('delete exactly one row', q('DELETE FROM v_basic WHERE id=8'), 'DELETE 1')
        self.check('active row needs no tombstone', q('SELECT * FROM v_basic_del1'), [])
        self.check('no match', q('DELETE FROM v_basic WHERE id=8'), 'DELETE 0')
        self.check('only live rows', self.rows('v_basic'), [(7,11,'a'), (7,11,'a')])

    def settings(self):
        q = self.q
        q(TURN_OFF)
        available = ("SELECT available,setting,boot_val,context FROM lake_catalog.gv_view_settings "
                     "WHERE name='enable_native_lake_dml'")
        self.check('switch is user settable, default off', q(available), [(True,'off','off','user')])
        self.check('no dummy GV setting', q(
            'SELECT count(*) FROM lake_catalog.gv_view_settings v LEFT JOIN pg_settings s ON s.name=v.name '
            'WHERE v.available<>(s.name IS NOT NULL) OR v.setting IS DISTINCT FROM s.setting'), [(0,)])
        with closing(connect(self.db)) as other:
            q('BEGIN')
            try:
                q('SET LOCAL enable_native_lake_dml=on')
                self.check('local switch effective', q(available), [(True,'on','off','user')])
                self.check('other session unaffected', run(other, available), [(True,'off','off','user')])
            finally:
                q('ROLLBACK')
        self.check('transaction-local setting restored', q(available), [(True,'off','off','user')])

    def switch(self):
        q = self.q
        self.lake('v_switch')
        q("SET track_functions='all'")
        q(TURN_OFF)
        read = 'SELECT * FROM v_switch WHERE id=1'
        baseline = self.plan(read)
        q('PREPARE sw_inc(int) AS UPDATE v_switch SET amount=amount+1 WHERE id=$1')
        q('BEGIN')
        # Confirm stats really measure the installed trigger before checking zero calls.
        before = self.calls('v_switch')
        q("INSERT INTO v_switch VALUES (1,10,'old')")
        self.check('legacy trigger observed', self.calls('v_switch') - before, 1)
        q('COMMIT')
        for enabled in (False, True, False, True):
            q(TURN_ON if enabled else TURN_OFF)
            self.check(f'plain SELECT unchanged {enabled}', self.plan(read), baseline)
            q('BEGIN')
            before = self.calls('v_switch')
            self.check('prepared update count', q('EXECUTE sw_inc(1)'), 'UPDATE 1')
            self.check(f'prepared switch to native={enabled}', self.calls('v_switch') - before, int(not enabled))
            q('COMMIT')
        self.check('one increment per execution', q(read), [(1,14,'old')])
        q('DEALLOCATE sw_inc')
        q('BEGIN')
        before = self.calls('v_switch')
        q("INSERT INTO v_switch VALUES (2,20,'native')")
        q('UPDATE v_switch SET amount=amount+1 WHERE id=2')
        q('DELETE FROM v_switch WHERE id=1')
        merge = 'MERGE INTO v_switch t USING (SELECT 2 id,1 amount) s ON t.id=s.id' + ACTIONS
        q(merge)
        self.check('all four native actions bypass legacy trigger', self.calls('v_switch') - before, 0)
        q('COMMIT')
        q(TURN_OFF)
        self.reject('legacy MERGE remains unsupported', merge, '0A000')
        self.check('legacy can read native rows', self.rows('v_switch'), [(2,22,'native')])
        self.check('legacy can remove native rows', q('DELETE FROM v_switch WHERE id=2'), 'DELETE 1')
        self.check('legacy removed row', self.rows('v_switch'), [])
        q('BEGIN')
        q('SET LOCAL enable_native_lake_dml=on')
        self.check('local switch', q('SHOW enable_native_lake_dml'), [('on',)])
        q('ROLLBACK')
        self.check('local switch reverted', q('SHOW enable_native_lake_dml'), [('off',)])
        q(TURN_ON)
        q('RESET track_functions')

    def prepared(self):
        q = self.q
        self.lake('v_pre')
        q("SET track_functions='all'")
        q('PREPARE sw_ins(int) AS INSERT INTO v_pre(id,amount) VALUES($1,$1)')
        q('PREPARE sw_del(int) AS DELETE FROM v_pre WHERE id=$1')
        q('PREPARE sw_upd(int) AS UPDATE v_pre SET amount=amount+1 WHERE id=$1')
        try:
            for i, native in enumerate((True, False, True, False, True), start=1):
                q(TURN_ON if native else TURN_OFF)
                q('BEGIN')
                before = self.calls('v_pre')
                self.check('prepared insert', q(f'EXECUTE sw_ins({i})'), 'INSERT 0 1')
                self.check('prepared update', q(f'EXECUTE sw_upd({i})'), 'UPDATE 1')
                self.check('prepared sees real row', self.rows('v_pre'), [(i,i+1,None)])
                self.check('prepared delete', q(f'EXECUTE sw_del({i})'), 'DELETE 1')
                self.check(f'prepared IUD native={native}', self.calls('v_pre') - before, 0 if native else 3)
                q('COMMIT')
                if i == 2:
                    self.freeze_table('v_pre')
                if i == 3:
                    self.publish('v_pre', 2)
            self.check('prepared removed all rows', self.rows('v_pre'), [])
            self.check('one id per insert across switches', q('SELECT last_value FROM v_pre_row_id_seq'), [(4,)])
        finally:
            if not self.conn.closed and self.conn.get_transaction_status() != 0:
                q('ROLLBACK')
            q('RESET track_functions')
            for operation in ('sw_ins', 'sw_del', 'sw_upd'):
                q('DEALLOCATE ' + operation)

    def whole(self):
        q = self.q
        self.lake('v_whole')
        original = dict(id=1, amount=10, note='public')
        q("INSERT INTO v_whole VALUES(1,10,'public')")
        self.reject('no direct identity assignment', 'UPDATE v_whole SET _row_id=123', '42703')
        self.reject('no identity returning', 'DELETE FROM v_whole RETURNING _row_id', '42703')
        self.check('whole row on read', json.loads(q('SELECT row_to_json(t)::text FROM v_whole t')[0][0]),
                   original)
        # A whole-row Var in SET/WHERE is evaluated against the expanded target scan.
        # The hidden row id must not change either the row type or its contents.
        stmt = ('UPDATE v_whole t SET note=row_to_json(t)::text, amount=amount+1 '
                'WHERE t.id=1 RETURNING row_to_json(t)::text')
        result = json.loads(q(stmt)[0][0])
        self.check('SET whole-row excludes identity', json.loads(result['note']), original)
        self.check('RETURNING whole-row is public', sorted(result), sorted(original))
        self.check('RETURNING reflects update', result['amount'], 11)
        self.check('whole row retains public composite type',
                   q('UPDATE v_whole t SET note=pg_typeof(t)::text RETURNING note'), [('v_whole',)])
        rows = q("UPDATE v_whole t SET note=(SELECT row_to_json(t)::text) RETURNING t.*")
        self.check('RETURNING t.* width', len(rows[0]), 3)
        self.check('correlated subquery sees public row', json.loads(rows[0][2]),
                   dict(id=1, amount=11, note='v_whole'))
        deleted = q("DELETE FROM v_whole t WHERE (row_to_json(t)->>'id')='1' RETURNING row_to_json(t)::text")
        self.check('whole-row delete condition', len(deleted), 1)
        self.check('DELETE whole-row excludes identity', sorted(json.loads(deleted[0][0])), sorted(original))

    def aliases(self):
        q = self.q
        self.lake('v_target')
        self.lake('v_source')
        q("INSERT INTO v_target VALUES(1,10,'one'),(2,20,'two'),(3,30,'three')")
        q("INSERT INTO v_source VALUES(3,300,'c'),(2,200,'b'),(1,100,'a')")
        stmt = ('UPDATE v_target t SET amount=t.amount+s.amount, note=s.note '
                'FROM v_source s WHERE s.id=t.id AND t.id IN (1,3)')
        self.check('only target updated', q(stmt), 'UPDATE 2')
        self.check('source ids cannot identify target', self.rows('v_target'),
                   [(1,110,'a'), (2,20,'two'), (3,330,'c')])
        self.check('source unchanged', self.rows('v_source'), [(1,100,'a'), (2,200,'b'), (3,300,'c')])
        self.check('self join identity', q('UPDATE v_target t SET amount=s.amount '
                                            'FROM v_target s WHERE s.id=t.id-1'), 'UPDATE 2')
        self.check('self join original values', self.rows('v_target'),
                   [(1,110,'a'), (2,110,'two'), (3,20,'c')])
        self.check('insert from same view', q('INSERT INTO v_target SELECT id+10,amount,note FROM v_target'),
                   'INSERT 0 3')
        self.check('statement snapshot prevents doubling twice', q('SELECT count(*) FROM v_target'), [(6,)])
        self.check('source subquery filter', q('DELETE FROM v_target WHERE id IN '
                                              '(SELECT id FROM v_source WHERE amount>=200)'), 'DELETE 2')
        self.check('deleted targets only', q('SELECT id FROM v_target ORDER BY 1'),
                   [(1,), (11,), (12,), (13,)])

    def merge(self):
        q = self.q
        self.lake('v_merge')
        self.lake('v_feed')
        q("INSERT INTO v_merge VALUES(1,10,'a'),(1,10,'a'),(2,20,'b')")
        q('INSERT INTO v_feed(id,amount) VALUES(1,3),(2,7),(3,11),(4,17)')
        stmt = ('MERGE INTO v_merge t USING v_feed s ON (t.id=s.id)'
                ' WHEN MATCHED THEN UPDATE SET amount=t.amount+s.amount WHERE t.amount<20'
                ' WHEN NOT MATCHED THEN INSERT (id,amount) VALUES(s.id,s.amount) WHERE s.id<4')
        self.check('one source updates two different targets, one inserted', q(stmt), 'MERGE 3')
        self.check('failed update condition is not an insertion', self.rows('v_merge'),
                   [(1,13,'a'), (1,13,'a'), (2,20,'b'), (3,11,None)])
        self.check('unchanged ids plus one new id', q(f'SELECT _row_id FROM {self.inner("v_merge")} ORDER BY 1'),
                   [(0,), (1,), (2,), (3,)])
        q('DELETE FROM v_merge')
        q('INSERT INTO v_merge VALUES(NULL,NULL,NULL)')
        self.check('all NULL business columns can match', q(
            "MERGE INTO v_merge t USING (SELECT 1 id) s ON (t.id IS NULL AND s.id=1) "
            "WHEN MATCHED THEN UPDATE SET amount=42 WHEN NOT MATCHED THEN INSERT(id) VALUES (s.id)"),
            'MERGE 1')
        self.check('NULL row was updated', self.rows('v_merge'), [(None,42,None)])
        q('DELETE FROM v_merge')
        q('INSERT INTO v_merge(id,amount) VALUES (9,90)')
        prefix = 'MERGE INTO v_merge t USING (SELECT 9 id,1 amount) s ON (t.id=s.id) '
        for action in ('WHEN MATCHED THEN UPDATE SET *', 'WHEN NOT MATCHED THEN INSERT *',
                       'WHEN NOT MATCHED BY SOURCE THEN DELETE', 'WHEN MATCHED THEN DELETE',
                       'WHEN MATCHED THEN DO NOTHING'):
            self.reject('unsupported ' + action, prefix + action, '0A000')
        self.check('rejections leave target intact', self.rows('v_merge'), [(9,90,None)])
        q('DELETE FROM v_merge')
        self.check('two unmatched source rows are two inserts', q(
            'MERGE INTO v_merge t USING (SELECT 1 id,1 amount UNION ALL SELECT 1,2) s '
            'ON (t.id=s.id)' + ACTIONS), 'MERGE 2')
        self.check('new rows have independent ids', q(
            f'SELECT count(DISTINCT _row_id),sum(amount) FROM {self.inner("v_merge")} WHERE id=1'), [(2,3)])

    def mixed(self):
        q = self.q
        self.lake('v_mixed', '(id int, amount int, flag int)')
        q('INSERT INTO v_mixed VALUES (1,10,1),(3,30,1)')
        self.freeze_table('v_mixed')
        self.publish('v_mixed', 2)
        q('INSERT INTO v_mixed VALUES (2,20,1)')
        q('CREATE TABLE mixed_feed(id int,amount int,flag int)')
        q('INSERT INTO mixed_feed VALUES(1,11,1),(2,22,1),(4,40,1)')
        statement = ('MERGE INTO v_mixed t USING mixed_feed s ON (t.id=s.id)'
                     ' WHEN MATCHED THEN UPDATE SET amount=s.amount'
                     ' WHEN NOT MATCHED THEN INSERT(id,amount,flag) VALUES(s.id,s.amount,s.flag)')
        old = [(1,10,1), (2,20,1), (3,30,1)]
        new = [(1,11,1), (2,22,1), (3,30,1), (4,40,1)]
        self.check('mixed initial rows', self.rows('v_mixed'), old)
        with closing(connect(self.db)) as observer:
            run(observer, TURN_OFF)
            q('BEGIN')
            try:
                self.check('mixed affected rows', q(statement), 'MERGE 3')
                self.check('merged private rows', self.rows('v_mixed'), new)
                self.check('old SELECT sees committed rows only',
                           q('SELECT * FROM v_mixed ORDER BY id', observer), old)
                self.check('only snapshot update needs a tombstone', q('SELECT * FROM v_mixed_del2'), [(0,)])
            finally:
                q('ROLLBACK')
            self.check('rolled back rows', self.rows('v_mixed'), old)
            self.check('no phantom deletes', q('SELECT * FROM v_mixed_del2'), [])
            self.check('committed merge', q(statement), 'MERGE 3')
            self.check('legacy session sees committed rows',
                       q('SELECT * FROM v_mixed ORDER BY id', observer), new)
        self.check('ids preserved and sequence gap allowed',
                   q(f'SELECT id,_row_id FROM {self.inner("v_mixed")} ORDER BY id'), [(1,0), (2,2), (3,1), (4,4)])
        self.freeze_table('v_mixed')
        self.publish('v_mixed', 3)
        self.check('merge survives publication', self.rows('v_mixed'), new)

    def duplicate(self):
        q = self.q
        self.lake('v_dup')
        q("INSERT INTO v_dup VALUES (1,10,'one'),(2,20,'two')")
        q('CREATE TABLE v_dup_feed (id int, amount int)')
        merge = 'MERGE INTO v_dup t USING v_dup_feed s ON (t.id=s.id)'
        initial = self.rows('v_dup')
        q('INSERT INTO v_dup_feed VALUES (1,1),(2,2),(1,3)')
        self.reject('same target modified twice', merge + ACTIONS, '21000')
        self.check('base rows restored', self.rows('v_dup'), initial)
        q('TRUNCATE v_dup_feed')
        q('INSERT INTO v_dup_feed SELECT i,1 FROM generate_series(1,4096) i')
        q('INSERT INTO v_dup_feed VALUES (1,5)')
        self.reject('same target across input blocks', merge + ACTIONS, '21000')
        self.check('whole statement rolls back', self.rows('v_dup'), initial)
        for values in ('(1,0),(1,7)', '(1,7),(1,0)'):
            q('TRUNCATE v_dup_feed')
            q('INSERT INTO v_dup_feed VALUES ' + values)
            q('BEGIN')
            try:
                self.check('skipped action does not count as a write', q(
                    merge + ' WHEN MATCHED THEN UPDATE SET amount=s.amount WHERE s.amount>0'), 'MERGE 1')
                self.check('one real action', self.rows('v_dup'), [(1,7,'one'), (2,20,'two')])
            finally:
                q('ROLLBACK')

    def transaction(self):
        q = self.q
        self.lake('v_tx', '(id int NOT NULL,amount int NOT NULL,note text)')
        q("INSERT INTO v_tx VALUES(1,10,'old')")
        self.freeze_table('v_tx')
        # Force replacement to fail after the old row would have been hidden.
        self.reject('rejected new value', 'UPDATE v_tx SET amount=NULL WHERE id=1', '23502')
        self.check('no partial tombstone', q('SELECT * FROM v_tx_del2'), [])
        self.check('old value unchanged after error', self.rows('v_tx'), [(1,10,'old')])
        q('BEGIN')
        q("INSERT INTO v_tx VALUES(2,20,'private')")
        self.check('own row visible to next statement', q('UPDATE v_tx SET amount=amount+1 WHERE id=2'), 'UPDATE 1')
        q('SAVEPOINT s_tx')
        q("UPDATE v_tx SET note='new' WHERE id=1")
        q('DELETE FROM v_tx WHERE id=2')
        self.check('update and delete visible', self.rows('v_tx'), [(1,10,'new')])
        q('ROLLBACK TO SAVEPOINT s_tx')
        self.check('savepoint restores both layers', self.rows('v_tx'), [(1,10,'old'), (2,21,'private')])
        self.reject('late failure of batch', "INSERT INTO v_tx VALUES(3,30,'ok'),(4,NULL,'bad')", '23502')
        q('ROLLBACK')
        self.check('transaction abort leaves committed state', self.rows('v_tx'), [(1,10,'old')])
        self.check('transaction abort leaves empty delta', q('SELECT count(*) FROM v_tx_dt2'), [(0,)])
        self.check('connection still usable', q('UPDATE v_tx SET amount=amount+1'), 'UPDATE 1')
        self.check('visibility after new statement', self.rows('v_tx'), [(1,11,'old')])

    def freeze(self):
        q = self.q
        self.lake('v_cycle')
        q("INSERT INTO v_cycle VALUES (1,10,'one'),(2,20,'two'),(3,30,'three')")
        q('PREPARE cycle_read(int) AS SELECT amount FROM v_cycle WHERE id=$1')
        q('PREPARE cycle_write(int) AS UPDATE v_cycle SET amount=amount+1 WHERE id=$1')
        self.check('prepared before freeze', q('EXECUTE cycle_read(1)'), [(10,)])
        self.check('prepared write before freeze', q('EXECUTE cycle_write(1)'), 'UPDATE 1')
        oid = q("SELECT 'v_cycle'::regclass::oid")
        self.freeze_table('v_cycle')
        self.check('public view oid stable', q("SELECT 'v_cycle'::regclass::oid"), oid)
        self.check('prepared target moved', q('EXECUTE cycle_write(1)'), 'UPDATE 1')
        self.check('prepared read sees active overlay', q('EXECUTE cycle_read(1)'), [(12,)])
        self.check('frozen row was not modified', q('SELECT amount FROM v_cycle_dt1 WHERE id=1'), [(11,)])
        self.check('frozen row retained original id', q('SELECT row_id,amount FROM v_cycle_dt2'), [(0,12)])
        q('DELETE FROM v_cycle WHERE id=2')
        q("INSERT INTO v_cycle VALUES (4,40,'four')")
        self.check('first set of tombstones', q('SELECT row_id FROM v_cycle_del2 ORDER BY 1'), [(0,), (1,)])
        expected = [(1,12,'one'), (3,30,'three'), (4,40,'four')]
        self.check('frozen read', self.rows('v_cycle'), expected)
        self.publish('v_cycle', 2)
        self.check('published read', self.rows('v_cycle'), expected)
        self.check('prepared read after publication', q('EXECUTE cycle_read(3)'), [(30,)])
        self.freeze_table('v_cycle')
        self.check('old delete does not mask frozen row', q('EXECUTE cycle_read(1)'), [(12,)])
        self.check('prepared write to snapshot', q('EXECUTE cycle_write(3)'), 'UPDATE 1')
        q('DELETE FROM v_cycle WHERE id=1')
        self.check('new delete masks frozen and snapshot', q('SELECT row_id FROM v_cycle_del3 ORDER BY 1'),
                   [(0,), (2,)])
        self.check('second generation overlay', self.rows('v_cycle'), [(3,31,'three'), (4,40,'four')])
        self.publish('v_cycle', 3)
        self.check('second publication stable', self.rows('v_cycle'), [(3,31,'three'), (4,40,'four')])
        self.check('prepared write uses live generation', q('EXECUTE cycle_write(4)'), 'UPDATE 1')
        self.check('published write readback', q('EXECUTE cycle_read(4)'), [(41,)])
        self.check('delete replacement', q('DELETE FROM v_cycle WHERE id=3'), 'DELETE 1')
        self.check('deleted snapshot row cannot reappear', self.rows('v_cycle'), [(4,41,'four')])
        q('DEALLOCATE cycle_read')
        q('DEALLOCATE cycle_write')

    def evolution(self):
        q = self.q
        self.lake('v_evo', "(id int NOT NULL,note text DEFAULT 'fresh')")
        q('INSERT INTO v_evo(id) VALUES (1)')
        self.freeze_table('v_evo')
        self.publish('v_evo', 2)
        q('INSERT INTO v_evo(id,note) VALUES (2,NULL)')
        q('PREPARE evo_inc AS UPDATE v_evo SET note=note || $1 WHERE id=1')
        self.check('initial view default', q('SELECT note FROM v_evo WHERE id=1'), [('fresh',)])
        q("SELECT lake_catalog.add_view_column('v_evo'::regclass,'amount','int'::regtype,'42')")
        self.check('physical id followed by new column', q("""
            SELECT attname FROM pg_attribute WHERE attrelid='v_evo_dt2'::regclass
              AND attnum>0 AND NOT attisdropped ORDER BY attnum"""),
                   [('id',), ('note',), ('row_id',), ('amount',)])
        self.check('missing snapshot and delta values backfilled', self.rows('v_evo'),
                   [(1,'fresh',42), (2,None,42)])
        self.check('cached update after add', q("EXECUTE evo_inc('!')"), 'UPDATE 1')
        q('DEALLOCATE evo_inc')
        q('INSERT INTO v_evo(id) VALUES(3)')
        q('INSERT INTO v_evo(id,amount) VALUES(4,NULL)')
        self.check('old and new defaults, explicit NULL', self.rows('v_evo'),
                   [(1,'fresh!',42), (2,None,42), (3,'fresh',42), (4,'fresh',None)])
        self.check('add then modify latest field', q('UPDATE v_evo SET amount=amount+id WHERE id<4'), 'UPDATE 3')
        self.check('row identity not confused with last column',
                   q(f'SELECT id,amount,_row_id FROM {self.inner("v_evo")} ORDER BY 1'),
                   [(1,43,0), (2,44,1), (3,45,2), (4,None,3)])
        self.freeze_table('v_evo')
        self.publish('v_evo', 3)
        self.check('new field persisted across generation', q(f'SELECT id,amount,_row_id FROM {self.inner("v_evo")} ORDER BY 1'),
                   [(1,43,0), (2,44,1), (3,45,2), (4,None,3)])

    def typed(self):
        q = self.q
        self.lake('v_wide', '(id bigint NOT NULL, amount numeric(12,2), cancelled bool, note text)')
        # Non-repeating text exceeds the TOAST threshold on the active and immutable arms.
        value = "(SELECT string_agg(md5(i::text),'' ORDER BY i) FROM generate_series(1,512) i)"
        q(f"INSERT INTO v_wide VALUES(5000000000,12.30,NULL,{value}),(5000000001,-0.75,false,NULL)")
        read = (f"SELECT _row_id, id, (amount*100)::bigint, cancelled, length(note), left(note,16384)={value}"
                " FROM v_wide_inner ORDER BY _row_id")
        self.check('wide active tuple', q(read),
                   [(0,5000000000,1230,None,16384,True), (1,5000000001,-75,False,None,None)])
        q("UPDATE v_wide SET amount=amount+0.01,note=note||'x',cancelled=true WHERE id=5000000000")
        expected = [(0,5000000000,1231,True,16385,True), (1,5000000001,-75,False,None,None)]
        self.check('update detoasted value', q(read), expected)
        self.freeze_table('v_wide')
        self.publish('v_wide', 2)
        self.check('decimal, TOAST and NULL survive publish', q(read), expected)
        q("UPDATE v_wide SET amount=amount-1, note=CASE WHEN note IS NOT NULL THEN note||'y' END, "
          "cancelled=NOT cancelled")
        self.check('wide snapshot write', q(read),
                   [(0,5000000000,1131,False,16386,True), (1,5000000001,-175,True,None,None)])

    def wide(self):
        q = self.q
        self.lake('v_many')
        value = "(SELECT string_agg(md5(i::text),'' ORDER BY i) FROM generate_series(1,384) i)"
        # Distinct, incompressible 12 KiB payloads exercise external TOAST values.
        self.check('wide insert', q(f"""
            INSERT INTO v_many SELECT i,i,{value}||':'||i::text FROM generate_series(1,2000) i"""),
            'INSERT 0 2000')
        self.check('wide batch update', q("""
            UPDATE v_many SET amount=amount+1,note=note||':u'"""), 'UPDATE 2000')
        sample = f"""SELECT count(*),count(DISTINCT _row_id),sum(amount)::bigint,
                    sum(CASE WHEN note={value}||':'||id::text||':u' THEN 0 ELSE 1 END)
                   FROM v_many_inner"""
        self.check('all TOAST values mapped to correct rows', q(sample), [(2000,2000,2003000,0)])
        self.freeze_table('v_many')
        self.publish('v_many', 2)
        self.check('wide snapshot intact', q(sample), [(2000,2000,2003000,0)])
        self.check('wide immutable update', q("UPDATE v_many SET amount=amount+1"), 'UPDATE 2000')
        self.check('wide replacements preserve text', q(sample), [(2000,2000,2005000,0)])
        self.check('wide delete', q("DELETE FROM v_many"), 'DELETE 2000')
        self.check('no stale wide rows', q('SELECT count(*) FROM v_many'), [(0,)])

    @contextmanager
    def sessions(self):
        """Two writers and an observer. Every interleaving requires matching lock rows."""
        with closing(connect(self.db)) as a, closing(connect(self.db)) as b, ThreadPoolExecutor(1) as worker:
            for c in (a, b):
                run(c, 'SET statement_timeout=30000')
                run(c, TURN_ON)
            ids = tuple(run(c, 'SELECT pg_backend_pid()')[0][0] for c in (a, b))

            def contend(label, first, second, expected, *, abort=False, legacy=False,
                        observer=None, savepoint=False, cancel=False, rechecks=None):
                run(a, TURN_OFF if legacy else TURN_ON)
                run(a, 'BEGIN')
                if savepoint:
                    run(b, 'BEGIN')
                    run(b, 'SAVEPOINT sp_wait')
                try:
                    for sql in ([first] if isinstance(first, str) else first):
                        self.q(sql, a)
                    if rechecks is not None:
                        second = 'EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ' + second
                    waiting = worker.submit(self.q, second, b)
                    rows = wait_for_lock(self.conn, ids, waiting)
                    self.result['waits'][label] = rows
                    self.check(label + ' advisory wait', any(r[2] == 'advisory' for r in rows), True)
                    if observer:
                        self.q(observer)
                    if cancel:
                        b.cancel()
                    else:
                        run(a, 'ROLLBACK' if abort else 'COMMIT')
                    try:
                        status = waiting.result(timeout=35)
                    except psycopg2.Error as exc:
                        if exc.pgcode != expected:
                            raise
                        self.check(label, exc.pgcode, expected, 'expected rejection')
                    else:
                        if rechecks is None:
                            self.check(label, status, expected)
                        else:
                            plan = [row[0].strip() for row in status]
                            self.check(label + ' native', 'Lake View Write: Native' in plan, True)
                            self.check(label, f'Lake View Rechecks: {rechecks}' in plan, True)
                    if savepoint:
                        run(b, 'ROLLBACK TO SAVEPOINT sp_wait')
                        run(b, 'COMMIT')
                finally:
                    if not a.closed and (cancel or a.get_transaction_status() != 0):
                        run(a, 'ROLLBACK')
                    if savepoint and not b.closed and b.get_transaction_status() != 0:
                        run(b, 'ROLLBACK')

            yield contend

    def epq(self):
        q = self.q
        self.lake('v_lock')
        q("INSERT INTO v_lock VALUES(1,10,'a'),(2,0,'b')")
        with self.sessions() as contend:
            # A whole-statement retry would pick up id=2 and incorrectly produce 21.
            contend('only one scanned candidate is rechecked',
                    'UPDATE v_lock SET amount=CASE WHEN id=1 THEN 30 ELSE 20 END',
                    'UPDATE v_lock SET amount=amount+1 WHERE amount>=10', 'UPDATE 1')
            self.check('latest value, no new candidate', self.rows('v_lock'), [(1,31,'a'), (2,20,'b')])
            contend('one actual recheck in EXPLAIN', 'UPDATE v_lock SET amount=19 WHERE id=2',
                    'UPDATE v_lock SET amount=amount+1 WHERE id=2', None, rechecks=1)
            self.check('recheck writes new result', q('SELECT amount FROM v_lock WHERE id=2'), [(20,)])
            contend('predicate changed during wait', 'UPDATE v_lock SET amount=40 WHERE id=1',
                    'UPDATE v_lock SET amount=0 WHERE amount=31', 'UPDATE 0')
            contend('delete skips changed predicate', 'UPDATE v_lock SET amount=50 WHERE id=1',
                    'DELETE FROM v_lock WHERE id=1 AND amount=40', 'DELETE 0')
            contend('holder rollback', 'DELETE FROM v_lock WHERE id=1',
                    'UPDATE v_lock SET amount=amount+1 WHERE id=1', 'UPDATE 1', abort=True)
            self.check('no lost update', self.rows('v_lock'), [(1,51,'a'), (2,20,'b')])
            contend('rollback to savepoint after recheck', 'UPDATE v_lock SET amount=60 WHERE id=1',
                    'UPDATE v_lock SET amount=amount+1 WHERE id=1', 'UPDATE 1', savepoint=True)
            self.check('only committed blocker remains', self.rows('v_lock'), [(1,60,'a'), (2,20,'b')])
            contend('same business value new identity',
                    ['DELETE FROM v_lock WHERE id=1', "INSERT INTO v_lock VALUES(1,60,'a')"],
                    'UPDATE v_lock SET amount=amount+1 WHERE id=1', 'UPDATE 0')
            self.check('reinserted row was not modified', self.rows('v_lock'), [(1,60,'a'), (2,20,'b')])
            self.freeze_table('v_lock')
            contend('frozen moved to active', 'UPDATE v_lock SET amount=70 WHERE id=1',
                    'UPDATE v_lock SET amount=amount+1 WHERE id=1', 'UPDATE 1')
            self.check('frozen recheck value', self.rows('v_lock'), [(1,71,'a'), (2,20,'b')])
            self.publish('v_lock', 2)
            contend('snapshot moved to active', 'UPDATE v_lock SET amount=80 WHERE id=2',
                    'UPDATE v_lock SET amount=amount+1 WHERE id=2', 'UPDATE 1')
            self.check('snapshot recheck value', self.rows('v_lock'), [(1,71,'a'), (2,81,'b')])
            contend('concurrent delete wins', 'DELETE FROM v_lock WHERE id=2',
                    'UPDATE v_lock SET amount=1 WHERE id=2', 'UPDATE 0')
            self.check('no resurrection', self.rows('v_lock'), [(1,71,'a')])

    def versions(self):
        q = self.q
        self.lake('v_version')
        q("INSERT INTO v_version VALUES(1,10,'same')")
        with self.sessions() as contend:
            for source in ('delta','snapshot'):
                if source == 'snapshot':
                    self.freeze_table('v_version')
                    self.publish('v_version', 2)
                contend(source + ' changed back to identical values',
                        ['UPDATE v_version SET amount=amount+9', 'UPDATE v_version SET amount=amount-9'],
                        'UPDATE v_version SET amount=amount+1 WHERE id=1', None, rechecks=1)
            self.check('changed-back values still applied once', self.rows('v_version'), [(1,12,'same')])
            contend('identical MERGE row still requires recheck', 'UPDATE v_version SET amount=12',
                    'MERGE INTO v_version t USING (SELECT 1 id,10 amount) s ON t.id=s.id' + ACTIONS,
                    None, rechecks=1)
            self.check('MERGE on equal but newer image', self.rows('v_version'), [(1,22,'same')])

    def joined_epq(self):
        q = self.q
        self.lake('v_join')
        q("INSERT INTO v_join VALUES(1,10,'old'),(2,20,'other')")
        q('CREATE TABLE joined_src(id int,amount int)')
        q('INSERT INTO joined_src VALUES(1,100)')
        stmt = ('UPDATE v_join t SET amount=t.amount+s.amount '
                'FROM joined_src s WHERE t.id=s.id AND t.amount<100')
        with self.sessions() as contend:
            contend('UPDATE FROM uses original source',
                    "UPDATE v_join SET amount=30,note='new' WHERE id=1", stmt, 'UPDATE 1',
                    observer='UPDATE joined_src SET amount=200')
            self.check('new target and original source', self.rows('v_join'), [(1,130,'new'), (2,20,'other')])
            q('UPDATE joined_src SET id=2')
            contend('join key no longer matches', 'UPDATE v_join SET id=3 WHERE id=2', stmt, 'UPDATE 0')
            self.check('lost join skips target', self.rows('v_join'), [(1,130,'new'), (3,20,'other')])
        q('TRUNCATE joined_src')
        q('INSERT INTO joined_src VALUES(3,123),(3,123)')
        self.check('UPDATE FROM matches same target once', q(stmt), 'UPDATE 1')
        self.check('duplicate source did not apply twice', self.rows('v_join'), [(1,130,'new'), (3,143,'other')])

    def merge_epq(self):
        q = self.q
        self.lake('v_mlock')
        q("INSERT INTO v_mlock VALUES(1,10,'a'),(2,20,'b')")
        q('CREATE TABLE source_lock(id int,amount int)')
        q('INSERT INTO source_lock VALUES(1,100)')
        merge = 'MERGE INTO v_mlock t USING source_lock s ON (t.id=s.id)'
        with self.sessions() as contend:
            contend('MERGE recomputes SET with original source',
                    'UPDATE v_mlock SET amount=30 WHERE id=1', merge + ACTIONS, 'MERGE 1',
                    observer='UPDATE source_lock SET amount=200')
            self.check('changed target and original source', self.rows('v_mlock'), [(1,130,'a'), (2,20,'b')])
            contend('MERGE action predicate lost', 'UPDATE v_mlock SET amount=40 WHERE id=1',
                    merge + ' WHEN MATCHED THEN UPDATE SET amount=s.amount WHERE t.amount=130'
                    ' WHEN NOT MATCHED THEN INSERT(id,amount) VALUES(s.id,s.amount)', 'MERGE 0')
            self.check('failed predicate never inserts', self.rows('v_mlock'), [(1,40,'a'), (2,20,'b')])
            contend('MERGE key changed', 'UPDATE v_mlock SET id=3 WHERE id=1', merge + ACTIONS, '40001')
            self.check('lost match not converted to INSERT', self.rows('v_mlock'), [(2,20,'b'), (3,40,'a')])
            q('UPDATE source_lock SET id=3')
            contend('MERGE target deleted', 'DELETE FROM v_mlock WHERE id=3', merge + ACTIONS, '40001')
            self.check('MERGE delete remains visible', self.rows('v_mlock'), [(2,20,'b')])

    def concurrency(self):
        q = self.q
        self.lake('v_shared')
        with self.sessions() as contend:
            contend('insert waits for import before taking id',
                    "SELECT pg_advisory_xact_lock(hashtext('v_shared')::bigint)",
                    "INSERT INTO v_shared VALUES (1,10,'x')", 'INSERT 0 1')
            self.check('first identity', q('SELECT row_id FROM v_shared_dt1'), [(0,)])
            contend('both paths use same row lock', 'UPDATE v_shared SET amount=20',
                    'UPDATE v_shared SET amount=amount+1', 'UPDATE 1', legacy=True)
            self.check('change from fallback visible', self.rows('v_shared'), [(1,21,'x')])
            contend('explicit row key protects write',
                    "SELECT pg_advisory_xact_lock(lake_catalog.lake_row_dml_lock_key('public','v_shared',0))",
                    'UPDATE v_shared SET amount=2 WHERE id=1', '57014', cancel=True)
            self.check('cancelled update rolled back', self.rows('v_shared'), [(1,21,'x')])
        self.check('lock and context released', q('DELETE FROM v_shared'), 'DELETE 1')
        with closing(connect(self.db)) as writer, closing(connect(self.db)) as freezer, ThreadPoolExecutor(1) as pool:
            run(writer, TURN_ON)
            run(freezer, 'SET statement_timeout=30000')
            pids = tuple(run(c, 'SELECT pg_backend_pid()')[0][0] for c in (writer, freezer))
            run(writer, 'BEGIN')
            try:
                q('SELECT * FROM v_shared', writer)
                q('INSERT INTO v_shared(id,amount) VALUES(2,80)', writer)
                future = pool.submit(self.q, "SELECT lake_catalog.freeze_view_table('v_shared'::regclass)", freezer)
                label = 'freeze waits for active writer'
                waits = wait_for_lock(self.conn, pids, future)
                self.result['waits'][label] = waits
                oid = q("SELECT 'v_shared'::regclass::oid")[0][0]
                self.check(label, any(r[2]=='relation' and r[5]==oid for r in waits), True)
            except BaseException:
                run(writer, 'ROLLBACK')
                raise
            run(writer, 'COMMIT')
            future.result(timeout=35)
        self.check('committed writer visible to new generation', self.rows('v_shared'), [(2,80,None)])
        q('UPDATE v_shared SET amount=81 WHERE id=2')
        self.check('post-freeze write landed in new delta', q('SELECT id,amount FROM v_shared_dt2'), [(2,81)])

    def insert_race(self):
        q = self.q
        self.lake('v_race')
        stmt = 'MERGE INTO v_race t USING (SELECT 7 id,10 amount) s ON t.id=s.id' + ACTIONS
        with closing(connect(self.db)) as a, closing(connect(self.db)) as b:
            for conn in (a, b):
                run(conn, 'SET statement_timeout=10000')
                run(conn, TURN_ON)
                run(conn, 'BEGIN')
                self.check('no unique business key, both transactions insert', q(stmt, conn), 'MERGE 1')
                self.check('own insert only', q('SELECT count(*) FROM v_race', conn), [(1,)])
            self.check('no uncommitted result visible to observer', self.rows('v_race'), [])
            run(a, 'COMMIT')
            run(b, 'COMMIT')
        self.check('distinct sequence IDs do not enforce business uniqueness',
                   q(f'SELECT id,amount,_row_id FROM {self.inner("v_race")} ORDER BY _row_id'), [(7,10,0), (7,10,1)])

    def guards(self):
        q = self.q
        self.lake('v_guard')
        q('INSERT INTO v_guard(id,amount) VALUES(1,10),(2,20)')
        for label, metadata, state in (
            ('read-only registration', "UPDATE lake_catalog.table_info SET read_only=true "
             "WHERE table_name='v_guard'", '25006'),
            ('wrong generation', "UPDATE lake_catalog.table_flush_sequence SET current_suffix_n=72 "
             "WHERE table_name='v_guard'", '55000'),
            ('deleted registration', "UPDATE lake_catalog.lake_table_status SET is_deleted=true "
             "WHERE tablename='v_guard'", '55000'),
        ):
            q('BEGIN')
            try:
                q(metadata)
                self.reject(label, 'UPDATE v_guard SET amount=0', state)
            finally:
                q('ROLLBACK')
        q("INSERT INTO lake_catalog._row_range_facts VALUES('public','v_guard',0,1,1,'importA',0,NULL,false)")
        q("INSERT INTO lake_catalog._file_staging VALUES ('v_guard','public','importA',1)")
        self.reject('active import protected', 'UPDATE v_guard SET amount=101 WHERE id=1', '55000')
        self.reject('import delete protected', 'DELETE FROM v_guard WHERE id=1', '55000')
        self.reject('merge cannot bypass import guard',
                    'MERGE INTO v_guard t USING (SELECT 1 id,12 amount) s ON t.id=s.id' + ACTIONS, '55000')
        self.check('range upper bound is exclusive', q('UPDATE v_guard SET amount=21 WHERE id=2'), 'UPDATE 1')
        q("DELETE FROM lake_catalog._file_staging WHERE table_name='v_guard'")
        q("""INSERT INTO lake_catalog._row_range_facts VALUES
             ('public','v_guard',1,1,5,'importB',0,NULL,false),
             ('public','v_guard',2,1,4,'importC',0,NULL,false),
             ('public','v_guard',0,0,1,'importC',0,1,false)""")
        q("""INSERT INTO lake_catalog._file_staging VALUES ('v_guard','public','importB',1),
                                                          ('v_guard','public','importC',0)""")
        self.reject('multiple files protect active ranges', 'DELETE FROM v_guard WHERE id=2', '55000')
        self.check('expired range does not reject earlier row',
                   q('UPDATE v_guard SET amount=amount WHERE id=1'), 'UPDATE 1')
        q("DELETE FROM lake_catalog._file_staging WHERE table_name='v_guard'")
        self.check('resumes when import complete', q('UPDATE v_guard SET amount=11 WHERE id=1'), 'UPDATE 1')
        self.check('import isolation result', self.rows('v_guard'), [(1,11,None), (2,21,None)])
        q('BEGIN ISOLATION LEVEL REPEATABLE READ')
        try:
            self.reject('isolation guard', 'UPDATE v_guard SET amount=99', '0A000')
        finally:
            q('ROLLBACK')
        q("INSERT INTO lake_catalog._file_staging VALUES ('v_guard','public','missing',0)")
        self.reject('unknown import bounds fail closed', 'DELETE FROM v_guard', '55000')
        q("DELETE FROM lake_catalog._file_staging WHERE table_name='v_guard'")
        self.check('import guard does not drop valid rows', self.rows('v_guard'), [(1,11,None), (2,21,None)])

    @contextmanager
    def application(self, role):
        # Do not journal role credentials.
        password = 'Og2!' + secrets.token_hex(14)
        run(self.admin, f"CREATE ROLE {role} NOLOGIN NOINHERIT PASSWORD '{password}'")
        self.q(f'GRANT USAGE ON SCHEMA public TO {role}')
        self.q(f'GRANT USAGE ON FOREIGN SERVER lake_srv TO {role}')
        with closing(connect(self.db)) as app:
            run(app, TURN_ON)
            run(app, f"SET ROLE {role} PASSWORD '{password}'")

            def denied(label, statement):
                try:
                    self.q(statement, app)
                except psycopg2.Error as exc:
                    self.check(label, exc.pgcode, '42501', 'expected rejection')
                else:
                    raise AssertionError('operation unexpectedly allowed: ' + label)

            yield app, denied

    def acl(self):
        q = self.q
        self.lake('v_acl')
        role = 'gv_view_app_' + self.token
        with self.application(role) as (app, reject_for_role):
            q(f'GRANT SELECT ON v_acl TO {role}')
            self.check('view-only reader', q('SELECT * FROM v_acl', app), [])
            reject_for_role('no insert on public object', 'INSERT INTO v_acl(id) VALUES(0)')
            for statement in ('SELECT * FROM v_acl_inner', 'SELECT * FROM v_acl_dt1',
                              'DELETE FROM v_acl_dt1', 'INSERT INTO v_acl_del1 VALUES(0)',
                              'DELETE FROM v_acl_snap1', "SELECT nextval('v_acl_row_id_seq')",
                              "SELECT lake_catalog.gv_view_row_id('v_acl',1,'file1',0)",
                              "SELECT lake_catalog.freeze_view_table('v_acl')",
                              "SELECT * FROM lake_catalog.gv_view_indexes"):
                reject_for_role(statement, statement)
            q(f'GRANT INSERT ON v_acl TO {role}')
            q('INSERT INTO v_acl(id,amount) VALUES(1,10)', app)
            merge = 'MERGE INTO v_acl t USING (SELECT 2 id,30 amount) s ON t.id=s.id' + ACTIONS
            reject_for_role('unused update action still requires UPDATE', merge)
            q(f'GRANT UPDATE,DELETE ON v_acl TO {role}')
            self.check('read and write granted on view alone', q(merge, app), 'MERGE 1')
            q('PREPARE acl_cached AS UPDATE v_acl SET amount=amount+1 WHERE id=1', app)
            self.check('cached update first use', q('EXECUTE acl_cached', app), 'UPDATE 1')
            q(f'REVOKE UPDATE ON v_acl FROM {role}')
            reject_for_role('prepared plan honors revocation', 'EXECUTE acl_cached')
            reject_for_role('internal table still protected', 'DELETE FROM v_acl_dt1')
            self.check('revocation left other grants', q('DELETE FROM v_acl WHERE id=2', app), 'DELETE 1')
        self.check('only permitted actions', self.rows('v_acl'), [(1,11,None)])

    def columns(self):
        q = self.q
        self.lake('v_columns')
        q("INSERT INTO v_columns VALUES(1,1,'private')")
        role = 'gv_view_cols_' + self.token
        with self.application(role) as (app, denied):
            q(f'GRANT SELECT(id,amount), INSERT(id,amount), UPDATE(amount) ON v_columns TO {role}')
            self.check('read permitted fields', q('SELECT id,amount FROM v_columns', app), [(1,1)])
            self.check('insert only allowed columns', q('INSERT INTO v_columns(id,amount) VALUES(2,5)', app),
                       'INSERT 0 1')
            self.check('update with no access to other fields',
                       q('UPDATE v_columns SET amount=amount+1 WHERE id=1 RETURNING amount', app), [(2,)])
            for sql in ('SELECT note FROM v_columns',
                        'UPDATE v_columns SET amount=0 WHERE id=1 RETURNING note',
                        'UPDATE v_columns SET id=0 WHERE amount=2',
                        "INSERT INTO v_columns VALUES(3,1,'forbidden')",
                        'UPDATE v_columns SET amount=0 WHERE note IS NOT NULL'):
                denied(sql, sql)
        q('BEGIN')
        try:
            q(f'GRANT SELECT(row_id) ON v_columns_dt1 TO {role}')
            self.reject('private column grant disables native writes',
                        'UPDATE v_columns SET amount=0', '42501')
        finally:
            q('ROLLBACK')
        self.check('unselected field preserved', self.rows('v_columns'), [(1,2,'private'), (2,5,None)])

    def replica(self):
        q = self.q
        self.lake('v_replica')
        q("INSERT INTO v_replica VALUES(1,10,'origin')")
        q('SET session_replication_role=replica')
        try:
            for native in (False, True):
                q(TURN_ON if native else TURN_OFF)
                results = []
                for statement in ('UPDATE v_replica SET amount=20',
                                  'INSERT INTO v_replica(id,amount) VALUES(2,30)',
                                  'DELETE FROM v_replica WHERE id=1'):
                    try:
                        plan = self.plan(statement)
                        self.check('replica plan not native', 'Lake View Write: Native' in plan, False)
                        results.append(q(statement))
                    except psycopg2.Error as exc:
                        results.append(exc.pgcode)
                if native:
                    self.check('replica follows original view behavior', results, baseline)
                else:
                    baseline = results
                self.check('replica no physical writes', self.rows('v_replica'), [(1,10,'origin')])
        finally:
            q('RESET session_replication_role')
        self.check('origin re-enabled', q('UPDATE v_replica SET amount=20'), 'UPDATE 1')
        self.check('origin sees update', self.rows('v_replica'), [(1,20,'origin')])

    def ordinary(self):
        q = self.q
        q(TURN_ON)
        q('CREATE TABLE user_base(id int,amount int)')
        q('CREATE VIEW user_v AS SELECT * FROM user_base UNION ALL SELECT * FROM user_base WHERE false')
        q("""CREATE FUNCTION echo_user_dml() RETURNS trigger AS $body$
             BEGIN
                INSERT INTO user_base VALUES (NEW.id,NEW.amount+100);
                RETURN NEW;
             END $body$ LANGUAGE plpgsql""")
        q('CREATE TRIGGER gv_view_dml INSTEAD OF INSERT ON user_v '
          'FOR EACH ROW EXECUTE PROCEDURE echo_user_dml()')
        q('INSERT INTO user_v VALUES (1,20)')
        self.check('look-alike trigger keeps user logic', q('SELECT * FROM user_v'), [(1,120)])
        self.reject('ordinary view is not a lake MERGE target',
                    'MERGE INTO user_v t USING (SELECT 1 id,1 amount) s ON (t.id=s.id)' + ACTIONS, '0A000')
        self.check('ordinary table MERGE', q('MERGE INTO user_base t USING (SELECT 1 id,1 amount) s '
                                              'ON (t.id=s.id)' + ACTIONS), 'MERGE 1')
        self.check('ordinary rows intact', q('SELECT * FROM user_base'), [(1,121)])
        # The optional view extension and switch cannot replace either FDW layout.
        q('CREATE FOREIGN TABLE fdw_default (id int,amount int) SERVER lake_srv')
        q("CREATE FOREIGN TABLE fdw_unified (id int,amount int) SERVER lake_srv "
          "OPTIONS(binding_mode 'create',lake_schema 'main')")
        for target in ('fdw_default', 'fdw_unified'):
            q(f'INSERT INTO {target} VALUES (1,1)')
            plan = self.plan(f'UPDATE {target} SET amount=2 WHERE id=1', True)
            self.check(target + ' keeps FDW', 'Lake View Write:' in plan, False)
            self.check(target + ' read', q(f'SELECT * FROM {target}'), [(1,2)])
            self.check(target + ' delete', q(f'DELETE FROM {target}'), 'DELETE 1')
        self.lake('v_filtered')
        q('INSERT INTO v_filtered(id,amount) VALUES(1,100),(2,200)')
        q('CREATE VIEW filtered_read AS SELECT id FROM v_filtered WHERE id=1')
        self.check('non-target view filter kept', q('SELECT * FROM filtered_read'), [(1,)])
        self.check('only visible ids selected', q('UPDATE v_filtered SET amount=0 '
                                                  'WHERE id IN (SELECT id FROM filtered_read)'), 'UPDATE 1')
        self.check('unmatched preserved', self.rows('v_filtered'), [(1,0,None), (2,200,None)])

    def template(self):
        q = self.q
        self.lake('v_template_guard')
        q("INSERT INTO v_template_guard VALUES(1,10,'untouched')")
        q('BEGIN')
        try:
            # Same dependency set and same columns, different user filter.
            q("""CREATE OR REPLACE VIEW v_template_guard_inner AS
                SELECT id,amount,note,row_id AS _row_id FROM v_template_guard_dt1 WHERE id=-999
                UNION ALL SELECT id,amount,note,row_id FROM v_template_guard_snap1 s
                    WHERE NOT EXISTS(SELECT 1 FROM v_template_guard_del1 d WHERE d.row_id=s.row_id)""")
            self.reject('modified inner view must not be used',
                        'INSERT INTO v_template_guard (id,amount) VALUES(2,20)', '55000')
        finally:
            q('ROLLBACK')
        self.check('invalid template no writes', self.rows('v_template_guard'), [(1,10,'untouched')])
        q('CREATE INDEX v_amount ON v_template_guard_dt1 (amount)')
        self.check('secondary index does not obscure row_id', q(
            'UPDATE v_template_guard SET amount=12 WHERE amount=10'), 'UPDATE 1')
        q('SET enable_seqscan=off')
        try:
            old = 'SELECT row_id FROM v_template_guard_dt1 WHERE amount=10'
            new = 'SELECT row_id FROM v_template_guard_dt1 WHERE amount=12'
            self.check('uses real secondary index', 'v_amount' in self.plan(new), True)
            self.check('old secondary value absent', q(old), [])
            self.check('new secondary value visible', q(new), [(0,)])
        finally:
            q('RESET enable_seqscan')

    def observe(self):
        q = self.q
        self.lake('v_plan')
        q("SET track_functions='all'")
        q('BEGIN')
        try:
            count = self.calls('v_plan')
            for statement in (
                    "INSERT INTO v_plan VALUES (1,11,'target')",
                    "UPDATE v_plan SET amount=amount+1 WHERE id=1",
                    "MERGE INTO v_plan t USING (SELECT 1 id,1 amount) s ON (t.id=s.id)" + ACTIONS,
                    "DELETE FROM v_plan WHERE id=1"):
                op = statement.split()[0]
                dry = self.plan(statement)
                self.check(op + ' native planned', 'Lake View Write: Native' in dry, True)
                live = self.plan(statement, True)
                self.check(op + ' native execution', 'Lake View Write: Native' in live, True)
                self.check(op + ' no spurious EPQ', 'Lake View Rechecks: 0' in live, True)
                self.check(op + ' no fallback', self.calls('v_plan') - count, 0)
            self.check('dry run did not consume sequence values',
                       q('SELECT last_value FROM v_plan_row_id_seq'), [(0,)])
        finally:
            q('ROLLBACK')
        # Ordinary + system triggers must keep user side effects on fallback.
        q('CREATE TABLE v_audit(id int)')
        q("""CREATE FUNCTION audit_view_insert() RETURNS trigger AS $body$
             BEGIN
                INSERT INTO v_audit VALUES(NEW.id);
                RETURN NEW;
             END $body$ LANGUAGE plpgsql""")
        q('CREATE TRIGGER user_insert INSTEAD OF INSERT ON v_plan '
          'FOR EACH ROW EXECUTE PROCEDURE audit_view_insert()')
        q('BEGIN')
        count = self.calls('v_plan')
        q('INSERT INTO v_plan(id) VALUES(2)')
        self.check('user trigger kept', q('SELECT * FROM v_audit'), [(2,)])
        self.check('one system write on fallback', self.calls('v_plan') - count, 1)
        self.check('user trigger no duplicate writes', self.rows('v_plan'), [(2,None,None)])
        q('COMMIT')
        self.reject('MERGE has no equivalent trigger fallback', 'MERGE INTO v_plan t '
                    'USING (SELECT 2 id,10 amount) s ON t.id=s.id' + ACTIONS, '0A000')
        q('RESET track_functions')

    def returning(self):
        q = self.q
        self.lake('v_return')
        self.check('returning public columns only', q("INSERT INTO v_return VALUES (1,4,'hi') RETURNING *"),
                   [(1,4,'hi')])
        self.check('update result', q('UPDATE v_return SET amount=amount+1 RETURNING amount'), [(5,)])
        self.check('old row after delete', q('DELETE FROM v_return WHERE id=1 RETURNING *'), [(1,5,'hi')])

    def scalar_index(self, table, name):
        store = self.root / 'view-index'
        if not store.is_dir():
            store.mkdir()
            run(self.conn, "SELECT og_lake.set_option('lake_srv'::name,'index_root',%s::text)", (str(store),))
        index = self.q(f"""SELECT og_lake.create_lake_index('{table}'::regclass,'{name}',
                   '{{"version":1,"kind":"scalar","method":"btree","column":"id"}}'::jsonb)::text""")[0][0]
        self.q(f"SELECT og_lake.build_lake_index('{index}'::uuid)")
        return index

    def indexes(self):
        q = self.q
        self.lake('v_ix')
        q("""INSERT INTO lake_catalog.outer_index_info
                  (namespace,table_name,index_name,index_type,column_names,index_status)
              VALUES ('public','v_ix','ix_meta','scalar','id','created')""")
        metadata = ("SELECT index_name,index_type,index_status,current_snapshot_id,usable "
                    "FROM lake_catalog.gv_view_indexes WHERE namespace='public' AND table_name='v_ix'")
        self.check('created on empty table has no physical coverage', q(metadata),
                   [('ix_meta','scalar','created',1,False)])
        q("INSERT INTO v_ix SELECT i,i,'before' FROM generate_series(1,2000) i")
        self.freeze_table('v_ix')
        self.publish('v_ix', 2)
        q("""INSERT INTO lake_catalog.inner_index_info
                  (outer_id,table_oid,index_oid,column_names,begin_snapshot,end_snapshot)
              SELECT o.id,'v_ix_snap2'::regclass,p.indexrelid,'id',1,2
                FROM lake_catalog.outer_index_info o,pg_index p
               WHERE p.indrelid='v_ix_dt2'::regclass AND o.table_name='v_ix'""")
        self.check('wrong OID and obsolete coverage rejected', q(metadata),
                   [('ix_meta','scalar','created',2,False)])
        stmt = 'UPDATE v_ix SET amount=amount+1 WHERE id=8'
        q('BEGIN')
        try:
            plan = self.plan(stmt, analyze=True)
            self.check('full-scan write uses correct id', q('SELECT row_id,amount FROM v_ix_dt2'), [(7,9)])
            self.check('full scan plan', 'Actual File Access: complete SDK scan' in plan, True)
        finally:
            q('ROLLBACK')
        uuid = self.scalar_index('v_ix_snap2', 'ix_v_id')
        q('ANALYZE v_ix_snap2')
        self.check('visible native index matches snapshot', q("""
            SELECT index_name,table_oid='v_ix_snap2'::regclass,current_snapshot_id,usable
              FROM lake_catalog.gv_view_snapshot_indexes WHERE index_name='ix_v_id'"""),
                   [('ix_v_id',True,2,True)])
        read = 'SELECT amount FROM v_ix WHERE id=8'
        self.check('verified scalar index for read',
                   'Actual File Access: verified sorted Parquet candidates' in self.plan(read, True), True)
        q('PREPARE ix_read AS ' + read)
        self.check('initial prepared read', q('EXECUTE ix_read'), [(8,)])
        write_plan = self.plan(stmt, analyze=True)
        self.check('indexed update uses correct identity', q('SELECT row_id,amount FROM v_ix_dt2'), [(7,9)])
        self.check('indexed update masks old id', q('SELECT row_id FROM v_ix_del2'), [(7,)])
        self.check('verified scalar index for update',
                   'Actual File Access: verified sorted Parquet candidates' in write_plan, True)
        self.check('no stale snapshot hit', q('EXECUTE ix_read'), [(9,)])
        q(f"SELECT og_lake.drop_lake_index('{uuid}'::uuid)")
        self.check('prepared read after drop', q('EXECUTE ix_read'), [(9,)])
        self.check('full scan after drop', 'Actual File Access: complete SDK scan' in self.plan(read, True), True)
        q('DEALLOCATE ix_read')
        self.check('obsolete native index removed', q(
            "SELECT count(*) FROM lake_catalog.gv_view_snapshot_indexes WHERE index_name='ix_v_id' AND usable"),
            [(0,)])
        self.scalar_index('v_ix_snap2', 'ix_retired')
        coverage = ("SELECT snapshot_id,current_snapshot_id,usable FROM lake_catalog.gv_view_snapshot_indexes"
                    " WHERE index_name='ix_retired'")
        self.check('rebuilt index usable', q(coverage), [(2,2,True)])
        q('PREPARE ix_write AS UPDATE v_ix SET amount=amount+1 WHERE id=11')
        self.check('indexed write before freeze', q('EXECUTE ix_write'), 'UPDATE 1')
        self.freeze_table('v_ix')
        self.check('old snapshot still current during freeze', q(coverage), [(2,2,True)])
        self.publish('v_ix', 3)
        self.check('old index retired after publish', q(coverage), [(2,3,False)])
        self.check('cached write after retirement', q('EXECUTE ix_write'), 'UPDATE 1')
        self.check('new generation, same hidden key', q('SELECT row_id,amount FROM v_ix_dt3'), [(10,13)])
        self.check('deletes of old and new snapshot not confused', q(
            'SELECT id,amount FROM v_ix WHERE id IN (8,11) ORDER BY id'), [(8,9), (11,13)])
        q('DEALLOCATE ix_write')

    def suffix(self):
        """A logical snapshot ID is independent of the current physical generation."""
        q = self.q
        self.lake('v_suffix')
        target = "namespace='public' AND table_name='v_suffix'"
        q('BEGIN')
        try:
            q('UPDATE lake_catalog.snapshot SET snapshot_id=9001 WHERE table_id='
              f'(SELECT id FROM lake_catalog.table_info WHERE {target})')
            q(f'UPDATE lake_catalog.table_info SET current_snapshot_id=9001 WHERE {target}')
            q(f'UPDATE lake_catalog.table_flush_sequence SET current_snapshot_id=9001 WHERE {target}')
            q(f'UPDATE lake_catalog.flush_state SET snapshot_id=9001 WHERE {target}')
            q('COMMIT')
        except Exception:
            q('ROLLBACK')
            raise
        state = f"""SELECT t.current_snapshot_id,g.current_snapshot_id,f.snapshot_id,
                           s.sequence_number,g.current_suffix_n,
                           (s.summary->>'relation_oid')::oid::regclass::text
                      FROM lake_catalog.table_info t
                      JOIN lake_catalog.table_flush_sequence g USING(namespace,table_name)
                      JOIN lake_catalog.flush_state f USING(namespace,table_name)
                      JOIN lake_catalog.snapshot s ON s.table_id=t.id AND s.snapshot_id=t.current_snapshot_id
                     WHERE {target}"""
        self.check('initial physical generation 1', q(state), [(9001,9001,9001,1,1,'v_suffix_snap1')])
        q("""CREATE FOREIGN TABLE suffix_file(id int,amount int,note text,pos bigint)
             SERVER lake_srv OPTIONS(binding_mode 'create',lake_schema 'main')""")
        q("INSERT INTO suffix_file VALUES (10,100,'file',0)")
        q("SELECT og_lake.flush('suffix_file'::regclass)")
        q("SELECT lake_catalog.gv_view_import_file('v_suffix','suffix_file','file9001','pos')")
        q("SELECT og_lake.flush('v_suffix_snap1'::regclass)")
        self.scalar_index('v_suffix_snap1', 'ix_first')
        coverage = f"""SELECT index_name,table_oid::regclass::text,snapshot_id,current_snapshot_id,usable
                         FROM lake_catalog.gv_view_snapshot_indexes WHERE {target} ORDER BY index_name"""
        first = [('ix_first','v_suffix_snap1',9001,9001,True)]
        self.check('logical id maps to first physical index', q(coverage), first)
        self.check('insert into active suffix 1', q("INSERT INTO v_suffix VALUES(20,200,'delta')"), 'INSERT 0 1')
        self.check('update from snapshot 9001', q('UPDATE v_suffix SET amount=amount+1 WHERE id=10'), 'UPDATE 1')
        self.check('snapshot 9001 masked by delete 1', q('SELECT row_id FROM v_suffix_del1'), [(0,)])
        self.freeze_table('v_suffix')
        self.check('frozen snapshot keeps physical generation', q(state), [(9001,9001,9001,1,2,'v_suffix_snap1')])
        self.check('still using first index', q(coverage), first)
        q('UPDATE v_suffix SET amount=amount+1 WHERE id=20')
        self.check('writes reach physical delta 2', q('SELECT row_id,amount FROM v_suffix_dt2'), [(1,201)])
        self.publish('v_suffix', 2)
        self.check('logical 9002 uses second generation', q(state), [(9002,9002,9002,2,2,'v_suffix_snap2')])
        self.check('old mapping ends at logical snapshot', q(
            "SELECT begin_snapshot,end_snapshot FROM lake_catalog._row_range_facts "
            "WHERE ns='public' AND table_name='v_suffix' AND file_path='file9001'"), [(9001,9002)])
        self.scalar_index('v_suffix_snap2', 'ix_second')
        self.check('published index mapping', q(coverage),
                   [('ix_first','v_suffix_snap1',9001,9002,False), ('ix_second','v_suffix_snap2',9002,9002,True)])
        self.check('publication retains both changes', self.rows('v_suffix'), [(10,101,'file'), (20,201,'delta')])
        q('UPDATE v_suffix SET amount=amount+1 WHERE id=10')
        self.check('write after publish retains identities', q(f'SELECT * FROM {self.inner("v_suffix")} ORDER BY id'),
                   [(10,102,'file',0), (20,201,'delta',1)])

    def imports(self):
        q = self.q
        self.lake('v_import')
        q("""INSERT INTO lake_catalog._row_range_facts
             VALUES ('public','v_import',30,1,33,'sample',9,NULL,false)""")
        rowid = "SELECT lake_catalog.gv_view_row_id('v_import',1,'sample',"
        self.check('file offset differs from row number', q(rowid+'10)'), [(31,)])
        self.reject('file position not present', rowid+'12)', '55000')
        self.reject('negative position', rowid+'-1)', '22023')
        self.reject('synthetic files must not have physical ids', rowid+'10,31)', '55000')
        q("UPDATE lake_catalog._row_range_facts SET has_physical_row_id=true WHERE table_name='v_import'")
        self.check('physical id check', q(rowid+'10,31)'), [(31,)])
        self.reject('physical id mismatch', rowid+'10,32)', '55000')
        self.reject('physical id absent', rowid+'10)', '55000')
        q("""INSERT INTO lake_catalog._row_range_facts
             VALUES ('public','v_import',60,1,65,'sample',8,NULL,false)""")
        self.reject('ambiguous mapping rejected', rowid+'10)', '55000')
        q("DELETE FROM lake_catalog._row_range_facts WHERE table_name='v_import' AND file_path='sample'")
        q("""CREATE FOREIGN TABLE src_file(note text,amount int,id int,file_position bigint)
             SERVER lake_srv OPTIONS(binding_mode 'create',lake_schema 'main')""")
        # The first physical row belongs to the second logical row in the import.
        q("INSERT INTO src_file VALUES ('second',20,2,1),('first',10,1,0)")
        q("SELECT og_lake.flush('src_file'::regclass)")
        self.check('missing physical row id', q("""
            SELECT count(*) FROM pg_attribute WHERE attrelid='src_file'::regclass
              AND attname IN ('row_id','_row_id')"""), [(0,)])
        self.reject('wrong import projection',
                    "SELECT lake_catalog.gv_view_import_file('v_import','src_file','bad','id')", '42804')
        load = "SELECT lake_catalog.gv_view_import_file('v_import','src_file','file1','file_position')"
        q('BEGIN')
        try:
            q("INSERT INTO src_file VALUES ('bad',33,3,1)")
            self.reject('nonunique SDK position', load, '22023')
        finally:
            q('ROLLBACK')
        self.check('imported rows', q(load), [(2,)])
        self.reject('duplicate import', load, '55000')
        self.check('mapping uses file position', q('SELECT * FROM v_import_inner ORDER BY _row_id'),
                   [(1,10,'first',0), (2,20,'second',1)])
        self.check('filename lookup', q("SELECT lake_catalog.gv_view_row_id('v_import',1,'file1',1)"), [(1,)])
        q("SELECT og_lake.flush('v_import_snap1'::regclass)")
        q("INSERT INTO v_import VALUES(3,30,'third')")
        self.check('sequence skips imported range', q('SELECT row_id FROM v_import_dt1'), [(2,)])
        self.check('import update', q('UPDATE v_import SET amount=amount+1 WHERE id=1'), 'UPDATE 1')
        self.check('import delete', q('DELETE FROM v_import WHERE id=2'), 'DELETE 1')
        self.check('computed identity writeback', q('SELECT * FROM v_import_inner ORDER BY _row_id'),
                   [(1,11,'first',0), (3,30,'third',2)])
        self.check('computed identity tombstones', q('SELECT row_id FROM v_import_del1 ORDER BY 1'), [(0,), (1,)])

        self.freeze_table('v_import')
        self.publish('v_import', 2)
        self.reject('old file excluded after publication',
                    "SELECT lake_catalog.gv_view_row_id('v_import',2,'file1',0)", '55000')
        self.check('former snapshot mapping retained',
                   q("SELECT lake_catalog.gv_view_row_id('v_import',1,'file1',0)"), [(0,)])
        q("SELECT setval('v_import_row_id_seq', 0, false)")
        self.reject('reset sequence cannot shadow snapshot rows',
                    "INSERT INTO v_import VALUES (4,40,'fourth')", '55000')
        self.check('sequence reset has no visible effect', q('SELECT * FROM v_import_inner ORDER BY _row_id'),
                   [(1,11,'first',0), (3,30,'third',2)])

    def differential(self):
        """Compare a heap oracle, native writes and legacy triggers on unique business rows."""
        q = self.q
        self.lake('v_native')
        self.lake('v_legacy')
        q('CREATE TABLE oracle_rows ' + COLUMNS)
        with closing(connect(self.db)) as old:
            run(old, TURN_OFF)
            timings = self.result['comparison_seconds'] = {'v_native': 0, 'v_legacy': 0}
            targets = (('oracle_rows', self.conn), ('v_native', self.conn), ('v_legacy', old))
            for i in range(20):
                if i in (3, 13):
                    for name in timings:
                        self.freeze_table(name)
                if i in (6, 16):
                    for name in timings:
                        self.publish(name, 2 if i == 6 else 3)
                operations = (
                    f"INSERT INTO {{}} SELECT i,i,'entry' FROM generate_series({4*i+1},{4*i+4}) i",
                    f'UPDATE {{}} SET amount=amount+1 WHERE (id+{i})%4=0',
                    f'DELETE FROM {{}} WHERE (id+{i})%13=0',
                    'ROLLBACK' if i%7 == 4 else 'COMMIT')
                outputs = {}
                for name, conn in targets:
                    start = time.perf_counter()
                    q('BEGIN', conn)
                    outputs[name] = [q(sql.format(name), conn) for sql in operations]
                    if name in timings:
                        timings[name] += time.perf_counter() - start
                reference = self.rows('oracle_rows')
                for name in timings:
                    self.check(f'{name} affected counts {i}', outputs[name], outputs['oracle_rows'])
                    self.check(f'{name} visible rows {i}', self.rows(name), reference)
            self.check('same surviving logical identities',
                       q(f'SELECT id,_row_id FROM {self.inner("v_native")} ORDER BY id'),
                       q(f'SELECT id,_row_id FROM {self.inner("v_legacy")} ORDER BY id'))

    def publish_guard(self):
        q = self.q
        self.lake('v_high')
        first = 10**18
        q(f"SELECT setval('v_high_row_id_seq',{first},false)")
        q("INSERT INTO v_high SELECT i,i,'x' FROM generate_series(1,300) i")
        self.freeze_table('v_high')
        self.reject('standalone staging would strand the next generation',
                    "SELECT lake_catalog.gv_view_stage('v_high'::regclass)", '55000')
        self.check('candidate still empty', q("SELECT count(*) FROM v_high_snap2"), [(0,)])
        self.publish('v_high', 2)
        self.check('bigint ids survive direct file publication',
                   q(f'SELECT min(_row_id),max(_row_id),count(*) FROM {self.inner("v_high")}'), [(first,first+299,300)])
        self.check('update high id', q('UPDATE v_high SET amount=amount+1 WHERE id=1'), 'UPDATE 1')
        self.check('delete marker after high id update', q('SELECT row_id FROM v_high_del2'), [(first,)])
        self.check('new value for same high id', q('SELECT amount FROM v_high WHERE id=1'), [(2,)])

    def snapshot_batch(self):
        """A 300k-row publish overflows the 64 MiB per-row inline journal."""
        q, n = self.q, self.args.rows
        self.lake('v_snapbatch')
        timings = self.result['snapshot_batch'] = dict(target_rows=n)

        def measure(op, sql, expected):
            start = time.perf_counter()
            actual = q(sql)
            timings[op] = time.perf_counter() - start
            self.check(op, actual, expected)

        q(f"INSERT INTO v_snapbatch SELECT i,i,'before' FROM generate_series(1,{n}) i")
        self.freeze_table('v_snapbatch')
        publish = "SELECT lake_catalog.publish_view_table('v_snapbatch'::regclass)"
        # Fail after writing the file and replacing the view. No partially
        # published rows or generation changes may survive the rollback.
        table_id = "(SELECT id FROM lake_catalog.table_info WHERE namespace='public' AND table_name='v_snapbatch')"
        q(f"INSERT INTO lake_catalog.snapshot(table_id,snapshot_id,timestamp_ms,schema_id,sequence_number) "
          f"VALUES({table_id},2,0,1,2)")
        self.reject('snapshot publication conflict', publish, '23505')
        self.check('no partial file after error', q('SELECT count(*) FROM v_snapbatch_snap2'), [(0,)])
        self.check('frozen rows retained after error', q('SELECT count(*) FROM v_snapbatch'), [(n,)])
        q(f"DELETE FROM lake_catalog.snapshot WHERE table_id={table_id} AND snapshot_id=2")
        measure('publish', publish, [(2,)])
        q("SELECT og_lake.flush('v_snapbatch_snap2'::regclass)")
        total = n*(n+1)//2
        self.check('published rows', q('SELECT count(*),sum(amount) FROM v_snapbatch_snap2'), [(n,total)])
        markers = 'SELECT count(*),count(DISTINCT row_id) FROM v_snapbatch_del2'
        q('BEGIN')
        try:
            measure('snapshot_delete', 'DELETE FROM v_snapbatch', f'DELETE {n}')
            self.check('one marker per snapshot row', q(markers), [(n,n)])
            self.check('no rows after full delete', q('SELECT count(*) FROM v_snapbatch'), [(0,)])
        finally:
            q('ROLLBACK')
        self.check('full delete rolled back', q('SELECT count(*),sum(amount) FROM v_snapbatch'), [(n,total)])
        measure('snapshot_update', 'UPDATE v_snapbatch SET amount=amount+1 WHERE id%2=0', f'UPDATE {n//2}')
        self.check('rows visible once across two sources', q(
            f'SELECT count(*),count(DISTINCT _row_id),sum(amount) FROM {self.inner("v_snapbatch")}'), [(n,n,total+n//2)])
        measure('mixed_delete', 'DELETE FROM v_snapbatch', f'DELETE {n}')
        self.check('merged markers', q(markers), [(n,n)])
        self.check('empty view, unchanged snapshot', q(
            'SELECT (SELECT count(*) FROM v_snapbatch),(SELECT count(*) FROM v_snapbatch_dt2),'
            '(SELECT count(*) FROM v_snapbatch_snap2)'), [(0,0,n)])

    def batch(self):
        q, n = self.q, self.args.rows
        self.lake('v_batch')
        times = self.result['batch'] = {'target_rows': n}

        def measure(op, sql, expected):
            start = time.perf_counter()
            result = q(sql)
            times[op] = time.perf_counter() - start
            self.check('bulk ' + op, result, expected)

        measure('insert', f"INSERT INTO v_batch SELECT i,i,'orig' FROM generate_series(1,{n}) i",
                f'INSERT 0 {n}')
        # Count real locks on the small run. Materializing pg_locks itself
        # can be expensive for a transaction with hundreds of thousands.
        locked = ("SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid() AND granted "
                  "AND locktype='advisory' AND mode='ExclusiveLock'")
        q('BEGIN')
        try:
            measure('update', 'UPDATE v_batch SET amount=amount+1', f'UPDATE {n}')
            if n <= 10000:
                self.check('one logical lock per target', q(locked), [(n,)])
            self.check('identities survive bulk update', q(
                'SELECT count(*),count(DISTINCT row_id),sum(amount)::bigint FROM v_batch_dt1'),
                [(n,n,n*(n+3)//2)])
            measure('delete', 'DELETE FROM v_batch', f'DELETE {n}')
            self.check('full delete', q('SELECT count(*) FROM v_batch'), [(0,)])
        finally:
            q('ROLLBACK')
        if n <= 10000:
            self.check('rollback releases logical locks', q(locked), [(0,)])
        self.check('bulk rollback', q('SELECT count(*),sum(amount)::bigint FROM v_batch'), [(n,n*(n+1)//2)])
        q(f'CREATE TABLE batch_src AS SELECT i AS id,i*2 AS amount FROM generate_series(1,{n*2}) i')
        q('ANALYZE batch_src')
        measure('merge', 'MERGE INTO v_batch t USING batch_src s ON t.id=s.id' + ACTIONS, f'MERGE {2*n}')
        self.check('bulk merge result', q(f"""
            SELECT count(*),count(DISTINCT _row_id),
                   count(*) FILTER (WHERE amount<>CASE WHEN id<={n} THEN 3*id ELSE 2*id END)
              FROM {self.inner('v_batch')}"""), [(n*2,n*2,0)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--cases', nargs='+', choices=CASES, default=CASES)
    parser.add_argument('--rows', type=int, default=1000)
    args = parser.parse_args()
    if not os.environ.get('PGHOST', '').startswith('/') or not args.work.is_dir() or args.output.exists():
        parser.error('use a local socket, a private work directory and a fresh output file')
    if args.rows <= 0 or len(set(args.cases)) != len(args.cases):
        parser.error('positive row count and distinct cases required')
    suite = ViewSuite(args)
    suite.result.update(status='fail', waits={}, rows=args.rows,
                        view_script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        suite.q('CREATE EXTENSION og_lake_gv_view')
        suite.check('session default retains triggers', suite.q('SHOW enable_native_lake_dml'), [('off',)])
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
