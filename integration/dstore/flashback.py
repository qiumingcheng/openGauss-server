#!/usr/bin/env python3
"""Check GV snapshot queries and restores in one fresh, private DStore database."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import secrets
import time

from lake import placement
from native_gv_layout import GvSuite
from native_gv_view import COLUMNS, TURN_ON
from native_merge_sync import connect, run


class FlashbackSuite(GvSuite):
    def prepare(self, space):
        self.q("CREATE EXTENSION og_lake_gv_view")
        self.q("CREATE EXTENSION og_lake_gv_flashback")
        self.q(f"GRANT CREATE ON TABLESPACE {space} TO {self.owner}")
        for fn in ('make_delta(regclass,bigint)', 'gv_view_make_generation(text,text,regclass,bigint,text)'):
            self.q(f"ALTER FUNCTION lake_catalog.{fn} SET default_tablespace TO {space}")
        self.q(TURN_ON)
        self.role = 'fb_reader_' + self.token
        self.password = 'Og2!' + secrets.token_hex(14)
        run(self.admin, f"CREATE ROLE {self.role} NOLOGIN NOINHERIT PASSWORD '{self.password}'")
        self.q(f"GRANT USAGE ON SCHEMA public,lake_catalog TO {self.role}")
        self.q(f"GRANT USAGE ON FOREIGN SERVER lake_srv TO {self.role}")

    def restore_behind_writer(self, name, restore, expected):
        oid, waiter = self.q(f"SELECT '{name}'::regclass::oid,pg_backend_pid()")[0]
        self.q('BEGIN; SET LOCAL statement_timeout=30000')
        try:
            with closing(connect(self.db)) as writer, ThreadPoolExecutor(1) as pool:
                holder = run(writer, 'SELECT pg_backend_pid()')[0][0]
                run(writer, TURN_ON)
                run(writer, 'BEGIN')
                try:
                    self.check(name + ' concurrent change',
                               self.q(f'UPDATE {name} SET amount=31 WHERE id=3', writer), 'UPDATE 1')
                    future = pool.submit(self.q, restore)
                    deadline = time.monotonic() + 12
                    locks = []
                    while not future.done() and time.monotonic() < deadline:
                        locks = run(self.admin, """
                            SELECT h.pid,w.pid,h.relation,h.mode,w.mode FROM pg_locks h JOIN pg_locks w
                              ON h.database=w.database AND h.relation=w.relation
                             WHERE h.pid=%s AND w.pid=%s AND h.relation=%s AND h.granted AND NOT w.granted
                               AND h.locktype='relation' AND w.locktype='relation'
                               AND h.mode='RowExclusiveLock' AND w.mode='AccessExclusiveLock'""",
                                    (holder, waiter, oid))
                        if locks:
                            break
                        time.sleep(.025)
                    if future.done():
                        raise AssertionError(f'restore did not wait: {future.result()}')
                    self.check(name + ' restore waits for writer', locks,
                               [(holder, waiter, oid, 'RowExclusiveLock', 'AccessExclusiveLock')])
                    run(writer, 'COMMIT')
                finally:
                    if writer.get_transaction_status() != 0:
                        run(writer, 'ROLLBACK')
                self.check(name + ' restore after wait', future.result(timeout=35), [(2,)])
                self.check(name + ' restored after wait', self.rows(name), expected)
        finally:
            self.q('ROLLBACK')

    def exercise(self, name, view):
        q = self.q
        host = f"'public.{name}'"
        if view:
            q(f"CREATE TABLE {name}_template {COLUMNS}")
            q(f"SELECT lake_catalog.create_view_table('public','{name}','{name}_template'::regclass,'gv')")
        else:
            self.lake(name, COLUMNS)

        def check(label, got, want):
            self.check(f'{name} {label}', got, want)

        def history(point, columns=COLUMNS):
            return f"SELECT * FROM lake_catalog.flashback_query({host},{point}) AS h{columns} ORDER BY 1,2,3"

        def restore(point):
            return f"SELECT lake_catalog.flashback_table({host},{point})"

        def publish(gen, count):
            if view:
                q(f"SELECT lake_catalog.freeze_view_table({host}::regclass)")
            else:
                self.start_freeze(name, gen)
            self.reject(f'{name} frozen {gen}', restore('1::bigint'), '55000')
            check('published history during freeze', q(history('1::bigint')), [])
            if view:
                q(f"SELECT lake_catalog.publish_view_table({host}::regclass)")
                q(f"SELECT og_lake.flush('{name}_snap{gen}'::regclass)")
            elif gen == 2:
                # Several native versions can belong to one GV publication.
                for want in (-1, -1, count):
                    check('bounded compact', q(f"SELECT lake_catalog.compact({host},2)"), [(want,)])
                q(f"SELECT lake_catalog.flush_candidate({host})")
                check('bounded publish', q(f"SELECT lake_catalog.publish({host})"), [(gen,)])
            else:
                self.compact_publish(name, gen, count)

        def ids(source):
            return q(f"SELECT id,row_id FROM {name}_{source} ORDER BY row_id")

        first = [(1, 10, 'old'), (2, None, 'dup'), (2, None, 'dup'), (3, 30, None)]
        second = [(1, 11, 'old'), (3, 30, None), (4, 40, 'new')]
        pending = [(3, 31, None), (4, 40, 'new'), (5, 50, 'pending')]
        q(f"INSERT INTO {name} VALUES (1,10,'old'),(2,NULL,'dup'),(2,NULL,'dup'),(3,30,NULL)")
        original_ids = ids('dt1')
        check('distinct original identities', len(set(r for _, r in original_ids)), 4)
        check('empty initial snapshot', q(history('1::bigint')), [])
        publish(2, len(first))
        check('published identities', ids('snap2'), original_ids)
        at = "'" + q('SELECT clock_timestamp()::text')[0][0] + "'::timestamptz"
        q(f"UPDATE {name} SET amount=11 WHERE id=1")
        q(f"DELETE FROM {name} WHERE id=2")
        q(f"INSERT INTO {name} VALUES (4,40,'new')")
        publish(3, len(second))
        q('BEGIN')
        try:
            check('edit inactive Snap', q(f"UPDATE {name}_snap2 SET amount=999 WHERE id=1"), 'UPDATE 1')
            check('private edit visible', q(f"SELECT amount FROM {name}_snap2 WHERE id=1"), [(999,)])
            check('published version pinned', q(history('2::bigint')), first)
        finally:
            q('ROLLBACK')
        self.restore_behind_writer(name, restore('2::bigint'), first)
        check('restore rollback preserves writer', self.rows(name), [second[0], (3, 31, None), second[2]])
        q(f"DELETE FROM {name} WHERE id=1")
        q(f"INSERT INTO {name} VALUES (5,50,'pending')")
        sequence = f"SELECT last_value FROM {name}_row_id_seq"
        watermark = q(sequence)
        check('unpublished changes', self.rows(name), pending)
        check('snapshot 2', q(history('2::bigint')), first)
        check('between publications', q(history(at)), first)
        check('snapshot 3 excludes pending rows', q(history('3::bigint')), second)
        for point in ('999::bigint', "clock_timestamp()+interval '1 day'"):
            for sql in (history, restore):
                self.reject(f'{name} {sql.__name__} invalid {point}', sql(point), '22023')

        q(f"GRANT SELECT ON {name} TO {self.role}")
        run(self.conn, f"SET ROLE {self.role} PASSWORD '{self.password}'")
        try:
            check('ordinary read permitted', self.rows(name), pending)
            for point in ('2::bigint', at):
                for sql in (history, restore):
                    self.reject(f'{name} {sql.__name__} denied {point}', sql(point), '42501')
        finally:
            run(self.conn, 'RESET ROLE')

        # Errors must not clear the pending edits, even after a failed
        # restore has already issued both DELETEs.
        guards = [
            ("pending import", [f"INSERT INTO lake_catalog._file_staging "
                                f"VALUES ('{name}','public','test',0)"]),
            ("wrong snapshot binding", [
                f"UPDATE lake_catalog.snapshot SET summary=json_build_object('rows',4,"
                f"'relation_oid','{name}_snap3'::regclass::oid::bigint)::text::jsonb WHERE snapshot_id=2 "
                f"AND table_id=(SELECT id FROM lake_catalog.table_info WHERE table_name='{name}')"]),
            ("read-only binding", [f"UPDATE lake_catalog.table_info SET read_only=true WHERE table_name='{name}'"]),
            ("duplicate head identity", [f"INSERT INTO {name}_snap3 SELECT * FROM {name}_snap3 WHERE id=3"]),
        ]
        if view:
            guards.append(("replaced delta", [f"ALTER TABLE {name}_dt3 RENAME TO displaced",
                                              f"CREATE TABLE {name}_dt3(LIKE displaced)"]))
        for label, setup in guards:
            q('BEGIN')
            try:
                for statement in setup:
                    q(statement)
                self.reject(name + ' rejects ' + label, restore('2::bigint'), '55000')
            finally:
                q('ROLLBACK')
            check(label + ' leaves data intact', self.rows(name), pending)

        q('BEGIN ISOLATION LEVEL REPEATABLE READ')
        try:
            self.reject(name + ' stale transaction snapshot', restore('2::bigint'), '0A000')
        finally:
            q('ROLLBACK')

        for version, expected in ((1, []), (2, first), (3, second)):
            q('BEGIN')
            try:
                check(f'restore {version}', q(restore(f'{version}::bigint')), [(version,)])
                check(f'private rows {version}', self.rows(name), expected)
            finally:
                q('ROLLBACK')
            check(f'rollback {version} preserves pending changes', self.rows(name), pending)
        check('timestamp restore', q(restore(at)), [(2,)])
        check('restored rows', self.rows(name), first)
        check('only changed and missing rows in Delta', q(f'SELECT count(*) FROM {name}_dt3'), [(3,)])
        check('only changed and extra rows masked', q(f'SELECT count(*) FROM {name}_del3'), [(2,)])
        if view:
            q('SET enable_native_lake_dml=off')
            check('restore with trigger path', q(restore('3::bigint')), [(3,)])
            check('trigger path sees snapshot', self.rows(name), second)
            q(TURN_ON)
        check('repeat restore', q(restore('2::bigint')), [(2,)])
        check('row identities', q(f"""
            SELECT id,row_id FROM {name}_dt3 UNION ALL
            SELECT s.id,s.row_id FROM {name}_snap3 s
            WHERE NOT EXISTS (SELECT 1 FROM {name}_del3 d WHERE d.row_id=s.row_id)
            ORDER BY 2"""), original_ids)
        check('published head unchanged', q(f"SELECT current_snapshot_id FROM lake_catalog.table_info "
                                           f"WHERE namespace='public' AND table_name='{name}'"), [(3,)])
        check('snapshot 3 unchanged', q(history('3::bigint')), second)
        check('sequence unchanged', q(sequence), watermark)
        check('update restored row', q(f"UPDATE {name} SET amount=amount+1 WHERE id=1"), 'UPDATE 1')
        check('delete restored row', q(f"DELETE FROM {name} WHERE id=3"), 'DELETE 1')
        q(f"INSERT INTO {name} VALUES (6,60,'fresh')")
        new_id = q(f"SELECT row_id FROM {name}_dt3 WHERE id=6")[0][0]
        check('new id above old watermark', new_id > watermark[0][0], True)
        final = [(1, 11, 'old'), (2, None, 'dup'), (2, None, 'dup'), (6, 60, 'fresh')]
        publish(4, len(final))
        check('republished data', self.rows(name), final)
        check('republished snapshot', q(history('4::bigint')), final)
        check('old history retained', q(history('2::bigint')), first)
        if view:
            q(f"SELECT lake_catalog.add_view_column({host}::regclass,'extra','int'::regtype)")
            self.reject('old schema query', history('2::bigint', '(id int,amount int,note text,extra int)'), '0A000')
            self.reject('old schema restore', restore('2::bigint'), '0A000')
            check('rejected restore preserves data', self.rows(name), [row + (None,) for row in final])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    space = os.environ.get('DSTORE_TABLESPACE', 'og_dstore_row')
    spaces = {'og_dstore_row': 16238, 'og_dstore': 16237}
    if space not in spaces or not os.environ.get('PGHOST', '').startswith('/'):
        parser.error('require a local socket and a DStore tablespace')
    if not args.work.is_dir() or args.output.exists() or not args.output.parent.is_dir():
        parser.error('require a private work directory and a fresh output path')
    suite = FlashbackSuite(args)
    suite.result.update(status='fail', tablespace=space, script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        suite.prepare(space)
        suite.exercise('fb_native', False)
        suite.exercise('fb_view', True)
        placement(suite, spaces[space])
        suite.result['status'] = 'pass'
    except Exception as error:
        suite.result['error'] = str(error)
        raise
    finally:
        suite.conn.close()
        suite.admin.close()
        suite.log.close()
        args.output.write_text(json.dumps(suite.result, indent=2, default=str) + '\n')
        print(suite.result['status'], len(suite.result['checks']), 'checks')


if __name__ == '__main__':
    main()
