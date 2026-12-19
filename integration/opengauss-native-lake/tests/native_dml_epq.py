#!/usr/bin/env python3
"""SQL 0.75 READ COMMITTED rechecks on ordinary and partitioned lake tables.

Use the local socket, PGDATA, PGPORT, PGUSER and private --work directory
described in native_merge_sync.py. Keep the private databases on failure.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import time

import psycopg2

from native_merge_sync import PARTITION_SHAPE, Suite, connect, run


def observe_wait(observer, holder, waiter, future):
    # Match the pending request to this holder, not just any ungranted lock.
    deadline = time.monotonic() + 12
    while not future.done() and time.monotonic() < deadline:
        locks = run(observer, """
            SELECT w.pid,h.pid,w.locktype,w.transactionid::text,w.relation,w.page,w.tuple
              FROM pg_locks w JOIN pg_locks h ON w.locktype=h.locktype
             WHERE w.pid=%s AND NOT w.granted AND h.pid=%s AND h.granted
               AND ((w.locktype IN ('transactionid','subtransactionid')
                     AND w.transactionid=h.transactionid)
                 OR (w.locktype='tuple' AND w.database=h.database AND w.relation=h.relation
                     AND w.page=h.page AND w.tuple=h.tuple))""", (waiter, holder))
        if locks and not future.done():
            return locks
        time.sleep(.025)
    if future.done():
        raise AssertionError(f'waiter returned before holder finished: {future.result()}')
    raise AssertionError('no matching transaction or tuple wait')


def exercise(s, db, table):
    initial = [(1,1,0), (2,2,0), (11,11,0)]
    s.check(table + ' initial rows', s.rows(table), initial)
    # Both leaves start at row_id 0. Private rows also have row_id 0,
    # but have different non-zero local tokens. Each row must be hit once.
    s.q('BEGIN')
    try:
        s.q(f'INSERT INTO {table} VALUES(3,3,0),(4,4,0)')
        for amount in (1, 2):
            rows = s.q(f'UPDATE {table} SET val=val+1 RETURNING shard,id,val')
            s.check(f'{table} mixed identities {amount}', sorted(rows),
                    [(i,i,amount) for i in (1,2,3,4,11)])
    finally:
        s.q('ROLLBACK')
    s.check(table + ' private changes rolled back', s.rows(table), initial)
    with closing(connect(db)) as a, closing(connect(db)) as b, ThreadPoolExecutor(1) as pool:
        holder, waiter = [run(c, 'SELECT pg_backend_pid()')[0][0] for c in (a, b)]
        for conn in (a, b):
            run(conn, 'SET statement_timeout=30000; SET enable_vector_engine=off')

        def contend(label, first, second, expected, final, rollback=False, expect_movement_conflict=False):
            name = table + ' ' + label
            statement = second.format(table) + ' RETURNING shard,id,val'
            run(a, 'BEGIN')
            try:
                s.q(first.format(table), a)
                pending = pool.submit(s.q, statement, b)
                s.result['waits'][name] = observe_wait(s.conn, holder, waiter, pending)
                run(a, 'ROLLBACK' if rollback else 'COMMIT')
            except BaseException:
                if not a.closed:
                    run(a, 'ROLLBACK')
                raise
            if expect_movement_conflict:
                # A missing partition row could have moved to another leaf.
                # The parent requires a new snapshot before it may skip the row.
                try:
                    pending.result(timeout=35)
                except psycopg2.Error as exc:
                    s.check(name + ' movement conflict', exc.pgcode, '40000')
                else:
                    raise AssertionError(name + ' did not reject a missing partition row')
                returned = s.q(statement, b)
            else:
                returned = pending.result(timeout=35)
            s.check(name + ' returning', sorted(returned), expected)
            s.check(name + ' committed rows', s.rows(table), final)

        # The first two targets start in one Parquet leaf. The third starts in Delta.
        pair = [(1,1,1002), (2,2,1003)]
        contend('two file rows', 'UPDATE {} SET val=1000+shard WHERE shard<10',
                'UPDATE {} SET val=val+1 WHERE shard<10', pair, pair + [(11,11,0)])
        contend('update predicate lost', 'UPDATE {} SET val=5 WHERE shard=11',
                'UPDATE {} SET val=100 WHERE shard=11 AND val=0', [], pair + [(11,11,5)])
        contend('delete predicate lost', 'UPDATE {} SET val=7 WHERE shard=11',
                'DELETE FROM {} WHERE shard=11 AND val=5', [], pair + [(11,11,7)])
        contend('holder rollback', 'DELETE FROM {} WHERE shard=11',
                'UPDATE {} SET val=val+1 WHERE shard=11', [(11,11,8)], pair + [(11,11,8)], rollback=True)
        contend('delete latest', 'UPDATE {} SET val=9 WHERE shard=11',
                'DELETE FROM {} WHERE shard=11', [(11,11,9)], pair)
        contend('already deleted', 'DELETE FROM {} WHERE shard=1',
                'UPDATE {} SET val=val+1 WHERE shard=1', [], [(2,2,1003)],
                expect_movement_conflict=(table == 'parent'))
        if table == 'regular_lake':
            # First source candidate no longer qualifies after the wait.
            # It must not prevent the second candidate from updating the row.
            contend('rejected candidate', 'UPDATE {} SET val=1015 WHERE shard=2',
                    'UPDATE {} t SET val=s.n FROM (SELECT 1010 n UNION ALL SELECT 1020 ORDER BY 1) s '
                    'WHERE t.shard=2 AND s.n>t.val', [(2,2,1020)], [(2,2,1020)])


def check_files(s):
    s.lake('file_rows', PARTITION_SHAPE)
    for shard in range(4):
        s.q(f'INSERT INTO file_rows SELECT {shard},i,0 FROM generate_series(0,5) i')
        s.q("SELECT og_lake.flush('file_rows'::regclass)")
    s.check('four files', s.q("SELECT count(*) FROM lake_meta.ducklake_data_file f "
                              "JOIN lake_meta.ducklake_table t USING(table_id) "
                              "WHERE t.table_name='file_rows' AND f.end_snapshot IS NULL"), [(4,)])
    s.check('non-contiguous delete positions', s.q('DELETE FROM file_rows WHERE id%2=0'), 'DELETE 12')
    expected = [(shard,i,1) for shard in range(4) for i in (1,3,5)]
    s.check('first, middle and last files',
            sorted(s.q('UPDATE file_rows SET val=val+1 RETURNING shard,id,val')), expected)
    s.check('deleted rows stay invisible', s.rows('file_rows'), expected)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if not os.environ.get('PGHOST', '').startswith('/') or not args.work.is_dir() or args.output.exists():
        parser.error('use a local socket, a private work directory and a fresh output file')
    s = Suite(args)
    s.result.update(status='fail', waits={}, epq_script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        s.lake('regular_lake', PARTITION_SHAPE)
        s.q('INSERT INTO regular_lake VALUES(1,1,0),(2,2,0)')
        s.q("SELECT og_lake.flush('regular_lake'::regclass)")
        s.q('INSERT INTO regular_lake VALUES(11,11,0)')
        exercise(s, s.db, 'regular_lake')
        check_files(s)
        with s.partition_fixture(two_file_rows=True) as db:
            exercise(s, db, 'parent')
        s.conn.close()
        s.log.close()
        run(s.admin, f'DROP DATABASE {db}')
        run(s.admin, f'DROP DATABASE {s.db}')
        run(s.admin, f'DROP ROLE {s.owner}')
        shutil.rmtree(s.root)
        s.result['status'] = 'pass'
    except Exception as error:
        s.result['error'] = str(error)
        raise
    finally:
        s.conn.close()
        s.admin.close()
        s.log.close()
        with args.output.open('x') as output:
            json.dump(s.result, output, indent=2, default=str)
        print(s.result['status'], len(s.result['waits']), 'waits,', len(s.result['checks']), 'checks', flush=True)


if __name__ == '__main__':
    main()
