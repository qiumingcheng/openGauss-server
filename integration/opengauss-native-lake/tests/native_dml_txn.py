#!/usr/bin/env python3
"""Native lake transaction regression on a disposable local instance.

Use the environment described in native_merge_sync.py. Add --spill to stage
12 MiB of text across a savepoint, above the 8 MiB resident payload budget.
Run --pin-limit only on an idle disposable instance. It uses all reader pins.
"""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil

import psycopg2

from native_merge_sync import Suite, connect, run


def exercise(s, reader):
    q = s.q
    rows = 'SELECT id,val FROM records ORDER BY id,val'

    def snapshot():
        return q('SELECT max(snapshot_id) FROM lake_meta.ducklake_snapshot', reader)[0][0]

    def history(version):
        return q(f"SELECT * FROM og_lake.time_travel('records'::regclass,{version}::bigint) "
                 "AS t(id int,val int) ORDER BY id,val", reader)

    s.lake('records', '(id int,val int)')
    q('INSERT INTO records VALUES (1,10),(2,20)')
    q("SELECT og_lake.flush('records'::regclass)")
    q('INSERT INTO records VALUES (3,30)')
    initial = [(1, 10), (2, 20), (3, 30)]
    before = snapshot()
    s.check('initial file and Delta rows', q(rows, reader), initial)

    q('BEGIN')
    q('UPDATE records SET val=val+1 WHERE id IN (1,3)')
    q('INSERT INTO records VALUES (4,40)')
    parent = [(1, 11), (2, 20), (3, 31), (4, 40)]
    s.check('writer sees parent versions', q(rows), parent)
    q('SAVEPOINT child')
    q('DELETE FROM records WHERE id IN (2,4)')
    q('UPDATE records SET val=val+100 WHERE id=1')
    q('INSERT INTO records VALUES (5,50)')
    child = [(1, 111), (3, 31), (5, 50)]
    s.check('child changes file and private rows', q(rows), child)
    q('SAVEPOINT nested')
    q('DELETE FROM records WHERE id=1')
    q('UPDATE records SET val=val+10 WHERE id=3')
    s.check('nested changes visible to writer', q(rows), [(3, 41), (5, 50)])
    q('ROLLBACK TO nested')
    s.check('nested rollback restores child', q(rows), child)
    q('UPDATE records SET val=55 WHERE id=5')
    q('RELEASE SAVEPOINT nested')
    s.check('released grandchild visible in child', q(rows), [(1, 111), (3, 31), (5, 55)])
    s.check('reader sees no private versions', q(rows, reader), initial)
    s.check('release publishes no snapshot', snapshot(), before)
    q('ROLLBACK TO child')
    q('RELEASE SAVEPOINT child')
    s.check('child rollback also undoes released grandchild', q(rows), parent)

    q('SAVEPOINT keep_changes')
    s.check('delete restored file row', q('DELETE FROM records WHERE id=2 RETURNING id,val'), [(2, 20)])
    q('UPDATE records SET val=val+1 WHERE id IN (1,3,4)')
    q('RELEASE SAVEPOINT keep_changes')
    final = [(1, 12), (3, 32), (4, 41)]
    s.check('writer sees surviving versions', q(rows), final)
    s.check('reader still sees original rows', q(rows, reader), initial)
    q('COMMIT')
    after = snapshot()
    s.check('one snapshot for all surviving changes',
            q(f'SELECT count(*) FROM lake_meta.ducklake_snapshot WHERE snapshot_id>{before}', reader), [(1,)])
    s.check('committed rows visible to reader', q(rows, reader), final)
    s.check('historical rows before commit', history(before), initial)
    s.check('historical rows after commit', history(after), final)

    q('BEGIN')
    q('UPDATE records SET val=0')
    q('SAVEPOINT to_release')
    q('DELETE FROM records WHERE id=3')
    q('INSERT INTO records VALUES (6,60)')
    q('RELEASE SAVEPOINT to_release')
    s.check('released changes before top-level rollback', q(rows), [(1, 0), (4, 0), (6, 60)])
    s.check('reader isolated across release', q(rows, reader), final)
    q('ROLLBACK')
    s.check('writer restored after rollback', q(rows), final)
    s.check('reader unchanged after rollback', q(rows, reader), final)
    s.check('no snapshot on rollback', snapshot(), after)
    q("SELECT og_lake.flush('records'::regclass)")
    s.check('post-flush current rows', q(rows, reader), final)
    s.check('post-flush original history', history(before), initial)
    s.check('post-flush committed history', history(after), final)


def exercise_spill(s, reader):
    s.lake('payloads', '(id int,body text)')
    q = s.q
    def insert(lo, hi, tag):
        q(f"INSERT INTO payloads SELECT i, repeat('{tag}',24576) FROM generate_series({lo},{hi}) i")

    def verify(label, count, tag, conn=None):
        s.check(label, q("SELECT count(*),count(DISTINCT id),sum(octet_length(body)),"
                         "sum(CASE WHEN body=repeat(CASE WHEN id<=128 THEN 'p' "
                         f"ELSE '{tag}' END,24576) THEN 1 ELSE 0 END) FROM payloads", conn),
                [(count, count, count * 24576, count)])

    q('BEGIN')
    insert(1, 128, 'p')
    q('SAVEPOINT discard_payloads')
    insert(129, 512, 'x')
    verify('read staged large payloads', 512, 'x')
    q('ROLLBACK TO discard_payloads')
    verify('discard child payloads', 128, 'x')
    insert(129, 512, 'y')
    q('RELEASE SAVEPOINT discard_payloads')
    verify('reuse keys with replacement payloads', 512, 'y')
    s.check('reader sees no staged payloads', q('SELECT count(*) FROM payloads', reader), [(0,)])
    q('COMMIT')
    verify('only surviving payloads published', 512, 'y', reader)


def exercise_cursors(s, pin_limit):
    q = s.q
    s.lake('docs', '(id int,val int)')
    q('INSERT INTO docs VALUES (1,10),(2,20)')
    q('BEGIN')
    q('UPDATE docs SET val=11 WHERE id=1')
    q('INSERT INTO docs VALUES (3,30),(4,40)')
    q('DECLARE keep NO SCROLL CURSOR FOR SELECT * FROM docs')
    first = q('FETCH 1 FROM keep')
    q('SAVEPOINT later')
    q('UPDATE docs SET val=77 WHERE id=3')
    q('ROLLBACK TO later')
    q('RELEASE SAVEPOINT later')
    s.check('parent cursor survives rollback', sorted(first + q('FETCH ALL FROM keep')),
            [(1, 11), (2, 20), (3, 30), (4, 40)])
    q('CLOSE keep')
    if pin_limit:
        # One catalog pin plus 255 statement views fill this instance.
        for i in range(256):
            q('SAVEPOINT pin_test')
            try:
                q(f'DECLARE cur_{i} NO SCROLL CURSOR FOR SELECT * FROM docs')
                q(f'FETCH 1 FROM cur_{i}')
            except psycopg2.Error as exc:
                s.check('reader pin limit', (i, exc.pgcode, 'snapshot pin registry' in str(exc)),
                        (255, '54000', True), 'expected rejection')
                q('ROLLBACK TO pin_test')
                q('RELEASE SAVEPOINT pin_test')
                q('CLOSE cur_0')
                s.check('reused pin after rollback', q('SELECT count(*) FROM docs'), [(4,)])
                break
            q('RELEASE SAVEPOINT pin_test')
        else:
            raise AssertionError('expected reader pin limit')
    q('ROLLBACK')
    s.check('connection usable after cursor cleanup', q('SELECT count(*) FROM docs'), [(2,)])


def exercise_upgrade(s):
    """Changing from version keys to row keys must not make two copies visible."""
    db = 'txn_upgrade_' + s.token
    run(s.admin, 'CREATE DATABASE ' + db)
    with closing(connect(db)) as writer, closing(connect(db)) as upgrader:
        s.conn = writer
        s.setup('0.16', 'old')
        s.lake('records')
        s.q("INSERT INTO records VALUES (1,'old',1)")
        s.q('BEGIN')
        s.check('read before upgrade', s.rows('records'), [(1, 'old', 1)])
        s.q('SAVEPOINT old_mode')
        s.q('UPDATE records SET flag=2 WHERE id=1')
        s.check('private value before upgrade', s.rows('records'), [(1, 'old', 2)])
        s.q("ALTER EXTENSION og_lake UPDATE TO '0.17'", upgrader)
        s.reject('cannot mix origin key modes', 'SELECT * FROM records', '40001')
        s.q('ROLLBACK TO old_mode')
        s.check('old key removed on rollback', s.rows('records'), [(1, 'old', 1)])
        s.q('UPDATE records SET flag=3 WHERE id=1')
        s.q('COMMIT')
        s.check('single version after retry', s.q('SELECT * FROM records', upgrader), [(1, 'old', 3)])
    run(s.admin, 'DROP DATABASE ' + db)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--spill', action='store_true')
    parser.add_argument('--pin-limit', action='store_true', help='exclusively use an idle disposable instance')
    args = parser.parse_args()
    if not os.environ.get('PGHOST', '').startswith('/') or not args.work.is_dir() or args.output.exists():
        parser.error('use a local socket, a private work directory and a fresh output file')
    s = Suite(args)
    s.result.update(status='fail', spill=args.spill, pin_limit=args.pin_limit,
                    txn_script=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        with closing(connect(s.db)) as reader:
            exercise(s, reader)
            if args.spill:
                exercise_spill(s, reader)
        exercise_cursors(s, args.pin_limit)
        s.conn.close()
        exercise_upgrade(s)
        s.log.close()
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
        print(s.result['status'], len(s.result['checks']), 'checks', flush=True)


if __name__ == '__main__':
    main()
