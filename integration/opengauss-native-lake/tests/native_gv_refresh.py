#!/usr/bin/env python3
"""Measure four GV refreshes and verify each generation against a heap.

Use an isolated SQL 0.75 instance, a local socket and a fresh output path.
The test retains its database, files and SQL log for inspection. Timings
cover committed maintenance calls only, excluding validation and retries.
"""
import argparse
import hashlib
import os
from pathlib import Path

from native_gv_bench import stamp, timed
from native_gv_layout import GvSuite


HOST = 'gv_refresh'
FREEZE = "SELECT lake_catalog.freeze('gv_refresh'::regclass)"
COMPACT = "SELECT lake_catalog.compact('gv_refresh'::regclass)"
PUBLISH = "SELECT lake_catalog.publish('gv_refresh'::regclass)"


class RefreshSuite(GvSuite):
    def compare(self, label, actual, expected):
        # Both directions and ALL catch missing, stale and duplicate rows.
        diff = self.q(f'SELECT count(*) FROM (({actual} EXCEPT ALL {expected}) '
                      f'UNION ALL ({expected} EXCEPT ALL {actual})) d')
        self.check(label, diff, [(0,)])

    def live(self, label):
        self.compare(label, 'SELECT * FROM gv_refresh', 'SELECT id,txt,flag FROM ref_rows')

    def snapshot(self, generation, label):
        self.compare(f'{label} snapshot {generation} including row_id',
                     f'SELECT * FROM gv_refresh_snap{generation}',
                     f'SELECT * FROM ref_snap{generation}')

    def rollback_step(self, sql):
        self.q('BEGIN')
        try:
            return self.q(sql)
        finally:
            self.q('ROLLBACK')

    def change(self, sql):
        self.check(sql, self.q(sql.format(HOST)), self.q(sql.format('ref_rows')))

    def refresh(self, generation, label):
        q = self.q
        candidate = f'gv_refresh_snap{generation}'
        q(f'CREATE TABLE ref_snap{generation} AS SELECT * FROM ref_rows')
        count = q('SELECT count(*) FROM ref_rows')[0][0]
        record = self.result['measurements'][label] = dict(generation=generation, rows=count, steps={})

        def step(name, sql):
            sample = record['steps'][name] = {}
            return timed(self.conn, sql, sample)

        step('freeze', FREEZE)
        self.binding(HOST, generation, True)
        if label == 'mixed':
            # Change a frozen replacement, delete an untouched snapshot row
            # and add two identical payloads. None belongs in this candidate.
            self.change("UPDATE {} SET txt='active',flag=42 WHERE id=2")
            self.change('DELETE FROM {} WHERE id=4')
            q("INSERT INTO gv_refresh VALUES (-2,NULL,0),(-2,NULL,0)")
            q(f"INSERT INTO ref_rows VALUES (-2,NULL,0,{self.args.rows+2}),(-2,NULL,0,{self.args.rows+3})")
            self.live('mixed after freeze')
            # Force a top-level failure after compact has returned. An
            # explicit BEGIN would use the journalled fallback instead.
            files = set(self.root.rglob('*.parquet'))
            self.reject('abort after staging the complete file',
                        f"SELECT 1 / (lake_catalog.compact('gv_refresh'::regclass) - {count})", '22012')
            self.check('abort removed all provisional Parquet files',
                       set(self.root.rglob('*.parquet')) == files, True)
            self.phase(HOST, generation, 'running', 'freeze')
            self.check('aborted compact leaves no rows', q(f'SELECT count(*) FROM {candidate}'), [(0,)])
            self.check('aborted compact leaves no live files',
                       q(f"SELECT count(*) FROM og_lake.list_files('{candidate}'::regclass)"), [(0,)])

        self.check(f'{label} compact count', step('compact', COMPACT), [(count,)])
        self.check(f'{label} persisted progress and frozen delta', q(f"""
            SELECT (stage_detail->>'rows')::bigint, delta_rows=(SELECT count(*) FROM {HOST}_dt{generation-1})
              FROM lake_catalog.flush_state WHERE namespace='public' AND table_name='{HOST}' AND stage='compact'
            """), [(count, True)])
        if self.args.explicit_flush:
            step('flush', f"SELECT og_lake.flush('{candidate}'::regclass)")
        else:
            invoked = step('flush', f"SELECT lake_catalog.flush_candidate('{HOST}'::regclass)")
            record['native_flush_invoked'] = invoked[0][0]
        if label == 'mixed':
            self.snapshot(generation, 'before publish')
            self.change("UPDATE {} SET txt='late' WHERE id=5")
            self.check('aborted publish generation', self.rollback_step(PUBLISH), [(generation,)])
            self.binding(HOST, generation, True)
            self.phase(HOST, generation, 'running', 'compact')
            self.live('after aborted publish')

        self.check(f'{label} publish generation', step('publish', PUBLISH), [(generation,)])
        record['total_ms'] = sum(s['total_ms'] for s in record['steps'].values())
        self.binding(HOST, generation, False)
        self.phase(HOST, generation, 'idle', 'publish')
        self.live(f'{label} after publish')
        self.snapshot(generation, label)
        self.check(f'{label} active range coverage', q(f"""
            SELECT sum(row_upper-first_row_id)::bigint, min(begin_snapshot), max(begin_snapshot)
              FROM lake_catalog._row_range_facts
             WHERE ns='public' AND table_name='{HOST}' AND end_snapshot IS NULL"""),
                   [(count, generation, generation)])
        stamp(self.result, self.args.output)
        print(label, round(record['total_ms'], 3), 'ms', flush=True)

    def exercise(self):
        q, n = self.q, self.args.rows
        # Deliberately omit both the mode and the registration call.
        q(f'CREATE FOREIGN TABLE public.{HOST} (id int, txt text, flag int) SERVER lake_srv')
        q('CREATE TABLE ref_rows (id int, txt text, flag int, row_id bigint PRIMARY KEY)')
        q(f"INSERT INTO ref_rows SELECT i, 'p'||i::text, i%97, i-1 FROM generate_series(1,{n}) i")
        q('INSERT INTO gv_refresh SELECT id,txt,flag FROM ref_rows ORDER BY id')
        self.refresh(2, 'initial')
        self.refresh(3, 'unchanged')

        # A sequence value survives rollback. Deleting the first and last
        # rows and leaving a gap prevents row numbers from passing as IDs.
        self.rollback_step("INSERT INTO gv_refresh VALUES (0,'aborted',0)")
        self.change("UPDATE {} SET txt='replaced',flag=NULL WHERE id IN (2, 3)")
        self.change(f'DELETE FROM {{}} WHERE id IN (1, 3, {n})')
        q("INSERT INTO gv_refresh VALUES (-1,'new',1)")
        q(f"INSERT INTO ref_rows VALUES (-1,'new',1,{n+1})")
        self.live('before mixed freeze')
        self.refresh(4, 'mixed')
        self.refresh(5, 'post_freeze')
        for generation in (2, 3, 4):
            self.snapshot(generation, 'historical')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--rows', type=int, default=10000)
    parser.add_argument('--explicit-flush', action='store_true', help='always invoke og_lake.flush on the candidate')
    args = parser.parse_args()
    if args.rows < 6:
        parser.error('need at least six initial rows')
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error('provide a fresh output filename in an existing directory')
    if not args.work.is_dir() or not os.environ.get('PGHOST', '').startswith('/'):
        parser.error('use a local socket and an existing private work directory')
    s = RefreshSuite(args)
    s.result.update(status='fail', measurements={}, rows=args.rows, units='milliseconds',
                    explicit_flush=args.explicit_flush,
                    refresh_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        s.exercise()
        s.result['status'] = 'pass'
    except Exception as error:
        s.result['error'] = str(error)
        raise
    finally:
        s.conn.close()
        s.admin.close()
        s.log.close()
        stamp(s.result, args.output)
        print(s.result['status'], len(s.result['checks']), 'checks', args.output, flush=True)


if __name__ == '__main__':
    main()
