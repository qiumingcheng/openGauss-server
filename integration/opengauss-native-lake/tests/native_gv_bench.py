#!/usr/bin/env python3
"""Compare native Delta and registered GV hosts on the same SQL 0.75 server.

Use a private local socket and a fresh output file. Each run creates a new
database. Supply --snapshot for the second run, after both layouts flush.
The baseline inline limit is raised to keep both initial loads in Delta.
No business indexes. Verify each committed state against a reference heap.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import time

from native_merge_sync import SHAPE, Suite, run


TABLE = {'native': 'original_host', 'gv': 'registered_host'}
CHECKSUM = ('SELECT count(*), sum(id)::bigint, sum(flag)::bigint, '
            'sum(length(txt))::bigint, sum(id::bigint*flag)::bigint FROM {}')


def stamp(data, output):
    temporary = output.with_name(output.name + '.part')
    temporary.write_text(json.dumps(data, indent=2, default=str) + '\n')
    temporary.replace(output)


def timed(conn, sql, measurement, write=False):
    measurement['sql'] = sql
    start = time.perf_counter()
    try:
        if write:
            run(conn, 'BEGIN')
        before = time.perf_counter()
        result = run(conn, sql)
        after = time.perf_counter()
        if write:
            run(conn, 'COMMIT')
        end = time.perf_counter()
    except Exception:
        if write and not conn.closed:
            run(conn, 'ROLLBACK')
        raise
    measurement.update(result=result, statement_ms=(after-before)*1000, total_ms=(end-start)*1000)
    if write:
        measurement.update(begin_ms=(before-start)*1000, commit_ms=(end-after)*1000)
    return result


def benchmark(s, args):
    n, k = args.rows, args.changes
    mid = n//2 + 1
    order = ['gv', 'native'] if args.gv_first else ['native', 'gv']
    results = s.result['measurements'] = {}
    s.result.update(bench_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                    rows=n, changes=k, repeats=args.repeats, snapshot=args.snapshot,
                    order=order, native_inline_limit=n+1, units='milliseconds',
                    write_scope='BEGIN + statement + COMMIT, each operation once per table',
                    read_scope='one untimed warmup then alternating table order on the same connection')
    q = s.q
    q('CREATE EXTENSION IF NOT EXISTS og_lake_gv')
    s.result['settings'] = dict(q("SELECT name, setting FROM pg_settings WHERE name IN "
                                   "('query_dop','synchronous_commit','statement_timeout','transaction_isolation')"))
    q('CREATE TABLE reference_rows ' + SHAPE)
    q(f"INSERT INTO reference_rows SELECT i, ('p'||i::text)::text, i%97 FROM generate_series(1,{n}) i")
    q('ANALYZE reference_rows')
    for tag in order:
        name = TABLE[tag]
        mode = 'gv' if tag == 'gv' else 'create'
        q(f"CREATE FOREIGN TABLE public.{name} {SHAPE} SERVER lake_srv "
          f"OPTIONS(binding_mode '{mode}', lake_schema 'main')")
        if tag == 'gv':
            q(f"SELECT lake_catalog.register_table('{name}'::regclass)")
        else:
            q(f"SELECT og_lake.set_option('{name}'::regclass,'data_inlining_row_limit','{n+1}')")
        q(f'SELECT count(*) FROM {name}')

    def checkpoint():
        stamp(s.result, args.output)

    def verify(label):
        expected = q(CHECKSUM.format('reference_rows'))
        for tag in order:
            name = TABLE[tag]
            s.check(f'{label} {tag} checksums', q(CHECKSUM.format(name)), expected)
            diff = q(f'SELECT count(*) FROM ((SELECT * FROM {name} EXCEPT ALL SELECT * FROM reference_rows)'
                     f' UNION ALL (SELECT * FROM reference_rows EXCEPT ALL SELECT * FROM {name})) d')
            s.check(f'{label} {tag} multiset differences', diff, [(0,)])
        checkpoint()

    def writes(label, sql, affected):
        by_table = results[label] = {}
        for tag in order:
            record = by_table[tag] = {}
            status = timed(s.conn, sql.format(TABLE[tag]), record, write=True)
            s.check(f'{label} {tag} affected count', int(status.split()[-1]), affected)
            checkpoint()
        if label != 'insert':
            q(sql.format('reference_rows'))
        verify(label)

    def reads(label, sql):
        expected = q(sql.format('reference_rows'))
        by_table = results[label] = {}
        for tag in order:
            statement = sql.format(TABLE[tag])
            by_table[tag] = dict(samples=[], plan=q('EXPLAIN ' + statement))
            s.check(f'{label} {tag} warmup', q(statement), expected)
        for i in range(args.repeats):
            for tag in (order if i % 2 == 0 else reversed(order)):
                record = {}
                by_table[tag]['samples'].append(record)
                result = timed(s.conn, sql.format(TABLE[tag]), record)
                s.check(f'{label} {tag} trial {i+1}', result, expected)
        for values in by_table.values():
            values['median_ms'] = statistics.median(r['total_ms'] for r in values['samples'])
        checkpoint()

    writes('insert', 'INSERT INTO {} SELECT * FROM reference_rows ORDER BY id', n)
    s.check('native starts in Delta', q("SELECT count(*) FROM lake_meta.ducklake_data_file f "
            "JOIN lake_meta.ducklake_table t USING(table_id) WHERE f.end_snapshot IS NULL "
            "AND t.table_name='original_host'"), [(0,)])
    s.check('GV starts in Delta', q('SELECT count(*) FROM registered_host_dt1'), [(n,)])
    if args.snapshot:
        flush = results['flush'] = {}
        steps = {
            'native': [('og_lake.flush', 'original_host')],
            'gv': [('lake_catalog.freeze', 'registered_host'), ('lake_catalog.compact', 'registered_host'),
                   ('og_lake.flush', 'registered_host_snap2'), ('lake_catalog.publish', 'registered_host')]
        }
        for tag in order:
            detail = flush[tag] = dict(steps=[])
            for function, table in steps[tag]:
                record = {}
                detail['steps'].append(record)
                timed(s.conn, f"SELECT {function}('{table}'::regclass)", record)
            detail['total_ms'] = sum(record['total_ms'] for record in detail['steps'])
            checkpoint()
        s.check('native snapshot rows', q("SELECT sum(f.record_count)::bigint FROM lake_meta.ducklake_data_file f "
                "JOIN lake_meta.ducklake_table t USING(table_id) WHERE f.end_snapshot IS NULL "
                "AND t.table_name='original_host'"), [(n,)])
        s.check('GV snapshot rows', q("SELECT sum(record_count)::bigint FROM lake_catalog.datafile "
                "WHERE table_name='public/registered_host'"), [(n,)])
        verify('flushed')
    point = 'SELECT id,txt,flag FROM {} WHERE id=' + str(mid)
    reads('full', CHECKSUM)
    reads('point', point)
    writes('update', "UPDATE {} SET flag=flag+1000,txt=txt||'-new' WHERE id BETWEEN " +
           f'{mid} AND {mid+k-1}', k)
    writes('delete', 'DELETE FROM {} WHERE id>' + str(n-k), k)
    reads('full_after', CHECKSUM)
    reads('point_after', point)
    for op, pair in results.items():
        metric = 'median_ms' if 'median_ms' in pair['gv'] else 'total_ms'
        pair['gv_over_native'] = pair['gv'][metric] / pair['native'][metric]
        print(op, metric, {key: round(pair[key][metric], 3) for key in order},
              'ratio', round(pair['gv_over_native'], 3), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=10000)
    parser.add_argument('--changes', type=int, default=100)
    parser.add_argument('--repeats', type=int, default=5)
    parser.add_argument('--gv-first', action='store_true')
    parser.add_argument('--snapshot', action='store_true')
    args = parser.parse_args()
    if args.rows < 4 * args.changes or args.changes < 1 or args.repeats < 1:
        parser.error('need rows >= 4*changes, positive changes and positive repeats')
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error('provide a fresh output filename in an existing directory')
    if not args.work.is_dir() or not os.environ.get('PGHOST', '').startswith('/'):
        parser.error('use a local socket and an existing private work directory')
    s = Suite(args)
    s.result['status'] = 'incomplete'
    try:
        benchmark(s, args)
        s.result['status'] = 'pass'
    except Exception as exc:
        s.result.update(status='fail', error=str(exc))
        raise
    finally:
        stamp(s.result, args.output)
        s.conn.close()
        s.admin.close()
        s.log.close()
        print(s.result['status'], len(s.result['checks']), 'checks', args.output, flush=True)


if __name__ == '__main__':
    main()
