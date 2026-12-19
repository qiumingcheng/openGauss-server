#!/usr/bin/env python3
"""Compare first and warm flushes in one isolated database and session.

The first pair is a recorded warmup, followed by --repeats measured pairs.
Each pair uses two fresh tables with the same data. Only maintenance calls
are timed. Setup, loading, and post-publication checks are excluded.
"""
import argparse
import hashlib
import os
from pathlib import Path
from statistics import median

from native_gv_bench import stamp, timed
from native_gv_default import DefaultSuite
from native_merge_sync import SHAPE


def one_pair(s, index):
    q, n = s.q, s.args.rows
    order = ['native', 'gv'] if index % 2 == 0 else ['gv', 'native']
    sample = dict(index=index, order=order, warmup=index == 0)
    names = {tag: f'flush_{tag}_{index}' for tag in order}
    for tag in order:
        name = names[tag]
        options = " OPTIONS(binding_mode 'create',lake_schema 'main')" if tag == 'native' else ''
        s.create(name, options)
        if tag == 'native':
            q(f"SELECT og_lake.set_option('{name}'::regclass,'data_inlining_row_limit','{n+1}')")
        status = q(f'INSERT INTO {name} SELECT * FROM reference_rows ORDER BY id')
        s.check(f'{name} loaded', int(status.split()[-1]), n)

    native, gv = names['native'], names['gv']
    native_files = f"""SELECT coalesce(sum(f.record_count),0)::bigint
        FROM lake_meta.ducklake_data_file f JOIN lake_meta.ducklake_table t USING(table_id)
        WHERE f.end_snapshot IS NULL AND t.table_name='{native}'"""
    s.check(f'{native} starts inline', q(native_files), [(0,)])
    s.check(f'{gv} starts in delta', q(f'SELECT count(*) FROM {gv}_dt1'), [(n,)])

    commands = {
        'native': [('flush', 'og_lake.flush', native)],
        'gv': [('freeze', 'lake_catalog.freeze', gv), ('compact', 'lake_catalog.compact', gv),
               (('flush', 'og_lake.flush', gv + '_snap2') if s.args.explicit_flush else
                ('flush', 'lake_catalog.flush_candidate', gv)), ('publish', 'lake_catalog.publish', gv)]
    }
    for tag in order:
        timings = sample[tag] = {}
        for step, function, relation in commands[tag]:
            record = {}
            result = timed(s.conn, f"SELECT {function}('{relation}'::regclass)", record)
            timings[step] = record['total_ms']
            if function == 'lake_catalog.flush_candidate':
                sample['native_flush_invoked'] = result[0][0]
            if step in ('compact', 'publish'):
                s.check(f'{gv} {step}', result, [(n if step == 'compact' else 2,)])
        timings['total'] = sum(timings.values())

    s.check(f'{native} file rows', q(native_files), [(n,)])
    s.check(f'{gv} current published file rows', q(f"""
        SELECT sum(f.record_count)::bigint FROM lake_catalog.datafile f
          JOIN lake_catalog.table_info t ON f.table_uuid=t.table_uuid AND f.snapshot_id=t.current_snapshot_id
         WHERE t.namespace='public' AND t.table_name='{gv}' AND t.current_snapshot_id=2"""), [(n,)])
    for name in names.values():
        diff = q(f'SELECT count(*) FROM ((SELECT * FROM {name} EXCEPT ALL SELECT * FROM reference_rows)'
                 f' UNION ALL (SELECT * FROM reference_rows EXCEPT ALL SELECT * FROM {name})) d')
        s.check(f'{name} published multiset differences', diff, [(0,)])
    return sample


def benchmark(s):
    args = s.args
    s.q('CREATE TABLE reference_rows ' + SHAPE)
    s.q(f"INSERT INTO reference_rows SELECT i,'p'||i::text,i%97 FROM generate_series(1,{args.rows}) i")
    s.q('ANALYZE reference_rows')
    samples = s.result['samples_ms'] = []
    for index in range(args.repeats + 1):
        sample = one_pair(s, index)
        samples.append(sample)
        print('warmup' if index == 0 else index, sample, flush=True)
        stamp(s.result, args.output)
    for key, group in [('warm_median_ms', samples[1:]), ('all_median_ms', samples)]:
        summary = s.result[key] = {
            tag: {step: median(pair[tag][step] for pair in group) for step in group[0][tag]}
            for tag in ('native', 'gv')}
        print(key, summary, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--rows', type=int, default=10000)
    parser.add_argument('--explicit-flush', action='store_true', help='always call og_lake.flush on the candidate')
    parser.add_argument('--repeats', type=int, default=7, help='pairs after one recorded warmup')
    args = parser.parse_args()
    if args.rows < 1 or args.repeats < 1:
        parser.error('need positive rows and repeats')
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error('provide a fresh output filename in an existing directory')
    if not args.work.is_dir() or not os.environ.get('PGHOST', '').startswith('/'):
        parser.error('use a local socket and an existing private work directory')
    s = DefaultSuite(args)
    s.result.update(status='fail', rows=args.rows, repeats=args.repeats, native_inline_limit=args.rows+1,
                    explicit_flush=args.explicit_flush,
                    bench_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
    try:
        benchmark(s)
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
