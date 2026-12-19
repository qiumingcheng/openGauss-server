#!/usr/bin/env python3
"""Compare trigger and native writes on one isolated GV layout.

All DML measurements use the same committed data. Roll back after verifying
each result. A full trigger run can be expensive, so a timeout is recorded
separately from a completed timing. A timeout is never a performance result.
"""
import argparse
import json
import os
from pathlib import Path
import statistics
import time

import psycopg2

from native_gv_aligned import AlignedSuite
from native_gv_view import TURN_OFF, TURN_ON


class WriteComparison(AlignedSuite):
    def compare(self):
        q = self.q
        n = self.args.rows
        self.lake('paired')
        q(f"INSERT INTO paired SELECT i,i,'base' FROM generate_series(1,{n}) i")
        q('ANALYZE paired_dt1')
        q("SET track_functions='all'")
        summary = "SELECT count(*),coalesce(sum(amount),0)::bigint,count(DISTINCT id) FROM paired"
        total = n*(n+1)//2
        baseline = [(n,total,n)]
        self.check('seed', q(summary), baseline)
        metrics = self.result['measurements'] = []
        for k in (1, self.args.hits, n):
            small = k < n
            clause = f' WHERE id<={k}' if small else ''
            commands = [
                ('insert', f"INSERT INTO paired SELECT i,i,'extra' FROM generate_series({n+1},{n+k}) i",
                 f'INSERT 0 {k}', [(n+k,total+n*k+k*(k+1)//2,n+k)]),
                ('update', 'UPDATE paired SET amount=amount+1' + clause,
                 f'UPDATE {k}', [(n,total+k,n)]),
                ('delete', 'DELETE FROM paired' + clause,
                 f'DELETE {k}', [(n-k,total-k*(k+1)//2,n-k)])]
            for op, sql, expected, counts in commands:
                for native in (True, False):
                    q(TURN_ON if native else TURN_OFF)
                    self.check('path ' + op, 'Lake View Write: Native' in self.plan(sql), native)
                samples = {'native': [], 'trigger': []}
                for trial in range(self.args.repeats if small else 1):
                    # Alternate order to limit cache bias. The query, hit count,
                    # and initial committed rows are identical in both paths.
                    for native in ((True, False) if trial % 2 == 0 else (False, True)):
                        label = 'native' if native else 'trigger'
                        q(TURN_ON if native else TURN_OFF)
                        q('BEGIN')
                        try:
                            self.measure(sql, label, op, k, metrics, samples, expected, summary, counts)
                        finally:
                            q('ROLLBACK')
                        self.check('baseline restored', q(summary), baseline)
                for label, times in samples.items():
                    if times:
                        self.result.setdefault('medians_ms', {})[f'{op}-{k}-{label}'] = statistics.median(times)
                self.args.output.write_text(json.dumps(self.result, indent=2, default=str) + '\n')

    def measure(self, sql, label, op, k, metrics, samples, expected, summary, counts):
        q = self.q
        timed = label == 'trigger' and k == self.args.rows
        if timed:
            q(f'SET LOCAL statement_timeout={self.args.timeout_ms}')
        calls = self.calls('paired')
        item = dict(operation=op, hits=k, path=label)
        start = time.perf_counter()
        try:
            actual = q(sql)
        except psycopg2.Error as exc:
            elapsed = (time.perf_counter() - start)*1000
            if not timed or exc.pgcode != '57014' or elapsed < self.args.timeout_ms * 0.95:
                raise
            item.update(status='timeout', elapsed_ms=elapsed, error=str(exc))
        else:
            elapsed = (time.perf_counter() - start)*1000
            item.update(status='complete', elapsed_ms=elapsed)
            self.check('command tag', actual, expected)
            self.check('trigger calls', self.calls('paired')-calls, k if label == 'trigger' else 0)
            self.check('visible rows and values', q(summary), counts)
            samples[label].append(elapsed)
        metrics.append(item)
        print(op, k, label, item['status'], round(elapsed, 2), 'ms', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--rows', type=int, default=300000)
    parser.add_argument('--hits', type=int, default=10)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--timeout-ms', type=int, default=30000)
    parser.add_argument('--layout', choices=['gv', 'gv_no_dt_index'], default='gv')
    args = parser.parse_args()
    if not os.environ.get('PGHOST', '').startswith('/') or not args.work.is_dir() or args.output.exists():
        parser.error('use a local socket, a private work directory and a fresh output file')
    if not (1 < args.hits < args.rows) or args.repeats < 1 or args.timeout_ms < 1:
        parser.error('require 1 < hits < rows and positive repeats and timeout')
    suite = WriteComparison(args)
    suite.result.update(status='fail', rows=args.rows, layout=args.layout, timeout_ms=args.timeout_ms)
    try:
        suite.q('CREATE EXTENSION og_lake_gv_view')
        suite.compare()
        suite.result['status'] = 'pass'
        suite.result['timeouts'] = sum(m['status'] == 'timeout' for m in suite.result['measurements'])
    except Exception as exc:
        suite.result['error'] = str(exc)
        raise
    finally:
        suite.conn.close()
        suite.admin.close()
        suite.log.close()
        args.output.write_text(json.dumps(suite.result, indent=2, default=str) + '\n')
        print(suite.result['status'], len(suite.result['checks']), 'checks,',
              suite.result.get('timeouts', 0), 'timeouts', flush=True)


if __name__ == '__main__':
    main()
