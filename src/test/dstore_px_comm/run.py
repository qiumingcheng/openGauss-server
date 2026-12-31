# SPDX-License-Identifier: MulanPSL-2.0
"""Run from run.sh against its two private instances. One session per endpoint per stream."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import ctypes as ct
import json
import os
from pathlib import Path
import threading
import time

from report import MODES, PAUSED, summary


class SqlError(RuntimeError):
    pass


def driver():
    pq = ct.CDLL(os.environ['GAUSSHOME'] + '/lib/libpq.so')
    ptr, num, text = ct.c_void_p, ct.c_int, ct.c_char_p
    for name, result, params in (
        ('PQconnectdb', ptr, [text]), ('PQstatus', num, [ptr]), ('PQfinish', None, [ptr]),
        ('PQexec', ptr, [ptr, text]), ('PQresultStatus', num, [ptr]), ('PQntuples', num, [ptr]),
        ('PQgetvalue', text, [ptr, num, num]), ('PQresultErrorField', text, [ptr, num]),
        ('PQclear', None, [ptr])
    ):
        function = getattr(pq, name)
        function.restype, function.argtypes = result, params
    return pq


class Session:
    def __init__(self, pq, port, resources):
        self.pq = pq
        self.db = pq.PQconnectdb(f'dbname=postgres port={port} connect_timeout=5'.encode())
        if not self.db:
            raise SqlError('connection_allocation')
        resources.callback(pq.PQfinish, self.db)
        if pq.PQstatus(self.db):
            raise SqlError('connection_failure')
        self.execute('set statement_timeout=18000; set enable_opfusion=off', query=False)

    def execute(self, sql, query=True):
        pq = self.pq
        result = pq.PQexec(self.db, sql.encode())
        if not result:
            raise SqlError('connection_lost')
        try:
            if pq.PQresultStatus(result) != (2 if query else 1):
                state = (pq.PQresultErrorField(result, ord('C')) or b'unknown').decode()
                category = {'57014': 'timeout_or_cancel', '53400': 'capacity', '55000': 'admission'}
                raise SqlError(category.get(state, 'sql') + '/' + state)
            if query:
                if pq.PQntuples(result) != 1:
                    raise SqlError('row_count')
                return list(map(int, pq.PQgetvalue(result, 0, 0).split()))
        finally:
            pq.PQclear(result)


def snapshot(db):
    result = db.execute("select public.px_bench_status()")
    if len(result) != 7:
        raise SqlError('bad_status')
    return result


def established(base):
    """Deduplicate the two local views of each loopback connection by
    retaining only the endpoint at the libcomm listener's port."""
    listeners = {base + shift for shift in (3, 4, 13, 14)}
    rows = []
    for line in Path('/proc/net/tcp').read_text().splitlines()[1:]:
        local, remote, state = line.split()[1:4]
        if state != '01' or not local.startswith('0100007F:') or not remote.startswith('0100007F:'):
            continue
        dst, src = int(local.split(':')[1], 16), int(remote.split(':')[1], 16)
        if dst in listeners:
            rows.append([dst, src])
    return sorted(rows)


def exchange(db, slot, qc, ident, mode, frame, n, gate):
    sql = f"select public.px_bench_exchange({qc},{ident},{(MODES + PAUSED).index(mode)},{frame},{n})"
    try:
        if gate is not None:
            gate.wait(5)
        start = time.monotonic_ns()
        values = db.execute(sql)
        elapsed = time.monotonic_ns() - start
        if mode in PAUSED:
            if values[:3] != [slot, ident, int(qc)] or len(values) != (10 if qc else 6):
                raise SqlError('paused_identity_or_count')
            keys = ('qc_bytes', 'qc_credit', 'start', 'pause_start', 'pause_end', 'end', 'closed') if qc else (
                'peer_bytes', 'peer_credit', 'full_at')
            return dict(zip(keys, values[3:]))
        count = 7 + n + (n if mode == 'data' else 0) if qc else 3
        if values[:3] != [slot, ident, int(qc)] or len(values) != count:
            raise SqlError('identity_or_count')
        if not qc:
            return {}
        connect, prepare, begin, end = values[3:7]
        if begin >= end or min(values[3:]) < 0:
            raise SqlError('clock')
        record = dict(sql=elapsed, connect=connect, prepare=prepare, start=begin, end=end, samples=values[7:7+n])
        if mode == 'data':
            record['received_ns'] = values[7+n:]
        return record
    except (SqlError, ValueError, threading.BrokenBarrierError) as exc:
        return {'error': str(exc) or 'coordinator_barrier'}


def batch(pool, dbs, ident, phase, qc, mode, frame, streams, n):
    other = 1 - qc
    before = [snapshot(dbs[i][-1]) for i in range(2)]
    if any(s[0] != i or any(s[3:]) for i, s in enumerate(before)):
        raise SqlError('unexpected_initial_slots')
    args = range(streams)

    def submit(slot, i, gate):
        # Exactly one paused stream. The rest use the unchanged DATA
        # probe and return per-frame arrival timestamps from the same QC.
        kind = 'data' if i and mode in PAUSED else mode
        frames = {'pause_cancel': 4, 'pause_resume': 8}.get(kind, n)
        return pool.submit(exchange, dbs[slot][i], slot, slot == qc, ident+i, kind, frame, frames, gate)

    accept = [submit(other, i, None) for i in args]
    # All remote backends must have called Register() first. No fixed sleep
    # and no automatic workers that could capture one of these test streams.
    until = time.monotonic() + 6
    while snapshot(dbs[other][-1])[5] != streams:  # pending registrations
        if any(f.done() for f in accept) or time.monotonic() >= until:
            send = None
            break
        time.sleep(.001)
    else:
        gate = threading.Barrier(streams)
        send = [submit(qc, i, gate) for i in args]
    pairs = []
    for i in args:
        local = send[i].result() if send else dict(error='accept_barrier')
        remote = accept[i].result()
        if 'error' in remote or 'error' in local:
            errors = [f"{side}={r['error']}" for side, r in (('qc', local), ('peer', remote)) if 'error' in r]
            local = {'error': ','.join(errors)}
        else:
            local.update(remote)
        pairs.append(dict(local, execution=ident+i))
    return dict(phase=phase, qc=qc, mode=mode, frame=frame, streams=streams, samples_per_stream=n,
                before=[s[1:] for s in before], after=[snapshot(side[-1])[1:] for side in dbs], pairs=pairs)


def schedule(options):
    yield 'cold', 0, 'scalar', 36, 1, 1
    yield 'prewarm', 1, 'scalar', 36, 1, 1
    for i in range(options.warm_exchanges):
        yield 'warm', i % 2, 'scalar', 36, 1, 1
    for streams in options.concurrency:
        if getattr(options, 'paused', False):
            for _ in range(options.rounds):
                for mode in PAUSED:
                    for qc in (0, 1):
                        yield 'sample', qc, mode, 65536, streams, options.frames
            continue
        for mode, frame in [('control', 256), ('scalar', 36), ('cancel', 65536)] + [
                ('data', size * 1024) for size in options.data_kib]:
            for _ in range(options.rounds):
                for qc in (0, 1):
                    yield 'sample', qc, mode, frame, streams, 1 if mode == 'cancel' else options.frames


def run(options):
    out = options.out
    if os.environ.get('OG_DSTORE_PX_BENCH') != '1' or Path(os.environ['PGHOST']) != out / 'sock':
        raise SystemExit('Only run inside the private run.sh fixture')
    batches = []
    ident = 1
    with ExitStack() as cleanup:
        raw = cleanup.enter_context((out / 'raw.jsonl').open('x'))
        pq = driver()
        maximum = max(options.concurrency)
        clients = [[Session(pq, port, cleanup) for _ in range(maximum + 1)]
                   for port in (options.port, options.port + 10)]
        links = int(os.environ['PX_BENCH_LINKS'])
        actual = [side[-1].execute('show comm_link_num') for side in clients]
        if actual != [[links], [links]]:
            raise SqlError(f'comm_link_num mismatch {actual} vs {links}')
        planned = sum(1 for _ in schedule(options))
        pool = cleanup.enter_context(ThreadPoolExecutor(max_workers=2 * maximum))
        for request in schedule(options):
            result = batch(pool, clients, ident, *request)
            if ident == 1:
                result.update(expected_batches=planned, comm_link_num=links, base_port=options.port)
            if result['phase'] in ('cold', 'prewarm') or len(batches) + 1 == planned:
                result['tcp_after'] = established(options.port)
            raw.write(json.dumps(result) + '\n')
            raw.flush()
            batches.append(result)
            ident += result['streams']
    report = summary(batches)
    with (out / 'report.json').open('x') as output:
        json.dump(report, output, indent=2)
    print(out / 'report.json')
    return 0 if report['checks_ok'] else 1


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('port', type=int)
    p.add_argument('out', type=Path)
    p.add_argument('--paused', action='store_true', help='one slow receiver sharing a single link with healthy DATA')
    p.add_argument('--concurrency', nargs='+', type=int, choices=range(1, 33))
    p.add_argument('--data-kib', nargs='+', type=int, choices=(4, 8, 16, 32, 64))
    p.add_argument('--warm-exchanges', type=int, default=16)
    p.add_argument('--rounds', type=int, default=3)
    p.add_argument('--frames', type=int)
    args = p.parse_args()
    if args.frames is None:
        args.frames = 256 if args.paused else 8
    args.concurrency = args.concurrency or ([2, 8] if args.paused else [1, 8, 32])
    args.data_kib = args.data_kib or ([64] if args.paused else [32, 64])
    if args.paused and (min(args.concurrency) < 2 or args.frames < 5 or args.data_kib != [64]
                        or os.environ.get('PX_BENCH_LINKS') != '1'):
        p.error('--paused requires 1 physical slot, >=2 streams, >=5 healthy frames and --data-kib 64')
    if not 1 <= args.frames <= 10000 or not 1 <= args.warm_exchanges <= 10000 or not 1 <= args.rounds <= 1000:
        p.error('frames and warm-exchanges must be 1..10000, rounds 1..1000')
    raise SystemExit(run(args))
