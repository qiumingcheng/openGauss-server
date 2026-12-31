# SPDX-License-Identifier: MulanPSL-2.0
"""Offline analysis for a fresh raw.jsonl or the original paired probe logs."""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
import re
from statistics import median

MODES = ('control', 'scalar', 'data', 'cancel')
PAUSED = ('pause_cancel', 'pause_resume')
METRICS = dict(zip(MODES, ('control_rtt_us', 'scalar_rtt_us', 'data_receive_wait_us', 'cancel_to_closed_us')))
HEADER = 24
BASE = {'schema': 'px-comm-loopback-v1', 'production_qualified': False,
        'scope': 'synthetic, dedicated SQL backends; no storage, Braw or Bnet',
        'percentile': 'nearest rank over successful exchanges', 'logical_streams_per_exchange': 4}


def percentiles(ns):
    values = sorted(ns)
    if not values:
        return None
    result = {'n': len(values), 'max': values[-1] / 1000}
    for p in (50, 95, 99):
        result['p' + str(p)] = values[(p * len(values) + 99) // 100 - 1] / 1000
    return result


def counters(snapshot):
    return {str(i): {'control': s[0], 'data': s[1]} for i, s in enumerate(snapshot)}


def delta(before, after):
    return counters([[b - a for a, b in zip(left, right)] for left, right in zip(before, after)])


def overlap(success):
    events = [(item[k], v) for item in success for k, v in (('start', 1), ('end', -1))]
    depth = peak = 0
    for _, step in sorted(events):
        depth += step
        peak = max(depth, peak)
    return peak


def validate_arrivals(row):
    points = row.get('received_ns')
    if (not isinstance(points, list) or not points or len(points) != len(row['samples'])
            or any(type(t) is not int for t in points) or points[0] < row['start']
            or points[-1] > row['end'] or any(a > b for a, b in zip(points, points[1:]))):
        raise ValueError('invalid DATA receive timestamps')


def paused_round(batch):
    """Only for the same-host, same CLOCK_MONOTONIC loopback fixture.
    Require every sibling to receive more than a full window while the
    other stream has submitted all four frames and remains paused."""
    slow, *siblings = batch['pairs']
    if any('error' in row for row in batch['pairs']):
        return dict(complete=False)
    frame = batch['frame']
    cancel = batch['mode'] == 'pause_cancel'
    counts = [slow[k] for k in ('qc_bytes', 'qc_credit', 'peer_bytes', 'peer_credit')]
    expected = [frame, 0, 4 * frame, 0] if cancel else [8 * frame] * 4
    if counts != expected:
        raise ValueError('invalid paused stream DATA or CREDIT totals')
    start, pause, full, release, end, closed = (
        slow[k] for k in ('start', 'pause_start', 'full_at', 'pause_end', 'end', 'closed'))
    if (not 0 < start <= pause < release <= end <= closed or full < start
            or release - pause < 25_000_000):
        raise ValueError('invalid paused stream timestamps')
    begin = max(full, pause)
    progress = {}
    for row in siblings:
        validate_arrivals(row)
        progress[str(row['execution'])] = sum(begin < t <= release for t in row['received_ns'])
    return dict(execution=slow['execution'], complete=min(progress.values()) > 4,
                unread_frames=3 if full <= release else None,
                full_pause_us=max(0, release - begin) / 1000,
                healthy_frames_during_pause=progress, min_healthy_frames=min(progress.values()),
                cancel_to_closed_ns=closed - end if cancel else None)


def fairness(rows, streams, payload):
    """Count received bytes over exactly the same (begin, end] on the QC.
    Whole-query averages hide start skew and stalls. No extrapolation from
    missing timestamps, incomplete batches or short overlap to PXC-05."""
    if len(rows) != streams:
        return dict(status='incomplete')
    if not any('received_ns' in r for r in rows):
        return dict(status='unrecorded')
    for row in rows:
        validate_arrivals(row)
    begin = max(r['received_ns'][0] for r in rows)
    end = min(r['received_ns'][-1] for r in rows)
    if begin >= end:
        return dict(status='no_common_interval', overlap_ns=0)

    def window(left, right):
        sizes = []
        for r in rows:
            ts = r['received_ns']
            sizes.append(payload * (bisect_right(ts, right) - bisect_right(ts, left)))
        total = sum(sizes)
        # Emit an explicit zero for any starved stream. A fully idle
        # interval has no well-defined Jain index.
        least = min(sizes)
        return dict(start_ns=left, end_ns=right,
                    jain=total ** 2 / (streams * sum(v * v for v in sizes)) if total else None,
                    min_to_mean=least * streams / total if total else None,
                    slowest=[r['execution'] for r, v in zip(rows, sizes) if v == least],
                    payload_bit_s={str(r['execution']): v * 8000000000 // (right - left)
                                   for r, v in zip(rows, sizes)})

    interval = 10_000_000_000
    return dict(status='measured', overlap_ns=end - begin, common=window(begin, end),
                windows_10s=[window(t, t + interval) for t in range(begin, end - interval + 1, interval)])


def summary(batches):
    if (len(batches) < 3 or [b['phase'] for b in batches[:3]] != ['cold', 'prewarm', 'warm']
            or len(batches) != batches[0]['expected_batches']):
        raise ValueError('incomplete loopback run')
    links = batches[0].get('comm_link_num', 1)  # Older captures only supported one slot.
    if type(links) is not int or links not in (1, 2, 4):
        raise ValueError('unsupported link count')
    # v1 captures predate sender queue accounting. They retain their
    # original five counters but cannot prove the new queue drained.
    width = len(batches[0]['before'][0])
    if width not in (5, 6):
        raise ValueError('invalid counter count')
    mixed = [b for b in batches if b['mode'] in PAUSED]
    if mixed:
        samples = [b for b in batches if b['phase'] == 'sample']
        if (links != 1 or width != 6 or 'base_port' not in batches[0] or mixed != samples or len(mixed) % 4):
            raise ValueError('incomplete single-link paused run')
        for i in range(0, len(mixed), 4):
            b = mixed[i]
            if (b['frame'] != 65536 or not 2 <= b['streams'] <= 32 or not 5 <= b['samples_per_stream'] <= 10000 or
                    [(x['mode'], x['qc'], x['streams'], x['frame'], x['samples_per_stream']) for x in mixed[i:i+4]]
                    != [(m, q, b['streams'], 65536, b['samples_per_stream']) for m in PAUSED for q in (0, 1)]):
                raise ValueError('invalid paused batch shape or order')
    groups = defaultdict(list)
    all_errors = Counter()
    execution = 1
    continuous = True
    previous = None
    for b in batches:
        for snapshot in (b['before'], b['after']):
            if len(snapshot) != 2 or any(len(slot) != width or any(type(n) is not int or n < 0 for n in slot)
                                        for slot in snapshot):
                raise ValueError('invalid connection counters')
        if previous is not None and b['before'] != previous:
            continuous = False
        previous = b['after']
        key = b['phase'], b['qc'], b['mode'], b['streams'], b['frame']
        groups[key].append(b)
        if len(b['pairs']) != b['streams']:
            raise ValueError('incomplete request accounting')
        for index, item in enumerate(b['pairs']):
            if item['execution'] != execution:
                raise ValueError('invalid or repeated execution id')
            if 'error' not in item and not (index == 0 and b['mode'] in PAUSED):
                if len(item['samples']) != b['samples_per_stream'] or not item['samples']:
                    raise ValueError('incomplete frame accounting')
                if (item['start'] >= item['end'] or min(item['samples']) < 0
                        or min(item['start'], item['sql'], item['connect'], item['prepare']) < 0):
                    raise ValueError('invalid benchmark clock or sample')
            execution += 1
        all_errors.update(r['error'] for r in b['pairs'] if 'error' in r)
    tests = []
    for (phase, qc, mode, streams, frame), rounds in groups.items():
        pairs = [r for b in rounds for r in b['pairs']]
        success = [r for r in pairs if 'error' not in r]
        info = dict(phase=phase, qc_slot=qc, mode=mode, frame_bytes=frame, concurrency=streams,
                    rounds=len(rounds), attempted=len(pairs), succeeded=len(success),
                    errors=dict(Counter(r['error'] for r in pairs if 'error' in r)),
                    physical_added=counters([[sum(b['after'][i][k] - b['before'][i][k] for b in rounds)
                                              for k in range(2)] for i in range(2)]))
        if mode in PAUSED:
            details = [paused_round(batch) for batch in rounds]
            info.update(window_bytes=4 * frame, healthy_frames=rounds[0]['samples_per_stream'],
                        paused_rounds=details)
            if mode == 'pause_cancel':
                info['cancel_to_closed_us'] = percentiles(
                    item['cancel_to_closed_ns'] for item in details if item['complete'])
            tests.append(info)
            continue
        for name in ('sql', 'connect', 'prepare'):
            info[name + '_us'] = percentiles(r[name] for r in success)
        info[METRICS[mode]] = percentiles(n for r in success for n in r['samples'])
        if mode == 'cancel':
            info['window_bytes'] = 4 * frame
        if mode == 'data':
            rates = []
            for batch in rounds:
                rows = [r for r in batch['pairs'] if 'error' not in r]
                if not rows:
                    rates.append(dict(complete=False, overlap_peak=0, payload_bytes=0, payload_bit_s=0,
                                      fairness=dict(status='incomplete')))
                    continue
                elapsed = max(r['end'] for r in rows) - min(r['start'] for r in rows)
                size = sum(len(r['samples']) for r in rows) * (frame - HEADER)
                rates.append(dict(overlap_peak=overlap(rows), payload_bytes=size,
                                  payload_bit_s=size * 8000000000 // elapsed, complete=len(rows) == streams,
                                  fairness=fairness(rows, streams, frame - HEADER)))
            info['direction'] = f'{1 - qc}->{qc}'
            info['data_windows'] = rates
        tests.append(info)
    cold = batches[0]['before']
    warm = next(b['before'] for b in batches if b['phase'] == 'warm')
    last = batches[-1]['after']
    idle = all(not any(slot[2:]) for b in batches for slot in b['after'])
    reuse = all(b['before'] == warm and b['after'] == warm
                for b in batches if b['phase'] not in ('cold', 'prewarm'))
    healthy = not any(map(any, cold)) and continuous and idle and reuse and not all_errors and all(
        slot[:2] == [links, links] for slot in warm)
    healthy = healthy and all(row['complete'] for t in tests for row in t.get('paused_rounds', []))
    tcp = None
    if 'base_port' in batches[0]:
        port = batches[0]['base_port']
        tcp = {k: batches[i]['tcp_after'] for k, i in [('cold', 0), ('prewarm', 1), ('final', -1)]}
        for phase, index in (('cold', 0), ('prewarm', 1), ('final', -1)):
            sockets = tcp[phase]
            # A sender's control and data counters correspond to incoming
            # connections on the two listener ports of the opposite side.
            expected = {port + (1 - slot)*10 + 3 + k: side[k]
                        for slot, side in enumerate(batches[index]['after']) for k in (0, 1)}
            healthy = (healthy and len(set(map(tuple, sockets))) == len(sockets)
                       and Counter(dst for dst, _ in sockets) == expected)
        healthy = healthy and tcp['prewarm'] == tcp['final']
    return dict(BASE, source='loopback', comm_link_num=links, header_bytes=HEADER, checks_ok=healthy,
                tcp_connections=tcp, errors=dict(all_errors), idle_after_each_batch=idle,
                senders_idle_after_each_batch=(all(not slot[5] for b in batches for slot in b['after'])
                                               if width == 6 else None),
                cold_before=counters(cold), warm_before=counters(warm), final=counters(last),
                warm_handshakes=delta(warm, last), tests=tests)


LINE = re.compile(r'slot=([01]) exec=(\d+) q=([01]) length=(\d+) control=(\d+) data=(\d+)'
                  r'(?: qcBoot=\d+ peerBoot=\d+)?\|?')


def legacy(paths):
    """Only verify pairs and physical counters. No latency can be inferred."""
    pairs = defaultdict(dict)
    counts = [[], []]
    for path in paths:
        for number, line in enumerate(path.read_text().splitlines(), 1):
            match = LINE.fullmatch(line)
            if not match:
                raise ValueError(f'{path}:{number}: unrecognized probe record')
            slot, ident, qc, size, ctrl, data = map(int, match.groups())
            if slot in pairs[ident] or min(size, ident, ctrl, data) <= 0:
                raise ValueError(f'{path}:{number}: duplicate endpoint or invalid record')
            pairs[ident][slot] = (qc, size)
            counts[slot].append((ctrl, data))
    directions = Counter()
    for ident, pair in pairs.items():
        if len(pair) != 2 or pair[0][0] == pair[1][0] or pair[0][1] != pair[1][1]:
            raise ValueError(f'exec={ident}: incomplete or inconsistent pair')
        directions[1 - pair[0][0]] += 1
    if not pairs:
        raise ValueError('no completed pairs')
    stable = all(len(set(s)) == 1 for s in counts)
    return dict(BASE, source='legacy_probe', paired=len(pairs), exchanges_by_qc=dict(directions),
                checks_ok=stable, first=counters([s[0] for s in counts]), last=counters([s[-1] for s in counts]),
                observed_counters_constant=stable, cold_before=None, latency_us=None)


def read_batches(path):
    opener = gzip.open if path.suffix == '.gz' else open
    with opener(path, 'rt') as stream:
        return [json.loads(line) for line in stream]


def compare(paths):
    """Compare complete, equally scheduled runs without pooling the two directions."""
    rows = []
    inputs = None
    for path in paths:
        batches = read_batches(path)
        report = summary(batches)
        if not report['checks_ok'] or not report['tcp_connections']:
            raise ValueError('requires a successful loopback run with TCP observations')
        binaries = {}
        for line in path.with_name('sha256.txt').read_text().splitlines():
            digest, name = line.split(maxsplit=1)
            if not re.fullmatch('[a-f0-9]{64}', digest) or Path(name).name in binaries:
                raise ValueError('invalid binary manifest')
            binaries[Path(name).name] = digest
        if set(binaries) != {'gaussdb', 'px_comm_probe.so'}:
            raise ValueError('incomplete binary manifest')
        keys = ('phase', 'qc', 'mode', 'frame', 'streams', 'samples_per_stream')
        schedule = [tuple(b[k] for k in keys) for b in batches]
        if inputs is not None and inputs != (binaries, schedule):
            raise ValueError('different binaries or workload schedule')
        inputs = binaries, schedule
        metrics = []
        for t in report['tests']:
            if t['phase'] != 'sample':
                continue
            key = METRICS[t['mode']]
            item = {k: t[k] for k in ('qc_slot', 'mode', 'concurrency', 'frame_bytes', 'rounds', key)}
            if t['mode'] == 'data':
                windows = t['data_windows']
                item['median_payload_bit_s'] = median(w['payload_bit_s'] for w in windows)
                item['peak_overlap_by_round'] = [w['overlap_peak'] for w in windows]
            metrics.append(item)
        rows.append(dict(links=report['comm_link_num'], cold_tcp=len(report['tcp_connections']['cold']),
                         warm_tcp=len(report['tcp_connections']['prewarm']), checks_ok=True,
                         warm_exchanges=sum(b['streams'] for b in batches if b['phase'] == 'warm'),
                         total_exchanges=sum(b['streams'] for b in batches),
                         warm_handshakes=report['warm_handshakes'], metrics=metrics))
    rows.sort(key=lambda row: row['links'])
    if [row['links'] for row in rows] != [1, 2, 4]:
        raise ValueError('expected one run each for comm_link_num 1, 2 and 4')
    return dict(BASE, source='loopback_comparison', checks_ok=True, binaries=inputs[0], runs=rows)


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('paths', type=Path, nargs='+')
    modes = p.add_mutually_exclusive_group()
    modes.add_argument('--legacy', action='store_true', help='Read slot=... exec=... paired probe logs')
    modes.add_argument('--compare', action='store_true', help='Read three raw logs with adjacent sha256.txt')
    args = p.parse_args()
    if args.legacy:
        report = legacy(args.paths)
    elif args.compare:
        report = compare(args.paths)
    else:
        if len(args.paths) != 1:
            p.error('supply a single raw.jsonl from one run')
        report = summary(read_batches(args.paths[0]))
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report['checks_ok'] else 1)
