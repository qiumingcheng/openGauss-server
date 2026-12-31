# SPDX-License-Identifier: MulanPSL-2.0
"""No cluster or libraries required."""
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
from pathlib import Path
from threading import Event
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from report import METRICS, compare, fairness, legacy, percentiles, summary
from run import batch, exchange, schedule


def fixture(links=1):
    args = SimpleNamespace(rounds=1, frames=2, concurrency=[1, 8, 32], warm_exchanges=2, data_kib=[32])
    active = [[links, links, 0, 0, 0], [links, links, 0, 0, 0]]
    execution = 1
    batches = []
    for phase, qc, mode, frame, streams, n in schedule(args):
        rows = [dict(execution=execution+i, samples=[1000]*n, sql=7000, prepare=3000, connect=2000,
                     start=10, end=1010) for i in range(streams)]
        batches.append(dict(phase=phase, qc=qc, mode=mode, streams=streams, frame=frame,
                            samples_per_stream=n, pairs=rows, before=active, after=active))
        execution += streams
    batches[0].update(before=[[0]*5, [0]*5], expected_batches=len(batches))
    return batches


def with_tcp(links):
    batches = fixture(links)
    port = 27550
    def connections(count):
        return [[port + p, 40000 + i + 4*p] for p in (3, 4, 13, 14) for i in range(count)]
    cold = min(2, links)
    partial = [[cold, cold, 0, 0, 0] for _ in range(2)]
    batches[0].update(base_port=port, comm_link_num=links, tcp_after=connections(cold), after=partial)
    batches[1].update(before=partial, tcp_after=connections(links))
    batches[-1].update(tcp_after=connections(links))
    return batches


class TestMetrics(unittest.TestCase):
    def test_nearest_rank(self):
        self.assertIsNone(percentiles([]))
        self.assertEqual(percentiles(i*1000 for i in range(100, 0, -1)),
                         dict(n=100, p50=50, p95=95, p99=99, max=100))

    def test_summary(self):
        report = summary(fixture())
        self.assertTrue(report['checks_ok'])
        self.assertFalse(report['production_qualified'])
        self.assertEqual(report['warm_handshakes']['1'], dict(control=0, data=0))
        self.assertEqual({t['concurrency'] for t in report['tests']}, {1, 8, 32})
        for t in report['tests']:
            self.assertEqual(t[METRICS[t['mode']]]['p99'], 1)
        w = report['tests'][-1]['data_windows'][0]
        self.assertEqual(w['overlap_peak'], 32)
        self.assertEqual(w['payload_bit_s'], 32*2*(32768-24)*8*1000000)

    def test_common_qc_interval(self):
        sec = 1_000_000_000
        def transfer(ident, arrivals):
            return dict(execution=ident, start=0, end=25*sec, samples=[20]*len(arrivals),
                        received_ns=[t*sec for t in arrivals])
        rows = [transfer(7, [1, 2, 3, 12, 22, 24]), transfer(8, [2, 4, 12, 23])]
        result = fairness(rows, 2, 1000)
        self.assertEqual(result['overlap_ns'], 21*sec)
        first, second = result['windows_10s']
        self.assertEqual(first['payload_bit_s'], {'7': 1600, '8': 1600})
        self.assertEqual(first['jain'], 1)
        self.assertEqual(second['payload_bit_s'], {'7': 800, '8': 0})
        self.assertEqual(second['jain'], 0.5)
        self.assertEqual(second['min_to_mean'], 0)
        self.assertEqual(second['slowest'], [8])
        self.assertEqual(fairness(rows, 3, 1000)['status'], 'incomplete')
        rows[1] = transfer(8, [7, 8])
        self.assertEqual(fairness(rows, 2, 1000)['windows_10s'], [])
        rows[1] = transfer(8, [24, 25])
        self.assertEqual(fairness(rows, 2, 1000)['status'], 'no_common_interval')
        for bad in ([0, 26], [5, 3], []):
            rows[1] = transfer(8, bad)
            self.assertRaises(ValueError, fairness, rows, 2, 1000)
        del rows[1]['received_ns']
        self.assertRaises(ValueError, fairness, rows, 2, 1000)
        del rows[0]['received_ns']
        self.assertEqual(fairness(rows, 2, 1000)['status'], 'unrecorded')

    def test_received_frames(self):
        class DataSession:
            def execute(self, sql):
                return [1, 7, 1, 100, 100, 10, 2000, 600, 700, 710, 1510]

        record = exchange(DataSession(), 1, True, 7, 'data', 4096, 2, None)
        self.assertEqual(record['samples'], [600, 700])
        self.assertEqual(record['received_ns'], [710, 1510])
        self.assertEqual(exchange(DataSession(), 1, True, 7, 'data', 4096, 3, None),
                         dict(error='identity_or_count'))
        batches = fixture()
        for r in batches[-1]['pairs']:
            r['received_ns'] = [510, 1010]
        test = summary(batches)['tests'][-1]['data_windows'][0]
        self.assertEqual(test['fairness']['overlap_ns'], 500)
        self.assertEqual(test['fairness']['common']['jain'], 1)
        self.assertEqual(test['fairness']['windows_10s'], [])

    def test_sender_drain(self):
        batches = fixture()
        self.assertIsNone(summary(batches)['senders_idle_after_each_batch'])
        for batch in batches:
            for key in ('before', 'after'):
                batch[key] = [slot + [0] for slot in batch[key]]
        self.assertTrue(summary(batches)['senders_idle_after_each_batch'])
        batches[-1]['after'][1][-1] = 1
        report = summary(batches)
        self.assertFalse(report['senders_idle_after_each_batch'])
        self.assertFalse(report['checks_ok'])

    def test_link_counts(self):
        for links in (1, 2, 4):
            report = summary(with_tcp(links))
            self.assertTrue(report['checks_ok'])
            self.assertEqual(report['comm_link_num'], links)
            self.assertEqual(len(report['tcp_connections']['final']), 4 * links)
            self.assertEqual(report['warm_handshakes']['0'], dict(control=0, data=0))
            self.assertEqual(report['warm_before']['1'], dict(control=links, data=links))
        self.assertIsNone(summary(fixture())['tcp_connections'])
        for bad in (0, 3, 5, '2', True):
            batches = fixture()
            batches[0]['comm_link_num'] = bad
            with self.assertRaises(ValueError):
                summary(batches)

    def test_tcp_reconnect_or_count_mismatch(self):
        batches = with_tcp(4)
        batches[-1]['tcp_after'][0][1] += 23
        self.assertFalse(summary(batches)['checks_ok'])
        for index in (0, 1, -1):
            batches = with_tcp(4)
            batches[index]['tcp_after'].pop()
            self.assertFalse(summary(batches)['checks_ok'])
        batches = with_tcp(2)
        for index in (1, -1):
            batches[index]['tcp_after'][1] = batches[index]['tcp_after'][0]
        self.assertFalse(summary(batches)['checks_ok'])

    def test_compare_matching_inputs(self):
        with TemporaryDirectory() as tmp:
            paths = []
            for links in (4, 1, 2):
                directory = Path(tmp) / str(links)
                directory.mkdir()
                manifest = directory / 'sha256.txt'
                manifest.write_text('a'*64 + '  /bin/gaussdb\n' + 'b'*64 + '  /lib/px_comm_probe.so\n')
                paths.append(directory / 'raw.jsonl.gz')
                with gzip.open(paths[-1], 'wt') as f:
                    for row in with_tcp(links):
                        print(json.dumps(row), file=f)
            report = compare(paths)
            self.assertFalse(report['production_qualified'])
            self.assertEqual([r['warm_tcp'] for r in report['runs']], [4, 8, 16])
            self.assertEqual(report['runs'][0]['metrics'][-1]['peak_overlap_by_round'], [32])
            self.assertRaises(ValueError, compare, [paths[0], paths[0], paths[2]])
            manifest.write_text(manifest.read_text().replace('a'*64, 'c'*64))
            self.assertRaises(ValueError, compare, paths)

    def test_incomplete_or_corrupt_samples(self):
        batches = fixture()
        batches[-1]['pairs'][0]['end'] = 0
        with self.assertRaises(ValueError):
            summary(batches)
        batches = fixture()
        batches[-1]['pairs'][0]['samples'][0] = -1
        with self.assertRaises(ValueError):
            summary(batches)
        batches = fixture()
        batches[-1]['pairs'][0]['execution'] -= 1
        with self.assertRaises(ValueError):
            summary(batches)
        batches = fixture()
        batches[-1]['pairs'][0]['samples'].pop()
        with self.assertRaises(ValueError):
            summary(batches)

    def test_bad_run(self):
        batches = fixture()
        with self.assertRaises(ValueError):
            summary(batches[:-1])
        batches[-1]['pairs'][0] = dict(execution=batches[-1]['pairs'][0]['execution'], error='qc=timeout')
        result = summary(batches)
        self.assertFalse(result['checks_ok'])
        self.assertEqual(result['errors'], {'qc=timeout': 1})
        self.assertEqual(result['tests'][-1]['succeeded'], 31)
        self.assertFalse(result['tests'][-1]['data_windows'][0]['complete'])
        for index in (0, 1, 2, 3, 4):
            batches = fixture()
            batches[-1]['after'] = [[1, 1, 0, 0, 0], [1, 1, 0, 0, 0]]
            batches[-1]['after'][1][index] += 1
            self.assertFalse(summary(batches)['checks_ok'])

    def test_barrier_and_decoding(self):
        registered, ready = Event(), Event()

        class FakeSession:
            def __init__(self, slot):
                self.slot = slot

            def execute(self, sql):
                if 'status()' in sql:
                    return [self.slot, 1, 1, 0, 0, int(self.slot == 1 and registered.is_set()), 0]
                if self.slot == 1:
                    registered.set()
                    if not ready.wait(1):
                        raise AssertionError('coordinator never started')
                    registered.clear()
                    return [1, 7, 0]
                if not registered.is_set():
                    raise AssertionError('coordinator started too early')
                ready.set()
                return [0, 7, 1, 100, 300, 1010, 3010, 1000, 1000]

        with ThreadPoolExecutor(max_workers=2) as pool:
            clients = [[FakeSession(i), FakeSession(i)] for i in (0, 1)]
            result = batch(pool, clients, 7, 'sample', 0, 'control', 256, 1, 2)
        self.assertEqual(result['pairs'][0]['samples'], [1000, 1000])
        self.assertEqual(result['after'], result['before'])

    def test_legacy(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'pairs.log'
            pair = ('slot=0 exec=33 q=0 length=64 control=1 data=1|\n'
                    'slot=1 exec=33 q=1 length=64 control=1 data=1|\n')
            path.write_text(pair)
            self.assertIsNone(legacy([path])['latency_us'])
            for bad in (pair + pair, pair.splitlines()[0], pair.replace('q=0', 'q=1'), pair+'ERROR'):
                path.write_text(bad)
                with self.assertRaises(ValueError):
                    legacy([path])


if __name__ == '__main__':
    unittest.main()
