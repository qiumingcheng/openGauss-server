# SPDX-License-Identifier: MulanPSL-2.0
"""Mixed-stream driver and replay regressions. No gaussdb or libpq required."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from threading import Event
from types import SimpleNamespace
import unittest

from report import PAUSED, summary
from run import batch, exchange, schedule


FRAME = 65536
NS = 1_000_000


def fixture():
    """Drive the real admission barrier against synthetic SQL endpoints."""
    args = SimpleNamespace(paused=True, rounds=1, frames=9, concurrency=[3], warm_exchanges=1)
    results = []
    port = 27550
    sockets = [[port + i, 40000 + i] for i in (3, 4, 13, 14)]
    registered = [set(), set()]
    gates = {}
    first = 1

    class FakeSession:
        def __init__(self, slot):
            self.slot = slot

        def execute(self, sql):
            if 'status()' in sql:
                active = int(bool(gates))
                return [self.slot, active, active, 0, 0, len(registered[self.slot]), 0]
            qc, *numbers = sql.split('(')[1][:-1].split(',')
            ident, mode, frame, count = map(int, numbers)
            local = qc == 'True'
            if local:
                assert ident in registered[1-self.slot]
                gates[ident].set()
            else:
                gates[ident] = Event()
                registered[self.slot].add(ident)
                if not gates[ident].wait(1):
                    raise AssertionError('QC missed an accepted registration')
                registered[self.slot].remove(ident)
            result = [self.slot, ident, int(local)]
            if mode == 1:
                assert (frame, count) == (36, 1)
                return result + ([1, 2, 3, 6, 3] if local else [])
            assert frame == FRAME
            if mode == 2:
                assert count == 9 and ident > first
                arrivals = [t * NS for t in (2, 3, 4, 5, 6, 7, 8, 27, 30)]
                return result + ([1, 2, NS, 31 * NS] + [NS] * count + arrivals if local else [])
            assert ident == first and (mode, count) in ((4, 4), (5, 8))
            if local:
                totals = [frame, 0] if mode == 4 else [8*frame, 8*frame]
                return result + totals + [NS, 2*NS, 27*NS, 28*NS, 29*NS]
            totals = [4*frame, 0] if mode == 4 else [8*frame, 8*frame]
            return result + totals + [3*NS]

    with ThreadPoolExecutor(max_workers=6) as pool:
        clients = [[FakeSession(i) for _ in range(4)] for i in (0, 1)]
        for params in schedule(args):
            b = batch(pool, clients, first, *params)
            first += b['streams']
            b.update(tcp_after=sockets)
            results.append(b)
    results[0].update(expected_batches=len(results), comm_link_num=1, base_port=port)
    return results


class PausedTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.records = fixture()

    def setUp(self):
        self.batches = deepcopy(self.records)

    def test_both_directions_both_outcomes(self):
        report = summary(self.batches)
        self.assertTrue(report['checks_ok'] and report['senders_idle_after_each_batch'])
        self.assertFalse(report['production_qualified'])
        tests = [t for t in report['tests'] if t['mode'] in PAUSED]
        self.assertEqual([(t['mode'], t['qc_slot']) for t in tests], [(m, i) for m in PAUSED for i in (0, 1)])
        for test in tests:
            detail, = test['paused_rounds']
            self.assertTrue(detail['complete'])
            self.assertEqual(detail['full_pause_us'], 24000)
            self.assertEqual(detail['unread_frames'], 3)
            self.assertEqual(list(detail['healthy_frames_during_pause'].values()), [6, 6])
            if test['mode'] == 'pause_cancel':
                self.assertEqual(test['cancel_to_closed_us']['max'], 1000)
            else:
                self.assertIsNone(detail['cancel_to_closed_ns'])

    def test_no_overlap_or_sibling_progress(self):
        b = self.batches[3]
        b['pairs'][0]['full_at'] = 27 * NS
        self.assertFalse(summary(self.batches)['checks_ok'])
        b['pairs'][0]['full_at'] = 3 * NS
        b['pairs'][2]['received_ns'] = [t*NS for t in (1, 2, 3, 4, 5, 6, 7, 28, 29)]
        result = summary(self.batches)
        self.assertFalse(result['checks_ok'])
        self.assertIsNone(result['tests'][3]['cancel_to_closed_us'])

    def test_phase_counter_and_receipt_rejection(self):
        for index, key, value in [(3, 'peer_credit', FRAME), (3, 'peer_bytes', FRAME),
                                  (3, 'qc_bytes', 4*FRAME), (5, 'qc_credit', 7*FRAME),
                                  (5, 'peer_credit', 0), (6, 'closed', NS),
                                  (6, 'pause_end', 20*NS), (3, 'full_at', 0)]:
            records = deepcopy(self.batches)
            records[index]['pairs'][0][key] = value
            with self.subTest(key=key, value=value):
                self.assertRaises(ValueError, summary, records)
        self.batches[4]['pairs'][1]['received_ns'].pop()
        self.assertRaises(ValueError, summary, self.batches)

    def test_failure_never_qualifies(self):
        target = self.batches[3]['pairs'][0]
        self.batches[3]['pairs'][0] = dict(execution=target['execution'], error='peer=timeout')
        result = summary(self.batches)
        self.assertFalse(result['checks_ok'])
        self.assertEqual(result['errors'], {'peer=timeout': 1})
        self.assertIsNone(result['tests'][3]['cancel_to_closed_us'])

    def test_shape_and_sender_rejection(self):
        for key, value in [('qc', 0), ('streams', 1), ('frame', 4096)]:
            records = deepcopy(self.batches)
            records[-1][key] = value
            self.assertRaises(ValueError, summary, records)
        self.batches[-1]['after'][1][-1] = 1
        self.assertFalse(summary(self.batches)['checks_ok'])

    def test_truncated_peer_reply(self):
        peer = SimpleNamespace(execute=lambda sql: [1, 7, 0])
        result = exchange(peer, 1, False, 7, 'pause_resume', FRAME, 8, None)
        self.assertEqual(result, {'error': 'paused_identity_or_count'})


if __name__ == '__main__':
    unittest.main()
