import tempfile
import unittest
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from server import action
from ledger import Ledger


class Lab(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.book = Ledger(folder.name)

    def test_race(self):
        action(self.book, dict(op='race', amount=23400))
        s = self.book.state()
        self.assertEqual(s['balances']['wallet'], 476600)
        self.assertEqual(len(s['events']), 1)
        self.assertEqual(s['mismatches'], [])
        self.assertEqual(s['net'], 0)

    def test_overdraft(self):
        def run(i):
            try:
                return self.book.pay(str(i), 100000)
            except ValueError:
                return 'declined'
        with ThreadPoolExecutor(10) as pool:
            self.assertEqual(list(pool.map(run, range(10))).count('paid'), 5)
        self.assertEqual(self.book.state()['balances']['wallet'], 0)

    def test_restart(self):
        self.book.pay('x', 400000, True)
        with self.assertRaises(ValueError):
            self.book.pay('y', 100001)
        self.assertEqual(self.book.state()['mismatches'], [['x', None, 400000, 400000]])
        action(Ledger(self.book.folder), dict(op='recover'))
        self.assertEqual(self.book.state()['held'], 0)
        self.assertEqual(self.book.state()['mismatches'], [])

    def test_fencing(self):
        first = self.book.claim('x', 1)
        second = self.book.claim('x', 1)
        self.book.approve('x', 1)
        self.assertEqual(self.book.finish('x', first), 'stale')
        self.assertEqual(self.book.finish('x', second), 'paid')

    def test_invalid(self):
        self.book.pay('x', 1)
        for amount in [True, -1, 0, 1.1, 2, '1']:
            with self.assertRaises(ValueError):
                self.book.pay('x', amount)

    def test_refund_replay(self):
        self.book.pay('a', 20)
        self.book.refund('a')
        self.assertEqual(self.book.refund('a'), 'duplicate')
        with self.book.tx() as db:
            db.execute('UPDATE balances SET amount=0')
        self.book.rebuild()
        self.assertEqual(self.book.state()['balances']['wallet'], 500000)
        self.assertEqual(len(self.book.state()['journal']), 3)

    def test_immutable(self):
        for sql in ['DELETE FROM journal', 'UPDATE journal SET amount=0']:
            with self.assertRaises(sqlite3.IntegrityError), self.book.tx() as db:
                db.execute(sql)

    def test_reconcile(self):
        self.book.pay('b', 20)
        self.book.drift()
        self.assertEqual(self.book.state()['mismatches'], [['b', 20, 20, 21]])
        self.book.drift(True)
        self.assertFalse(self.book.state()['mismatches'])

    def test_dlq(self):
        self.book.pay('b', 20)
        for _ in range(3):
            self.book.deliver(True)
        self.assertEqual(self.book.state()['events'][0]['status'], 'dlq')
        self.book.deliver(retry=True)
        self.book.deliver()
        with self.book.tx() as db:
            self.assertEqual(db.execute('SELECT count(*) FROM inbox').fetchone()[0], 1)

    def test_atomicity(self):
        with self.book.tx() as db:
            db.execute("INSERT INTO outbox(id) VALUES('x')")
        with self.assertRaises(sqlite3.IntegrityError):
            self.book.pay('x', 20)
        state = self.book.state()
        self.assertEqual(state['held'], 20)
        self.assertEqual(len(state['journal']), 1)
