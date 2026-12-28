"""A local payment lab. All amounts are integer KRW."""
import sqlite3
import re
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders(
 id TEXT PRIMARY KEY, amount INTEGER NOT NULL CHECK(amount>0),
 state TEXT NOT NULL, token INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS balances(account TEXT PRIMARY KEY, amount INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS journal(
 seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL,
 src TEXT NOT NULL, dst TEXT NOT NULL CHECK(dst<>src),
 amount INTEGER NOT NULL CHECK(amount>0), created TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE VIEW IF NOT EXISTS entries AS
 SELECT id, src account, -amount delta FROM journal UNION ALL
 SELECT id, dst, amount FROM journal;
CREATE TRIGGER IF NOT EXISTS immutable_update BEFORE UPDATE ON journal
 BEGIN SELECT RAISE(ABORT,'immutable'); END;
CREATE TRIGGER IF NOT EXISTS immutable_delete BEFORE DELETE ON journal
 BEGIN SELECT RAISE(ABORT,'immutable'); END;
CREATE TABLE IF NOT EXISTS outbox(id TEXT PRIMARY KEY, attempts INTEGER DEFAULT 0,
 status TEXT DEFAULT 'pending');
CREATE TABLE IF NOT EXISTS inbox(id TEXT PRIMARY KEY);
"""
EXTERNAL = """
CREATE TABLE IF NOT EXISTS pg(id TEXT PRIMARY KEY, amount INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS bank(id TEXT PRIMARY KEY, amount INTEGER NOT NULL);
"""


class Ledger:
    def __init__(self, folder):
        self.folder = Path(folder)
        self.folder.mkdir(exist_ok=True, parents=True)
        for name, schema in [('local', SCHEMA), ('provider', EXTERNAL)]:
            with self.tx(name) as db:
                db.executescript(schema)
        with self.tx() as db:
            if not db.execute('SELECT 1 FROM journal').fetchone():
                self.post(db, 'opening', 'reserve', 'wallet', 500000)
                db.execute("INSERT INTO balances VALUES('merchant',0)")

    @contextmanager
    def tx(self, name='local', write=True):
        db = sqlite3.connect(self.folder / (name + '.db'), timeout=10)
        db.row_factory = sqlite3.Row
        try:
            with db:
                db.execute('PRAGMA recursive_triggers=ON')
                db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
                yield db
        finally:
            db.close()

    @staticmethod
    def post(db, key, src, dst, amount):
        db.execute('INSERT INTO journal(id,src,dst,amount) VALUES(?,?,?,?)',
                   (key, src, dst, amount))
        for account, delta in [(src, -amount), (dst, amount)]:
            db.execute("""INSERT INTO balances VALUES(?,?)
                          ON CONFLICT(account) DO UPDATE SET amount=balances.amount+excluded.amount""",
                       (account, delta))

    @staticmethod
    def validate(key, amount):
        if not isinstance(key, str) or not re.fullmatch('[a-zA-Z0-9_-]{1,64}', key) or key == 'opening':
            raise ValueError('거래 키를 확인하세요.')
        if type(amount) is not int or not 1 <= amount <= 500000:
            raise ValueError('1원부터 500,000원까지 정수로 입력하세요.')

    def claim(self, key, amount):
        self.validate(key, amount)
        with self.tx() as db:
            old = db.execute('SELECT * FROM orders WHERE id=?', (key,)).fetchone()
            if old:
                if old['amount'] != amount:
                    raise ValueError('같은 거래 키에 다른 금액을 사용할 수 없습니다.')
                if old['state'] != 'reserved':
                    return None
                token = old['token'] + 1
                db.execute('UPDATE orders SET token=? WHERE id=?', (token, key))
                return token
            available = db.execute("""SELECT amount -
                (SELECT coalesce(sum(amount),0) FROM orders WHERE state='reserved')
                AS available FROM balances WHERE account='wallet'""").fetchone()['available']
            if available < amount:
                raise ValueError('사용 가능한 잔액이 부족합니다.')
            db.execute("INSERT INTO orders(id,amount,state,token) VALUES(?,?,'reserved',1)", (key, amount))
            return 1

    def approve(self, key, amount):
        # Independent commit. The provider also deduplicates by order ID.
        with self.tx('provider') as db:
            db.execute('INSERT INTO pg VALUES(?,?) ON CONFLICT DO NOTHING', (key, amount))
            db.execute('INSERT INTO bank(id,amount) VALUES(?,?) ON CONFLICT DO NOTHING', (key, amount))

    def finish(self, key, token):
        with self.tx() as db:
            row = db.execute("""UPDATE orders SET state='paid'
                WHERE id=? AND token=? AND state='reserved' RETURNING amount""",
                             (key, token)).fetchone()
            if not row:
                return 'stale'
            self.post(db, key, 'wallet', 'merchant', row['amount'])
            db.execute('INSERT INTO outbox(id) VALUES(?)', (key,))
            return 'paid'

    def pay(self, key, amount, crash=False):
        token = self.claim(key, amount)
        if token is None:
            return 'duplicate'
        self.approve(key, amount)
        if crash:
            return 'interrupted'
        return self.finish(key, token)

    def refund(self, key):
        with self.tx() as db:
            row = db.execute("""UPDATE orders SET state='refunded'
                WHERE id=? AND state='paid' RETURNING amount""", (key,)).fetchone()
            if not row:
                return 'duplicate'
            self.post(db, 'refund:' + key, 'merchant', 'wallet', row['amount'])
            db.execute('INSERT INTO outbox(id) VALUES(?)', ('refund:' + key,))
        return 'refunded'

    def deliver(self, fail=False, retry=False):
        with self.tx() as db:
            if retry:
                db.execute("UPDATE outbox SET status='pending', attempts=0 WHERE status='dlq'")
            if fail:
                db.execute("""UPDATE outbox SET attempts=attempts+1,
                    status=CASE WHEN attempts>=2 THEN 'dlq' ELSE 'pending' END
                    WHERE status='pending'""")
            else:
                db.execute("INSERT OR IGNORE INTO inbox SELECT id FROM outbox WHERE status='pending'")
                db.execute("UPDATE outbox SET status='sent' WHERE status='pending'")

    def rebuild(self):
        with self.tx() as db:
            db.execute('DELETE FROM balances')
            db.execute('INSERT INTO balances SELECT account,sum(delta) FROM entries GROUP BY account')
            db.execute("INSERT INTO balances VALUES('merchant',0) ON CONFLICT DO NOTHING")

    def drift(self, repair=False):
        with self.tx('provider') as db:
            if repair:
                db.execute('UPDATE bank SET amount=(SELECT amount FROM pg WHERE pg.id=bank.id)')
            elif not db.execute('UPDATE bank SET amount=amount+1 WHERE rowid=(SELECT max(rowid) FROM bank)').rowcount:
                raise ValueError('먼저 결제를 실행하세요.')

    def state(self):
        with self.tx(write=False) as db:
            orders = [dict(r) for r in db.execute('SELECT * FROM orders ORDER BY rowid DESC')]
            journal = [dict(r) for r in db.execute('SELECT * FROM journal ORDER BY seq DESC')]
            balances = {r['account']: r['amount'] for r in db.execute('SELECT * FROM balances')}
            events = [dict(r) for r in db.execute('SELECT * FROM outbox ORDER BY rowid DESC')]
            received = db.execute('SELECT count(*) AS total FROM inbox').fetchone()['total']
            net = db.execute('SELECT sum(delta) AS total FROM entries').fetchone()['total']
        with self.tx('provider', write=False) as db:
            pg = {r['id']: r['amount'] for r in db.execute('SELECT * FROM pg')}
            bank = {r['id']: r['amount'] for r in db.execute('SELECT id,amount FROM bank')}
        gross = {r['id']: r['amount'] for r in journal if r['src'] == 'wallet'}
        mismatches = []
        for key in sorted(pg.keys() | bank.keys() | gross.keys()):
            values = [source.get(key) for source in (gross, pg, bank)]
            if len(set(values)) > 1:
                mismatches.append([key, *values])
        held = sum(o['amount'] for o in orders if o['state'] == 'reserved')
        return dict(orders=orders, journal=journal, balances=balances, events=events,
                    received=received, backend='sqlite', net=int(net), held=held, mismatches=mismatches)
