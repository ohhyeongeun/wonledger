"""End-to-end checks for a clean CI Compose project only."""
import json
import os
import time
from urllib.request import Request, urlopen

import psycopg
import redis

BASE = 'http://127.0.0.1:8765/api/'


def state():
    with urlopen(BASE + 'state', timeout=10) as response:
        return json.load(response)


def act(op, key='coffee', amount=23400):
    body = json.dumps(dict(op=op, key=key, amount=amount)).encode()
    req = Request(BASE + 'action', data=body, headers={'Content-Type': 'application/json'})
    with urlopen(req, timeout=30) as response:
        print(op, json.load(response))


def wait_received(count):
    for _ in range(60):
        s = state()
        if s['received'] == count and all(e['status'] == 'sent' for e in s['events']):
            return
        time.sleep(1)
    raise AssertionError(s)


def manual():
    assert not state()['auto']
    act('pay', 'manual')
    for _ in range(3):
        act('fail')
    assert state()['events'][0]['status'] == 'dlq'
    act('retry')
    wait_received(4)


if __name__ == '__main__':
    assert state()['backend'] == 'postgres' and state()['auto']
    cache = redis.Redis.from_url(os.environ['REDIS_URL'])
    cache.set('wonledger:pay:coffee', 'another-owner', ex=30)
    act('pay')
    assert not state()['orders']
    assert cache.get('wonledger:pay:coffee') == b'another-owner'
    cache.delete('wonledger:pay:coffee')
    act('race')
    assert state()['balances']['wallet'] == 476600
    assert not cache.exists('wonledger:pay:coffee')
    act('crash', 'taxi')
    assert state()['mismatches'] == [['taxi', None, 23400, 23400]]
    act('recover')
    act('drift')
    assert state()['mismatches'] == [['taxi', 23400, 23400, 23401]]
    act('repair')
    act('refund')
    act('rebuild')
    wait_received(3)
    assert state()['balances']['wallet'] == 476600 and not state()['mismatches']
    with psycopg.connect(os.environ['DATABASE_URL']) as db:
        assert db.execute('SELECT id FROM inbox ORDER BY id').fetchall() == [
            ('coffee',), ('refund:coffee',), ('taxi',)]
        # Simulate a crash between Kafka ACK and the outbox update.
        db.execute("UPDATE outbox SET status='pending' WHERE id='coffee'")
    wait_received(3)
    print('Compose smoke checks passed')
