"""Compose backend. Each service is accessed via its native driver."""
from contextlib import contextmanager
import json
import logging
import os
from pathlib import Path
from threading import Thread, Lock
import time
from uuid import uuid4

from confluent_kafka import Consumer, Producer, KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic
import psycopg
from psycopg.rows import dict_row
from redis import Redis, RedisError

from ledger import Ledger

TOPIC = 'wonledger.payments.v1'
UNLOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


class Session:
    """Translate the shared ledger's positional parameters for psycopg."""
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, args=()):
        return self.conn.execute(sql.replace('?', '%s'), args)


class PostgresLedger(Ledger):
    def __init__(self):
        self.url = os.environ['DATABASE_URL']
        self.redis = Redis.from_url(os.environ['REDIS_URL'], socket_timeout=2,
                                    socket_connect_timeout=2)
        self.redis.ping()
        with self.tx() as db:
            db.conn.execute(Path(__file__).with_name('postgres.sql').read_text())
            if not db.execute('SELECT 1 FROM journal').fetchone():
                self.post(db, 'opening', 'reserve', 'wallet', 500000)
                db.execute("INSERT INTO balances VALUES('merchant',0)")

        self.broker = {'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP']}
        topic = NewTopic(TOPIC, num_partitions=1, replication_factor=1)
        try:
            admin = AdminClient(self.broker)
            admin.create_topics([topic])[TOPIC].result(timeout=30)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        self.producer = Producer({**self.broker, 'enable.idempotence': True,
                                  'message.timeout.ms': 5000})
        self.publish_lock = Lock()
        self.auto = os.getenv('AUTO_PUBLISH', '1') == '1'
        Thread(target=self.consume, daemon=True).start()
        if self.auto:
            Thread(target=self.publish_loop, daemon=True).start()

    @contextmanager
    def tx(self, name='local', write=True):
        with psycopg.connect(self.url, row_factory=dict_row, connect_timeout=5) as conn:
            if not write:
                conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            elif name == 'local':
                # The lab has one wallet. Serialize reservations and projection rebuilds
                # on its transaction-scoped lock, even when Redis is unavailable.
                conn.execute('SELECT pg_advisory_xact_lock(8765)')
            if name == 'provider':
                conn.execute('SET LOCAL search_path TO provider')
            yield Session(conn)

    def pay(self, key, amount, crash=False):
        self.validate(key, amount)
        lock, owner = 'wonledger:pay:' + key, uuid4().hex
        try:
            acquired = self.redis.set(lock, owner, nx=True, ex=15)
        except RedisError:
            logging.warning('Redis unavailable, using PostgreSQL serialization')
            return super().pay(key, amount, crash)
        if not acquired:
            return 'busy'
        try:
            return super().pay(key, amount, crash)
        finally:
            try:
                self.redis.eval(UNLOCK, 1, lock, owner)
            except RedisError:
                logging.warning('Lock will expire via TTL')

    def publish_loop(self):
        while True:
            time.sleep(2)
            try:
                self.deliver()
            except Exception:
                logging.exception('Outbox sweep failed')

    def publish(self, event):
        errors = []
        self.producer.produce(TOPIC, key=event['id'].removeprefix('refund:'),
                              value=json.dumps(event),
                              on_delivery=lambda err, msg: errors.append(err))
        remaining = self.producer.flush(7)
        if remaining or errors != [None]:
            raise RuntimeError(f'Kafka delivery failed: {errors}')

    def deliver(self, fail=False, retry=False):
        # No database transaction is held during network delivery.
        with self.publish_lock:
            if retry:
                with self.tx() as db:
                    db.execute("UPDATE outbox SET status='pending', attempts=0 WHERE status='dlq'")
            with self.tx(write=False) as db:
                events = db.execute("""SELECT j.id, j.seq, j.src, j.dst, j.amount
                    FROM outbox o JOIN journal j USING(id)
                    WHERE o.status='pending' ORDER BY j.seq""").fetchall()
            for event in events:
                failed = fail
                if not fail:
                    try:
                        self.publish(event)
                    except (KafkaException, RuntimeError, BufferError):
                        logging.exception('Kafka publish failed')
                        failed = True
                with self.tx() as db:
                    if failed:
                        db.execute("""UPDATE outbox SET attempts=attempts+1,
                            status=CASE WHEN attempts>=2 THEN 'dlq' ELSE 'pending' END
                            WHERE id=? AND status='pending'""", (event['id'],))
                    else:
                        db.execute("UPDATE outbox SET status='sent' WHERE id=?", (event['id'],))

    def consume(self):
        while True:
            consumer = Consumer({**self.broker, 'group.id': 'wonledger-inbox-v1',
                                 'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
            try:
                consumer.subscribe([TOPIC])
                while True:
                    msg = consumer.poll(1)
                    if msg is None:
                        continue
                    if msg.error():
                        raise KafkaException(msg.error())
                    event = json.loads(msg.value())
                    with self.tx() as db:
                        db.execute('INSERT INTO inbox VALUES(?) ON CONFLICT DO NOTHING',
                                   (event['id'],))
                    consumer.commit(message=msg, asynchronous=False)
            except Exception:
                logging.exception('Consumer restarting from last committed offset')
                time.sleep(2)
            finally:
                consumer.close()

    def state(self):
        return {**super().state(), 'backend': 'postgres', 'auto': self.auto}
