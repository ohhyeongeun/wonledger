from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4
import json
import os

from ledger import Ledger

ROOT = Path(__file__).parent
MESSAGES = dict(busy='같은 거래를 처리 중입니다.', paid='결제 완료', interrupted='승인 후 중단 · 복구를 실행하세요.',
                duplicate='이미 처리한 거래입니다.', stale='다른 요청이 인계했습니다.',
                refunded='지갑에 환불했습니다.')


def action(book, body):
    op = body.get('op')
    key = body.get('key', uuid4().hex[:10])
    amount = body.get('amount')
    if op in ('pay', 'crash'):
        return MESSAGES[book.pay(key, amount, op == 'crash')]
    if op == 'race':
        with ThreadPoolExecutor(10) as pool:
            results = list(pool.map(lambda _: book.pay(key, amount), range(10)))
        return f"동시 요청 10건 중 {results.count('paid')}건 반영"
    if op == 'recover':
        count = 0
        for row in book.state()['orders']:
            if row['state'] == 'reserved':
                count += book.pay(row['id'], row['amount']) == 'paid'
        return f'{count}건 복구 완료'
    if op == 'refund' and isinstance(key, str):
        return MESSAGES[book.refund(key)]
    if op in ('drift', 'repair'):
        book.drift(op == 'repair')
    elif op in ('send', 'fail', 'retry'):
        book.deliver(op == 'fail', op == 'retry')
    elif op == 'rebuild':
        book.rebuild()
    else:
        raise ValueError('지원하지 않는 작업입니다.')
    return '처리했습니다.'


class Handler(BaseHTTPRequestHandler):
    def reply(self, data, mime='application/json', code=200):
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.send_response(code)
        self.send_header('Content-Type', mime + '; charset=utf-8')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == '/api/state':
            return self.reply(self.server.book.state())
        if self.path == '/':
            return self.reply((ROOT / 'web/index.html').read_bytes(), 'text/html')
        self.send_error(404)

    def do_POST(self):
        expected = self.headers.get('Host')
        allowed = {f'{host}:{self.server.server_port}' for host in ('127.0.0.1', 'localhost')}
        if (self.path != '/api/action' or expected not in allowed
                or self.headers.get('Origin', 'http://' + expected) != 'http://' + expected
                or self.headers.get_content_type() != 'application/json'):
            return self.send_error(403)
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= 4096:
                raise ValueError('요청 크기를 확인하세요.')
            body = json.loads(self.rfile.read(length))
            if not isinstance(body, dict):
                raise ValueError('JSON 객체가 필요합니다.')
            self.reply(dict(message=action(self.server.book, body)))
        except ValueError as exc:
            self.reply(dict(message=str(exc)), code=400)


if __name__ == '__main__':
    host = os.getenv('BIND_ADDRESS', '127.0.0.1')
    with ThreadingHTTPServer((host, int(os.getenv('PORT', 8765))), Handler) as server:
        if os.getenv('DATABASE_URL'):
            from stack import PostgresLedger
            server.book = PostgresLedger()
        else:
            server.book = Ledger(os.getenv('LEDGER_DIR', ROOT / 'data'))
        print(f'http://127.0.0.1:{server.server_port}', flush=True)
        server.serve_forever()
