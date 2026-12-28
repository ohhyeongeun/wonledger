# WonLedger · 가상 결제 실험실

[![tests](https://github.com/ohhyeongeun/wonledger/actions/workflows/tests.yml/badge.svg)](https://github.com/ohhyeongeun/wonledger/actions/workflows/tests.yml) · [MIT](LICENSE)

같은 주문을 10번 동시에 결제하면 지갑에서 얼마가 빠질까요? 50만 원이 든 가상 지갑으로 중복 요청, 승인 후 장애, 정산 오차를 직접 재현하고 복구하는 로컬 실습 앱입니다.

![은행에 1원 오차를 추가한 결제 실험 화면](web/demo.png)

## Docker Compose로 시작하기

Docker Compose v2가 설치된 환경에서 실행합니다.

```sh
git clone https://github.com/ohhyeongeun/wonledger.git
cd wonledger
docker compose up --build -d --wait
```

기존 저장소에서는 `git pull --ff-only` 후 마지막 명령만 실행하세요. [결제 실험실](http://127.0.0.1:8765) 상단에 PostgreSQL · Redis · Kafka가 표시됩니다. 앱과 데이터 서비스가 모두 준비될 때까지 첫 실행에는 시간이 걸릴 수 있습니다.

| 구성 | 역할 |
| --- | --- |
| PostgreSQL 16 | 주문, 원장, 잔액, Outbox, Inbox를 저장합니다. 모의 결제사와 은행에는 provider 스키마와 별도 트랜잭션을 사용합니다. |
| Redis 7 | 주문 키로 SET NX EX 15를 실행하고 Lua로 소유자가 일치할 때만 잠금을 해제합니다. Redis 장애 시 DB의 잠금과 고유 키로 중복 처리를 방어합니다. |
| Apache Kafka 3.9.1 | 단일 KRaft 브로커에서 wonledger.payments.v1 토픽의 결제와 환불 이벤트를 전달합니다. |
| Python 앱 | API와 대시보드, Outbox 발행 스레드와 Kafka 소비자를 함께 실행합니다. |

### 이벤트 흐름 확인

1. **동시 요청 × 10**을 실행하고 원장에 출금 한 건이 추가되는지 확인합니다.
2. 앱이 2초마다 Outbox를 조회합니다. Kafka 승인 후 전송 완료로 표시하고 소비자가 PostgreSQL 수신함을 커밋한 뒤 오프셋을 커밋합니다. 대시보드는 3초마다 갱신됩니다.
3. **환불**을 누르면 같은 주문 키로 역분개 이벤트가 발행됩니다. 다음 명령으로 브로커에서 두 메시지를 직접 읽을 수 있습니다.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic wonledger.payments.v1 --from-beginning --max-messages 2
```

전송 보장은 at-least-once입니다. 재발행이나 재수신 시 Inbox의 이벤트 ID 고유 키로 중복을 제거합니다. 전송 실패 3회 후 PostgreSQL Outbox의 dlq 상태로 격리합니다. 수동 실패 실험은 프로젝트 폴더의 `.env`에 `AUTO_PUBLISH=0`을 설정한 후 Compose 시작 명령을 다시 실행하세요. 자동 전송으로 돌아가려면 값을 1로 바꿔 다시 실행합니다.

### 운영 명령

```sh
docker compose ps
docker compose logs -f app
docker compose down
```

종료해도 PostgreSQL과 Kafka의 명명된 볼륨은 유지됩니다. SQLite 데이터와 Compose 데이터는 독립적입니다. 앱 포트만 127.0.0.1에 공개합니다. 고정된 실습용 DB 암호와 내부 평문 연결을 사용하므로 개인 개발 환경에서만 사용하세요. 실제 결제사나 은행에는 연결하지 않습니다.

[GitHub Actions](.github/workflows/tests.yml)는 빈 Compose 프로젝트에서 [통합 테스트](smoke.py)를 실행합니다. 테스트는 초기 잔액을 가정하며 거래를 생성하므로 기존 실습 데이터에 실행하지 마세요.

## SQLite로 가볍게 실행하기

Python 3.12 이상과 SQLite 3.35 이상이 필요합니다. Python 표준 라이브러리만 사용합니다.

```sh
git clone https://github.com/ohhyeongeun/wonledger.git
cd wonledger
python -m unittest -v
python server.py
```

[실험실 열기](http://127.0.0.1:8765) · 종료하려면 Ctrl+C를 누릅니다. 거래는 재시작 후에도 유지됩니다. 새 실습을 시작하려면 서버를 종료하고 환경 변수 `LEDGER_DIR`에 새 폴더 경로를 지정하세요. 포트는 `PORT`로 변경합니다.

## 실험 순서

새 지갑에서 기본 금액 23,400원을 그대로 두고 순서대로 실행하세요. 전송 실패 단계는 SQLite 또는 수동 전송 모드에서 진행합니다.

| 조작 | 확인할 결과 |
| --- | --- |
| 동시 요청 × 10 | 원장에 한 건만 추가되고 사용 가능 잔액은 476,600원입니다. |
| 승인 직후 중단 | 추가로 23,400원이 예약됩니다. 결제사와 은행에는 기록이 있지만 원장에는 누락으로 표시됩니다. |
| 거래 복구 | 예약이 풀리며 원장에 한 건이 추가됩니다. 사용 가능 잔액은 453,200원 그대로입니다. |
| 은행에 1원 오차 추가 → 은행 기록 복원 | 은행 금액만 23,401원으로 바뀌었다가 결제사 금액으로 돌아옵니다. |
| 전송 실패 3회 → 격리 해제 후 전송 | 대기 이벤트 두 건이 격리된 뒤 수신함으로 전달됩니다. |
| 한 건 환불 → 원장에서 잔액 재계산 | 원래 기록을 보존한 채 반대 방향 거래를 추가합니다. 재계산 후에도 잔액은 476,600원입니다. |

## 공통 원리와 SQLite 구현

1. **예약** — [Ledger.claim](ledger.py)은 SQLite의 BEGIN IMMEDIATE 또는 PostgreSQL의 트랜잭션 단위 advisory lock으로 단일 지갑의 쓰기를 직렬화합니다. 지갑 잔액에서 미완료 예약을 빼고 새 결제 가능 여부를 판단합니다. 같은 키에 다른 금액을 보내면 거부합니다.
2. **승인** — 로컬 트랜잭션을 닫은 뒤 별도 트랜잭션에서 모의 승인과 은행 기록을 저장합니다. 주문 키의 유일성 제약이 중복 승인을 막습니다.
3. **확정** — 재시도마다 증가하는 토큰을 검사해 이전 작업자의 쓰기를 거절합니다. 주문 상태, 원장, 잔액, Outbox를 하나의 트랜잭션으로 함께 커밋합니다. 하나라도 실패하면 모두 롤백됩니다.
4. **검증** — 한 거래의 출금과 입금을 같은 금액으로 저장하고 entries 뷰에서 음수와 양수 두 행으로 펼칩니다. 트리거가 원장 수정과 삭제를 차단합니다. 합계가 0이어도 누락은 있을 수 있어 거래 키별로 세 기록을 비교합니다.

## API로 재시도하기

[서버](server.py)의 `GET /api/state`에서 현재 상태를 확인합니다. 아래 요청을 두 번 보내도 출금은 한 번입니다.

```sh
curl -H 'Content-Type: application/json' -d '{"op":"pay","key":"coffee-001","amount":4500}' http://127.0.0.1:8765/api/action
```

키는 영문자, 숫자, 밑줄, 하이픈으로 1~64자입니다. opening은 예약어입니다. 키를 생략하면 호출마다 새 주문으로 처리합니다. 화면의 일반 결제도 클릭마다 새 주문입니다.

## 실습 범위

- 실제 돈이나 개인정보를 입력하지 마세요. 인증이 없는 단일 사용자용 시뮬레이터입니다. 루프백에서만 실행하세요.
- 승인 후 중단은 마지막 커밋 직전에 처리를 멈추는 방식입니다. 복구는 미완료 주문을 동일한 키로 재승인하고 확정합니다.
- 대사는 승인 원금 기준입니다. 환불은 내부 지갑 역분개로 한정합니다. 은행 기록 복원은 모의 데이터에 주입한 오차를 되돌립니다.
- 결제사와 은행은 하나의 모의 DB에서 함께 갱신됩니다. 두 DB의 조회 시점이 달라 처리 중에는 일시적인 불일치가 나타날 수 있습니다.
- SQLite 모드에서는 로컬 테이블로 이벤트 전송을 시뮬레이션합니다. Compose 모드의 [서비스 연동 코드](stack.py)와 [PostgreSQL 스키마](postgres.sql)는 별도로 관리합니다.

독립적으로 작성한 학습용 프로젝트입니다. 변경을 제안할 때는 재현 절차와 테스트를 함께 올려 주세요.
