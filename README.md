# Payment Saga

Four small Go services that move money between accounts without a shared transaction.
A transfer touches the wallet, a risk check and a notification, and each of those owns
its own database, so no single database transaction can cover them. An **orchestrator**
coordinates the steps as a **saga**: it records its progress in Postgres before every
call to another service, and when a later step fails it undoes the earlier ones with a
compensating call.

**Stack:** Go, Gin, PostgreSQL, Redis, RabbitMQ, Docker Compose, k6

## Why I built this

Most backend projects I had seen rely on one database transaction for correctness.
I wanted to work on the harder case: several services that can each fail on their own,
with nothing to roll everything back. Payments are a good fit because mistakes show up
immediately in the balances. Money that disappears, appears twice or stays stuck can be
checked with a script, so the tests below check numbers instead of just claiming the
system works.

The questions the project is built around:

- What if the server crashes after the money is held but before it is sent?
- What if a client times out and sends the same transfer again?
- What if the risk check says no after the money is already held?
- What if the notification service is down when a transfer completes?

## Contents

- [How the services work together](#how-the-services-work-together)
- [How a transfer works](#how-a-transfer-works)
- [Quick start](#quick-start)
- [API](#api)
- [What I tested and the outputs](#what-i-tested-and-the-outputs)
- [Configuration](#configuration)
- [Project layout](#project-layout)
- [Notes](#notes)

## How the services work together

The client only ever talks to the **orchestrator**. It never calls the wallet, risk or
notification services directly.

1. The client sends `POST /v1/transfers` to the orchestrator (port 8090) with an
   `Idempotency-Key` header.
2. The orchestrator saves a new saga row in its own database with the status `started`.
3. It calls the **wallet** (port 8081) to reserve the money. The wallet holds the amount
   on the sender's account.
4. It calls the **risk** service (port 8082). Risk answers approved or declined.
5. If risk approved, the orchestrator tells the wallet to commit, which pays the receiver.
   If risk declined, it tells the wallet to release, which gives the held money back to the sender.
6. The orchestrator saves the final status and an event row in one database transaction.
7. A background loop in the orchestrator publishes that event to **RabbitMQ**. The
   **notification** service (port 8083) reads it from the queue and stores it. This happens
   after the transfer is already final, so a slow or stopped notification service does not
   change the transfer.

Each service has its own database. Postgres runs as one container with four separate
databases (`orchestrator_db`, `wallet_db`, `risk_db`, `notification_db`), and each service
connects only to its own. Redis is used only to cache finished idempotency results.

| Service | Port | Responsibility |
|---|---|---|
| orchestrator | 8090 | Public API, saga state machine, crash recovery, event publishing |
| wallet | 8081 | Holds, commits and releases money; owns account balances |
| risk | 8082 | Approves or declines a transfer |
| notification | 8083 | Reads transfer events from RabbitMQ and stores them |

## How a transfer works

```
started --> reserved --> risk_approved --> committed
               |
               +-- risk declines --> compensating --> compensated

started --> failed          (wallet refuses the hold, e.g. insufficient funds)
```

1. **Reserve.** The wallet moves the amount from the sender's available balance into
   reserved. The money is held but has not reached the receiver.
2. **Risk check.** Risk declines the `fraud` account and any amount above 1,000,000 cents.
3. **Commit.** The wallet moves the held amount to the receiver. If risk declined, the
   orchestrator calls **release** instead and the held amount goes back to the sender.
4. **Notify.** The final status and an event are written in one database transaction
   (the outbox). A background loop publishes the event to RabbitMQ and the notification
   service stores it.

Every request carries an `Idempotency-Key` header. The saga row is inserted first with a
unique key, so a repeated key returns the existing transfer. A recovery loop checks every
2 seconds for unfinished sagas that have not changed for 10 seconds and continues them.

## Quick start

Requirements: Docker with Compose v2, `curl`, `jq`. On Windows use a WSL terminal.
[k6](https://k6.io/docs/get-started/installation/) is only needed for the load test.

```bash
git clone https://github.com/T490-hue/Payment-Saga.git
cd Payment-Saga
docker compose up -d --build
curl http://localhost:8090/health        # {"status":"ok"}
```

Send a transfer:

```bash
curl -s -X POST http://localhost:8090/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: my-first-transfer" \
  -d '{"from_account_id":"alice","to_account_id":"bob","amount_cents":500,"currency":"USD"}'
```

Check a balance:

```bash
curl http://localhost:8081/v1/accounts/alice -H "X-Internal-Token: dev-internal-token"
```

Seed accounts (cents): `alice` 5,000,000, `bob` 5,000,000, `carol` 1,000,000, `fraud` 5,000,000.
RabbitMQ UI: http://localhost:15672 (guest / guest). Stop and wipe data: `docker compose down -v`.

## API

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/transfers` | Header `Idempotency-Key` required. Body: `from_account_id`, `to_account_id`, `amount_cents`, `currency` (3 letters) |
| GET | `/v1/transfers/:id` | One transfer |
| GET | `/v1/transfers` | Latest 50 |
| GET | `/health` | Health check |

| Code | Meaning |
|---|---|
| 201 | Transfer committed |
| 200 | Repeat of a request that already committed |
| 202 | Still in progress, retry with the same key |
| 422 | Failed or compensated, or the key was reused with a different body |
| 400 | Invalid request |

Wallet, risk and notification endpoints require the `X-Internal-Token` header.

## What I tested and the outputs

Everything here was run against the full Docker Compose stack on a Windows laptop with
Docker through WSL, using:

```bash
bash scripts/run-all-tests.sh
```

The suite has 13 numbered tests (test 10 has two checks) and finished with:

```
  PASSED: 14   FAILED: 0
```

Output of each test, copied from the run:

### 1. Normal transfer

alice sends 500 cents to bob.

```
{"id":"fe1c6dbb-68fe-454f-a769-e7c4fa8acf56","from_account_id":"alice","to_account_id":"bob","amount_cents":500,"currency":"USD","status":"committed","idempotency_key":"t-happy-1796278214"}
  PASS  committed, 201
```

### 2. Risk declines a large amount

alice sends 1,500,000 cents. The hold is placed, risk says no, and the hold is released.

```
  PASS  compensated (hold released)
```

### 3. Risk declines the fraud account

alice sends 500 cents to `fraud`.

```
  PASS  compensated
```

### 4. Insufficient funds

carol (balance 1,000,000) tries to send 9,999,999. No hold is placed.

```
  PASS  failed (no hold placed), answered in 0s
```

### 5. Destination account does not exist

alice sends to `nobody`. The wallet refuses before holding anything, so no money can vanish.

```
  PASS  failed
```

### 6. Same idempotency key sent twice

```
  PASS  same saga 91a7737a-fac9-45f4-97d1-3629f4371c2e (201 then 200)
```

Both requests returned the same saga id. The first returned HTTP 201, the repeat returned 200.

### 7. Same key, different amount

```
  PASS  422 key reuse rejected
```

### 8. 20 parallel requests with the same key

```
  PASS  all 20 responses refer to ONE saga
```

### 9. Crash recovery

The orchestrator is started with `PAUSE_AFTER=reserved`, so it stalls right after the wallet
hold. A transfer is sent, the orchestrator is killed and restarted, and the same key is sent
again until the transfer finishes. Run on its own with `bash scripts/demo-recovery.sh`.

```
=== Crash Recovery Demo (key: recovery-demo-1796278215) ===
alice total before: 5005165
1. Start orchestrator with PAUSE_AFTER=reserved (stalls right after the wallet hold)...
2. Send the transfer in the background; it will stall at 'reserved'...
   pending holds in wallet: 1 (alice's money is held, Bob has not received it)
3. Killing orchestrator (simulated crash)...
4. Restarting orchestrator (no pause)...
5. Replaying the SAME idempotency key until the recovery worker finishes the saga (max ~60s)...
   attempt 1: status=reserved
   attempt 2: status=reserved
   attempt 3: status=reserved
   attempt 4: status=committed
{
  "id": "f01e38c0-ebb9-4b2f-ba10-1ebba387b584",
  "from_account_id": "alice",
  "to_account_id": "bob",
  "amount_cents": 1000,
  "currency": "USD",
  "status": "committed",
  "idempotency_key": "recovery-demo-1796278215"
}
alice total after: 5004165  (expected 5004165)
PASS: saga committed exactly once after crash recovery
```

Alice's total dropped by exactly 1,000.

### 10. Notification service down

The notification service is stopped, a transfer is sent, then the service is started again.

```
  PASS  committed with notification service DOWN
  PASS  event delivered after notification came back
```

### 11. Dead-letter queue

An invalid message (`not-json`) is published straight to RabbitMQ. The consumer cannot read it,
RabbitMQ redelivers it, and after the delivery limit it moves to `notification.transfer.dlq`.
The test checks that the queue count goes up.

```
  PASS  poison message dead-lettered (DLQ 1 -> 2)
```

### 12. Load test

`k6 run scripts/load-test.js`: 10 virtual users for 60 seconds (10 s ramp up, 40 s steady,
10 s ramp down), random transfers of 1 to 500 cents between alice, bob and carol.

```
     ✓ status is 201 or 202

     checks.........................: 100.00% 2650 out of 2650
     http_req_duration..............: avg=87.96ms  min=25.31ms  med=85.09ms  max=274.97ms p(90)=124.97ms p(95)=139.78ms
   ✓ http_req_failed................: 0.00%   0 out of 2650
     http_reqs......................: 2650    44.112704/s
   ✓ saga_duration_ms...............: avg=88.14ms  min=25ms     med=85ms     max=275ms    p(90)=125ms    p(95)=140ms
   ✓ transfers_committed............: 2650    44.112704/s

running (1m00.1s), 00/10 VUs, 2650 complete and 0 interrupted iterations
  PASS  k6 thresholds met
```

| Metric | Value |
|---|---|
| Requests | 2,650 |
| Committed | 2,650 |
| Failed requests | 0 (0.00%) |
| Throughput | about 44 requests/second |
| Response time, median / p95 / max | 85 ms / 140 ms / 275 ms |

These figures depend on the machine they were run on.

### 13. Wallet balance check

After the load test, `scripts/verify-balances.sh` waits for unfinished sagas to finish and
checks the wallet:

```
  Account       Available       Reserved          Total
  alice           4985408              0        4985408
  bob             5003908              0        5003908
  carol           1010684              0        1010684
  fraud           5000000              0        5000000

  PASS 1: total 16000000 == seed 16000000
  PASS 2: reserved 0 == pending holds 0
  PASS 3: no leaked holds
```

The three checks are: total money equals the starting total, the reserved balances match the
pending holds, and no holds are left pending. The balances include every earlier test in the
same run, which is why they differ from the starting values.


## Project layout

```
cmd/
  orchestrator/   public API, saga engine, recovery loop, outbox relay
  wallet/         holds, commits, releases, audit
  risk/           approve / decline rules
  notification/   RabbitMQ consumer and notification lookup
internal/
  saga/           shared types and statuses
  mq/             RabbitMQ topology, publisher, consumer
  store/          Redis cache for finished idempotency results
  auth/           internal token check
scripts/
  schema.sql          databases and tables
  run-all-tests.sh    end-to-end suite
  demo-recovery.sh    crash recovery demo
  verify-balances.sh  wallet balance checks
  load-test.js        k6 load test
  k6-idempotency.js   k6 script for idempotency lookups
```

## Notes

- The client-facing API has no authentication. Only the internal service endpoints use the shared token.
- Events are delivered at least once, so a duplicate is possible. The notification service ignores duplicates (unique on saga id and event type).
- The token and database passwords in `docker-compose.yml` are for local development only.
