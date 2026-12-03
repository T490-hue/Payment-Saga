# Distributed Payment Saga

Payment Saga is a money-transfer backend built from four small Go services: an orchestrator, a wallet, a risk service and a notification service.

Moving money looks simple until the steps live in different services. A single transfer has to check the sender's balance, hold the money, ask a risk service for approval, pay the receiver, and tell the user about it. Each service has its own database, so no single database transaction can cover all of them. That raises the real questions:

What if the server crashes after the money is held but before it is sent?
What if the client's request times out and it sends the same transfer again?
What if the risk service says no after the money is already held?
What if the notification service is down at the moment the transfer completes?

This project answers those with the saga pattern. An orchestrator walks each transfer through a series of steps and saves its progress in Postgres before every call to another service. If something fails after the money is held, the orchestrator runs a compensating step, releasing the hold, to undo it. If the orchestrator itself crashes, a recovery loop finds unfinished transfers and continues them from where they stopped. Every request carries an idempotency key, so a repeated request returns the original transfer instead of creating a second one.

I tested these behaviours with an end-to-end suite and a load test. Highlights:

I killed the orchestrator in the middle of a transfer and restarted it. The transfer finished, and the sender was debited exactly once.
20 simultaneous requests with the same key all returned the same transfer.
A transfer still completed while the notification service was down, and its event was delivered when the service came back.
After 2,650 transfers under load, total money across all accounts was unchanged and no holds were left pending.


## Services

| Service | Port | Owns | Role |
|---|---|---|---|
| orchestrator | 8090 | `orchestrator_db` (sagas, outbox) | Public API, saga state machine, crash recovery, outbox relay |
| wallet | 8081 | `wallet_db` (accounts, reservations, ledger) | Hold / commit / release money |
| risk | 8082 | `risk_db` | Approve or decline (fraud account, > 1,000,000 cents) |
| notification | 8083 | `notification_db` | Consumes events from RabbitMQ |

> **Honest note on "database per service":** in `docker-compose.yml` all four
> logical databases live on **one Postgres container** to keep local setup light.
> They are separate databases with separate connection strings and no
> cross-database queries, so moving each to its own server is a config change.

## State machine

```
started ──reserve ok──► reserved ──risk approves──► risk_approved ──wallet commit──► committed
   │                       │
   │ wallet rejects        └─risk declines──► compensating ──wallet release──► compensated
   ▼
 failed
```

Rules the orchestrator follows:

* Each transition is a **compare-and-set** (`UPDATE ... WHERE status = <old>`), so the
  request handler, the recovery worker and a second replica can never both advance one saga.
* Downstream result **inconclusive** (timeout, 5xx): keep the state and retry later. Never guess.
* Downstream **rejects** (4xx business error): act on it (fail or compensate). Never retried.
* Once risk has approved, the saga only moves **forward**. A flaky commit is retried, not compensated,
  because the wallet may already have moved the money.

## Run it

Prerequisites: Docker with Compose v2 (`docker compose version`), `curl`, `jq`.
Optional: [k6](https://k6.io/docs/get-started/installation/) for load tests.

```bash
git clone https://github.com/T490-hue/Payment-Saga.git
cd Payment-Saga
docker compose up -d --build          # first build takes a few minutes
curl http://localhost:8090/health     # {"status":"ok"}
```

Send a transfer:

```bash
curl -s -X POST http://localhost:8090/v1/transfers \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: my-first-transfer" \
  -d '{"from_account_id":"alice","to_account_id":"bob","amount_cents":500,"currency":"USD"}'
```

Repeat the exact command: same saga id comes back, HTTP 200 instead of 201, no second debit.

Inspect balances and the notification:

```bash
curl http://localhost:8081/v1/accounts/alice -H "X-Internal-Token: dev-internal-token"
curl http://localhost:8081/v1/audit          -H "X-Internal-Token: dev-internal-token"
curl http://localhost:8083/v1/notifications/<SAGA_ID> -H "X-Internal-Token: dev-internal-token"
```

RabbitMQ UI: http://localhost:15672 (guest / guest).

Reset everything (also re-runs `scripts/schema.sql`): `docker compose down -v`.

## Tests

```bash
bash scripts/run-all-tests.sh       # end-to-end: happy path, risk decline, fraud, insufficient funds,
                                    # unknown destination, idempotency (+ concurrent duplicates),
                                    # crash recovery, notification outage, DLQ, load test, invariants
bash scripts/demo-recovery.sh       # just the crash-recovery proof
bash scripts/verify-balances.sh     # just the wallet invariants
k6 run scripts/load-test.js         # load; follow with verify-balances.sh
```

`verify-balances.sh` checks three things: total money == seed total, `reserved` equals the
sum of pending holds, and **no hold is left pending** once the system is idle. (A conservation
check on the total alone cannot detect a hold that is stuck forever.)


## Layout

```
cmd/{orchestrator,wallet,risk,notification}/main.go
internal/saga     shared types + terminal-state helper
internal/mq       RabbitMQ topology, confirmed publisher, reconnecting consumer
internal/store    optional Redis cache for terminal idempotency results
internal/auth     shared-secret middleware (fails closed)
scripts/          schema, end-to-end tests, load tests, invariant checker
```
