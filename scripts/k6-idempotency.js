// 50% of requests replay one shared idempotency key (cache/dedup path); the rest are new.
// Compare:  IDEMPOTENCY_CACHE=redis    docker compose up -d orchestrator && k6 run scripts/k6-idempotency.js
//           IDEMPOTENCY_CACHE=postgres docker compose up -d orchestrator && k6 run scripts/k6-idempotency.js
// Report YOUR measured http_req_duration p(95) for both. No numbers are hard-coded in this repo.
import http from 'k6/http';
import { check } from 'k6';

export const options = { vus: 20, duration: '30s' };

const BASE = __ENV.BASE_URL || 'http://localhost:8090';
const SHARED_KEY = `bench-retry-${Date.now()}`;

export default function () {
  const key = Math.random() < 0.5 ? SHARED_KEY : `bench-${Date.now()}-${Math.random()}`;
  const res = http.post(
    `${BASE}/v1/transfers`,
    JSON.stringify({ from_account_id: 'alice', to_account_id: 'bob', amount_cents: 100, currency: 'USD' }),
    { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': key } }
  );
  check(res, { 'created or replayed': (r) => r.status === 200 || r.status === 201 });
}
