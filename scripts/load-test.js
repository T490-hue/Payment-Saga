/**
 * k6 load test - concurrent transfers between alice, bob and carol.
 * Run:   k6 run scripts/load-test.js          (stack must be up)
 * Then:  bash scripts/verify-balances.sh      (conservation + no leaked holds)
 */
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const committed = new Counter('transfers_committed');
const rejected = new Counter('transfers_rejected');
const inflight = new Counter('transfers_inflight');
const sagaDuration = new Trend('saga_duration_ms', true);

export const options = {
  scenarios: {
    load: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '10s', target: 10 },
        { duration: '40s', target: 10 },
        { duration: '10s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    transfers_committed: ['count>0'],
    saga_duration_ms: ['p(95)<3500'],
  },
};

const BASE = __ENV.BASE_URL || 'http://localhost:8090';
const ACCOUNTS = ['alice', 'bob', 'carol'];
const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];

export default function () {
  const from = pick(ACCOUNTS);
  let to = pick(ACCOUNTS);
  while (to === from) to = pick(ACCOUNTS);

  const start = Date.now();
  const res = http.post(
    `${BASE}/v1/transfers`,
    JSON.stringify({
      from_account_id: from,
      to_account_id: to,
      amount_cents: Math.floor(Math.random() * 500) + 1,
      currency: 'USD',
    }),
    {
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `load-${__VU}-${__ITER}-${Date.now()}` },
      timeout: '30s',
    }
  );
  sagaDuration.add(Date.now() - start);

  check(res, { 'status is 201 or 202': (r) => r.status === 201 || r.status === 202 });

  try {
    const body = JSON.parse(res.body);
    if (body.status === 'committed') committed.add(1);
    else if (body.status === 'compensated' || body.status === 'failed') rejected.add(1);
    else inflight.add(1);
  } catch (_) {}
  sleep(0.1);
}
