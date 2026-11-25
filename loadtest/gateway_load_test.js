// k6 load test for the gateway-mesh API. Run via `make load-test` (spins
// this up inside the grafana/k6 container on the docker-compose network)
// or `BASE_URL=http://localhost:8080 k6 run loadtest/gateway_load_test.js`
// if you have k6 installed locally.
//
// Methodology, read before tuning the numbers below:
//
// This models two distinct load shapes, not one flat "hit everything as
// fast as possible" loop, because they exercise different parts of the
// system and different SLOs:
//
//   1. "steady_state" - a ramping number of concurrent *sessions* (login,
//      check wallet, deposit, occasionally pay an invoice) held for a
//      few minutes. This is what "peak traffic on a normal day" looks
//      like, and it's what the p95/p99 latency SLOs in
//      deploy/observability/alert_rules.yml are meant to hold under.
//   2. "spike" - a fast ramp to a much higher VU count for a short burst.
//      This is deliberately meant to overwhelm the Redis-backed token
//      bucket (pkg/ratelimit) and, if a downstream dependency is also
//      struggling, trip the gRPC circuit breakers (pkg/resilience). A
//      spike run producing some 429s and 503s is the system working
//      correctly (rejecting excess load instead of falling over), not a
//      bug - see the separate, looser thresholds on that scenario below.
//
// Scale: this runs tens to a few hundred VUs, intentionally sized for a
// laptop or CI runner. Getting to genuinely "millions of requests" load
// is not a bigger number in this file - a single machine cannot generate
// that traffic without becoming the bottleneck itself (its own NIC/socket
// limits, not the system under test), and testing "my laptop against
// itself" doesn't tell you anything about production capacity anyway.
// The real path from here to a million-RPS-class test is horizontal:
// k6 Cloud or a self-hosted fleet of k6 runners (k6 supports distributed
// execution natively), each driving a slice of VUs against a real
// multi-replica deployment (see deploy/k8s - the gateway and wallet HPAs
// are sized with exactly this in mind), with Grafana/Prometheus watching
// the system side while k6 watches the client side.

import http from 'k6/http';
import { check, group, sleep } from 'k6';
import { Trend, Rate, Counter } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const BASE_URL = __ENV.BASE_URL || 'http://gateway-service:8080';

// Per-operation metrics, in addition to k6's built-in http_req_duration -
// the aggregate number hides which specific endpoint degrades first.
const loginLatency = new Trend('login_latency', true);
const depositLatency = new Trend('deposit_latency', true);
const payInvoiceLatency = new Trend('pay_invoice_latency', true);
const rateLimited = new Rate('rate_limited_responses');
const registrationErrors = new Counter('setup_registration_errors');

const USER_POOL_SIZE = 50;

export const options = {
  scenarios: {
    steady_state: {
      executor: 'ramping-vus',
      exec: 'steadyStateSession',
      startVUs: 0,
      stages: [
        { duration: '30s', target: 20 },  // ramp up
        { duration: '2m', target: 20 },   // hold - this is the number the SLOs below judge
        { duration: '30s', target: 0 },   // ramp down
      ],
      gracefulRampDown: '10s',
    },
    spike: {
      executor: 'ramping-vus',
      exec: 'spikeSession',
      startVUs: 0,
      startTime: '3m30s', // runs after steady_state finishes, so the two don't fight over the same rate-limit budget
      stages: [
        { duration: '5s', target: 150 },  // fast, deliberate overload
        { duration: '20s', target: 150 },
        { duration: '10s', target: 0 },
      ],
      gracefulRampDown: '5s',
    },
  },
  thresholds: {
    // Steady state must hold the SLO. Tag-scoped so the spike scenario's
    // expected degradation doesn't pollute this check.
    'http_req_duration{scenario:steady_state}': ['p(95)<500'],
    'http_req_failed{scenario:steady_state}': ['rate<0.01'],
    'login_latency{scenario:steady_state}': ['p(95)<300'],
    'deposit_latency{scenario:steady_state}': ['p(95)<400'],
    // Spike thresholds are informational, not pass/fail: some 429/503 here
    // is the rate limiter and circuit breakers doing their job.
    'http_req_duration{scenario:spike}': ['p(95)<2000'],
  },
};

// setup() runs once, registering a fixed pool of "returning users" so the
// main scenario spends its time on login+wallet+billing traffic - the
// realistic shape - instead of paying registration's cost (bcrypt hash +
// DB write + Kafka publish) on every single iteration.
export function setup() {
  const users = [];
  for (let i = 0; i < USER_POOL_SIZE; i++) {
    const email = `loadtest-user-${i}-${Date.now()}@example.com`;
    const password = 'loadtest-password-1';
    const res = http.post(
      `${BASE_URL}/api/v1/auth/register`,
      JSON.stringify({ name: `Load Test User ${i}`, email, password }),
      { headers: { 'Content-Type': 'application/json' } }
    );
    if (res.status !== 201) {
      registrationErrors.add(1);
      continue;
    }
    users.push({ email, password });
  }
  if (users.length === 0) {
    throw new Error('setup: failed to register any load-test users, aborting run');
  }
  return { users };
}

// acceptRateLimited: the spike scenario deliberately overwhelms the
// per-IP rate limiter (pkg/ratelimit) on purpose, including on this
// public endpoint (auth/login is rate-limited too - it's the classic
// credential-stuffing target, so that's correct). A 429 during spike is
// the system working, not a failed login attempt - counting it as a hard
// check failure there would make the load test's own pass/fail signal
// lie about what actually broke.
function login(user, acceptRateLimited) {
  const res = http.post(
    `${BASE_URL}/api/v1/auth/login`,
    JSON.stringify({ email: user.email, password: user.password }),
    { headers: { 'Content-Type': 'application/json' }, tags: { name: 'login' } }
  );
  loginLatency.add(res.timings.duration);
  rateLimited.add(res.status === 429);
  if (acceptRateLimited) {
    check(res, { 'login: 200 or 429': (r) => r.status === 200 || r.status === 429 });
  } else {
    check(res, { 'login: 200': (r) => r.status === 200 });
  }
  if (res.status !== 200) return null;
  return res.json('access_token');
}

function authHeaders(token, idemKey) {
  const h = { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` };
  if (idemKey) h['Idempotency-Key'] = idemKey;
  return h;
}

// Unique per logical operation attempt (VU + iteration + a monotonic
// counter), not per HTTP retry - so a k6 retry of the same logical
// deposit intentionally reuses the key (that's the whole point of
// idempotency keys) while two different deposits never collide.
let idemCounter = 0;
function idemKey(op) {
  idemCounter += 1;
  return `loadtest-${__VU}-${__ITER}-${op}-${idemCounter}`;
}

function getOrCreateWallet(token) {
  let res = http.get(`${BASE_URL}/api/v1/wallets/me`, { headers: authHeaders(token) });
  if (res.status === 200) return res.json('id');

  res = http.post(`${BASE_URL}/api/v1/wallets`, JSON.stringify({ currency: 'USD' }), {
    headers: authHeaders(token),
  });
  check(res, { 'create wallet: 201': (r) => r.status === 201 });
  return res.status === 201 ? res.json('id') : null;
}

// One realistic user session: log in, look at your profile, touch your
// wallet, occasionally issue and pay an invoice. This is the traffic
// shape the steady-state scenario holds for its duration.
export function steadyStateSession(data) {
  const user = data.users[__VU % data.users.length];

  group('login', () => {
    const token = login(user);
    if (!token) return;

    group('profile', () => {
      const res = http.get(`${BASE_URL}/api/v1/users/me`, { headers: authHeaders(token) });
      check(res, { 'profile: 200': (r) => r.status === 200 });
    });

    group('wallet', () => {
      const walletId = getOrCreateWallet(token);
      if (!walletId) return;

      const depRes = http.post(
        `${BASE_URL}/api/v1/wallets/${walletId}/deposit`,
        JSON.stringify({ amount_cents: 500 }),
        { headers: authHeaders(token, idemKey('deposit')), tags: { name: 'deposit' } }
      );
      depositLatency.add(depRes.timings.duration);
      rateLimited.add(depRes.status === 429);
      check(depRes, { 'deposit: 200': (r) => r.status === 200 });

      // Occasional withdraw - some of these are expected to 409
      // (insufficient funds) under sustained load; that's correct
      // behavior, not tested here as pass/fail.
      if (Math.random() < 0.3) {
        http.post(
          `${BASE_URL}/api/v1/wallets/${walletId}/withdraw`,
          JSON.stringify({ amount_cents: 100 }),
          { headers: authHeaders(token, idemKey('withdraw')), tags: { name: 'withdraw' } }
        );
      }

      // Occasional billing round trip: create + pay an invoice, the
      // saga-style cross-service path (billing -> wallet).
      if (Math.random() < 0.2) {
        group('billing', () => {
          const invRes = http.post(
            `${BASE_URL}/api/v1/billing/invoices`,
            JSON.stringify({ amount_cents: 150, currency: 'USD', description: 'load test charge' }),
            { headers: authHeaders(token) }
          );
          if (invRes.status !== 201) return;
          const invoiceId = invRes.json('id');

          const payRes = http.post(
            `${BASE_URL}/api/v1/billing/invoices/${invoiceId}/pay`,
            JSON.stringify({ wallet_id: walletId }),
            { headers: authHeaders(token, idemKey('pay')), tags: { name: 'pay_invoice' } }
          );
          payInvoiceLatency.add(payRes.timings.duration);
          check(payRes, { 'pay invoice: 200': (r) => r.status === 200 });
        });
      }
    });
  });

  sleep(Math.random() * 2); // stagger iterations - real users don't hammer in lockstep
}

// Spike session: no think time, just hammer a cheap authenticated
// endpoint to saturate the rate limiter and downstream connection pools
// as fast as possible.
export function spikeSession(data) {
  const user = data.users[__VU % data.users.length];
  const token = login(user, true);
  if (!token) return;

  const res = http.get(`${BASE_URL}/api/v1/users/me`, { headers: authHeaders(token) });
  rateLimited.add(res.status === 429);
  check(res, { 'spike: 200 or 429': (r) => r.status === 200 || r.status === 429 });
}
