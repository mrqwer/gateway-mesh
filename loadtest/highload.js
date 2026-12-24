// Highload capacity test: open-model (arrival-rate) traffic against the
// full stack through the load balancer. Run with `make load-test-highload`
// and tune with env vars, e.g.:
//
//   make load-test-highload TARGET_RPS=3000 DURATION=5m USERS=1000
//
// Why arrival-rate and not "N VUs in a loop": with a closed model each VU
// waits for its response before sending the next request, so when the
// system slows down the load *drops* with it and latency graphs look fine
// while real users would be queueing (coordinated omission). Here k6 starts
// TARGET_RPS iterations per second no matter how slow responses are; if the
// system cannot keep up you see it as rising latency, errors and
// `dropped_iterations` - which is exactly the capacity limit you are after.
//
// Traffic mix models a payments app: mostly reads, a steady stream of money
// movements, a little login (bcrypt is deliberately expensive) and the
// cross-service invoice saga. Change MIX below to shift the workload.

import http from 'k6/http';
import { check } from 'k6';
import { Trend } from 'k6/metrics';
import exec from 'k6/execution';

const BASE_URL = __ENV.BASE_URL || 'http://lb:8080';
const TARGET_RPS = parseInt(__ENV.TARGET_RPS || '500', 10);
const DURATION = __ENV.DURATION || '3m';
const RAMP = __ENV.RAMP || '1m';
// Distinct accounts. Too few and every deposit fights over the same wallet
// row lock - a hot-key test, not a capacity test.
const USERS = parseInt(__ENV.USERS || '500', 10);

const MIX = [
  ['balance', 45],
  ['profile', 20],
  ['deposit', 20],
  ['withdraw', 7],
  ['invoice_pay', 5],
  // P2P to a random user: with 2 wallet shards about half cross shards.
  ['transfer', 5],
  ['login', 3],
];
const MIX_TOTAL = MIX.reduce((s, [, w]) => s + w, 0);

const opLatency = {};
for (const [op] of MIX) opLatency[op] = new Trend(`op_${op}`, true);

export const options = {
  setupTimeout: '10m',
  discardResponseBodies: false,
  scenarios: {
    load: {
      executor: 'ramping-arrival-rate',
      startRate: Math.max(1, Math.floor(TARGET_RPS / 10)),
      timeUnit: '1s',
      preAllocatedVUs: Math.max(50, Math.ceil(TARGET_RPS / 4)),
      maxVUs: Math.max(200, TARGET_RPS * 2),
      stages: [
        { duration: RAMP, target: TARGET_RPS },
        { duration: DURATION, target: TARGET_RPS },
        { duration: '15s', target: 0 },
      ],
    },
  },
  // SLOs. A run "passes" when the system holds TARGET_RPS inside them.
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<300', 'p(99)<1000'],
    dropped_iterations: ['count<100'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const json = { 'Content-Type': 'application/json' };
const auth = (token, extra) => Object.assign({ Authorization: `Bearer ${token}` }, json, extra || {});

// setup(): create USERS accounts with a funded wallet each, in parallel
// batches. Tokens are reused for the whole run, like a real client holding
// a session - logging in on every request would measure bcrypt, not the API.
export function setup() {
  const runId = Date.now();
  const users = [];
  const BATCH = 50;
  for (let start = 0; start < USERS; start += BATCH) {
    const n = Math.min(BATCH, USERS - start);
    const creds = [];
    for (let i = 0; i < n; i++) {
      creds.push({ email: `hl-${runId}-${start + i}@example.com`, password: 'highload-pass-1' });
    }
    http.batch(creds.map((c) => ['POST', `${BASE_URL}/api/v1/auth/register`,
      JSON.stringify({ name: 'Highload User', email: c.email, password: c.password }), { headers: json }]));
    const logins = http.batch(creds.map((c) => ['POST', `${BASE_URL}/api/v1/auth/login`,
      JSON.stringify(c), { headers: json }]));
    const tokens = logins.map((r) => (r.status === 200 ? r.json('access_token') : null));
    const wallets = http.batch(tokens.map((t) => ['POST', `${BASE_URL}/api/v1/wallets`,
      JSON.stringify({ currency: 'USD' }), { headers: auth(t || 'none') }]));
    for (let i = 0; i < n; i++) {
      if (!tokens[i] || wallets[i].status !== 201) continue;
      const walletId = wallets[i].json('id');
      http.post(`${BASE_URL}/api/v1/wallets/${walletId}/deposit`, JSON.stringify({ amount_cents: 1000000 }),
        { headers: auth(tokens[i], { 'Idempotency-Key': `hl-seed-${runId}-${start + i}` }) });
      users.push(Object.assign({}, creds[i], { token: tokens[i], walletId }));
    }
  }
  if (users.length < USERS * 0.9) {
    throw new Error(`setup: only ${users.length}/${USERS} users ready - is the rate limit raised? (see Makefile load-test-highload)`);
  }
  console.log(`setup: ${users.length} users ready`);
  return { users, runId };
}

function pickOp() {
  let r = Math.random() * MIX_TOTAL;
  for (const [op, w] of MIX) {
    if ((r -= w) < 0) return op;
  }
  return MIX[0][0];
}

export default function (data) {
  const u = data.users[Math.floor(Math.random() * data.users.length)];
  const key = `hl-${data.runId}-${exec.scenario.iterationInTest}`;
  const op = pickOp();
  let res;

  switch (op) {
    case 'balance':
      res = http.get(`${BASE_URL}/api/v1/wallets/${u.walletId}`, { headers: auth(u.token), tags: { name: 'balance' } });
      check(res, { 'balance 200': (r) => r.status === 200 });
      break;
    case 'profile':
      res = http.get(`${BASE_URL}/api/v1/users/me`, { headers: auth(u.token), tags: { name: 'profile' } });
      check(res, { 'profile 200': (r) => r.status === 200 });
      break;
    case 'deposit':
      res = http.post(`${BASE_URL}/api/v1/wallets/${u.walletId}/deposit`, JSON.stringify({ amount_cents: 100 }),
        { headers: auth(u.token, { 'Idempotency-Key': key }), tags: { name: 'deposit' } });
      check(res, { 'deposit 200': (r) => r.status === 200 });
      break;
    case 'withdraw':
      res = http.post(`${BASE_URL}/api/v1/wallets/${u.walletId}/withdraw`, JSON.stringify({ amount_cents: 50 }),
        { headers: auth(u.token, { 'Idempotency-Key': key }), tags: { name: 'withdraw' } });
      check(res, { 'withdraw 200': (r) => r.status === 200 });
      break;
    case 'transfer': {
      const to = data.users[Math.floor(Math.random() * data.users.length)];
      if (to.walletId === u.walletId) break;
      res = http.post(`${BASE_URL}/api/v1/wallets/${u.walletId}/transfer`, JSON.stringify({ to_wallet_id: to.walletId, amount_cents: 25 }),
        { headers: auth(u.token, { 'Idempotency-Key': key }), tags: { name: 'transfer' } });
      check(res, { 'transfer 200': (r) => r.status === 200 });
      break;
    }
    case 'invoice_pay': {
      const inv = http.post(`${BASE_URL}/api/v1/billing/invoices`,
        JSON.stringify({ amount_cents: 75, currency: 'USD', description: 'highload' }),
        { headers: auth(u.token), tags: { name: 'invoice_create' } });
      if (!check(inv, { 'invoice 201': (r) => r.status === 201 })) break;
      res = http.post(`${BASE_URL}/api/v1/billing/invoices/${inv.json('id')}/pay`, JSON.stringify({ wallet_id: u.walletId }),
        { headers: auth(u.token, { 'Idempotency-Key': key }), tags: { name: 'invoice_pay' } });
      check(res, { 'pay 200': (r) => r.status === 200 });
      break;
    }
    case 'login':
      res = http.post(`${BASE_URL}/api/v1/auth/login`, JSON.stringify({ email: u.email, password: u.password }),
        { headers: json, tags: { name: 'login' } });
      check(res, { 'login 200': (r) => r.status === 200 });
      break;
  }
  if (res) opLatency[op].add(res.timings.duration);
}
