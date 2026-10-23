// Cache hit-rate replay (DESIGN.md §16.11, §18.7 scenario 5): questions from the self-built English evaluation set,
// chosen by a uniform or Zipf distribution over a pool of K questions, some sent as a paraphrase instead of verbatim,
// all with temperature 0. Starts from an empty cache; every request is measured (no warm-up: the hit rate is the point).
// Latency is recorded per X-Gateway-Cache value (HIT-EXACT, HIT-SEMANTIC, MISS, ...).
// Parameters (environment): BASE_URL, API_KEY, MODEL, RATE, DURATION, VUS, MAX_VUS,
//   ZIPF_S       0 for uniform, else the Zipf exponent over the pool's ranks (rank = file order)
//   PARAPHRASE   probability that a request uses one of the question's paraphrases instead of the question itself
//   POOL         number of questions in the pool (default: every English question in the file)
//   SEED         seed of the question and paraphrase choice
import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';
import { Trend, Counter } from 'k6/metrics';

const env = (name, def) => (__ENV[name] !== undefined && __ENV[name] !== '' ? __ENV[name] : def);
const RATE = Number(env('RATE', '20'));
const DURATION = Number(env('DURATION', '120'));
const VUS = Number(env('VUS', String(Math.max(10, Math.ceil(RATE * 2)))));
const MAX_VUS = Number(env('MAX_VUS', String(VUS * 4)));
const BASE_URL = env('BASE_URL', 'http://nginx:8088');
const MODEL = env('MODEL', 'mock-chat');
const API_KEY = env('API_KEY', 'mock');
const ZIPF_S = Number(env('ZIPF_S', '0'));
const PARAPHRASE = Number(env('PARAPHRASE', '0.5'));

const pool = new SharedArray('pool', () => {
  const all = open('/data/anchors.jsonl').split('\n').filter((l) => l.trim() !== '').map((l) => JSON.parse(l))
    .filter((a) => a.lang === 'en').map((a) => ({ q: a.anchor, p: a.paraphrases }));
  return all.slice(0, Number(env('POOL', String(all.length))));
});

// Cumulative weights of the ranks: 1 / rank^s (s = 0: uniform).
const cdf = (() => {
  const w = pool.map((_, i) => 1 / Math.pow(i + 1, ZIPF_S));
  const total = w.reduce((a, b) => a + b, 0);
  let acc = 0;
  return w.map((x) => (acc += x / total));
})();

// A small seeded generator per VU (mulberry32), so a run's choices can be repeated.
function rng(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
let rand;

const latency = new Trend('replay_latency', true);
const outcomes = new Counter('replay_outcome');

export const options = {
  scenarios: {
    measure: {
      executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: `${DURATION}s`,
      preAllocatedVUs: VUS, maxVUs: MAX_VUS, tags: { phase: 'measure' },
    },
  },
  summaryTrendStats: ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
  // Submetrics appear in the summary only when a threshold names them; these thresholds always pass.
  thresholds: {
    'http_req_duration{phase:measure}': ['max>=0'],
    'http_reqs{phase:measure}': ['count>=0'],
    'http_req_failed{phase:measure}': ['rate>=0'],
    'checks{phase:measure}': ['rate>=0'],
    'dropped_iterations{scenario:measure}': ['count>=0'],
    'http_reqs{status:429}': ['count>=0'],
    'replay_latency{cache:HIT-EXACT}': ['max>=0'],
    'replay_latency{cache:HIT-SEMANTIC}': ['max>=0'],
    'replay_latency{cache:MISS}': ['max>=0'],
    'replay_latency{cache:COALESCED}': ['max>=0'],
    'replay_outcome{cache:HIT-EXACT}': ['count>=0'],
    'replay_outcome{cache:HIT-SEMANTIC}': ['count>=0'],
    'replay_outcome{cache:MISS}': ['count>=0'],
    'replay_outcome{cache:COALESCED}': ['count>=0'],
    'replay_outcome{cache:BYPASS}': ['count>=0'],
  },
  discardResponseBodies: true,
};

export default function () {
  if (!rand) rand = rng(Number(env('SEED', '1')) * 1000003 + __VU);
  const u = rand();
  let i = cdf.findIndex((c) => u <= c);
  if (i < 0) i = pool.length - 1;
  const item = pool[i];
  const content = rand() < PARAPHRASE && item.p.length > 0 ? item.p[Math.floor(rand() * item.p.length)] : item.q;
  const res = http.post(`${BASE_URL}/v1/chat/completions`, JSON.stringify({
    model: MODEL, temperature: 0, messages: [{ role: 'user', content }],
  }), { headers: { Authorization: `Bearer ${API_KEY}`, 'Content-Type': 'application/json' }, timeout: '60s' });
  const cache = res.headers['X-Gateway-Cache'] || 'none';
  latency.add(res.timings.duration, { cache });
  outcomes.add(1, { cache });
  check(res, { 'expected status': (r) => r.status === 200 });
}
