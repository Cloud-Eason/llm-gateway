// Chat completions at a constant arrival rate (DESIGN.md §18.1): a warm-up phase, then the measured phase.
// Parameters (environment):
//   BASE_URL   http://gateway:8080 | http://mockllm:9000 (direct to the mock) | http://nginx:8088
//   API_KEY    gateway key (any value for the mock)
//   MODEL      mock-chat through the gateway, mock-1 direct to the mock
//   MODE       unary | stream
//   RATE       requests per second;  WARMUP, DURATION  seconds
//   VUS, MAX_VUS  pre-allocated and maximum VUs (enough for RATE x latency, or iterations are dropped)
//   TEMPERATURE   unset (no caching) or a number
//   OK_STATUS  comma-separated statuses that count as expected (default 200; 200,429 for rate limiting)
//   PROMPT_WORDS  words of filler added to the question (token-heavy requests for TPM limits); MAX_TOKENS  sent when set
import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const env = (name, def) => (__ENV[name] !== undefined && __ENV[name] !== '' ? __ENV[name] : def);
const RATE = Number(env('RATE', '10'));
const WARMUP = Number(env('WARMUP', '30'));
const DURATION = Number(env('DURATION', '120'));
const VUS = Number(env('VUS', String(Math.max(10, Math.ceil(RATE * 2)))));
const MAX_VUS = Number(env('MAX_VUS', String(VUS * 4)));
const MODE = env('MODE', 'unary');
const BASE_URL = env('BASE_URL', 'http://gateway:8080');
const MODEL = env('MODEL', 'mock-chat');
const API_KEY = env('API_KEY', 'mock');
const TEMPERATURE = env('TEMPERATURE', '');
const OK_STATUS = env('OK_STATUS', '200').split(',').map(Number);
const FILLER = ' lorem'.repeat(Number(env('PROMPT_WORDS', '0')));
const MAX_TOKENS = env('MAX_TOKENS', '');

const phase = (name, start, duration) => ({
  executor: 'constant-arrival-rate',
  // k6 takes an integer rate per time unit: a fractional rate (12.5/s) runs as a count per 100 s.
  rate: Number.isInteger(RATE) ? RATE : Math.round(RATE * 100),
  timeUnit: Number.isInteger(RATE) ? '1s' : '100s',
  duration: `${duration}s`,
  startTime: `${start}s`,
  preAllocatedVUs: VUS,
  maxVUs: MAX_VUS,
  tags: { phase: name },
});

export const options = {
  scenarios: WARMUP > 0
    ? { warmup: phase('warmup', 0, WARMUP), measure: phase('measure', WARMUP, DURATION) }
    : { measure: phase('measure', 0, DURATION) },
  summaryTrendStats: ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max', 'count'],
  // Submetrics appear in the summary only when a threshold names them; these thresholds always pass.
  thresholds: {
    'http_req_duration{phase:measure}': ['max>=0'],
    'http_req_waiting{phase:measure}': ['max>=0'],
    'http_reqs{phase:measure}': ['count>=0'],
    'http_req_failed{phase:measure}': ['rate>=0'],
    'checks{phase:measure}': ['rate>=0'],
    'dropped_iterations{scenario:measure}': ['count>=0'],
    'http_reqs{phase:measure,status:200}': ['count>=0'],
    'http_reqs{phase:measure,status:429}': ['count>=0'],
    'http_reqs{phase:measure,status:502}': ['count>=0'],
    'http_reqs{phase:measure,status:503}': ['count>=0'],
    'http_reqs{phase:measure,status:504}': ['count>=0'],
    'http_reqs{status:429}': ['count>=0'], // warm-up included: for the metering check, 429s are not metered
  },
  discardResponseBodies: MODE !== 'stream', // unary bodies are not needed; stream bodies are checked for [DONE]
};

http.setResponseCallback(http.expectedStatuses(...OK_STATUS));

export default function () {
  const body = {
    model: MODEL,
    stream: MODE === 'stream',
    // A unique question per request: nothing is served from the cache unless the scenario asks for it.
    messages: [{ role: 'user', content: `load ${exec.vu.idInTest}-${exec.vu.iterationInScenario}-${Date.now()}${FILLER}` }],
  };
  if (TEMPERATURE !== '') body.temperature = Number(TEMPERATURE);
  if (MAX_TOKENS !== '') body.max_tokens = Number(MAX_TOKENS);
  const res = http.post(`${BASE_URL}/v1/chat/completions`, JSON.stringify(body), {
    headers: { Authorization: `Bearer ${API_KEY}`, 'Content-Type': 'application/json' },
    timeout: '120s',
  });
  check(res, {
    'expected status': (r) => OK_STATUS.includes(r.status),
    'stream completed': (r) => MODE !== 'stream' || r.status !== 200 || (r.body || '').includes('data: [DONE]'),
  });
}
