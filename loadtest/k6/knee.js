// Knee search (DESIGN.md §18.7 scenario 1): a ramping-arrival-rate run that steps through STAGES, ramping for RAMP
// seconds into each rate and holding it for HOLD seconds. loadtest/knee.py splits the per-request output into the holds
// and finds the rate where the P99 starts to rise. The request itself is chat.js's.
// Parameters (environment): STAGES (comma-separated requests/s), RAMP (5), HOLD (30), VUS (pre-allocated), MAX_VUS,
// plus chat.js's.
export { default } from './chat.js';

const env = (name, def) => (__ENV[name] !== undefined && __ENV[name] !== '' ? __ENV[name] : def);
const STAGES = env('STAGES', '50,100,200').split(',').map(Number);
const RAMP = Number(env('RAMP', '5'));
const HOLD = Number(env('HOLD', '30'));
const MAX_VUS = Number(env('MAX_VUS', '2000'));

const stages = [];
for (const rate of STAGES) {
  stages.push({ target: rate, duration: `${RAMP}s` }, { target: rate, duration: `${HOLD}s` });
}

export const options = {
  scenarios: {
    measure: {
      executor: 'ramping-arrival-rate',
      startRate: STAGES[0],
      timeUnit: '1s',
      stages,
      // VUs created mid-ramp come too late and drop iterations: pre-allocate for the highest stage (VUS).
      preAllocatedVUs: Number(env('VUS', String(Math.min(MAX_VUS, Math.ceil(STAGES[0] * 2))))),
      maxVUs: MAX_VUS,
      tags: { phase: 'measure' },
    },
  },
  summaryTrendStats: ['min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'max', 'count'],
  thresholds: {
    'http_req_duration{phase:measure}': ['max>=0'],
    'http_reqs{phase:measure}': ['count>=0'],
    'http_req_failed{phase:measure}': ['rate>=0'],
    'checks{phase:measure}': ['rate>=0'],
    'dropped_iterations{scenario:measure}': ['count>=0'],
    'http_reqs{status:429}': ['count>=0'],
  },
  discardResponseBodies: env('MODE', 'unary') !== 'stream',
};
