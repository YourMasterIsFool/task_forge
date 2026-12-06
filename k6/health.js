import http from 'k6/http';
import { check } from 'k6';

const baseUrl = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const targetRate = Number(__ENV.TARGET_RPS || 2000);
const preAllocatedVUs = Number(__ENV.PREALLOCATED_VUS || 2000);
const maxVUs = Number(__ENV.MAX_VUS || 6000);

for (const [name, value] of Object.entries({ TARGET_RPS: targetRate, PREALLOCATED_VUS: preAllocatedVUs, MAX_VUS: maxVUs })) {
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
}
if (maxVUs < preAllocatedVUs) {
  throw new Error('MAX_VUS must be at least PREALLOCATED_VUS');
}

const duration = __ENV.DURATION;
const iterations = duration || __ENV.ITERATIONS === undefined ? null : Number(__ENV.ITERATIONS);
const vus = Number(__ENV.VUS ?? 1);

if (duration || iterations !== null) {
  const settings = duration ? { VUS: vus } : { ITERATIONS: iterations, VUS: vus };
  for (const [name, value] of Object.entries(settings)) {
    if (!Number.isSafeInteger(value) || value <= 0) {
      throw new Error(`${name} must be a positive integer`);
    }
  }
  if (!duration && vus > iterations) {
    throw new Error('VUS must not exceed ITERATIONS');
  }
}

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: duration ? {
    fixed_duration: {
      executor: 'constant-vus',
      vus,
      duration,
      gracefulStop: '30s',
    },
  } : iterations !== null ? {
    fixed_iterations: {
      executor: 'shared-iterations',
      iterations,
      vus,
      maxDuration: __ENV.MAX_DURATION || '10m',
    },
  } : {
    health: {
      executor: 'constant-arrival-rate',
      rate: targetRate,
      timeUnit: '1s',
      duration: '60s',
      gracefulStop: '30s',
      preAllocatedVUs,
      maxVUs,
    },
  },
  thresholds: {
    dropped_iterations: ['count==0'],
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<1000'],
    checks: ['rate>0.99'],
  },
};

export default function () {
  const response = http.get(`${baseUrl}/health`, {
    redirects: 0,
    timeout: __ENV.HTTP_TIMEOUT || '10s',
    tags: { operation: 'health' },
  });

  check(response, {
    'health returns 200': (r) => r.status === 200,
  });
}
