import http from 'k6/http';
import { check } from 'k6';

const baseUrl = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/$/, '');
const createPath = __ENV.CREATE_PATH || '/task/create-db';
const targetRate = Number(__ENV.TARGET_RPS || 500);
const preAllocatedVUs = Number(__ENV.PREALLOCATED_VUS || 100);
const maxVUs = Number(__ENV.MAX_VUS || 500);

for (const [name, value] of Object.entries({ TARGET_RPS: targetRate, PREALLOCATED_VUS: preAllocatedVUs, MAX_VUS: maxVUs })) {
  if (!Number.isInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
}
if (maxVUs < preAllocatedVUs) {
  throw new Error('MAX_VUS must be at least PREALLOCATED_VUS');
}

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    batch_write: {
      executor: 'constant-arrival-rate',
      rate: targetRate,
      timeUnit: '1s',
      duration: __ENV.STAGE_DURATION || '60s',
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
  // One task per HTTP request; the server groups concurrent writes into SQL batches.
  const response = http.post(`${baseUrl}${createPath}`, JSON.stringify({
    payload: { source: 'k6-batch-write', vu: __VU, iteration: __ITER },
    registry_name: 'email_worker',
    webhook_url: 'http://example.invalid/webhook',
    status: 'Queue',
  }), {
    headers: { 'Content-Type': 'application/json' },
    redirects: 0,
    timeout: __ENV.HTTP_TIMEOUT || '10s',
    tags: { operation: 'batch-write' },
  });

  check(response, {
    'batch write returns 200': (r) => r.status === 200,
  });
}
