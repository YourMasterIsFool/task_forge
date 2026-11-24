import http from 'k6/http';
import { check } from 'k6';

const baseUrl = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],

  scenarios: {
    task_creation: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RPS || 2000),
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Number(__ENV.PREALLOCATED_VUS || 2000),
      maxVUs: Number(__ENV.MAX_VUS || 10000),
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
  const payload = JSON.stringify({
    payload: { source: 'k6', vu: __VU, iteration: __ITER },
    registry_name: 'email_worker',
    webhook_url: 'http://example.invalid/webhook',
    status: 'Queue',
  });

  const response = http.post(`${baseUrl}/task/create`, payload, {
    headers: { 'Content-Type': 'application/json' },
    redirects: 0,
  });

  check(response, {
    'create task returns 200': (r) => r.status === 200,
  });
}
