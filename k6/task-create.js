import http from 'k6/http';
import { check } from 'k6';

const baseUrl = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  scenarios: {
    task_creation: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 500,
      maxVUs: 2000,
      stages: [
        { duration: '10s', target: 50 },
        { duration: '10s', target: 100 },
        { duration: '10s', target: 200 },
        { duration: '10s', target: 300 },
        { duration: '10s', target: 400 },
        { duration: '10s', target: 500 },
        { duration: '1m', target: 500 },
        { duration: '30s', target: 0 },
      ],
    },
  },
  thresholds: {
    dropped_iterations: ['count==0'],
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<1000'],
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
  });

  check(response, {
    'create task returns 200': (r) => r.status === 200,
  });

}
