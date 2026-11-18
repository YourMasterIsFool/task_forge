import http from 'k6/http';
import { check } from 'k6';

const baseUrl = (__ENV.BASE_URL || 'http://localhost:8080').replace(/\/$/, '');

export const options = {
  scenarios: {
    task_create: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RPS || 10000),
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Number(__ENV.PREALLOCATED_VUS || 1000),
      maxVUs: Number(__ENV.MAX_VUS || 10000),
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(95)<1000'],
  },
};

export default function () {
  const response = http.post(
    `${baseUrl}/task/create`,
    JSON.stringify({
      payload: { source: 'k6', vu: __VU, iteration: __ITER },
      registry_name: __ENV.REGISTRY_NAME || 'email_worker',
      webhook_url: __ENV.WEBHOOK_URL || 'https://example.test/webhook',
      status: 'Queue',
    }),
    { headers: { 'Content-Type': 'application/json' } },
  );

  check(response, {
    'create task returns 2xx': (res) => res.status >= 200 && res.status < 300,
    'response contains task id': (res) => {
      try {
        return typeof res.json('id') === 'string';
      } catch {
        return false;
      }
    },
  });
}
