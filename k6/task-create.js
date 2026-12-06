import http from 'k6/http';
import { check } from 'k6';

const baseUrl = __ENV.BASE_URL || 'http://192.168.139.2:8080';
const mode = (__ENV.MODE || 'create').toLowerCase();
const createPath = __ENV.CREATE_PATH || (
  mode === 'create-db' || mode === 'postgres' ? '/task/create-db' : '/task/create'
);
const targetRate = Number(__ENV.TARGET_RPS || 2000);
const steadyLoad = (__ENV.STEADY_LOAD || 'true').toLowerCase() === 'true';
const stageDuration = __ENV.STAGE_DURATION || '30s';
const stageRates = steadyLoad
  ? [targetRate]
  : [
      Math.ceil(targetRate * 0.25),
      Math.ceil(targetRate * 0.375),
      Math.ceil(targetRate * 0.5),
      Math.ceil(targetRate * 0.75),
      targetRate,
      targetRate,
    ];
const ratesPerScenario = mode === 'both'
  ? stageRates.map((rate) => rate / 2)
  : stageRates;
const stages = ratesPerScenario.map((target) => ({
  target,
  duration: stageDuration,
}));
const preAllocatedVUs = Number(__ENV.PREALLOCATED_VUS || 2000);
const maxVUs = Number(__ENV.MAX_VUS || 6000);
const httpTimeout = __ENV.HTTP_TIMEOUT || '10s';

if (!['create', 'create-db', 'postgres', 'rabbit', 'batch-rabbit', 'detail', 'health', 'both'].includes(mode)) {
  throw new Error(`MODE must be create, create-db, postgres, rabbit, batch-rabbit, detail, health, or both; got: ${mode}`);
}

if ((mode === 'detail' || mode === 'both') && !__ENV.TASK_ID) {
  throw new Error('TASK_ID is required for MODE=detail or MODE=both');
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
    ...(mode === 'create' || mode === 'create-db' || mode === 'postgres' || mode === 'rabbit' || mode === 'batch-rabbit' || mode === 'both'
      ? {
          task_creation: {
            executor: 'ramping-arrival-rate',
            startRate: ratesPerScenario[0],
            timeUnit: '1s',
            stages,
            preAllocatedVUs,
            maxVUs,
          },
        }
      : {}),
    ...(mode === 'detail' || mode === 'both'
      ? {
          task_detail: {
            executor: 'ramping-arrival-rate',
            startRate: ratesPerScenario[0],
            timeUnit: '1s',
            stages,
            preAllocatedVUs,
            maxVUs,
          },
        }
      : {}),
    ...(mode === 'health'
      ? {
          health: {
            executor: 'ramping-arrival-rate',
            startRate: ratesPerScenario[0],
            timeUnit: '1s',
            stages,
            preAllocatedVUs,
            maxVUs,
          },
        }
      : {}),
  },

  thresholds: {
    dropped_iterations: ['count==0'],
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<1000'],
    checks: ['rate>0.99'],
  },
};

export default function () {
  if (mode === 'create' || mode === 'create-db' || mode === 'postgres' || mode === 'rabbit' || mode === 'batch-rabbit' || mode === 'both') {
    const payload = JSON.stringify({
      payload: { source: 'k6', vu: __VU, iteration: __ITER },
      registry_name: 'email_worker',
      webhook_url: 'http://example.invalid/webhook',
      status: 'Queue',
    });

    const response = http.post(`${baseUrl}${createPath}`, payload, {
      headers: { 'Content-Type': 'application/json' },
      redirects: 0,
      timeout: httpTimeout,
      tags: { operation: 'create' },
    });

    check(response, {
      [`${mode} task returns 200`]: (r) => r.status === 200,
    });
  }

  if (mode === 'detail' || mode === 'both') {
    const response = http.get(`${baseUrl}/task/${__ENV.TASK_ID}`, {
      redirects: 0,
      timeout: httpTimeout,
      tags: { operation: 'detail' },
    });

    check(response, {
      'detail task returns 200': (r) => r.status === 200,
    });
  }

  if (mode === 'health') {
    const response = http.get(`${baseUrl}/health`, {
      redirects: 0,
      timeout: httpTimeout,
      tags: { operation: 'health' },
    });

    check(response, {
      'health returns 200': (r) => r.status === 200,
    });
  }
}
