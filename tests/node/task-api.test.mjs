import assert from 'node:assert/strict';
import test from 'node:test';

const baseUrl = (process.env.BASE_URL || 'http://localhost:8080').replace(/\/$/, '');

test('rejects an invalid task payload', async () => {
  const response = await fetch(`${baseUrl}/task/create`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({}),
  });

  assert.equal(response.status, 404, 'validation errors currently use HTTP 404');
});

test('creates a task', async () => {
  const response = await fetch(`${baseUrl}/task/create`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      payload: { source: 'node-test' },
      registry_name: process.env.REGISTRY_NAME || 'email_worker',
      webhook_url: process.env.WEBHOOK_URL || 'https://example.test/webhook',
      status: 'Queue',
    }),
  });

  const responseText = await response.text();
  assert.ok(response.status >= 200 && response.status < 300, responseText);
  const body = JSON.parse(responseText);
  assert.equal(typeof body.id, 'string');
});

test('records detail request status and latency without task ID labels', async () => {
  const created = await fetch(`${baseUrl}/task/create-db`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      payload: {}, registry_name: 'email_worker',
      webhook_url: 'https://example.test/webhook', status: 'Queue',
    }),
  });
  assert.equal(created.status, 200);
  const { id } = await created.json();
  const readMetrics = async () => {
    const response = await fetch(`${baseUrl}/metrics`);
    assert.equal(response.status, 200);
    return response.text();
  };
  const sample = (text, metric, status) => {
    const line = text.split('\n').find((line) =>
      line.startsWith(`${metric}{`) && line.includes('route="/task/:id"') &&
      line.includes('method="GET"') && (!status || line.includes(`status="${status}"`)));
    return line ? Number(line.split('} ')[1]) : 0;
  };
  const before = await readMetrics();
  assert.equal((await fetch(`${baseUrl}/task/${id}`)).status, 200);
  assert.equal((await fetch(`${baseUrl}/task/missing-detail-metrics-${id}`)).status, 404);
  const after = await readMetrics();
  for (const status of ['2xx', '4xx']) {
    assert.ok(sample(after, 'http_requests_total', status) >=
      sample(before, 'http_requests_total', status) + 1);
  }
  assert.ok(sample(after, 'http_request_duration_seconds_count') >=
    sample(before, 'http_request_duration_seconds_count') + 2);
  assert.ok(!after.includes(`route="/task/${id}"`));
});
