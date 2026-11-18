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
