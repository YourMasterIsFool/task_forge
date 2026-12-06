import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

function optionsFor(script, env) {
  const source = readFileSync(new URL(`../../k6/${script}`, import.meta.url), 'utf8')
    .replace(/^import .*;\n/gm, '')
    .replace('export const options =', 'globalThis.options =')
    .replace('export default function ()', 'globalThis.run = function ()');
  const context = { __ENV: env };
  vm.runInNewContext(source, context);
  return context.options;
}

for (const script of ['task-create.js', 'health.js']) {
  test(`${script}: duration overrides exported iteration and rate settings`, () => {
    const options = optionsFor(script, {
      DURATION: '1m', VUS: '100', ITERATIONS: '10', TARGET_RPS: '2000',
    });
    assert.equal(Object.keys(options.scenarios).length, 1);
    const scenario = options.scenarios.fixed_duration;
    assert.equal(scenario.executor, 'constant-vus');
    assert.equal(scenario.duration, '1m');
    assert.equal(scenario.vus, 100);
    assert.equal(scenario.iterations, undefined);
    assert.equal(scenario.rate, undefined);
    assert.equal(optionsFor(script, { DURATION: '1m' }).scenarios.fixed_duration.vus, 1);
    assert.throws(() => optionsFor(script, { DURATION: '1m', VUS: '0' }), /VUS/);
  });

  test(`${script}: total iterations override rate settings`, () => {
    const options = optionsFor(script, {
      MODE: 'detail', TASK_ID: 'existing-task', ITERATIONS: '2000', VUS: '100',
      TARGET_RPS: '500', MAX_DURATION: '2m',
    });
    assert.equal(Object.keys(options.scenarios).length, 1);
    const scenario = options.scenarios.fixed_iterations;
    assert.equal(scenario.executor, 'shared-iterations');
    assert.equal(scenario.iterations, 2000);
    assert.equal(scenario.vus, 100);
    assert.equal(scenario.maxDuration, '2m');
    assert.equal(scenario.rate, undefined);
  });

  test(`${script}: iteration defaults and validation`, () => {
    const options = optionsFor(script, { ITERATIONS: '10' });
    assert.equal(options.scenarios.fixed_iterations.vus, 1);
    assert.equal(options.scenarios.fixed_iterations.maxDuration, '10m');
    for (const value of ['', '0', '-1', '1.5', 'abc', 'Infinity', '9007199254740992']) {
      assert.throws(() => optionsFor(script, { ITERATIONS: value }), /ITERATIONS/);
      assert.throws(() => optionsFor(script, { ITERATIONS: '10', VUS: value }), /VUS/);
    }
    assert.throws(() => optionsFor(script, { ITERATIONS: '10', VUS: '11' }), /VUS/);
  });

  test(`${script}: rate mode remains available`, () => {
    const options = optionsFor(script, { MODE: 'health', TARGET_RPS: '500' });
    const scenario = options.scenarios.health;
    assert.equal(scenario.rate ?? scenario.startRate, 500);
    assert.notEqual(scenario.executor, 'shared-iterations');
  });
}
