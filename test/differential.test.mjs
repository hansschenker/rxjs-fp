import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { fpAdapter } from './fp-adapter.mjs';
import { compatAdapter } from './compat-adapter.mjs';
import * as compat from 'rxjs-fp/compat-7.8.2';
import { compatibilityCases } from './compatibility-cases.mjs';
import { scenarios, runScenario } from './differential-cases.mjs';
import { registerGeneratedProperties } from './generated-properties.mjs';

const require = createRequire(import.meta.url);
// A missing or incorrect oracle is a hard failure, never a skip or fallback.
assert.equal(require('rxjs/package.json').version, '7.8.2', 'differential oracle must be exactly RxJS 7.8.2');
const rx = require('rxjs');
const { SafeSubscriber } = require('rxjs/internal/Subscriber');
const { createOperatorSubscriber } = require('rxjs/internal/operators/OperatorSubscriber');
const { timeoutProvider } = require('rxjs/internal/scheduler/timeoutProvider');
const reference = {
  source: producer => new rx.Observable(producer),
  pipe: rx.pipe,
  identity: rx.identity,
  subscribe: (source, ...args) => source.subscribe(...args),
  subscribePrepared: (source, subscriber) => source.subscribe(subscriber),
  safe: observer => new SafeSubscriber(observer),
  subscription: initial => new rx.Subscription(initial),
  closed: s => s.closed,
  stopped: s => s.isStopped,
  empty: rx.EMPTY, of: rx.of, map: rx.map, take: rx.take,
  operatorSubscriber: createOperatorSubscriber,
  UnsubscriptionError: rx.UnsubscriptionError,
  config: rx.config, timeoutProvider,
  forEach: (source, ...args) => source.forEach(...args),
  toPromise: (source, ...args) => source.toPromise(...args)
};

for (const item of scenarios) {
  for (const [name, adapter] of [['FP', fpAdapter], ['compat', compatAdapter]]) {
    test(`7.8.2 differential (${name}): ${item.name}`, async () => {
      const expected = await runScenario(reference, item);
      const actual = await runScenario(adapter, item);
      assert.deepEqual(actual, expected, `${name} trace differs from RxJS 7.8.2`);
      assert.deepEqual(expected, item.expected, 'scenario reference trace differs from its documented expectation');
    });
  }
}
for (const item of compatibilityCases) test(`7.8.2 compatibility API: ${item.name}`, async () => {
  const expected = await item.run(rx);
  assert.deepEqual(await item.run(compat), expected);
  assert.deepEqual(expected, item.expected);
});

registerGeneratedProperties(reference, [['FP', fpAdapter], ['compat', compatAdapter]]);
