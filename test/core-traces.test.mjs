import { test } from 'node:test';
import assert from 'node:assert/strict';
import { withConfig } from './config-bracket.mjs';
import { fpAdapter } from './fp-adapter.mjs';
import { scenarios, runScenario } from './differential-cases.mjs';

// This checks only RxJS FP against explicit expected traces. It is not differential verification.
for (const item of scenarios) test(`FP baseline: ${item.name}`, async () => {
  assert.deepEqual(await runScenario(fpAdapter, item), item.expected);
});

test('config bracket restores values and absence of properties after async success', async () => {
  const config = { a: 1 };
  const value = await withConfig(config, { a: 2, b: 3 }, async () => {
    assert.deepEqual(config, { a: 2, b: 3 });
    return 42;
  });
  assert.equal(value, 42);
  assert.deepEqual(config, { a: 1 });
});

test('nested config brackets restore in LIFO order after rejection', async () => {
  const config = { a: 1 };
  const failure = new Error('expected');
  await withConfig(config, { a: 2 }, async () => {
    await assert.rejects(withConfig(config, { a: 3, b: true }, async () => {
      config.c = true;
      throw failure;
    }), e => e === failure);
    assert.deepEqual(config, { a: 2 });
  });
  assert.deepEqual(config, { a: 1 });
});
