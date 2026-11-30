import { test } from 'node:test';
import assert from 'node:assert/strict';
import { fpAdapter } from './fp-adapter.mjs';
import { scenarios, runScenario } from './differential-cases.mjs';

// This checks only RxJS FP against explicit expected traces. It is not differential verification.
for (const item of scenarios) test(`FP baseline: ${item.name}`, async () => {
  assert.deepEqual(await runScenario(fpAdapter, item), item.expected);
});
