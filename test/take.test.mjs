import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EMPTY, config, createSubscriber, subscribe, of, map, take } from '../dist/index.js';
import { timeoutProvider } from '../dist/timeout-provider.js';

const record = source => {
  const trace = [];
  const subscription = subscribe(source, {
    next: value => trace.push(['N', value]),
    error: error => trace.push(['E', error]),
    complete: () => trace.push(['C'])
  });
  return { trace, subscription };
};

// Expectations follow the tagged 7.8.2 take.ts and take-spec.ts.
test('nonpositive counts return the shared EMPTY without source connection', () => {
  let connections = 0;
  const source = () => { connections++; };
  for (const count of [0, -0, -1, -0.5, -Infinity]) {
    const result = take(count)(source);
    assert.equal(result, EMPTY);
    const { trace, subscription } = record(result);
    assert.deepEqual(trace, [['C']]);
    assert.equal(subscription.closed(), true);
  }
  assert.equal(connections, 0);
});

test('take on empty and shorter finite sources completes normally', () => {
  assert.deepEqual(record(take(4)(EMPTY)).trace, [['C']]);
  assert.deepEqual(record(take(4)(of(1, 2))).trace, [['N', 1], ['N', 2], ['C']]);
});

test('a positive integer completes at the limit and stops cooperative production', () => {
  const work = [];
  const source = s => {
    for (let i = 0; !s.closed() && i < 10; i++) {
      work.push(i);
      s.next(i);
    }
  };
  const { trace, subscription } = record(take(3)(source));
  assert.deepEqual(work, [0, 1, 2]);
  assert.deepEqual(trace, [['N', 0], ['N', 1], ['N', 2], ['C']]);
  assert.equal(subscription.closed(), true);
});

test('last next and complete precede registered upstream teardown', () => {
  const trace = [];
  let emitter;
  subscribe(take(1)(s => { emitter = s; return () => trace.push('teardown'); }), {
    next: n => trace.push(['next', n, emitter.closed()]),
    complete: () => trace.push(['complete', emitter.closed()])
  });
  emitter.next(42);
  assert.deepEqual(trace, [['next', 42, false], ['complete', false], 'teardown']);
  assert.equal(emitter.closed(), true);
});

test('teardown that explicitly cancels downstream cannot erase the final value', () => {
  let emitter;
  const trace = [];
  const downstream = createSubscriber({ next: n => trace.push(n), complete: () => trace.push('complete') });
  subscribe(take(1)(s => { emitter = s; return () => { trace.push('teardown'); downstream.unsubscribe(); }; }), downstream);
  emitter.next(1);
  assert.deepEqual(trace, [1, 'complete', 'teardown']);
});

test('a teardown returned after synchronous limit runs after producer returns', () => {
  const trace = [];
  subscribe(take(1)(s => {
    s.next(1);
    trace.push(['producer continued', s.closed()]);
    return () => trace.push('late teardown');
  }), { next: n => trace.push(n), complete: () => trace.push('complete') });
  assert.deepEqual(trace, [1, 'complete', ['producer continued', true], 'late teardown']);
});

test('source error before the limit is forwarded and cleans up', () => {
  const failure = new Error('source');
  let emitter;
  const trace = [];
  const sub = subscribe(take(3)(s => { emitter = s; return () => trace.push('cleanup'); }), {
    next: n => trace.push(n), error: e => trace.push(e), complete: () => trace.push('complete')
  });
  emitter.next(1); emitter.error(failure);
  assert.deepEqual(trace, [1, failure, 'cleanup']);
  assert.equal(sub.closed(), true);
});

test('never-like source stays active until explicit cancellation without completion', () => {
  let cleaned = 0;
  const { trace, subscription } = record(take(3)(() => () => { cleaned++; }));
  assert.equal(subscription.closed(), false);
  assert.deepEqual(trace, []);
  subscription.unsubscribe(); subscription.unsubscribe();
  assert.deepEqual(trace, []);
  assert.equal(cleaned, 1);
});

test('explicit unsubscribe during the accepted next cancels without completion', () => {
  let emitter;
  const trace = [];
  const destination = createSubscriber({ next: n => { trace.push(n); destination.unsubscribe(); }, complete: () => trace.push('complete') });
  subscribe(take(1)(s => { emitter = s; return () => trace.push('cleanup'); }), destination);
  emitter.next(1);
  assert.deepEqual(trace, [1, 'cleanup']);
  assert.equal(emitter.closed(), true);
});

test('recursive emissions count independently; extra emissions do not reach the sink', () => {
  let emitter;
  const trace = [];
  const sub = subscribe(take(5)(s => { emitter = s; return () => trace.push('cleanup'); }), {
    next: n => { trace.push(n); emitter.next(n + 1); }, complete: () => trace.push('complete')
  });
  emitter.next(1);
  assert.deepEqual(trace, [1, 2, 3, 4, 5, 'complete', 'cleanup']);
  assert.equal(sub.closed(), true);
});

test('7.8.2 reentrant upstream error during last next wins over completion', () => {
  let emitter;
  const trace = [];
  const failure = new Error('recursive error');
  subscribe(take(1)(s => { emitter = s; return () => trace.push('cleanup'); }), {
    next: n => { trace.push(n); emitter.error(failure); }, error: e => trace.push(e), complete: () => trace.push('complete')
  });
  emitter.next(1);
  assert.deepEqual(trace, [1, failure, 'cleanup']);
});

test('a fractional count forwards floor(count) values but waits for source termination', () => {
  let emitter;
  const { trace, subscription } = record(take(1.5)(s => { emitter = s; }));
  emitter.next(1); emitter.next(2); emitter.next(3);
  assert.deepEqual(trace, [['N', 1]]);
  assert.equal(subscription.closed(), false);
  emitter.complete();
  assert.deepEqual(trace, [['N', 1], ['C']]);
});

test('positive counts below one and NaN suppress all values but remain connected', () => {
  for (const count of [0.5, NaN]) {
    let emitter;
    const { trace, subscription } = record(take(count)(s => { emitter = s; }));
    emitter.next(1); emitter.next(2);
    assert.equal(subscription.closed(), false);
    assert.deepEqual(trace, []);
    emitter.error('source error');
    assert.deepEqual(trace, [['E', 'source error']]);
  }
});

test('Infinity and positive counts beyond safe integer range accept finite source', () => {
  for (const count of [Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.deepEqual(record(take(count)(of(1, 2, 3))).trace, [['N', 1], ['N', 2], ['N', 3], ['C']]);
  }
});

test('JavaScript numeric string coercion is preserved at runtime', () => {
  assert.deepEqual(record(take('2')(of(1, 2, 3))).trace, [['N', 1], ['N', 2], ['C']]);
  assert.deepEqual(record(take('0')(() => { assert.fail('connected'); })).trace, [['C']]);
});

test('take counter is per subscription and construction is lazy', () => {
  let connections = 0;
  const source = s => { connections++; for (const n of [1, 2, 3]) { if (s.closed()) break; s.next(n); } s.complete(); };
  const result = take(2)(source);
  assert.equal(connections, 0);
  for (let i = 0; i < 2; i++) assert.deepEqual(record(result).trace, [['N', 1], ['N', 2], ['C']]);
  assert.equal(connections, 2);
});

test('asynchronous source is released at the limit on the same delivery task', { timeout: 1000 }, async () => {
  const trace = [];
  const source = s => {
    let n = 0;
    const timer = setInterval(() => { trace.push(['produce', ++n]); s.next(n); }, 1);
    return () => { clearInterval(timer); trace.push('cleanup'); };
  };
  await new Promise(resolve => subscribe(take(2)(source), {
    next: n => trace.push(['next', n]), complete: () => { trace.push('complete'); resolve(); }
  }));
  assert.deepEqual(trace, [['produce', 1], ['next', 1], ['produce', 2], ['next', 2], 'complete', 'cleanup']);
});

test('of attempts source completion after take closes upstream (stopped notification hook)', () => {
  const tasks = [];
  const stopped = [];
  const previousHook = config.onStoppedNotification;
  const previousDelegate = timeoutProvider.delegate;
  try {
    config.onStoppedNotification = (notification, subscriber) => stopped.push([notification.kind, subscriber.closed()]);
    timeoutProvider.delegate = { setTimeout: fn => { tasks.push(fn); return tasks.length; }, clearTimeout: () => {} };
    assert.deepEqual(record(take(1)(of(1, 2, 3))).trace, [['N', 1], ['C']]);
    assert.deepEqual(stopped, []);
    tasks.forEach(fn => fn());
    assert.deepEqual(stopped, [['C', true]]);
  } finally {
    config.onStoppedNotification = previousHook;
    timeoutProvider.delegate = previousDelegate;
  }
});
