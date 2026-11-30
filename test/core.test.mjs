import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createObservable, createSubscription, createSubscriber, subscribe, of, map, take, composeOperators, UnsubscriptionError } from '../dist/index.js';

const collect = source => {
  const signals = [];
  const sub = subscribe(source, {
    next: v => signals.push(v), error: e => signals.push(e), complete: () => signals.push('complete')
  });
  return { signals, sub };
};

test('lazy and independent producer execution', () => {
  let runs = 0;
  const source = createObservable(s => { s.next(++runs); s.complete(); });
  const result = map(n => n * 2)(source);
  assert.equal(runs, 0);
  assert.deepEqual(collect(result).signals, [2, 'complete']);
  assert.deepEqual(collect(result).signals, [4, 'complete']);
});

test('of, map, take and typed composition cancel synchronous work', () => {
  const projected = [];
  const op = composeOperators(map(n => { projected.push(n); return n * 2; }), take(2));
  const { signals, sub } = collect(op(of(1, 2, 3, 4)));
  assert.deepEqual(signals, [2, 4, 'complete']);
  assert.deepEqual(projected, [1, 2]);
  assert.equal(sub.closed(), true);
});

test('take(0) does not connect', () => {
  assert.deepEqual(collect(take(0)(() => { assert.fail('connected'); })).signals, ['complete']);
  assert.deepEqual(collect(take(-1)(() => { assert.fail('connected'); })).signals, ['complete']);
});

test('late teardown runs once after synchronous completion', () => {
  const order = [];
  const sub = subscribe(s => { s.complete(); return () => order.push('cleanup'); }, { complete: () => order.push('complete') });
  sub.unsubscribe();
  assert.deepEqual(order, ['complete', 'cleanup']);
});

test('protocol ignores signals after first terminal event', () => {
  const error = new Error('source');
  const result = collect(s => { s.next(1); s.error(error); s.next(2); s.complete(); s.error(error); });
  assert.deepEqual(result.signals, [1, error]);
  assert.equal(result.sub.closed(), true);
});

test('projection errors close upstream and stop cooperative production', () => {
  const seen = [];
  const error = new Error('projection');
  const result = collect(map(n => { seen.push(n); if (n === 2) throw error; return n; })(of(1, 2, 3)));
  assert.deepEqual(seen, [1, 2]);
  assert.deepEqual(result.signals, [1, error]);
});

test('source exceptions become error signals', () => {
  const error = new Error('producer');
  assert.deepEqual(collect(() => { throw error; }).signals, [error]);
});

test('consumer exceptions and missing error handler are reported out of band', async () => {
  const errors = [];
  const error = new Error('consumer');
  let completed = false;
  subscribe(of(1, 2), { next: () => { throw error; }, complete: () => { completed = true; } }, undefined, e => errors.push(e));
  subscribe(s => s.error(error), {}, undefined, e => errors.push(e));
  assert.deepEqual(errors, []);
  assert.equal(completed, true);
  await new Promise(resolve => setTimeout(resolve, 0));
  assert.deepEqual(errors, [error, error, error]);
});

test('teardown is idempotent, detachable, late-safe and resilient to errors', () => {
  const order = [];
  const errors = [];
  const error = new Error('cleanup');
  const sub = createSubscription(undefined, e => errors.push(e));
  sub.add(() => { order.push(1); throw error; });
  const detach = () => order.push(2);
  sub.add(detach);
  sub.add(() => order.push(3));
  sub.remove(detach); sub.remove(detach);
  assert.throws(() => sub.unsubscribe(), e => e instanceof UnsubscriptionError && e.errors.length === 1 && e.errors[0] === error);
  sub.unsubscribe();
  sub.add(() => order.push(4));
  assert.deepEqual(order, [1, 3, 4]);
  assert.deepEqual(errors, []);
});

test('closed parent immediately closes child; initializer still runs and tears down', () => {
  const trace = [];
  const parent = createSubscription();
  parent.unsubscribe();
  const child = subscribe(s => {
    trace.push(['connected', s.closed(), s.isStopped()]);
    s.next(1);
    s.complete();
    return () => trace.push('cleanup');
  }, { next: n => trace.push(n), complete: () => trace.push('complete') }, parent);
  assert.deepEqual(trace, [['connected', true, true], 'cleanup']);
  assert.equal(child.closed(), true);
});

test('completed children detach from parent and active children cancel', () => {
  const parent = createSubscription();
  const removed = [];
  const originalRemove = parent.remove;
  parent.remove = child => { removed.push(child); originalRemove(child); };
  for (let i = 0; i < 100; i++) {
    const child = subscribe(of(i), {}, parent);
    assert.equal(removed.at(-1), child);
  }
  assert.equal(removed.length, 100);
  let cleaned = 0;
  const active = subscribe(() => () => { cleaned++; }, {}, parent);
  parent.unsubscribe();
  assert.equal(active.closed(), true);
  assert.equal(cleaned, 1);
  assert.equal(removed.length, 101);
  assert.equal(removed.at(-1), active);
});

test('unsubscribe cancels scheduled work without complete', async () => {
  const values = [];
  let cleaned = 0;
  const source = s => { const id = setTimeout(() => { s.next(1); s.complete(); }, 5); return () => { clearTimeout(id); cleaned++; }; };
  const sub = subscribe(source, { next: n => values.push(n), complete: () => values.push('complete') });
  sub.unsubscribe();
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.deepEqual(values, []);
  assert.equal(cleaned, 1);
});

test('take suppresses reentrant extra values but preserves upstream projection order', () => {
  let emitter;
  const seen = [];
  const result = take(1)(map(n => { seen.push(n); return n; })(s => { emitter = s; }));
  const values = [];
  const sub = subscribe(result, { next: n => { values.push(n); emitter.next(2); }, complete: () => values.push('complete') });
  emitter.next(1);
  assert.deepEqual(seen, [1, 2]);
  assert.deepEqual(values, [1, 'complete']);
  assert.equal(sub.closed(), true);
});

test('terminal delivery stops signals before physical closure and rejects reentrancy', () => {
  const values = [];
  let s;
  s = createSubscriber({ next: n => values.push(n), complete: () => {
    values.push(['terminal', s.isStopped(), s.closed()]);
    s.next(2); s.complete(); values.push('complete');
  } });
  s.next(1); s.complete();
  assert.deepEqual(values, [1, ['terminal', true, false], 'complete']);
  assert.equal(s.closed(), true);
});

test('map index resets independently on each subscription', () => {
  const result = map((n, index) => n + index)(of(10, 10));
  assert.deepEqual(collect(result).signals, [10, 11, 'complete']);
  assert.deepEqual(collect(result).signals, [10, 11, 'complete']);
});
