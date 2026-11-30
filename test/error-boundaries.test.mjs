import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createSubscriber, createOperatorSubscriber, createSubscription, subscribe, of, map, UnsubscriptionError } from '../dist/index.js';

const nextTask = () => new Promise(resolve => setTimeout(resolve, 0));

test('consumer next errors are reported on a task, not an error signal or microtask', async () => {
  const trace = [];
  const failure = new Error('consumer');
  const sub = subscribe(of(1, 2), {
    next: n => { trace.push(n); if (n === 1) throw failure; },
    error: e => trace.push(['error', e]), complete: () => trace.push('complete')
  }, undefined, e => trace.push(['report', e]));
  assert.equal(sub.closed(), true);
  assert.deepEqual(trace, [1, 2, 'complete']);
  await Promise.resolve();
  assert.deepEqual(trace, [1, 2, 'complete']);
  await nextTask();
  assert.deepEqual(trace, [1, 2, 'complete', ['report', failure]]);
});

test('consumer error handler failure reports the replacement, not the source error', async () => {
  const trace = [];
  const failure = new Error('handler');
  const original = new Error('source');
  const sub = subscribe(s => { s.error(original); return () => trace.push('cleanup'); }, {
    error: e => { trace.push(e); throw failure; }, complete: () => trace.push('complete')
  }, undefined, e => trace.push(e));
  assert.equal(sub.closed(), true);
  assert.deepEqual(trace, [original, 'cleanup']);
  await nextTask();
  assert.deepEqual(trace, [original, 'cleanup', failure]);
});

test('consumer complete handler failure does not prevent resource cleanup', async () => {
  const trace = [];
  const failure = new Error('complete');
  const sub = subscribe(s => { s.add(() => trace.push('cleanup')); s.complete(); }, {
    complete: () => { trace.push('complete'); throw failure; }, error: e => trace.push(e)
  }, undefined, e => trace.push(e));
  assert.equal(sub.closed(), true);
  assert.deepEqual(trace, ['complete', 'cleanup']);
  await nextTask();
  assert.deepEqual(trace, ['complete', 'cleanup', failure]);
});

test('consumer callbacks preserve the observer receiver', () => {
  const observer = { count: 0, next(n) { this.count += n; }, complete() { this.count *= 2; } };
  subscribe(of(1, 2), observer);
  assert.equal(observer.count, 6);
  const failed = { received: undefined, error(e) { this.received = e; } };
  subscribe(s => s.error('source'), failed);
  assert.equal(failed.received, 'source');
});

test('missing error handler inherits the parent reporter without double scheduling', async () => {
  const trace = [];
  const parent = createSubscription(undefined, e => trace.push(e));
  const error = new Error('source');
  subscribe(s => s.error(error), {}, parent);
  assert.deepEqual(trace, []);
  await nextTask();
  assert.deepEqual(trace, [error]);
  parent.unsubscribe();
});

test('operator next failure becomes a downstream error and cancels upstream work', () => {
  const trace = [];
  const failure = new Error('operator');
  const destination = createSubscriber({ next: n => trace.push(n), error: e => trace.push(e), complete: () => trace.push('complete') });
  const upstream = createOperatorSubscriber(destination, n => { trace.push(['project', n]); if (n === 2) throw failure; destination.next(n * 2); });
  const sub = subscribe(s => { for (const n of [1, 2, 3]) { if (s.closed()) break; s.next(n); } return () => trace.push('cleanup'); }, upstream);
  assert.equal(sub, upstream);
  assert.deepEqual(trace, [['project', 1], 2, ['project', 2], failure, 'cleanup']);
  assert.ok(destination.closed() && upstream.closed());
});

test('operator complete handler failure becomes an error, not an unhandled report', async () => {
  const trace = [];
  const failure = new Error('operator complete');
  const destination = createSubscriber({ error: e => trace.push(e), complete: () => trace.push('complete') }, undefined, e => trace.push(['report', e]));
  const upstream = createOperatorSubscriber(destination, undefined, () => { throw failure; });
  upstream.add(() => trace.push('cleanup'));
  upstream.complete();
  assert.deepEqual(trace, [failure, 'cleanup']);
  await nextTask();
  assert.deepEqual(trace, [failure, 'cleanup']);
});

test('operator error handler failure replaces the original downstream error', () => {
  const trace = [];
  const sourceError = new Error('source');
  const replacement = new Error('replacement');
  const destination = createSubscriber({ error: e => trace.push(e) });
  const upstream = createOperatorSubscriber(destination, undefined, undefined, e => { trace.push(e); throw replacement; });
  upstream.add(() => trace.push('cleanup'));
  upstream.error(sourceError);
  assert.deepEqual(trace, [sourceError, replacement, 'cleanup']);
  assert.ok(destination.closed() && upstream.closed());
});

test('operator error handler may recover while its upstream subscriber still finalizes', () => {
  const trace = [];
  const destination = createSubscriber({ next: n => trace.push(n), complete: () => trace.push('complete') });
  const upstream = createOperatorSubscriber(destination, undefined, undefined, () => destination.next(42));
  upstream.add(() => trace.push('cleanup'));
  upstream.error('source');
  assert.equal(destination.closed(), false);
  assert.equal(upstream.closed(), true);
  destination.complete();
  assert.deepEqual(trace, [42, 'cleanup', 'complete']);
});

test('operator completion override can keep downstream active and upstream still finalizes', () => {
  const trace = [];
  const destination = createSubscriber({ next: n => trace.push(n), complete: () => trace.push('complete') });
  const upstream = createOperatorSubscriber(destination, undefined, () => destination.next(7));
  upstream.add(() => trace.push('cleanup'));
  upstream.complete();
  assert.equal(upstream.closed(), true);
  assert.equal(destination.closed(), false);
  destination.complete();
  assert.deepEqual(trace, [7, 'cleanup', 'complete']);
});

test('default operator handlers forward next, error and completion', () => {
  const trace = [];
  const destination = createSubscriber({ next: n => trace.push(n), error: e => trace.push(e) });
  const upstream = createOperatorSubscriber(destination);
  upstream.next(1); upstream.error('failure'); upstream.complete();
  assert.deepEqual(trace, [1, 'failure']);
  const complete = createSubscriber({ complete: () => trace.push('complete') });
  createOperatorSubscriber(complete).complete();
  assert.deepEqual(trace, [1, 'failure', 'complete']);
});

test('map isolates a final consumer exception from the projection and source lifecycle', async () => {
  const trace = [];
  const failure = new Error('consumer');
  const source = map(n => { trace.push(['project', n]); return n * 2; })(of(1, 2));
  subscribe(source, { next: n => { trace.push(n); if (n === 2) throw failure; }, error: e => trace.push(e), complete: () => trace.push('complete') }, undefined, e => trace.push(['report', e]));
  assert.deepEqual(trace, [['project', 1], 2, ['project', 2], 4, 'complete']);
  await nextTask();
  assert.deepEqual(trace.at(-1), ['report', failure]);
});

test('producer exception after terminal delivery is ignored by default', async () => {
  const trace = [];
  subscribe(s => { s.complete(); throw new Error('after complete'); }, { complete: () => trace.push('complete'), error: e => trace.push(e) }, undefined, e => trace.push(['report', e]));
  await nextTask();
  assert.deepEqual(trace, ['complete']);
});

test('operator finalize runs after base cleanup and once only', () => {
  const trace = [];
  const destination = createSubscriber({});
  const upstream = createOperatorSubscriber(destination, undefined, undefined, undefined, () => trace.push('finalize'));
  upstream.add(() => trace.push('cleanup'));
  destination.unsubscribe(); upstream.unsubscribe();
  assert.deepEqual(trace, ['cleanup', 'finalize']);
});

test('operator finalize is not called if base unsubscription throws (7.8.2)', () => {
  const trace = [];
  const destination = createSubscriber({});
  const upstream = createOperatorSubscriber(destination, undefined, undefined, undefined, () => trace.push('finalize'));
  upstream.add(() => { trace.push('cleanup'); throw new Error('failure'); });
  assert.throws(() => upstream.unsubscribe(), UnsubscriptionError);
  upstream.unsubscribe();
  assert.deepEqual(trace, ['cleanup']);
});
