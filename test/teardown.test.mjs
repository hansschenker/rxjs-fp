import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createObservable, createSubscription, subscribe, UnsubscriptionError } from '../dist/index.js';

test('all teardown forms can be registered and execute in registration order', () => {
  const trace = [];
  const parent = createSubscription();
  const child = createSubscription();
  child.add(() => trace.push('child'));
  parent.add(undefined);
  parent.add(() => trace.push('function'));
  const resource = { label: 'object', unsubscribe() { trace.push(this.label); } };
  parent.add(resource);
  parent.add(child);
  assert.deepEqual(trace, []);
  parent.unsubscribe(); parent.unsubscribe();
  assert.deepEqual(trace, ['function', 'object', 'child']);
  assert.equal(child.closed(), true);
});

test('producer may return void, a function, an unsubscribable or a subscription', () => {
  const trace = [];
  const child = createSubscription();
  child.add(() => trace.push('child'));
  const producers = [() => undefined, () => () => trace.push('function'),
    () => ({ unsubscribe() { trace.push('object'); } }), () => child];
  const subscriptions = producers.map(producer => subscribe(createObservable(producer)));
  assert.deepEqual(trace, []);
  subscriptions.forEach(s => { s.unsubscribe(); s.unsubscribe(); });
  assert.deepEqual(trace, ['function', 'object', 'child']);
});

test('object teardown returned after synchronous complete runs immediately', () => {
  const trace = [];
  const sub = subscribe(s => {
    s.complete();
    return { unsubscribe() { trace.push('cleanup'); } };
  }, { complete: () => trace.push('complete') });
  assert.deepEqual(trace, ['complete', 'cleanup']);
  assert.equal(sub.closed(), true);
  sub.unsubscribe();
  assert.deepEqual(trace, ['complete', 'cleanup']);
});

test('subscription returned after synchronous error closes immediately', () => {
  const trace = [];
  const child = createSubscription();
  child.add(() => trace.push('cleanup'));
  const failure = new Error('source failure');
  const sub = subscribe(s => { s.error(failure); return child; }, { error: e => trace.push(e) });
  assert.deepEqual(trace, [failure, 'cleanup']);
  assert.equal(sub.closed(), true);
  assert.equal(child.closed(), true);
});

test('closed subscription executes newly added object and child finalizers immediately', () => {
  const trace = [];
  const sub = createSubscription();
  const child = createSubscription();
  child.add(() => trace.push('child'));
  sub.unsubscribe();
  sub.add({ unsubscribe() { trace.push('object'); } });
  sub.add(child);
  sub.add(undefined);
  assert.deepEqual(trace, ['object', 'child']);
  assert.equal(child.closed(), true);
});

test('remove removes only the first matching object registration', () => {
  const trace = [];
  const sub = createSubscription();
  const resource = { unsubscribe() { trace.push('object'); } };
  sub.add(resource);
  sub.add(resource);
  sub.remove(resource);
  sub.unsubscribe();
  assert.deepEqual(trace, ['object']);
});

test('duplicate ordinary finalizers are not deduplicated', () => {
  const trace = [];
  const sub = createSubscription();
  const fn = () => trace.push('function');
  const resource = { unsubscribe() { trace.push('object'); } };
  sub.add(fn); sub.add(fn);
  sub.add(resource); sub.add(resource);
  sub.unsubscribe();
  assert.deepEqual(trace, ['function', 'function', 'object', 'object']);
});

test('throwing object finalizer does not prevent remaining cleanup (aggregated error)', () => {
  const trace = [];
  const errors = [];
  const sub = createSubscription(undefined, e => errors.push(e));
  const failure = new Error('resource failure');
  sub.add({ unsubscribe() { throw failure; } });
  sub.add(() => trace.push('cleanup'));
  assert.throws(() => sub.unsubscribe(), e => e instanceof UnsubscriptionError && e.errors.length === 1 && e.errors[0] === failure);
  assert.deepEqual(errors, []);
  assert.deepEqual(trace, ['cleanup']);
});
