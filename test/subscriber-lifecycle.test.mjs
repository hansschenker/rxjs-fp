import { test } from 'node:test';
import assert from 'node:assert/strict';
import { config, createSubscriber, createOperatorSubscriber, createSubscription, subscribe, of, take, UnsubscriptionError } from '../dist/index.js';
import { timeoutProvider } from '../dist/timeout-provider.js';

const state = subscriber => [subscriber.isStopped, subscriber.closed];

// Reference: RxJS 7.8.2 Subscriber.ts, Subscription.ts and Observable.ts.
test('active subscriber and plain subscription have distinct state responsibilities', () => {
  const s = createSubscriber({});
  const resource = createSubscription();
  assert.deepEqual(state(s), [false, false]);
  assert.equal(resource.closed, false);
  assert.equal('isStopped' in resource, false);
  s.unsubscribe(); resource.unsubscribe();
  assert.deepEqual(state(s), [true, true]);
});

test('complete stops signals before closing resources; finalizers see both flags true', () => {
  const trace = [];
  const s = createSubscriber({ next: n => trace.push(n), complete: () => trace.push(['complete', ...state(s)]) });
  s.add(() => trace.push(['teardown', ...state(s)]));
  s.next(1); s.complete();
  trace.push(['after', ...state(s)]);
  assert.deepEqual(trace, [1, ['complete', true, false], ['teardown', true, true], ['after', true, true]]);
});

test('error stops signals before closing resources and preserves payload identity', () => {
  const trace = [];
  const failure = new Error('source');
  const s = createSubscriber({ error: e => trace.push(['error', e, ...state(s)]), complete: () => trace.push('complete') });
  s.add(() => trace.push(['teardown', ...state(s)]));
  s.error(failure);
  assert.deepEqual(trace, [['error', failure, true, false], ['teardown', true, true]]);
  assert.deepEqual(state(s), [true, true]);
});

test('explicit cancellation sets both states without terminal delivery', () => {
  const trace = [];
  const s = createSubscriber({ next: n => trace.push(n), complete: () => trace.push('complete'), error: e => trace.push(e) });
  s.add(() => trace.push(['cleanup', ...state(s)]));
  s.unsubscribe(); s.unsubscribe(); s.next(1); s.error('late'); s.complete();
  assert.deepEqual(trace, [['cleanup', true, true]]);
});

test('reentrant cancellation during complete closes immediately and runs cleanup once', () => {
  const trace = [];
  const s = createSubscriber({ complete: () => {
    trace.push(['before', ...state(s)]);
    s.unsubscribe();
    trace.push(['after', ...state(s)]);
  } });
  s.add(() => trace.push('cleanup'));
  s.complete(); s.unsubscribe();
  assert.deepEqual(trace, [['before', true, false], 'cleanup', ['after', true, true]]);
});

test('stopped but open subscriber can register and remove resources during terminal delivery', () => {
  const trace = [];
  const removed = () => trace.push('removed');
  const s = createSubscriber({ complete: () => {
    s.remove(removed);
    s.add(() => trace.push('added during complete'));
    trace.push(['complete body', ...state(s)]);
  } });
  s.add(removed); s.add(() => trace.push('original'));
  s.complete();
  assert.deepEqual(trace, [['complete body', true, false], 'original', 'added during complete']);
});

test('children added during terminal delivery are owned until actual closure', () => {
  const trace = [];
  let child;
  const s = createSubscriber({ complete: () => {
    child = createSubscriber({}, s);
    child.add(() => trace.push(['child cleanup', ...state(child)]));
    trace.push(['child attached', ...state(child)]);
  } });
  s.complete();
  assert.deepEqual(trace, [['child attached', false, false], ['child cleanup', true, true]]);
  assert.deepEqual(state(child), [true, true]);
});

test('operator terminal override observes stopped but open upstream and active destination', () => {
  const trace = [];
  const downstream = createSubscriber({});
  const upstream = createOperatorSubscriber(downstream, undefined, () => {
    trace.push([state(upstream), state(downstream)]);
  }, undefined, () => trace.push(['finalize', ...state(upstream)]));
  upstream.add(() => trace.push(['cleanup', ...state(upstream)]));
  upstream.complete();
  assert.deepEqual(trace, [[[true, false], [false, false]], ['cleanup', true, true], ['finalize', true, true]]);
  assert.deepEqual(state(downstream), [false, false]);
  downstream.unsubscribe();
});

test('take completes downstream before upstream is stopped or closed', () => {
  const trace = [];
  let upstream;
  const downstream = createSubscriber({
    next: n => trace.push(['next', n, state(downstream), state(upstream)]),
    complete: () => trace.push(['complete', state(downstream), state(upstream)])
  });
  subscribe(take(1)(s => { upstream = s; return () => trace.push(['cleanup', state(downstream), state(upstream)]); }), downstream);
  upstream.next(42);
  assert.deepEqual(trace, [['next', 42, [false, false], [false, false]], ['complete', [true, false], [false, false]], ['cleanup', [true, true], [true, true]]]);
});

test('already closed prepared subscriber still initializes source and executes returned cleanup', () => {
  const trace = [];
  const s = createSubscriber({ next: n => trace.push(n), complete: () => trace.push('complete') });
  s.unsubscribe();
  const result = subscribe(upstream => {
    trace.push(['initialize', upstream === s, ...state(upstream)]);
    upstream.next(1); upstream.complete();
    return () => trace.push('cleanup');
  }, s);
  assert.equal(result, s);
  assert.deepEqual(trace, [['initialize', true, true, true], 'cleanup']);
});

test('reentrant subscribe to stopped but open prepared subscriber attempts initialization and defers teardown', () => {
  const trace = [];
  const s = createSubscriber({ next: n => trace.push(n), complete: () => {
    subscribe(upstream => {
      trace.push(['initialize', upstream === s, ...state(upstream)]);
      upstream.next(1); upstream.complete();
      return () => trace.push('nested cleanup');
    }, s);
    trace.push('end callback');
  } });
  s.add(() => trace.push('original cleanup'));
  s.complete();
  assert.deepEqual(trace, [['initialize', true, true, false], 'end callback', 'original cleanup', 'nested cleanup']);
});

test('stopped notification hook sees reentrant and late signals without duplicate terminal delivery', () => {
  const trace = [];
  const tasks = [];
  const originalHook = config.onStoppedNotification;
  const originalDelegate = timeoutProvider.delegate;
  try {
    config.onStoppedNotification = (notification, subscriber) => trace.push([notification.kind, subscriber === s, ...state(subscriber)]);
    timeoutProvider.delegate = { setTimeout: fn => { tasks.push(fn); return tasks.length; }, clearTimeout: () => {} };
    const s = createSubscriber({ complete: () => { s.next(1); s.error('late'); s.complete(); } });
    s.complete(); s.next(2);
    assert.equal(tasks.length, 4);
    // Run while the lexical subscriber identity is still accessible.
    tasks.forEach(fn => fn());
    assert.deepEqual(trace, [['N', true, true, true], ['E', true, true, true], ['C', true, true, true], ['N', true, true, true]]);
  } finally {
    config.onStoppedNotification = originalHook;
    timeoutProvider.delegate = originalDelegate;
  }
});

test('failed teardown leaves physical state closed and does not permit duplicate signals', () => {
  const trace = [];
  const s = createSubscriber({ complete: () => trace.push(['complete', ...state(s)]) });
  const failure = new Error('cleanup');
  s.add(() => { trace.push(['cleanup', ...state(s)]); throw failure; });
  assert.throws(() => s.complete(), e => e instanceof UnsubscriptionError && e.errors[0] === failure);
  s.complete(); s.unsubscribe();
  assert.deepEqual(state(s), [true, true]);
  assert.deepEqual(trace, [['complete', true, false], ['cleanup', true, true]]);
});

test('of on closed subscriber attempts only completion, as fromArrayLike does in 7.8.2', () => {
  const tasks = [];
  const stopped = [];
  const originalHook = config.onStoppedNotification;
  const originalDelegate = timeoutProvider.delegate;
  try {
    config.onStoppedNotification = n => stopped.push(n.kind);
    timeoutProvider.delegate = { setTimeout: fn => { tasks.push(fn); return tasks.length; }, clearTimeout: () => {} };
    const s = createSubscriber({});
    s.unsubscribe();
    subscribe(of(1, 2), s);
    tasks.forEach(fn => fn());
    assert.deepEqual(stopped, ['C']);
  } finally {
    config.onStoppedNotification = originalHook;
    timeoutProvider.delegate = originalDelegate;
  }
});

test('lifecycle accessors are live boolean getters, not truthy function objects', () => {
  const s = createSubscriber({});
  assert.equal(typeof s.closed, 'boolean');
  assert.equal(typeof s.isStopped, 'boolean');
  assert.throws(() => { s.closed = true; }, TypeError);
  assert.throws(() => { s.isStopped = true; }, TypeError);
  s.unsubscribe();
  assert.equal(s.closed, true);
  assert.equal(s.isStopped, true);
});
