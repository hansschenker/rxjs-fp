import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createSubscription, createSubscriber, EMPTY_SUBSCRIPTION, subscribe, subscribeWithOptions, subscribeWithParent, subscribeWithSubscriber, map, of } from '../dist/index.js';

// Instrument calls, not just cleanup, to detect duplicate ownership links.
const countUnsubscribe = subscription => {
  const original = subscription.unsubscribe;
  let calls = 0;
  subscription.unsubscribe = () => { calls++; original(); };
  return () => calls;
};

test('add returns void and remove deletes the first ordinary registration', () => {
  const trace = [];
  const sub = createSubscription();
  const fn = () => trace.push('fn');
  const object = { unsubscribe() { trace.push('object'); } };
  assert.equal(sub.add(fn), undefined);
  sub.add(object); sub.add(fn); sub.add(object);
  sub.remove(fn); sub.remove(object);
  sub.remove(() => {});
  sub.unsubscribe();
  assert.deepEqual(trace, ['fn', 'object']);
});

test('managed child is registered only once per parent', () => {
  const parent = createSubscription();
  const child = createSubscription();
  const calls = countUnsubscribe(child);
  parent.add(child); parent.add(child);
  parent.unsubscribe();
  assert.equal(calls(), 1);
  assert.equal(child.closed, true);
});

test('removing a managed child allows re-adding it in new registration order', () => {
  const trace = [];
  const parent = createSubscription();
  const child = createSubscription(() => trace.push('child'));
  parent.add(child); parent.add(child);
  parent.remove(child);
  assert.equal(child.closed, false);
  parent.add(() => trace.push('ordinary'));
  parent.add(child);
  parent.unsubscribe();
  assert.deepEqual(trace, ['ordinary', 'child']);
});

test('a child can detach from every parent without cancelling the parents', () => {
  const trace = [];
  const a = createSubscription(() => trace.push('a'));
  const b = createSubscription(() => trace.push('b'));
  const child = createSubscription(() => trace.push('child'));
  const calls = countUnsubscribe(child);
  a.add(child); b.add(child);
  child.unsubscribe();
  assert.equal(a.closed, false);
  assert.equal(b.closed, false);
  a.unsubscribe(); b.unsubscribe();
  assert.equal(calls(), 1);
  assert.deepEqual(trace, ['child', 'a', 'b']);
});

test('cancellation by one parent detaches the child from other parents', () => {
  const a = createSubscription();
  const b = createSubscription();
  const child = createSubscription();
  const calls = countUnsubscribe(child);
  a.add(child); b.add(child);
  a.unsubscribe();
  assert.equal(b.closed, false);
  assert.equal(child.closed, true);
  b.unsubscribe();
  assert.equal(calls(), 1);
});

test('removing one parent link preserves other parent ownership', () => {
  const a = createSubscription();
  const b = createSubscription();
  const child = createSubscription();
  a.add(child); b.add(child);
  a.remove(child); a.unsubscribe();
  assert.equal(child.closed, false);
  b.unsubscribe();
  assert.equal(child.closed, true);
});

test('self, void, null and closed child are no-ops for active parent', () => {
  const parent = createSubscription();
  const child = createSubscription();
  child.unsubscribe();
  const parentCalls = countUnsubscribe(parent);
  const childCalls = countUnsubscribe(child);
  parent.add(parent); parent.add(undefined); parent.add(null); parent.add(child);
  parent.unsubscribe();
  assert.equal(parentCalls(), 1);
  assert.equal(childCalls(), 0);
});

test('a closed parent immediately closes a newly added managed child', () => {
  const parent = createSubscription();
  parent.unsubscribe();
  let cleaned = 0;
  const child = createSubscription(() => cleaned++);
  parent.add(child);
  assert.equal(child.closed, true);
  assert.equal(cleaned, 1);
  child.unsubscribe();
  assert.equal(cleaned, 1);
});

test('initial teardown runs first and can remove pending finalizers', () => {
  const trace = [];
  const removed = () => trace.push('removed');
  const sub = createSubscription(() => {
    assert.equal(sub.closed, true);
    trace.push('initial');
    sub.remove(removed);
    sub.add(() => trace.push('late'));
  });
  sub.add(removed); sub.add(() => trace.push('remaining'));
  sub.unsubscribe(); sub.unsubscribe();
  assert.deepEqual(trace, ['initial', 'late', 'remaining']);
});

test('removal during finalizer execution does not alter the detached cleanup list', () => {
  const trace = [];
  const sub = createSubscription();
  const later = () => trace.push('later');
  sub.add(() => { trace.push('first'); sub.remove(later); });
  sub.add(later);
  sub.unsubscribe();
  assert.deepEqual(trace, ['first', 'later']);
});

test('nested and cyclic ownership is finite and each resource is finalized once', () => {
  const trace = [];
  const a = createSubscription(() => trace.push('a'));
  const b = createSubscription(() => trace.push('b'));
  const c = createSubscription(() => trace.push('c'));
  a.add(b); b.add(c); c.add(a);
  a.unsubscribe();
  assert.deepEqual(trace, ['a', 'b', 'c']);
  assert.ok([a, b, c].every(sub => sub.closed));
});

test('EMPTY_SUBSCRIPTION is closed and executes added finalizers immediately', () => {
  assert.equal(EMPTY_SUBSCRIPTION.closed, true);
  let cleaned = 0;
  EMPTY_SUBSCRIPTION.add(() => cleaned++);
  assert.equal(cleaned, 1);
});

test('subscriber is the managed child and returning it does not duplicate ownership', () => {
  let upstream;
  let calls;
  const parent = subscribe(downstream => {
    upstream = subscribe(() => {}, {}, downstream);
    calls = countUnsubscribe(upstream);
    return upstream;
  });
  parent.unsubscribe();
  assert.equal(calls(), 1);
  assert.equal(upstream.closed, true);
});

test('removing an active subscriber from its parent does not block subsequent signals', () => {
  const parent = createSubscription();
  let emitter;
  const values = [];
  const child = subscribe(s => { emitter = s; }, { next: n => values.push(n) }, parent);
  parent.remove(child);
  parent.unsubscribe();
  emitter.next(1); emitter.complete();
  assert.deepEqual(values, [1]);
  assert.equal(child.closed, true);
});

test('operator ownership cancels synchronous source before additional emissions', () => {
  const root = createSubscription();
  const projected = [];
  const values = [];
  subscribe(map(n => { projected.push(n); return n * 2; })(of(1, 2, 3)), {
    next: n => { values.push(n); root.unsubscribe(); },
    complete: () => assert.fail('cancellation is not completion')
  }, root);
  assert.deepEqual(projected, [1]);
  assert.deepEqual(values, [2]);
});

test('runtime ownership metadata is not reflectable and copied or inherited records are ordinary finalizers', () => {
  const parent = createSubscription();
  const original = createSubscription();
  const key = Symbol.for('rxjs-fp.internal.subscription-state.v1');
  assert.equal(Object.getOwnPropertyDescriptor(original, key), undefined);
  assert.deepEqual(Object.getOwnPropertySymbols(original), []);
  assert.deepEqual(Object.getOwnPropertySymbols(createSubscriber({})), []);
  let calls = 0;
  const copied = Object.create(original);
  copied.unsubscribe = () => { calls++; };
  parent.add(copied); parent.add(copied);
  parent.unsubscribe();
  assert.equal(calls, 2);
  assert.equal(original.closed, false);
  original.unsubscribe();
});

test('foreign symbol getters and proxy reflection traps are not invoked by identity lookup', () => {
  const parent = createSubscription();
  const key = Symbol.for('rxjs-fp.internal.subscription-state.v1');
  let calls = 0;
  const resource = { get [key]() { assert.fail('metadata getter called'); }, unsubscribe() { calls++; } };
  let reflections = 0;
  const proxy = new Proxy({ unsubscribe() { calls++; } }, {
    getOwnPropertyDescriptor() { reflections++; throw new Error('not inspectable'); }
  });
  parent.add(resource); parent.add(proxy);
  parent.unsubscribe();
  assert.equal(calls, 2);
  assert.equal(reflections, 0);
});

test('explicit prepared connection preserves subscriber identity without overload sniffing', () => {
  const seen = [];
  const sink = createSubscriber({ next: n => seen.push(n) });
  assert.equal(subscribeWithSubscriber(s => { assert.equal(s, sink); s.next(1); s.complete(); }, sink), sink);
  assert.deepEqual(seen, [1]);
  assert.equal(sink.closed, true);
});

test('explicit parent/options paths own a new subscription before source execution', () => {
  const parent = createSubscription();
  const trace = [];
  const child = subscribeWithParent(s => {
    trace.push(s.closed);
    parent.unsubscribe();
    trace.push(s.closed);
    return () => trace.push('cleanup');
  }, {}, parent);
  assert.equal(child.closed, true);
  assert.deepEqual(trace, [false, true, 'cleanup']);

  const p = createSubscription(); p.unsubscribe();
  const closed = subscribeWithOptions(s => {
    assert.equal(s.closed, true); return () => trace.push('late cleanup');
  }, undefined, { parent: p });
  assert.equal(closed.closed, true);
  assert.equal(trace.at(-1), 'late cleanup');
});
