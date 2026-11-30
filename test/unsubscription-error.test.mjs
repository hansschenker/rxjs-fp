import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createSubscription, createSubscriber, subscribe, EMPTY_SUBSCRIPTION, UnsubscriptionError, createUnsubscriptionError } from '../dist/index.js';

const raises = (action, expected) => {
  assert.throws(action, error => {
    assert.ok(error instanceof UnsubscriptionError);
    assert.ok(error instanceof Error);
    assert.equal(error.name, 'UnsubscriptionError');
    assert.deepEqual(error.errors, expected);
    return true;
  });
};

test('functional factory and deprecated constructor share Error identity and message format', () => {
  const errors = [new Error('one'), 'two', 3];
  for (const result of [createUnsubscriptionError(errors), new UnsubscriptionError(errors)]) {
    assert.ok(result instanceof Error);
    assert.ok(result instanceof UnsubscriptionError);
    assert.equal(result.constructor, UnsubscriptionError);
    assert.equal(result.name, 'UnsubscriptionError');
    assert.equal(result.message, '3 errors occurred during unsubscription:\n1) Error: one\n  2) two\n  3) 3');
    assert.equal(result.errors, errors);
  }
});

test('no finalizer failure means no thrown error', () => {
  const sub = createSubscription(() => {});
  sub.add(() => {});
  assert.doesNotThrow(() => sub.unsubscribe());
  assert.equal(sub.closed(), true);
});

test('initial and registered teardown failures aggregate in execution order', () => {
  const trace = [];
  const first = new Error('initial');
  const second = new Error('function');
  const third = new Error('object');
  const reported = [];
  const sub = createSubscription(() => { trace.push('initial'); throw first; }, e => reported.push(e));
  sub.add(() => { trace.push('function'); throw second; });
  sub.add({ unsubscribe() { trace.push('object'); throw third; } });
  sub.add(() => trace.push('success'));
  raises(() => sub.unsubscribe(), [first, second, third]);
  assert.deepEqual(trace, ['initial', 'function', 'object', 'success']);
  assert.deepEqual(reported, []);
  assert.equal(sub.closed(), true);
  assert.doesNotThrow(() => sub.unsubscribe());
  assert.equal(trace.length, 4);
});

test('nested child and grandchild aggregate errors flatten in traversal order', () => {
  const trace = [];
  const root = createSubscription(() => { trace.push('root'); throw 'root'; });
  const child = createSubscription(() => { trace.push('child'); throw 'child'; });
  const grandchild = createSubscription(() => { trace.push('grandchild'); throw 'grandchild'; });
  child.add(grandchild);
  child.add(() => { trace.push('child tail'); throw 'child tail'; });
  root.add(child);
  root.add(() => { trace.push('root tail'); throw 'root tail'; });
  raises(() => root.unsubscribe(), ['root', 'child', 'grandchild', 'child tail', 'root tail']);
  assert.deepEqual(trace, ['root', 'child', 'grandchild', 'child tail', 'root tail']);
  assert.ok([root, child, grandchild].every(s => s.closed()));
});

test('existing aggregate from initial teardown and from ordinary finalizer flatten', () => {
  const first = new Error('one');
  const second = new Error('two');
  const root = createSubscription(() => { throw new UnsubscriptionError([first, second]); });
  root.add(() => { throw createUnsubscriptionError(['three', 'four']); });
  raises(() => root.unsubscribe(), [first, second, 'three', 'four']);
});

test('an empty aggregate is still a failure', () => {
  const root = createSubscription();
  root.add(() => { throw createUnsubscriptionError([]); });
  raises(() => root.unsubscribe(), []);
});

test('a plain error with errors property is not flattened by duck typing', () => {
  const fake = Object.assign(new Error('ordinary'), { name: 'UnsubscriptionError', errors: [1, 2] });
  const sub = createSubscription();
  sub.add(() => { throw fake; });
  raises(() => sub.unsubscribe(), [fake]);
});

test('failed child detaches from all parents before cleanup', () => {
  const a = createSubscription();
  const b = createSubscription();
  const failure = new Error('child');
  let calls = 0;
  const child = createSubscription(() => { calls++; throw failure; });
  a.add(child); b.add(child);
  raises(() => a.unsubscribe(), [failure]);
  assert.equal(b.closed(), false);
  assert.equal(child.closed(), true);
  assert.doesNotThrow(() => b.unsubscribe());
  assert.equal(calls, 1);
});

test('closed add executes immediately and throws the original exception', () => {
  const sub = createSubscription();
  sub.unsubscribe();
  const failure = new Error('late');
  assert.throws(() => sub.add(() => { throw failure; }), e => e === failure);
  assert.throws(() => EMPTY_SUBSCRIPTION.add({ unsubscribe() { throw failure; } }), e => e === failure);
  assert.equal(sub.closed(), true);
});

test('adding a failing child to a closed parent preserves the child aggregate', () => {
  const parent = createSubscription();
  parent.unsubscribe();
  const child = createSubscription(() => { throw 'child'; });
  raises(() => parent.add(child), ['child']);
  assert.equal(child.closed(), true);
});

test('a finalizer returned after synchronous completion throws at subscribe boundary', () => {
  const failure = new Error('late cleanup');
  const trace = [];
  const reported = [];
  assert.throws(() => subscribe(s => {
    s.complete();
    return () => { trace.push('cleanup'); throw failure; };
  }, { complete: () => trace.push('complete'), error: () => trace.push('error') }, undefined, e => reported.push(e)), e => e === failure);
  assert.deepEqual(trace, ['complete', 'cleanup']);
  assert.deepEqual(reported, []);
});

test('a finalizer returned after synchronous error throws after original error delivery', () => {
  const sourceError = new Error('source');
  const teardownError = new Error('cleanup');
  const trace = [];
  assert.throws(() => subscribe(s => {
    s.error(sourceError);
    return () => { trace.push('cleanup'); throw teardownError; };
  }, { error: e => trace.push(e) }), e => e === teardownError);
  assert.deepEqual(trace, [sourceError, 'cleanup']);
});

test('explicit unsubscribe from a subscribed source aggregates without sending terminal signals', () => {
  const trace = [];
  const failure = new Error('cleanup');
  const sub = subscribe(() => () => { trace.push('cleanup'); throw failure; }, {
    error: e => trace.push(e), complete: () => trace.push('complete')
  });
  raises(() => sub.unsubscribe(), [failure]);
  assert.deepEqual(trace, ['cleanup']);
});

test('terminal delivery occurs before aggregated cleanup when subscriber completes directly', () => {
  const trace = [];
  const s = createSubscriber({ complete: () => trace.push('complete') });
  s.add(() => { trace.push('cleanup'); throw 'failure'; });
  raises(() => s.complete(), ['failure']);
  assert.deepEqual(trace, ['complete', 'cleanup']);
  assert.equal(s.closed(), true);
  assert.doesNotThrow(() => s.complete());
});

test('7.8.2 message formatting preserves the null/undefined toString edge case after cleanup', () => {
  for (const value of [null, undefined]) {
    const trace = [];
    const sub = createSubscription();
    sub.add(() => { throw value; });
    sub.add(() => trace.push('cleanup'));
    assert.throws(() => sub.unsubscribe(), TypeError);
    assert.deepEqual(trace, ['cleanup']);
    assert.equal(sub.closed(), true);
  }
});
