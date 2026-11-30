import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { config, createSubscriber, createSubscription, subscribe, of, map, forEach, toPromise } from '../dist/index.js';
import { timeoutProvider } from '../dist/timeout-provider.js';

const defaults = { ...config };
afterEach(() => { Object.assign(config, defaults); timeoutProvider.delegate = undefined; });
const fakeTasks = () => {
  const jobs = new Map();
  let id = 0;
  timeoutProvider.delegate = {
    setTimeout(fn, delay, ...args) { jobs.set(++id, () => fn(...args)); return id; },
    clearTimeout(handle) { jobs.delete(handle); }
  };
  return { size: () => jobs.size, flush: () => { for (const [handle, job] of jobs) { jobs.delete(handle); job(); } } };
};

test('config has the exact five 7.8.2 defaults', () => {
  assert.deepEqual(config, { onUnhandledError: null, onStoppedNotification: null, Promise: undefined,
    useDeprecatedSynchronousErrorHandling: false, useDeprecatedNextContext: false });
});

test('unhandled errors are asynchronous and use the latest configured handler', () => {
  const tasks = fakeTasks();
  const trace = [];
  const failure = new Error('consumer');
  config.onUnhandledError = e => trace.push(['old', e]);
  subscribe(of(1, 2), { next(n) { trace.push(n); if (n === 1) throw failure; }, complete: () => trace.push('complete') });
  assert.deepEqual(trace, [1, 2, 'complete']);
  assert.equal(tasks.size(), 1);
  config.onUnhandledError = e => trace.push(['new', e]);
  tasks.flush();
  assert.deepEqual(trace, [1, 2, 'complete', ['new', failure]]);
});

test('default unhandled reporting throws on the scheduled task when no hook exists', () => {
  const tasks = fakeTasks();
  const failure = new Error('unhandled');
  subscribe(s => s.error(failure));
  assert.equal(tasks.size(), 1);
  assert.throws(() => tasks.flush(), e => e === failure);
});

test('global hook receives unhandled source and consumer terminal callback failures', () => {
  const tasks = fakeTasks();
  const errors = [];
  config.onUnhandledError = e => errors.push(e);
  subscribe(s => s.error('missing'));
  subscribe(s => s.error('source'), { error() { throw 'handler'; } });
  subscribe(of(), { complete() { throw 'complete'; } });
  assert.deepEqual(errors, []);
  tasks.flush();
  assert.deepEqual(errors, ['missing', 'handler', 'complete']);
});

test('stopped notifications capture the hook and actual subscriber when scheduled', () => {
  const tasks = fakeTasks();
  const trace = [];
  const s = createSubscriber({ complete: () => trace.push('complete') });
  config.onStoppedNotification = (n, sub) => trace.push([n, sub]);
  s.complete(); s.next(1); s.error('late'); s.complete();
  config.onStoppedNotification = null;
  assert.deepEqual(trace, ['complete']);
  tasks.flush();
  assert.deepEqual(trace, ['complete', [{kind:'N',value:1,error:undefined},s],
    [{kind:'E',value:undefined,error:'late'},s], [{kind:'C',value:undefined,error:undefined},s]]);
});

test('stopped notifications also cover cancellation and reentrant terminal delivery', () => {
  const tasks = fakeTasks();
  const signals = [];
  config.onStoppedNotification = n => signals.push(n.kind);
  let s;
  s = createSubscriber({ complete() { s.next(1); s.complete(); } });
  s.complete();
  const cancelled = createSubscriber({});
  cancelled.unsubscribe(); cancelled.error('late');
  assert.deepEqual(signals, []);
  tasks.flush();
  assert.deepEqual(signals, ['N','C','E']);
});

test('a producer throw after complete is a stopped error notification, not an unhandled error', () => {
  const tasks = fakeTasks();
  const trace = [];
  config.onStoppedNotification = n => trace.push(n);
  config.onUnhandledError = e => trace.push(e);
  subscribe(s => { s.complete(); throw 'late'; });
  tasks.flush();
  assert.deepEqual(trace, [{kind:'E',value:undefined,error:'late'}]);
});

test('stopped notifications without a handler do not schedule tasks', () => {
  const tasks = fakeTasks();
  const s = createSubscriber({});
  s.unsubscribe(); s.next(1); s.error('late'); s.complete();
  assert.equal(tasks.size(), 0);
});

test('timeout provider delegates scheduling, arguments and cancellation', () => {
  const tasks = fakeTasks();
  const trace = [];
  const handle = timeoutProvider.setTimeout(() => trace.push('cancelled'), 10);
  timeoutProvider.clearTimeout(handle);
  timeoutProvider.setTimeout((...args) => trace.push(args), 5, 1, 'two');
  tasks.flush();
  assert.deepEqual(trace, [[1,'two']]);
});

test('legacy synchronous error handling rethrows after source finishes and cleanup runs', () => {
  const tasks = fakeTasks();
  const trace = [];
  const failure = new Error('next');
  config.useDeprecatedSynchronousErrorHandling = true;
  config.onUnhandledError = e => trace.push(e);
  assert.throws(() => subscribe(s => { s.next(1); s.next(2); s.complete(); return () => trace.push('cleanup'); }, {
    next(n) { trace.push(n); if (n === 1) throw failure; }, complete() { trace.push('complete'); }
  }), e => e === failure);
  assert.deepEqual(trace, [1,2,'complete','cleanup']);
  assert.equal(tasks.size(), 0);
});

test('legacy synchronous error handling rethrows an unhandled source error and resets the root', () => {
  config.useDeprecatedSynchronousErrorHandling = true;
  const failure = new Error('source');
  assert.throws(() => subscribe(s => { throw failure; }), e => e === failure);
  assert.doesNotThrow(() => subscribe(of(1)));
});

test('nested subscriptions share the legacy root context and the last captured error wins', () => {
  const trace = [];
  const first = new Error('first');
  const last = new Error('last');
  config.useDeprecatedSynchronousErrorHandling = true;
  assert.throws(() => subscribe(map(n => n)(of(1, 2)), { next(n) {
    subscribe(of(n), () => { throw n === 1 ? first : last; });
    trace.push(n);
  }, complete() { trace.push('complete'); } }), e => e === last);
  assert.deepEqual(trace, [1,2,'complete']);
});

test('legacy error handling outside an active error context does not schedule a report', () => {
  const tasks = fakeTasks();
  config.useDeprecatedSynchronousErrorHandling = true;
  const s = createSubscriber({ next() { throw 'outside'; } });
  s.next(1);
  assert.equal(tasks.size(), 0);
  s.unsubscribe();
});

test('legacy next context is a derived observer that can cancel synchronously', () => {
  const trace = [];
  config.useDeprecatedNextContext = true;
  const observer = { count: 0, next(n) {
    assert.equal(Object.getPrototypeOf(this), observer);
    this.count += n;
    trace.push(this.count);
    this.unsubscribe();
  }, complete() { trace.push('complete'); } };
  const sub = subscribe(of(1, 2, 3), observer);
  assert.equal(observer.count, 0);
  assert.deepEqual(trace, [1]);
  assert.equal(sub.closed(), true);
});

test('legacy next context binds error and complete handlers to their derived observer', () => {
  config.useDeprecatedNextContext = true;
  const trace = [];
  const observer = { marker: 7, error(e) { trace.push([this.marker,e,typeof this.unsubscribe]); },
    complete() { trace.push([this.marker,'complete',typeof this.unsubscribe]); } };
  subscribe(s => s.error('failure'), observer);
  subscribe(of(), observer);
  assert.deepEqual(trace, [[7,'failure','function'],[7,'complete','function']]);
});

test('legacy context captures native bind even if an observer method overrides bind', () => {
  config.useDeprecatedNextContext = true;
  const trace = [];
  function next(n) { trace.push(n); this.unsubscribe(); }
  next.bind = () => { throw new Error('incorrect bind'); };
  subscribe(of(1,2), { next });
  assert.deepEqual(trace, [1]);
});

test('positional callback overloads remain valid without legacy observer context', () => {
  config.useDeprecatedNextContext = true;
  const trace = [];
  subscribe(of(1,2), function(n) { trace.push([n,typeof this.unsubscribe]); }, null, () => trace.push('complete'));
  subscribe(s => s.error('failure'), null, e => trace.push(e), null);
  subscribe(of(), undefined, undefined, () => trace.push('empty'));
  assert.deepEqual(trace, [[1,'undefined'],[2,'undefined'],'complete','failure','empty']);
});

test('prototype reporter override remains asynchronous through timeout provider', () => {
  const tasks = fakeTasks();
  const trace = [];
  config.onUnhandledError = e => trace.push(['global',e]);
  const parent = createSubscription(undefined, e => trace.push(['parent',e]));
  subscribe(s => s.error('failure'), {}, parent);
  assert.deepEqual(trace, []);
  tasks.flush();
  assert.deepEqual(trace, [['parent','failure']]);
});

test('configured Promise constructor is used by both conversions', async () => {
  const trace = [];
  config.Promise = function Configured(executor) { trace.push('configured'); return new Promise(executor); };
  assert.equal(await toPromise(of(1,2)), 2);
  await forEach(of(3,4), n => trace.push(n));
  assert.deepEqual(trace, ['configured','configured',3,4]);
});

test('explicit Promise constructor overrides config and native Promise is fallback', async () => {
  const trace = [];
  config.Promise = function Configured(executor) { trace.push('configured'); return new Promise(executor); };
  function Explicit(executor) { trace.push('explicit'); return new Promise(executor); }
  assert.equal(await toPromise(of(1), Explicit), 1);
  await forEach(of(), () => {}, Explicit);
  assert.deepEqual(trace, ['explicit','explicit']);
  config.Promise = undefined;
  assert.ok(toPromise(of()) instanceof Promise);
  assert.equal(await toPromise(of()), undefined);
});

test('promise conversions reject source errors; forEach rejects and cancels on callback failure', async () => {
  const failure = new Error('failure');
  await assert.rejects(toPromise(s => s.error(failure)), e => e === failure);
  await assert.rejects(forEach(s => s.error(failure), () => {}), e => e === failure);
  const trace = [];
  const source = s => { for (const n of [1,2,3]) { if (s.closed()) break; s.next(n); } return () => trace.push('cleanup'); };
  await assert.rejects(forEach(source, n => { trace.push(n); throw failure; }), e => e === failure);
  assert.deepEqual(trace, [1,'cleanup']);
});
