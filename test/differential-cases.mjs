import assert from 'node:assert/strict';
import { withConfig } from './config-bracket.mjs';

const state = (a, s) => [a.stopped(s), a.closed(s)];
const traceObserver = trace => ({
  next: value => trace.push(['N', value]),
  error: error => trace.push(['E', error]),
  complete: () => trace.push(['C'])
});
const record = (a, source) => {
  const trace = [];
  const sub = a.subscribe(source, traceObserver(trace));
  return { trace, sub };
};
const catchError = action => {
  try { action(); } catch (error) { return error; }
  assert.fail('expected an exception');
};
const describeError = (a, e) => [e instanceof Error, e instanceof a.UnsubscriptionError, e.name, e.errors];
const cases = [];
const scenario = (name, expected, run) => cases.push({ name, expected, run });
export const scenarios = cases;

// Each implementation gets an independent timer queue and global configuration.
export const runScenario = async (api, item) => {
  const previousDelegate = api.timeoutProvider.delegate;
  const queue = new Map();
  let id = 0;
  const tasks = {
    size: () => queue.size,
    flush: () => {
      let remaining = 1000;
      while (queue.size) {
        if (--remaining === 0) throw new Error('timer queue failed to drain');
        const [key, job] = queue.entries().next().value;
        queue.delete(key);
        job();
      }
    }
  };
  return withConfig(api.config, { onUnhandledError: null, onStoppedNotification: null, Promise: undefined,
    useDeprecatedSynchronousErrorHandling: false, useDeprecatedNextContext: false }, async () => {
    api.timeoutProvider.delegate = {
      setTimeout: (fn, _delay, ...args) => { queue.set(++id, () => fn(...args)); return id; },
      clearTimeout: handle => { queue.delete(handle); }
    };
    try {
      const trace = await item.run(api, tasks);
      assert.equal(tasks.size(), 0, 'scenario left error-reporting tasks pending');
      return trace;
    } finally {
      api.timeoutProvider.delegate = previousDelegate;
    }
  });
};

scenario('lazy construction and independent map indexes', [0, [['N', 2], ['N', 5], ['C']], [['N', 2], ['N', 5], ['C']], 2], a => {
  let starts = 0;
  const source = a.source(s => { starts++; s.next(2); s.next(4); s.complete(); });
  const result = a.map((n, i) => n + i)(source);
  return [starts, record(a, result).trace, record(a, result).trace, starts];
});
scenario('map projection error terminates and cancels cooperative source', [['project', 1], ['N', 2], ['project', 2], ['E', 'projection'], 'cleanup'], a => {
  const trace = [];
  const source = a.source(s => { for (const n of [1, 2, 3]) { if (a.closed(s)) break; s.next(n); } return () => trace.push('cleanup'); });
  a.subscribe(a.map(n => { trace.push(['project', n]); if (n === 2) throw 'projection'; return n * 2; })(source), traceObserver(trace));
  return trace;
});
scenario('take nonpositive returns shared EMPTY without source initialization', [true, [['C']], true, [['C']], true, [['C']], 0], a => {
  let starts = 0;
  const source = a.source(() => { starts++; });
  const trace = [];
  for (const count of [0, -2, -Infinity]) { const result = a.take(count)(source); trace.push(result === a.empty, record(a, result).trace); }
  return [...trace, starts];
});
scenario('take unusual numeric counts on finite source', [[['C']], [['N', 1], ['C']], [['C']], [['N', 1], ['N', 2], ['N', 3], ['C']], [['N', 1], ['N', 2], ['C']]], a =>
  [NaN, 1.5, 0.5, Infinity, '2'].map(n => record(a, a.take(n)(a.of(1, 2, 3))).trace));
scenario('fractional and NaN counts wait for upstream terminal signal', [[[['N', 1]], false, [['N', 1], ['E', 'late']]], [[], false, [['E', 'late']]]], a => {
  return [1.5, NaN].map(n => {
    let upstream;
    const { trace, sub } = record(a, a.take(n)(a.source(s => { upstream = s; })));
    upstream.next(1); upstream.next(2);
    const before = [...trace]; const closed = a.closed(sub);
    upstream.error('late');
    return [before, closed, trace];
  });
});
scenario('take final value, completion and teardown ordering', [['N', 42, [false, false], [false, false]], ['C', [true, false], [false, false]], ['cleanup', [true, true], [true, true]]], a => {
  const trace = []; let upstream;
  const downstream = a.safe({ next: n => trace.push(['N', n, state(a, downstream), state(a, upstream)]), complete: () => trace.push(['C', state(a, downstream), state(a, upstream)]) });
  a.subscribe(a.take(1)(a.source(s => { upstream = s; return () => trace.push(['cleanup', state(a, downstream), state(a, upstream)]); })), downstream);
  upstream.next(42);
  return trace;
});
scenario('take stops synchronous source work and late returned cleanup', [0, 1, ['N', 0], 2, ['N', 1], ['C'], ['after', true], 'cleanup'], a => {
  const trace = [0]; // construction marker
  const source = a.source(s => { for (let i = 0; !a.closed(s) && i < 5; i++) { trace.push(i + 1); s.next(i); } trace.push(['after', a.closed(s)]); return () => trace.push('cleanup'); });
  a.subscribe(a.take(2)(source), traceObserver(trace));
  return trace;
});
scenario('take recursively accepts count and suppresses extra values', [1, 2, 3, 'complete', 'cleanup'], a => {
  let upstream; const trace = [];
  a.subscribe(a.take(3)(a.source(s => { upstream = s; return () => trace.push('cleanup'); })), { next: n => { trace.push(n); upstream.next(n + 1); }, complete: () => trace.push('complete') });
  upstream.next(1); return trace;
});
scenario('7.8.2 recursive upstream error wins over take completion', [1, 'recursive', 'cleanup'], a => {
  let upstream; const trace = [];
  a.subscribe(a.take(1)(a.source(s => { upstream = s; return () => trace.push('cleanup'); })), { next: n => { trace.push(n); upstream.error('recursive'); }, error: e => trace.push(e), complete: () => trace.push('complete') });
  upstream.next(1); return trace;
});
scenario('explicit unsubscribe during take next suppresses terminal delivery', [1, 'cleanup', true], a => {
  let upstream; const trace = [];
  const downstream = a.safe({ next: n => { trace.push(n); downstream.unsubscribe(); }, complete: () => trace.push('complete') });
  a.subscribe(a.take(1)(a.source(s => { upstream = s; return () => trace.push('cleanup'); })), downstream);
  upstream.next(1); return [...trace, a.closed(upstream)];
});
scenario('completion state and registration during terminal callback', [[true, false], 'original', 'added', [true, true]], a => {
  const trace = [];
  const s = a.safe({ complete: () => { trace.push(state(a, s)); s.add(() => trace.push('added')); } });
  s.add(() => trace.push('original')); s.complete();
  return [...trace, state(a, s)];
});
scenario('error state and explicit reentrant cancellation', [['error', 'source', true, false], ['cleanup', true, true], ['after', true, true]], a => {
  const trace = [];
  const s = a.safe({ error: e => { trace.push(['error', e, ...state(a, s)]); s.unsubscribe(); trace.push(['after', ...state(a, s)]); } });
  s.add(() => trace.push(['cleanup', ...state(a, s)])); s.error('source'); s.complete(); return trace;
});
scenario('already closed prepared subscriber still initializes and disposes', [[true, true, true], 'cleanup', true], a => {
  const trace = [];
  const s = a.safe(traceObserver(trace)); s.unsubscribe();
  const result = a.subscribe(a.source(upstream => { trace.push([upstream === s, ...state(a, upstream)]); upstream.next(1); upstream.complete(); return () => trace.push('cleanup'); }), s);
  return [...trace, result === s];
});
scenario('reentrant subscription to stopped but open subscriber registers cleanup', [[true, false], 'callback end', 'original', 'nested'], a => {
  const trace = [];
  const s = a.safe({ complete: () => { a.subscribe(a.source(up => { trace.push(state(a, up)); up.next(1); return () => trace.push('nested'); }), s); trace.push('callback end'); } });
  s.add(() => trace.push('original')); s.complete(); return trace;
});
scenario('ordinary finalizer multiplicity, removal and managed deduplication', ['initial', 'fn', 'obj', 'child', true], a => {
  const trace = []; const parent = a.subscription(() => trace.push('initial'));
  const fn = () => trace.push('fn'); const object = { unsubscribe: () => trace.push('obj') };
  const child = a.subscription(() => trace.push('child'));
  parent.add(fn); parent.add(object); parent.add(fn); parent.add(object); parent.add(child); parent.add(child); parent.add(parent);
  parent.remove(fn); parent.remove(object); parent.unsubscribe(); parent.unsubscribe();
  return [...trace, a.closed(child)];
});
scenario('multiple parents detach child without cancelling other owners', ['child', false, false, 'a', 'b', 1], a => {
  const trace = []; let count = 0;
  const p = a.subscription(() => trace.push('a')), q = a.subscription(() => trace.push('b'));
  const child = a.subscription(() => { count++; trace.push('child'); });
  p.add(child); q.add(child); child.unsubscribe(); trace.push(a.closed(p), a.closed(q)); p.unsubscribe(); q.unsubscribe(); return [...trace, count];
});
scenario('initial teardown removal and immediate late add ordering', ['initial', 'late', 'remaining'], a => {
  const trace = []; const remove = () => trace.push('removed');
  const parent = a.subscription(() => { trace.push('initial'); parent.remove(remove); parent.add(() => trace.push('late')); });
  parent.add(remove); parent.add(() => trace.push('remaining')); parent.unsubscribe(); return trace;
});
scenario('nested teardown errors flatten in execution order and close all owners', ['root', 'child', 'grand', 'tail', [true, true, 'UnsubscriptionError', ['root', 'child', 'grand']], true, true, true], a => {
  const trace = [];
  const root = a.subscription(() => { trace.push('root'); throw 'root'; });
  const child = a.subscription(() => { trace.push('child'); throw 'child'; });
  const grand = a.subscription(() => { trace.push('grand'); throw 'grand'; });
  child.add(grand); root.add(child); root.add(() => trace.push('tail'));
  const err = catchError(() => root.unsubscribe()); root.unsubscribe();
  return [...trace, describeError(a, err), a.closed(root), a.closed(child), a.closed(grand)];
});
scenario('closed add and late synchronous cleanup throw original exception', [true, 'complete', true], a => {
  const trace = []; const err = new Error('late'); const s = a.subscription(); s.unsubscribe();
  trace.push(catchError(() => s.add(() => { throw err; })) === err);
  const caught = catchError(() => a.subscribe(a.source(up => { up.complete(); return () => { throw err; }; }), { complete: () => trace.push('complete') }));
  return [...trace, caught === err];
});
scenario('consumer failures are out of band and global handler is looked up at delivery', [1, 2, 'complete', 1, ['new', 'consumer']], (a, tasks) => {
  const trace = []; a.config.onUnhandledError = e => trace.push(['old', e]);
  a.subscribe(a.of(1, 2), { next: n => { trace.push(n); if (n === 1) throw 'consumer'; }, complete: () => trace.push('complete') });
  trace.push(tasks.size()); a.config.onUnhandledError = e => trace.push(['new', e]); tasks.flush(); return trace;
});
scenario('stopped hook captures handler and original subscriber identity', [3, ['N', 1, true, true, true], ['E', 'late', true, true, true], ['C', undefined, true, true, true]], (a, tasks) => {
  const trace = []; const s = a.safe({});
  a.config.onStoppedNotification = (n, sub) => trace.push([n.kind, n.kind === 'N' ? n.value : n.kind === 'E' ? n.error : undefined, sub === s, ...state(a, sub)]);
  s.complete(); s.next(1); s.error('late'); s.complete(); trace.push(tasks.size()); a.config.onStoppedNotification = null; tasks.flush(); return trace;
});
scenario('of attempts completion after take cancellation', [['N', 1], ['C'], ['stopped', 'C', true]], (a, tasks) => {
  const trace = []; a.config.onStoppedNotification = (n, s) => trace.push(['stopped', n.kind, a.closed(s)]);
  a.subscribe(a.take(1)(a.of(1, 2, 3)), traceObserver(trace)); tasks.flush(); return trace;
});
scenario('legacy synchronous rethrow after root execution and cleanup', [1, 2, 'complete', 'cleanup', true, 0], (a, tasks) => {
  const trace = []; const err = new Error('legacy'); a.config.useDeprecatedSynchronousErrorHandling = true;
  const caught = catchError(() => a.subscribe(a.source(s => { s.next(1); s.next(2); s.complete(); return () => trace.push('cleanup'); }), { next: n => { trace.push(n); if (n === 1) throw err; }, complete: () => trace.push('complete') }));
  return [...trace, caught === err, tasks.size()];
});
scenario('deprecated next context cancels synchronously with derived receiver', [[true, 1], 0, true], a => {
  const trace = []; a.config.useDeprecatedNextContext = true;
  const observer = { sum: 0, next(n) { this.sum += n; trace.push([Object.getPrototypeOf(this) === observer, this.sum]); this.unsubscribe(); }, complete: () => trace.push('complete') };
  const s = a.subscribe(a.of(1, 2), observer); return [...trace, observer.sum, a.closed(s)];
});
scenario('operator error recovery closes upstream but keeps destination active', [42, 'cleanup', [true, true], [false, false], 'complete'], a => {
  const trace = []; const down = a.safe({ next: n => trace.push(n), complete: () => trace.push('complete') });
  const up = a.operatorSubscriber(down, undefined, undefined, () => down.next(42));
  up.add(() => trace.push('cleanup')); up.error('failure'); trace.push(state(a, up), state(a, down)); down.complete(); return trace;
});
scenario('operator finalization runs after successful base cleanup', ['cleanup', 'finalize'], a => {
  const trace = []; const down = a.safe({});
  const up = a.operatorSubscriber(down, undefined, undefined, undefined, () => trace.push('finalize'));
  up.add(() => trace.push('cleanup')); down.unsubscribe(); up.unsubscribe(); return trace;
});
scenario('Promise constructor precedence, empty and last-value resolution', ['configured', 2, 'explicit', 3, 4, undefined], async a => {
  const trace = [];
  a.config.Promise = function Configured(executor) { trace.push('configured'); return new Promise(executor); };
  function Explicit(executor) { trace.push('explicit'); return new Promise(executor); }
  trace.push(await a.toPromise(a.of(1, 2))); await a.forEach(a.of(3, 4), n => trace.push(n), Explicit);
  a.config.Promise = undefined; trace.push(await a.toPromise(a.empty)); return trace;
});
scenario('forEach rejects callback error and synchronously cancels producer', [1, 'cleanup', true], async a => {
  const trace = []; const failure = new Error('callback');
  const source = a.source(s => { for (const n of [1, 2, 3]) { if (a.closed(s)) break; s.next(n); } return () => trace.push('cleanup'); });
  try { await a.forEach(source, n => { trace.push(n); throw failure; }); assert.fail('expected rejection'); }
  catch (e) { trace.push(e === failure); }
  return trace;
});

// M02: the same composition scenarios run through both libraries' own pipe.
scenario('pipe zero functions returns the shared generic identity', [true, true, 42, 'x'], a => {
  const value = {};
  const id = a.pipe();
  return [id === a.identity, id(value) === value, id(42), id('x')];
});
scenario('pipe one function preserves identity without executing it', [true, 0, 6, 1], a => {
  let calls = 0;
  const fn = n => { calls++; return n * 2; };
  const result = a.pipe(fn);
  return [result === fn, calls, result(3), calls];
});
scenario('pipe composes ordinary heterogeneous functions in left-to-right order', [0, ['increment', 3], ['stringify', 4], ['predicate', '4'], true], a => {
  const trace = [];
  const fn = a.pipe(n => { trace.push(['increment', n]); return n + 1; },
    n => { trace.push(['stringify', n]); return String(n); },
    s => { trace.push(['predicate', s]); return s === '4'; });
  const before = trace.length;
  const output = fn(3);
  return [before, ...trace, output];
});
scenario('pipe longer than nine functions preserves execution order and output', [12, [0,1,2,3,4,5,6,7,8,9,10,11]], a => {
  const trace = [];
  const functions = Array.from({length: 12}, (_, i) => n => { trace.push(i); return n + 1; });
  const output = a.pipe(...functions)(0);
  return [output, trace];
});
scenario('pipe ordinary exception stops later functions and keeps error identity', ['first', 'second', true], a => {
  const trace = [];
  const failure = new Error('ordinary');
  const fn = a.pipe(n => { trace.push('first'); return n; }, () => { trace.push('second'); throw failure; }, n => { trace.push('never'); return n; });
  return [...trace, ...(() => { const error = catchError(() => fn(1)); return [...trace, error === failure]; })()];
});
scenario('pipe composition is associative for pure functions', [true, 8, 8], a => {
  const f = n => n + 1, g = n => n * 2, h = n => n - 2;
  const left = a.pipe(a.pipe(f, g), h)(4);
  const right = a.pipe(f, a.pipe(g, h))(4);
  return [left === right, left, right];
});
scenario('pipe constructs lazy Observable and coordinates map, take, terminal delivery and cleanup', ['constructed', 'connect', ['source',1], ['map',1], ['N','value=2'], ['source',2], ['map',2], ['N','value=4'], ['C',true,false], ['source closed',true], 'teardown', ['sink closed',true]], a => {
  const trace = [];
  const source = a.source(s => {
    trace.push('connect');
    for (const n of [1,2,3,4]) {
      if (a.closed(s)) break;
      trace.push(['source',n]); s.next(n);
    }
    trace.push(['source closed',a.closed(s)]); s.complete();
    return () => trace.push('teardown');
  });
  const transform = a.pipe(a.map(n => { trace.push(['map',n]); return n*2; }),a.take(2),a.map(n => 'value='+n));
  const result = transform(source);
  trace.push('constructed');
  const sink = a.safe({next: value => trace.push(['N',value]),complete: () => trace.push(['C',...state(a,sink)])});
  const sub = a.subscribe(result,sink);
  return [...trace,['sink closed',a.closed(sub)]];
});
scenario('pipe Observable chain allocates index and count independently for every subscription', [[['N','10:0'],['N','10:1'],['C']],[['N','10:0'],['N','10:1'],['C']]], a => {
  const transform = a.pipe(a.map((n,i) => n+':'+i),a.take(2));
  const source = transform(a.of(10,10,10));
  return [record(a,source).trace, record(a,source).trace];
});
scenario('pipe projection failure crosses take and cancels before further source work', [['project',1],['N','2'],['project',2],['E','projection'],'cleanup'], a => {
  const trace = [];
  const source = a.source(s => {
    for (const n of [1,2,3]) { if (a.closed(s)) break; s.next(n); }
    return () => trace.push('cleanup');
  });
  const result = a.pipe(a.map(n => {trace.push(['project',n]); if(n===2) throw 'projection';return n*2;}),a.take(3),a.map(String))(source);
  a.subscribe(result,traceObserver(trace));
  return trace;
});
scenario('pipe explicit cancellation disposes upstream without completing downstream', [['N',2],'cleanup',true,true], a => {
  const trace = []; let upstream;
  const source = a.source(s => {upstream=s;return () => trace.push('cleanup');});
  const result = a.pipe(a.map(n => n*2),a.take(3))(source);
  const sub = a.subscribe(result,traceObserver(trace));
  upstream.next(1); sub.unsubscribe(); upstream.next(2);
  return [...trace,a.closed(upstream),a.closed(sub)];
});

// M02.1: property semantics and reentrant pure transition continuations.
scenario('producer uses RxJS-style while (!subscriber.closed) without normalization', ['boolean','boolean',1,2,3,'complete',true,'cleanup'], a => {
  const trace = [];
  const source = a.source(s => {
    trace.push(typeof s.closed, typeof s.isStopped);
    let n = 0;
    while (!s.closed) {
      if (++n > 10) throw new Error('producer failed to stop');
      s.next(n);
    }
    trace.push(s.closed);
    return () => trace.push('cleanup');
  });
  a.subscribe(a.take(3)(source), { next: n => trace.push(n), complete: () => trace.push('complete') });
  return trace;
});
scenario('map commits its index before a projection recursively emits', [['project',1,0],['project',2,1],['N','2:1'],['N','1:0'],['C'],'cleanup'], a => {
  const trace=[];let upstream;
  const result=a.map((n,i)=>{trace.push(['project',n,i]);if(n===1)upstream.next(2);return n+':'+i;})(a.source(s=>{upstream=s;return()=>trace.push('cleanup');}));
  a.subscribe(result,traceObserver(trace));
  upstream.next(1);upstream.complete();return trace;
});
scenario('fractional take rechecks live count after a reentrant suppressed emission', [1,'complete','cleanup'], a => {
  const trace=[];let upstream;
  a.subscribe(a.take(1.5)(a.source(s=>{upstream=s;return()=>trace.push('cleanup');})), {
    next:n=>{trace.push(n);upstream.next(2);},complete:()=>trace.push('complete')
  });
  upstream.next(1);return trace;
});
scenario('deprecated map thisArg uses the original receiver and per-subscription index', [[['N',5],['N',7],['C']],[['N',5],['N',7],['C']]], a => {
  const context={base:4};
  const source=a.map(function(n,i){assert.equal(this,context);return this.base+n+i;},context)(a.of(1,2));
  return [record(a,source).trace,record(a,source).trace];
});
