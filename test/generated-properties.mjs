import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fc from 'fast-check';
import { runScenario } from './differential-cases.mjs';

const integer = fc.integer({ min: -8, max: 8 });
const operator = fc.oneof(
  fc.record({ kind: fc.constant('map'), offset: integer, indexed: fc.boolean() }),
  fc.record({ kind: fc.constant('take'), count: fc.constantFrom(-1, 0, 1, 1.5, 2, 3, 5, Infinity, NaN) })
);
const grammar = fc.array(operator, { maxLength: 5 });
const action = fc.oneof(
  fc.record({ kind: fc.constant('next'), value: integer }),
  fc.constant({ kind: 'complete' }),
  fc.constant({ kind: 'error' }),
  fc.constant({ kind: 'cancel' })
);
const script = fc.array(action, { maxLength: 12 });
const ownerAction = fc.record({
  kind: fc.constantFrom('add', 'remove', 'unsubscribe', 'addFn', 'removeFn'),
  from: fc.integer({ min: 0, max: 3 }),
  to: fc.integer({ min: 0, max: 3 })
});

const flags = s => [s.isStopped, s.closed];
const errorValue = error => error instanceof Error ? [error.name, error.message] : error;
const captureReports = (a, trace) => {
  a.config.onUnhandledError = e => trace.push(['unhandled', errorValue(e)]);
  a.config.onStoppedNotification = (event, subscriber) => {
    trace.push(['stopped', event.kind, event.kind === 'N' ? event.value : event.kind === 'E' ? errorValue(event.error) : null, ...flags(subscriber)]);
  };
};
const compose = (a, ops, source, trace) => a.pipe(...ops.map(op =>
  op.kind === 'take' ? a.take(op.count) : a.map((value, index) => {
    trace.push(['project', value, index]);
    return value + op.offset + (op.indexed ? index : 0);
  })
))(source);
const connectPrepared = (a, source, sink) =>
  a.subscribePrepared ? a.subscribePrepared(source, sink) : a.subscribe(source, sink);

const coldCase = ({ ops, values }) => ({
  run(a, tasks) {
    const trace = [];
    captureReports(a, trace);
    const source = a.source(s => {
      trace.push(['connect', ...flags(s)]);
      s.add(() => trace.push('early-cleanup'));
      for (const n of values) {
        if (s.closed) break;
        trace.push(['source-next', n]);
        s.next(n);
      }
      s.complete();
      return () => trace.push('late-cleanup');
    });
    const output = compose(a, ops, source, trace);
    for (let run = 0; run < 2; run++) {
      const sink = a.safe({
        next: n => trace.push(['N', n, ...flags(sink)]),
        complete: () => trace.push(['C', ...flags(sink)]),
        error: e => trace.push(['E', errorValue(e), ...flags(sink)])
      });
      const sub = connectPrepared(a, output, sink);
      trace.push(['returned', sub === sink, sub.closed]);
      tasks.flush();
    }
    return trace;
  }
});

const reentrantCase = ({ ops, actions, reentries }) => ({
  run(a, tasks) {
    const trace = [];
    captureReports(a, trace);
    let upstream, cursor = 0;
    const source = a.source(s => {
      upstream = s;
      trace.push(['connect', ...flags(s)]);
      s.add(() => trace.push('early-cleanup'));
      return () => trace.push('late-cleanup');
    });
    const output = compose(a, ops, source, trace);
    const perform = command => {
      trace.push(['action', command.kind, command.kind === 'next' ? command.value : null]);
      if (command.kind === 'cancel') sink.unsubscribe();
      else if (upstream) {
        if (command.kind === 'next') upstream.next(command.value);
        if (command.kind === 'complete') upstream.complete();
        if (command.kind === 'error') upstream.error('script-error');
      }
    };
    const sink = a.safe({
      next: value => {
        trace.push(['N', value, ...flags(sink)]);
        if (cursor < reentries.length) perform(reentries[cursor++]);
      },
      complete: () => trace.push(['C', ...flags(sink)]),
      error: e => trace.push(['E', errorValue(e), ...flags(sink)])
    });
    const sub = connectPrepared(a, output, sink);
    for (const command of actions) perform(command);
    sink.unsubscribe();
    trace.push(['closed', sub.closed, upstream?.closed ?? null]);
    tasks.flush();
    return trace;
  }
});

const ownershipCase = ({ actions, failures }) => ({
  run(a) {
    const trace = [];
    const handles = Array.from({length:4}, (_, i) => a.subscription(() => {
      trace.push(['initial', i]);
      if (failures[i]) throw 'teardown-' + i;
    }));
    const fns = Array.from({length:4}, (_, i) => () => trace.push(['finalizer', i]));
    const run = fn => {
      try { fn(); }
      catch (error) {
        trace.push(['thrown', error instanceof a.UnsubscriptionError ? error.errors.map(errorValue) : errorValue(error)]);
      }
    };
    for (const action of actions) {
      trace.push(['action', action.kind, action.from, action.to]);
      const owner = handles[action.from], other = handles[action.to], fn = fns[action.to];
      run(() => {
        switch (action.kind) {
          case 'add': owner.add(other); break;
          case 'remove': owner.remove(other); break;
          case 'unsubscribe': owner.unsubscribe(); break;
          case 'addFn': owner.add(fn); break;
          case 'removeFn': owner.remove(fn); break;
        }
      });
      trace.push(handles.map(s => s.closed));
    }
    for (const handle of handles) run(() => handle.unsubscribe());
    trace.push(handles.map(s => s.closed));
    return trace;
  }
});

export const registerGeneratedProperties = (reference, adapters) => {
  const cases = [
    ['cold pipelines and independent subscriptions',
      fc.record({ ops: grammar, values: fc.array(integer, { maxLength: 12 }) }), coldCase],
    ['reentrant producer and cancellation scripts',
      fc.record({ ops: grammar, actions: script, reentries: script }), reentrantCase],
    ['subscription ownership graphs and teardown failures',
      fc.record({ actions: fc.array(ownerAction, { maxLength: 30 }), failures: fc.tuple(fc.boolean(), fc.boolean(), fc.boolean(), fc.boolean()) }), ownershipCase]
  ];
  const runs = Number(process.env.FC_NUM_RUNS ?? 200);
  const seed = Number(process.env.FC_SEED ?? 782);
  assert.ok(Number.isSafeInteger(runs) && runs > 0, 'FC_NUM_RUNS must be a positive integer');
  assert.ok(Number.isInteger(seed) && seed >= -2147483648 && seed <= 2147483647, 'FC_SEED must be a signed 32-bit integer');
  for (const [i, [name, arbitrary, scenario]] of cases.entries()) {
    test('generated 7.8.2 differential: ' + name, async t => {
      let generated = 0;
      const caseSeed = (seed + i) | 0;
      await fc.assert(fc.asyncProperty(arbitrary, async input => {
        const expected = await runScenario(reference, scenario(input));
        for (const [label, a] of adapters) {
          const actual = await runScenario(a, scenario(input));
          assert.deepEqual(actual, expected, label + ' trace differs from RxJS 7.8.2');
        }
        generated++;
      }), { seed: caseSeed, numRuns: runs });
      t.diagnostic('seed=' + caseSeed + '; generated=' + generated + '; comparisons=' + generated * adapters.length);
    });
  }
};
