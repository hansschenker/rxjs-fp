import { createObservable, createSubscriber, map, take, pipe, subscribeWithSubscriber } from '../dist/index.js';

// This source describes work. Nothing is emitted while the expression is constructed.
const source$ = createObservable(upstream => {
  console.log('source: connect');
  for (const n of [1, 2, 3, 4]) {
    if (upstream.closed) break;
    console.log('source: next', n);
    upstream.next(n);
  }
  console.log('source: closed =', upstream.closed);
  upstream.complete();
  return () => console.log('source: teardown');
});

const transform = pipe(
  map(n => {
    console.log('map: project', n);
    return n * 2;
  }),
  take(2),
  map(n => 'value=' + n)
);

const result$ = transform(source$);
console.log('expression constructed; no producer has run');

const sink = createSubscriber({
  next: value => console.log('sink: next', value),
  error: error => console.error('sink: error', error),
  complete: () => console.log('sink: complete', { stopped: sink.isStopped, closed: sink.closed })
});

const subscription = subscribeWithSubscriber(result$, sink);
console.log('subscription: closed =', subscription.closed);
