# RxJS FP

## A functional reactive sequence library

A class-free reconstruction of RxJS in strongly typed TypeScript, developed by Hans Schenker with the help of **OpenAI ChatGPT (GPT-6.2)** as AI co-developer.

**M01 — Core** establishes a callable Observable, structural Observer, lifecycle-aware Subscriber, and closure-based Subscription. No class declarations, inheritance, lift mechanism, or runtime RxJS dependency.

```ts
type Observable<T> = (subscriber: Subscriber<T>) => Teardown;
type Operator<A, B> = (source: Observable<A>) => Observable<B>;
```

Constructing a pipeline is function composition; subscribing evaluates that description. Sources may produce zero, one, many, or indefinitely many values. Synchronous delivery is supported; scheduling, concurrency, and explicit sharing policies will follow.

```ts
import { of, map, take, subscribe, composeOperators } from './src/index.js';

const transform = composeOperators(
  map((n: number) => n * 2),
  take(2)
);
const result$ = transform(of(1, 2, 3, 4, 5));

subscribe(result$, {
  next: console.log,
  error: console.error,
  complete: () => console.log('Complete')
});
// 2, 4, Complete
```

## Verification

Node.js 22+ and TypeScript 5.8.3:

```sh
npm install
npm test
```

The tests use Node's built-in test runner and strict TypeScript compile-time assertions. M01 includes reference implementations of of, map, take and binary composition to demonstrate the execution contract, not to claim the full RxJS API.

See [M01 specification](docs/M01-core.md) and [contributors](CONTRIBUTORS.md).

## Roadmap

- [x] M01 — Core
- [ ] M02 — Typed composition
- [ ] M03 — Sources
- [ ] M04 — Value algebra
- [ ] M05 — Lifetime
- [ ] M06 — Higher-order algebra
- [ ] M07 — Coordination
- [ ] M08 — Time and schedulers
- [ ] M09 — Sharing
- [ ] M10 — Extended verification and compatibility

This is a new functional API, not a drop-in replacement for RxJS. The core uses private mutable closure state for resource ownership and lifecycle enforcement. No state is shared implicitly by the reference cold sources.
