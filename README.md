# RxJS FP

## A functional reactive sequence library

A function-first reactive library with pure operator policies and a stateful, class-free execution runtime, written in strongly typed TypeScript developed by Hans Schenker with the help of **OpenAI ChatGPT (GPT-6.2)** as AI co-developer.

**Fixed compatibility target:** RxJS 7.8.2, including deprecated features and existing interoperability. No RxJS 8/9-only features. See the [compatibility policy and M01 backlog](docs/compatibility-7.8.2.md).

**M01 — Core** establishes a callable Observable, structural Observer, lifecycle-aware Subscriber, and closure-based Subscription. No class declarations, inheritance, or runtime RxJS dependency. The core does not require lift internally; 7.8.2 lift functionality remains a compatibility requirement.

```ts
type Observable<T> = (subscriber: Subscriber<T>) => Teardown;
type Operator<A, B> = (source: Observable<A>) => Observable<B>;
```

Constructing a pipeline is function composition; subscribing evaluates that description. Sources may produce zero, one, many, or indefinitely many values. Synchronous delivery is supported; scheduling, concurrency, and explicit sharing policies will follow.

```ts
import { of, map, take, subscribe, pipe } from './src/index.js';

const transform = pipe(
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

## Functional architecture

The primary API remains callable and function-first. Class-free describes the implementation technique; functional describes the composable descriptions and pure policies. The runtime is deliberately stateful, not referentially transparent. `map` and `take` now use pure state transitions that return commands; one synchronous interpreter executes those commands and the existing subscription machinery owns effects and cancellation. `closed` and `isStopped` are read-only boolean getters. The optional `rxjs-fp/compat-7.8.2` entry point adapts the implemented core to constructor and instance-method syntax without a second engine. Runtime ownership identity is confined to private weak registries; neither FP subscriptions nor compatibility handles expose symbol-keyed state. `subscribeWithSubscriber`, `subscribeWithParent` and `subscribeWithOptions` provide explicit execution paths; older overloads remain for compatibility.

Priorities: functional clarity, strong types, composability and faithful RxJS 7.8.2 behavior. Performance measurements are diagnostic, not a primary acceptance criterion. `npm run benchmark:subscription` records subscription costs; CI reports timing differences without blocking semantic changes.

## Verification

Node.js 22+ and TypeScript 5.8.3:

```sh
npm install
npm test
```

The tests use Node's built-in test runner and strict TypeScript compile-time assertions. M01.1.2 adds eight teardown tests; M01.1.3 adds 15 subscription ownership tests; M01.1.4 adds 15 error-aggregation tests; M01.1.5 adds 15 error-boundary tests; M01.1.6 adds 21 configuration tests; M01.1.7 adds 18 take regression tests; M01.1.1 adds 14 subscriber lifecycle tests (121 regression tests). M01.1.8 adds 28 shared trace scenarios, bringing the M01.1.8 unit/trace suite to 149 passing tests (historical). M01 includes reference implementations of of, map, take and typed composition to demonstrate the execution contract, not to claim the full RxJS API.

The exact rxjs@7.8.2 package is pinned as a development-only behavioral oracle. npm test includes the differential suite and fails if the package is missing or has the wrong version. npm run test:unit runs the build, type checks and 187 regression/trace tests without the oracle; npm run test:differential runs 89 fixed comparisons and three generated property suites against the pinned reference. The local npm registry was unavailable, but [GitHub Actions](https://github.com/hansschenker/rxjs-fp/actions/runs/46409474300) successfully installed the exact reference and passed all 28 differential cases (177 total runtime tests in CI, no failures or skips). See [differential verification](docs/M01.1.8-differential-verification.md).

Historical M02.1 verified behavioral total: **182 regression/trace + 89 differential = 271 runtime tests**, with 35 negative type assertions. The [behavioral verification run](https://github.com/hansschenker/rxjs-fp/actions/runs/46421857225) passed the full test and example steps. Its original performance gate reported a slowdown; timing measurements are now advisory, not an acceptance criterion.

M02 introduces `pipe()` as the sole composition primitive, replacing the prototype binary helper. [M02 CI](https://github.com/hansschenker/rxjs-fp/actions/runs/46412034174) verified 159 regression/trace tests and 38 differential comparisons (197 total, zero failures/skips) with strict TypeScript 5.8.3. Run `npm run example:core` for a trace of expression construction, subscription, value delivery, cancellation and cleanup. See [M02](docs/M02-pipe.md).

Current M02.2 verification: **187 regression/trace tests + 89 fixed differential tests + 3 generated property tests = 279 Node test cases**, with 38 negative type assertions. The three seeded properties generated 600 inputs and compared each with both FP and compatibility APIs (1,200 successful generated comparisons, in addition to the 89 fixed comparisons). [CI evidence](https://github.com/hansschenker/rxjs-fp/actions/runs/46426411654). Use `FC_SEED` and `FC_NUM_RUNS` to explore further; failures include a reproducible counterexample and shrink path. See [M02.2](docs/M02.2-functional-boundaries.md) and the [7.8.2 API coverage inventory](docs/api-coverage-7.8.2.md).

See [M01 specification](docs/M01-core.md) and [contributors](CONTRIBUTORS.md).

## Roadmap

- [x] M01 — Core prototype (7.8.2 parity backlog open)
- [x] M01.1 — Reactive protocol and subscription conformance (defined core scope)
  - [x] M01.1.1 — [Separate isStopped and closed](docs/M01.1.1-subscriber-lifecycle.md)
  - [x] M01.1.2 — [Complete TeardownLogic](docs/M01.1.2-teardown-logic.md)
  - [x] M01.1.3 — [Subscription ownership, add/remove](docs/M01.1.3-subscription-ownership.md)
  - [x] M01.1.4 — [Aggregated UnsubscriptionError](docs/M01.1.4-unsubscription-error.md)
  - [x] M01.1.5 — [Consumer and operator error handling](docs/M01.1.5-error-boundaries.md)
  - [x] M01.1.6 — [Deprecated configuration behavior](docs/M01.1.6-configuration.md)
  - [x] M01.1.7 — [Correct take() semantics](docs/M01.1.7-take-semantics.md)
  - [x] M01.1.8 — [Differential verification](docs/M01.1.8-differential-verification.md) (28/28 against installed RxJS 7.8.2)
- [x] M02 — [Typed variadic pipe()](docs/M02-pipe.md) (197 runtime tests passed in CI)
- [x] M02.1 — [Functional Core Hardening](docs/M02.1-core-hardening.md) (defined core scope; behavioral checks passed)
- [x] M02.2 — [Functional boundaries and generated verification](docs/M02.2-functional-boundaries.md) (defined scope)
- [ ] M03 — Sources
- [ ] M04 — Value algebra
- [ ] M05 — Lifetime
- [ ] M06 — Higher-order algebra
- [ ] M07 — Coordination
- [ ] M08 — Time and schedulers
- [ ] M09 — Sharing
- [ ] M10 — Extended verification and compatibility

The fixed target is 7.8.2 behavioral and feature parity, not a claim of complete parity today. Pure policies have no identity registry or mutable resource handles. The effectful runtime uses private mutable state for lifecycle and ownership. Cold reference sources do not implicitly share state. Project licensing remains an explicit owner decision; upstream RxJS 7.8.2 is Apache-2.0. Do not assume the absence of a project LICENSE grants reuse rights.
