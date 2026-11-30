# M01 — Functional Observable Core

> Compatibility status: completed functional core with 28 passing exact-reference differential scenarios; full RxJS 7.8.2 API and behavioral conformance remain ongoing. The [fixed compatibility policy](compatibility-7.8.2.md) supersedes any earlier decision to exclude deprecated features or introduce incompatible behavior.

## Intuition

An Observable is a description of a dataflow. An operator rewires that description; a subscription executes it. Values and terminal signals travel downstream, cancellation travels upstream. Time belongs to the producer and, in later milestones, schedulers. A function can emit synchronously or asynchronously; no scheduler is implied by the Observable type.

## Specification

The [M02.2 architecture decision](M02.2-functional-boundaries.md) clarifies that the callable descriptions and operator policies form the functional layer, while subscription identity and execution state belong to the imperative runtime. Named execution paths avoid overload ambiguity for new code.

```ts
type Observable<T> = (subscriber: Subscriber<T>) => TeardownLogic;
type Operator<A, B> = (source: Observable<A>) => Observable<B>;
type Subscriber<T> = Observer<T> & Subscription & Readonly<{
  isStopped: boolean;
}>;
```

Use the standalone subscribe(source, observer) entry point. The callable Observable represents producer initialization, so invoking it directly with an unguarded subscriber bypasses the managed execution contract. createObservable is an identity constructor that supplies a contextual type; it does not execute the producer.

| Component | Rule |
| --- | --- |
| Observer | next(value), error(error), complete(); callbacks may be omitted at the subscribe boundary |
| Subscription | close once, execute each registered finalizer once unless detached |
| Subscriber | forward zero or more next signals; at most one terminal signal; suppress signals once stopped |
| Operator | construct a new producer without executing either source |
| Connection | register parent cancellation before any source execution |
| Teardown | run immediately when registered after physical closure; clean up even if another finalizer throws |
| Sharing | no implicit sharing by the reference sources; arbitrary user producers may share external state |

Subscription lifecycle: active -> completed, failed, or cancelled. Only active subscriptions deliver values. Since [M01.1.1](M01.1.1-subscriber-lifecycle.md), isStopped becomes true before terminal delivery, while closed remains false until unsubscription begins. Physical teardown follows in finally unless explicitly initiated earlier. Stopped notifications are suppressed or reported through config.onStoppedNotification. Cancellation alone does not send complete. A managed child belongs to its registered parents and detaches from all of them when it closes. Removing an ownership link does not cancel the child. Cooperative synchronous producers must check closed between emissions. The source initializer itself is invoked even when a prepared subscriber is already stopped or closed, as in 7.8.2; late finalizers are executed immediately when physically closed. Arbitrary blocking producer code cannot be interrupted by JavaScript from outside.

Since M01.1.3, add(teardown) returns void and remove(teardown) removes the first matching registration. Managed children are deduplicated per parent; ordinary functions and unsubscribables retain multiplicity. Initial teardown runs before the registered finalizer list is detached; removal after that list has been detached does not affect the active cleanup pass. See [subscription ownership](M01.1.3-subscription-ownership.md).

Since M01.1.5, producer and operator-handler exceptions travel through the downstream error channel. Consumer-handler exceptions and unhandled source errors are reported on a later timer task via the provisional reporter override or config.onUnhandledError (or thrown asynchronously by default), not sent back into the stream. Stopped source notifications are ignored by default or reported asynchronously via config.onStoppedNotification. M01.1.6 also preserves the deprecated synchronous capture and derived observer context flags, and configurable Promise construction via functional forEach/toPromise. See [configuration](M01.1.6-configuration.md). Since M01.1.4, unsubscribe() aggregates teardown failures and throws after cleanup; add() on a closed subscription propagates the finalizer's own exception immediately. Producer initialization and late resource registration have distinct error boundaries. See [error boundaries](M01.1.5-error-boundaries.md). A child inherits its parent's reporter unless overridden.

## Teardown algebra (M01.1.2)

All four RxJS 7.8.2 teardown forms are now supported: void, finalizer functions, unsubscribable objects, and Subscription objects. See [M01.1.2](M01.1.2-teardown-logic.md). Managed-subscription ownership is implemented in M01.1.3; aggregated cleanup failures are implemented in [M01.1.4](M01.1.4-unsubscription-error.md).

## Reference functions

M02.1 migrates map and take to pure transition functions and a common synchronous command interpreter. See [functional core hardening](M02.1-core-hardening.md).

of is cold and synchronous. map projects each value with a per-subscription index. Since [M01.1.7](M01.1.7-take-semantics.md), take uses the 7.8.2 counter and delivery order: the last accepted next precedes completion and upstream teardown in normal execution. Nonpositive counts return shared EMPTY without connecting; fractional and nonfinite counts follow the tagged numeric comparisons without integer validation. Reentrant extra values may still reach upstream operators but are suppressed at take. of now attempts completion even after its synchronous value loop stops because of cancellation, matching the reference fromArrayLike behavior and stopped-notification reporting. M02 replaces the provisional binary composition helper with typed variadic pipe.

```ts
const program = pipe(
  map((n: number) => n * 2),
  take(2)
);
const result$ = program(of(1, 2, 3, 4, 5));
subscribe(result$, { next: console.log, complete: () => console.log('Complete') });
```

## Verification

M01 uses strict TypeScript 5.8.3 and Node.js 22's built-in test runner. Run npm install and npm test. M01.1.8 adds 28 shared trace scenarios and a mandatory exact RxJS 7.8.2 differential runner. npm run test:unit passes all 149 local regression and trace tests; [GitHub Actions](https://github.com/hansschenker/rxjs-fp/actions/runs/46409474300) installed the exact reference and passed 28/28 differential comparisons, yielding 177 passing runtime tests. See [differential verification](M01.1.8-differential-verification.md). The initial local verification passed 15 runtime tests and four negative compile-time checks in test/types.ts. Tests include lazy execution, repeated subscriptions, synchronous and asynchronous cancellation, terminal exclusivity, reentrancy, error isolation, detachable and late finalizers, closed parents and per-subscription index state.

## Decisions and limitations

- Functional API architecture; preserve 7.8.2 feature semantics through documented class-free equivalents or adapters.
- Private mutable closure state is necessary for resource management; public composition remains functional.
- Native JS collections and errors are used; no class declarations, inheritance or runtime dependencies.
- No package publication, scheduler abstraction, subjects, full source interoperability, full variadic composition, or exhaustive RxJS parity yet.
- The parent link is designed for cooperative cancellation; deep subscription chains and higher-order operators need further stress tests.
- M02 introduces the single typed variadic pipe() primitive; flow() and compose() are not separate public APIs. Subsequent milestones broaden source, operator, concurrency and sharing policies.
