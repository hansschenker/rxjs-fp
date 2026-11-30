# Compatibility policy — RxJS 7.8.2

## Fixed reference

The specification for this project is the exact RxJS **7.8.2** release:
- [Tagged source](https://github.com/ReactiveX/rxjs/tree/7.8.2)
- [Tagged tests](https://github.com/ReactiveX/rxjs/tree/7.8.2/spec)
- [Tagged public exports](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/index.ts)
- [Tagged pipe implementation](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts)

The tagged implementation, public API/types and tests are the reference, not the RxJS master branch or future plans.

## Non-negotiable requirements

- Use TypeScript with strict typing and functions, closures and structural types. No JavaScript class declarations or inheritance-based implementation.
- Retain the functionality of every feature exported in 7.8.2, including deprecated operators, aliases, overloads, configuration flags, schedulers, static factories, and promise conversion.
- Preserve 7.8.2 names and observable behavior: delivery order, completion, errors, synchronous and asynchronous cancellation, reentrancy, teardown, scheduling and sharing.
- Preserve existing 7.8.2 interoperability (including its ObservableInput categories and observable interop protocol). Do not introduce RxJS 8/9-only interoperability, native Observable proposals, or other future-version features as requirements.
- No runtime dependency on RxJS. For differential tests, RxJS may be installed as an exact 7.8.2 dev-only oracle.
- The primary API remains function-first and callable. Class-bound entry points (including lift, Observable.create, Subscriber.create, constructor/static methods, instance methods) require explicit functional equivalents or class-free adapters. Do not silently discard their functionality. Exact class identity, subclassing and nominal constructor compatibility cannot be assumed from structural functional equivalents; track any syntactic/API differences separately.
- Deprecation annotations may be retained, but must never be used as a reason to remove a 7.8.2 feature.
- Functional clarity, strict types, composition and semantic fidelity take priority over throughput. Benchmark measurements are advisory; performance is not a primary acceptance criterion and may not justify weakening the behavioral contract.

## Public API coverage

See the [reference export inventory](api-coverage-7.8.2.md) for implemented subsets, unimplemented entries, deprecated aliases and subpath coverage. Passing tests do not establish full API parity.

## M01 compatibility backlog

M01 is a working functional kernel; M02.1 tests both the FP API and compatibility facade against the exact RxJS 7.8.2 package. Full API and universal behavior equivalence are not claimed. The following known divergences must be resolved or explicitly recorded as representation-only adaptations:

| Area | M01 prototype | 7.8.2 requirement |
| --- | --- | --- |
| take count | M01.1.7 implements the tagged comparisons and shared EMPTY; no integer validation | Locally and differentially verified for covered cases; extend coverage as needed |
| take reentrancy | M01.1.7 delivers final next before completion and teardown; preserves reentrant count/error behavior | Locally and differentially verified for covered cases; broader Subscriber/API conformance remains open |
| Subscription | All teardown forms, add/remove, initial teardown, managed parentage, EMPTY_SUBSCRIPTION and aggregated UnsubscriptionError implemented; closed exposes physical closure | Verify functional representation and full parity |
| Subscriber | Consumer and operator error boundaries separated; global config, timeout provider, stopped notification hooks and deprecated flags implemented; independent read-only isStopped and closed boolean getters | Verify functional lifecycle representation, integrate legacy error contexts into future Subject operations and verify full parity |
| Observable | Callable producer; standalone subscribe with deprecated positional overloads; functional forEach and toPromise with configured/explicit Promise constructors | M02.1 adds constructor/static create, instance pipe/subscribe/forEach/toPromise and Subscription/Subscriber constructor facades; preserve lift and remaining structural interoperability as future work |
| of | Basic synchronous values | Preserve deprecated scheduler arguments and tagged overloads |
| Verification | 187 regression/trace tests, 89 fixed differential comparisons and 3 generated property tests (1,200 generated comparisons) pass in [M02.2 CI](https://github.com/hansschenker/rxjs-fp/actions/runs/46426411654) | Extend differential coverage and port further tagged tests as new APIs are implemented |

## M01.1 submilestones

- [x] M01.1.2 — Complete TeardownLogic ([specification and verification](M01.1.2-teardown-logic.md))
- [x] M01.1.1 — Separate isStopped and closed ([specification and verification](M01.1.1-subscriber-lifecycle.md))
- [x] M01.1.3 — Subscription ownership, add/remove and parentage ([specification and verification](M01.1.3-subscription-ownership.md))
- [x] M01.1.4 — Aggregated UnsubscriptionError ([specification and verification](M01.1.4-unsubscription-error.md))
- [x] M01.1.5 — Separate consumer and operator error handling ([specification and verification](M01.1.5-error-boundaries.md))
- [x] M01.1.6 — Deprecated configuration behavior ([specification and verification](M01.1.6-configuration.md))
- [x] M01.1.7 — take execution order and count semantics ([specification and verification](M01.1.7-take-semantics.md))
- [x] M01.1.8 — Differential verification against RxJS 7.8.2 ([harness and verification evidence](M01.1.8-differential-verification.md); 28/28 comparisons pass)

## M02 — Typed composition

Only one composition primitive is needed: **pipe(...functions)**, following the RxJS 7.8.2 standalone, left-to-right, data-last API.

- No new flow() or compose() public APIs.
- Support zero functions (generic identity), one function and heterogeneous unary function chains; pipe is general-purpose, not restricted to Observable operators.
- Preserve laziness of composed Observable operators and the original pipe execution order.
- Use TypeScript variadic tuple types where they preserve or improve type checking without breaking 7.8.2 call patterns. Preserve contextual inference and generic identity behavior; retain typed overloads where needed. The exact 7.8.2 implementation uses overloads through nine functions and a variadic runtime implementation, with an unknown result for the longer-chain fallback.
- Treat stronger typing of longer chains as a separately tested type-level improvement, not a change in runtime semantics.
- Verify valid heterogeneous chains, invalid adjacent types, zero/one function, generic operators, and long chains; compare with the exact reference release.
- The prototype composeOperators helper is provisional and should be replaced by pipe in M02, not promoted to an additional public composition primitive.

M02 implementation: standalone pipe, identity and UnaryFunction; typed overloads through nine functions and a checked variadic tuple tail. Fixed-length annotated tails are checked end-to-end; dynamically sized arrays and explicit upstream-style long generic argument lists retain an unknown output. Complex polymorphic or overloaded tail functions can require explicit specialization. The provisional composeOperators export is removed. See [M02 specification](M02-pipe.md); strict compilation and all 197 runtime tests passed in CI, including 38 exact-reference comparisons.

## M02.1 — Functional core hardening

See [M02.1](M02.1-core-hardening.md). Boolean lifecycle properties replace callable accessors, and the compatibility subpath delegates to the same functional core. The pure notification/transition/command layer is exercised by map and take. Future operators extend this algebra; they do not introduce competing execution engines.

## M02.2 — Functional boundaries

Functional policy purity and runtime class-free construction are distinct constraints. Weak identity registries are private to runtime ownership and facade conversion; no symbol metadata is exposed on public handles. New code may use explicit prepared-subscriber, parent and options entry points. Legacy overload dispatch is retained as a compatibility boundary. The [M02.2 decision record](M02.2-functional-boundaries.md) includes deferred scheduler, scope, command algebra and typing decisions.
