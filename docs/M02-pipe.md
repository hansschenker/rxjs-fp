# M02 — Typed variadic pipe()

> Historical milestone record: [M02.1](M02.1-core-hardening.md) supersedes the earlier callable lifecycle accessors with read-only boolean getters, and the earlier weak registries/eager parent collection with guarded symbol metadata and lazy parentage. The historical verification counts below remain unchanged.

Status: complete and verified in GitHub Actions, 30 November 2026.

## Intuition

pipe constructs one function from a sequence of unary functions. It does not subscribe, schedule values, or manage resources. When its inputs are Observable operators, applying the composed function to a source creates another Observable description. Subscribing to that description executes the core.

## Specification

Reference: [RxJS 7.8.2 pipe.ts](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/util/pipe.ts).

- pipe() returns the shared generic identity function.
- pipe(f) returns f itself.
- pipe(f, g, h)(x) evaluates h(g(f(x))) in that order.
- Preserve ordinary synchronous function exceptions; a later function is not called after an earlier one throws.
- No flow, compose or binary composeOperators public helper. The prototype composeOperators export is removed; use pipe(f,g).
- UnaryFunction<A,B> = (input: A) => B. Operator<A,B> specializes it to Observable inputs and outputs.

## TypeScript strategy

The overloads for zero through nine functions preserve RxJS 7.8.2 call patterns, explicit type arguments and contextual inference. For longer fixed-length chains a recursive variadic tuple checks each adjacent parameter and result, using non-distributive assignability so a union is not accidentally accepted by a narrower input. Input-preserving polymorphic steps such as identity and take can preserve the current type. Ordinary monomorphic narrow return types are retained. No public or internal any is needed; the runtime fold uses one localized erased-input assertion after static validation.

A dynamically sized tail cannot be checked position by position; its result is unknown. Explicitly supplying only the original ten generic parameters on a longer call also retains the reference unknown fallback. Complex polymorphic or overloaded functions and unannotated tail callbacks beyond the ninth position may require type annotations or specialization. TypeScript recursion depth limits still apply. This is a stricter typed extension for fixed tuples, not a runtime change.

## Core cooperation

```ts
const transform = pipe(
  map((n: number) => n * 2),
  take(2),
  map(n => 'value=' + n)
);
const result$ = transform(of(1, 2, 3, 4));
subscribe(result$, { next: console.log, complete: () => console.log('complete') });
```

Outputs value=2, value=4, complete. The source and operators are cold in this example; each subscription allocates its own operator state. There is no implicit sharing or new scheduler.

Phase 1: pipe captures operators; applying transform wires the dataflow. No source initializer or projection runs. Phase 2: subscribe creates the consumer/protocol Subscriber; operators create upstream child Subscribers and register ownership before connecting. The source emits; map projects; take forwards the first two values and completes downstream; the final Subscriber stops signals and then closes, cascading cancellation upstream. The source sees closed and stops producing; the teardown returned after synchronous completion runs immediately. Run npm run example:core to observe the trace, including stopped=true/closed=false during terminal delivery.

## Verification

The M01.1.8 harness now includes ten M02 cases. The same independent traces run against RxJS FP and installed rxjs@7.8.2: identity, single function, heterogeneous order, long chains, ordinary exceptions, associativity, lazy composition with terminal/teardown ordering, independent executions, operator failure and explicit cancellation. The strict type assertions exercise normal and long chains, generic steps, dynamic unknown fallback and mismatches.

Local isolated TypeScript 5.8.3 probes validated the overload/variadic-tail strategy. [GitHub Actions run 46412034174](https://github.com/hansschenker/rxjs-fp/actions/runs/46412034174) on implementation commit 3c41d805996dc026075c2b69b42eec980c44d746 passed the full repository build, strict typecheck (30 negative type assertions) and all runtime tests:

| Suite | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| Regression and FP trace | 159 | 0 | 0 |
| Exact RxJS 7.8.2 differential | 38 | 0 | 0 |
| Total | 197 | 0 | 0 |

The ten new scenarios pass both as explicit FP trace tests and differential comparisons. The workflow additionally runs the executable example. No RxJS runtime dependency is introduced; the exact reference package remains dev-only.

## Scope

The standalone pipe is the primary API. Observable instance-method adapters, the deprecated map thisArg argument, full source/operator coverage and other M01 compatibility backlog items remain outstanding. No classes, runtime dependency on RxJS, new scheduler or RxJS 8/9 feature.
