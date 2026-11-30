# RxJS 7.8.2 public API coverage inventory

Reference: [tagged root exports](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/index.ts), [types](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/internal/types.ts) and [package exports](https://github.com/ReactiveX/rxjs/blob/7.8.2/package.json). Snapshot at M02.2. This is a coverage checklist, not certification. "Covered subset" means implemented behavior tested within current scope, not every overload/edge case. Pending includes names that are not exported or whose reference semantics are not yet implemented. No future-version API is part of the target.

## Root named exports

| Reference name | Status | Notes |
| --- | --- | --- |
| `Observable` | Covered subset | Callable producer and facade constructors/pipe/subscribe/Promise methods; lift/interop/subclass behavior outstanding. |
| `ConnectableObservable` | Pending | Retain reference API and deprecated overloads/aliases. |
| `GroupedObservable` | Pending | Retain reference API and deprecated overloads/aliases. |
| `Operator` | Adapted type | FP Operator means a callable unary Observable transformation; original lift Operator requires compatibility work. |
| `observable` | Pending | Retain reference API and deprecated overloads/aliases. |
| `animationFrames` | Pending | Retain reference API and deprecated overloads/aliases. |
| `Subject` | Pending | Retain reference API and deprecated overloads/aliases. |
| `BehaviorSubject` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ReplaySubject` | Pending | Retain reference API and deprecated overloads/aliases. |
| `AsyncSubject` | Pending | Retain reference API and deprecated overloads/aliases. |
| `asap` | Pending | Retain reference API and deprecated overloads/aliases. |
| `asapScheduler` | Pending | Retain reference API and deprecated overloads/aliases. |
| `async` | Pending | Retain reference API and deprecated overloads/aliases. |
| `asyncScheduler` | Pending | Retain reference API and deprecated overloads/aliases. |
| `queue` | Pending | Retain reference API and deprecated overloads/aliases. |
| `queueScheduler` | Pending | Retain reference API and deprecated overloads/aliases. |
| `animationFrame` | Pending | Retain reference API and deprecated overloads/aliases. |
| `animationFrameScheduler` | Pending | Retain reference API and deprecated overloads/aliases. |
| `VirtualTimeScheduler` | Pending | Retain reference API and deprecated overloads/aliases. |
| `VirtualAction` | Pending | Retain reference API and deprecated overloads/aliases. |
| `Scheduler` | Pending | Retain reference API and deprecated overloads/aliases. |
| `Subscription` | Covered subset | Owned teardown and lifecycle; cross-package structural interop and full nominal constructor semantics outstanding. |
| `Subscriber` | Covered subset | Core protocol and facade; broader structural interoperability and raw/legacy edge cases outstanding. |
| `Notification` | Partial | Pure ADT exists; reference Notification constructor/static and instance APIs pending. |
| `NotificationKind` | Pending | Retain reference API and deprecated overloads/aliases. |
| `pipe` | Covered subset | Standalone overloads and checked tail; reference compatibility type audit ongoing. |
| `noop` | Pending | Retain reference API and deprecated overloads/aliases. |
| `identity` | Covered subset | Generic identity. |
| `isObservable` | Pending | Retain reference API and deprecated overloads/aliases. |
| `lastValueFrom` | Pending | Retain reference API and deprecated overloads/aliases. |
| `firstValueFrom` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ArgumentOutOfRangeError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `EmptyError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `NotFoundError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ObjectUnsubscribedError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `SequenceError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `TimeoutError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `UnsubscriptionError` | Covered subset | Aggregation and constructor facade tested. |
| `bindCallback` | Pending | Retain reference API and deprecated overloads/aliases. |
| `bindNodeCallback` | Pending | Retain reference API and deprecated overloads/aliases. |
| `combineLatest` | Pending | Retain reference API and deprecated overloads/aliases. |
| `concat` | Pending | Retain reference API and deprecated overloads/aliases. |
| `connectable` | Pending | Retain reference API and deprecated overloads/aliases. |
| `defer` | Pending | Retain reference API and deprecated overloads/aliases. |
| `empty` | Pending | Retain reference API and deprecated overloads/aliases. |
| `forkJoin` | Pending | Retain reference API and deprecated overloads/aliases. |
| `from` | Pending | Retain reference API and deprecated overloads/aliases. |
| `fromEvent` | Pending | Retain reference API and deprecated overloads/aliases. |
| `fromEventPattern` | Pending | Retain reference API and deprecated overloads/aliases. |
| `generate` | Pending | Retain reference API and deprecated overloads/aliases. |
| `iif` | Pending | Retain reference API and deprecated overloads/aliases. |
| `interval` | Pending | Retain reference API and deprecated overloads/aliases. |
| `merge` | Pending | Retain reference API and deprecated overloads/aliases. |
| `never` | Pending | Retain reference API and deprecated overloads/aliases. |
| `of` | Covered subset | Synchronous values; deprecated scheduled overload pending. |
| `onErrorResumeNext` | Pending | Retain reference API and deprecated overloads/aliases. |
| `pairs` | Pending | Retain reference API and deprecated overloads/aliases. |
| `partition` | Pending | Retain reference API and deprecated overloads/aliases. |
| `race` | Pending | Retain reference API and deprecated overloads/aliases. |
| `range` | Pending | Retain reference API and deprecated overloads/aliases. |
| `throwError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `timer` | Pending | Retain reference API and deprecated overloads/aliases. |
| `using` | Pending | Retain reference API and deprecated overloads/aliases. |
| `zip` | Pending | Retain reference API and deprecated overloads/aliases. |
| `scheduled` | Pending | Retain reference API and deprecated overloads/aliases. |
| `EMPTY` | Covered subset | Shared synchronous constant. |
| `NEVER` | Pending | Retain reference API and deprecated overloads/aliases. |
| `config` | Covered subset | Implemented flags and report hooks; future Subject integration pending. |
| `GlobalConfig` | Adapted type | Root FP configuration type; facade export audit pending. |
| `audit` | Pending | Retain reference API and deprecated overloads/aliases. |
| `auditTime` | Pending | Retain reference API and deprecated overloads/aliases. |
| `buffer` | Pending | Retain reference API and deprecated overloads/aliases. |
| `bufferCount` | Pending | Retain reference API and deprecated overloads/aliases. |
| `bufferTime` | Pending | Retain reference API and deprecated overloads/aliases. |
| `bufferToggle` | Pending | Retain reference API and deprecated overloads/aliases. |
| `bufferWhen` | Pending | Retain reference API and deprecated overloads/aliases. |
| `catchError` | Pending | Retain reference API and deprecated overloads/aliases. |
| `combineAll` | Pending | Retain reference API and deprecated overloads/aliases. |
| `combineLatestAll` | Pending | Retain reference API and deprecated overloads/aliases. |
| `combineLatestWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `concatAll` | Pending | Retain reference API and deprecated overloads/aliases. |
| `concatMap` | Pending | Retain reference API and deprecated overloads/aliases. |
| `concatMapTo` | Pending | Retain reference API and deprecated overloads/aliases. |
| `concatWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `connect` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ConnectConfig` | Pending | Retain reference API and deprecated overloads/aliases. |
| `count` | Pending | Retain reference API and deprecated overloads/aliases. |
| `debounce` | Pending | Retain reference API and deprecated overloads/aliases. |
| `debounceTime` | Pending | Retain reference API and deprecated overloads/aliases. |
| `defaultIfEmpty` | Pending | Retain reference API and deprecated overloads/aliases. |
| `delay` | Pending | Retain reference API and deprecated overloads/aliases. |
| `delayWhen` | Pending | Retain reference API and deprecated overloads/aliases. |
| `dematerialize` | Pending | Retain reference API and deprecated overloads/aliases. |
| `distinct` | Pending | Retain reference API and deprecated overloads/aliases. |
| `distinctUntilChanged` | Pending | Retain reference API and deprecated overloads/aliases. |
| `distinctUntilKeyChanged` | Pending | Retain reference API and deprecated overloads/aliases. |
| `elementAt` | Pending | Retain reference API and deprecated overloads/aliases. |
| `endWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `every` | Pending | Retain reference API and deprecated overloads/aliases. |
| `exhaust` | Pending | Retain reference API and deprecated overloads/aliases. |
| `exhaustAll` | Pending | Retain reference API and deprecated overloads/aliases. |
| `exhaustMap` | Pending | Retain reference API and deprecated overloads/aliases. |
| `expand` | Pending | Retain reference API and deprecated overloads/aliases. |
| `filter` | Pending | Retain reference API and deprecated overloads/aliases. |
| `finalize` | Pending | Retain reference API and deprecated overloads/aliases. |
| `find` | Pending | Retain reference API and deprecated overloads/aliases. |
| `findIndex` | Pending | Retain reference API and deprecated overloads/aliases. |
| `first` | Pending | Retain reference API and deprecated overloads/aliases. |
| `groupBy` | Pending | Retain reference API and deprecated overloads/aliases. |
| `BasicGroupByOptions` | Pending | Retain reference API and deprecated overloads/aliases. |
| `GroupByOptionsWithElement` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ignoreElements` | Pending | Retain reference API and deprecated overloads/aliases. |
| `isEmpty` | Pending | Retain reference API and deprecated overloads/aliases. |
| `last` | Pending | Retain reference API and deprecated overloads/aliases. |
| `map` | Covered subset | Projection/index/thisArg covered; broader initializer/interop cases remain. |
| `mapTo` | Pending | Retain reference API and deprecated overloads/aliases. |
| `materialize` | Pending | Retain reference API and deprecated overloads/aliases. |
| `max` | Pending | Retain reference API and deprecated overloads/aliases. |
| `mergeAll` | Pending | Retain reference API and deprecated overloads/aliases. |
| `flatMap` | Pending | Retain reference API and deprecated overloads/aliases. |
| `mergeMap` | Pending | Retain reference API and deprecated overloads/aliases. |
| `mergeMapTo` | Pending | Retain reference API and deprecated overloads/aliases. |
| `mergeScan` | Pending | Retain reference API and deprecated overloads/aliases. |
| `mergeWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `min` | Pending | Retain reference API and deprecated overloads/aliases. |
| `multicast` | Pending | Retain reference API and deprecated overloads/aliases. |
| `observeOn` | Pending | Retain reference API and deprecated overloads/aliases. |
| `onErrorResumeNextWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `pairwise` | Pending | Retain reference API and deprecated overloads/aliases. |
| `pluck` | Pending | Retain reference API and deprecated overloads/aliases. |
| `publish` | Pending | Retain reference API and deprecated overloads/aliases. |
| `publishBehavior` | Pending | Retain reference API and deprecated overloads/aliases. |
| `publishLast` | Pending | Retain reference API and deprecated overloads/aliases. |
| `publishReplay` | Pending | Retain reference API and deprecated overloads/aliases. |
| `raceWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `reduce` | Pending | Retain reference API and deprecated overloads/aliases. |
| `repeat` | Pending | Retain reference API and deprecated overloads/aliases. |
| `RepeatConfig` | Pending | Retain reference API and deprecated overloads/aliases. |
| `repeatWhen` | Pending | Retain reference API and deprecated overloads/aliases. |
| `retry` | Pending | Retain reference API and deprecated overloads/aliases. |
| `RetryConfig` | Pending | Retain reference API and deprecated overloads/aliases. |
| `retryWhen` | Pending | Retain reference API and deprecated overloads/aliases. |
| `refCount` | Pending | Retain reference API and deprecated overloads/aliases. |
| `sample` | Pending | Retain reference API and deprecated overloads/aliases. |
| `sampleTime` | Pending | Retain reference API and deprecated overloads/aliases. |
| `scan` | Pending | Retain reference API and deprecated overloads/aliases. |
| `sequenceEqual` | Pending | Retain reference API and deprecated overloads/aliases. |
| `share` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ShareConfig` | Pending | Retain reference API and deprecated overloads/aliases. |
| `shareReplay` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ShareReplayConfig` | Pending | Retain reference API and deprecated overloads/aliases. |
| `single` | Pending | Retain reference API and deprecated overloads/aliases. |
| `skip` | Pending | Retain reference API and deprecated overloads/aliases. |
| `skipLast` | Pending | Retain reference API and deprecated overloads/aliases. |
| `skipUntil` | Pending | Retain reference API and deprecated overloads/aliases. |
| `skipWhile` | Pending | Retain reference API and deprecated overloads/aliases. |
| `startWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `subscribeOn` | Pending | Retain reference API and deprecated overloads/aliases. |
| `switchAll` | Pending | Retain reference API and deprecated overloads/aliases. |
| `switchMap` | Pending | Retain reference API and deprecated overloads/aliases. |
| `switchMapTo` | Pending | Retain reference API and deprecated overloads/aliases. |
| `switchScan` | Pending | Retain reference API and deprecated overloads/aliases. |
| `take` | Covered subset | Count/reentrancy/cancellation tested, including generated cases. |
| `takeLast` | Pending | Retain reference API and deprecated overloads/aliases. |
| `takeUntil` | Pending | Retain reference API and deprecated overloads/aliases. |
| `takeWhile` | Pending | Retain reference API and deprecated overloads/aliases. |
| `tap` | Pending | Retain reference API and deprecated overloads/aliases. |
| `TapObserver` | Pending | Retain reference API and deprecated overloads/aliases. |
| `throttle` | Pending | Retain reference API and deprecated overloads/aliases. |
| `ThrottleConfig` | Pending | Retain reference API and deprecated overloads/aliases. |
| `throttleTime` | Pending | Retain reference API and deprecated overloads/aliases. |
| `throwIfEmpty` | Pending | Retain reference API and deprecated overloads/aliases. |
| `timeInterval` | Pending | Retain reference API and deprecated overloads/aliases. |
| `timeout` | Pending | Retain reference API and deprecated overloads/aliases. |
| `TimeoutConfig` | Pending | Retain reference API and deprecated overloads/aliases. |
| `TimeoutInfo` | Pending | Retain reference API and deprecated overloads/aliases. |
| `timeoutWith` | Pending | Retain reference API and deprecated overloads/aliases. |
| `timestamp` | Pending | Retain reference API and deprecated overloads/aliases. |
| `toArray` | Pending | Retain reference API and deprecated overloads/aliases. |
| `window` | Pending | Retain reference API and deprecated overloads/aliases. |
| `windowCount` | Pending | Retain reference API and deprecated overloads/aliases. |
| `windowTime` | Pending | Retain reference API and deprecated overloads/aliases. |
| `windowToggle` | Pending | Retain reference API and deprecated overloads/aliases. |
| `windowWhen` | Pending | Retain reference API and deprecated overloads/aliases. |
| `withLatestFrom` | Pending | Retain reference API and deprecated overloads/aliases. |
| `zipAll` | Pending | Retain reference API and deprecated overloads/aliases. |
| `zipWith` | Pending | Retain reference API and deprecated overloads/aliases. |

## Public types from internal/types.ts

These names are exported through the reference root's export-star. Structural equivalents and facade-specific type shapes need separate compile-time audits. This checklist distinguishes a type alias from a runtime constructor.

| Reference type | Status |
| --- | --- |
| `UnaryFunction` | Structural equivalent in FP and/or facade; full signature audit pending |
| `OperatorFunction` | Structural equivalent in FP and/or facade; full signature audit pending |
| `FactoryOrValue` | Pending |
| `MonoTypeOperatorFunction` | Structural equivalent in FP and/or facade; full signature audit pending |
| `Timestamp` | Pending |
| `TimeInterval` | Pending |
| `Unsubscribable` | Structural equivalent in FP and/or facade; full signature audit pending |
| `TeardownLogic` | Structural equivalent in FP and/or facade; full signature audit pending |
| `SubscriptionLike` | Pending |
| `SubscribableOrPromise` | Pending |
| `Subscribable` | Pending |
| `ObservableInput` | Pending |
| `ObservableLike` | Pending |
| `InteropObservable` | Pending |
| `NextNotification` | Structural equivalent in FP and/or facade; full signature audit pending |
| `ErrorNotification` | Structural equivalent in FP and/or facade; full signature audit pending |
| `CompleteNotification` | Structural equivalent in FP and/or facade; full signature audit pending |
| `ObservableNotification` | Structural equivalent in FP and/or facade; full signature audit pending |
| `NextObserver` | Pending |
| `ErrorObserver` | Pending |
| `CompletionObserver` | Pending |
| `PartialObserver` | Pending |
| `Observer` | Structural equivalent in FP and/or facade; full signature audit pending |
| `SubjectLike` | Pending |
| `SchedulerLike` | Pending |
| `SchedulerAction` | Pending |
| `TimestampProvider` | Pending |
| `ObservedValueOf` | Pending |
| `ObservedValueUnionFromArray` | Pending |
| `ObservedValuesFromArray` | Pending |
| `ObservedValueTupleFromArray` | Pending |
| `ObservableInputTuple` | Pending |
| `Cons` | Pending |
| `Head` | Pending |
| `Tail` | Pending |
| `ValueFromArray` | Pending |
| `ValueFromNotification` | Pending |
| `Falsy` | Pending |
| `TruthyTypesOf` | Pending |
| `ReadableStreamLike` | Pending |
| `Connectable` | Pending |

## Public subpaths

No separate compatible subpath is implemented yet; the current facade is rxjs-fp/compat-7.8.2. The reference operators subpath includes the full operator list and legacy operator aliases that must not be confused with root creation functions.

| Reference subpath | Status / additional names |
| --- | --- |
| [operators](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/operators/index.ts) | Pending path; legacy operator exports: `combineLatest`, `concat`, `merge`, `onErrorResumeNext`, `partition`, `race`, `zip` |
| [testing](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/testing/index.ts) | Pending: `TestScheduler`, `RunHelpers` |
| [ajax](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/ajax/index.ts) | Pending: `ajax`, `AjaxError`, `AjaxTimeoutError`, `AjaxResponse`, `AjaxRequest`, `AjaxConfig`, `AjaxDirection` |
| [fetch](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/fetch/index.ts) | Pending: `fromFetch` |
| [webSocket](https://github.com/ReactiveX/rxjs/blob/7.8.2/src/webSocket/index.ts) | Pending: `webSocket`, `WebSocketSubject`, `WebSocketSubjectConfig` |
| internal/* | Pending audit of exposed deep imports and interoperability. Not a claim of support. |
| package.json | Pending packaging/metadata compatibility audit. |

## Milestone acceptance

M03: source factories, ObservableInput categories, scheduler-dependent source prerequisites and deprecated creation forms. M04: value transformation/state/aggregation. M05: lifetime, errors and cancellation. M06: higher-order and scoped execution. M07: coordination. M08: scheduler/time. M09: subjects and sharing. M10: remaining overload, alias, subpath, interoperability and API-surface audit. Update this inventory when implementing each name; link exact tagged source/spec and verification evidence. Do not mark full parity on the basis of runtime test counts alone.
