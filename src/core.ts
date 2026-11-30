import { UnsubscriptionError, createUnsubscriptionError } from './unsubscription-error.js';
import { config } from './config.js';
import type { ObservableNotification } from './notification.js';
import { nextNotification, errorNotification, COMPLETE_NOTIFICATION } from './notification.js';
import { mapStep, takeStep } from './behavior.js';
import type { OperatorStep } from './behavior.js';
import { createInterpreter } from './interpreter.js';
import { createIdentityRegistry } from './internal/identity-registry.js';
import { captureError, errorContext, reportUnhandledError } from './error-context.js';
import { timeoutProvider } from './timeout-provider.js';
import type { UnaryFunction } from './pipe.js';

export type Unsubscribable = Readonly<{
  unsubscribe: () => void;
}>;

/** All teardown forms supported by RxJS 7.8.2. */
export type TeardownLogic = Unsubscribable | (() => void) | void;
/** Compatibility alias for the original functional prototype. */
export type Teardown = TeardownLogic;
export type ErrorReporter = (error: unknown) => void;

/** Delivery, lifetime inspection, and resource ownership are distinct capabilities. */
export type Sink<T> = Readonly<{
  next: (value: T) => void;
  error: (error: unknown) => void;
  complete: () => void;
}>;
export type Observer<T> = Sink<T>;
export type Closable = Unsubscribable & Readonly<{ closed: boolean }>;
export type StopSignal = Readonly<{
  /** @deprecated Internal lifecycle state retained from RxJS 7.8.2. */
  isStopped: boolean;
}>;
export type ResourceOwner = Readonly<{
  add: (teardown: TeardownLogic) => void;
  remove: (teardown: Exclude<TeardownLogic, void>) => void;
}>;
export type Subscription = Closable & ResourceOwner & Readonly<{
  reportUnhandledError: ErrorReporter;
}>;
export type Subscriber<T> = Sink<T> & Subscription & StopSignal;
export type Observable<T> = (subscriber: Subscriber<T>) => TeardownLogic;
export type Operator<A, B> = UnaryFunction<Observable<A>, Observable<B>>;

export const defaultErrorReporter: ErrorReporter = reportUnhandledError;

// The prototype reporter override remains available; global config is the default.
const scheduleReporter = (handler?: ErrorReporter): ErrorReporter =>
  handler ? error => { timeoutProvider.setTimeout(() => handler(error)); } : defaultErrorReporter;

const handleUnhandledError = (error: unknown, report: ErrorReporter): void => {
  if (config.useDeprecatedSynchronousErrorHandling) captureError(error);
  else report(error);
};

const handleStoppedNotification = <T>(notification: ObservableNotification<T>, subscriber: Subscriber<T>): void => {
  const { onStoppedNotification } = config;
  if (onStoppedNotification) timeoutProvider.setTimeout(() => onStoppedNotification(notification, subscriber));
};

const createConsumerObserver = <T>(observer: Partial<Observer<T>>, report: ErrorReporter): Observer<T> => ({
  next: value => {
    if (observer.next) {
      try { observer.next(value); } catch (error) { handleUnhandledError(error, report); }
    }
  },
  error: error => {
    if (observer.error) {
      try { observer.error(error); } catch (failure) { handleUnhandledError(failure, report); }
    } else handleUnhandledError(error, report);
  },
  complete: () => {
    if (observer.complete) {
      try { observer.complete(); } catch (error) { handleUnhandledError(error, report); }
    }
  }
});

/** Invoke object methods on their receiver, not as detached functions. */
const execFinalizer = (teardown: Exclude<TeardownLogic, void>): void => {
  if (typeof teardown === 'function') teardown();
  else teardown.unsubscribe();
};

type Finalizer = Exclude<TeardownLogic, void>;
// Runtime-only ownership identity. No discoverable metadata on public handles.
type SubscriptionState = {
  closed: boolean;
  stopped: boolean;
  subscriber: boolean;
  parents: Subscription | Subscription[] | null;
};
const managed = createIdentityRegistry<SubscriptionState>();
const managedState = (value: unknown): SubscriptionState | undefined => managed.lookup(value);

/** Internal identity predicates used by the compatibility facade. */
export const isManagedSubscription = (value: unknown): value is Subscription => managedState(value) !== undefined;
export const isManagedSubscriber = (value: unknown): value is Subscriber<never> => managedState(value)?.subscriber === true;

/** Create a managed subscription with optional initial teardown. */
const createManagedSubscription = (
  initialTeardown: (() => void) | undefined,
  reportUnhandledError: ErrorReporter
): readonly [Subscription, SubscriptionState] => {
  const state: SubscriptionState = {
    closed: false, stopped: false, subscriber: false, parents: null
  };
  let finalizers: Finalizer[] | null = null;
  const unsubscribe = (): void => {
    if (state.closed) return;
    state.closed = true;

    // No parent collection for a root; one direct link for the common child case.
    const previousParents = state.parents;
    state.parents = null;
    if (Array.isArray(previousParents)) {
      for (const parent of previousParents) parent.remove(subscription);
    } else previousParents?.remove(subscription);

    let errors: unknown[] | undefined;
    if (typeof initialTeardown === 'function') {
      try { initialTeardown(); }
      catch (error) {
        errors = error instanceof UnsubscriptionError ? error.errors : [error];
      }
    }
    const pending = finalizers;
    finalizers = null;
    if (pending) {
      for (const finalize of pending) {
        try { execFinalizer(finalize); }
        catch (error) {
          errors ??= [];
          if (error instanceof UnsubscriptionError) errors = [...errors, ...error.errors];
          else errors.push(error);
        }
      }
    }
    // Only report cleanup failures after every registered finalizer has been attempted.
    if (errors) throw createUnsubscriptionError(errors);
  };
  const add = (teardown: TeardownLogic): void => {
    if (!teardown || teardown === subscription) return;
    if (state.closed) {
      execFinalizer(teardown);
      return;
    }
    const child = managedState(teardown);
    if (child) {
      const parents = child.parents;
      if (child.closed || parents === subscription || (Array.isArray(parents) && parents.includes(subscription))) return;
      if (Array.isArray(parents)) parents.push(subscription);
      else child.parents = parents ? [parents, subscription] : subscription;
    }
    (finalizers ??= []).push(teardown);
  };
  const remove = (teardown: Finalizer): void => {
    const index = finalizers?.indexOf(teardown) ?? -1;
    if (index >= 0) finalizers?.splice(index, 1);
    const child = managedState(teardown);
    if (child) {
      const parents = child.parents;
      if (parents === subscription) child.parents = null;
      else if (Array.isArray(parents)) {
        const position = parents.indexOf(subscription);
        if (position >= 0) parents.splice(position, 1);
        if (parents.length <= 1) child.parents = parents[0] ?? null;
      }
    }
  };
  const subscription: Subscription = {
    get closed() { return state.closed; }, unsubscribe, add, remove, reportUnhandledError
  };
  managed.register(subscription, state);
  return [subscription, state];
};

export const createSubscription = (
  initialTeardown?: () => void,
  onUnhandledError?: ErrorReporter
): Subscription => createManagedSubscription(initialTeardown, scheduleReporter(onUnhandledError))[0];

/** Functional equivalent of RxJS 7.8.2 Subscription.EMPTY. */
export const EMPTY_SUBSCRIPTION = createSubscription();
EMPTY_SUBSCRIPTION.unsubscribe();

const resolveReporter = (parent?: Subscription, handler?: ErrorReporter): ErrorReporter =>
  handler ? scheduleReporter(handler) : parent?.reportUnhandledError ?? defaultErrorReporter;

/** Protocol and ownership only. Error policy belongs to the destination. */
const createProtocolSubscriber = <T>(
  observer: Observer<T>,
  report: ErrorReporter,
  parent?: Subscription,
  onFinalize?: () => void
): Subscriber<T> => {
  const [subscription, state] = createManagedSubscription(undefined, report);
  state.subscriber = true;
  const dispose = subscription.unsubscribe;
  let destination: Observer<T> | undefined = observer;
  // Stopping signal delivery and closing owned resources are distinct transitions.
  const unsubscribe = (): void => {
    if (state.closed) return;
    state.stopped = true;
    dispose();
    destination = undefined;
    // 7.8.2 runs operator finalization only after successful base unsubscription.
    onFinalize?.();
  };
  const terminate = (signal: () => void): void => {
    state.stopped = true;
    try { signal(); }
    finally { subscriber.unsubscribe(); }
  };
  // Preserve the managed record's identity; install all handlers before linking.
  const protocolRecord = Object.defineProperty(subscription, 'isStopped', {
    get: () => state.stopped, enumerable: true
  }) as Subscription & StopSignal;
  const subscriber: Subscriber<T> = Object.assign(protocolRecord, {
    unsubscribe,
    next: (value: T) => {
      if (state.stopped) {
        const notification = nextNotification(value);
        handleStoppedNotification(notification, subscriber);
      } else destination?.next(value);
    },
    error: (error: unknown) => {
      if (state.stopped) {
        const notification = errorNotification(error);
        handleStoppedNotification(notification, subscriber);
      } else terminate(() => destination?.error(error));
    },
    complete: () => {
      if (state.stopped) handleStoppedNotification(COMPLETE_NOTIFICATION, subscriber);
      else terminate(() => destination?.complete());
    }
  });
  parent?.add(subscriber);
  return subscriber;
};

// Capture the native bind to avoid observer functions overriding their own bind property.
const bind = Function.prototype.bind;
export const createSafeSubscriber = <T>(
  observer: Partial<Observer<T>>,
  parent: Subscription | undefined,
  onUnhandledError: ErrorReporter | undefined,
  useObserverContext: boolean
): Subscriber<T> => {
  const report = resolveReporter(parent, onUnhandledError);
  if (config.useDeprecatedNextContext && useObserverContext) {
    const context = Object.create(observer) as Unsubscribable;
    const bound: Partial<Observer<T>> = {
      ...(observer.next ? { next: bind.call(observer.next, context) as Observer<T>['next'] } : {}),
      ...(observer.error ? { error: bind.call(observer.error, context) as Observer<T>['error'] } : {}),
      ...(observer.complete ? { complete: bind.call(observer.complete, context) as Observer<T>['complete'] } : {})
    };
    const subscriber = createProtocolSubscriber(createConsumerObserver(bound, report), report);
    Object.assign(context, { unsubscribe: subscriber.unsubscribe });
    parent?.add(subscriber);
    return subscriber;
  }
  return createProtocolSubscriber(createConsumerObserver(observer, report), report, parent);
};

/** Safe consumer entry point; preserve the prototype createSubscriber name. */
export const createSubscriber = <T>(
  observer: Partial<Observer<T>>,
  parent?: Subscription,
  onUnhandledError?: ErrorReporter
): Subscriber<T> => createSafeSubscriber(observer, parent, onUnhandledError, true);

/** Internal raw protocol subscriber, used by the compatibility constructor. */
export const createRawSubscriber = <T>(destination?: Observer<T>): Subscriber<T> => {
  const parent = isManagedSubscription(destination) ? destination : undefined;
  const observer: Observer<T> = destination ?? {
    next: () => {}, error: error => { throw error; }, complete: () => {}
  };
  return createProtocolSubscriber(observer, resolveReporter(parent), parent);
};

/** Identity forwarding requires matching value types; transforming operators supply onNext. */
export function createOperatorSubscriber<T>(
  destination: Subscriber<T>,
  onNext?: (value: T) => void,
  onComplete?: () => void,
  onError?: (error: unknown) => void,
  onFinalize?: () => void
): Subscriber<T>;
export function createOperatorSubscriber<T, R>(
  destination: Subscriber<R>,
  onNext: (value: T) => void,
  onComplete?: () => void,
  onError?: (error: unknown) => void,
  onFinalize?: () => void
): Subscriber<T>;
export function createOperatorSubscriber<T, R>(
  destination: Subscriber<R>,
  onNext?: (value: T) => void,
  onComplete?: () => void,
  onError?: (error: unknown) => void,
  onFinalize?: () => void
): Subscriber<T> {
  const handle = (action: () => void): void => {
    try { action(); } catch (error) { destination.error(error); }
  };
  return createProtocolSubscriber<T>({
    // The forwarding branch is permitted only by the same-type overload.
    next: onNext ? value => handle(() => onNext(value)) : value => destination.next(value as unknown as R),
    error: onError ? error => handle(() => onError(error)) : error => destination.error(error),
    complete: onComplete ? () => handle(onComplete) : () => destination.complete()
  }, destination.reportUnhandledError, destination, onFinalize);
}

// An already prepared subscriber lets operators cancel synchronous sources.
const connect = <T>(source: Observable<T>, subscriber: Subscriber<T>): Subscription => {
  errorContext(() => {
    // RxJS 7.8.2 runs the initializer even for a stopped or closed prepared subscriber.
    let teardown: TeardownLogic;
    try { teardown = source(subscriber); }
    catch (error) {
      subscriber.error(error);
      return;
    }
    // Late finalization is outside the producer error boundary, as in 7.8.2.
    subscriber.add(teardown);
  });
  return subscriber;
};

/** An Observable is a lazy producer description, not a running subscription. */
export const createObservable = <T>(producer: Observable<T>): Observable<T> => producer;

type NextHandler<T> = (value: T) => void;

/** Explicit connection to an existing protocol boundary; no identity-based dispatch. */
export const subscribeWithSubscriber = <T>(
  source: Observable<T>, subscriber: Subscriber<T>
): Subscription => connect(source, subscriber);

export type SubscribeOptions = Readonly<{
  parent?: Subscription | undefined;
  onUnhandledError?: ErrorReporter | undefined;
}>;

/** Always creates a fresh safe consumer with explicitly named ownership/reporting options. */
export const subscribeWithOptions = <T>(
  source: Observable<T>, observer: Partial<Observer<T>> | undefined, options: SubscribeOptions
): Subscription => connect(source, createSafeSubscriber(observer ?? {}, options.parent, options.onUnhandledError, observer !== undefined));

/** Explicit parent-owned subscription. */
export const subscribeWithParent = <T>(
  source: Observable<T>, observer: Partial<Observer<T>> | undefined, parent: Subscription
): Subscription => subscribeWithOptions(source, observer, { parent });


export function subscribe<T>(source: Observable<T>, observerOrNext?: Partial<Observer<T>> | NextHandler<T> | null): Subscription;
/** @deprecated RxJS 7.8.2 positional callback overload. */
export function subscribe<T>(source: Observable<T>, next?: NextHandler<T> | null, error?: ErrorReporter | null, complete?: (() => void) | null): Subscription;
/** @deprecated Prototype positional extension. Prefer subscribeWithOptions or subscribeWithParent. */
export function subscribe<T>(source: Observable<T>, observer: Partial<Observer<T>> | undefined, parent?: Subscription, onUnhandledError?: ErrorReporter): Subscription;
export function subscribe<T>(
  source: Observable<T>,
  observerOrNext?: Partial<Observer<T>> | NextHandler<T> | null,
  errorOrParent?: ErrorReporter | Subscription | null,
  completeOrReporter?: (() => void) | ErrorReporter | null
): Subscription {
  const objectObserver = observerOrNext != null && typeof observerOrNext === 'object';
  const parent = errorOrParent != null && typeof errorOrParent === 'object' ? errorOrParent : undefined;
  if (objectObserver || parent) {
    const observer = objectObserver ? observerOrNext : {};
    const handler = completeOrReporter ?? undefined;
    // A prepared subscriber is already a protocol boundary; do not wrap it as a consumer.
    if (!parent && !handler && isManagedSubscriber(observer)) {
      return subscribeWithSubscriber(source, observer as Subscriber<T>);
    }
    return subscribeWithOptions(source, objectObserver ? observer : undefined, {
      parent, onUnhandledError: handler
    });
  }
  const observer: Partial<Observer<T>> = {
    ...(typeof observerOrNext === 'function' ? { next: observerOrNext } : {}),
    ...(typeof errorOrParent === 'function' ? { error: errorOrParent } : {}),
    ...(typeof completeOrReporter === 'function' ? { complete: completeOrReporter as () => void } : {})
  };
  return connect(source, createSafeSubscriber(observer, undefined, undefined, false));
}

// The synchronous empty source is shared, as in RxJS 7.8.2.
export const EMPTY: Observable<never> = subscriber => subscriber.complete();

// Small reference functions demonstrate the M01 execution contract.
export const of = <T>(...values: T[]): Observable<T> => subscriber => {
  for (const value of values) {
    if (subscriber.closed) break;
    subscriber.next(value);
  }
  subscriber.complete();
};

/** Connect a pure policy to the existing protocol and ownership machinery. */
const createStepOperator = <S, I, O>(
  initial: S,
  step: OperatorStep<S, I, O>,
  project?: (value: I, index: number) => O
): Operator<I, O> => source => downstream => {
  const execution = createInterpreter(initial, step, {
    next: value => downstream.next(value),
    error: error => downstream.error(error),
    complete: () => downstream.complete(),
    ...(project ? { project } : {})
  });
  const upstream = createProtocolSubscriber<I>({
    // Preserve OperatorSubscriber's next-override exception boundary.
    next: value => {
      try { execution.dispatch(nextNotification(value)); }
      catch (error) { downstream.error(error); }
    },
    // Default terminal forwarding has no extra catch boundary in 7.8.2.
    error: error => execution.dispatch(errorNotification(error)),
    complete: () => execution.dispatch(COMPLETE_NOTIFICATION)
  }, downstream.reportUnhandledError, downstream);
  connect(source, upstream);
};

export function map<T, R>(project: (value: T, index: number) => R): Operator<T, R>;
/** @deprecated Retain the 7.8.2 thisArg overload. Prefer a closure. */
export function map<T, R, A>(project: (this: A, value: T, index: number) => R, thisArg: A): Operator<T, R>;
export function map<T, R>(project: (value: T, index: number) => R, thisArg?: unknown): Operator<T, R> {
  return createStepOperator(0, mapStep<T, R>, (value, index) => project.call(thisArg, value, index));
}

/** Preserve generic composition and the explicit RxJS 7.8.2 type argument. */
export function take(count: number): <T>(source: Observable<T>) => Observable<T>;
export function take<T>(count: number): Operator<T, T>;
export function take(count: number) {
  if (count <= 0) return <T>(_source: Observable<T>): Observable<T> => EMPTY;
  const step = takeStep(count);
  return <T>(source: Observable<T>): Observable<T> => createStepOperator(0, step<T>)(source);
}
