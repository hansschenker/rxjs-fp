import { UnsubscriptionError, createUnsubscriptionError } from './unsubscription-error.js';

export type Unsubscribable = Readonly<{
  unsubscribe: () => void;
}>;

/** All teardown forms supported by RxJS 7.8.2. */
export type TeardownLogic = Subscription | Unsubscribable | (() => void) | void;
/** Compatibility alias for the original functional prototype. */
export type Teardown = TeardownLogic;
export type ErrorReporter = (error: unknown) => void;

export type Observer<T> = Readonly<{
  next: (value: T) => void;
  error: (error: unknown) => void;
  complete: () => void;
}>;

export type Subscription = Unsubscribable & Readonly<{
  closed: () => boolean;
  add: (teardown: TeardownLogic) => void;
  remove: (teardown: Exclude<TeardownLogic, void>) => void;
  reportUnhandledError: ErrorReporter;
}>;

export type Subscriber<T> = Observer<T> & Subscription;
export type Observable<T> = (subscriber: Subscriber<T>) => TeardownLogic;
export type Operator<A, B> = (source: Observable<A>) => Observable<B>;

export const defaultErrorReporter: ErrorReporter = error => {
  setTimeout(() => { throw error; }, 0);
};

// The optional reporter is a provisional injection point, but always runs on a new task.
const scheduleReporter = (handler?: ErrorReporter): ErrorReporter =>
  handler ? error => { setTimeout(() => handler(error), 0); } : defaultErrorReporter;

const createConsumerObserver = <T>(observer: Partial<Observer<T>>, report: ErrorReporter): Observer<T> => ({
  next: value => {
    if (observer.next) {
      try { observer.next(value); } catch (error) { report(error); }
    }
  },
  error: error => {
    if (observer.error) {
      try { observer.error(error); } catch (failure) { report(failure); }
    } else report(error);
  },
  complete: () => {
    if (observer.complete) {
      try { observer.complete(); } catch (error) { report(error); }
    }
  }
});

/** Invoke object methods on their receiver, not as detached functions. */
const execFinalizer = (teardown: Exclude<TeardownLogic, void>): void => {
  if (typeof teardown === 'function') teardown();
  else teardown.unsubscribe();
};

type Finalizer = Exclude<TeardownLogic, void>;
type SubscriptionState = {
  isClosed: () => boolean;
  parents: Set<Subscription>;
};

// Only subscriptions created by this library participate in managed parentage.
const managedSubscriptions = new WeakMap<Unsubscribable, SubscriptionState>();
const managedState = (finalizer: Finalizer): SubscriptionState | undefined =>
  typeof finalizer === 'function' ? undefined : managedSubscriptions.get(finalizer);

/** Create a managed subscription with optional initial teardown. */
const createManagedSubscription = (
  initialTeardown: (() => void) | undefined,
  reportUnhandledError: ErrorReporter
): Subscription => {
  let closed = false;
  let finalizers: Finalizer[] | null = null;
  const parents = new Set<Subscription>();
  const unsubscribe = (): void => {
    if (closed) return;
    closed = true;

    const previousParents = [...parents];
    parents.clear();
    for (const parent of previousParents) parent.remove(subscription);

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
    if (closed) {
      execFinalizer(teardown);
      return;
    }
    const child = managedState(teardown);
    if (child) {
      if (child.isClosed() || child.parents.has(subscription)) return;
      child.parents.add(subscription);
    }
    (finalizers ??= []).push(teardown);
  };
  const remove = (teardown: Finalizer): void => {
    const index = finalizers?.indexOf(teardown) ?? -1;
    if (index >= 0) finalizers?.splice(index, 1);
    managedState(teardown)?.parents.delete(subscription);
  };
  const subscription: Subscription = {
    closed: () => closed, unsubscribe, add, remove, reportUnhandledError
  };
  managedSubscriptions.set(subscription, { isClosed: () => closed, parents });
  return subscription;
};

export const createSubscription = (
  initialTeardown?: () => void,
  onUnhandledError?: ErrorReporter
): Subscription => createManagedSubscription(initialTeardown, scheduleReporter(onUnhandledError));

/** Functional equivalent of RxJS 7.8.2 Subscription.EMPTY. */
export const EMPTY_SUBSCRIPTION = createSubscription();
EMPTY_SUBSCRIPTION.unsubscribe();

const managedSubscribers = new WeakSet<object>();
const resolveReporter = (parent?: Subscription, handler?: ErrorReporter): ErrorReporter =>
  handler ? scheduleReporter(handler) : parent?.reportUnhandledError ?? defaultErrorReporter;

/** Protocol and ownership only. Error policy belongs to the destination. */
const createProtocolSubscriber = <T>(
  observer: Observer<T>,
  report: ErrorReporter,
  parent?: Subscription,
  onFinalize?: () => void
): Subscriber<T> => {
  const subscription = createManagedSubscription(undefined, report);
  const isPhysicallyClosed = subscription.closed;
  const dispose = subscription.unsubscribe;
  let destination: Observer<T> | undefined = observer;
  let stopped = false;
  // M01.1.1 will expose physical closure separately from signal stopping.
  const closed = () => stopped || isPhysicallyClosed();
  const unsubscribe = (): void => {
    if (isPhysicallyClosed()) return;
    stopped = true;
    dispose();
    destination = undefined;
    // 7.8.2 runs operator finalization only after successful base unsubscription.
    onFinalize?.();
  };
  const terminate = (signal: () => void): void => {
    if (closed()) return;
    stopped = true;
    try { signal(); }
    finally { subscriber.unsubscribe(); }
  };
  // Preserve the managed record's identity; install all handlers before linking.
  const subscriber: Subscriber<T> = Object.assign(subscription, {
    closed, unsubscribe,
    next: (value: T) => { if (!closed()) destination?.next(value); },
    error: (error: unknown) => terminate(() => destination?.error(error)),
    complete: () => terminate(() => destination?.complete())
  });
  managedSubscribers.add(subscriber);
  parent?.add(subscriber);
  return subscriber;
};

/** Safe consumer entry point; preserve the prototype createSubscriber name. */
export const createSubscriber = <T>(
  observer: Partial<Observer<T>>,
  parent?: Subscription,
  onUnhandledError?: ErrorReporter
): Subscriber<T> => {
  const report = resolveReporter(parent, onUnhandledError);
  return createProtocolSubscriber(createConsumerObserver(observer, report), report, parent);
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
  if (!subscriber.closed()) {
    let teardown: TeardownLogic;
    try { teardown = source(subscriber); }
    catch (error) {
      // Stopped subscribers ignore source errors by default, as in 7.8.2.
      subscriber.error(error);
      return subscriber;
    }
    // Late finalization is outside the producer error boundary, as in 7.8.2.
    subscriber.add(teardown);
  }
  return subscriber;
};

/** An Observable is a lazy producer description, not a running subscription. */
export const createObservable = <T>(producer: Observable<T>): Observable<T> => producer;

export const subscribe = <T>(
  source: Observable<T>,
  observer: Partial<Observer<T>> = {},
  parent?: Subscription,
  onUnhandledError?: ErrorReporter
): Subscription => {
  // A prepared subscriber is already a protocol boundary; do not wrap it as a consumer.
  const subscriber = !parent && !onUnhandledError && managedSubscribers.has(observer)
    ? observer as Subscriber<T>
    : createSubscriber(observer, parent, onUnhandledError);
  return connect(source, subscriber);
};

// Three small reference functions demonstrate the M01 execution contract.
export const of = <T>(...values: T[]): Observable<T> => subscriber => {
  for (const value of values) {
    if (subscriber.closed()) return;
    subscriber.next(value);
  }
  subscriber.complete();
};

export const map = <T, R>(project: (value: T, index: number) => R): Operator<T, R> =>
  source => downstream => {
    let index = 0;
    connect(source, createOperatorSubscriber<T, R>(downstream, value => {
      downstream.next(project(value, index++));
    }));
  };

export const take = (count: number) => {
  if (!Number.isSafeInteger(count) || count < 0) {
    throw new RangeError('take count must be a nonnegative safe integer');
  }
  return <T>(source: Observable<T>): Observable<T> => downstream => {
    if (count === 0) { downstream.complete(); return; }
    let seen = 0;
    const upstream = createOperatorSubscriber<T>(downstream, value => {
      if (++seen === count) {
        // Close before the last next: reentrant producers cannot overrun take.
        upstream.unsubscribe();
        downstream.next(value);
        downstream.complete();
      } else downstream.next(value);
    });
    connect(source, upstream);
  };
};

export const composeOperators = <A, B, C>(
  first: Operator<A, B>, second: Operator<B, C>
): Operator<A, C> => source => second(first(source));
