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
  queueMicrotask(() => { throw error; });
};

const safely = (action: () => void, report: ErrorReporter): void => {
  try { action(); } catch (error) { report(error); }
};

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
export const createSubscription = (
  initialTeardown?: () => void,
  onUnhandledError: ErrorReporter = defaultErrorReporter
): Subscription => {
  let closed = false;
  let finalizers: Finalizer[] | null = null;
  const parents = new Set<Subscription>();
  const reportUnhandledError: ErrorReporter = error => {
    try { onUnhandledError(error); }
    catch (failure) { defaultErrorReporter(failure); }
  };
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

/** Functional equivalent of RxJS 7.8.2 Subscription.EMPTY. */
export const EMPTY_SUBSCRIPTION = createSubscription();
EMPTY_SUBSCRIPTION.unsubscribe();

/** Attach to the parent before running a producer, including synchronous ones. */
export const createSubscriber = <T>(
  observer: Partial<Observer<T>>,
  parent?: Subscription,
  onUnhandledError: ErrorReporter = parent?.reportUnhandledError ?? defaultErrorReporter
): Subscriber<T> => {
  const subscription = createSubscription(undefined, onUnhandledError);
  const isPhysicallyClosed = subscription.closed;
  let stopped = false;
  const closed = () => stopped || isPhysicallyClosed();
  const report = subscription.reportUnhandledError;
  const terminate = (signal: () => void): void => {
    if (closed()) return;
    stopped = true;
    try { safely(signal, report); }
    finally { subscription.unsubscribe(); }
  };
  // Extend the managed record without copying away its ownership identity.
  const subscriber: Subscriber<T> = Object.assign(subscription, {
    closed,
    next: (value: T) => {
      if (!closed()) safely(() => observer.next?.(value), report);
    },
    error: (error: unknown) => terminate(() => {
      if (observer.error) observer.error(error);
      else report(error);
    }),
    complete: () => terminate(() => observer.complete?.())
  });
  parent?.add(subscriber);
  return subscriber;
};

// An already prepared subscriber lets operators cancel synchronous sources.
const connect = <T>(source: Observable<T>, subscriber: Subscriber<T>): Subscription => {
  if (!subscriber.closed()) {
    let teardown: TeardownLogic;
    try { teardown = source(subscriber); }
    catch (error) {
      if (subscriber.closed()) subscriber.reportUnhandledError(error);
      else subscriber.error(error);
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
): Subscription => connect(source, createSubscriber(observer, parent, onUnhandledError));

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
    subscribe(source, {
      next: value => {
        let result: R;
        try { result = project(value, index++); }
        catch (error) { downstream.error(error); return; }
        downstream.next(result);
      },
      error: downstream.error,
      complete: downstream.complete
    }, downstream);
  };

export const take = (count: number) => {
  if (!Number.isSafeInteger(count) || count < 0) {
    throw new RangeError('take count must be a nonnegative safe integer');
  }
  return <T>(source: Observable<T>): Observable<T> => downstream => {
    if (count === 0) { downstream.complete(); return; }
    let seen = 0;
    const upstream = createSubscriber<T>({
      next: value => {
        if (++seen === count) {
          // Close before the last next: reentrant producers cannot overrun take.
          upstream.unsubscribe();
          downstream.next(value);
          downstream.complete();
        } else downstream.next(value);
      },
      error: downstream.error,
      complete: downstream.complete
    }, downstream);
    connect(source, upstream);
  };
};

export const composeOperators = <A, B, C>(
  first: Operator<A, B>, second: Operator<B, C>
): Operator<A, C> => source => second(first(source));
