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
  add: (teardown: TeardownLogic) => () => void;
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

/** Each add registers one finalizer; the returned function detaches it. */
export const createSubscription = (
  onUnhandledError: ErrorReporter = defaultErrorReporter
): Subscription => {
  let closed = false;
  const finalizers = new Set<() => void>();
  const reportUnhandledError: ErrorReporter = error => {
    try { onUnhandledError(error); }
    catch (failure) { defaultErrorReporter(failure); }
  };
  const unsubscribe = (): void => {
    if (closed) return;
    closed = true;
    const pending = [...finalizers];
    finalizers.clear();
    for (const finalize of pending) safely(finalize, reportUnhandledError);
  };
  const add = (teardown: TeardownLogic): (() => void) => {
    if (!teardown) return () => {};
    if (closed) {
      safely(() => execFinalizer(teardown), reportUnhandledError);
      return () => {};
    }
    const finalize = () => execFinalizer(teardown);
    finalizers.add(finalize);
    return () => { finalizers.delete(finalize); };
  };
  return { closed: () => closed, unsubscribe, add, reportUnhandledError };
};

/** Attach to the parent before running a producer, including synchronous ones. */
export const createSubscriber = <T>(
  observer: Partial<Observer<T>>,
  parent?: Subscription,
  onUnhandledError: ErrorReporter = parent?.reportUnhandledError ?? defaultErrorReporter
): Subscriber<T> => {
  const subscription = createSubscription(onUnhandledError);
  let stopped = false;
  const closed = () => stopped || subscription.closed() || parent?.closed() === true;
  const report = subscription.reportUnhandledError;
  const terminate = (signal: () => void): void => {
    if (closed()) return;
    stopped = true;
    try { safely(signal, report); }
    finally { subscription.unsubscribe(); }
  };
  const subscriber: Subscriber<T> = {
    ...subscription,
    closed,
    next: value => {
      if (!closed()) safely(() => observer.next?.(value), report);
    },
    error: error => terminate(() => {
      if (observer.error) observer.error(error);
      else report(error);
    }),
    complete: () => terminate(() => observer.complete?.())
  };
  if (parent) {
    if (parent.closed()) subscription.unsubscribe();
    else subscription.add(parent.add(subscription.unsubscribe));
  }
  return subscriber;
};

// An already prepared subscriber lets operators cancel synchronous sources.
const connect = <T>(source: Observable<T>, subscriber: Subscriber<T>): Subscription => {
  if (!subscriber.closed()) {
    try { subscriber.add(source(subscriber)); }
    catch (error) {
      if (subscriber.closed()) subscriber.reportUnhandledError(error);
      else subscriber.error(error);
    }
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
