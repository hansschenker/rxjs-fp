/**
 * Class-free compatibility boundary for the implemented RxJS 7.8.2 core.
 * This facade delegates execution to the FP implementation; it is not a second engine.
 */
import * as core from './core.js';
import { createIdentityRegistry } from './internal/identity-registry.js';
import type { Observable as Producer, Observer, ErrorReporter, TeardownLogic } from './core.js';
import { pipe, identity } from './pipe.js';
import type { UnaryFunction } from './pipe.js';
import { forEach, toPromise } from './promise-conversion.js';
export { pipe, identity };
export { config } from './config.js';
export { UnsubscriptionError } from './unsubscription-error.js';
export type { Observer, TeardownLogic } from './core.js';
export type { UnaryFunction } from './pipe.js';

export type Subscription = core.Subscription;
export type Subscriber<T> = core.Subscriber<T>;
type Unary = UnaryFunction<never, unknown>;
type Next<T> = (value: T) => void;
type PipeMethod<T> = {
  (): Observable<T>;
  <A>(op1: UnaryFunction<Observable<T>, A>): A;
  <A, B>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>): B;
  <A, B, C>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>, op3: UnaryFunction<B, C>): C;
  <A, B, C, D>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>, op3: UnaryFunction<B, C>, op4: UnaryFunction<C, D>): D;
  <A, B, C, D, E>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>, op3: UnaryFunction<B, C>, op4: UnaryFunction<C, D>, op5: UnaryFunction<D, E>): E;
  <A, B, C, D, E, F>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>, op3: UnaryFunction<B, C>, op4: UnaryFunction<C, D>, op5: UnaryFunction<D, E>, op6: UnaryFunction<E, F>): F;
  <A, B, C, D, E, F, G>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>, op3: UnaryFunction<B, C>, op4: UnaryFunction<C, D>, op5: UnaryFunction<D, E>, op6: UnaryFunction<E, F>, op7: UnaryFunction<F, G>): G;
  <A, B, C, D, E, F, G, H>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>, op3: UnaryFunction<B, C>, op4: UnaryFunction<C, D>, op5: UnaryFunction<D, E>, op6: UnaryFunction<E, F>, op7: UnaryFunction<F, G>, op8: UnaryFunction<G, H>): H;
  <A, B, C, D, E, F, G, H, I>(op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>, op3: UnaryFunction<B, C>, op4: UnaryFunction<C, D>, op5: UnaryFunction<D, E>, op6: UnaryFunction<E, F>, op7: UnaryFunction<F, G>, op8: UnaryFunction<G, H>, op9: UnaryFunction<H, I>): I;
  <A, B, C, D, E, F, G, H, I>(
    op1: UnaryFunction<Observable<T>, A>, op2: UnaryFunction<A, B>,
    op3: UnaryFunction<B, C>, op4: UnaryFunction<C, D>,
    op5: UnaryFunction<D, E>, op6: UnaryFunction<E, F>,
    op7: UnaryFunction<F, G>, op8: UnaryFunction<G, H>,
    op9: UnaryFunction<H, I>, ...rest: Unary[]
  ): unknown;
};
type SubscribeMethod<T> = {
  (observerOrNext?: Partial<Observer<T>> | Next<T> | null): Subscription;
  /** @deprecated Positional callbacks from 7.8.2. */
  (next?: Next<T> | null, error?: ErrorReporter | null, complete?: (() => void) | null): Subscription;
};
// A type-only brand distinguishes the facade from an arbitrary structural observer.
// No corresponding property is installed at runtime.
declare const producerKey: unique symbol;
const producers = createIdentityRegistry<Producer<never>>();
export type Observable<T> = {
  readonly [producerKey]: Producer<T>;
  readonly subscribe: SubscribeMethod<T>;
  readonly pipe: PipeMethod<T>;
  readonly forEach: (next: Next<T>, promiseCtor?: PromiseConstructorLike) => Promise<void>;
  /** @deprecated Retain the 7.8.2 conversion. */
  readonly toPromise: (promiseCtor?: PromiseConstructorLike) => Promise<T | undefined>;
};
export type OperatorFunction<T, R> = UnaryFunction<Observable<T>, Observable<R>>;
export type MonoTypeOperatorFunction<T> = OperatorFunction<T, T>;

type ObservableCtor = {
  new<T>(producer?: Producer<T>): Observable<T>;
  /** @deprecated Use the constructor in compatibility code or createObservable in FP code. */
  create<T>(producer?: Producer<T>): Observable<T>;
};

function ObservableImpl<T>(producer?: Producer<T>): Observable<T> {
  return wrap(producer ?? (() => {}));
}
// A variadic runtime call; public overloads constrain the normal typed entry points.
const compose = pipe as (...functions: Unary[]) => Unary;
const wrapRaw = <T>(source: Producer<T>): Observable<T> => {
  const observable = {
    subscribe: (
      observerOrNext?: Partial<Observer<T>> | Next<T> | null,
      error?: ErrorReporter | null, complete?: (() => void) | null
    ) => typeof observerOrNext === 'object' && observerOrNext !== null
      ? core.subscribe(source, observerOrNext)
      : core.subscribe(source, observerOrNext, error, complete),
    pipe: (...functions: Unary[]) => compose(...functions)(observable as never),
    forEach: (next: Next<T>, promiseCtor?: PromiseConstructorLike) => forEach(source, next, promiseCtor),
    toPromise: (promiseCtor?: PromiseConstructorLike) => toPromise(source, promiseCtor)
  } as unknown as Observable<T>;
  // This existential erasure is private and reversed only for the matching handle.
  producers.register(observable, source as unknown as Producer<never>);
  // Compatibility only: ordinary function-constructor prototype identity, no implementation inheritance.
  Object.setPrototypeOf(observable, ObservableImpl.prototype);
  return observable;
};
export const EMPTY: Observable<never> = wrapRaw(core.EMPTY);
const wrap = <T>(source: Producer<T>): Observable<T> => source === core.EMPTY ? EMPTY : wrapRaw(source);

export const Observable = Object.assign(ObservableImpl, {
  create: <T>(producer?: Producer<T>) => ObservableImpl(producer)
}) as unknown as ObservableCtor;

/** Explicit conversion across the public boundary; no subscription is created. */
export const fromFP = <T>(source: Producer<T>): Observable<T> => wrap(source);
export const toFP = <T>(source: Observable<T>): Producer<T> => {
  const producer = producers.lookup(source);
  if (!producer) throw new TypeError('Expected an Observable created by this compatibility facade');
  return producer as unknown as Producer<T>;
};

type SubscriptionCtor = {
  new(initialTeardown?: () => void): Subscription;
  readonly EMPTY: Subscription;
};
function SubscriptionImpl(initialTeardown?: () => void): Subscription {
  return core.createSubscription(initialTeardown);
}
Object.defineProperty(SubscriptionImpl, Symbol.hasInstance, { value: core.isManagedSubscription });
export const Subscription = Object.assign(SubscriptionImpl, { EMPTY: core.EMPTY_SUBSCRIPTION }) as unknown as SubscriptionCtor;

type SubscriberCtor = {
  new<T>(destination?: Observer<T>): Subscriber<T>;
  /** @deprecated Positional SafeSubscriber factory. */
  create<T>(next?: (value?: T) => void, error?: ErrorReporter, complete?: () => void): Subscriber<T>;
};
function SubscriberImpl<T>(destination?: Observer<T>): Subscriber<T> {
  return core.createRawSubscriber(destination);
}
Object.defineProperty(SubscriberImpl, Symbol.hasInstance, { value: core.isManagedSubscriber });
export const Subscriber = Object.assign(SubscriberImpl, {
  create: <T>(next?: (value?: T) => void, error?: ErrorReporter, complete?: () => void) => core.createSafeSubscriber<T>({
    ...(next ? { next } : {}), ...(error ? { error } : {}), ...(complete ? { complete } : {})
  }, undefined, undefined, false)
}) as unknown as SubscriberCtor;

/** @internal Adapter counterpart to the reference's internal SafeSubscriber factory. */
export const createSafeSubscriber = <T>(observer: Partial<Observer<T>>): Subscriber<T> => core.createSubscriber(observer);

export const of = <T>(...values: T[]): Observable<T> => wrap(core.of(...values));

export function map<T, R>(project: (value: T, index: number) => R): OperatorFunction<T, R>;
/** @deprecated 7.8.2 thisArg overload. */
export function map<T, R, A>(project: (this: A, value: T, index: number) => R, thisArg: A): OperatorFunction<T, R>;
export function map<T, R>(project: (value: T, index: number) => R, thisArg?: unknown): OperatorFunction<T, R> {
  const operator = core.map(project, thisArg);
  return source => wrap(operator(toFP(source)));
}
export function take(count: number): <T>(source: Observable<T>) => Observable<T>;
export function take<T>(count: number): MonoTypeOperatorFunction<T>;
export function take(count: number) {
  const operator = core.take(count);
  return <T>(source: Observable<T>): Observable<T> => wrap(operator(toFP(source)));
}
