import { config } from './config.js';
import { createSubscriber, subscribe, subscribeWithSubscriber } from './core.js';
import type { Observable } from './core.js';

const getPromiseCtor = (explicit?: PromiseConstructorLike): PromiseConstructorLike =>
  explicit ?? config.Promise ?? Promise;

/** Functional equivalent of Observable.forEach, including the deprecated constructor argument. */
export const forEach = <T>(source: Observable<T>, next: (value: T) => void, promiseCtor?: PromiseConstructorLike): Promise<void> => {
  const Ctor = getPromiseCtor(promiseCtor);
  return new Ctor<void>((resolve, reject) => {
    const subscriber = createSubscriber<T>({
      next: value => {
        try { next(value); }
        catch (error) { reject(error); subscriber.unsubscribe(); }
      },
      error: reject,
      complete: () => resolve()
    });
    subscribeWithSubscriber(source, subscriber);
  }) as Promise<void>;
};

/** @deprecated RxJS 7.8.2 Observable.toPromise, in functional form. */
export const toPromise = <T>(source: Observable<T>, promiseCtor?: PromiseConstructorLike): Promise<T | undefined> => {
  const Ctor = getPromiseCtor(promiseCtor);
  return new Ctor<T | undefined>((resolve, reject) => {
    let value: T | undefined;
    subscribe(source, x => { value = x; }, reject, () => resolve(value));
  }) as Promise<T | undefined>;
};
