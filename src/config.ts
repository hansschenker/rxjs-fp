import type { Subscriber } from './core.js';

export type NextNotification<T> = { kind: 'N'; value: T };
export type ErrorNotification = { kind: 'E'; error: unknown };
export type CompleteNotification = { kind: 'C' };
export type ObservableNotification<T> = NextNotification<T> | ErrorNotification | CompleteNotification;

export type GlobalConfig = {
  onUnhandledError: ((error: unknown) => void) | null;
  // The subscriber's value type is existential here: it can be inspected, not fed arbitrary values.
  onStoppedNotification: ((notification: ObservableNotification<unknown>, subscriber: Subscriber<never>) => void) | null;
  /** @deprecated Retained from RxJS 7.8.2. */
  Promise?: PromiseConstructorLike | undefined;
  /** @deprecated Retained from RxJS 7.8.2. */
  useDeprecatedSynchronousErrorHandling: boolean;
  /** @deprecated Retained from RxJS 7.8.2. */
  useDeprecatedNextContext: boolean;
};

export const config: GlobalConfig = {
  onUnhandledError: null,
  onStoppedNotification: null,
  Promise: undefined,
  useDeprecatedSynchronousErrorHandling: false,
  useDeprecatedNextContext: false
};
