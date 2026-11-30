/** RxJS 7.8.2 error shape, with unknown rather than any. */
export type UnsubscriptionError = Error & {
  readonly errors: unknown[];
};

export type UnsubscriptionErrorCtor = {
  /** @deprecated Internal implementation detail. Prefer the functional factory. */
  new (errors: unknown[]): UnsubscriptionError;
};

// Preserve the 7.8.2 message format, including its direct toString conversion.
function UnsubscriptionErrorImpl(errors: unknown[]): UnsubscriptionError {
  const message = errors
    ? `${errors.length} errors occurred during unsubscription:\n${errors.map((error, index) => `${index + 1}) ${(error as { toString: () => string }).toString()}`).join('\n  ')}`
    : '';
  const error = new Error(message);
  Object.setPrototypeOf(error, UnsubscriptionErrorImpl.prototype);
  return Object.assign(error, { name: 'UnsubscriptionError', errors });
}

// The prototype link is only for Error/instanceof compatibility, not implementation inheritance.
Object.setPrototypeOf(UnsubscriptionErrorImpl.prototype, Error.prototype);
export const UnsubscriptionError = UnsubscriptionErrorImpl as unknown as UnsubscriptionErrorCtor;

export const createUnsubscriptionError = (errors: unknown[]): UnsubscriptionError =>
  UnsubscriptionErrorImpl(errors);
