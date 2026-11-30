type TimerHandle = ReturnType<typeof setTimeout>;
type TimeoutDelegate = {
  setTimeout: (handler: () => void, timeout?: number, ...args: unknown[]) => TimerHandle;
  clearTimeout: (handle: TimerHandle) => void;
};

/** Internal RxJS 7.8.2 timeout abstraction; usable by future schedulers and tests. */
export const timeoutProvider: TimeoutDelegate & { delegate: TimeoutDelegate | undefined } = {
  setTimeout: (handler, timeout, ...args) => {
    const { delegate } = timeoutProvider;
    return delegate?.setTimeout
      ? delegate.setTimeout(handler, timeout, ...args)
      : setTimeout(handler, timeout, ...args);
  },
  clearTimeout: handle => {
    const { delegate } = timeoutProvider;
    (delegate?.clearTimeout || clearTimeout)(handle);
  },
  delegate: undefined
};
