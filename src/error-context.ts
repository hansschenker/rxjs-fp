import { config } from './config.js';
import { timeoutProvider } from './timeout-provider.js';

let context: { errorThrown: boolean; error: unknown } | null = null;

/** Legacy synchronous error capture, including the original 7.8.2 root-context behavior. */
export const errorContext = (run: () => void): void => {
  if (!config.useDeprecatedSynchronousErrorHandling) {
    run();
    return;
  }
  const isRoot = context === null;
  if (isRoot) context = { errorThrown: false, error: null };
  run();
  // Like the tagged implementation, an unexpected escape from run() bypasses this reset.
  if (isRoot && context) {
    const { errorThrown, error } = context;
    context = null;
    if (errorThrown) throw error;
  }
};

export const captureError = (error: unknown): void => {
  if (config.useDeprecatedSynchronousErrorHandling && context) {
    context.errorThrown = true;
    context.error = error;
  }
};

export const reportUnhandledError = (error: unknown): void => {
  timeoutProvider.setTimeout(() => {
    const { onUnhandledError } = config;
    if (onUnhandledError) onUnhandledError(error);
    else throw error;
  });
};
