import * as fp from '../dist/index.js';
import { timeoutProvider } from '../dist/timeout-provider.js';

// Normalize the representation, not the behavior. Both libraries run their own code.
export const fpAdapter = {
  source: fp.createObservable,
  pipe: fp.pipe,
  identity: fp.identity,
  subscribe: fp.subscribe,
  subscribePrepared: fp.subscribeWithSubscriber,
  safe: fp.createSubscriber,
  subscription: fp.createSubscription,
  closed: s => s.closed,
  stopped: s => s.isStopped,
  empty: fp.EMPTY,
  of: fp.of,
  map: fp.map,
  take: fp.take,
  operatorSubscriber: fp.createOperatorSubscriber,
  UnsubscriptionError: fp.UnsubscriptionError,
  config: fp.config,
  timeoutProvider,
  forEach: fp.forEach,
  toPromise: fp.toPromise
};
