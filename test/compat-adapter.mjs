import * as compat from 'rxjs-fp/compat-7.8.2';
import { createOperatorSubscriber } from '../dist/index.js';
import { timeoutProvider } from '../dist/timeout-provider.js';

// All supported public source/operator calls go through the real compatibility entry point.
// Internal operator-subscriber and timer hooks exercise the common engine.
export const compatAdapter = {
  source: producer => new compat.Observable(producer),
  pipe: compat.pipe,
  identity: compat.identity,
  subscribe: (source,...args) => source.subscribe(...args),
  safe: compat.createSafeSubscriber,
  subscription: initial => new compat.Subscription(initial),
  closed: s => s.closed,
  stopped: s => s.isStopped,
  empty: compat.EMPTY,
  of: compat.of,
  map: compat.map,
  take: compat.take,
  operatorSubscriber: createOperatorSubscriber,
  UnsubscriptionError: compat.UnsubscriptionError,
  config: compat.config,
  timeoutProvider,
  forEach: (source,...args) => source.forEach(...args),
  toPromise: (source,...args) => source.toPromise(...args)
};
