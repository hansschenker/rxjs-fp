import { composeOperators, createObservable, map, of, subscribe, take } from '../src/index.js';
import type { Observable, Observer, Operator } from '../src/index.js';

const source: Observable<number> = of(1, 2, 3);
const text: Observable<string> = map((n: number) => String(n))(source);
const limited: Observable<string> = take(1)(text);
const op: Operator<number, number> = composeOperators(
  map((n: number) => String(n)), map((s: string) => s.length)
);
subscribe(op(source), { next: n => n.toFixed() });
const custom: Observable<number> = createObservable<number>(s => { s.next(1); s.complete(); });
subscribe(custom, { next: n => n.toFixed() });
// @ts-expect-error: map's source must emit numbers.
map((n: number) => n + 1)(of('x'));
// @ts-expect-error: incompatible adjacent operator types.
composeOperators(map((n: number) => String(n)), map((n: number) => n + 1));
// @ts-expect-error: a string source cannot connect to a number observer.
subscribe(limited, { next: (n: number) => n.toFixed() });
// @ts-expect-error: observers may not narrow their accepted value type.
const invalid: Observer<number | string> = { next: (n: number) => {}, error: () => {}, complete: () => {} };
void invalid;

// M01.1.2: teardown algebra, including receiver-bound unsubscribables.
import { createSubscription } from '../src/index.js';
import type { Teardown, TeardownLogic, Unsubscribable, Subscription } from '../src/index.js';
const resource: Unsubscribable = { unsubscribe: () => {} };
const child: Subscription = createSubscription();
const finalizers: TeardownLogic[] = [undefined, () => {}, resource, child];
const alias: Teardown = resource;
finalizers.forEach(finalizer => child.add(finalizer));
child.add(alias);
const withObjectTeardown: Observable<number> = s => { s.next(1); return resource; };
const withSubscriptionTeardown: Observable<number> = s => { s.next(1); return child; };
void [withObjectTeardown, withSubscriptionTeardown];
// @ts-expect-error: a non-callable unsubscribe is not an Unsubscribable.
child.add({ unsubscribe: 1 });
// @ts-expect-error: arbitrary objects are not teardown logic.
child.add({ close: () => {} });
// @ts-expect-error: producer may not return a number as teardown.
const invalidTeardown: Observable<number> = () => 123;
void invalidTeardown;

// M01.1.3: 7.8.2 add/remove and initial teardown.
const owned = createSubscription(() => {}, error => { void error; });
const addResult: void = owned.add(child);
owned.remove(child);
owned.remove(resource);
owned.remove(() => {});
void addResult;
// @ts-expect-error: remove requires a concrete finalizer.
owned.remove(undefined);
// @ts-expect-error: add no longer returns a detach function.
const oldDetach: () => void = owned.add(resource);
void oldDetach;
// @ts-expect-error: remove does not accept unrelated objects.
owned.remove({ close: () => {} });

// M01.1.4: typed errors and deprecated constructor compatibility.
import { createUnsubscriptionError, UnsubscriptionError } from '../src/index.js';
const aggregate: UnsubscriptionError = createUnsubscriptionError([new Error('a'), 'b']);
const compatible: Error = new UnsubscriptionError([1]);
const causes: unknown[] = aggregate.errors;
void [compatible, causes];
// @ts-expect-error: the error collection must be an array.
createUnsubscriptionError('failure');
// @ts-expect-error: causes are unknown, not implicitly strings.
const unsafeCause: string = aggregate.errors[0];
void unsafeCause;

// M01.1.5: operator subscriber input/output types and prepared subscriber reuse.
import { createSubscriber, createOperatorSubscriber } from '../src/index.js';
import type { Subscriber } from '../src/index.js';
const numeric = createSubscriber<number>({});
const forward: Subscriber<number> = createOperatorSubscriber(numeric);
const transformed: Subscriber<string> = createOperatorSubscriber<string, number>(numeric, text => numeric.next(text.length));
subscribe(of('word'), transformed);
subscribe(of(1), forward);
// @ts-expect-error: default forwarding cannot silently change the value type.
createOperatorSubscriber<string, number>(numeric);
// @ts-expect-error: a prepared string subscriber cannot receive a number source.
subscribe(of(1), transformed);

// M01.1.6: configuration, notification narrowing and deprecated overloads.
import { config, forEach, toPromise } from '../src/index.js';
import type { GlobalConfig, ObservableNotification } from '../src/index.js';
const settings: GlobalConfig = config;
settings.Promise = Promise;
settings.Promise = undefined;
settings.onStoppedNotification = (notification, subscriber) => {
  const signal: ObservableNotification<unknown> = notification;
  if (signal.kind === 'N') { const value: unknown = signal.value; void value; }
  subscriber.unsubscribe();
};
subscribe(of(1), n => n.toFixed(), null, () => {});
const last: Promise<number | undefined> = toPromise(of(1), Promise);
const each: Promise<void> = forEach(of(1), n => n.toFixed());
void [last, each];
// @ts-expect-error: flags are boolean.
config.useDeprecatedNextContext = 'true';
// @ts-expect-error: handler must be a function or null.
config.onUnhandledError = 1;
// @ts-expect-error: the Promise option must be a constructor.
config.Promise = {};
// @ts-expect-error: a positional next callback must accept the source type.
subscribe(of(1), (s: string) => s.toUpperCase(), null, null);

// M01.1.7: EMPTY covariance, polymorphic take and explicit type arguments.
import { EMPTY } from '../src/index.js';
const emptyNumber: Observable<number> = EMPTY;
const keepTwo = take(2);
const keepNumbers: Operator<number, number> = take<number>(2);
const keptStrings: Observable<string> = keepTwo(of('a', 'b'));
const keptNumbers: Observable<number> = keepTwo(source);
void [emptyNumber, keepNumbers, keptStrings, keptNumbers];
// @ts-expect-error: runtime coercion does not change the public number signature.
take('2');
// @ts-expect-error: explicit type argument constrains the input.
keepNumbers(of('a'));
// @ts-expect-error: take preserves the source value type.
const wrongTake: Observable<string> = take(1)(source);
void wrongTake;

// M01.1.1: independent read-only lifecycle accessors.
const stoppedState: boolean = numeric.isStopped();
const physicalState: boolean = numeric.closed();
const ownedResource: Subscription = numeric;
void [stoppedState, physicalState, ownedResource];
// @ts-expect-error: a plain subscription does not have a signal-stopped state.
owned.isStopped();
// @ts-expect-error: the lifecycle accessor is read-only.
numeric.isStopped = () => false;
