import { pipe, createObservable, map, of, subscribe, take } from '../src/index.js';
import type { Observable, Observer, Operator } from '../src/index.js';

const source: Observable<number> = of(1, 2, 3);
const text: Observable<string> = map((n: number) => String(n))(source);
const limited: Observable<string> = take(1)(text);
const op: Operator<number, number> = pipe(
  map((n: number) => String(n)), map((s: string) => s.length)
);
subscribe(op(source), { next: n => n.toFixed() });
const custom: Observable<number> = createObservable<number>(s => { s.next(1); s.complete(); });
subscribe(custom, { next: n => n.toFixed() });
// @ts-expect-error: map's source must emit numbers.
map((n: number) => n + 1)(of('x'));
// @ts-expect-error: incompatible adjacent operator types.
pipe(map((n: number) => String(n)), map((n: number) => n + 1));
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
const stoppedState: boolean = numeric.isStopped;
const physicalState: boolean = numeric.closed;
const ownedResource: Subscription = numeric;
void [stoppedState, physicalState, ownedResource];
// @ts-expect-error: a plain subscription does not have a signal-stopped state.
owned.isStopped;
// @ts-expect-error: the lifecycle accessor is read-only.
numeric.isStopped = false;

// M02: the sole unary composition primitive, with a checked variadic tail.
import { identity } from '../src/index.js';
import type { UnaryFunction } from '../src/index.js';
const increment = (n: number) => n + 1;
const stringify = (n: number) => String(n);
const size = (s: string) => s.length;
const positive = (n: number) => n > 0;
const id = pipe();
const identityNumber: number = id(1);
const identityText: string = id('a');
const single = pipe(identity);
const singleText: string = single('b');
const singleTake: Observable<number> = pipe(take(1))(source);
const explicitSingle: UnaryFunction<number, string> = pipe<number, string>(stringify);
const ordinary: UnaryFunction<number, boolean> = pipe(increment, n => String(n), s => s.length, positive);
const reactive: Operator<number, string> = pipe(map((n: number) => n * 2), take(2), map(n => n.toFixed()));
const genericFirst: Operator<number, string> = pipe(take(2), map((n: number) => n.toFixed()));
const nine = [increment, increment, increment, increment, increment, increment, increment, increment, increment] as const;
const long: UnaryFunction<number, boolean> = pipe(...nine, stringify, size, positive);
const longIdentity: UnaryFunction<number, boolean> = pipe(...nine, identity, stringify, size, positive);
const nineOperators = Array.from({length: 9}, () => map((n: number) => n + 1));
const op1 = map((n: number) => n + 1);
const longReactive: Operator<number, string> = pipe(op1, op1, op1, op1, op1, op1, op1, op1, op1, take(2), map((n: number) => n.toFixed()));
const narrow: 1 = pipe(...nine, (_n: number): 1 => 1)(0);
const dynamic: UnaryFunction<number, number>[] = [increment, increment];
const dynamicOutput: unknown = pipe(...nine, ...dynamic)(0);
const explicitLong = pipe<number,number,number,number,number,number,number,number,number,number>(...nine, stringify, size);
const explicitLongOutput: unknown = explicitLong(0);
void [identityNumber, identityText, singleText, singleTake, explicitSingle, ordinary, reactive, genericFirst, long, longIdentity, nineOperators, longReactive, narrow, dynamicOutput, explicitLongOutput];
// @ts-expect-error: mismatched adjacent types in the first nine functions.
pipe(stringify, increment);
// @ts-expect-error: mismatched input at the variadic boundary.
pipe(...nine, (s: string) => s.length);
// @ts-expect-error: mismatched adjacent types deep in the variadic tail.
pipe(...nine, stringify, increment);
// @ts-expect-error: a union result cannot be passed to a narrower input.
pipe(...nine, (n: number): number | string => n, increment);
// @ts-expect-error: the exact long chain result is boolean, not string.
const wrongLong: UnaryFunction<number, string> = pipe(...nine, stringify, size, positive);
// @ts-expect-error: dynamically sized tails have unknown results, not assumed number.
const wrongDynamic: number = pipe(...nine, ...dynamic)(0);
// @ts-expect-error: Observable type mismatch in a composed long chain.
pipe(op1, op1, op1, op1, op1, op1, op1, op1, op1, take(2), map((s: string) => s.length));
void [wrongLong, wrongDynamic];

// M02.1: the source sees read-only boolean lifecycle fields directly.
const closedFlag: boolean = numeric.closed;
const stoppedFlag: boolean = numeric.isStopped;
void [closedFlag, stoppedFlag];
// @ts-expect-error: closed is a read-only boolean property.
numeric.closed = false;
// @ts-expect-error: the old callable accessor was deliberately removed.
numeric.closed();

// M02.1: pure command algebra and compatibility package type boundary.
import { mapStep, takeStep, createInterpreter, nextNotification } from '../src/index.js';
import type { OperatorCommand, Notification, Step, OperatorEvent } from '../src/index.js';
import * as compat from '../src/compat-7.8.2.js';
const mapPolicy: Step<number, OperatorEvent<number>, OperatorCommand<number, string>> = mapStep;
const takePolicy = takeStep(2);
const notification: Notification<number> = nextNotification(1);
const interpreted = createInterpreter(0, mapPolicy, {
  project: (n, i) => String(n+i), next: s => s.toUpperCase(), error: e => { void e; }, complete: () => {}
});
interpreted.dispatch(notification);
void takePolicy;
const compatibleSource = new compat.Observable<number>(s => { while (!s.closed) { s.next(1); s.complete(); } });
const compatibleResult: compat.Observable<string> = compatibleSource.pipe(compat.map(n => n.toFixed()), compat.take(1));
compatibleResult.subscribe(s => s.toUpperCase());
const fpResult: Observable<string> = compat.toFP(compatibleResult);
const rawSubscriber = new compat.Subscriber<number>({ next: n=>n.toFixed(), error:()=>{}, complete:()=>{} });
const compatibleSubscription: compat.Subscription = rawSubscriber;
const legacyMap: Operator<number, number> = map(function(this:{base:number}, n:number){return this.base+n;},{base:1});
void [fpResult,compatibleSubscription,legacyMap];
// @ts-expect-error: compatibility pipe cannot accept mismatched operator input.
compatibleSource.pipe(compat.map((s:string)=>s.length));
// @ts-expect-error: a compatibility object is not a callable FP Observable.
subscribe(compatibleResult, s=>s);
// @ts-expect-error: pure policy input is number, not string.
interpreted.dispatch(nextNotification('wrong'));

// Capability and explicit execution entry points.
import { subscribeWithOptions, subscribeWithParent, subscribeWithSubscriber } from '../src/index.js';
import type { Sink, Closable, ResourceOwner, StopSignal } from '../src/index.js';
const deliveryOnly: Sink<number> = { next: n => n.toFixed(), error: e => { void e; }, complete: () => {} };
const lifetimeOnly: Closable = numeric;
const stopOnly: StopSignal = numeric;
const ownershipOnly: ResourceOwner = numeric;
subscribeWithSubscriber(source, numeric);
subscribeWithParent(source, deliveryOnly, owned);
subscribeWithOptions(source, deliveryOnly, { parent: owned, onUnhandledError: e => { void e; } });
void [lifetimeOnly, stopOnly, ownershipOnly];
// @ts-expect-error: a sink does not own cancellation or subscription state.
subscribeWithSubscriber(source, deliveryOnly);
// @ts-expect-error: prepared subscriber must match the source value type.
subscribeWithSubscriber(of('word'), numeric);
// @ts-expect-error: lifecycle inspection alone does not provide ownership.
subscribeWithParent(source, deliveryOnly, lifetimeOnly);
