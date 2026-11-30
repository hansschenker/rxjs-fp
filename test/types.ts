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
