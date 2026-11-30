/** General-purpose unary composition, based on the RxJS 7.8.2 pipe contract. */
export type UnaryFunction<A, B> = (input: A) => B;

export const identity = <T>(value: T): T => value;

// A heterogeneous function list uses never at the erased input boundary, not any.
type Unary = UnaryFunction<never, unknown>;

// Preserve precise monomorphic results and input-preserving polymorphic steps
// (e.g. identity and take) when their callable type supports the current input.
type Step<A, F extends Unary> =
  [ReturnType<F>] extends [A] ? ReturnType<F> :
  F extends UnaryFunction<A, A> ? A : ReturnType<F>;

type CheckedTail<A, Fs extends readonly Unary[]> =
  Fs extends readonly [infer F extends Unary, ...infer Rest extends Unary[]]
    ? [A] extends [Parameters<F>[0]]
      ? readonly [F, ...CheckedTail<Step<A, F>, Rest>]
      : readonly [UnaryFunction<A, unknown>, ...Rest]
    : Fs;

type TailResult<A, Fs extends readonly Unary[]> =
  Fs extends readonly [infer F extends Unary, ...infer Rest extends Unary[]]
    ? TailResult<Step<A, F>, Rest>
    : number extends Fs['length'] ? unknown : A;

// Keep the contextual inference and explicit type arguments of RxJS 7.8.2.
export function pipe(): typeof identity;
export function pipe<A, B>(
  fn1: UnaryFunction<A, B>
): UnaryFunction<A, B>;
export function pipe<A, B, C>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>
): UnaryFunction<A, C>;
export function pipe<A, B, C, D>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>
): UnaryFunction<A, D>;
export function pipe<A, B, C, D, E>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>,
  fn4: UnaryFunction<D, E>
): UnaryFunction<A, E>;
export function pipe<A, B, C, D, E, F>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>,
  fn4: UnaryFunction<D, E>,
  fn5: UnaryFunction<E, F>
): UnaryFunction<A, F>;
export function pipe<A, B, C, D, E, F, G>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>,
  fn4: UnaryFunction<D, E>,
  fn5: UnaryFunction<E, F>,
  fn6: UnaryFunction<F, G>
): UnaryFunction<A, G>;
export function pipe<A, B, C, D, E, F, G, H>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>,
  fn4: UnaryFunction<D, E>,
  fn5: UnaryFunction<E, F>,
  fn6: UnaryFunction<F, G>,
  fn7: UnaryFunction<G, H>
): UnaryFunction<A, H>;
export function pipe<A, B, C, D, E, F, G, H, I>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>,
  fn4: UnaryFunction<D, E>,
  fn5: UnaryFunction<E, F>,
  fn6: UnaryFunction<F, G>,
  fn7: UnaryFunction<G, H>,
  fn8: UnaryFunction<H, I>
): UnaryFunction<A, I>;
export function pipe<A, B, C, D, E, F, G, H, I, J>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>,
  fn4: UnaryFunction<D, E>,
  fn5: UnaryFunction<E, F>,
  fn6: UnaryFunction<F, G>,
  fn7: UnaryFunction<G, H>,
  fn8: UnaryFunction<H, I>,
  fn9: UnaryFunction<I, J>
): UnaryFunction<A, J>;
export function pipe<A, B, C, D, E, F, G, H, I, J, Rest extends readonly Unary[] = readonly Unary[]>(
  fn1: UnaryFunction<A, B>,
  fn2: UnaryFunction<B, C>,
  fn3: UnaryFunction<C, D>,
  fn4: UnaryFunction<D, E>,
  fn5: UnaryFunction<E, F>,
  fn6: UnaryFunction<F, G>,
  fn7: UnaryFunction<G, H>,
  fn8: UnaryFunction<H, I>,
  fn9: UnaryFunction<I, J>,
  ...rest: Rest & CheckedTail<J, Rest>
): UnaryFunction<A, TailResult<J, Rest>>;

/** Compose left-to-right; zero functions return identity, one returns that function. */
export function pipe(...functions: Unary[]): Unary {
  if (functions.length === 0) return identity;
  if (functions.length === 1) return functions[0]!;

  // The overloads check the static relationships. Erase them only at execution.
  return (input: never): unknown =>
    functions.reduce<unknown>((value, fn) => fn(value as never), input);
}
