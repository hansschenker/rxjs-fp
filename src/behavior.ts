import type { Notification } from './notification.js';

/** A state transition and its ordered action policy, without runtime effects. */
export type Transition<S, C> = readonly [state: S, commands: readonly C[]];
export type Step<S, E, C> = (state: S, event: E) => Transition<S, C>;
export type OperatorEvent<T> = Notification<T> | { readonly kind: 'afterNext' };
export type OperatorCommand<I, O> =
  | Notification<O>
  | { readonly kind: 'project'; readonly value: I; readonly index: number }
  | { readonly kind: 'continue'; readonly event: OperatorEvent<I> };
export type OperatorStep<S, I, O> = Step<S, OperatorEvent<I>, OperatorCommand<I, O>>;

const noCommands: readonly never[] = Object.freeze([]);
const completeCommands = Object.freeze([Object.freeze({ kind: 'C' as const })]);
const afterNext = Object.freeze({ kind: 'afterNext' as const });
const checkLimit = Object.freeze({ kind: 'continue' as const, event: afterNext });

/** Map decides which projection to request; it never executes the user function. */
export const mapStep = <T, R>(index: number, event: OperatorEvent<T>): Transition<number, OperatorCommand<T, R>> => {
  switch (event.kind) {
    case 'N': return [index + 1, [{ kind: 'project', value: event.value, index }]];
    case 'E': return [index, [event]];
    case 'C': return [index, completeCommands];
    case 'afterNext': return [index, noCommands];
  }
};

/** The nonpositive-count no-connection policy is decided before this step is installed. */
export const takeStep = (count: number) =>
  <T>(seen: number, event: OperatorEvent<T>): Transition<number, OperatorCommand<T, T>> => {
    switch (event.kind) {
      case 'N': {
        const nextSeen = seen + 1;
        return [nextSeen, nextSeen <= count ? [event, checkLimit] : noCommands];
      }
      case 'afterNext': return [seen, count <= seen ? completeCommands : noCommands];
      case 'E': return [seen, [event]];
      case 'C': return [seen, completeCommands];
    }
  };
