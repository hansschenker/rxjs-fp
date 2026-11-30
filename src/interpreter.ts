import type { OperatorEvent, OperatorStep } from './behavior.js';

export type InterpreterEffects<I, O> = Readonly<{
  next: (value: O) => void;
  error: (error: unknown) => void;
  complete: () => void;
  project?: (value: I, index: number) => O;
}>;

/**
 * A per-subscription synchronous interpreter. Commit state before executing commands.
 * Continuations read the latest state after reentrant calls, rather than a stale snapshot.
 * Exceptions are intentionally handled by the caller's protocol boundary, not here.
 */
export const createInterpreter = <S, I, O>(
  initial: S,
  step: OperatorStep<S, I, O>,
  effects: InterpreterEffects<I, O>
) => {
  let state = initial;
  const dispatch = (event: OperatorEvent<I>): void => {
    const [nextState, commands] = step(state, event);
    state = nextState;
    for (const command of commands) {
      switch (command.kind) {
        case 'N': effects.next(command.value); break;
        case 'E': effects.error(command.error); break;
        case 'C': effects.complete(); break;
        case 'project':
          if (!effects.project) throw new Error('Missing projection effect');
          effects.next(effects.project(command.value, command.index));
          break;
        case 'continue':
          dispatch(command.event);
          break;
      }
    }
  };
  return { dispatch, readState: () => state };
};
