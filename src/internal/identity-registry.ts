/**
 * A private runtime capability. Identity is needed for resource ownership and
 * prepared-subscriber/compatibility recognition, not for pure operator policy.
 * The table is never attached to public objects, and never invokes proxy traps.
 */
export const createIdentityRegistry = <S>() => {
  const entries = new WeakMap<object, S>();
  return {
    register: (handle: object, state: S): void => { entries.set(handle, state); },
    lookup: (handle: unknown): S | undefined =>
      handle !== null && (typeof handle === 'object' || typeof handle === 'function')
        ? entries.get(handle) : undefined
  } as const;
};
