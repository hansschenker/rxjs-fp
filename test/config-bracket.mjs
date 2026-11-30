/** Sequential test-only bracket: restore config values, property presence and descriptors. */
export const withConfig = async (config, overrides, run) => {
  const original = Object.getOwnPropertyDescriptors(config);
  try {
    Object.assign(config, overrides);
    return await run();
  } finally {
    for (const key of Reflect.ownKeys(config)) {
      if (!Object.hasOwn(original, key)) Reflect.deleteProperty(config, key);
    }
    Object.defineProperties(config, original);
  }
};
