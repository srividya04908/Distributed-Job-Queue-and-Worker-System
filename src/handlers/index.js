import { builtinHandlers } from './builtinHandlers.js';

export function createHandlerRegistry(customHandlers = {}) {
  const registry = new Map(Object.entries({ ...builtinHandlers, ...customHandlers }));

  return {
    has(name) {
      return registry.has(name);
    },
    get(name) {
      return registry.get(name) ?? null;
    },
    list() {
      return [...registry.entries()].map(([name, def]) => ({
        type: name,
        description: def.description ?? '',
      }));
    },
  };
}
