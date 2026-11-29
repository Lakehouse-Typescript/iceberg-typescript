export function evalArgs(script, ...args) {
  return process.versions.deno
    ? ['eval', '--no-lock', '--node-modules-dir=manual', script, ...args]
    : ['--input-type=module', '--eval', script, ...args];
}

export function mockMethod(t, object, key, replacement) {
  const original = Object.getOwnPropertyDescriptor(object, key);
  Object.defineProperty(object, key, {
    ...original,
    value: replacement,
    configurable: true,
  });
  t.after(() => {
    if (original) {
      Object.defineProperty(object, key, original);
    } else {
      delete object[key];
    }
  });
}
