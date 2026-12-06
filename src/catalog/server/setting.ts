export type ContextSetting<Context, Value> = Value | ((
  context: Context,
) => Value | Promise<Value>);

export function isSettingResolver<Context, Value>(
  value: unknown,
): value is (context: Context) => Value | Promise<Value> {
  return typeof value === 'function';
}

export function resolveSetting<Context, Value>(
  value: ContextSetting<Context, Value>,
  context: Context,
): Promise<Value>;
export function resolveSetting<Context, Value>(
  value: ContextSetting<Context, Value> | undefined,
  context: Context,
): Promise<Value | undefined>;
export async function resolveSetting<Context, Value>(
  value: ContextSetting<Context, Value> | undefined,
  context: Context,
): Promise<Value | undefined> {
  return isSettingResolver<Context, Value>(value)
    ? await value(context)
    : value;
}
