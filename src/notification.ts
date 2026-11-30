/** Notification data, shared by the protocol, configuration and pure policies. */
export type NextNotification<T> = { kind: 'N'; value: T };
export type ErrorNotification = { kind: 'E'; error: unknown };
export type CompleteNotification = { kind: 'C' };
export type ObservableNotification<T> = NextNotification<T> | ErrorNotification | CompleteNotification;
export type Notification<T> = ObservableNotification<T>;

// The runtime shape also preserves the three 7.8.2 notification fields.
export const nextNotification = <T>(value: T) => ({ kind: 'N' as const, value, error: undefined });
export const errorNotification = (error: unknown) => ({ kind: 'E' as const, value: undefined, error });
export const COMPLETE_NOTIFICATION = { kind: 'C' as const, value: undefined, error: undefined };
