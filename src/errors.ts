/**
 * Structured errors shared by the store, broker wire protocol and client.
 */
export type BusErrorCode =
  | 'INVALID_REQUEST'
  | 'INVALID_PARAMS'
  | 'UNKNOWN_OP'
  | 'SUBSCRIPTION_NOT_FOUND'
  | 'LEASE_NOT_FOUND'
  | 'LEASE_EXPIRED'
  | 'LEASE_TOKEN_MISMATCH'
  | 'LEASE_SEQ_MISMATCH'
  | 'BODY_TOO_LARGE'
  | 'DATA_DIR_LOCKED'
  | 'SOCKET_IN_USE'
  | 'ENDPOINT_FAILED'
  | 'CONFLICT'
  | 'CLIENT_CLOSED'
  | 'REQUEST_TIMEOUT'
  | 'INTERNAL';

export class BusError extends Error {
  readonly code: BusErrorCode;

  constructor(code: BusErrorCode, message: string) {
    super(message);
    this.name = 'BusError';
    this.code = code;
  }

  toJSON(): { code: BusErrorCode; message: string } {
    return { code: this.code, message: this.message };
  }
}

export function isBusError(value: unknown): value is BusError {
  return value instanceof BusError;
}

export function errorMessage(value: unknown): string {
  if (value instanceof Error) return value.message;
  return String(value);
}
