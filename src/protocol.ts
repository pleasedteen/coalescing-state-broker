import { BusError } from './errors';

export const OPS = [
  'hello',
  'publish',
  'subscribe',
  'unsubscribe',
  'lease',
  'ack',
  'release',
  'stats',
  'reclaim',
  'progress',
  'subscriptions',
  'ping',
] as const;

export type Op = (typeof OPS)[number];

/** One request/response frame: newline-delimited JSON over a socket. */
export interface RequestFrame {
  id: number;
  op: Op;
  params?: unknown;
}

export interface ResponseFrame {
  id: number;
  ok: true;
  result: unknown;
}

export interface ErrorFrame {
  id: number;
  ok: false;
  error: { code: string; message: string };
}

export type AnyResponse = ResponseFrame | ErrorFrame;

export function parseResponse(line: string): AnyResponse {
  let value: unknown;
  try {
    value = JSON.parse(line);
  } catch {
    throw new BusError('INVALID_REQUEST', 'server sent malformed JSON');
  }
  if (typeof value !== 'object' || value === null) {
    throw new BusError('INVALID_REQUEST', 'server sent a non-object frame');
  }
  const frame = value as Record<string, unknown>;
  if (typeof frame.id !== 'number' || typeof frame.ok !== 'boolean') {
    throw new BusError('INVALID_REQUEST', 'server sent a frame without id/ok');
  }
  if (frame.ok === true) {
    return { id: frame.id, ok: true, result: frame.result };
  }
  const err = frame.error as Record<string, unknown> | undefined;
  return {
    id: frame.id,
    ok: false,
    error: {
      code: typeof err?.code === 'string' ? err.code : 'INTERNAL',
      message: typeof err?.message === 'string' ? err.message : 'unknown server error',
    },
  };
}
