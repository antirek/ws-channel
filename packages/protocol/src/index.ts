export const PROTOCOL_VERSION = 1 as const;

export type LevelState = 'down' | 'pending' | 'up';

export interface Levels {
  transport: LevelState;
  protocol: LevelState;
  service: LevelState;
}

export function isReady(levels: Levels): boolean {
  return (
    levels.transport === 'up' &&
    levels.protocol === 'up' &&
    levels.service === 'up'
  );
}

/** Who sent an app-level frame (request / response / event). */
export type FrameSource = 'client' | 'server';

export function peerSource(source: FrameSource): FrameSource {
  return source === 'client' ? 'server' : 'client';
}

/** Monotonic id allocator for one side (`source`). */
export class FrameIdAllocator {
  private next: number;

  constructor(start = 1) {
    this.next = start;
  }

  alloc(): number {
    return this.next++;
  }
}

export type FrameType =
  | 'hello'
  | 'welcome'
  | 'ping'
  | 'pong'
  | 'request'
  | 'response'
  | 'event'
  | 'service.ready'
  | 'service.not_ready';

export interface BaseFrame {
  v: typeof PROTOCOL_VERSION;
  type: FrameType;
}

export interface HelloFrame extends BaseFrame {
  type: 'hello';
  token?: string;
  clientInfo?: Record<string, unknown>;
}

export interface WelcomeFrame extends BaseFrame {
  type: 'welcome';
  sessionId: string;
  pingIntervalMs: number;
  serverTime: number;
}

export interface PingFrame extends BaseFrame {
  type: 'ping';
  intervalMs: number;
}

export interface PongFrame extends BaseFrame {
  type: 'pong';
}

export interface RequestFrame extends BaseFrame {
  type: 'request';
  source: FrameSource;
  id: number;
  method: string;
  params?: unknown;
}

export interface ResponseFrame extends BaseFrame {
  type: 'response';
  source: FrameSource;
  id: number;
  ok: boolean;
  result?: unknown;
  error?: {code: string; message: string; data?: unknown};
}

export interface EventFrame extends BaseFrame {
  type: 'event';
  source: FrameSource;
  id: number;
  name: string;
  payload?: unknown;
}

export interface ServiceReadyFrame extends BaseFrame {
  type: 'service.ready';
}

export interface ServiceNotReadyFrame extends BaseFrame {
  type: 'service.not_ready';
  reason?: string;
}

export type AppFrame = RequestFrame | ResponseFrame | EventFrame;

export type Frame =
  | HelloFrame
  | WelcomeFrame
  | PingFrame
  | PongFrame
  | RequestFrame
  | ResponseFrame
  | EventFrame
  | ServiceReadyFrame
  | ServiceNotReadyFrame;

export function isAppFrameType(
  type: string,
): type is 'request' | 'response' | 'event' {
  return type === 'request' || type === 'response' || type === 'event';
}

export function serializeFrame(frame: Frame): string {
  return JSON.stringify(frame);
}

/**
 * Parse + normalize app frames.
 * Legacy (pre-D12) frames without `source` / `event.id` are accepted with defaults:
 * - request → source client
 * - response / event → source server
 * - missing event.id → 0
 */
export function parseFrame(raw: string): Frame {
  let data: unknown;
  try {
    data = JSON.parse(raw);
  } catch {
    throw new ProtocolError('invalid_json', 'Frame is not valid JSON');
  }
  if (!data || typeof data !== 'object') {
    throw new ProtocolError('invalid_frame', 'Frame must be an object');
  }
  const obj = data as Record<string, unknown>;
  if (obj.v !== PROTOCOL_VERSION) {
    throw new ProtocolError(
      'unsupported_version',
      `Unsupported protocol v=${String(obj.v)}`,
    );
  }
  if (typeof obj.type !== 'string') {
    throw new ProtocolError('invalid_frame', 'Missing frame type');
  }

  if (isAppFrameType(obj.type)) {
    return normalizeAppFrame(obj);
  }

  return obj as unknown as Frame;
}

function normalizeAppFrame(obj: Record<string, unknown>): AppFrame {
  const type = obj.type as 'request' | 'response' | 'event';
  let source: FrameSource;
  if (obj.source === 'client' || obj.source === 'server') {
    source = obj.source;
  } else if (obj.source !== undefined) {
    throw new ProtocolError('invalid_frame', `Invalid source=${String(obj.source)}`);
  } else {
    // Legacy defaults by historical direction
    source = type === 'request' ? 'client' : 'server';
  }

  if (typeof obj.id !== 'number' || !Number.isFinite(obj.id)) {
    if (type === 'event' && obj.id === undefined) {
      // Legacy events had no id
      return {
        v: PROTOCOL_VERSION,
        type: 'event',
        source,
        id: 0,
        name: String(obj.name ?? ''),
        payload: obj.payload,
      };
    }
    throw new ProtocolError('invalid_frame', 'App frame requires numeric id');
  }

  if (type === 'request') {
    if (typeof obj.method !== 'string') {
      throw new ProtocolError('invalid_frame', 'request.method required');
    }
    return {
      v: PROTOCOL_VERSION,
      type: 'request',
      source,
      id: obj.id,
      method: obj.method,
      params: obj.params,
    };
  }

  if (type === 'response') {
    if (typeof obj.ok !== 'boolean') {
      throw new ProtocolError('invalid_frame', 'response.ok required');
    }
    return {
      v: PROTOCOL_VERSION,
      type: 'response',
      source,
      id: obj.id,
      ok: obj.ok,
      result: obj.result,
      error: obj.error as ResponseFrame['error'],
    };
  }

  if (typeof obj.name !== 'string') {
    throw new ProtocolError('invalid_frame', 'event.name required');
  }
  return {
    v: PROTOCOL_VERSION,
    type: 'event',
    source,
    id: obj.id,
    name: obj.name,
    payload: obj.payload,
  };
}

export class ProtocolError extends Error {
  readonly code: string;
  readonly data?: unknown;

  constructor(code: string, message: string, data?: unknown) {
    super(message);
    this.name = 'ProtocolError';
    this.code = code;
    this.data = data;
  }
}

export class NotReadyError extends Error {
  readonly code = 'not_ready';

  constructor(message = 'Channel is not ready') {
    super(message);
    this.name = 'NotReadyError';
  }
}

export class TimeoutError extends Error {
  readonly code = 'timeout';

  constructor(message = 'Request timed out') {
    super(message);
    this.name = 'TimeoutError';
  }
}

export class ConnectionClosedError extends Error {
  readonly code = 'connection_closed';

  constructor(message = 'Connection closed') {
    super(message);
    this.name = 'ConnectionClosedError';
  }
}

/** Full jitter delay: random in [0, min(cap, base * 2^attempt)] */
export function fullJitterDelayMs(
  attempt: number,
  baseMs = 500,
  capMs = 30_000,
): number {
  const exp = Math.min(capMs, baseMs * 2 ** Math.max(0, attempt));
  return Math.floor(Math.random() * (exp + 1));
}
