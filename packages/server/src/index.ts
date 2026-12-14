import http from 'node:http';
import {randomUUID} from 'node:crypto';
import {WebSocketServer, WebSocket} from 'ws';
import {
  PROTOCOL_VERSION,
  Frame,
  FrameIdAllocator,
  TimeoutError,
  parseFrame,
  serializeFrame,
} from '@mobilon/ws-channel-protocol';

export interface AuthenticateResult {
  ok: boolean;
  subject?: string;
  reason?: string;
}

export interface WsChannelServerOptions {
  path?: string;
  pingIntervalMs?: number;
  /** Missed ping intervals before idle close */
  idleMissedPings?: number;
  maxConnections?: number;
  acceptRatePerSec?: number;
  authenticate?: (token: string | undefined, hello: Frame) =>
    | AuthenticateResult
    | Promise<AuthenticateResult>;
  /** Called after welcome (auth ok); use to register sessions / rooms */
  onConnection?: (ctx: ConnectionContext) => void | Promise<void>;
  onDisconnect?: (ctx: ConnectionContext) => void | Promise<void>;
  onRequest?: (
    method: string,
    params: unknown,
    ctx: ConnectionContext,
  ) => unknown | Promise<unknown>;
  /** Browser client.metrics reports (optional observability) */
  onClientMetrics?: (
    report: ClientMetricsReport,
    ctx: ConnectionContext,
  ) => void | Promise<void>;
  /** When true (default), send service.ready after welcome+first ping cycle */
  autoServiceReady?: boolean;
  onMetrics?: (m: ServerMetrics) => void;
}

/** Payload from browser `request('client.metrics', …)`. */
export interface ClientMetricsReport {
  subject?: string;
  sessionId: string;
  v?: number;
  ttfrMs?: number;
  tabs?: number;
  sharedMode?: string;
  channelKey?: string;
  trigger?: string;
  updatedAt: number;
}

export interface ConnectionContext {
  sessionId: string;
  subject?: string;
  sendEvent: (name: string, payload?: unknown) => void;
  /** Server→client invoke (awaits client response). */
  request: (method: string, params?: unknown, timeoutMs?: number) => Promise<unknown>;
  setServiceReady: (ready: boolean, reason?: string) => void;
  setFrozen: (frozen: boolean) => void;
  close: (code?: number, reason?: string) => void;
}

export interface ServerMetrics {
  connections_current: number;
  accepts: number;
  closes: number;
  force_reconnects: number;
  zombie_closes: number;
  rejects: number;
  /** Count of client.metrics reports received */
  client_reports: number;
}

export interface AttachedServer {
  close(): void;
  metrics: ServerMetrics;
  getConnectionCount(): number;
  /** Latest client.metrics snapshot per session (cleared on disconnect) */
  getClientMetrics(): ClientMetricsReport[];
}

type PendingInvoke = {
  resolve: (value: unknown) => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout>;
};

interface ConnState {
  sessionId: string;
  subject?: string;
  lastActivity: number;
  serviceReady: boolean;
  missedPings: number;
  /** When true, skip outbound pings (demo freeze) */
  frozen: boolean;
  ids: FrameIdAllocator;
  pendingInvokes: Map<number, PendingInvoke>;
}

export function attach(
  server: http.Server,
  options: WsChannelServerOptions = {},
): AttachedServer {
  const path = options.path || '/ws-channel';
  const pingIntervalMs = options.pingIntervalMs ?? 1000;
  const idleMissed = options.idleMissedPings ?? 3;
  const maxConnections = options.maxConnections ?? 10_000;
  const acceptRate = options.acceptRatePerSec ?? 200;
  const autoServiceReady = options.autoServiceReady !== false;

  const metrics: ServerMetrics = {
    connections_current: 0,
    accepts: 0,
    closes: 0,
    force_reconnects: 0,
    zombie_closes: 0,
    rejects: 0,
    client_reports: 0,
  };

  const wss = new WebSocketServer({noServer: true});
  const conns = new Map<WebSocket, ConnState>();
  const clientMetricsBySession = new Map<string, ClientMetricsReport>();
  let acceptsWindow = 0;
  let acceptsWindowStart = Date.now();

  const emitMetrics = () => options.onMetrics?.(metrics);

  const CLIENT_METRICS_METHOD = 'client.metrics';

  function ingestClientMetrics(
    params: unknown,
    ctx: ConnectionContext,
  ): {ok: true} {
    const p = (params && typeof params === 'object' ? params : {}) as Record<
      string,
      unknown
    >;
    const prev = clientMetricsBySession.get(ctx.sessionId);
    const report: ClientMetricsReport = {
      subject: ctx.subject,
      sessionId: ctx.sessionId,
      v: typeof p.v === 'number' ? p.v : 1,
      ttfrMs: typeof p.ttfrMs === 'number' ? p.ttfrMs : prev?.ttfrMs,
      tabs: typeof p.tabs === 'number' ? p.tabs : prev?.tabs,
      sharedMode:
        typeof p.sharedMode === 'string' ? p.sharedMode : prev?.sharedMode,
      channelKey:
        typeof p.channelKey === 'string' ? p.channelKey : prev?.channelKey,
      trigger: typeof p.trigger === 'string' ? p.trigger : prev?.trigger,
      updatedAt: Date.now(),
    };
    clientMetricsBySession.set(ctx.sessionId, report);
    metrics.client_reports++;
    emitMetrics();
    void options.onClientMetrics?.(report, ctx);
    return {ok: true};
  }

  server.on('upgrade', (req, socket, head) => {
    const url = new URL(req.url || '/', 'http://localhost');
    if (url.pathname !== path) {
      return;
    }

    const now = Date.now();
    if (now - acceptsWindowStart >= 1000) {
      acceptsWindow = 0;
      acceptsWindowStart = now;
    }
    if (acceptsWindow >= acceptRate) {
      metrics.rejects++;
      emitMetrics();
      socket.write('HTTP/1.1 503 Service Unavailable\r\n\r\n');
      socket.destroy();
      return;
    }
    if (conns.size >= maxConnections) {
      metrics.rejects++;
      emitMetrics();
      socket.write('HTTP/1.1 503 Service Unavailable\r\n\r\n');
      socket.destroy();
      return;
    }
    acceptsWindow++;

    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit('connection', ws, req);
    });
  });

  wss.on('connection', (ws) => {
    const sessionId = randomUUID();
    const state: ConnState = {
      sessionId,
      lastActivity: Date.now(),
      serviceReady: false,
      missedPings: 0,
      frozen: false,
      ids: new FrameIdAllocator(),
      pendingInvokes: new Map(),
    };
    conns.set(ws, state);
    metrics.connections_current = conns.size;
    metrics.accepts++;
    emitMetrics();

    const rejectPendingInvokes = (err: Error) => {
      for (const [, p] of state.pendingInvokes) {
        clearTimeout(p.timer);
        p.reject(err);
      }
      state.pendingInvokes.clear();
    };

    const ctx: ConnectionContext = {
      sessionId,
      get subject() {
        return state.subject;
      },
      sendEvent(name, payload) {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(
            serializeFrame({
              v: PROTOCOL_VERSION,
              type: 'event',
              source: 'server',
              id: state.ids.alloc(),
              name,
              payload,
            }),
          );
        }
      },
      request(method, params, timeoutMs = 15_000) {
        if (ws.readyState !== WebSocket.OPEN) {
          return Promise.reject(new Error('Connection not open'));
        }
        const id = state.ids.alloc();
        return new Promise((resolve, reject) => {
          const timer = setTimeout(() => {
            state.pendingInvokes.delete(id);
            reject(new TimeoutError(`Server request ${method} (#${id}) timed out`));
          }, timeoutMs);
          state.pendingInvokes.set(id, {resolve, reject, timer});
          try {
            ws.send(
              serializeFrame({
                v: PROTOCOL_VERSION,
                type: 'request',
                source: 'server',
                id,
                method,
                params,
              }),
            );
          } catch (err) {
            clearTimeout(timer);
            state.pendingInvokes.delete(id);
            reject(err instanceof Error ? err : new Error(String(err)));
          }
        });
      },
      setServiceReady(ready, reason) {
        state.serviceReady = ready;
        if (ws.readyState !== WebSocket.OPEN) return;
        if (ready) {
          ws.send(
            serializeFrame({v: PROTOCOL_VERSION, type: 'service.ready'}),
          );
        } else {
          ws.send(
            serializeFrame({
              v: PROTOCOL_VERSION,
              type: 'service.not_ready',
              reason,
            }),
          );
        }
      },
      setFrozen(frozen) {
        state.frozen = frozen;
        if (!frozen) state.missedPings = 0;
      },
      close(code = 4000, reason = 'server close') {
        try {
          ws.close(code, reason);
        } catch {
          /* */
        }
      },
    };

    ws.on('message', async (data) => {
      state.lastActivity = Date.now();
      let frame: Frame;
      try {
        frame = parseFrame(String(data));
      } catch {
        ws.close(4001, 'invalid frame');
        return;
      }

      if (frame.type === 'hello') {
        const auth = options.authenticate ?
          await options.authenticate(frame.token, frame) :
          {ok: true, subject: 'anonymous'};
        if (!auth.ok) {
          ws.close(4401, auth.reason || 'unauthorized');
          return;
        }
        state.subject = auth.subject;
        ws.send(
          serializeFrame({
            v: PROTOCOL_VERSION,
            type: 'welcome',
            sessionId,
            pingIntervalMs,
            serverTime: Date.now(),
          }),
        );
        // First ping immediately so protocol can go up
        ws.send(
          serializeFrame({
            v: PROTOCOL_VERSION,
            type: 'ping',
            intervalMs: pingIntervalMs,
          }),
        );
        try {
          await options.onConnection?.(ctx);
        } catch (err) {
          console.warn('[ws-channel] onConnection error', err);
        }
        if (autoServiceReady) {
          setTimeout(() => ctx.setServiceReady(true), 10);
        }
        return;
      }

      if (frame.type === 'pong') {
        state.missedPings = 0;
        return;
      }

      if (frame.type === 'response' && frame.source === 'client') {
        const pending = state.pendingInvokes.get(frame.id);
        if (!pending) return;
        state.pendingInvokes.delete(frame.id);
        clearTimeout(pending.timer);
        if (frame.ok) pending.resolve(frame.result);
        else {
          const err = new Error(frame.error?.message || 'Request failed');
          (err as Error & {code?: string}).code =
            frame.error?.code || 'request_failed';
          pending.reject(err);
        }
        return;
      }

      // Client→server RPC (legacy frames without source normalize to client)
      if (frame.type === 'request' && frame.source === 'client') {
        try {
          let result: unknown;
          if (frame.method === CLIENT_METRICS_METHOD) {
            result = ingestClientMetrics(frame.params, ctx);
          } else if (options.onRequest) {
            result = await options.onRequest(frame.method, frame.params, ctx);
          } else {
            result = {echo: frame.params};
          }
          ws.send(
            serializeFrame({
              v: PROTOCOL_VERSION,
              type: 'response',
              source: 'server',
              id: frame.id,
              ok: true,
              result,
            }),
          );
        } catch (err) {
          ws.send(
            serializeFrame({
              v: PROTOCOL_VERSION,
              type: 'response',
              source: 'server',
              id: frame.id,
              ok: false,
              error: {
                code: 'handler_error',
                message: err instanceof Error ? err.message : String(err),
              },
            }),
          );
        }
      }
    });

    ws.on('close', () => {
      rejectPendingInvokes(new Error('Connection closed'));
      conns.delete(ws);
      clientMetricsBySession.delete(sessionId);
      metrics.connections_current = conns.size;
      metrics.closes++;
      emitMetrics();
      try {
        void options.onDisconnect?.(ctx);
      } catch {
        /* */
      }
    });
  });

  const pingTimer = setInterval(() => {
    for (const [ws, state] of conns) {
      if (ws.readyState !== WebSocket.OPEN) continue;
      if (state.frozen) {
        // Demo freeze: no pings → client watchdog fires
        continue;
      }
      state.missedPings++;
      if (state.missedPings > idleMissed) {
        metrics.zombie_closes++;
        emitMetrics();
        ws.close(4002, 'idle');
        continue;
      }
      try {
        ws.send(
          serializeFrame({
            v: PROTOCOL_VERSION,
            type: 'ping',
            intervalMs: pingIntervalMs,
          }),
        );
      } catch {
        /* ignore */
      }
    }
  }, pingIntervalMs);

  return {
    metrics,
    getConnectionCount: () => conns.size,
    getClientMetrics: () => [...clientMetricsBySession.values()],
    close() {
      clearInterval(pingTimer);
      for (const ws of conns.keys()) {
        try {
          ws.close(1001, 'server closing');
        } catch {
          /* */
        }
      }
      wss.close();
    },
  };
}

export {PROTOCOL_VERSION};
