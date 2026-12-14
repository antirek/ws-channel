/**
 * Shared socket owner: one WebSocket for many tab ports.
 * Used by SharedWorker entry and Node multi-tab tests.
 */
import {
  PROTOCOL_VERSION,
  parseFrame,
  serializeFrame,
} from '@mobilon/ws-channel-protocol';
import {
  CLIENT_METRICS_METHOD,
  normalizeClientMetricsOption,
  type ClientMetricsOption,
} from './client-metrics';

export type LevelSnap = {
  transport: string;
  protocol: string;
  service: string;
};

/** Minimal port surface (MessagePort-compatible). */
export interface TabPort {
  postMessage(message: unknown): void;
}

export type SocketLike = {
  readyState: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  onopen: ((ev?: unknown) => void) | null;
  onmessage: ((ev: {data: unknown}) => void) | null;
  onerror: ((ev?: unknown) => void) | null;
  onclose: ((ev?: unknown) => void) | null;
};

export type WebSocketCtor = new (url: string) => SocketLike;

const WS_OPEN = 1;

export interface SharedOwnerOptions {
  url: string;
  channelKey: string;
  token?: string;
  WebSocketImpl: WebSocketCtor;
  /** Delay before reconnect after close (tests can set 20–50) */
  reconnectDelayMs?: number;
  watchdogMultiplier?: number;
  /** If false, do not auto-reconnect after close */
  autoReconnect?: boolean;
  /** Forward tab-count metrics to server when ports change */
  clientMetrics?: ClientMetricsOption;
}

export class SharedSocketOwner {
  readonly channelKey: string;
  readonly url: string;
  private token?: string;
  private readonly WebSocketImpl: WebSocketCtor;
  private readonly reconnectDelayMs: number;
  private readonly watchdogMultiplier: number;
  private readonly autoReconnect: boolean;

  private socket: SocketLike | null = null;
  private ports = new Set<TabPort>();
  /** request id → originating tab (response must not fan-out) */
  private pendingPorts = new Map<number, TabPort>();
  private levels: LevelSnap = {
    transport: 'down',
    protocol: 'down',
    service: 'down',
  };
  private sessionId: string | null = null;
  private generation = 0;
  private watchdog: ReturnType<typeof setTimeout> | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private destroyed = false;
  private clientMetrics: ClientMetricsOption | undefined;
  private nextOwnerRequestId = 10_000;
  private serviceUp = false;
  /** server→client invoke id → first tab result wins */
  private pendingInvokes = new Map<
    number,
    {timer: ReturnType<typeof setTimeout>; settled: boolean}
  >();

  constructor(options: SharedOwnerOptions) {
    this.url = options.url;
    this.channelKey = options.channelKey;
    this.token = options.token;
    this.WebSocketImpl = options.WebSocketImpl;
    this.reconnectDelayMs = options.reconnectDelayMs ?? 500;
    this.watchdogMultiplier = options.watchdogMultiplier ?? 2;
    this.autoReconnect = options.autoReconnect !== false;
    this.clientMetrics = options.clientMetrics;
  }

  getPortCount(): number {
    return this.ports.size;
  }

  getSessionId(): string | null {
    return this.sessionId;
  }

  getLevels(): LevelSnap {
    return {...this.levels};
  }

  getSocketReadyState(): number | null {
    return this.socket?.readyState ?? null;
  }

  /** Force-close current socket (reconnect if ports remain). */
  killSocket(reason = 'kill'): void {
    this.clearWatchdog();
    const sock = this.socket;
    this.socket = null;
    this.generation++;
    this.setLevels({transport: 'down'});
    try {
      sock?.close(4000, reason);
    } catch {
      /* */
    }
    if (!this.destroyed && this.ports.size > 0 && this.autoReconnect) {
      this.scheduleReconnect();
    }
  }

  destroy(): void {
    this.destroyed = true;
    this.clearReconnect();
    this.clearWatchdog();
    this.clearPendingInvokes();
    this.ports.clear();
    this.pendingPorts.clear();
    const sock = this.socket;
    this.socket = null;
    this.generation++;
    try {
      sock?.close(1000, 'destroy');
    } catch {
      /* */
    }
  }

  setToken(token: string | undefined): void {
    this.token = token;
  }

  handlePortMessage(port: TabPort, msg: unknown): void {
    if (!msg || typeof msg !== 'object') return;
    const m = msg as Record<string, unknown>;

    if (m.type === 'init') {
      if (typeof m.token === 'string') this.setToken(m.token);
      if ('clientMetrics' in m) {
        this.clientMetrics = m.clientMetrics as ClientMetricsOption;
      }
      this.attachPort(port);
      this.connect();
      return;
    }

    if (m.type === 'attach') {
      this.attachPort(port);
      return;
    }

    if (m.type === 'get-tab-count') {
      port.postMessage({type: 'tab-count', id: m.id, tabs: this.ports.size});
      return;
    }

    if (m.type === 'request') {
      const id = Number(m.id);
      if (!Number.isFinite(id)) return;
      if (!this.socket || this.socket.readyState !== WS_OPEN) return;
      this.pendingPorts.set(id, port);
      this.socket.send(
        serializeFrame({
          v: PROTOCOL_VERSION,
          type: 'request',
          source: 'client',
          id,
          method: String(m.method),
          params: m.params,
        }),
      );
      return;
    }

    if (m.type === 'invoke-result') {
      this.settleInvokeResult(m);
      return;
    }

    if (m.type === 'detach') {
      this.detachPort(port);
    }
  }

  private settleInvokeResult(m: Record<string, unknown>): void {
    const id = Number(m.id);
    if (!Number.isFinite(id)) return;
    const pending = this.pendingInvokes.get(id);
    if (!pending || pending.settled) return;
    pending.settled = true;
    clearTimeout(pending.timer);
    this.pendingInvokes.delete(id);
    if (!this.socket || this.socket.readyState !== WS_OPEN) return;
    try {
      if (m.ok) {
        this.socket.send(
          serializeFrame({
            v: PROTOCOL_VERSION,
            type: 'response',
            source: 'client',
            id,
            ok: true,
            result: m.result,
          }),
        );
      } else {
        const err = (m.error && typeof m.error === 'object' ?
          m.error :
          {}) as {code?: string; message?: string};
        this.socket.send(
          serializeFrame({
            v: PROTOCOL_VERSION,
            type: 'response',
            source: 'client',
            id,
            ok: false,
            error: {
              code: err.code || 'handler_error',
              message: err.message || 'invoke failed',
            },
          }),
        );
      }
    } catch {
      /* ignore */
    }
  }

  attachPort(port: TabPort): void {
    this.ports.add(port);
    port.postMessage({type: 'ready-bridge'});
    // session before levels so UI paint on ready already has sessionId
    if (this.sessionId) {
      port.postMessage({type: 'session', sessionId: this.sessionId});
    }
    port.postMessage({type: 'levels', levels: {...this.levels}});
    this.maybeReportTabs();
  }

  detachPort(port: TabPort): void {
    this.ports.delete(port);
    for (const [id, p] of this.pendingPorts) {
      if (p === port) this.pendingPorts.delete(id);
    }
    if (this.ports.size === 0) {
      this.clearReconnect();
      this.clearWatchdog();
      const sock = this.socket;
      this.socket = null;
      this.generation++;
      this.serviceUp = false;
      try {
        sock?.close(1000, 'last tab');
      } catch {
        /* */
      }
      this.setLevels({transport: 'down'}, false);
      return;
    }
    this.maybeReportTabs();
  }

  private maybeReportTabs(): void {
    const flags = normalizeClientMetricsOption(this.clientMetrics);
    if (!flags.enabled || !flags.tabs) return;
    if (!this.serviceUp) return;
    if (!this.socket || this.socket.readyState !== WS_OPEN) return;
    const id = this.nextOwnerRequestId++;
    try {
      this.socket.send(
        serializeFrame({
          v: PROTOCOL_VERSION,
          type: 'request',
          source: 'client',
          id,
          method: CLIENT_METRICS_METHOD,
          params: {
            v: 1,
            trigger: 'tabs',
            tabs: this.ports.size,
            sharedMode: 'worker',
            channelKey: this.channelKey,
          },
        }),
      );
    } catch {
      /* ignore */
    }
  }

  private broadcast(msg: unknown): void {
    for (const port of [...this.ports]) {
      try {
        port.postMessage(msg);
      } catch {
        this.ports.delete(port);
      }
    }
  }

  private setLevels(partial: Partial<LevelSnap>, notify = true): void {
    this.levels = {...this.levels, ...partial};
    if (this.levels.transport === 'down') {
      this.levels.protocol = 'down';
      this.levels.service = 'down';
    } else if (this.levels.protocol === 'down') {
      this.levels.service = 'down';
    }
    if (notify) {
      this.broadcast({type: 'levels', levels: {...this.levels}});
    }
  }

  private connect(): void {
    if (this.destroyed) return;
    if (this.socket && this.socket.readyState <= WS_OPEN) return;
    this.clearReconnect();
    const gen = ++this.generation;
    this.setLevels({transport: 'pending', protocol: 'down', service: 'down'});
    const socket = new this.WebSocketImpl(this.url);
    this.socket = socket;

    socket.onopen = () => {
      if (gen !== this.generation || this.destroyed) return;
      this.setLevels({transport: 'up', protocol: 'pending'});
      socket.send(
        serializeFrame({
          v: PROTOCOL_VERSION,
          type: 'hello',
          token: this.token,
          clientInfo: {
            sharedMode: 'worker',
            channelKey: this.channelKey,
          },
        }),
      );
    };

    socket.onmessage = (ev) => {
      if (gen !== this.generation || this.destroyed) return;
      let frame;
      try {
        frame = parseFrame(String(ev.data));
      } catch {
        return;
      }
      if (frame.type === 'welcome') {
        this.sessionId = frame.sessionId;
        this.broadcast({type: 'session', sessionId: frame.sessionId});
        this.armWatchdog(frame.pingIntervalMs * this.watchdogMultiplier);
      } else if (frame.type === 'ping') {
        this.setLevels({protocol: 'up'});
        this.armWatchdog(frame.intervalMs * this.watchdogMultiplier);
        try {
          socket.send(serializeFrame({v: PROTOCOL_VERSION, type: 'pong'}));
        } catch {
          /* */
        }
      } else if (frame.type === 'service.ready') {
        this.setLevels({service: 'up'});
        this.serviceUp = true;
        this.maybeReportTabs();
      } else if (frame.type === 'service.not_ready') {
        this.setLevels({service: 'down'});
        this.serviceUp = false;
      } else if (frame.type === 'event') {
        this.broadcast({
          type: 'event',
          id: frame.id,
          source: frame.source,
          name: frame.name,
          payload: frame.payload,
        });
      } else if (frame.type === 'request' && frame.source === 'server') {
        this.dispatchServerInvoke(frame.id, frame.method, frame.params);
      } else if (frame.type === 'response' && frame.source === 'server') {
        const dest = this.pendingPorts.get(frame.id);
        this.pendingPorts.delete(frame.id);
        const payload = {
          type: 'response',
          id: frame.id,
          ok: frame.ok,
          result: frame.result,
          error: frame.error,
        };
        if (dest && this.ports.has(dest)) {
          try {
            dest.postMessage(payload);
          } catch {
            this.ports.delete(dest);
          }
        }
      }
    };

    socket.onclose = () => {
      if (gen !== this.generation) return;
      this.socket = null;
      this.clearWatchdog();
      this.clearPendingInvokes();
      this.setLevels({transport: 'down'});
      if (
        !this.destroyed &&
        this.ports.size > 0 &&
        this.autoReconnect
      ) {
        this.scheduleReconnect();
      }
    };
  }

  private dispatchServerInvoke(
    id: number,
    method: string,
    params: unknown,
  ): void {
    if (this.ports.size === 0) {
      if (this.socket?.readyState === WS_OPEN) {
        try {
          this.socket.send(
            serializeFrame({
              v: PROTOCOL_VERSION,
              type: 'response',
              source: 'client',
              id,
              ok: false,
              error: {code: 'no_handler', message: 'No tabs attached'},
            }),
          );
        } catch {
          /* */
        }
      }
      return;
    }
    const timer = setTimeout(() => {
      const pending = this.pendingInvokes.get(id);
      if (!pending || pending.settled) return;
      pending.settled = true;
      this.pendingInvokes.delete(id);
      if (this.socket?.readyState === WS_OPEN) {
        try {
          this.socket.send(
            serializeFrame({
              v: PROTOCOL_VERSION,
              type: 'response',
              source: 'client',
              id,
              ok: false,
              error: {code: 'timeout', message: 'Invoke timed out'},
            }),
          );
        } catch {
          /* */
        }
      }
    }, 15_000);
    this.pendingInvokes.set(id, {timer, settled: false});
    this.broadcast({type: 'invoke', id, method, params});
  }

  private clearPendingInvokes(): void {
    for (const [, p] of this.pendingInvokes) clearTimeout(p.timer);
    this.pendingInvokes.clear();
  }

  private scheduleReconnect(): void {
    if (this.reconnectTimer || this.destroyed) return;
    const delay =
      this.reconnectDelayMs + Math.floor(Math.random() * this.reconnectDelayMs);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (!this.destroyed && this.ports.size > 0) this.connect();
    }, delay);
  }

  private clearReconnect(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private armWatchdog(ms: number): void {
    this.clearWatchdog();
    this.watchdog = setTimeout(() => {
      this.setLevels({protocol: 'down'});
      try {
        this.socket?.close(4000, 'watchdog');
      } catch {
        /* */
      }
    }, ms);
  }

  private clearWatchdog(): void {
    if (this.watchdog) {
      clearTimeout(this.watchdog);
      this.watchdog = null;
    }
  }
}

export class SharedOwnerRegistry {
  private owners = new Map<string, SharedSocketOwner>();
  private readonly WebSocketImpl: WebSocketCtor;
  private readonly defaults: Partial<SharedOwnerOptions>;

  constructor(
    WebSocketImpl: WebSocketCtor,
    defaults: Partial<SharedOwnerOptions> = {},
  ) {
    this.WebSocketImpl = WebSocketImpl;
    this.defaults = defaults;
  }

  get(key: string): SharedSocketOwner | undefined {
    return this.owners.get(key);
  }

  /** Create/get owner and deliver a port message (init/attach/…). */
  dispatch(
    key: string,
    port: TabPort,
    msg: Record<string, unknown>,
  ): SharedSocketOwner {
    let owner = this.owners.get(key);
    if (!owner) {
      const url = String(msg.url || '');
      if (!url) throw new Error('init requires url');
      owner = new SharedSocketOwner({
        ...this.defaults,
        url,
        channelKey: key,
        token: typeof msg.token === 'string' ? msg.token : undefined,
        clientMetrics: 'clientMetrics' in msg ?
          (msg.clientMetrics as ClientMetricsOption) :
          this.defaults.clientMetrics,
        WebSocketImpl: this.WebSocketImpl,
      });
      this.owners.set(key, owner);
    }
    owner.handlePortMessage(port, msg);
    if (msg.type === 'detach' && owner.getPortCount() === 0) {
      owner.destroy();
      this.owners.delete(key);
    }
    return owner;
  }

  size(): number {
    return this.owners.size;
  }

  destroyAll(): void {
    for (const o of this.owners.values()) o.destroy();
    this.owners.clear();
  }
}
