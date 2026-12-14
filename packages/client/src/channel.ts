import {
  ConnectionClosedError,
  EventFrame,
  Frame,
  FrameSource,
  Levels,
  NotReadyError,
  PROTOCOL_VERSION,
  TimeoutError,
  fullJitterDelayMs,
  parseFrame,
  serializeFrame,
} from '@mobilon/ws-channel-protocol';
import {
  CLIENT_METRICS_METHOD,
  ClientMetricsOption,
  ClientMetricsPayload,
  normalizeClientMetricsOption,
} from './client-metrics';
import {LevelController} from './levels';
import {WS_OPEN, SocketLike, bindSocket, createSocket} from './ws-impl';

export type TransportMode = 'direct' | 'shared';
export type {ClientMetricsOption, ClientMetricsPayload, ClientMetricsFlags} from './client-metrics';

export interface WsChannelOptions {
  url: string;
  getToken?: () => string | Promise<string>;
  /** browser default shared; Node/tests use direct */
  transport?: TransportMode;
  sharedWorkerUrl?: string;
  channelKey?: string;
  requestTimeoutMs?: number;
  /** After welcome, optional app handshake; resolve => service up */
  serviceHandshake?: (ch: WsChannel) => Promise<void>;
  /** If true (default), server service.ready also marks service up */
  acceptServerServiceReady?: boolean;
  pingWatchdogMultiplier?: number;
  reconnectBaseMs?: number;
  reconnectCapMs?: number;
  /** Stable ready ms before resetting backoff */
  stableReadyMs?: number;
  /**
   * Report browser metrics to server via `request('client.metrics')`.
   * Off by default. `true` → ttfr + tabs; or pick fields explicitly.
   */
  clientMetrics?: ClientMetricsOption;
  /** Handle server→client invoke (`request` with source=server). */
  onRequest?: (
    method: string,
    params: unknown,
  ) => unknown | Promise<unknown>;
  WebSocketImpl?: new (url: string) => SocketLike;
}

export type ChannelEvent = {
  name: string;
  payload?: unknown;
  id: number;
  source: FrameSource;
};

type HandlerMap = {
  levels: (levels: Levels, ready: boolean) => void;
  ready: () => void;
  not_ready: () => void;
  event: (ev: ChannelEvent) => void;
  error: (err: Error) => void;
};

type Pending = {
  resolve: (value: unknown) => void;
  reject: (err: Error) => void;
  timer: ReturnType<typeof setTimeout>;
};

export class WsChannel {
  readonly options: Required<
    Pick<
      WsChannelOptions,
      | 'requestTimeoutMs'
      | 'pingWatchdogMultiplier'
      | 'reconnectBaseMs'
      | 'reconnectCapMs'
      | 'stableReadyMs'
      | 'acceptServerServiceReady'
    >
  > &
    WsChannelOptions;

  private levels = new LevelController();
  private handlers: {[K in keyof HandlerMap]: Set<HandlerMap[K]>} = {
    levels: new Set(),
    ready: new Set(),
    not_ready: new Set(),
    event: new Set(),
    error: new Set(),
  };

  private socket: SocketLike | null = null;
  private socketGeneration = 0;
  private currentGeneration = 0;
  private nextRequestId = 1;
  private pending = new Map<number, Pending>();
  private started = false;
  private stopped = false;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private watchdogTimer: ReturnType<typeof setTimeout> | null = null;
  private stableTimer: ReturnType<typeof setTimeout> | null = null;
  private sessionId: string | null = null;
  private sharedMode: 'direct' | 'worker' | 'leader' = 'direct';
  private wasReady = false;
  private startAtMs: number | null = null;
  private metricsReportedReady = false;
  private sharedPort: MessagePort | null = null;

  constructor(options: WsChannelOptions) {
    this.options = {
      requestTimeoutMs: 15_000,
      pingWatchdogMultiplier: 2,
      reconnectBaseMs: 500,
      reconnectCapMs: 30_000,
      stableReadyMs: 5_000,
      acceptServerServiceReady: true,
      ...options,
    };

    this.levels.onChange((snap, ready) => {
      for (const fn of this.handlers.levels) fn(snap, ready);
      if (ready && !this.wasReady) {
        this.wasReady = true;
        for (const fn of this.handlers.ready) fn();
        this.armStableReady();
        void this.reportClientMetricsOnReady();
      } else if (!ready && this.wasReady) {
        this.wasReady = false;
        this.metricsReportedReady = false;
        for (const fn of this.handlers.not_ready) fn();
        if (this.stableTimer) {
          clearTimeout(this.stableTimer);
          this.stableTimer = null;
        }
      }
    });
  }

  get isReady(): boolean {
    return this.levels.ready;
  }

  getLevels(): Levels {
    return this.levels.getSnapshot();
  }

  getSharedMode(): string {
    return this.sharedMode;
  }

  getSessionId(): string | null {
    return this.sessionId;
  }

  on<K extends keyof HandlerMap>(event: K, fn: HandlerMap[K]): () => void {
    this.handlers[event].add(fn as any);
    return () => this.handlers[event].delete(fn as any);
  }

  async start(): Promise<void> {
    this.stopped = false;
    this.started = true;
    this.startAtMs = Date.now();
    this.metricsReportedReady = false;
    const mode = this.resolveTransport();
    if (mode === 'shared') {
      const ok = await this.tryStartShared();
      if (ok) return;
    }
    this.sharedMode = 'direct';
    this.connectDirect();
  }

  /** Manually push client metrics (respects `clientMetrics` flags). */
  async reportClientMetrics(
    trigger: ClientMetricsPayload['trigger'] = 'manual',
  ): Promise<unknown> {
    const flags = normalizeClientMetricsOption(this.options.clientMetrics);
    if (!flags.enabled) return null;
    if (!this.isReady) throw new NotReadyError();
    const payload = await this.buildClientMetricsPayload(flags, trigger);
    return this.request(CLIENT_METRICS_METHOD, payload);
  }

  stop(): void {
    this.stopped = true;
    this.started = false;
    this.clearReconnect();
    this.clearWatchdog();
    this.rejectAllPending(new ConnectionClosedError('Channel stopped'));
    const sock = this.socket;
    this.socket = null;
    this.currentGeneration++;
    this.levels.set({transport: 'down'});
    try {
      sock?.close(1000, 'stop');
    } catch {
      /* ignore */
    }
  }

  async request(method: string, params?: unknown): Promise<unknown> {
    if (!this.isReady) {
      throw new NotReadyError();
    }
    const sock = this.socket;
    if (!sock || sock.readyState !== WS_OPEN) {
      throw new NotReadyError('Transport not open');
    }
    const id = this.nextRequestId++;
    const frame = {
      v: PROTOCOL_VERSION,
      type: 'request' as const,
      source: 'client' as const,
      id,
      method,
      params,
    };
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new TimeoutError(`Request ${method} (#${id}) timed out`));
      }, this.options.requestTimeoutMs);
      this.pending.set(id, {resolve, reject, timer});
      try {
        sock.send(serializeFrame(frame));
      } catch (err) {
        clearTimeout(timer);
        this.pending.delete(id);
        reject(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  /** Mark service up (after custom handshake) */
  markServiceReady(): void {
    if (this.levels.getSnapshot().transport === 'up' &&
        this.levels.getSnapshot().protocol === 'up') {
      this.levels.setOne('service', 'up');
    }
  }

  markServiceNotReady(): void {
    this.levels.setOne('service', 'down');
  }

  forceReconnect(reason = 'force'): void {
    this.clearWatchdog();
    const sock = this.socket;
    this.socket = null;
    this.currentGeneration++;
    this.levels.set({transport: 'down'});
    this.rejectAllPending(new ConnectionClosedError(`forceReconnect: ${reason}`));
    try {
      sock?.close(4000, reason);
    } catch {
      /* ignore */
    }
    if (!this.stopped && this.started) {
      this.scheduleReconnect();
    }
  }

  private resolveTransport(): TransportMode {
    if (this.options.transport) return this.options.transport;
    if (typeof window !== 'undefined' && typeof SharedWorker !== 'undefined') {
      return 'shared';
    }
    return 'direct';
  }

  private async tryStartShared(): Promise<boolean> {
    if (typeof SharedWorker === 'undefined') {
      return this.tryLeaderFallback();
    }
    const workerUrl = this.options.sharedWorkerUrl;
    if (!workerUrl) {
      // Without explicit worker URL, fall through to leader or direct
      return this.tryLeaderFallback();
    }
    try {
      let token: string | undefined;
      try {
        token = this.options.getToken ? await this.options.getToken() : undefined;
      } catch (err) {
        this.emitError(err instanceof Error ? err : new Error(String(err)));
        return this.tryLeaderFallback();
      }
      const worker = new SharedWorker(workerUrl, {
        name: this.options.channelKey || 'ws-channel',
        type: 'module',
      } as any);
      this.sharedMode = 'worker';
      worker.port.start();
      // Handler must be attached before init to avoid missing ready-bridge.
      // Token must be on init: SharedWorker owns the socket and cannot call getToken.
      const metricsFlags = normalizeClientMetricsOption(this.options.clientMetrics);
      return await this.attachSharedPort(worker.port, {
        type: 'init',
        url: this.options.url,
        channelKey: this.options.channelKey || this.options.url,
        token,
        clientMetrics: metricsFlags.enabled ?
          {ttfr: metricsFlags.ttfr, tabs: metricsFlags.tabs} :
          false,
      });
    } catch {
      return this.tryLeaderFallback();
    }
  }

  private attachSharedPort(
    port: MessagePort,
    initMsg?: Record<string, unknown>,
  ): Promise<boolean> {
    return new Promise((resolve) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          resolve(false);
        }
      }, 2000);

      port.onmessage = (ev: MessageEvent) => {
        const msg = ev.data;
        if (!msg || typeof msg !== 'object') return;
        if (msg.type === 'ready-bridge' && !settled) {
          settled = true;
          clearTimeout(timer);
          this.wireSharedBridge(port);
          resolve(true);
        } else if (msg.type === 'levels') {
          this.levels.set(msg.levels);
        } else if (msg.type === 'event') {
          for (const fn of this.handlers.event) {
            fn({
              name: msg.name,
              payload: msg.payload,
              id: typeof msg.id === 'number' ? msg.id : 0,
              source: msg.source === 'client' ? 'client' : 'server',
            });
          }
        } else if (msg.type === 'response') {
          this.settlePending(msg.id, msg.ok, msg.result, msg.error);
        } else if (msg.type === 'invoke') {
          void this.handleSharedInvoke(port, msg);
        } else if (msg.type === 'session') {
          this.sessionId = msg.sessionId;
          // Re-emit levels so UI can refresh sessionId without a level change
          for (const fn of this.handlers.levels) {
            fn(this.levels.getSnapshot(), this.levels.ready);
          }
        }
      };
      port.postMessage(initMsg || {type: 'attach'});
    });
  }

  private async handleSharedInvoke(
    port: MessagePort,
    msg: {id?: unknown; method?: unknown; params?: unknown},
  ): Promise<void> {
    const id = Number(msg.id);
    const method = String(msg.method ?? '');
    if (!Number.isFinite(id) || !method) return;
    try {
      if (!this.options.onRequest) {
        port.postMessage({
          type: 'invoke-result',
          id,
          ok: false,
          error: {code: 'no_handler', message: 'No onRequest handler'},
        });
        return;
      }
      const result = await this.options.onRequest(method, msg.params);
      port.postMessage({type: 'invoke-result', id, ok: true, result});
    } catch (err) {
      port.postMessage({
        type: 'invoke-result',
        id,
        ok: false,
        error: {
          code: 'handler_error',
          message: err instanceof Error ? err.message : String(err),
        },
      });
    }
  }

  private wireSharedBridge(port: MessagePort): void {
    this.sharedPort = port;
    this.request = async (method: string, params?: unknown) => {
      if (!this.isReady) throw new NotReadyError();
      const id = this.nextRequestId++;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          this.pending.delete(id);
          reject(new TimeoutError(`Request ${method} (#${id}) timed out`));
        }, this.options.requestTimeoutMs);
        this.pending.set(id, {resolve, reject, timer});
        port.postMessage({type: 'request', id, method, params});
      });
    };
  }

  private async reportClientMetricsOnReady(): Promise<void> {
    const flags = normalizeClientMetricsOption(this.options.clientMetrics);
    if (!flags.enabled || this.metricsReportedReady) return;
    this.metricsReportedReady = true;
    try {
      await this.reportClientMetrics('ready');
    } catch (err) {
      this.emitError(err instanceof Error ? err : new Error(String(err)));
    }
  }

  private async buildClientMetricsPayload(
    flags: {ttfr: boolean; tabs: boolean},
    trigger: ClientMetricsPayload['trigger'],
  ): Promise<ClientMetricsPayload> {
    const payload: ClientMetricsPayload = {
      v: 1,
      trigger,
      sharedMode: this.sharedMode,
      channelKey: this.options.channelKey,
    };
    if (flags.ttfr && this.startAtMs != null && trigger === 'ready') {
      payload.ttfrMs = Math.max(0, Date.now() - this.startAtMs);
    }
    if (flags.tabs) {
      payload.tabs = await this.resolveTabCount();
    }
    return payload;
  }

  private async resolveTabCount(): Promise<number> {
    if (this.sharedMode === 'worker' && this.sharedPort) {
      const tabs = await this.querySharedTabCount(this.sharedPort);
      if (tabs != null) return tabs;
    }
    return 1;
  }

  private querySharedTabCount(port: MessagePort): Promise<number | null> {
    return new Promise((resolve) => {
      const id = this.nextRequestId++;
      const timer = setTimeout(() => {
        cleanup();
        resolve(null);
      }, 1_000);
      const onMsg = (ev: MessageEvent) => {
        const msg = ev.data;
        if (!msg || typeof msg !== 'object') return;
        if (msg.type === 'tab-count' && msg.id === id) {
          cleanup();
          resolve(typeof msg.tabs === 'number' ? msg.tabs : null);
        }
      };
      const cleanup = () => {
        clearTimeout(timer);
        port.removeEventListener('message', onMsg);
      };
      port.addEventListener('message', onMsg);
      port.postMessage({type: 'get-tab-count', id});
    });
  }

  private async tryLeaderFallback(): Promise<boolean> {
    if (typeof navigator === 'undefined' || !(navigator as any).locks) {
      return false;
    }
    // Leader election: only leader opens direct WS; others wait — MVP:
    // if lock not acquired quickly, still use direct (dev) OR become follower via BC.
    // For reliable demo without complex BC protocol, use direct when lock held by us.
    try {
      const key = `ws-channel:${this.options.channelKey || this.options.url}`;
      let becameLeader = false;
      const ac = new AbortController();
      const lockPromise = (navigator as any).locks.request(
        key,
        {signal: ac.signal},
        async () => {
          becameLeader = true;
          this.sharedMode = 'leader';
          this.connectDirect();
          // Hold lock until stop
          await new Promise<void>((resolve) => {
            const iv = setInterval(() => {
              if (this.stopped) {
                clearInterval(iv);
                resolve();
              }
            }, 500);
          });
        },
      );
      // Give lock a moment
      await Promise.race([
        lockPromise,
        new Promise((r) => setTimeout(r, 100)),
      ]);
      if (becameLeader) return true;
      // Follower: for MVP fall back to direct (documented limitation without SharedWorker URL)
      ac.abort();
      return false;
    } catch {
      return false;
    }
  }

  private connectDirect(): void {
    if (this.stopped) return;
    this.clearReconnect();
    const gen = ++this.socketGeneration;
    this.currentGeneration = gen;
    this.levels.set({transport: 'pending', protocol: 'down', service: 'down'});

    let socket: SocketLike;
    try {
      if (this.options.WebSocketImpl) {
        socket = new this.options.WebSocketImpl(this.options.url);
      } else {
        socket = createSocket(this.options.url);
      }
    } catch (err) {
      this.emitError(err instanceof Error ? err : new Error(String(err)));
      this.scheduleReconnect();
      return;
    }

    this.socket = socket;
    bindSocket(socket, {
      onOpen: () => {
        if (gen !== this.currentGeneration) return;
        this.levels.setOne('transport', 'up');
        this.levels.setOne('protocol', 'pending');
        void this.sendHello(socket);
      },
      onMessage: (data) => {
        if (gen !== this.currentGeneration) return;
        this.handleMessage(data, gen);
      },
      onError: () => {
        /* close will follow */
      },
      onClose: () => {
        if (gen !== this.currentGeneration) return;
        this.onSocketClosed(gen);
      },
    });
  }

  private async sendHello(socket: SocketLike): Promise<void> {
    let token: string | undefined;
    try {
      token = this.options.getToken ? await this.options.getToken() : undefined;
    } catch (err) {
      this.emitError(err instanceof Error ? err : new Error(String(err)));
      this.forceReconnect('getToken failed');
      return;
    }
    if (socket !== this.socket) return;
    socket.send(
      serializeFrame({
        v: PROTOCOL_VERSION,
        type: 'hello',
        token,
        clientInfo: {
          sharedMode: this.sharedMode,
          channelKey: this.options.channelKey,
        },
      }),
    );
  }

  private handleMessage(raw: string, gen: number): void {
    let frame: Frame;
    try {
      frame = parseFrame(raw);
    } catch (err) {
      this.emitError(err instanceof Error ? err : new Error(String(err)));
      this.forceReconnect('invalid frame');
      return;
    }
    if (gen !== this.currentGeneration) return;

    switch (frame.type) {
      case 'welcome':
        this.sessionId = frame.sessionId;
        this.armWatchdog(frame.pingIntervalMs * this.options.pingWatchdogMultiplier);
        break;
      case 'ping':
        this.levels.setOne('protocol', 'up');
        this.armWatchdog(frame.intervalMs * this.options.pingWatchdogMultiplier);
        try {
          this.socket?.send(
            serializeFrame({v: PROTOCOL_VERSION, type: 'pong'}),
          );
        } catch {
          /* ignore */
        }
        void this.ensureService();
        break;
      case 'response':
        if (frame.source !== 'server') break;
        this.settlePending(
          frame.id,
          frame.ok,
          frame.result,
          frame.error,
        );
        break;
      case 'request':
        if (frame.source !== 'server') break;
        void this.handleServerRequest(frame.id, frame.method, frame.params);
        break;
      case 'event':
        for (const fn of this.handlers.event) {
          fn({
            name: frame.name,
            payload: frame.payload,
            id: frame.id,
            source: frame.source,
          });
        }
        break;
      case 'service.ready':
        if (this.options.acceptServerServiceReady) {
          this.levels.setOne('service', 'up');
        }
        break;
      case 'service.not_ready':
        this.levels.setOne('service', 'down');
        void this.ensureService();
        break;
      default:
        break;
    }
  }

  private async ensureService(): Promise<void> {
    if (this.levels.getSnapshot().protocol !== 'up') return;
    if (this.levels.getSnapshot().service === 'up') return;
    this.levels.setOne('service', 'pending');
    if (this.options.serviceHandshake) {
      try {
        await this.options.serviceHandshake(this);
        if (this.levels.getSnapshot().protocol === 'up') {
          this.levels.setOne('service', 'up');
        }
      } catch (err) {
        this.levels.setOne('service', 'down');
        this.emitError(err instanceof Error ? err : new Error(String(err)));
        setTimeout(() => void this.ensureService(), 1000);
      }
      return;
    }
    // Default: wait for server service.ready (demo sends it after welcome path)
  }

  private async handleServerRequest(
    id: number,
    method: string,
    params: unknown,
  ): Promise<void> {
    const sock = this.socket;
    if (!sock || sock.readyState !== WS_OPEN) return;
    try {
      if (!this.options.onRequest) {
        sock.send(
          serializeFrame({
            v: PROTOCOL_VERSION,
            type: 'response',
            source: 'client',
            id,
            ok: false,
            error: {code: 'no_handler', message: 'No onRequest handler'},
          }),
        );
        return;
      }
      const result = await this.options.onRequest(method, params);
      sock.send(
        serializeFrame({
          v: PROTOCOL_VERSION,
          type: 'response',
          source: 'client',
          id,
          ok: true,
          result,
        }),
      );
    } catch (err) {
      try {
        sock.send(
          serializeFrame({
            v: PROTOCOL_VERSION,
            type: 'response',
            source: 'client',
            id,
            ok: false,
            error: {
              code: 'handler_error',
              message: err instanceof Error ? err.message : String(err),
            },
          }),
        );
      } catch {
        /* ignore */
      }
    }
  }

  private settlePending(
    id: number,
    ok: boolean,
    result?: unknown,
    error?: {code: string; message: string},
  ): void {
    const p = this.pending.get(id);
    if (!p) return;
    this.pending.delete(id);
    clearTimeout(p.timer);
    if (ok) p.resolve(result);
    else {
      const err = new Error(error?.message || 'Request failed');
      (err as any).code = error?.code || 'request_failed';
      p.reject(err);
    }
  }

  private onSocketClosed(gen: number): void {
    if (gen !== this.currentGeneration) return;
    this.socket = null;
    this.clearWatchdog();
    this.levels.set({transport: 'down'});
    this.rejectAllPending(new ConnectionClosedError());
    if (!this.stopped && this.started) {
      this.scheduleReconnect();
    }
  }

  private scheduleReconnect(): void {
    if (this.stopped || this.reconnectTimer) return;
    const attempt = this.reconnectAttempt++;
    const delay = fullJitterDelayMs(
      attempt,
      this.options.reconnectBaseMs,
      this.options.reconnectCapMs,
    );
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (!this.stopped) this.connectDirect();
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
    this.watchdogTimer = setTimeout(() => {
      this.levels.setOne('protocol', 'down');
      this.forceReconnect('ping watchdog');
    }, ms);
  }

  private clearWatchdog(): void {
    if (this.watchdogTimer) {
      clearTimeout(this.watchdogTimer);
      this.watchdogTimer = null;
    }
  }

  private armStableReady(): void {
    if (this.stableTimer) clearTimeout(this.stableTimer);
    this.stableTimer = setTimeout(() => {
      this.reconnectAttempt = 0;
      this.stableTimer = null;
    }, this.options.stableReadyMs);
  }

  private rejectAllPending(err: Error): void {
    for (const [, p] of this.pending) {
      clearTimeout(p.timer);
      p.reject(err);
    }
    this.pending.clear();
  }

  private emitError(err: Error): void {
    for (const fn of this.handlers.error) fn(err);
  }
}

// re-export for EventFrame typing used above
export type {EventFrame};
