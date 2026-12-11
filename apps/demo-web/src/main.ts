import {WsChannel, TransportMode} from '@mobilon/ws-channel-client';

const tabId =
  sessionStorage.getItem('ws-channel-tab') ||
  `tab-${Math.random().toString(36).slice(2, 8)}`;
sessionStorage.setItem('ws-channel-tab', tabId);

const el = {
  readyPill: document.getElementById('readyPill')!,
  levels: document.getElementById('levels')!,
  sessionId: document.getElementById('sessionId')!,
  sharedMode: document.getElementById('sharedMode')!,
  tabId: document.getElementById('tabId')!,
  connCount: document.getElementById('connCount')!,
  log: document.getElementById('log')!,
  transport: document.getElementById('transport') as HTMLSelectElement,
};

el.tabId.textContent = tabId;

function log(msg: string): void {
  const line = `[${new Date().toISOString().slice(11, 23)}] ${msg}`;
  el.log.textContent = `${line}\n${el.log.textContent || ''}`.slice(0, 12000);
}

let ch: WsChannel | null = null;

function wsUrl(): string {
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${location.host}/ws-channel`;
}

function paintLevels(): void {
  if (!ch) return;
  const levels = ch.getLevels();
  for (const key of ['transport', 'protocol', 'service'] as const) {
    const span = el.levels.querySelector(`[data-k="${key}"]`) as HTMLElement;
    if (span) {
      span.textContent = `${key}: ${levels[key]}`;
      span.dataset.state = levels[key];
    }
  }
  const ready = ch.isReady;
  el.readyPill.textContent = ready ? 'READY' : 'not ready';
  el.readyPill.classList.toggle('ready', ready);
  el.sessionId.textContent = ch.getSessionId() || '—';
  el.sharedMode.textContent = ch.getSharedMode();
}

async function startClient(): Promise<void> {
  if (ch) {
    ch.stop();
    ch = null;
  }
  const transport = el.transport.value as TransportMode;
  ch = new WsChannel({
    url: wsUrl(),
    getToken: async () => 'demo-token',
    transport,
    sharedWorkerUrl: '/shared-worker.js',
    channelKey: `demo:${location.origin}`,
    requestTimeoutMs: 10_000,
    reconnectBaseMs: 400,
    reconnectCapMs: 8_000,
  });

  ch.on('levels', () => paintLevels());
  ch.on('ready', () => {
    log('event ready');
    paintLevels();
  });
  ch.on('not_ready', () => {
    log('event not_ready');
    paintLevels();
  });
  ch.on('event', (ev) => {
    if (ev.name === 'tick') return; // noisy
    log(`event ${ev.name} ${JSON.stringify(ev.payload)}`);
  });
  ch.on('error', (err) => log(`error ${err.message}`));

  log(`start transport=${transport}`);
  await ch.start();
  paintLevels();
}

async function safeRequest(method: string, params?: unknown): Promise<void> {
  if (!ch) return;
  try {
    const res = await ch.request(method, params);
    log(`← ${method} ${JSON.stringify(res)}`);
  } catch (err) {
    log(`✗ ${method} ${(err as Error).message}`);
  }
}

async function control(action: string): Promise<void> {
  const sessionId = ch?.getSessionId();
  if (!sessionId) {
    log('no session for control');
    return;
  }
  const res = await fetch(`/control/${action}?session=${encodeURIComponent(sessionId)}`);
  const body = await res.text();
  log(`control ${action} → ${res.status} ${body}`);
}

document.getElementById('btnFreeze')!.onclick = () =>
  safeRequest('demo.freeze');
document.getElementById('btnUnfreeze')!.onclick = () =>
  control('unfreeze');
document.getElementById('btnSvcDown')!.onclick = () =>
  safeRequest('demo.serviceDown');
document.getElementById('btnSvcUp')!.onclick = () => control('service-up');
document.getElementById('btnFlap')!.onclick = () => safeRequest('demo.flap');
document.getElementById('btnEcho')!.onclick = () =>
  safeRequest('echo', {tab: tabId, at: Date.now()});
document.getElementById('btnBroadcast')!.onclick = () =>
  safeRequest('demo.broadcast', {from: tabId, at: Date.now()});
document.getElementById('btnForce')!.onclick = () => {
  ch?.forceReconnect('demo');
  log('forceReconnect');
};
document.getElementById('btnRestart')!.onclick = () => void startClient();

async function pollMetrics(): Promise<void> {
  try {
    const res = await fetch('/metrics');
    const data = await res.json();
    el.connCount.textContent = String(data.connections_current ?? '—');
  } catch {
    el.connCount.textContent = '?';
  }
}

void startClient();
setInterval(() => void pollMetrics(), 1000);
