import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import {attach, ConnectionContext} from '@mobilon/ws-channel-server';

const PORT = Number(process.env.PORT || 4077);
const HOST = process.env.HOST || '127.0.0.1';

const webDist = path.resolve(__dirname, '../../demo-web/dist');

const mime: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.map': 'application/json',
  '.svg': 'image/svg+xml',
  '.json': 'application/json',
};

function serveStatic(req: http.IncomingMessage, res: http.ServerResponse): void {
  const url = new URL(req.url || '/', `http://${HOST}`);
  let pathname = url.pathname === '/' ? '/index.html' : url.pathname;
  // prevent path escape
  pathname = path.normalize(pathname).replace(/^(\.\.[/\\])+/, '');
  const filePath = path.join(webDist, pathname);
  if (!filePath.startsWith(webDist)) {
    res.writeHead(403);
    res.end('forbidden');
    return;
  }
  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      res.end('not found');
      return;
    }
    const ext = path.extname(filePath);
    res.writeHead(200, {'Content-Type': mime[ext] || 'application/octet-stream'});
    res.end(data);
  });
}

const sessions = new Map<string, ConnectionContext>();

const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', `http://${HOST}`);
  if (url.pathname === '/metrics') {
    const body = JSON.stringify(
      {
        ...channel.metrics,
        connections_current: channel.getConnectionCount(),
        sessions: [...sessions.keys()],
      },
      null,
      2,
    );
    res.writeHead(200, {
      'Content-Type': 'application/json',
      'Access-Control-Allow-Origin': '*',
    });
    res.end(body);
    return;
  }

  // Control plane for demo when channel is not ready (service down / freeze)
  if (url.pathname.startsWith('/control/')) {
    const action = url.pathname.slice('/control/'.length);
    const sessionId = url.searchParams.get('session') || '';
    const ctx = sessions.get(sessionId);
    if (!ctx) {
      res.writeHead(404, {'Content-Type': 'application/json'});
      res.end(JSON.stringify({error: 'session not found'}));
      return;
    }
    res.setHeader('Content-Type', 'application/json');
    if (action === 'service-up') {
      ctx.setServiceReady(true);
      res.end(JSON.stringify({ok: true, service: 'up'}));
      return;
    }
    if (action === 'service-down') {
      ctx.setServiceReady(false, 'control');
      res.end(JSON.stringify({ok: true, service: 'down'}));
      return;
    }
    if (action === 'unfreeze') {
      ctx.setFrozen(false);
      res.end(JSON.stringify({ok: true, frozen: false}));
      return;
    }
    if (action === 'freeze') {
      ctx.setFrozen(true);
      res.end(JSON.stringify({ok: true, frozen: true}));
      return;
    }
    res.writeHead(400);
    res.end(JSON.stringify({error: 'unknown action'}));
    return;
  }

  serveStatic(req, res);
});

const channel = attach(server, {
  path: '/ws-channel',
  pingIntervalMs: Number(process.env.PING_MS || 1000),
  idleMissedPings: 5,
  maxConnections: 500,
  acceptRatePerSec: 100,
  authenticate: (token) => {
    if (token === 'deny') return {ok: false, reason: 'denied'};
    return {ok: true, subject: token || 'demo'};
  },
  onRequest: async (method, params, ctx) => {
    sessions.set(ctx.sessionId, ctx);
    switch (method) {
      case 'echo':
        return params;
      case 'demo.freeze':
        ctx.setFrozen(true);
        ctx.sendEvent('demo', {action: 'freeze'});
        return {frozen: true};
      case 'demo.unfreeze':
        ctx.setFrozen(false);
        ctx.sendEvent('demo', {action: 'unfreeze'});
        return {frozen: false};
      case 'demo.serviceDown':
        ctx.setServiceReady(false, 'demo');
        return {service: 'down'};
      case 'demo.serviceUp':
        ctx.setServiceReady(true);
        return {service: 'up'};
      case 'demo.flap':
        setTimeout(() => ctx.close(4000, 'flap'), 50);
        return {flap: true};
      case 'demo.broadcast':
        for (const c of sessions.values()) {
          c.sendEvent('broadcast', params);
        }
        return {ok: true};
      case 'demo.ping':
        return {pong: true, at: Date.now(), sessionId: ctx.sessionId};
      default:
        return {unknown: method, params};
    }
  },
});

// periodic tick event to all sessions
setInterval(() => {
  const payload = {
    at: Date.now(),
    connections: channel.getConnectionCount(),
  };
  for (const ctx of sessions.values()) {
    try {
      ctx.sendEvent('tick', payload);
    } catch {
      /* */
    }
  }
}, 5000);

server.listen(PORT, HOST, () => {
  console.log(`[ws-channel demo] http://${HOST}:${PORT}/`);
  console.log(`[ws-channel demo] ws:///${HOST}:${PORT}/ws-channel`);
  console.log(`[ws-channel demo] metrics: http://${HOST}:${PORT}/metrics`);
  if (!fs.existsSync(path.join(webDist, 'index.html'))) {
    console.warn(
      `[ws-channel demo] missing ${webDist}/index.html — run npm run build`,
    );
  }
});

process.on('SIGINT', () => {
  channel.close();
  server.close(() => process.exit(0));
});
