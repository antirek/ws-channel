/**
 * SharedWorker entry: owns one WebSocket for all connected tabs.
 * Build output served as /shared-worker.js by demo-web.
 */
import {SharedOwnerRegistry} from './shared-owner';

declare const self: SharedWorkerGlobalScope;

const registry = new SharedOwnerRegistry(
  WebSocket as unknown as new (url: string) => import('./shared-owner').SocketLike,
);

self.onconnect = (e: MessageEvent) => {
  const port = e.ports[0];
  port.start();
  let channelKey: string | null = null;

  port.onmessage = (ev: MessageEvent) => {
    const msg = ev.data;
    if (!msg || typeof msg !== 'object') return;

    if (msg.type === 'init') {
      channelKey = String(msg.channelKey || msg.url);
      registry.dispatch(channelKey, port, msg);
      return;
    }

    if (!channelKey) return;

    if (
      msg.type === 'attach' ||
      msg.type === 'request' ||
      msg.type === 'detach' ||
      msg.type === 'get-tab-count'
    ) {
      registry.dispatch(channelKey, port, msg);
    }
  };
};
