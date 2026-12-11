/** Pick browser WebSocket or Node `ws` */
export type SocketLike = {
  readyState: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener?(type: string, listener: (ev: any) => void): void;
  removeEventListener?(type: string, listener: (ev: any) => void): void;
  on?: (event: string, listener: (...args: any[]) => void) => void;
  off?: (event: string, listener: (...args: any[]) => void) => void;
  onopen: ((ev: any) => void) | null;
  onmessage: ((ev: any) => void) | null;
  onerror: ((ev: any) => void) | null;
  onclose: ((ev: any) => void) | null;
};

export const WS_OPEN = 1;

export function createSocket(url: string): SocketLike {
  if (typeof WebSocket !== 'undefined') {
    return new WebSocket(url) as unknown as SocketLike;
  }
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  const WS = require('ws') as typeof import('ws');
  return new WS(url) as unknown as SocketLike;
}

export function bindSocket(
  socket: SocketLike,
  handlers: {
    onOpen: () => void;
    onMessage: (data: string) => void;
    onError: (err: unknown) => void;
    onClose: () => void;
  },
): void {
  socket.onopen = () => handlers.onOpen();
  socket.onmessage = (ev: any) => {
    const data = typeof ev.data === 'string' ? ev.data : String(ev.data);
    handlers.onMessage(data);
  };
  socket.onerror = (ev: any) => handlers.onError(ev);
  socket.onclose = () => handlers.onClose();
}
