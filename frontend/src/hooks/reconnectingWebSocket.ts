// A small WebSocket wrapper that tracks connection status and automatically
// reconnects with a fixed backoff. Used by every hook in the app so the UI can
// show live connection indicators and recover when a backend (e.g. server.py,
// which is sometimes restarted on a different port) comes back online.

export type ConnStatus = 'connecting' | 'connected' | 'disconnected';

export interface ManagedSocket {
  /** Send data if the socket is open. Returns true if it was sent. */
  send: (data: string) => boolean;
  /** Permanently close the socket and stop reconnecting. */
  close: () => void;
}

interface Handlers {
  onStatus?: (status: ConnStatus) => void;
  onMessage?: (event: MessageEvent) => void;
  /** Called every time the socket (re)opens; use it to (re)send desired state. */
  onOpen?: (send: (data: string) => boolean) => void;
}

export function createReconnectingWebSocket(
  url: string,
  handlers: Handlers,
  reconnectDelayMs = 2000,
): ManagedSocket {
  let ws: WebSocket | null = null;
  let closedByUser = false;
  let reconnectTimer: ReturnType<typeof setTimeout> | undefined;

  const send = (data: string): boolean => {
    if (ws && ws.readyState === WebSocket.OPEN) {
      ws.send(data);
      return true;
    }
    return false;
  };

  const connect = () => {
    handlers.onStatus?.('connecting');

    try {
      ws = new WebSocket(url);
    } catch {
      handlers.onStatus?.('disconnected');
      scheduleReconnect();
      return;
    }

    ws.onopen = () => {
      handlers.onStatus?.('connected');
      handlers.onOpen?.(send);
    };

    ws.onmessage = (event) => handlers.onMessage?.(event);

    ws.onclose = () => {
      handlers.onStatus?.('disconnected');
      scheduleReconnect();
    };

    // An error is always followed by a close event, where reconnection is
    // handled, so we just make sure the socket is torn down here.
    ws.onerror = () => ws?.close();
  };

  const scheduleReconnect = () => {
    if (closedByUser) {
      return;
    }
    reconnectTimer = setTimeout(connect, reconnectDelayMs);
  };

  connect();

  return {
    send,
    close: () => {
      closedByUser = true;
      if (reconnectTimer) {
        clearTimeout(reconnectTimer);
      }
      ws?.close();
    },
  };
}

/**
 * Combine several individual socket statuses into one server-level status:
 * connected only if all are connected, disconnected if all are down,
 * otherwise connecting.
 */
export function aggregateStatus(statuses: ConnStatus[]): ConnStatus {
  if (statuses.length === 0) {
    return 'disconnected';
  }
  if (statuses.every((s) => s === 'connected')) {
    return 'connected';
  }
  if (statuses.every((s) => s === 'disconnected')) {
    return 'disconnected';
  }
  return 'connecting';
}
