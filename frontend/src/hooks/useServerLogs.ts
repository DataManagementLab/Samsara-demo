import { useEffect, useRef, useState, useCallback } from 'react';
import { createReconnectingWebSocket } from './reconnectingWebSocket';
import { serverWsBase, wsUrl } from './backendUrls';

export type LogLevel = 'info' | 'success' | 'error';

export interface LogEntry {
  id: number;
  time: string;
  level: LogLevel;
  message: string;
}

const MAX_LOGS = 500;

// Streams real-time logs from server.py over /ws-logs. These are the
// job-resubmit progress lines, subprocess stdout/stderr and errors that would
// otherwise only be visible in the server terminal.
export function useServerLogs(adminToken: string | null) {
  const [logs, setLogs] = useState<LogEntry[]>([]);
  const nextId = useRef(0);

  useEffect(() => {
    if (!adminToken) {
      setLogs([]);
      return;
    }

    const socket = createReconnectingWebSocket(wsUrl(serverWsBase, `/ws-logs?token=${encodeURIComponent(adminToken)}`), {
      onMessage: (event) => {
        try {
          const data = JSON.parse(event.data);
          const entry: LogEntry = {
            id: nextId.current++,
            time: String(data.time ?? ''),
            level: (data.level as LogLevel) ?? 'info',
            message: String(data.message ?? ''),
          };
          setLogs((prev) => [...prev.slice(-(MAX_LOGS - 1)), entry]);
        } catch (e) {
          console.error(e);
        }
      },
    });

    return () => socket.close();
  }, [adminToken]);

  const clearLogs = useCallback(() => setLogs([]), []);

  return { logs, clearLogs };
}
