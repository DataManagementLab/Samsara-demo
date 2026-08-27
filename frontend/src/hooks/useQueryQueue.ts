import { useCallback, useEffect, useRef, useState } from 'react';
import {
  aggregateStatus,
  createReconnectingWebSocket,
  type ConnStatus,
  type ManagedSocket,
} from './reconnectingWebSocket';
import { queueWsBase, wsUrl } from './backendUrls';

export interface QueueItem {
  id: string;
  query: string;
  queryId?: string;
  label?: string;
  kind?: 'preset' | 'manual';
  description?: string;
  status?: 'queued';
  etaSec: number;
  submittedAt: number;
}

export interface QueueState {
  active: string;
  activeQueryId?: string;
  activeLabel?: string;
  activeKind?: 'preset' | 'manual';
  activeDescription?: string;
  activeSince: number;
  activeRemainingSec: number;
  delaySeconds: number;
  upcoming: QueueItem[];
}

export interface SubmitError {
  code: string;
  message: string;
}

const defaultQueueState: QueueState = {
  active: 'color-detect',
  activeSince: 0,
  activeRemainingSec: 0,
  delaySeconds: 30,
  upcoming: [],
};

export function useQueryQueue(adminToken: string | null) {
  const submitWs = useRef<ManagedSocket | null>(null);
  const adminWs = useRef<ManagedSocket | null>(null);
  // Commands are buffered when sockets are reconnecting and replayed on open.
  const pendingSubmit = useRef<string[]>([]);
  const pendingAdmin = useRef<string[]>([]);
  const [queueState, setQueueState] = useState<QueueState>(defaultQueueState);
  const [queueStatus, setQueueStatus] = useState<ConnStatus>('connecting');
  const [submitPending, setSubmitPending] = useState(false);
  const [submitError, setSubmitError] = useState<SubmitError | null>(null);
  const statuses = useRef<Record<string, ConnStatus>>({
    submit: 'connecting',
    state: 'connecting',
    admin: 'disconnected',
  });

  const updateStatus = useCallback((key: 'submit' | 'state' | 'admin', status: ConnStatus) => {
    statuses.current[key] = status;
    setQueueStatus(aggregateStatus(Object.values(statuses.current)));
  }, []);

  useEffect(() => {
    // Public submit channel: available to all users for preset/manual queries.
    submitWs.current = createReconnectingWebSocket(wsUrl(queueWsBase, '/submit-query'), {
      onStatus: (status) => updateStatus('submit', status),
      onOpen: (send) => {
        pendingSubmit.current.forEach((command) => send(command));
        pendingSubmit.current = [];
      },
      onMessage: (event) => {
        setSubmitPending(false);
        try {
          const data = JSON.parse(event.data);
          if (data.ok === false) {
            setSubmitError({
              code: String(data.errorCode ?? 'submission_error'),
              message: String(data.errorMessage ?? 'Query submission failed'),
            });
            return;
          }

          setSubmitError(null);
          if (data.state) {
            setQueueState(data.state as QueueState);
          }
        } catch (e) {
          setSubmitError({
            code: 'submission_error',
            message: 'Unable to parse submission response from server',
          });
          console.error(e);
        }
      },
    });

    // Public state stream: keeps queue panel synchronized in real time.
    const queueWs = createReconnectingWebSocket(wsUrl(queueWsBase, '/ws-queue'), {
      onStatus: (status) => updateStatus('state', status),
      onMessage: (event) => {
        try {
          setQueueState(JSON.parse(event.data) as QueueState);
        } catch (e) {
          console.error(e);
        }
      },
    });

    if (adminToken) {
      // Admin stream carries privileged queue mutations (move/remove/clear).
      adminWs.current = createReconnectingWebSocket(
        wsUrl(queueWsBase, `/ws-queue-admin?token=${encodeURIComponent(adminToken)}`),
        {
          onStatus: (status) => updateStatus('admin', status),
          onOpen: (send) => {
            pendingAdmin.current.forEach((cmd) => send(cmd));
            pendingAdmin.current = [];
          },
          onMessage: (event) => {
            try {
              const data = JSON.parse(event.data);
              if (data.state) {
                setQueueState(data.state as QueueState);
              }
            } catch (e) {
              console.error(e);
            }
          },
        },
      );
    } else {
      updateStatus('admin', 'disconnected');
      adminWs.current = null;
    }

    return () => {
      submitWs.current?.close();
      adminWs.current?.close();
      queueWs.close();
    };
  }, [adminToken, updateStatus]);

  const submitPayload = useCallback((payload: Record<string, unknown>) => {
    const command = JSON.stringify(payload);
    setSubmitPending(true);
    setSubmitError(null);
    if (!submitWs.current?.send(command)) {
      pendingSubmit.current.push(command);
    }
  }, []);

  const submitQuery = useCallback((queryId: string) => {
    submitPayload({ kind: 'preset', queryId });
  }, [submitPayload]);

  const submitManualQuery = useCallback((description: string) => {
    submitPayload({ kind: 'manual', description });
  }, [submitPayload]);

  const clearSubmitError = useCallback(() => {
    setSubmitError(null);
  }, []);

  const sendAdminCommand = useCallback((payload: Record<string, unknown>) => {
    if (!adminToken) {
      return;
    }
    const command = JSON.stringify(payload);
    if (!adminWs.current?.send(command)) {
      pendingAdmin.current.push(command);
    }
  }, [adminToken]);

  const moveQueueItem = useCallback((itemId: string, newIndex: number) => {
    sendAdminCommand({ action: 'move', itemId, newIndex });
  }, [sendAdminCommand]);

  const removeQueueItem = useCallback((itemId: string) => {
    sendAdminCommand({ action: 'remove', itemId });
  }, [sendAdminCommand]);

  const clearQueue = useCallback(() => {
    sendAdminCommand({ action: 'clear' });
  }, [sendAdminCommand]);

  return {
    queueState,
    queueStatus,
    submitQuery,
    submitManualQuery,
    submitPending,
    submitError,
    clearSubmitError,
    moveQueueItem,
    removeQueueItem,
    clearQueue,
  };
}
