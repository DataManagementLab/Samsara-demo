import { useEffect, useRef, useCallback, useState } from 'react';
import {
  createReconnectingWebSocket,
  aggregateStatus,
  type ConnStatus,
  type ManagedSocket,
} from './reconnectingWebSocket';
import { serverWsBase, wsUrl } from './backendUrls';

export function useWebSockets(adminToken: string | null) {
  const cameraWs = useRef<ManagedSocket | null>(null);
  const jobResetWs = useRef<ManagedSocket | null>(null);

  // Last desired state, resent whenever a socket (re)connects so the backend
  // re-syncs after a restart. This also keeps the UI and backend consistent
  // across reconnects.
  const desiredCamera = useRef<'True' | 'False' | null>(null);
  const pendingResubmit = useRef<Array<'naive' | 'opt'>>([]);

  // Camera-capture server status.
  const [cameraStatus, setCameraStatus] = useState<ConnStatus>('connecting');
  const cameraStatuses = useRef<Record<string, ConnStatus>>({
    camera: 'connecting',
  });

  const updateCameraStatus = useCallback((key: 'camera', status: ConnStatus) => {
    cameraStatuses.current[key] = status;
    setCameraStatus(aggregateStatus(Object.values(cameraStatuses.current)));
  }, []);

  useEffect(() => {
    if (!adminToken) {
      setCameraStatus('disconnected');
      return;
    }

    cameraWs.current = createReconnectingWebSocket(
      wsUrl(serverWsBase, `/send-video?token=${encodeURIComponent(adminToken)}`),
      {
        onStatus: (s) => updateCameraStatus('camera', s),
        onOpen: (send) => {
          if (desiredCamera.current) {
            send(desiredCamera.current);
          }
        },
      },
    );

    jobResetWs.current = createReconnectingWebSocket(
      wsUrl(serverWsBase, `/job-reset?token=${encodeURIComponent(adminToken ?? '')}`),
      {
        onOpen: (send) => {
          if (pendingResubmit.current.length > 0) {
            pendingResubmit.current.forEach((item) => send(item));
            pendingResubmit.current = [];
          }
        },
      },
    );

    return () => {
      cameraWs.current?.close();
      jobResetWs.current?.close();
    };
  }, [adminToken, updateCameraStatus]);

  const sendVideoCommand = useCallback((cmd: 'True' | 'False') => {
    desiredCamera.current = cmd;
    cameraWs.current?.send(cmd);
  }, []);

  const resubmitJob = useCallback((type: 'naive' | 'opt') => {
    if (!adminToken) {
      return;
    }
    if (!jobResetWs.current?.send(type)) {
      pendingResubmit.current.push(type);
    }
  }, [adminToken]);

  return { sendVideoCommand, resubmitJob, cameraStatus };
}