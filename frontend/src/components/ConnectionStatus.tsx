import type { ConnStatus } from '../hooks/reconnectingWebSocket';
import styles from '../styles/ConnectionStatus.module.css';

interface Indicator {
  label: string;
  status: ConnStatus;
  detail?: string;
}

interface ConnectionStatusProps {
  indicators: Indicator[];
}

const STATUS_TEXT: Record<ConnStatus, string> = {
  connected: 'Connected',
  connecting: 'Connecting…',
  disconnected: 'Disconnected',
};

// A compact traffic-light style indicator bar. Green = connected,
// yellow = connecting/reconnecting, red = disconnected.
export function ConnectionStatus({ indicators }: ConnectionStatusProps) {
  return (
    <div className={styles.container}>
      {indicators.map((ind) => (
        <div
          key={ind.label}
          className={styles.pill}
          title={`${ind.label}: ${STATUS_TEXT[ind.status]}${ind.detail ? ` (${ind.detail})` : ''}`}
        >
          <span className={`${styles.dot} ${styles[ind.status]}`} />
          <span className={styles.label}>{ind.label}</span>
        </div>
      ))}
    </div>
  );
}
