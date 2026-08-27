import { useEffect, useRef, useState } from 'react';
import type { LogEntry } from '../hooks/useServerLogs';
import styles from '../styles/LogsPanel.module.css';

interface LogsPanelProps {
  logs: LogEntry[];
  onClear: () => void;
}

// Scrollable, auto-scrolling console that shows the real-time server.py log
// stream. Auto-scroll pauses if the user scrolls up to read history, and
// resumes once they scroll back to the bottom.
export function LogsPanel({ logs, onClear }: LogsPanelProps) {
  const scrollRef = useRef<HTMLDivElement>(null);
  const [autoScroll, setAutoScroll] = useState(true);

  useEffect(() => {
    if (autoScroll && scrollRef.current) {
      scrollRef.current.scrollTop = scrollRef.current.scrollHeight;
    }
  }, [logs, autoScroll]);

  const handleScroll = () => {
    const el = scrollRef.current;
    if (!el) {
      return;
    }
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 24;
    setAutoScroll(atBottom);
  };

  return (
    <div className={styles.panel}>
      <div className={styles.header}>
        <span className={styles.title}>
          Server Logs
          <span className={styles.count}>{logs.length}</span>
        </span>
        <button className={styles.clearBtn} onClick={onClear} type="button">
          Clear
        </button>
      </div>

      <div className={styles.console} ref={scrollRef} onScroll={handleScroll}>
        {logs.length === 0 ? (
          <div className={styles.empty}>
            Waiting for server activity… Resubmit a job to see live logs.
          </div>
        ) : (
          logs.map((log) => (
            <div key={log.id} className={`${styles.line} ${styles[log.level]}`}>
              <span className={styles.time}>{log.time}</span>
              <span className={styles.message}>{log.message}</span>
            </div>
          ))
        )}
      </div>
    </div>
  );
}
