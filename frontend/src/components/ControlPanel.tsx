import styles from '../styles/ControlPanel.module.css';

interface ControlPanelProps {
  cameraActive: boolean;
  onStartStop: (cmd: 'True' | 'False') => void;
  onResubmit: (type: 'naive' | 'opt') => void;
}

export function ControlPanel({ cameraActive, onStartStop, onResubmit }: ControlPanelProps) {
  const handleResubmitAll = () => {
    onResubmit('naive');
    onResubmit('opt');
  };

  return (
    <div className={styles.controlsContainer}>
      <div className={styles.resubmitGroup}>
        <button className={styles.primaryBtn} onClick={() => onResubmit('naive')}>
          Resubmit Naive
        </button>
        <button className={styles.successBtn} onClick={() => onResubmit('opt')}>
          Resubmit Optimized
        </button>
        <button className={styles.warningBtn} onClick={handleResubmitAll}>
          Resubmit All
        </button>
      </div>

      <div className={styles.cameraGroup}>
        <button 
          className={cameraActive ? styles.darkBtn : styles.successBtn} 
          disabled={cameraActive} 
          onClick={() => onStartStop('True')}
        >
          Start Camera
        </button>
        <button 
          className={!cameraActive ? styles.darkBtn : styles.dangerBtn} 
          disabled={!cameraActive} 
          onClick={() => onStartStop('False')}
        >
          Stop Camera
        </button>
      </div>
    </div>
  );
}
