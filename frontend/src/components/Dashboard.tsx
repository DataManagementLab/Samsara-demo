import { useState, useCallback } from 'react';
import styles from '../styles/Dashboard.module.css';

import { useWebSockets } from '../hooks/useControlWebSockets';
import { useMetricsWebSocket } from '../hooks/useMetricsWebSocket';
import { useServerLogs } from '../hooks/useServerLogs';
import { useQueryQueue } from '../hooks/useQueryQueue';
import { httpUrl, serverHttpBase } from '../hooks/backendUrls';

import { QuerySelector, queries } from './QuerySelector';
import { VideoPreview } from './VideoPreview';
import { ControlPanel } from './ControlPanel';
import { MetricsPlots } from './MetricsPlots';
import { ConnectionStatus } from './ConnectionStatus';
import { LogsPanel } from './LogsPanel';
import { QueuePanel } from './QueuePanel';
import { LoginPanel } from './LoginPanel';

export default function Dashboard() {
  // The selected query drives both UI highlighting and queue submission.
  const [selectedQuery, setSelectedQuery] = useState(queries[0].id);
  const [activeTab, setActiveTab] = useState<'main' | 'graphs'>('main');
  // Admin token gates privileged controls and is restored on refresh.
  const [adminToken, setAdminToken] = useState<string | null>(() => localStorage.getItem('samsaraAdminToken'));
  // Camera state lives here (not in ControlPanel) so it persists when the
  // ControlPanel unmounts on tab switches.
  const [cameraActive, setCameraActive] = useState(false);

  const isAdmin = Boolean(adminToken);
  const { sendVideoCommand, resubmitJob, cameraStatus } = useWebSockets(adminToken);
  const {naiveData,optData,naiveFpsData,optFpsData,llmWindowData,frameLagData,serverStatus,} = useMetricsWebSocket();
  // const { naiveData, optData, bpData, serverStatus } = useMetricsWebSocket();
  const { logs, clearLogs } = useServerLogs(adminToken);
  const {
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
  } = useQueryQueue(adminToken);

  // Queue submission happens immediately when a preset query is selected.
  const handleQueryChange = (id: string) => {
    setSelectedQuery(id);
    submitQuery(id);
  };

  const handleStartStop = useCallback((cmd: 'True' | 'False') => {
    setCameraActive(cmd === 'True');
    sendVideoCommand(cmd);
  }, [sendVideoCommand]);

  // Backend returns a short-lived admin token used by admin-only endpoints.
  const handleLogin = useCallback(async (password: string) => {
    const response = await fetch(httpUrl(serverHttpBase, '/admin-login'), {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ password }),
    });
    if (!response.ok) {
      throw new Error('Invalid admin password');
    }
    const data = await response.json();
    localStorage.setItem('samsaraAdminToken', data.token);
    setAdminToken(data.token);
  }, []);

  const handleLogout = useCallback(() => {
    localStorage.removeItem('samsaraAdminToken');
    setAdminToken(null);
    clearLogs();
  }, [clearLogs]);

  const currentQueryDesc = queries.find(q => q.id === selectedQuery)?.desc || '';

  return (
    <div className={styles.dashboard}>
      <header className={styles.header}>
        <div className={styles.headerText}>
          <h1>SAMSARA</h1>
          <h2>Towards a Multimodal Stream Processing System</h2>
        </div>
        {/* Connection health is only relevant once admin features are unlocked. */}
        {isAdmin && (
          <ConnectionStatus
            indicators={[
              { label: 'Camera Control', status: cameraStatus, detail: 'server.py' },
              { label: 'Metrics / Jobs Server', status: serverStatus, detail: 'server.py' },
              { label: 'Query Queue', status: queueStatus, detail: 'server.py' },
            ]}
          />
        )}
        <LoginPanel isAdmin={isAdmin} onLogin={handleLogin} onLogout={handleLogout} />
        <div className={styles.headerLogos}>
          <img src="/DFKI-Logo_ohne_RGB_weiss.png" alt="DFKI Logo" className={styles.logo} />
        </div>
      </header>

      {/* Added display: flex and flexDirection: column to override the side-by-side bug */}
      <main className={styles.mainContent} style={{ display: 'flex', flexDirection: 'column', width: '100%' }}>
        
        {/* Modern Linux-style (GNOME/Adwaita) Tab Bar */}
        <div style={{ 
          display: 'flex', 
          justifyContent: 'center', 
          gap: '6px', 
          padding: '6px', 
          backgroundColor: '#2b2d30', 
          borderRadius: '12px',
          margin: '0 auto 24px auto',
          width: 'fit-content',
          boxShadow: 'inset 0 2px 4px rgba(0,0,0,0.2)'
        }}>
          <button 
            onClick={() => setActiveTab('main')}
            style={{ 
              padding: '10px 24px', 
              cursor: 'pointer',
              backgroundColor: activeTab === 'main' ? '#4a4d51' : 'transparent',
              color: activeTab === 'main' ? '#ffffff' : '#a0a0a0',
              border: 'none',
              borderRadius: '8px',
              fontSize: '15px',
              fontWeight: activeTab === 'main' ? '600' : '400',
              transition: 'all 0.2s ease',
              boxShadow: activeTab === 'main' ? '0 2px 6px rgba(0,0,0,0.3)' : 'none'
            }}
          >
            Video & Controls
          </button>
          <button 
            onClick={() => setActiveTab('graphs')}
            style={{ 
              padding: '10px 24px', 
              cursor: 'pointer',
              backgroundColor: activeTab === 'graphs' ? '#4a4d51' : 'transparent',
              color: activeTab === 'graphs' ? '#ffffff' : '#a0a0a0',
              border: 'none',
              borderRadius: '8px',
              fontSize: '15px',
              fontWeight: activeTab === 'graphs' ? '600' : '400',
              transition: 'all 0.2s ease',
              boxShadow: activeTab === 'graphs' ? '0 2px 6px rgba(0,0,0,0.3)' : 'none'
            }}
          >
            Graphs
          </button>
        </div>

        <div className={styles.gridContainer} style={{ flexGrow: 1 }}>
          {activeTab === 'main' && (
            <>
              <div className={styles.topRow}>
                <div className={styles.queryCol}>
                  <QuerySelector 
                    selectedQuery={selectedQuery}
                    onChange={handleQueryChange}
                  />
                </div>
                
                {isAdmin && (
                  <div className={styles.videoCol}>
                    <VideoPreview 
                      id={selectedQuery}
                      description={currentQueryDesc}
                    />
                  </div>
                )}
              </div>

              {/* Queue remains visible to both roles; admin unlocks reorder/remove actions. */}
              <QueuePanel
                state={queueState}
                submitPending={submitPending}
                submitError={submitError}
                onSubmitManual={submitManualQuery}
                onClearSubmitError={clearSubmitError}
                isAdmin={isAdmin}
                onMoveItem={moveQueueItem}
                onRemoveItem={removeQueueItem}
                onClearQueue={clearQueue}
              />

              {isAdmin && (
                <>
                  <ControlPanel 
                    cameraActive={cameraActive}
                    onStartStop={handleStartStop}
                    onResubmit={resubmitJob}
                  />

                  <LogsPanel logs={logs} onClear={clearLogs} />
                </>
              )}
            </>
          )}
          
          {activeTab === 'graphs' && (
            <div className={styles.plotsSection}>
              <MetricsPlots
  naiveData={naiveData}
  optData={optData}
  naiveFpsData={naiveFpsData}
  optFpsData={optFpsData}
  llmWindowData={llmWindowData}
  frameLagData={frameLagData}
/>
            </div>
          )}
        </div>
      </main>

      <footer className={styles.footer}>
        <img src="/System-Logo.png" alt="System Logo" className={styles.logo} />
        <img src="/TU_Darmstadt_Logo.weiss_-1.png" alt="TU Darmstadt Logo" className={styles.logo} />
      </footer>
    </div>
  );
}