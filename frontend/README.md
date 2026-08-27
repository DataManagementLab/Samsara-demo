# Samsara Frontend (React + TypeScript + Vite)

This frontend is an operations dashboard for the Samsara streaming demo.
It provides:

- Query selection and queueing
- Admin-only controls for camera and job resubmission
- Live server logs
- Live metrics visualizations for naive vs optimized pipelines

## 1. High-Level Architecture

The app is a single-page React app with no route-based navigation.

Flow:

1. `main.tsx` mounts `App.tsx`.
2. `App.tsx` renders `Dashboard.tsx`.
3. `Dashboard.tsx` composes UI sections and wires custom hooks.
4. Hooks manage WebSocket lifecycles, reconnection, and live state updates.
5. Components render state and expose user actions back to hooks.

Main entry files:

- `src/main.tsx`
- `src/App.tsx`
- `src/components/Dashboard.tsx`

## 2. Component Overview

### Dashboard (`src/components/Dashboard.tsx`)

Central orchestration component.

Responsibilities:

- Holds top-level UI state:
  - selected query
  - active tab (`main` or `graphs`)
  - camera active flag
  - admin token (from localStorage)
- Handles admin login/logout against backend HTTP endpoint
- Connects custom hooks:
  - `useWebSockets` (camera + job reset)
  - `useMetricsWebSocket` (metrics stream)
  - `useServerLogs` (admin logs)
  - `useQueryQueue` (query queue + admin queue controls)
- Controls visibility by role:
  - non-admin users can select/submit queries
  - admin users additionally get video preview, status indicators, camera controls, logs, and queue admin actions

### QuerySelector (`src/components/QuerySelector.tsx`)

- Defines preset query IDs and descriptions.
- Emits selected query ID back to `Dashboard`.

### QueuePanel (`src/components/QueuePanel.tsx`)

- Shows active query and upcoming queue.
- Allows manual query description submission.
- Supports drag-and-drop reorder for admins (via dnd-kit).
- Supports admin remove/clear queue actions.

### LoginPanel (`src/components/LoginPanel.tsx`)

- Small admin auth UI.
- Exchanges password for token through `/admin-login`.
- Token is persisted to localStorage and used by admin-protected sockets.

### ControlPanel (`src/components/ControlPanel.tsx`)

- Admin-only actions:
  - start/stop camera
  - resubmit naive/optimized/all jobs

### LogsPanel (`src/components/LogsPanel.tsx`)

- Admin-only real-time log console.
- Auto-scroll behavior with pause when user scrolls up.

### ConnectionStatus (`src/components/ConnectionStatus.tsx`)

- Traffic-light status chips for socket groups.
- Uses aggregated connection status from hooks.

### VideoPreview (`src/components/VideoPreview.tsx`)

- Admin-only query description + demo video block.
- Loads `/public/<query-id>.mp4` assets.

### MetricsPlots (`src/components/MetricsPlots.tsx`)

- Uses Plotly for streaming charts.
- Compares naive vs optimized behavior over a rolling window.
- Renders:
  - latency
  - rolling FPS
  - synchronized LLM call counts
  - frame lag

## 3. Hook Overview

### reconnectingWebSocket (`src/hooks/reconnectingWebSocket.ts`)

Core utility used by all live hooks.

- Auto-reconnect with fixed backoff
- Exposes `send` and `close`
- Emits connection status: `connecting`, `connected`, `disconnected`
- Provides `aggregateStatus` helper for grouped indicators

### backendUrls (`src/hooks/backendUrls.ts`)

Central backend URL builder.

- Computes defaults from current browser host/protocol
- Allows overrides via env vars
- Exposes WebSocket and HTTP base URLs plus URL helpers

### useControlWebSockets (`src/hooks/useControlWebSockets.ts`)

Admin-protected control channels:

- `/send-video?token=...`
- `/job-reset?token=...`

Key behavior:

- keeps desired camera state in refs
- queues resubmit commands if temporarily disconnected
- flushes queued commands after reconnect

### useMetricsWebSocket (`src/hooks/useMetricsWebSocket.ts`)

Live metrics ingestion from:

- `/ws-naive`
- `/ws-optimised`
- `/ws-frame-lag`

Provides:

- raw latency streams (naive/optimized)
- rolling FPS streams
- synchronized LLM-window stream by frame ID
- frame lag stream
- aggregate server connection status

### useServerLogs (`src/hooks/useServerLogs.ts`)

Admin-protected log stream from:

- `/ws-logs?token=...`

Maintains a bounded in-memory log list for UI rendering.

### useQueryQueue (`src/hooks/useQueryQueue.ts`)

Queue management channels:

- `/submit-query`
- `/ws-queue`
- `/ws-queue-admin?token=...` (admin)

Provides:

- queue state + queue connection status
- submit preset/manual query actions
- submit pending/error state
- admin queue mutation actions (move/remove/clear)

## 4. Data and Control Flow

### Query submission path

1. User picks a preset query in `QuerySelector` or writes a manual query in `QueuePanel`.
2. `Dashboard` calls queue hook action.
3. `useQueryQueue` sends payload over `/submit-query`.
4. Backend responds with updated queue state (or error).
5. `QueuePanel` re-renders from new state.

### Admin control path

1. Admin logs in from `LoginPanel`.
2. Token is stored and passed to admin-only hooks.
3. `ControlPanel` emits camera/job actions.
4. `useControlWebSockets` sends commands and retries after reconnect if needed.
5. `LogsPanel` displays backend feedback streamed from `/ws-logs`.

### Metrics path

1. `useMetricsWebSocket` listens to metrics sockets.
2. Hook validates/parses data and computes rolling derived series.
3. `MetricsPlots` renders side-by-side naive/optimized trends.

## 5. Environment Variables and Parent Directory Integration

This frontend can read env values from the parent directory, not only from `frontend/`.

- `vite.config.ts` sets:
  - `envDir: '..'`
  - `envPrefix: ['VITE_', 'SERVER_', 'CAMERA_', 'QUEUE_']`

That means environment files in the project root (parent of `frontend/`) are available to Vite, and variables with `SERVER_` and `QUEUE_` prefixes are exposed to the client bundle.

Variables currently used by `backendUrls.ts`:

- `SERVER_PORT` (default `6981`)
- `SERVER_WS_URL`
- `SERVER_HTTP_URL`
- `QUEUE_WS_URL`

If these are not provided, the frontend falls back to:

- current browser hostname
- ws/wss based on protocol
- default ports above

## 6. Directory Map (Frontend)

- `src/components/` - UI building blocks and orchestration
- `src/hooks/` - WebSocket/data/state logic
- `src/styles/` - CSS modules for component styling
- `public/` - static media assets (logos/videos)
- `vite.config.ts` - Vite config and env loading behavior

## 7. Local Development

From `frontend/`:

```bash
npm install
npm run dev
```

Useful scripts:

- `npm run dev` - Vite dev server
- `npm run build` - Type check and production build
- `npm run preview` - Preview built app
- `npm run lint` - ESLint

## 8. Notes

- The app currently uses tabbed sections rather than URL routing.
- Admin token is stored in localStorage under `samsaraAdminToken`.
- Some controls intentionally remain hidden for non-admin users.
