import { useCallback, useEffect, useRef, useState } from 'react';
import {
  createReconnectingWebSocket,
  aggregateStatus,
  type ConnStatus,
} from './reconnectingWebSocket';
import { serverWsBase, wsUrl } from './backendUrls';

const WINDOW_SIZE = 100;
const MAX_GRAPH_POINTS = 100;

export interface MetricData {
  time: number;
  frameId: number;
  value: number;
  llmCalled: boolean;
}

export interface RollingMetricData {
  time: number;
  value: number;
}

export interface LlmWindowData {
  time: number;
  naive: number;
  opt: number;
}

export interface FrameLagData {
  time: number;
  naiveLag: number;
  optLag: number;
}

/**
 * Calculates:
 *
 * FPS = number of frames / total latency
 *
 * This assumes latency is measured in seconds.
 */
class RollingFpsWindow {
  private readonly values: number[] = [];
  private totalLatency = 0;

  constructor(private readonly windowSize: number) {}

add(latency: number): number | null {
  if (!Number.isFinite(latency) || latency <= 0) {
    return null;
  }

  this.values.push(latency);
  this.totalLatency += latency;

  if (this.values.length > this.windowSize) {
    const removed = this.values.shift();

    if (removed !== undefined) {
      this.totalLatency -= removed;
    }
  }

  return this.values.length / this.totalLatency;
}

  reset(): void {
    this.values.length = 0;
    this.totalLatency = 0;
  }
}

/**
 * Counts how many of the latest N frames called the LLM.
 */
class RollingLlmWindow {
  private readonly values: number[] = [];
  private totalCalls = 0;

  constructor(private readonly windowSize: number) {}

add(llmCalled: boolean): number {
  const value = llmCalled ? 1 : 0;

  this.values.push(value);
  this.totalCalls += value;

  if (this.values.length > this.windowSize) {
    const removed = this.values.shift();

    if (removed !== undefined) {
      this.totalCalls -= removed;
    }
  }

  return this.totalCalls;
}

  reset(): void {
    this.values.length = 0;
    this.totalCalls = 0;
  }
}

function parseFrameId(data: Record<string, unknown>): number | null {
  const frameId = Number(data.frame_id ?? data.time);

  return Number.isFinite(frameId) ? frameId : null;
}

function parseBoolean(value: unknown): boolean {
  return (
    value === true ||
    value === 1 ||
    String(value).toLowerCase() === 'true'
  );
}

function appendLimited<T>(
  previous: T[],
  item: T,
  limit = MAX_GRAPH_POINTS,
): T[] {
  return [...previous.slice(-(limit - 1)), item];
}

export function useMetricsWebSocket() {
  // Raw latency data
  const [naiveData, setNaiveData] = useState<MetricData[]>([]);
  const [optData, setOptData] = useState<MetricData[]>([]);

  // Calculated rolling FPS
  const [naiveFpsData, setNaiveFpsData] =
    useState<RollingMetricData[]>([]);

  const [optFpsData, setOptFpsData] =
    useState<RollingMetricData[]>([]);

  // Combined synchronized LLM graph
  const [llmWindowData, setLlmWindowData] =
    useState<LlmWindowData[]>([]);

  // Frame lag from server.py
  const [frameLagData, setFrameLagData] =
    useState<FrameLagData[]>([]);

  const [serverStatus, setServerStatus] =
    useState<ConnStatus>('connecting');

  const statuses = useRef<
    Record<'naive' | 'opt' | 'lag', ConnStatus>
  >({
    naive: 'connecting',
    opt: 'connecting',
    lag: 'connecting',
  });

  /*
   * Rolling calculators must use refs.
   *
   * Changing these objects should not directly cause a React render.
   */
  const naiveFpsWindow = useRef(
    new RollingFpsWindow(WINDOW_SIZE),
  );

  const optFpsWindow = useRef(
    new RollingFpsWindow(WINDOW_SIZE),
  );

  // const naiveLlmWindow = useRef(
  //   new RollingLlmWindow(WINDOW_SIZE),
  // );

  const optFramesSeen = useRef(0);
  const optLlmWindow = useRef(
    new RollingLlmWindow(WINDOW_SIZE),
  );

  /*
   * LLM results are temporarily stored by frame ID.
   *
   * Optimised normally reaches a frame before naive does. A point is added
   * to the graph only when both streams have produced the rolling result
   * for the same frame.
   */
  // const naiveLlmByFrame = useRef(new Map<number, number>());
  // const optLlmByFrame = useRef(new Map<number, number>());
  // const emittedLlmFrames = useRef(new Set<number>());

  const updateStatus = useCallback(
    (
      key: 'naive' | 'opt' | 'lag',
      status: ConnStatus,
    ) => {
      statuses.current[key] = status;

      setServerStatus(
        aggregateStatus(Object.values(statuses.current)),
      );
    },
    [],
  );

  // const flushSynchronizedLlmPoints = useCallback(() => {
  //   const readyFrames = [...naiveLlmByFrame.current.keys()]
  //     .filter(
  //       (frameId) =>
  //         optLlmByFrame.current.has(frameId) &&
  //         !emittedLlmFrames.current.has(frameId),
  //     )
  //     .sort((a, b) => a - b);

  //   if (readyFrames.length === 0) {
  //     return;
  //   }

  //   const newPoints: LlmWindowData[] = [];

  //   for (const frameId of readyFrames) {
  //     const naive = naiveLlmByFrame.current.get(frameId);
  //     const opt = optLlmByFrame.current.get(frameId);

  //     if (naive === undefined || opt === undefined) {
  //       continue;
  //     }

  //     newPoints.push({
  //       time: frameId,
  //       naive,
  //       opt,
  //     });

  //     emittedLlmFrames.current.add(frameId);

  //     // The values are no longer needed after being emitted.
  //     naiveLlmByFrame.current.delete(frameId);
  //     optLlmByFrame.current.delete(frameId);
  //   }

  //   if (newPoints.length === 0) {
  //     return;
  //   }

  //   setLlmWindowData((previous) =>
  //     [...previous, ...newPoints]
  //       .sort((a, b) => a.time - b.time)
  //       .slice(-MAX_GRAPH_POINTS),
  //   );
  // }, []);

  useEffect(() => {
    const naiveWs = createReconnectingWebSocket(
      wsUrl(serverWsBase, '/ws-naive'),
      {
        onStatus: (status) =>
          updateStatus('naive', status),

        onMessage: (event) => {
          try {
            const data = JSON.parse(
              event.data,
            ) as Record<string, unknown>;

            const frameId = parseFrameId(data);
            const latency = Number(data.value);

            if (
              frameId === null ||
              !Number.isFinite(latency) ||
              latency <= 0
            ) {
              return;
            }

            /*
             * The naive pipeline normally calls the LLM for every frame.
             * When llm_called is absent, default to true.
             */
            const llmCalled =
              data.llm_called === undefined
                ? true
                : parseBoolean(data.llm_called);

            const parsed: MetricData = {
              time: frameId,
              frameId,
              value: latency,
              llmCalled,
            };

            setNaiveData((previous) =>
              appendLimited(previous, parsed),
            );

            const rollingFps =
              naiveFpsWindow.current.add(latency);

            if (rollingFps !== null) {
              setNaiveFpsData((previous) =>
                appendLimited(previous, {
                  time: frameId,
                  value: rollingFps,
                }),
              );
            }

            // const rollingLlmCalls =
            //   naiveLlmWindow.current.add(llmCalled);

            // if (rollingLlmCalls !== null) {
            //   // Emit only when both pipelines have the same frameId, so lines stay aligned.
            //   naiveLlmByFrame.current.set(
            //     frameId,
            //     rollingLlmCalls,
            //   );

            //   flushSynchronizedLlmPoints();
            // }
          } catch (error) {
            console.error(
              'Failed to process naive metric:',
              error,
            );
          }
        },
      },
    );

    const optWs = createReconnectingWebSocket(
      wsUrl(serverWsBase, '/ws-optimised'),
      {
        onStatus: (status) =>
          updateStatus('opt', status),

        onMessage: (event) => {
          try {
            const data = JSON.parse(
              event.data,
            ) as Record<string, unknown>;

            const frameId = parseFrameId(data);
            const latency = Number(data.value);

            if (
              frameId === null ||
              !Number.isFinite(latency) ||
              latency <= 0
            ) {
              return;
            }

            const llmCalled = parseBoolean(
              data.llm_called,
            );

            const parsed: MetricData = {
              time: frameId,
              frameId,
              value: latency,
              llmCalled,
            };

            setOptData((previous) =>
              appendLimited(previous, parsed),
            );

            const rollingFps =
              optFpsWindow.current.add(latency);

            if (rollingFps !== null) {
              setOptFpsData((previous) =>
                appendLimited(previous, {
                  time: frameId,
                  value: rollingFps,
                }),
              );
            }

const optCalls =
  optLlmWindow.current.add(llmCalled);

optFramesSeen.current += 1;

const naiveCalls = Math.min(
  optFramesSeen.current,
  WINDOW_SIZE,
);

setLlmWindowData((previous) =>
  appendLimited(previous, {
    time: frameId,
    naive: naiveCalls,
    opt: optCalls,
  }),
);
          } catch (error) {
            console.error(
              'Failed to process optimised metric:',
              error,
            );
          }
        },
      },
    );

    const frameLagWs = createReconnectingWebSocket(
      wsUrl(serverWsBase, '/ws-frame-lag'),
      {
        onStatus: (status) =>
          updateStatus('lag', status),

        onMessage: (event) => {
          try {
            const data = JSON.parse(
              event.data,
            ) as Record<string, unknown>;

            const time = Number(data.time);
            const naiveLag = Number(data.naive_lag);
            const optLag = Number(data.opt_lag);

            if (
              !Number.isFinite(time) ||
              !Number.isFinite(naiveLag) ||
              !Number.isFinite(optLag)
            ) {
              return;
            }

            const parsed: FrameLagData = {
              time,
              naiveLag,
              optLag,
            };

            setFrameLagData((previous) =>
              appendLimited(previous, parsed),
            );
          } catch (error) {
            console.error(
              'Failed to process frame lag:',
              error,
            );
          }
        },
      },
    );

    return () => {
      naiveWs.close();
      optWs.close();
      frameLagWs.close();
    };
  }, [ updateStatus]);

  return {
    naiveData,
    optData,
    naiveFpsData,
    optFpsData,
    llmWindowData,
    frameLagData,
    serverStatus,
  };
}