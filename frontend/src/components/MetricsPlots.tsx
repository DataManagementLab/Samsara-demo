// frontend/src/components/MetricsPlots.tsx

import { useMemo } from 'react';
import Plot from 'react-plotly.js';
import type { Layout } from 'plotly.js';
import styles from '../styles/MetricsPlots.module.css';

import type {
  MetricData,
  RollingMetricData,
  LlmWindowData,
  FrameLagData,
} from '../hooks/useMetricsWebSocket';

interface MetricsPlotsProps {
  naiveData: MetricData[];
  optData: MetricData[];

  naiveFpsData: RollingMetricData[];
  optFpsData: RollingMetricData[];

  llmWindowData: LlmWindowData[];
  frameLagData: FrameLagData[];
}

const RECENT_WINDOW = 100;

type LatencyUnit = {
  factor: number;
  label: string;
};

function percentile(values: number[], p: number): number {
  if (values.length === 0) {
    return 0;
  }

  const sorted = [...values].sort((a, b) => a - b);

  const index = Math.min(
    sorted.length - 1,
    Math.max(0, Math.floor((sorted.length - 1) * p)),
  );

  return sorted[index];
}

function getLatencyValues(data: MetricData[]): number[] {
  return data
    .slice(-RECENT_WINDOW)
    .map((item) => item.value)
    .filter((value) => Number.isFinite(value) && value > 0);
}

function getRollingValues(data: RollingMetricData[]): number[] {
  return data
    .slice(-RECENT_WINDOW)
    .map((item) => item.value)
    .filter((value) => Number.isFinite(value) && value >= 0);
}

function getLatencyUnit(valuesSeconds: number[]): LatencyUnit {
  const maxLatency =
    valuesSeconds.length > 0
      ? Math.max(...valuesSeconds)
      : 0;

  if (maxLatency < 0.001) {
    return {
      factor: 1_000_000,
      label: 'Latency (µs)',
    };
  }

  if (maxLatency < 1) {
    return {
      factor: 1_000,
      label: 'Latency (ms)',
    };
  }

  return {
    factor: 1,
    label: 'Latency (s)',
  };
}

function getYAxisMax(
  values: number[],
  fallback = 10,
): number {
  if (values.length === 0) {
    return fallback;
  }

  const p90 = percentile(values, 0.9);
  const hardMax = Math.max(...values);
  const softUpper = p90 * 1.25;

  return Math.max(
    1,
    Math.min(hardMax * 1.1, softUpper),
  );
}

export function MetricsPlots({
  naiveData,
  optData,
  naiveFpsData,
  optFpsData,
  llmWindowData,
  frameLagData,
}: MetricsPlotsProps) {
  const naiveLatencyValues = useMemo(
    () => getLatencyValues(naiveData),
    [naiveData],
  );

  const optLatencyValues = useMemo(
    () => getLatencyValues(optData),
    [optData],
  );

  const combinedLatencyValues = useMemo(
    () => [
      ...naiveLatencyValues,
      ...optLatencyValues,
    ],
    [naiveLatencyValues, optLatencyValues],
  );

  const globalLatencyUnit = useMemo(
    () => getLatencyUnit(combinedLatencyValues),
    [combinedLatencyValues],
  );

const globalLatencyMax = useMemo(() => {
  const scaledValues = combinedLatencyValues
    .map(
      (value) =>
        value * globalLatencyUnit.factor,
    )
    .filter(
      (value) =>
        Number.isFinite(value) && value >= 0,
    );

  if (scaledValues.length === 0) {
    return 100;
  }

  return Math.max(...scaledValues) * 1.1;
}, [
  combinedLatencyValues,
  globalLatencyUnit.factor,
]);

  const naiveFpsValues = useMemo(
    () => getRollingValues(naiveFpsData),
    [naiveFpsData],
  );

  const optFpsValues = useMemo(
    () => getRollingValues(optFpsData),
    [optFpsData],
  );

  const globalFpsMax = useMemo(
    () =>
      Math.max(
        getYAxisMax(naiveFpsValues),
        getYAxisMax(optFpsValues),
      ),
    [naiveFpsValues, optFpsValues],
  );

  const frameLagMax = useMemo(() => {
    const values = frameLagData.flatMap(
      (item) => [
        item.naiveLag,
        item.optLag,
      ],
    );

    return getYAxisMax(values, 100);
  }, [frameLagData]);

  const layoutBase: Partial<Layout> = {
    font: {
      size: 13,
      color: '#4a4d51',
    },
    margin: {
      l: 60,
      r: 20,
      t: 50,
      b: 45,
    },
    autosize: true,
    plot_bgcolor: '#ffffff',
    paper_bgcolor: '#ffffff',
    showlegend: false,
  };

  const commonXAxis = {
    title: {
      text: 'Frame',
      font: { color: '#4a4d51' },
    },
    showgrid: false,
    zeroline: false,
    linecolor: '#cbd5e1',
    linewidth: 1,
    tickfont: {
      color: '#4a4d51',
    },
  };

  const getLatencyLayout = (
    title: string,
  ): Partial<Layout> => ({
    ...layoutBase,
    title: {
      text: title,
      font: {
        color: '#4a4d51',
        size: 15,
      },
    },
    xaxis: commonXAxis,
yaxis: {
  type: 'linear',
  range: [0, globalLatencyMax],
  title: {
    text: globalLatencyUnit.label,
    font: { color: '#4a4d51' },
  },
  showgrid: false,
  zeroline: false,
  linecolor: '#cbd5e1',
  linewidth: 1,
  tickfont: {
    color: '#4a4d51',
  },
},
  });

  const getFpsLayout = (
    title: string,
  ): Partial<Layout> => ({
    ...layoutBase,
    title: {
      text: title,
      font: {
        color: '#4a4d51',
        size: 15,
      },
    },
    xaxis: commonXAxis,
    yaxis: {
      title: {
        text: 'FPS',
        font: { color: '#4a4d51' },
      },
      range: [0, globalFpsMax],
      showgrid: false,
      zeroline: false,
      linecolor: '#cbd5e1',
      linewidth: 1,
      tickfont: {
        color: '#4a4d51',
      },
    },
  });

  const llmLayout: Partial<Layout> = {
    ...layoutBase,
    title: {
      text: 'LLM Calls in Last 100 Frames',
      font: {
        color: '#4a4d51',
        size: 15,
      },
    },
    showlegend: true,
     legend: {
  orientation: 'v',
  x: 1,
  xanchor: 'right',
  y: 1.5,
  yanchor: 'top',
},
    xaxis: commonXAxis,
    yaxis: {
      title: {
        text: 'LLM Calls',
        font: { color: '#4a4d51' },
      },
      range: [0, 105],
      showgrid: false,
      zeroline: false,
      linecolor: '#cbd5e1',
      linewidth: 1,
      tickfont: {
        color: '#4a4d51',
      },
    },
  };

  const frameLagLayout: Partial<Layout> = {
    ...layoutBase,
    title: {
      text: 'Frame Lag',
      font: {
        color: '#4a4d51',
        size: 15,
      },
    },
  //     margin: {
  //   l: 60,
  //   r: 20,
  //   t: 90,
  //   b: 45,
  // },
    showlegend: true,
    legend: {
  orientation: 'v',
  x: 1,
  xanchor: 'right',
  y: 1.5,
  yanchor: 'top',
},
    xaxis: commonXAxis,
    yaxis: {
      title: {
        text: 'Frames Behind',
        font: { color: '#4a4d51' },
      },
      range: [0, frameLagMax],
      showgrid: false,
      zeroline: false,
      linecolor: '#cbd5e1',
      linewidth: 1,
      tickfont: {
        color: '#4a4d51',
      },
    },
  };

  const generateLatencyTrace = (
    data: MetricData[],
    color: string,
  ) => {
    const windowed = data.slice(-RECENT_WINDOW);

    return [
      {
        x: windowed.map(
          (item) => item.frameId,
        ),
        y: windowed.map(
          (item) =>
            item.value *
            globalLatencyUnit.factor,
        ),
        type: 'scatter' as const,
        mode: 'lines' as const,
        name: 'Latency',
        line: {
          color,
          width: 2,
        },
      },
    ];
  };

  const generateFpsTrace = (
    data: RollingMetricData[],
    color: string,
  ) => {
    const windowed = data.slice(-RECENT_WINDOW);

    return [
      {
        x: windowed.map(
          (item) => item.time,
        ),
        y: windowed.map(
          (item) => item.value,
        ),
        type: 'scatter' as const,
        mode: 'lines' as const,
        name: 'FPS',
        line: {
          color,
          width: 2,
        },
      },
    ];
  };

  const generateLlmTraces = (
    data: LlmWindowData[],
  ) => {
    const windowed = data.slice(-RECENT_WINDOW);

    return [
      {
        x: windowed.map(
          (item) => item.time,
        ),
        y: windowed.map(
          (item) => item.naive,
        ),
        type: 'scatter' as const,
        mode: 'lines' as const,
        name: 'Naive',
        line: {
          color: '#ef4444',
          width: 2,
        },
      },
      {
        x: windowed.map(
          (item) => item.time,
        ),
        y: windowed.map(
          (item) => item.opt,
        ),
        type: 'scatter' as const,
        mode: 'lines' as const,
        name: 'Optimised',
        line: {
          color: '#3b82f6',
          width: 2,
        },
      },
    ];
  };

  const generateFrameLagTraces = (
    data: FrameLagData[],
  ) => {
    const windowed = data.slice(-RECENT_WINDOW);

    return [
      {
        x: windowed.map(
          (item) => item.time,
        ),
        y: windowed.map(
          (item) => item.naiveLag,
        ),
        type: 'scatter' as const,
        mode: 'lines' as const,
        name: 'Original - Naive',
        line: {
          color: '#ef4444',
          width: 2,
        },
      },
      {
        x: windowed.map(
          (item) => item.time,
        ),
        y: windowed.map(
          (item) => item.optLag,
        ),
        type: 'scatter' as const,
        mode: 'lines' as const,
        name: 'Original - Optimised',
        line: {
          color: '#3b82f6',
          width: 2,
        },
      },
    ];
  };

  return (
    <div className={styles.plotsLayout}>
      <div className={styles.plotColumn}>
        <h4>NAIVE (SLOW)</h4>

        {/* Row 1: Naive latency */}
        <div className={styles.plotCard}>
          <Plot
            data={generateLatencyTrace(
              naiveData,
              '#ef4444',
            )}
            layout={getLatencyLayout(
              'Latency (lower is better)',
            )}
            useResizeHandler
            style={{
              width: '100%',
              height: '100%',
            }}
            config={{
              responsive: true,
              displaylogo: false,
            }}
          />
        </div>

        {/* Row 2: Naive rolling FPS */}
        <div className={styles.plotCard}>
          <Plot
            data={generateFpsTrace(
              naiveFpsData,
              '#10b981',
            )}
            layout={getFpsLayout(
              'FPS over Last 100 Frames (Higher is better)',
            )}
            useResizeHandler
            style={{
              width: '100%',
              height: '100%',
            }}
            config={{
              responsive: true,
              displaylogo: false,
            }}
          />
        </div>

        {/* Row 3: Combined LLM calls */}
        <div className={styles.plotCard}>
          <Plot
            data={generateLlmTraces(
              llmWindowData,
            )}
            layout={llmLayout}
            useResizeHandler
            style={{
              width: '100%',
              height: '100%',
            }}
            config={{
              responsive: true,
              displaylogo: false,
            }}
          />
        </div>
      </div>

      <div className={styles.plotColumn}>
        <h4>OPTIMISED (FAST)</h4>

        {/* Row 1: Optimised latency */}
        <div className={styles.plotCard}>
          <Plot
            data={generateLatencyTrace(
              optData,
              '#3b82f6',
            )}
            layout={getLatencyLayout(
              'Latency (lower is better)',
            )}
            useResizeHandler
            style={{
              width: '100%',
              height: '100%',
            }}
            config={{
              responsive: true,
              displaylogo: false,
            }}
          />
        </div>

        {/* Row 2: Optimised rolling FPS */}
        <div className={styles.plotCard}>
          <Plot
            data={generateFpsTrace(
              optFpsData,
              '#10b981',
            )}
            layout={getFpsLayout(
              'FPS over Last 100 Frames (Higher is better)',
            )}
            useResizeHandler
            style={{
              width: '100%',
              height: '100%',
            }}
            config={{
              responsive: true,
              displaylogo: false,
            }}
          />
        </div>

        {/* Row 3: Combined frame lag */}
        <div className={styles.plotCard}>
          <Plot
            data={generateFrameLagTraces(
              frameLagData,
            )}
            layout={frameLagLayout}
            useResizeHandler
            style={{
              width: '100%',
              height: '100%',
            }}
            config={{
              responsive: true,
              displaylogo: false,
            }}
          />
        </div>
      </div>
    </div>
  );
}