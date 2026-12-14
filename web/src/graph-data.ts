export type Point = [number, string | number | null];
export type GraphSeries = { metric: Record<string, string>; min?: Point[]; avg?: Point[]; max?: Point[] };
export type ChartDataset = { label: string; avg: (number | null)[]; min: (number | null)[]; max: (number | null)[] };
export type PreparedChart = { x: number[]; datasets: ChartDataset[]; hasSamples: boolean };
export type ChartSummary = { min: number; average: number; max: number; samples: number };

const hiddenLabels = new Set(['__name__', 'device', 'collector', 'homemonitor_kind', 'homemonitor_unit']);
const numeric = (value: string | number | null): number => value === null || value === 'NaN' ? Number.NaN : Number(value);

export function prepareChart(rows: GraphSeries[]): PreparedChart {
  const usable = rows.filter((row) => row.avg?.some(([, value]) => Number.isFinite(numeric(value))));
  const timestamps = new Set<number>();
  for (const row of usable) for (const [timestamp] of row.avg ?? []) timestamps.add(timestamp);
  const x = [...timestamps].sort((a, b) => a - b);
  const datasets = usable.map((row, index) => {
    const seriesLabel = Object.entries(row.metric).filter(([key]) => !hiddenLabels.has(key)).map(([key, value]) => `${key}=${value}`).join(', ');
    const label = seriesLabel || (usable.length === 1 ? 'Hodnota' : `Řada ${index + 1}`);
    const align = (points?: Point[]) => {
      const byTime = new Map((points ?? []).map(([timestamp, value]) => [timestamp, numeric(value)]));
      return x.map((timestamp) => {
        const value = byTime.get(timestamp);
        return value !== undefined && Number.isFinite(value) ? value : null;
      });
    };
    return { label, avg: align(row.avg), min: align(row.min), max: align(row.max) };
  });
  return { x, datasets, hasSamples: datasets.length > 0 };
}

export function summarizeChart(rows: GraphSeries[], kind: 'gauge' | 'counter' | 'state'): ChartSummary | null {
  const values = (points?: Point[]) => (points ?? []).map(([, value]) => numeric(value)).filter(Number.isFinite);
  const averages = rows.flatMap((row) => values(row.avg));
  if (!averages.length) return null;
  const minima = kind === 'gauge' ? rows.flatMap((row) => values(row.min)) : averages;
  const maxima = kind === 'gauge' ? rows.flatMap((row) => values(row.max)) : averages;
  const lows = minima.length ? minima : averages;
  const highs = maxima.length ? maxima : averages;
  return {
    min: lows.reduce((value, candidate) => Math.min(value, candidate), Number.POSITIVE_INFINITY),
    average: averages.reduce((sum, value) => sum + value, 0) / averages.length,
    max: highs.reduce((value, candidate) => Math.max(value, candidate), Number.NEGATIVE_INFINITY),
    samples: averages.length,
  };
}
