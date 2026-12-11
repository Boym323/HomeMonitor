export type Point = [number, string | number | null];
export type GraphSeries = { metric: Record<string, string>; min?: Point[]; avg?: Point[]; max?: Point[] };
export type ChartDataset = { label: string; avg: number[]; min: number[]; max: number[] };
export type PreparedChart = { x: number[]; datasets: ChartDataset[]; hasSamples: boolean };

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
      return x.map((timestamp) => byTime.get(timestamp) ?? Number.NaN);
    };
    return { label, avg: align(row.avg), min: align(row.min), max: align(row.max) };
  });
  return { x, datasets, hasSamples: datasets.length > 0 };
}
