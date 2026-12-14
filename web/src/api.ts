export type CollectorRun = {
  last_run?: string;
  last_success?: string;
  queue_lag_ms?: number;
  failures: number;
  running: boolean;
  collector_error: boolean;
  storage_error: boolean;
  sample_count: number;
  missed_runs: number;
  queue_saturated: number;
};
export type DeviceState = { state: 'unknown' | 'available' | 'degraded' | 'unavailable'; collectors: number; failed: number; last_success?: string };
export type Incident = { id?: string; rule_id?: string; collector?: string; device?: string; metric?: string; unit?: string; severity?: string; state?: string; started_at?: string; resolved_at?: string | null; value?: number };
export type MetricInfo = { name: string; device: string; unit: string; kind: 'gauge' | 'counter' | 'state'; last_value: number | null; last_at?: string; last_sample_at?: string };
export type RuntimeStatus = {
  data_source?: 'live' | 'synthetic';
  collectors?: Record<string, CollectorRun>;
  devices?: Record<string, DeviceState>;
  incidents?: Incident[];
  incident_journal_error?: boolean;
  system?: { version?: string; cpu_percent?: number; heap_alloc_bytes?: number; heap_sys_bytes?: number; resident_bytes?: number; goroutines?: number; data_directory_free_bytes?: number; data_directory_total_bytes?: number };
  metric_queue?: { pending_batches?: number; pending_bytes?: number; capacity_bytes?: number; oldest_batch_age_seconds?: number; retries?: number; dropped_batches?: number; last_success?: string; delivery_error?: boolean; uncertain?: boolean };
};
export type IncidentHistory = { incidents: Incident[] };

export async function getJSON<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = await fetch(path, { headers: { Accept: 'application/json' }, signal });
  if (!response.ok) throw new Error(response.status === 503 ? 'Služba nebo databáze je nedostupná.' : `Požadavek selhal (HTTP ${response.status}).`);
  return response.json() as Promise<T>;
}
