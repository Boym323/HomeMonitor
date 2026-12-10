<script lang="ts">
  import { onMount } from 'svelte';
  import uPlot from 'uplot';
  import 'uplot/dist/uPlot.min.css';

  type Point = [number, string | number | null];
  type GraphSeries = { metric: Record<string, string>; min?: Point[]; avg?: Point[]; max?: Point[] };
  type QueryResponse = { status: string; data?: { result?: GraphSeries[] }; error?: string };
  type DeviceStatus = { state: 'unknown' | 'available' | 'degraded' | 'unavailable' };
  type StatusResponse = { devices?: Record<string, DeviceStatus> };

  let metric = 'homemonitor_go_goroutines';
  let device = 'home-monitor';
  let kind: 'gauge' | 'counter' | 'state' = 'gauge';
  let period = '24h';
  let chartHost: HTMLDivElement;
  let chart: uPlot | undefined;
  let loading = false;
  let error = '';
  let deviceState: DeviceStatus['state'] = 'unknown';
  let seriesLabel = '';
  let controller: AbortController | undefined;
  let resizeObserver: ResizeObserver | undefined;
  let statusTimer: ReturnType<typeof setInterval> | undefined;

  async function loadDeviceStatus() {
    const target = device.trim();
    try {
      const response = await fetch('/api/v1/status', { headers: { Accept: 'application/json' } });
      if (!response.ok) throw new Error('status unavailable');
      const body = await response.json() as StatusResponse;
      if (target === device.trim()) deviceState = body.devices?.[target]?.state ?? 'unknown';
    } catch {
      if (target === device.trim()) deviceState = 'unknown';
    }
  }

  function deviceStateLabel(state: DeviceStatus['state']) {
    return ({ unknown: 'neznámý', available: 'dostupný', degraded: 'degradovaný', unavailable: 'nedostupný' })[state];
  }

  function destroyChart() {
    chart?.destroy();
    chart = undefined;
  }

  async function loadMetrics() {
    void loadDeviceStatus();
    controller?.abort();
    if (!device.trim()) {
      error = 'Pro zobrazení zadejte identifikátor jednoho zařízení.';
      loading = false;
      return;
    }
    controller = new AbortController();
    const requestController = controller;
    loading = true;
    error = '';
    try {
      const end = new Date();
      const start = new Date(end.getTime() - Number(period.slice(0, -1)) * (period.endsWith('d') ? 86_400_000 : 3_600_000));
      const params = new URLSearchParams({ metric, from: start.toISOString(), to: end.toISOString(), width: String(Math.max(2, Math.min(1500, Math.floor((chartHost?.clientWidth ?? 900) / 2)))) });
      params.set('device', device.trim());
      params.set('kind', kind);
      const response = await fetch(`/api/v1/metrics?${params}`, { signal: controller.signal, headers: { Accept: 'application/json' } });
      if (!response.ok) throw new Error(response.status === 503 ? 'Úložiště metrik není dostupné.' : `Dotaz selhal (HTTP ${response.status}).`);
      const body = await response.json() as QueryResponse;
      const first = body.data?.result?.find((row) => row.avg?.length);
      if (!first?.avg?.length) {
        destroyChart();
        seriesLabel = '';
        error = 'Pro zvolené období nejsou k dispozici žádné vzorky.';
        return;
      }
      const x = first.avg.map(([timestamp]) => Number(timestamp));
      const values = (points?: Point[]) => new Map((points ?? []).map(([timestamp, value]) => [Number(timestamp), value === null || value === 'NaN' ? Number.NaN : Number(value)]));
      const minValues = values(first.min);
      const avgValues = values(first.avg);
      const maxValues = values(first.max);
      const align = (source: Map<number, number>) => x.map((timestamp) => source.get(timestamp) ?? Number.NaN);
      const unit = first.metric.homemonitor_unit;
      seriesLabel = Object.entries(first.metric).filter(([key]) => !['__name__', 'device', 'collector', 'homemonitor_kind', 'homemonitor_unit'].includes(key)).map(([key, value]) => `${key}=${value}`).join(', ');
      destroyChart();
      const dark = window.matchMedia('(prefers-color-scheme: dark)').matches;
      const axisStroke = dark ? '#b6c4ce' : '#627586';
      const gridStroke = dark ? '#354654' : '#dfe6ec';
      const chartSeries = kind === 'counter'
        ? [{}, { label: 'Přírůstek / interval', stroke: '#1677c8', width: 2, points: { show: false } }]
        : kind === 'state'
          ? [{}, { label: 'Stav / poslední hodnota', stroke: '#1677c8', width: 2, points: { show: false }, paths: uPlot.paths.stepped?.({ align: 1 }) }]
          : [
          {},
          { label: 'Průměr', stroke: '#1677c8', width: 2, points: { show: false } },
          { label: 'Minimum', stroke: '#29936a', width: 1, points: { show: false } },
          { label: 'Maximum', stroke: '#d97706', width: 1, points: { show: false } },
        ];
      const chartData: uPlot.AlignedData = kind === 'counter' || kind === 'state'
        ? [x, align(avgValues)]
        : [x, align(avgValues), align(minValues), align(maxValues)];
      chart = new uPlot({
        width: Math.max(320, chartHost.clientWidth),
        height: 300,
        scales: { x: { time: true } },
        series: chartSeries,
        axes: [
          { stroke: axisStroke, grid: { stroke: gridStroke, width: 1 } },
          { label: unit ? `Hodnota (${unit})` : 'Hodnota', labelSize: 32, stroke: axisStroke, grid: { stroke: gridStroke, width: 1 } },
        ],
        cursor: { drag: { x: true, y: false, setScale: true } },
        legend: { show: true },
      }, chartData, chartHost);
    } catch (cause) {
      if (cause instanceof DOMException && cause.name === 'AbortError') return;
      error = cause instanceof Error ? cause.message : 'Metriky se nepodařilo načíst.';
    } finally {
      if (controller === requestController) loading = false;
    }
  }

  onMount(() => {
    resizeObserver = new ResizeObserver(() => {
      if (chart && chartHost) chart.setSize({ width: Math.max(320, chartHost.clientWidth), height: 300 });
    });
    if (chartHost) resizeObserver.observe(chartHost);
    void loadMetrics();
    void loadDeviceStatus();
    statusTimer = setInterval(() => { void loadDeviceStatus(); }, 30_000);
    return () => { controller?.abort(); resizeObserver?.disconnect(); if (statusTimer) clearInterval(statusTimer); destroyChart(); };
  });
</script>

<svelte:head>
  <title>HomeMonitor – přehled metrik</title>
  <meta name="description" content="Vývojový přehled časových řad HomeMonitoru." />
</svelte:head>

<main>
  <header>
    <div>
      <p class="eyebrow">DEV · 0.1.0</p>
      <h1>HomeMonitor</h1>
      <p class="intro">Přehled časových řad a stavu sběru</p>
    </div>
    <span class="status"><span aria-hidden="true"></span> Vývojový pilot</span>
  </header>

  <section class="panel" aria-labelledby="chart-title">
    <form on:submit|preventDefault={loadMetrics}>
      <label>Metrika
        <input bind:value={metric} maxlength="128" pattern="[A-Za-z_:][A-Za-z0-9_:]*" required aria-label="Název metriky" />
      </label>
      <label>Zařízení
        <input bind:value={device} maxlength="128" pattern="[A-Za-z0-9_.:-]+" required aria-label="Identifikátor zařízení" />
      </label>
      <label>Období
        <select bind:value={period} aria-label="Časové období">
          <option value="24h">24 hodin</option>
          <option value="7d">7 dní</option>
          <option value="30d">30 dní</option>
          <option value="365d">1 rok</option>
        </select>
      </label>
      <label>Typ hodnoty
        <select bind:value={kind} aria-label="Typ hodnoty">
          <option value="gauge">Průběžná hodnota</option>
          <option value="counter">Čítač – přírůstek</option>
          <option value="state">Stav – poslední hodnota</option>
        </select>
      </label>
      <button type="submit" disabled={loading}>{loading ? 'Načítám…' : 'Zobrazit'}</button>
    </form>
    <div class="chart-heading">
      <div><h2 id="chart-title">{metric}</h2><p>{seriesLabel || 'Časový průběh hodnoty'}</p><p class="device-state">Stav zařízení {device}: {deviceStateLabel(deviceState)}</p></div>
      <span class="range">{period === '24h' ? 'Posledních 24 hodin' : period === '7d' ? 'Posledních 7 dní' : period === '30d' ? 'Posledních 30 dní' : 'Poslední rok'}</span>
    </div>
    <div class="chart" bind:this={chartHost} role="img" aria-label={kind === 'counter' ? 'Přírůstek čítače v každém intervalu' : kind === 'state' ? 'Poslední stavová hodnota v každém intervalu' : 'Časový graf průměru, minima a maxima'}></div>
    {#if error}<p class="message" role="status">{error}</p>{/if}
  </section>
  <footer>{kind === 'counter' ? 'Čítač zobrazuje reset-aware přírůstek v každém intervalu.' : kind === 'state' ? 'Stav zobrazuje poslední hodnotu v intervalu.' : 'Graf zobrazuje průměr, minimum a maximum.'} Chybějící vzorky zůstávají mezerou. Data se načítají z lokální instance VictoriaMetrics.</footer>
</main>

<style>
  :global(*) { box-sizing: border-box; }
  :global(body) { margin: 0; min-width: 20rem; min-height: 100vh; color: #17212b; background: #f3f6f9; font: 1rem/1.5 system-ui, sans-serif; }
  main { max-width: 76rem; margin: 0 auto; padding: 2rem clamp(1rem, 4vw, 3rem); }
  header { display: flex; justify-content: space-between; align-items: center; gap: 1rem; margin: 1rem 0 2rem; }
  h1 { margin: 0; font-size: clamp(1.7rem, 4vw, 2.4rem); letter-spacing: -.03em; }
  .eyebrow { margin: 0; color: #587085; font-size: .75rem; font-weight: 700; letter-spacing: .12em; }
  .intro { margin: .25rem 0 0; color: #526576; }
  .status { white-space: nowrap; border: 1px solid #c9d8e4; border-radius: 2rem; padding: .45rem .8rem; color: #33566d; background: #fff; font-size: .85rem; }
  .status span { display: inline-block; width: .55rem; height: .55rem; margin-right: .4rem; border-radius: 50%; background: #4a9a69; }
  .panel { padding: clamp(1rem, 3vw, 1.6rem); border: 1px solid #dfe6ec; border-radius: 1rem; background: #fff; box-shadow: 0 .4rem 1.5rem #2436470a; }
  form { display: grid; grid-template-columns: minmax(11rem, 1.4fr) minmax(9rem, 1fr) minmax(8rem, .7fr) minmax(10rem, 1fr) auto; align-items: end; gap: .8rem; }
  label { display: grid; gap: .35rem; color: #445869; font-size: .82rem; font-weight: 600; }
  input, select, button { min-height: 2.7rem; border: 1px solid #c8d3dd; border-radius: .5rem; padding: .55rem .7rem; background: #fff; color: #17212b; font: inherit; }
  button { border-color: #176ead; color: #fff; background: #176ead; font-weight: 650; cursor: pointer; }
  button:disabled { opacity: .65; cursor: wait; }
  :focus-visible { outline: 3px solid #72b8ee; outline-offset: 2px; }
  .chart-heading { display: flex; justify-content: space-between; align-items: start; gap: 1rem; margin: 2rem 0 .5rem; }
  h2 { margin: 0; font-size: 1.15rem; }
  .chart-heading p, .range { margin: .2rem 0 0; color: #627586; font-size: .85rem; }
  .device-state { font-weight: 600; }
  .range { white-space: nowrap; }
  .chart { min-height: 18rem; width: 100%; }
  .message { color: #8a421e; padding: .7rem; border-radius: .5rem; background: #fff5e9; }
  footer { padding: 1.2rem .2rem; color: #627586; font-size: .82rem; }
  @media (max-width: 760px) { form { grid-template-columns: 1fr 1fr; } header { align-items: start; } .chart-heading { display: block; } .range { display: block; margin-top: .5rem; } }
  @media (max-width: 440px) { form { grid-template-columns: 1fr; } .status { font-size: .75rem; } }
  @media (prefers-color-scheme: dark) { :global(body) { color: #e8edf2; background: #111a22; } .panel, .status { color: #e8edf2; background: #1b2833; border-color: #354654; } .intro, .chart-heading p, .range, footer, label { color: #b6c4ce; } input, select { color: #e8edf2; background: #111a22; border-color: #526575; } }
</style>
