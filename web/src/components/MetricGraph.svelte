<script lang="ts">
  import { afterUpdate, onMount } from 'svelte';
  import uPlot from 'uplot';
  import 'uplot/dist/uPlot.min.css';
  import { prepareChart, summarizeChart, type GraphSeries } from '../graph-data';

  export let rows: GraphSeries[] = [];
  export let kind: 'gauge' | 'counter' | 'state' = 'gauge';
  export let unit = '';
  export let loading = false;
  export let error = '';
  let host: HTMLDivElement;
  let chart: uPlot | undefined;
  let resize: ResizeObserver | undefined;
  let lastRows: GraphSeries[] | undefined;
  $: summary = summarizeChart(rows, kind);

  function formatNumber(value: number) { return new Intl.NumberFormat('cs-CZ', { maximumSignificantDigits: 5 }).format(value); }

  function draw() {
    chart?.destroy(); chart = undefined;
    if (!host || loading || error || !rows.length) return;
    const prepared = prepareChart(rows);
    if (!prepared.hasSamples) return;
    const { x, datasets } = prepared;
    const dark = document.documentElement.dataset.theme === 'dark';
    const axis = dark ? '#9aabba' : '#64758b';
    const grid = dark ? '#2b394a' : '#e5ebf1';
    const colors = ['#3578f6', '#18a582', '#df8b36', '#a16be0', '#df5c7a', '#20a4bd'];
    const showPoints = (summary?.samples ?? 0) <= 100;
    const series: uPlot.Series[] = [{}];
    for (const [index, item] of datasets.entries()) {
      const color = colors[index % colors.length];
      if (kind === 'gauge') {
        series.push({ label: `${item.label} · průměr`, stroke: color, width: 2, points: { show: showPoints, size: 3 } });
        series.push({ label: `${item.label} · minimum`, stroke: color, width: 1, dash: [4, 3], points: { show: showPoints, size: 2 } });
        series.push({ label: `${item.label} · maximum`, stroke: color, width: 1, dash: [1, 3], points: { show: showPoints, size: 2 } });
      } else {
        series.push({ label: `${item.label} · ${kind === 'counter' ? 'přírůstek' : 'stav'}`, stroke: color, width: 2, points: { show: showPoints, size: 3 }, ...(kind === 'state' ? { paths: uPlot.paths.stepped?.({ align: 1 }) } : {}) });
      }
    }
    const aligned: uPlot.AlignedData = [x, ...datasets.flatMap((item) => kind === 'gauge' ? [item.avg, item.min, item.max] : [item.avg])];
    chart = new uPlot({
      width: Math.max(280, host.clientWidth), height: 330,
      scales: { x: { time: true } }, series,
      axes: [
        { stroke: axis, grid: { stroke: grid, width: 1 }, font: '12px system-ui' },
        { stroke: axis, grid: { stroke: grid, width: 1 }, label: unit ? `Hodnota (${unit})` : 'Hodnota', labelSize: 35, font: '12px system-ui' },
      ],
      cursor: { drag: { x: true, y: false, setScale: true } },
      legend: { show: true },
    }, aligned, host);
  }
  onMount(() => {
    resize = new ResizeObserver(() => chart?.setSize({ width: Math.max(280, host.clientWidth), height: 330 }));
    resize.observe(host); draw();
    return () => { resize?.disconnect(); chart?.destroy(); };
  });
  afterUpdate(() => { if (lastRows !== rows) { lastRows = rows; draw(); } });
</script>

<div class="graph-state">
  {#if loading}<p class="muted" role="status">Načítám historii metrik…</p>
  {:else if error}<p class="notice" role="alert">{error}</p>
  {:else if rows.length === 0 || !prepareChart(rows).hasSamples}<p class="muted">V tomto období nejsou vzorky. Prázdná místa zůstávají prázdná.</p>
  {/if}
</div>
<div class="chart" bind:this={host} aria-label="Graf časového průběhu metriky" role="img"></div>
{#if !loading && !error && summary}
  <div class="summary" aria-label="Souhrn hodnot grafu">
    <div><small>Minimum</small><b>{formatNumber(summary.min)} {unit}</b></div>
    <div><small>Průměr vzorků</small><b>{formatNumber(summary.average)} {unit}</b></div>
    <div><small>Maximum</small><b>{formatNumber(summary.max)} {unit}</b></div>
    <div><small>Zobrazené vzorky</small><b>{summary.samples}</b></div>
  </div>
{/if}
<style>
  .chart { width:100%; min-height:20rem; }
  .graph-state:empty { display:none; }
  .muted { color:var(--muted); padding:2rem 0; text-align:center; }
  .notice { color:var(--warning); padding:1rem; background:var(--surface-2); border-radius:.75rem; }
  .summary { display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:8px; border-top:1px solid var(--border); padding:12px 0 2px; }
  .summary div { display:grid; gap:3px; min-width:0; }
  .summary small { font-size:9px; color:var(--muted); }
  .summary b { font-size:12px; color:var(--text); overflow-wrap:anywhere; }
  @media(max-width:500px) { .summary { grid-template-columns:repeat(2,minmax(0,1fr)); } }
  :global(.u-legend) { color:var(--text); font-size:.75rem; }
</style>
