import assert from 'node:assert/strict';
import test from 'node:test';
import { prepareChart, summarizeChart } from './graph-data.ts';

test('prepares every series on a shared timeline and keeps gaps and extrema with their series', () => {
  const rows = [
    { metric: { sensor: 'inside', homemonitor_unit: 'C' }, avg: [[1, 10], [3, 30]], min: [[1, 8], [3, 28]], max: [[1, 12], [3, 32]] },
    { metric: { sensor: 'outside', homemonitor_unit: 'C' }, avg: [[1, 2], [2, null], [3, 4]], min: [[1, 1], [3, 3]], max: [[1, 3], [3, 5]] },
  ];
  const chart = prepareChart(rows);
  assert.deepEqual(chart.x, [1, 2, 3]);
  assert.equal(chart.datasets.length, 2);
  assert.deepEqual(chart.datasets[0].avg, [10, null, 30]);
  assert.deepEqual(chart.datasets[0].min, [8, null, 28]);
  assert.deepEqual(chart.datasets[1].avg, [2, null, 4]);
  assert.deepEqual(chart.datasets[1].max, [3, null, 5]);
  assert.equal(chart.datasets[0].label, 'sensor=inside');
  assert.equal(chart.datasets[1].label, 'sensor=outside');
});

test('reports no samples when returned points are all missing', () => {
  assert.equal(prepareChart([{ metric: {}, avg: [[1, null], [2, 'NaN']] }]).hasSamples, false);
});

test('summarizes observed gauge values without treating gaps as zero', () => {
  const result = summarizeChart([{ metric: {}, avg: [[1, 4], [2, null], [3, 10]], min: [[1, 2], [3, 8]], max: [[1, 6], [3, 12]] }], 'gauge');
  assert.deepEqual(result, { min: 2, average: 7, max: 12, samples: 2 });
});
