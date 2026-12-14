import { expect, test } from '@playwright/test';

const now = new Date().toISOString();
const start = new Date(Date.now() - 3_600_000).toISOString();
const fixture = {
  status: {
    data_source: 'synthetic',
    collectors: { 'synthetic-self-check': { last_run: now, last_success: now, queue_lag_ms: 8, failures: 0, running: false, collector_error: false, storage_error: false, sample_count: 5, missed_runs: 0, queue_saturated: 0 } },
    devices: { 'synthetic-lab': { state: 'available', collectors: 1, failed: 0, last_success: now }, 'synthetic-offline': { state: 'unavailable', collectors: 1, failed: 1 } },
    incidents: [{ id: 'synthetic-incident-1', rule_id: 'synthetic-high', device: 'synthetic-lab', metric: 'synthetic_temperature_celsius', unit: 'celsius', severity: 'warning', state: 'active', started_at: now, value: 31.5 }],
    metric_queue: { pending_batches: 2, pending_bytes: 4096, capacity_bytes: 67108864, retries: 1, dropped_batches: 0, delivery_error: false, uncertain: false },
    incident_journal_error: false,
  },
  metrics: [
    { name: 'synthetic_temperature_celsius', device: 'synthetic-lab', unit: 'celsius', kind: 'gauge', last_value: 21.5, last_at: now },
    { name: 'synthetic_homemonitor_go_goroutines', device: 'synthetic-lab', unit: 'goroutines', kind: 'gauge', last_value: 7, last_at: now },
  ],
  incidents: [{ action: 'opened', at: now, incident: { id: 'synthetic-incident-1', rule_id: 'synthetic-high', device: 'synthetic-lab', metric: 'synthetic_temperature_celsius', unit: 'celsius', severity: 'warning', state: 'active', started_at: now, value: 31.5 } }],
};

test.beforeEach(async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem('homemonitor-theme', 'light'));
  await page.route('**/api/v1/status', (route) => route.fulfill({ json: fixture.status }));
  await page.route('**/api/v1/catalog', (route) => route.fulfill({ json: { metrics: fixture.metrics, truncated: false } }));
  await page.route('**/api/v1/incidents?*', (route) => route.fulfill({ json: { incidents: fixture.incidents } }));
  await page.route('**/api/v1/metrics?*', (route) => route.fulfill({ json: {
    status: 'success', data: { resultType: 'matrix', result: [{
      metric: { __name__: 'synthetic_temperature_celsius', device: 'synthetic-lab', homemonitor_unit: 'celsius', homemonitor_kind: 'gauge' },
      avg: [[Date.parse(start) / 1000, '20.5'], [Date.parse(now) / 1000, '21.5']],
      min: [[Date.parse(start) / 1000, '19'], [Date.parse(now) / 1000, '20']],
      max: [[Date.parse(start) / 1000, '22'], [Date.parse(now) / 1000, '23']],
    }] },
  } }));
});

test('overview, device inventory, metric graph and incidents work with synthetic data', async ({ page, isMobile }) => {
  await page.goto('/');
  await expect(page.getByRole('heading', { name: 'Přehled systému' })).toBeVisible();
  await expect(page.getByText('Syntetická data')).toBeVisible();
  await expect(page.getByText('synthetic-lab').first()).toBeVisible();
  await expect(page.locator('.nav-count')).toHaveText('1');

  await page.getByRole('navigation', { name: 'Hlavní navigace' }).getByRole('button', { name: /Zařízení/ }).click();
  await expect(page.getByRole('heading', { name: 'Zařízení', exact: true })).toBeVisible();
  await expect(page.getByRole('table').getByText('Nedostupné', { exact: true })).toBeVisible();
  await page.getByRole('textbox', { name: 'Hledat zařízení' }).fill('offline');
  await expect(page.getByRole('button', { name: /synthetic-offline/ })).toBeVisible();

  await page.getByRole('navigation', { name: 'Hlavní navigace' }).getByRole('button', { name: /Grafy/ }).click();
  await page.getByRole('button', { name: /Zobrazit graf/ }).click();
  await expect(page.locator('.uplot')).toBeVisible();
  await expect(page.getByRole('heading', { name: 'synthetic_temperature_celsius' })).toBeVisible();
  await expect(page.locator('.summary')).toContainText('21 celsius');
  await expect(page.locator('.summary')).toContainText('19 celsius');

  await page.getByRole('navigation', { name: 'Hlavní navigace' }).getByRole('button', { name: /Incidenty/ }).click();
  await expect(page.getByRole('heading', { name: 'Incidenty a alerty' })).toBeVisible();
  await expect(page.getByText('synthetic_temperature_celsius').first()).toBeVisible();
  if (isMobile) {
    const viewport = page.viewportSize();
    expect(viewport?.width).toBeLessThan(500);
    await expect(page.locator('.sidebar nav')).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)).toBe(false);
  } else {
    await expect(page.locator('.sidebar')).toHaveCSS('position', 'fixed');
  }
});

test('theme switch is available and the page has no horizontal overflow on mobile', async ({ page, isMobile }) => {
  await page.goto('/');
  const toggle = page.getByRole('button', { name: 'Zapnout tmavý režim' });
  await toggle.click();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'dark');
  if (isMobile) {
    const overflowing = await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth);
    expect(overflowing).toBe(false);
  }
});
