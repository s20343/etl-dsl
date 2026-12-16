import { expect, test, type Page } from '@playwright/test';
import { mkdir, readFile } from 'node:fs/promises';
import { resolve } from 'node:path';

const workspace = process.env['ETL_STUDIO_TEST_WORKSPACE'];
const screenshots = resolve('../docs/screenshots');

async function open(page: Page) {
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));
  page.on('console', message => { if (message.type() === 'error' && !message.text().includes('Failed to load resource')) errors.push(message.text()); });
  await page.goto('/');
  await expect(page.getByText('API connected', { exact: true })).toBeVisible();
  await expect(page.getByText('RevenueReport', { exact: true })).toBeVisible();
  await expect(page.locator('.monaco-editor')).toBeVisible();
  return errors;
}

async function edit(page: Page, source: string) {
  await page.locator('.monaco-editor').getByRole('textbox', { name: 'DSL source' }).focus();
  await page.keyboard.press('Control+Home');
  await page.keyboard.press('Control+a');
  await page.keyboard.insertText(source);
}

async function finishRun(page: Page) {
  await page.getByRole('button', { name: 'Run pipeline', exact: true }).click();
  await expect(page.getByRole('dialog')).toBeVisible();
  await page.getByRole('button', { name: 'Confirm and run' }).click();
  await expect(page.getByRole('dialog')).not.toBeVisible();
}

async function screenshot(page: Page, name: string) {
  await mkdir(screenshots, { recursive: true });
  await page.screenshot({ path: resolve(screenshots, name + '.png'), animations: 'disabled' });
}

test.beforeAll(() => {
  if (!workspace || process.env['ETL_STUDIO_TEST_PG'] !== '1') {
    throw new Error('Use an isolated test workspace and a disposable PostgreSQL fixture. See the frontend README.');
  }
});

test('loads, validates, previews and runs revenue on the actual backends', async ({ page }) => {
  const errors = await open(page);
  await expect(page.getByRole('table', { name: 'Dataset schema' })).toContainText('total_revenue');
  await page.getByRole('button', { name: 'Validate', exact: true }).click();
  await expect(page.getByRole('status')).toContainText('Validated');
  await expect(page.getByRole('table', { name: 'Dataset schema' })).toContainText('DECIMAL');
  await expect(page.locator('.monaco-editor .line-numbers').first()).toBeVisible();
  await expect(page.getByLabel('Compiled pipeline graph').locator('canvas').first()).toBeVisible();
  await screenshot(page, '01-workspace-schema');
  for (const [width, height] of [[1366, 768], [1920, 1080]]) {
    await page.setViewportSize({ width, height });
    await expect(page.getByRole('button', { name: 'Run pipeline', exact: true })).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(width);
    const handle = page.getByRole('separator', { name: 'Resize editor and graph' });
    const before = (await handle.getAttribute('aria-valuenow'))!;
    await handle.press('ArrowRight');
    await expect(handle).not.toHaveAttribute('aria-valuenow', before);
    const vertical = page.getByRole('separator', { name: 'Resize inspection panel' });
    const previousHeight = (await vertical.getAttribute('aria-valuenow'))!;
    await vertical.press('ArrowUp');
    await expect(vertical).not.toHaveAttribute('aria-valuenow', previousHeight);
  }
  await page.setViewportSize({ width: 1440, height: 900 });
  for (const backend of ['hop', 'spark']) {
    await page.getByLabel('Execution backend').selectOption(backend);
    await page.getByRole('button', { name: 'Preview', exact: true }).first().click();
    const table = page.getByRole('table', { name: 'Preview rows' });
    await expect(table.getByRole('row').filter({ hasText: 'Germany' })).toContainText(/300\.?0*\s*1/);
    await expect(table.getByRole('row').filter({ hasText: 'Poland' })).toContainText(/450\.?0*\s*3/);
    await expect(page.locator('.table-caption')).toContainText(backend === 'hop' ? 'Apache Hop' : 'Apache Spark');
  }
  await screenshot(page, '02-data-preview');
  const confirmation = page.waitForRequest(request => request.url().endsWith('/api/execute'));
  await finishRun(page);
  const submitted = (await confirmation).postDataJSON();
  expect(submitted.backend).toBe('spark');
  expect(submitted.source).toContain('RevenueReport');
  await expect(page.getByRole('table', { name: 'Destination outcomes' })).toContainText('PUBLISHED');
  expect(await readFile(resolve(workspace!, 'output/revenue.csv'), 'utf8')).toContain('Poland');
  await screenshot(page, '04-execution');
  expect(errors).toEqual([]);
});

test('shows compiler diagnostics, navigates to markers and clears stale feedback', async ({ page }) => {
  const errors = await open(page);
  const valid = await readFile(resolve(workspace!, 'examples/revenue.etl'), 'utf8');
  await edit(page, valid.replace('WHERE amount >= 0', 'WHERE unknown_amount >= 0'));
  await page.getByRole('button', { name: 'Validate', exact: true }).click();
  await expect(page.locator('.diagnostic')).toContainText('unknown_amount');
  await page.getByRole('button', { name: /Line \d+, col/ }).click();
  await expect(page.locator('.monaco-editor .squiggly-error').first()).toBeVisible();
  await expect(page.locator('.status-right')).toContainText(/Ln \d+, Col \d+/);
  await screenshot(page, '05-diagnostics');
  await edit(page, valid);
  await expect(page.locator('.diagnostic')).toHaveCount(0);
  await page.getByRole('button', { name: 'Validate', exact: true }).click();
  await expect(page.getByRole('status')).toContainText('Validated');
  expect(errors).toEqual([]);
});

test('offers live DSL completion and passes parameter overrides to the compiler', async ({ page }) => {
  await open(page);
  const revenue = await readFile(resolve(workspace!, 'examples/revenue.etl'), 'utf8');
  const valid = revenue.replace('PIPELINE RevenueReport', 'PIPELINE RevenueReport\nPARAM label STRING DEFAULT "standard"');
  await edit(page, valid + '\n$');
  await page.keyboard.press('Control+Space');
  await expect(page.locator('.suggest-widget.visible')).toContainText('$label', { timeout: 8000 });
  await page.keyboard.press('Escape');
  await edit(page, valid);
  await page.getByRole('button', { name: /Parameters 1/ }).click();
  await page.getByLabel('label mode').selectOption('value');
  await expect(page.getByLabel('label value')).toHaveValue('');
  await page.getByLabel('label mode').selectOption('null');
  await page.getByRole('button', { name: 'Done' }).click();
  const request = page.waitForRequest(item => item.url().endsWith('/api/validate'));
  await page.getByRole('button', { name: 'Validate', exact: true }).click();
  expect((await request).postDataJSON().parameters).toEqual({ label: null });
  await expect(page.getByRole('status')).toContainText('Validated');
});

test('inserts a graphical CSV declaration that compiles and previews real records', async ({ page }) => {
  await open(page);
  await page.getByRole('button', { name: 'Add source', exact: true }).click();
  const form = page.getByRole('dialog');
  await form.getByLabel('Dataset name').fill('incoming');
  await form.getByLabel('Workspace file').selectOption('datasets/orders.csv');
  await expect(form.locator('pre')).toContainText('SOURCE incoming FROM CSV "../datasets/orders.csv"');
  await screenshot(page, '03-source-configuration');
  await form.getByRole('button', { name: 'Insert into editor' }).click();
  await page.getByRole('button', { name: 'Validate', exact: true }).click();
  await expect(page.getByRole('status')).toContainText('Validated');
  await page.getByRole('button', { name: 'Preview', exact: true }).last().click();
  await page.getByLabel('Preview dataset').selectOption('incoming');
  await page.getByRole('button', { name: 'Refresh', exact: true }).click();
  await expect(page.getByRole('table', { name: 'Preview rows' })).toContainText('order_id');
  await expect(page.locator('.table-caption')).toContainText('5 returned');
});

test('inspects accepted and rejected rows and actual stage quality', async ({ page }) => {
  await open(page);
  await page.getByRole('button', { name: 'examples/quality-monitor.etl' }).click();
  await expect(page.getByText('QualityMonitor', { exact: true })).toBeVisible();
  await page.getByRole('button', { name: 'Preview', exact: true }).last().click();
  await page.getByLabel('Preview dataset').selectOption('clean');
  await page.getByRole('button', { name: 'Refresh', exact: true }).click();
  await expect(page.locator('.table-caption')).toContainText('2 returned');
  await page.getByRole('button', { name: 'Quality', exact: true }).click();
  await page.getByLabel('Quality dataset').selectOption('rejected');
  await page.getByRole('button', { name: 'Preview report' }).click();
  await expect(page.locator('.table-caption')).toContainText('6 returned');
  await page.getByLabel('Quality dataset').selectOption('validation_metrics');
  await page.getByRole('button', { name: 'Preview report' }).click();
  await expect(page.getByRole('table', { name: 'Quality data' })).toContainText('75.000000');
  await screenshot(page, '06-quality');
});

test('previews PostgreSQL safely and reports committed and failed outcomes without retries', async ({ page }) => {
  await open(page);
  await page.getByLabel('Execution backend').selectOption('spark');
  const destination = `studio_browser_${Date.now()}`;
  const success = `PIPELINE DatabaseDemo
SOURCE rows FROM POSTGRESQL QUERY "SELECT 7 AS id" SCHEMA INFER
OUTPUT rows TO POSTGRESQL "public.${destination}" MODE OVERWRITE CREATE IF NOT EXISTS`;
  await edit(page, success);
  await page.getByRole('button', { name: 'Preview', exact: true }).first().click();
  await expect(page.getByRole('table', { name: 'Preview rows' })).toContainText('7');
  const checkTable = `PIPELINE ConfirmAbsent
SOURCE rows FROM POSTGRESQL "public.${destination}" SCHEMA INFER
OUTPUT rows TO CSV "../output/should-not-be-written.csv"`;
  const missing = await page.request.post('/api/schema', { data: { source: checkTable, baseDirectory: 'examples' } });
  expect(missing.ok()).toBe(false);
  await finishRun(page);
  await expect(page.getByRole('table', { name: 'Destination outcomes' })).toContainText('COMMITTED');
  const failed = `PIPELINE DatabaseFailure
SOURCE rows FROM POSTGRESQL QUERY "SELECT -1 AS id" SCHEMA INFER
OUTPUT rows TO JSON "../output/studio-partial.json"
OUTPUT rows TO POSTGRESQL "public.studio_guard" MODE OVERWRITE`;
  await edit(page, failed);
  let runs = 0;
  page.on('request', request => { if (request.url().endsWith('/api/execute')) runs++; });
  await finishRun(page);
  const outcomes = page.getByRole('table', { name: 'Destination outcomes' });
  await expect(outcomes.getByRole('row').filter({ hasText: 'studio-partial.json' })).toContainText('PUBLISHED');
  await expect(outcomes.getByRole('row').filter({ hasText: 'studio_guard' })).toContainText('FAILED');
  await expect(page.locator('.diagnostic')).toContainText('23514');
  expect(runs).toBe(1);
  const guard = await page.request.post('/api/preview', { data: { source: checkTable.replace(`public.${destination}`, 'public.studio_guard'),
    baseDirectory: 'examples', backend: 'spark', dataset: 'rows', limit: 3 } });
  expect((await guard.json()).rows).toEqual([[99]]);
  if (process.env['ETL_PG_PASSWORD']) expect(await page.locator('body').innerText()).not.toContain(process.env['ETL_PG_PASSWORD']);
});
