import { APIRequestContext, Page } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Data files open in Column Atlas (F1): a click on a CSV or Parquet file in the file tree
 * shows its rows and columns, not its text; the text is one click away for CSV; a file
 * that cannot be read says why; columns read as text say why. The file's text is never
 * fetched for the table. Step 2: gzipped CSV and Excel open as tables too; a JSON file
 * opens as text, with a button to its table.
 */

const SUFFIX = Date.now().toString(36);
const FOLDER = `f1_files_${SUFFIX}`;
const PIPELINE = `f1_writer_${SUFFIX}`;

const ORDERS = ['order_id,amount,region']
  .concat(Array.from({ length: 200 }, (_, i) => `${i + 1},${(i * 1.5).toFixed(2)},${['north', 'south', 'east'][i % 3]}`))
  .join('\n') + '\n';
const LATE = ['code']
  .concat(Array.from({ length: 10_005 }, (_, i) => `${i}`))
  .concat(['N/A'])
  .join('\n') + '\n';
const RAGGED = 'a,b\n1,2\n3,4,5\n';
const ROWS = JSON.stringify([{ city: 'Lima', visits: 3 }, { city: 'Quito', visits: 5 }], null, 2);

// An exporter that writes a Parquet file into the project, as a user's pipeline would.
const WRITER = `
import os

import pandas as pd
from mage_ai.settings.repo import get_repo_path

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def load_data(*args, **kwargs):
    frame = pd.DataFrame({
        'customer': [f'c{i}' for i in range(1000)],
        'score': [i / 10 for i in range(1000)],
    })
    folder = os.path.join(get_repo_path(), '${FOLDER}')
    os.makedirs(folder, exist_ok=True)
    frame.to_parquet(os.path.join(folder, 'scores.parquet'))
    frame.to_csv(os.path.join(folder, 'scores.csv.gz'), index=False, compression='gzip')
    # A partitioned dataset, as Spark or pandas write one: bucket=0/..., bucket=1/...
    frame.assign(bucket=frame.index % 2).to_parquet(
        os.path.join(folder, 'scores_parts'), partition_cols=['bucket'], index=False)
    with pd.ExcelWriter(os.path.join(folder, 'scores.xlsx')) as book:
        frame.head(30).to_excel(book, sheet_name='scores', index=False)
        frame.tail(5).to_excel(book, sheet_name='tail', index=False)
    return frame
`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.setTimeout(180_000);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  await api.writeFile(FOLDER, 'orders.csv', ORDERS);
  await api.writeFile(FOLDER, 'late.csv', LATE);
  await api.writeFile(FOLDER, 'ragged.csv', RAGGED);
  await api.writeFile(FOLDER, 'rows.json', ROWS);
  pipelineUUID = await api.createPipeline(PIPELINE);
  await api.addBlock(pipelineUUID, { content: WRITER, name: `${PIPELINE}_load`, type: 'data_loader' });
  const run = await api.runOnce(pipelineUUID, `${PIPELINE}_once`);
  expect(run.status).toBe('completed');
});

test.afterAll(async () => {
  await api.deletePipelineAndFiles(pipelineUUID).catch(() => null);
  await api.call('DELETE', `folders/${encodeURIComponent(FOLDER)}`).catch(() => null);
  await apiContext.dispose();
});

async function openFile(page: Page, name: string) {
  const folder = page.getByText(FOLDER, { exact: true }).first();
  await folder.scrollIntoViewIfNeeded();
  if (!(await page.getByText(name, { exact: true }).first().isVisible())) {
    await folder.click();
  }
  const file = page.getByText(name, { exact: true }).first();
  await file.scrollIntoViewIfNeeded();
  await file.click();
}

function watchTextRequests(page: Page): string[] {
  const seen: string[] = [];
  page.on('request', request => {
    if (request.url().includes('/api/file_contents/')) seen.push(decodeURIComponent(request.url()));
  });
  return seen;
}

test('a CSV in the editor file tree opens as a table, its text one click away', async ({ page }) => {
  const textRequests = watchTextRequests(page);
  await page.goto(`/pipelines/${pipelineUUID}/edit`);
  await openFile(page, 'orders.csv');

  const view = page.getByTestId('data-file-view');
  await expect(view).toBeVisible();
  await expect(view.getByText('200 rows', { exact: false })).toBeVisible({ timeout: 60_000 });
  await expect(view.getByText('× 3 columns', { exact: false })).toBeVisible();
  for (const column of ['order_id', 'amount', 'region']) {
    await expect(view.getByText(column, { exact: true }).first()).toBeVisible();
  }
  await expect(view.getByText('north', { exact: true }).first()).toBeVisible();
  expect(textRequests.filter(url => url.includes('orders.csv'))).toEqual([]);

  await view.getByRole('button', { name: 'Open as text' }).click();
  await expect(page.locator('.monaco-editor').getByText('order_id,amount,region')).toBeVisible();
});

test('a Parquet file a pipeline wrote opens as a table on the files page', async ({ page }) => {
  const textRequests = watchTextRequests(page);
  await page.goto('/files');
  await openFile(page, 'scores.parquet');

  const view = page.getByTestId('data-file-view');
  await expect(view.getByText('1,000 rows', { exact: false })).toBeVisible({ timeout: 60_000 });
  await expect(view.getByText('customer', { exact: true }).first()).toBeVisible();
  await expect(view.getByText('c0', { exact: true }).first()).toBeVisible();
  // Parquet is not text: no button for it.
  await expect(view.getByRole('button', { name: 'Open as text' })).toHaveCount(0);
  expect(textRequests.filter(url => url.includes('scores.parquet'))).toEqual([]);
});

test('a CSV that cannot be read says why, and its text still opens', async ({ page }) => {
  await page.goto('/files');
  await openFile(page, 'ragged.csv');
  const view = page.getByTestId('data-file-view');
  const alert = view.getByRole('alert');
  await expect(alert).toContainText('ragged.csv cannot be shown as a table', { timeout: 60_000 });
  await expect(alert).toContainText('could not be read');
  await view.getByRole('button', { name: 'Open as text' }).click();
  await expect(page.locator('.monaco-editor').getByText('3,4,5')).toBeVisible();
});

test('columns read as text say why', async ({ page }) => {
  await page.goto('/files');
  await openFile(page, 'late.csv');
  const view = page.getByTestId('data-file-view');
  await expect(view.getByRole('note')).toContainText('Every column was read as text', { timeout: 60_000 });
  await expect(view.getByText('10,006 rows', { exact: false })).toBeVisible();
});

test('a gzipped CSV and a workbook open as tables; the sheet is named', async ({ page }) => {
  await page.goto('/files');
  await openFile(page, 'scores.csv.gz');
  let view = page.getByTestId('data-file-view');
  await expect(view.getByText('1,000 rows', { exact: false })).toBeVisible({ timeout: 60_000 });
  await expect(view.getByText('c0', { exact: true }).first()).toBeVisible();
  // Compressed: no text button.
  await expect(view.getByRole('button', { name: 'Open as text' })).toHaveCount(0);

  await openFile(page, 'scores.xlsx');
  view = page.getByTestId('data-file-view');
  await expect(view.getByText('30 rows', { exact: false })).toBeVisible({ timeout: 60_000 });
  await expect(view.getByRole('note')).toContainText('Sheet scores, the first of 2 (scores, tail)');
  await expect(view.getByText('score', { exact: true }).first()).toBeVisible();
});

test('a JSON file opens as text, and as a table on request', async ({ page }) => {
  await page.goto('/files');
  await openFile(page, 'rows.json');
  await expect(page.locator('.monaco-editor').getByText('"city"').first()).toBeVisible();
  await expect(page.getByTestId('data-file-view')).toHaveCount(0);

  await page.getByRole('button', { name: 'Open as table' }).click();
  const view = page.getByTestId('data-file-view');
  await expect(view.getByText('2 rows', { exact: false })).toBeVisible({ timeout: 60_000 });
  await expect(view.getByText('Quito', { exact: true }).first()).toBeVisible();
  await view.getByRole('button', { name: 'Open as text' }).click();
  await expect(page.locator('.monaco-editor').getByText('"Lima"').first()).toBeVisible();
});

test('a folder of Parquet files opens as one table from its menu', async ({ page }) => {
  await page.goto(`/pipelines/${pipelineUUID}/edit`);
  const folder = page.getByText(FOLDER, { exact: true }).first();
  await folder.scrollIntoViewIfNeeded();
  if (!(await page.getByText('scores_parts', { exact: true }).first().isVisible())) {
    await folder.click();
  }
  await page.getByText('scores_parts', { exact: true }).first().click({ button: 'right' });
  await page.getByText('Open as table', { exact: true }).click();
  const view = page.getByTestId('data-file-view');
  await expect(view.getByText('1,000 rows', { exact: false })).toBeVisible({ timeout: 60_000 });
  // The partition column, from the folders' names.
  await expect(view.getByText('bucket', { exact: true }).first()).toBeVisible();
});
