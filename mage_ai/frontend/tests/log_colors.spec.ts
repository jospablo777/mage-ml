import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Colored output in a run's logs (Q0): compilers, pytest, rich and loggers print ANSI escape
 * codes. The logs page shows the text in its colors, never the raw codes ("[31m").
 */

const SUFFIX = Date.now().toString(36);

const LOADER = `
@data_loader
def load_data(*args, **kwargs):
    print('\\x1b[31mred-' + 'line-${SUFFIX}\\x1b[0m plain after')
    print('\\x1b[1;32mbold-green-${SUFFIX}\\x1b[0m')
    print('\\x1b[38;5;208morange-256-${SUFFIX}\\x1b[0m')
    print('\\x1b[38;2;10;20;200mtrue-color-${SUFFIX}\\x1b[0m')
    return {'ok': 1}
`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;
let runID: number;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.setTimeout(240_000);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_log_colors_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: LOADER,
    name: `log_colors_${SUFFIX}`,
    type: 'data_loader',
  });
  const run = await api.runOnce(pipelineUUID, `log_colors_${SUFFIX}`);
  expect(run.status).toBe('completed');
  runID = run.id;
});

test.afterAll(async () => {
  await api.deletePipeline(pipelineUUID);
  await apiContext.dispose();
});

test('colored output shows in its colors, without escape codes', async ({ page }) => {
  test.setTimeout(120_000);
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${runID}`);
  const red = page.getByText(`red-line-${SUFFIX}`).first();
  await expect(red).toBeVisible({ timeout: 60_000 });
  for (const word of [`bold-green-${SUFFIX}`, `orange-256-${SUFFIX}`, `true-color-${SUFFIX}`]) {
    await expect(page.getByText(word).first()).toBeVisible();
  }
  const text = await page.locator('body').innerText();
  expect(text).not.toMatch(/\[(1;)?3[0-9]m|\[38;[25];|\[0m/);
  // The red line is drawn in a red, not the default text color.
  const color = await red.evaluate((element) => {
    let node: Element | null = element;
    while (node) {
      const value = getComputedStyle(node).color;
      if (node.getAttribute('style')?.includes('color')) {
        return value;
      }
      node = node.parentElement;
    }
    return getComputedStyle(element).color;
  });
  const [r, g, b] = (color.match(/\d+/g) || []).map(Number);
  expect(r).toBeGreaterThan(g + 40);
  expect(r).toBeGreaterThan(b + 40);
});
