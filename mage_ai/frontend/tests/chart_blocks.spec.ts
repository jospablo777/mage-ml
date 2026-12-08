import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * G10: a chart block in the browser. A bar chart on a loader's output draws its bars in the
 * editor's charts view once the loader runs, with its categories on the axis.
 */

const SUFFIX = Date.now().toString(36);
const LOADER = `sales_${SUFFIX}`;
const CHART = `revenue_by_region_${SUFFIX}`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.setTimeout(240_000);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_charts_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: `import pandas as pd


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({
        'region': ['north', 'south', 'east', 'west'],
        'revenue': [120.5, 80.25, 64.0, 99.75],
    })
`,
    name: LOADER,
    type: 'data_loader',
  });
  await api.call('POST', `pipelines/${pipelineUUID}/widgets`, {
    widget: {
      configuration: { chart_type: 'bar chart', x: 'x', y: 'y' },
      content: 'x = df_1[\'region\']\ny = df_1[\'revenue\']\n',
      name: CHART,
      type: 'chart',
      upstream_blocks: [LOADER],
    },
  });
});

test.afterAll(async () => {
  await api.deletePipelineAndFiles(pipelineUUID).catch(() => null);
  await apiContext.dispose();
});

async function expectBars(page) {
  for (const region of ['north', 'south', 'east', 'west']) {
    await expect(page.locator('svg text', { hasText: region }).first())
      .toBeVisible({ timeout: 120_000 });
  }
  const bars = page.locator('svg rect[height]:not([height="0"])');
  expect(await bars.count()).toBeGreaterThanOrEqual(4);
  await expect(page.getByText(/NameError/)).toHaveCount(0);
}

async function runLoader(page) {
  await page.setViewportSize({ height: 1000, width: 1500 });
  await page.goto(`/pipelines/${pipelineUUID}/edit?sideview=charts`);
  const editor = page.locator('.monaco-editor .view-lines').first();
  await expect(editor).toBeVisible({ timeout: 60_000 });
  await editor.click();
  await page.keyboard.press('ControlOrMeta+Enter');
  await expect(page.getByRole('columnheader', { exact: true, name: 'revenue' }))
    .toBeVisible({ timeout: 120_000 });
}

test('running its block redraws the chart, with the block\'s output', async ({ page }) => {
  // The chart re-run the server starts after its block had no upstream blocks:
  // "NameError: name 'df_1' is not defined" (G10).
  test.setTimeout(180_000);
  await runLoader(page);
  await expectBars(page);
});

test('the run button draws the chart', async ({ page }) => {
  test.setTimeout(180_000);
  await runLoader(page);
  await page.getByRole('button', { name: 'Run chart block' }).first().click();
  await expectBars(page);
});
