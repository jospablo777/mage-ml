import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Buttons that start something, clicked twice on a slow server: once is once. "Run now" in
 * the run-once popup started the pipeline twice (two run-once triggers): both clicks ran
 * before the popup closed (I-886).
 */

const SUFFIX = Date.now().toString(36);

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
});

test.afterAll(async () => {
  await apiContext.dispose();
});

test('Run now clicked twice on a slow server starts the pipeline once', async ({ page }) => {
  test.setTimeout(120000);
  const uuid = await api.createPipeline(`ui_double_submit_${SUFFIX}`);
  await api.addBlock(uuid, {
    content: '@data_loader\ndef load(*args, **kwargs):\n    return 1\n',
    name: `run_once_${SUFFIX}`,
    type: 'data_loader',
  });
  try {
    await page.goto(`/pipelines/${uuid}/triggers`);
    const open = page.getByRole('button', { name: /Run@once/ });
    await expect(open).toBeVisible();
    const created = [];
    await page.route('**/api/**', async (route) => {
      if (route.request().method() === 'POST') {
        created.push(route.request().url());
      }
      await new Promise(resolve => setTimeout(resolve, 2000));
      await route.continue();
    });
    await open.click();
    await page.getByRole('button', { name: /Run now/ }).dblclick();
    await page.waitForTimeout(5000);
    expect(created.filter(url => url.includes('/pipeline_schedules'))).toHaveLength(1);
  } finally {
    await page.unroute('**/api/**');
    await api.deletePipelineAndFiles(uuid);
  }
});
