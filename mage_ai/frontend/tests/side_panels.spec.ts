import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * A page's side panel on a wide screen: since 0.9.0 the panel drew a header with its hide
 * button over the top 48 px of every pipeline page's panel, which hid a run's tabs (block
 * outputs, dependency tree) and half of the syncs panel's status line. On a wide screen a
 * panel has that header only when its page can hide it.
 */

const SUFFIX = Date.now().toString(36);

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
  pipelineUUID = await api.createPipeline(`ui_panels_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: '@data_loader\ndef load(*args, **kwargs):\n    return {\'a\': 1}\n',
    name: `panels_${SUFFIX}`,
    type: 'data_loader',
  });
  const run = await api.runOnce(pipelineUUID, `panels_${SUFFIX}`);
  expect(run.status).toBe('completed');
  runID = run.id;
});

test.afterAll(async () => {
  await api.deletePipeline(pipelineUUID);
  await apiContext.dispose();
});

// Whether the element's center is the element itself (or inside it), not something drawn
// over it.
async function onTop(locator) {
  return locator.evaluate((element) => {
    const box = element.getBoundingClientRect();
    const hit = document.elementFromPoint(box.left + box.width / 2, box.top + box.height / 2);
    return !!hit && (element === hit || element.contains(hit));
  });
}

test('a run\'s panel shows its tabs', async ({ page }) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  await page.goto(`/pipelines/${pipelineUUID}/runs/${runID}`);
  const tab = page.getByText('Dependency tree', { exact: true }).first();
  await expect(tab).toBeAttached({ timeout: 30_000 });
  await expect.poll(() => onTop(tab)).toBe(true);
});

test('the syncs panel shows its whole status line', async ({ page }) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  await page.goto(`/pipelines/${pipelineUUID}/syncs`);
  const status = page.getByText('Select a sync', { exact: true });
  await expect(status).toBeAttached({ timeout: 30_000 });
  await expect.poll(() => onTop(status)).toBe(true);
});
