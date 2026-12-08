import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * G9: on a phone (390 px) the pages' side panels start collapsed to their strip, which opens
 * them. The logs page's filter panel used to leave the logs 140 px, and a run's page split
 * into two narrow columns. Wide screens are unchanged.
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
  pipelineUUID = await api.createPipeline(`ui_phone_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: `@data_loader\ndef load(*args, **kwargs):\n    print('phone-${SUFFIX}')\n    return {'a': 1}\n`,
    name: `phone_${SUFFIX}`,
    type: 'data_loader',
  });
  const run = await api.runOnce(pipelineUUID, `phone_${SUFFIX}`);
  expect(run.status).toBe('completed');
  runID = run.id;
});

test.afterAll(async () => {
  await api.deletePipeline(pipelineUUID);
  await apiContext.dispose();
});

test('on a phone the logs get the width, and the filters open from their strip', async ({
  page,
}) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${runID}`);
  await expect(page.getByText(/logs? found/).first()).toBeVisible({ timeout: 60_000 });
  const filter = page.getByText('Log level', { exact: true });
  await expect(filter).toBeHidden();
  const width = await page.getByText(/logs? found/).first().evaluate(
    element => element.closest('[class]')?.parentElement?.getBoundingClientRect().width || 0,
  );
  expect(width).toBeGreaterThan(250);

  await page.getByRole('button', { name: 'Show sidebar' }).click();
  await expect(filter).toBeVisible();
  await page.getByRole('button', { name: 'Hide sidebar' }).click();
  await expect(filter).toBeHidden();
});

test('on a phone the page of a run starts with the dependency tree closed', async ({ page }) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/runs/${runID}`);
  await expect(page.getByText('Block runs').first()).toBeVisible({ timeout: 60_000 });
  await expect(page.getByText('Dependency tree', { exact: false })).toBeHidden();
  await page.getByRole('button', { name: 'Show panel' }).click();
  await expect(page.getByText('Dependency tree', { exact: false }).first()).toBeVisible();
});

test('a wide screen shows the panels as before', async ({ page }) => {
  await page.setViewportSize({ height: 900, width: 1400 });
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${runID}`);
  await expect(page.getByText('Log level', { exact: true })).toBeVisible({ timeout: 60_000 });
});
