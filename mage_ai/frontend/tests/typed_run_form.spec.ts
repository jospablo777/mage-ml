import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * A pipeline whose run variables are typed: Run@once asks for each declared variable, keeps
 * Run now off while a required one has no value, and starts the run with the value given.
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

test('Run@once asks for a required typed variable and runs with it', async ({ page }) => {
  test.setTimeout(180000);
  const uuid = await api.createPipeline(`ui_typed_${SUFFIX}`);
  await api.addBlock(uuid, {
    content: "@data_loader\ndef load(*args, **kwargs):\n    return kwargs['region']\n",
    name: `typed_load_${SUFFIX}`,
    type: 'data_loader',
  });
  await api.call('PUT', `pipelines/${uuid}`, {
    pipeline: { variable_types: { region: { required: true, type: 'string' } } },
  });
  try {
    await page.goto(`/pipelines/${uuid}/triggers`);
    await page.getByRole('button', { name: 'Run@once' }).click();
    const runNow = page.getByRole('button', { name: 'Run now' });
    await expect(page.getByText('region', { exact: true })).toBeVisible();
    await expect(runNow).toBeDisabled();
    await page.getByPlaceholder('Variable value').first().fill('eu-west');
    await expect(runNow).toBeEnabled();
    await runNow.click();
    await expect.poll(async () => {
      const body = await api.call('GET', `pipeline_runs?pipeline_uuid=${uuid}`);

      return body.pipeline_runs?.[0]?.variables?.region;
    }, { intervals: [2000], timeout: 60000 }).toBe('eu-west');
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
