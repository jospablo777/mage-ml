import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * The pipeline settings page saves every setting at once (name, retries, settings, tags,
 * typed run variables, ...): the API's checks of a write's fields (I-891, I-894) must take
 * what this page sends. A typed run variable added here is saved and read back.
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

test('a typed run variable added in the settings is saved', async ({ page }) => {
  const uuid = await api.createPipeline(`ui_settings_${SUFFIX}`);
  try {
    await page.goto(`/pipelines/${uuid}/settings`);
    await page.getByPlaceholder('a variable without a default').fill('region');
    await page.getByRole('button', { name: 'Add variable' }).click();
    await page.getByRole('button', { name: 'Save pipeline settings' }).click();
    await expect(page.getByRole('button', { name: 'Save pipeline settings' })).toBeDisabled();
    await expect.poll(async () => {
      const body = await api.call('GET', `pipelines/${uuid}`);

      return JSON.stringify(body.pipeline?.variable_types || null);
    }).toContain('"region"');
    const body = await api.call('GET', `pipelines/${uuid}`);
    expect(body.pipeline.variable_types.region).toMatchObject({ required: true, type: 'string' });
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
