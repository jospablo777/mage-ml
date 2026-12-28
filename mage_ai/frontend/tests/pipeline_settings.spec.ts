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

test('the errors that are never retried and the cleanup are saved', async ({ page }) => {
  const uuid = await api.createPipeline(`ui_never_retry_${SUFFIX}`);
  const save = page.getByRole('button', { name: 'Save pipeline settings' });
  const pipeline = async () => (await api.call('GET', `pipelines/${uuid}`)).pipeline;
  try {
    await page.goto(`/pipelines/${uuid}/settings`);
    const field = page.getByPlaceholder('Never retry');
    await field.fill('404, FileNotFoundError,');
    // The switch of the row with this title: the first one after it.
    await page.getByText('Remove the outputs of runs that succeed', { exact: true })
      .locator('xpath=following::label[.//input[@type="checkbox"]][1]').click();
    await save.click();
    await expect(save).toBeDisabled();
    await expect.poll(async () => (await pipeline()).retry_config?.never_retry)
      .toEqual(['404', 'FileNotFoundError']);
    expect((await pipeline()).clean_after_success).toBe(true);
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});

// A row with only a switch gave the switch three quarters of the row, so the title and its
// help text wrapped into a column a quarter wide, one word or two per line.
test('a setting with a switch has the row for its text', async ({ page }) => {
  await page.setViewportSize({ height: 768, width: 1024 });
  const uuid = await api.createPipeline(`ui_switch_${SUFFIX}`);
  try {
    await page.goto(`/pipelines/${uuid}/settings`);
    const title = page.getByText('Run pipeline in a single process', { exact: true });
    await expect(title).toBeVisible({ timeout: 30_000 });
    const lines = await title.evaluate((element) => {
      const range = document.createRange();
      range.selectNodeContents(element);
      return new Set([...range.getClientRects()].map(rect => Math.round(rect.top))).size;
    });
    expect(lines).toBe(1);
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
