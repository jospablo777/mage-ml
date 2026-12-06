import { APIRequestContext, expect as plainExpect } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Column tags: a dataset's email column tagged pii shows masked to a viewer, on the
 * Datasets page and in its output's ColumnAtlas, and as it is to the owner; an untagged
 * personal column is suggested and tagged from the page.
 */

const SUFFIX = Date.now().toString(36);
const LOADER = `people_${SUFFIX}`;
const DATASET = `people_${SUFFIX}`;
const VIEWER = `viewer_${SUFFIX}@example.com`;
const PASSWORD = `Viewer-${SUFFIX}-pass`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;
let viewerId: number;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.setTimeout(240_000);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_masking_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: `
import pandas as pd

@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({
        'email': ['ana@example.com', 'bo@example.com', 'carla@example.com'],
        'contact_name': ['Ana', 'Bo', 'Carla'],
        'country': ['CR', 'MX', 'CR'],
    })
`,
    name: LOADER,
    type: 'data_loader',
  });
  const run = await api.runOnce(pipelineUUID, `masking_${SUFFIX}`);
  plainExpect(run.status).toBe('completed');
  await api.call('POST', 'datasets', {
    dataset: { block: LOADER, columns: { email: ['pii'] }, id: DATASET, pipeline: pipelineUUID },
  });
  const { roles } = await api.call('GET', 'roles');
  const viewerRole = roles.find(role => role.name === 'Viewer');
  const { user } = await api.call('POST', 'users', {
    user: {
      email: VIEWER,
      password: PASSWORD,
      password_confirmation: PASSWORD,
      roles_new: [viewerRole.id],
      username: `viewer_${SUFFIX}`,
    },
  });
  viewerId = user.id;
});

test.afterAll(async () => {
  await api.call('DELETE', `datasets/${DATASET}`).catch(() => null);
  await api.call('DELETE', `users/${viewerId}`).catch(() => null);
  await api.deletePipelineAndFiles(pipelineUUID).catch(() => null);
  await apiContext.dispose();
});

test('a viewer sees the tagged column masked', async ({ browser }, testInfo) => {
  test.setTimeout(150_000);
  const context = await browser.newContext({ baseURL: testInfo.project.use.baseURL });
  const page = await context.newPage();
  await page.goto('/sign-in');
  await page.getByRole('textbox').first().fill(VIEWER);
  await page.locator('input[type="password"]').fill(PASSWORD);
  await page.locator('input[type="password"]').press('Enter');
  await page.waitForURL(url => !url.pathname.endsWith('/sign-in'));

  await page.goto(`/datasets?id=${DATASET}`);
  const detail = page.getByRole('region', { name: `Dataset ${DATASET}` });
  const columns = detail.getByRole('table', { name: `Columns of ${DATASET}` });
  await expect(columns.getByRole('row').filter({ hasText: 'email' }))
    .toContainText('pii (editor and up read it); masked for you', { timeout: 60_000 });
  await expect(detail.getByText('The published output')).toBeVisible();
  await expect(detail.getByText('***').first()).toBeVisible({ timeout: 60_000 });
  await expect(detail.getByText('masked', { exact: true })).toBeVisible();
  await expect(detail.getByText('ana@example.com')).toHaveCount(0);
  await expect(detail.getByRole('button', { name: 'Filter email' })).toHaveCount(0);
  await context.close();
});

test('the owner reads it, and tags a suggested column', async ({ page }) => {
  test.setTimeout(150_000);
  await page.goto(`/datasets?id=${DATASET}`);
  const detail = page.getByRole('region', { name: `Dataset ${DATASET}` });
  await expect(detail.getByText('ana@example.com').first()).toBeVisible({ timeout: 60_000 });
  const columns = detail.getByRole('table', { name: `Columns of ${DATASET}` });
  const contact = columns.getByRole('row').filter({ hasText: 'contact_name' });
  await expect(contact).toContainText('Looks personal (its name)');
  await contact.getByRole('button', { name: 'Tag pii' }).click();
  await expect(contact).toContainText('pii (editor and up read it)', { timeout: 20_000 });
  const saved = await api.call('GET', `datasets/${DATASET}`);
  expect(saved.dataset.column_tags).toEqual({ contact_name: ['pii'], email: ['pii'] });
});
