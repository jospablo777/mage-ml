import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * The Promotions page: a pipeline promoted to an environment of environments.yaml (here the
 * project itself, `path: .`), received with its changes, approved and rolled back
 * (orchestration/promotions.py).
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

test('a pipeline is promoted, approved and rolled back from the Promotions page', async ({
  page,
}) => {
  test.setTimeout(180000);
  const uuid = await api.createPipeline(`ui_promote_${SUFFIX}`);
  await api.addBlock(uuid, {
    content: '@data_loader\ndef load(*args, **kwargs):\n    return 1\n',
    name: `promote_load_${SUFFIX}`,
    type: 'data_loader',
  });
  await api.call('POST', 'files', {
    file: { dir_path: '', name: 'environments.yaml', overwrite: true },
  }).catch(() => null);
  await api.call('PUT', `file_contents/${encodeURIComponent('environments.yaml')}`, {
    file_content: { content: 'environments:\n  e2e_self:\n    path: .\n' },
  });
  try {
    await page.goto('/promotions');
    await expect(page.getByText('Promote a pipeline from this project')).toBeVisible();
    await page.getByLabel('Pipeline').selectOption(uuid);
    await page.getByLabel('Environment').selectOption('e2e_self');
    await page.getByPlaceholder('What changes, for whoever approves it').fill('e2e promotion');
    await page.getByRole('button', { name: 'Promote' }).click();
    await expect(page.getByText(/Sent to e2e_self: promotion .* waits for an approval/))
      .toBeVisible();

    const row = page.getByRole('row').filter({ hasText: uuid }).first();
    await expect(row).toContainText('Waits for approval');
    await expect(row).toContainText('e2e promotion');
    await row.click();
    await expect(page.getByRole('heading', { name: `${uuid}: Waits for approval` }))
      .toBeVisible();
    await page.getByPlaceholder('Comment, kept with the decision').fill('fine');
    await page.getByRole('button', { name: 'Approve' }).click();
    await expect(page.getByRole('heading', { name: `${uuid}: Applied` })).toBeVisible();
    await expect(page.getByText(/\(approve\): fine/)).toBeVisible();
    await page.getByRole('button', { name: 'Roll back' }).click();
    await expect(page.getByRole('heading', { name: `${uuid}: Rolled back` })).toBeVisible();
  } finally {
    await api.call('DELETE', `files/${encodeURIComponent('environments.yaml')}`).catch(() => null);
    await api.deletePipelineAndFiles(uuid).catch(() => null);
  }
});
