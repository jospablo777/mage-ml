import { APIRequestContext, expect } from '@playwright/test';

import { test } from './base';
import { MageApi } from './api';

/*
 * The Shares page (Delta Sharing): a share of shares.yaml with its table and recipient, a
 * recipient's token made (its profile shown once) and revoked.
 */

const SHARE = `e2e_partners_${Date.now().toString(36)}`;

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
});

test.afterAll(async () => {
  await api.call('DELETE', `files/${encodeURIComponent('shares.yaml')}`).catch(() => null);
  await apiContext.dispose();
});

test('a share shows its table and recipient, and a token is made once and revoked', async ({
  page,
}) => {
  await api.call('POST', 'files', { file: { dir_path: '', name: 'shares.yaml', overwrite: true } })
    .catch(() => null);
  await api.call('PUT', `file_contents/${encodeURIComponent('shares.yaml')}`, {
    file_content: {
      content: `shares:\n  - name: ${SHARE}\n    tables:\n      - dataset: e2e_missing\n`
        + '        schema: sales\n        name: customers\n    recipients: [acme]\n',
    },
  });

  await page.goto('/shares');
  await expect(page.getByText(/^1 share, 0 recipients with a token, 1 table not readable$/))
    .toBeVisible({ timeout: 30000 });
  await expect(page.getByText(SHARE, { exact: true })).toBeVisible();
  await expect(page.getByText('sales.customers')).toBeVisible();
  await expect(page.getByText(/e2e_missing/).nth(1)).toBeVisible();

  await page.getByRole('button', { name: 'New token' }).click();
  await expect(page.getByText(/Profile of acme on .*: send it privately; it is not shown again/))
    .toBeVisible({ timeout: 30000 });
  await expect(page.getByText(/"bearerToken"/)).toBeVisible();
  await expect(page.getByText(/\/delta-sharing"/)).toBeVisible();
  await expect(page.getByText(/^1 share, 1 recipient with a token/)).toBeVisible({
    timeout: 30000,
  });

  page.once('dialog', dialog => dialog.accept());
  await page.getByRole('button', { name: 'Revoke' }).click();
  await expect(page.getByText(/^1 share, 0 recipients with a token/)).toBeVisible({
    timeout: 30000,
  });
  await expect(page.getByRole('button', { name: 'Revoke' })).toHaveCount(0);
});
