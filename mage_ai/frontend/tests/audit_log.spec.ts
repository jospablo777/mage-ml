import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * The audit log in Settings > User management: a change made through the API is listed
 * with its user, what it wrote and its outcome, and the list filters by action.
 */

const SUFFIX = Date.now().toString(36);

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`audited_${SUFFIX}`);
});

test.afterAll(async () => {
  if (pipelineUUID) {
    await api.deletePipeline(pipelineUUID);
  }
  await apiContext?.dispose();
});

test('a created pipeline is in the audit log with what it wrote', async ({ page }) => {
  await page.goto('/settings/workspace/audit-log');
  await expect(page.getByText(/^\d+ changes? made through MageML$/)).toBeVisible({
    timeout: 30_000,
  });

  const row = page.getByRole('row').filter({ hasText: 'pipelines' })
    .filter({ hasText: 'create' }).first();
  await expect(row).toBeVisible();
  await expect(row.getByText('succeeded')).toBeVisible();
  await row.click();
  await expect(page.getByText(`"name": "audited_${SUFFIX}"`, { exact: false })).toBeVisible();

  await page.locator('select').filter({ hasText: 'Any action' }).selectOption('delete');
  await page.getByRole('button', { name: 'Filter' }).click();
  await expect(page).toHaveURL(/action=delete/);
  await expect(page.getByRole('row').filter({ hasText: 'create' })).toHaveCount(0);
});

// Monospace text breaks anywhere by default, which split dates, actions and addresses
// mid-word ("2026-12-1 / 3 01:33", "creat / e") at laptop width.
for (const { height, width } of [{ height: 768, width: 1024 }, { height: 844, width: 390 }]) {
  test(`short audit columns stay on one line at ${width} px`, async ({ page }) => {
    await page.setViewportSize({ height, width });
    await page.goto('/settings/workspace/audit-log');
    const row = page.getByRole('row').filter({ hasText: 'pipelines' })
      .filter({ hasText: 'create' }).first();
    await expect(row).toBeVisible({ timeout: 30_000 });

    const lines = await row.evaluate(tr => [0, 2, 4, 5].map((column) => {
      const cell = tr.children[column].firstElementChild;
      const range = document.createRange();
      range.selectNodeContents(cell);
      const tops = new Set([...range.getClientRects()].map(rect => Math.round(rect.top)));
      return `${cell.textContent}: ${tops.size}`;
    }));
    expect(lines.filter(line => !line.endsWith(': 1'))).toEqual([]);

    const pageWidth = await page.evaluate(() => document.documentElement.scrollWidth);
    expect(pageWidth).toBeLessThanOrEqual(width);
    // The path column keeps a readable width; on a phone the table scrolls sideways.
    const whatWidth = await row.evaluate(tr => tr.children[3].getBoundingClientRect().width);
    expect(whatWidth).toBeGreaterThanOrEqual(150);
    if (width >= 1024) {
      // The long paths wrap so that every column is on screen without scrolling.
      const right = await page.getByRole('columnheader', { name: 'From' }).evaluate(
        element => element.getBoundingClientRect().right);
      expect(right).toBeLessThanOrEqual(width);
    }
  });
}
