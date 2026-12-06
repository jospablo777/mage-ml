import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Reports: a Python report rendered from the page opens in a new tab, sandboxed; a failing
 * one shows its error in the list and in its history.
 */

const SUFFIX = Date.now().toString(36);
const GOOD = `ui_report_${SUFFIX}`;
const BAD = `ui_broken_${SUFFIX}`;
const MARKER = `rendered ${SUFFIX}`;

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  await api.writeFile(
    `reports/${GOOD}`, 'report.yaml',
    `kind: python\ntitle: Good ${SUFFIX}\nrecipients: [ana@example.com]\n`,
  );
  await api.writeFile(`reports/${GOOD}`, 'report.py', `# %%\nprint('${MARKER}')\n`);
  await api.writeFile(`reports/${BAD}`, 'report.yaml', `kind: python\ntitle: Broken ${SUFFIX}\n`);
  await api.writeFile(`reports/${BAD}`, 'report.py', '# %%\nraise ValueError(\'no sales today\')\n');
});

test.afterAll(async () => {
  // The whole folder: deleting its files left an empty folder per run.
  for (const name of [GOOD, BAD]) {
    await api.call('DELETE', `folders/${encodeURIComponent(`reports/${name}`)}`)
      .catch(() => null);
  }
  await apiContext.dispose();
});

test('render a report from the page and open it', async ({ context, page }) => {
  test.setTimeout(120_000);
  await page.goto('/reports');
  const row = page.getByRole('row').filter({ hasText: `Good ${SUFFIX}` });
  await expect(row).toContainText('Not rendered yet');
  await expect(row).toContainText('on request');

  await row.getByRole('button', { name: 'Render now' }).click();
  await expect(row).toContainText('Rendered', { timeout: 60_000 });

  const [report] = await Promise.all([
    context.waitForEvent('page'),
    row.getByRole('link', { name: 'Open' }).click(),
  ]);
  await expect(report.locator('body')).toContainText(MARKER);
  const response = await report.request.get(report.url());
  expect(response.headers()['content-security-policy']).toMatch(/^sandbox /);
  expect(response.headers()['content-security-policy']).not.toContain('allow-same-origin');
  await report.close();

  // Its history, with a link to the render.
  await row.click();
  const renders = page.getByRole('table', { name: 'Renders' });
  await expect(renders).toContainText('on request');
  await expect(renders.getByRole('link')).toHaveCount(1);
  // The project has no email settings: the render says the link was not sent.
  await expect(renders).toContainText('not sent: no email settings');
});

test('a failing report shows its error', async ({ page }) => {
  test.setTimeout(120_000);
  await page.goto('/reports');
  const row = page.getByRole('row').filter({ hasText: `Broken ${SUFFIX}` });
  await row.getByRole('button', { name: 'Render now' }).click();
  await expect(row).toContainText('Failed', { timeout: 60_000 });
  await expect(row).toContainText('ValueError: no sales today');
  await expect(row.getByRole('link', { name: 'Open' })).toHaveCount(0);

  await row.click();
  await expect(page.getByText(/Error of render/)).toBeVisible();
  await expect(page.locator('body')).not.toContainText('\u001b[');
});

// A link from the report's email, opened with no session: sign in, then the report.
test('a report link opened signed out signs in and comes back', async ({ browser }, testInfo) => {
  test.setTimeout(120_000);
  const rendered = await api.call('POST', 'data_reports', { data_report: { name: GOOD } })
    .catch(() => null);
  expect(rendered === null || rendered.data_report).toBeTruthy();
  await expect.poll(async () => {
    const body = await api.call('GET', `data_reports/${GOOD}`);
    return body.data_report.latest?.status;
  }, { timeout: 60_000 }).toBe('succeeded');

  const context = await browser.newContext({ baseURL: testInfo.project.use.baseURL });
  const page = await context.newPage();
  await page.goto(`/reports/${GOOD}/latest`);
  await expect(page).toHaveURL(/\/sign-in\?redirect_url=/);
  await page.getByRole('textbox').first().fill('admin@admin.com');
  await page.locator('input[type="password"]').fill('admin');
  await page.locator('input[type="password"]').press('Enter');
  await expect(page).toHaveURL(new RegExp(`/reports/${GOOD}/latest`));
  await expect(page.locator('body')).toContainText(MARKER);
  await context.close();
});
