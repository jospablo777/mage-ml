import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Data apps: a Streamlit app listed as stopped starts when opened, in a new tab, through
 * MageML's proxy; the page then shows it running with its session, and Stop stops it.
 * Skipped on a server without Streamlit (mage-ml[apps]).
 */

const SUFFIX = Date.now().toString(36);
const NAME = `ui_app_${SUFFIX}`;
const MARKER = `explorer ${SUFFIX}`;

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  await api.writeFile(`apps/${NAME}`, 'app.yaml', `framework: streamlit\ntitle: App ${SUFFIX}\n`);
  await api.writeFile(
    `apps/${NAME}`, 'app.py',
    `import streamlit as st\n\nst.title('${MARKER}')\nn = st.slider('n', 1, 10, 3)\nst.write('square', n * n)\n`,
  );
});

test.afterAll(async () => {
  await api.call('PUT', `data_apps/${NAME}`, { data_app: { action: 'stop' } }).catch(() => null);
  for (const file of ['app.yaml', 'app.py']) {
    await api.call('DELETE', `files/${encodeURIComponent(`apps/${NAME}/${file}`)}`)
      .catch(() => null);
  }
  await apiContext.dispose();
});

test('open a Streamlit app from the page, then stop it', async ({ context, page }) => {
  test.setTimeout(150_000);
  const listed = await api.call('GET', `data_apps/${NAME}`);
  test.skip(!listed.data_app.installed, 'Streamlit is not installed on this server');

  await page.goto('/reports');
  const row = page.getByRole('row').filter({ hasText: `App ${SUFFIX}` });
  await expect(row).toContainText('Stopped: starts when opened');
  await expect(row).toContainText('Streamlit');

  const [app] = await Promise.all([
    context.waitForEvent('page'),
    row.getByRole('link', { name: 'Open' }).click(),
  ]);
  await expect(app.getByText(MARKER)).toBeVisible({ timeout: 60_000 });
  // The slider's change goes over the app's websocket and comes back computed.
  await expect(app.getByText('square')).toBeVisible();
  const slider = app.getByRole('slider');
  await slider.focus();
  await slider.press('ArrowRight');
  await expect(app.locator('[data-testid="stMarkdownContainer"], [data-testid="stText"], code')
    .filter({ hasText: '16' }).first()).toBeVisible({ timeout: 20_000 });

  await expect(row).toContainText('Running since', { timeout: 20_000 });
  await expect(row).toContainText('1 open session', { timeout: 20_000 });
  await app.close();

  await row.getByRole('button', { name: 'Stop' }).click();
  await expect(row).toContainText('Stopped: starts when opened', { timeout: 20_000 });
});
