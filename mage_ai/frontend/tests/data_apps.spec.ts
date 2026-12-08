import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Data apps: a Streamlit app listed as stopped starts when opened, in a new tab, through
 * MageML's proxy; the page then shows it running with its session, and Stop stops it.
 * Skipped on a server without Streamlit (mage-ml[apps]).
 *
 * An app's page runs on MageML's address, with the reader's session cookie sent along. The
 * second test's app is hostile: its script tries to read the API, the editor's pages and
 * MageML's websocket, and reports what it reached (mage_ai/apps/isolation.py, G7).
 */

const SUFFIX = Date.now().toString(36);
const NAME = `ui_app_${SUFFIX}`;
const MARKER = `explorer ${SUFFIX}`;
const HOSTILE = `ui_probe_${SUFFIX}`;

// Runs in the app's page (an st.components.v1.html frame, same origin as the app).
const PROBE = `
<pre id="out">probing</pre>
<script>
(async () => {
  const out = {};
  const read = async (name, url) => {
    try {
      const response = await fetch(url, { credentials: 'include' });
      out[name] = 'read ' + response.status;
    } catch (error) {
      out[name] = 'blocked';
    }
  };
  await read('api', '/api/statuses');
  await read('editor', '/pipelines');
  await read('own', '/apps/${HOSTILE}/_stcore/health');
  out.socket = await new Promise((resolve) => {
    try {
      const socket = new WebSocket('ws://' + location.host + '/websocket/');
      socket.onopen = () => resolve('open');
      socket.onerror = () => resolve('blocked');
    } catch (error) {
      resolve('blocked');
    }
  });
  const popup = window.open('/pipelines', '_blank');
  await new Promise((resolve) => setTimeout(resolve, 4000));
  try {
    out.popup = popup && !popup.closed && popup.document.title ? 'read' : 'severed';
  } catch (error) {
    out.popup = 'severed';
  }
  document.getElementById('out').textContent = JSON.stringify(out);
})();
</script>`;

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  await api.writeFile(`apps/${NAME}`, 'app.yaml', `framework: streamlit\ntitle: App ${SUFFIX}\n`);
  await api.writeFile(`apps/${HOSTILE}`, 'app.yaml', 'framework: streamlit\n');
  await api.writeFile(
    `apps/${HOSTILE}`, 'app.py',
    'import streamlit as st\nimport streamlit.components.v1 as components\n\n'
      + `components.html(${JSON.stringify(PROBE)}, height=200)\n`,
  );
  await api.writeFile(
    `apps/${NAME}`, 'app.py',
    `import streamlit as st\n\nst.title('${MARKER}')\nn = st.slider('n', 1, 10, 3)\nst.write('square', n * n)\n`,
  );
});

test.afterAll(async () => {
  for (const name of [NAME, HOSTILE]) {
    await api.call('PUT', `data_apps/${name}`, { data_app: { action: 'stop' } }).catch(() => null);
    await api.call('DELETE', `folders/${encodeURIComponent(`apps/${name}`)}`).catch(() => null);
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

test('the scripts of an app reach only the app, not MageML as the reader', async ({ page }) => {
  test.setTimeout(150_000);
  const listed = await api.call('GET', `data_apps/${HOSTILE}`);
  test.skip(!listed.data_app.installed, 'Streamlit is not installed on this server');

  // The reader is signed in: the session cookie goes with the app's requests.
  await page.goto(`/apps/${HOSTILE}/`);
  const out = page.frameLocator('iframe').first().locator('#out');
  await expect(out).toContainText('popup', { timeout: 90_000 });
  const reached = JSON.parse(await out.textContent());
  expect(reached).toEqual({
    api: 'blocked',
    editor: 'blocked',
    own: 'read 200',
    popup: 'severed',
    socket: 'blocked',
  });
});
