import { APIRequestContext, Locator } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

// In a narrow editor a long block name pushed the environment choice and the run button out of
// the block's header.
const SUFFIX = Date.now().toString(36);
const BLOCK = `load_customers_with_their_orders_and_addresses_for_the_monthly_report_${SUFFIX}`;

let apiContext: APIRequestContext;
let api: MageApi;
let uuid: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
  uuid = await api.createPipeline(`narrow_${SUFFIX}`);
  await api.addBlock(uuid, {
    content: '@data_loader\ndef load(*args, **kwargs):\n    return 1\n',
    language: 'python',
    name: BLOCK,
    type: 'data_loader',
  });
});

test.afterAll(async () => {
  await api.deletePipelineAndFiles(uuid).catch(() => null);
  await apiContext.dispose();
});

// The name, then each button after the one before it, and all inside the header.
async function inOrder(header: Locator, name: Locator) {
  const box = await header.boundingBox();
  const start = await name.boundingBox();
  const buttons = await header.getByRole('button').all();
  expect(buttons.length).toBeGreaterThan(1);
  let left = start.x + start.width;
  for (const button of buttons) {
    const found = await button.boundingBox();
    if (found) {
      expect(found.x).toBeGreaterThanOrEqual(left);
      left = found.x + found.width;
    }
  }
  expect(left).toBeLessThanOrEqual(box.x + box.width);
}

test('a long block name leaves the buttons of its header in place', async ({ page }) => {
  await page.setViewportSize({ height: 800, width: 1280 });
  await page.goto(`/pipelines/${uuid}/edit`);
  const header = page.locator('.code-block-header-sticky').first();
  const name = header.getByTitle(BLOCK);
  await expect(name).toBeVisible({ timeout: 60_000 });

  // Laid out, not only in the page: the editor measures its column after it loads.
  const environment = header.getByRole('button', { name: /^Runs in: MageML's Python/ });
  await expect(environment).toBeInViewport();
  await expect.poll(async () => (await environment.boundingBox())?.width).toBeLessThan(50);
  // The type is a square with its name; the block's own name has the room.
  await expect(header.getByRole('img', { name: /data loader/i })).toBeVisible();
  expect((await name.boundingBox()).width).toBeGreaterThan(100);

  await inOrder(header, name);
  // The name is cut, and whole on hover (its title).
  expect(await name.evaluate(e => e.scrollWidth > e.clientWidth)).toBe(true);

  // Both sidebars open on a small screen: the environment choice waits for a wider editor.
  await page.setViewportSize({ height: 800, width: 1000 });
  await expect(environment).toHaveCount(0);
  await inOrder(header, name);
});
