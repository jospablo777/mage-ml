import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * G9: on a phone (390 px) the pages' side panels start collapsed to their strip, which opens
 * them. The logs page's filter panel used to leave the logs 140 px, and a run's page split
 * into two narrow columns. Wide screens are unchanged.
 */

const SUFFIX = Date.now().toString(36);

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;
let runID: number;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.setTimeout(240_000);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_phone_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: `@data_loader\ndef load(*args, **kwargs):\n    print('phone-${SUFFIX}')\n    return {'a': 1}\n`,
    name: `phone_${SUFFIX}`,
    type: 'data_loader',
  });
  const run = await api.runOnce(pipelineUUID, `phone_${SUFFIX}`);
  expect(run.status).toBe('completed');
  runID = run.id;
});

test.afterAll(async () => {
  await api.deletePipeline(pipelineUUID);
  await apiContext.dispose();
});

test('on a phone the logs get the width, and the filters open from their strip', async ({
  page,
}) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${runID}`);
  await expect(page.getByText(/logs? found/).first()).toBeVisible({ timeout: 60_000 });
  const filter = page.getByText('Log level', { exact: true });
  await expect(filter).toBeHidden();
  const width = await page.getByText(/logs? found/).first().evaluate(
    element => element.closest('[class]')?.parentElement?.getBoundingClientRect().width || 0,
  );
  expect(width).toBeGreaterThan(250);
  // The message itself is on screen, after the time (not the full date) and the block's color.
  await expect(page.getByText('Time', { exact: true })).toBeVisible();
  const message = page.getByText(`phone-${SUFFIX}`).first();
  await expect(message).toBeVisible();
  const box = await message.boundingBox();
  expect(box.x).toBeLessThan(250);

  await page.getByRole('button', { name: 'Show sidebar' }).click();
  await expect(filter).toBeVisible();
  await page.getByRole('button', { name: 'Hide sidebar' }).click();
  await expect(filter).toBeHidden();
});

test('on a phone the navigation is a bar at the bottom that goes to the pages', async ({
  page,
}) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${runID}`);
  const bar = page.getByRole('navigation', { name: 'Navigation' });
  await expect(bar).toBeVisible({ timeout: 60_000 });
  const box = await bar.boundingBox();
  expect(box.y + box.height).toBeGreaterThan(830);
  expect(box.width).toBeGreaterThan(380);
  const links = bar.locator('a[href]');
  expect(await links.count()).toBeGreaterThan(3);
  const target = await links.first().getAttribute('href');
  await links.first().click();
  await expect(page).toHaveURL(new RegExp(target.replace(/[?[\]]/g, '.')));
});

test('on a phone the page of a run starts with the dependency tree closed', async ({ page }) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/runs/${runID}`);
  await expect(page.getByText('Block runs').first()).toBeVisible({ timeout: 60_000 });
  await expect(page.getByText('Dependency tree', { exact: false })).toBeHidden();
  await page.getByRole('button', { name: 'Show panel' }).click();
  await expect(page.getByText('Dependency tree', { exact: false }).first()).toBeVisible();
});

test('a wide screen shows the panels as before', async ({ page }) => {
  await page.setViewportSize({ height: 900, width: 1400 });
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${runID}`);
  await expect(page.getByText('Log level', { exact: true })).toBeVisible({ timeout: 60_000 });
  await expect(page.getByRole('navigation', { name: 'Navigation' })).toHaveCount(0);
});

test('on a phone the logs columns line up with their headers', async ({ page }) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/logs?pipeline_run_id[]=${runID}`);
  const header = page.getByText('Message', { exact: true });
  await expect(header).toBeVisible({ timeout: 60_000 });
  const message = page.getByText(`phone-${SUFFIX}`).first();
  await expect(message).toBeVisible();
  const [h, m] = [await header.boundingBox(), await message.boundingBox()];
  expect(Math.abs(h.x - m.x)).toBeLessThan(12);
});

test('on a phone the run timeline scale labels do not overlap', async ({ page }) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/runs/${runID}`);
  const zero = page.getByText('0 s', { exact: true }).first();
  await expect(zero).toBeVisible({ timeout: 60_000 });
  const labels = page.getByText(/^\d+\.\d (s|min|h)$/);
  const boxes = [await zero.boundingBox()];
  for (let i = 0; i < await labels.count(); i += 1) {
    const box = await labels.nth(i).boundingBox();
    if (box && Math.abs(box.y - boxes[0].y) < 4) {
      boxes.push(box);
    }
  }
  expect(boxes.length).toBeGreaterThan(1);
  boxes.sort((a, b) => a.x - b.x);
  for (let i = 1; i < boxes.length; i += 1) {
    expect(boxes[i].x).toBeGreaterThanOrEqual(boxes[i - 1].x + boxes[i - 1].width);
  }
});

// The header's left part clipped what did not fit, and on a phone it was 5 px narrower than
// the logo: the foot of the L was cut and every page read "MageMI".
test('on a phone the header shows the whole logo', async ({ page }) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto('/pipelines');
  const brand = page.locator('[data-testid="page_header"] .mageml-brand');
  await expect(brand).toBeVisible({ timeout: 30_000 });
  const clipped = await brand.evaluate((element) => {
    const box = element.getBoundingClientRect();
    const cuts = [];
    for (let parent = element.parentElement; parent; parent = parent.parentElement) {
      const frame = parent.getBoundingClientRect();
      if (getComputedStyle(parent).overflowX !== 'visible'
        && (frame.right < box.right - 0.5 || frame.left > box.left + 0.5)) {
        cuts.push(`${parent.tagName} ${Math.round(frame.left)}..${Math.round(frame.right)}`);
      }
    }
    return cuts;
  });
  expect(clipped).toEqual([]);
  const right = await brand.evaluate(element => element.getBoundingClientRect().right);
  expect(right).toBeLessThanOrEqual(390);
});

// The templates page kept its 320 px category list beside the content, which left the
// content 70 px on a phone: the empty-state text ran one word per line and the button
// was cut at the edge. On a phone the categories are a row above the content.
test('on a phone the templates page gives its content the width', async ({ page }) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto('/templates');
  const button = page.getByRole('button', { name: 'New block template' });
  await expect(button).toBeVisible({ timeout: 30_000 });
  const box = await button.boundingBox();
  expect(box.x + box.width).toBeLessThanOrEqual(390);
  expect(box.x).toBeLessThan(100);

  const loader = page.getByText('Data loader', { exact: true });
  await loader.scrollIntoViewIfNeeded();
  await loader.click();
  const pageWidth = await page.evaluate(() => document.documentElement.scrollWidth);
  expect(pageWidth).toBeLessThanOrEqual(390);
});

// The compute page's own side panel (the service and its sections) stayed open on a phone
// and left the settings a column 180 px wide.
test('on a phone the compute settings get the width, and the sections open from their strip', async ({
  page,
}) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto('/compute');
  const field = page.getByText('Application name', { exact: true });
  await expect(field).toBeVisible({ timeout: 30_000 });
  expect((await field.boundingBox()).x).toBeLessThan(100);
  const resources = page.getByText('Resources', { exact: true });
  await expect(resources).toBeHidden();
  await page.getByRole('button', { name: 'Show sidebar' }).first().click();
  await expect(resources).toBeVisible();
});

// A run's sync card split into three equal columns: on a phone "Destination" ran out of
// the card and the runtime broke mid-word ("1 seco / nd").
test('on a phone a sync card keeps its text inside and whole', async ({ page }) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto(`/pipelines/${pipelineUUID}/syncs`);
  const label = page.getByText('Runtime', { exact: true }).first();
  await expect(label).toBeVisible({ timeout: 30_000 });
  const problems = await label.evaluate((element) => {
    let card = element.parentElement;
    while (card && !card.textContent.includes('Rows processed')) {
      card = card.parentElement;
    }
    while (card.parentElement && card.parentElement.textContent === card.textContent) {
      card = card.parentElement;
    }
    const frame = card.getBoundingClientRect();
    const found = [];
    card.querySelectorAll('p, span, div, h5').forEach((node) => {
      if (node.children.length || !node.textContent.trim()) {
        return;
      }
      const box = node.getBoundingClientRect();
      if (box.right > frame.right + 0.5) {
        found.push(`${node.textContent} runs out of the card`);
      }
    });
    const value = element.nextElementSibling;
    const range = document.createRange();
    range.selectNodeContents(value);
    const lines = new Set([...range.getClientRects()].map(rect => Math.round(rect.top))).size;
    if (lines > 1) {
      found.push(`runtime "${value.textContent}" on ${lines} lines`);
    }
    return found;
  });
  expect(problems).toEqual([]);

  // On a laptop the date stays whole too (it broke after "2026-12-").
  await page.setViewportSize({ height: 768, width: 1024 });
  await page.goto(`/pipelines/${pipelineUUID}/syncs`);
  const date = page.getByRole('heading').filter({ hasText: /^\d{4}-\d{2}-\d{2}/ }).first();
  const dateLines = await date.evaluate((element) => {
    const range = document.createRange();
    range.selectNodeContents(element);
    return new Set([...range.getClientRects()].map(rect => Math.round(rect.top))).size;
  });
  expect(dateLines).toBe(1);
});
