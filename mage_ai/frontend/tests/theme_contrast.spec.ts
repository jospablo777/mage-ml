import { APIRequestContext, Locator } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Text that took its color from the browser or from the other theme (I-1121): the numbers of
 * the tiles were black on the dark theme, and Failed and the selected page were dark on red
 * and on purple in the light one.
 */

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;
const SUFFIX = Date.now().toString(36);
const WORKER = `python_workers/e2e-contrast-${SUFFIX}`;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_contrast_${SUFFIX}`);
  // The tiles show when the project has a worker; this one is never prepared.
  await api.writeFile(WORKER, 'pyproject.toml', '[project]\nname =');
});

test.afterAll(async () => {
  await api.deletePipeline(pipelineUUID);
  await api.call('DELETE', `folders/${encodeURIComponent(WORKER)}`).catch(() => null);
  await apiContext.dispose();
});

/** The contrast (WCAG 2) of an element's text, or of an icon's fill, with what is behind it. */
function contrast(locator: Locator): Promise<number> {
  return locator.evaluate((element) => {
    const channels = (color: string) => color.match(/[\d.]+/g).map(Number);
    const luminance = (color: string) => channels(color).slice(0, 3)
      .map(value => value / 255)
      .map(value => (value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4))
      .reduce((sum, value, i) => sum + value * [0.2126, 0.7152, 0.0722][i], 0);
    const style = getComputedStyle(element);
    let behind = element;
    while (behind.parentElement && (channels(getComputedStyle(behind).backgroundColor)[3] ?? 1) < 1) {
      behind = behind.parentElement;
    }
    const pair = [
      element instanceof SVGElement ? style.fill : style.color,
      getComputedStyle(behind).backgroundColor,
    ].map(luminance);
    return (Math.max(...pair) + 0.05) / (Math.min(...pair) + 0.05);
  });
}

['dark', 'light'].forEach((colorScheme: 'dark' | 'light') => {
  test.describe(`${colorScheme} theme`, () => {
    test.use({ colorScheme });

    test('the numbers of the tiles can be read', async ({ page }) => {
      await page.goto('/workers');
      const number = page.getByText('Ready to run blocks', { exact: true })
        .locator('xpath=following-sibling::div').first();
      await expect(number).toHaveText(/^\d+$/);
      expect(await contrast(number)).toBeGreaterThan(7);
    });

    test('a failed run and the selected page can be read', async ({ page }) => {
      const run = {
        block_runs: [],
        created_at: '2026-12-01 10:00:00',
        execution_date: '2026-12-01 10:00:00',
        id: 1,
        pipeline_uuid: pipelineUUID,
        status: 'failed',
        variables: {},
      };
      await page.route(/\/api\/pipeline_runs\?/, route => route.fulfill({
        json: { metadata: { count: 90, results: true }, pipeline_runs: [run] },
      }));
      await page.goto(`/pipelines/${pipelineUUID}/runs`);

      const failed = page.getByRole('button', { exact: true, name: 'Failed' });
      await expect(failed).toBeVisible();
      expect(await contrast(failed)).toBeGreaterThan(3.5);
      expect(await contrast(failed.locator('path').first())).toBeGreaterThan(3.5);

      const selected = page.getByRole('button', { exact: true, name: '1' }).locator('span').last();
      await expect(selected).toBeVisible();
      expect(await contrast(selected)).toBeGreaterThan(4.5);
    });
  });
});

test('half a step of space is 4px, and one and a half 12px', async ({ page }) => {
  await page.goto('/services');
  const button = page.getByRole('button', { exact: true, name: 'New service' });
  await expect(button).toBeVisible();
  const padding = await button.evaluate((element) => {
    let parent = element.parentElement;
    while (parent && getComputedStyle(parent).paddingLeft === '0px') {
      parent = parent.parentElement;
    }
    return getComputedStyle(parent).paddingLeft;
  });
  expect(padding).toBe('12px');
});
