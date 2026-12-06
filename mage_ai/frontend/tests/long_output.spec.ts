import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * A block that prints a lot. 300,000 lines blanked the editor's page ("Application error",
 * a `push(...lines)` past the engine's argument limit) and 100,000 took 12 s to show (each
 * message's text joined onto all the text before it). The output shows the last lines under
 * a line that counts the others, and the page stays usable.
 */

const SUFFIX = Date.now().toString(36);

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
  await api.restartKernel();
});

test.afterAll(async () => {
  await apiContext.dispose();
});

test('a block that prints 300,000 lines shows its last lines and the page stays', async ({
  page,
}, testInfo) => {
  test.setTimeout(240000);
  const uuid = await api.createPipeline(`ui_long_output_${SUFFIX}`);
  await api.addBlock(uuid, {
    content: [
      '@data_loader',
      'def load(*args, **kwargs):',
      '    for i in range(300_000):',
      '        print(f\'line {i} of the log \' + \'x\' * 40)',
      '    print(\'the last \' + \'line\')',
      '    return {\'done\': True}',
    ].join('\n'),
    name: `long_output_${SUFFIX}`,
    type: 'data_loader',
  });
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    await page.locator('.monaco-editor .view-lines').first().click();
    const started = Date.now();
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect(page.getByText('the last line').first()).toBeVisible({ timeout: 120000 });
    const took = Date.now() - started;
    testInfo.annotations.push({ description: `${took} ms`, type: 'run to last line' });
    console.log(`long output: last line after ${took} ms`);
    await expect(page.getByText(/earlier lines not shown: the last 2,000 of/).first())
      .toBeVisible();
    await expect(page.getByText('Application error')).toHaveCount(0);
    // The page answers: the editor still takes a keystroke.
    await page.locator('.monaco-editor .view-lines').first().click();
    await page.keyboard.press('End');
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
