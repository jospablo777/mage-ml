import { APIRequestContext, Page } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * A block that never ends, and one that kills its kernel: the editor must get the person
 * out of both without a page reload, and the next block must run.
 */

const SUFFIX = Date.now().toString(36);

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
  // A kernel left busy by an earlier spec would hold every run here.
  await api.restartKernel();
});

test.afterAll(async () => {
  await apiContext.dispose();
});

async function pipelineWith(name: string, first: string): Promise<string> {
  const uuid = await api.createPipeline(`${name}_${SUFFIX}`);
  await api.addBlock(uuid, { content: first, name: `first_${name}_${SUFFIX}`, type: 'transformer' });
  await api.addBlock(uuid, {
    content: `
@transformer
def after(*args, **kwargs):
    print('the next ' + 'block ran')
`,
    name: `after_${name}_${SUFFIX}`,
    type: 'transformer',
  });

  return uuid;
}

async function run(page: Page, index: number) {
  await page.locator('.monaco-editor .view-lines').nth(index).click();
  await page.keyboard.press('ControlOrMeta+Enter');
}

test('a block that never ends is interrupted and the next block runs', async ({ page }) => {
  test.setTimeout(180000);
  const uuid = await pipelineWith('ui_kernel_hang', `
import time

@transformer
def hang(*args, **kwargs):
    print('waiting ' + 'forever')
    time.sleep(3600)
`);
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    await run(page, 0);
    await expect(page.getByText('waiting forever').first()).toBeVisible({ timeout: 60000 });
    const started = Date.now();
    await page.getByRole('button', { exact: true, name: 'Run' }).click();
    await page.getByText('Interrupt kernel', { exact: true }).click();
    // The block stops with the interrupt, readably.
    await expect(page.getByText(/KeyboardInterrupt/).first()).toBeVisible({ timeout: 30000 });
    console.log(`kernel recovery: interrupt shown after ${Date.now() - started} ms`);
    await run(page, 1);
    await expect(page.getByText('the next block ran').first()).toBeVisible({ timeout: 30000 });
    console.log(`kernel recovery: interrupt to next output ${Date.now() - started} ms`);
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});

test('a block queued behind an interrupted one says it did not run', async ({ page }) => {
  test.setTimeout(180000);
  const uuid = await pipelineWith('ui_kernel_queue', `
import time

@transformer
def hang(*args, **kwargs):
    print('waiting ' + 'forever')
    time.sleep(3600)
`);
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    await run(page, 0);
    await expect(page.getByText('waiting forever').first()).toBeVisible({ timeout: 60000 });
    await run(page, 1);
    await page.getByRole('button', { exact: true, name: 'Run' }).click();
    await page.getByText('Interrupt kernel', { exact: true }).click();
    // The kernel drops a run queued behind one that stopped with an error; the block
    // showed a green check as if it had run.
    await expect(page.getByText(/Not run: the kernel dropped this run/).first())
      .toBeVisible({ timeout: 30000 });
    await expect(page.getByText('the next block ran')).toHaveCount(0);
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});

test('a block that kills its kernel says so and the next block runs', async ({ page }) => {
  test.setTimeout(180000);
  const uuid = await pipelineWith('ui_kernel_death', `
import os

@transformer
def die(*args, **kwargs):
    os._exit(1)
`);
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    await run(page, 0);
    const started = Date.now();
    // The editor tells why the run ended, not a block running forever (I-879).
    await expect(page.getByText(/The kernel stopped while .* ran: it exited with code 1/).first())
      .toBeVisible({ timeout: 30000 });
    console.log(`kernel recovery: death shown after ${Date.now() - started} ms`);
    await run(page, 1);
    await expect(page.getByText('the next block ran').first()).toBeVisible({ timeout: 60000 });
    console.log(`kernel recovery: next output after ${Date.now() - started} ms`);
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
