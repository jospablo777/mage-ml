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
  // The editor's visible window, not its lines: a click goes to an element's center, and
  // the lines of a block with a line longer than the editor is wide are wider than the
  // window. Playwright scrolled the column sideways to reach their center, which then lay
  // under the overview ruler or the file tree, and the click waited out the test (G1, I-1043).
  await page.locator('.monaco-editor .overflow-guard').nth(index).click();
  await page.keyboard.press('ControlOrMeta+Enter');
}

const NOT_TAKEN = /did not take the run|being replaced by a new kernel when the run was sent/;

// Runs a block and waits for the text it shows. In CI the kernel sometimes stops taking
// runs after an interrupt (I-939): MageML then says so, starts a new kernel, and the block
// runs when run again. The log tells how often that happened.
async function runUntilShown(page: Page, index: number, shown: string | RegExp, label: string) {
  const expected = page.getByText(shown).first();
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    await run(page, index);
    // Only a report about this run counts. A run clears its block's earlier output, a report
    // included, so the count is taken once the run has started.
    await page.waitForTimeout(1500);
    const reported = await page.getByText(NOT_TAKEN).count();
    await expect.poll(
      async () => (await expected.isVisible())
        || (await page.getByText(NOT_TAKEN).count()) > reported,
      { timeout: 90000 },
    ).toBe(true);
    if (await expected.isVisible()) {
      return;
    }
    console.log(`kernel recovery: ${label}: the run was not taken (attempt ${attempt}); again`);
  }
  await expect(expected).toBeVisible({ timeout: 1000 });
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
    await runUntilShown(page, 1, 'the next block ran', 'after the interrupt');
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
    const started = Date.now();
    // The editor tells why the run ended, not a block running forever (I-879).
    await runUntilShown(
      page, 0, /The kernel stopped while .* ran: it exited with code 1/, 'the dying block',
    );
    console.log(`kernel recovery: death shown after ${Date.now() - started} ms`);
    await runUntilShown(page, 1, 'the next block ran', 'after the death');
    console.log(`kernel recovery: next output after ${Date.now() - started} ms`);
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});

test('a kernel that stops taking runs says so and the next block runs', async ({ page }) => {
  // The kernel finishes the block, says it is idle, then stops (SIGSTOP a second later):
  // alive, and answering nothing, as kernels in CI were after an interrupt (I-939).
  // The run that never reached the new kernel (I-942) was the run helper's click, which
  // never reached the editor (G1); 50 repeats of this spec passed once it clicks the
  // editor's window. The guard is also tested against a kernel frozen from outside in
  // mage_ai/tests/server/test_kernel_watch_real.py.
  test.setTimeout(240000);
  const uuid = await pipelineWith('ui_kernel_quiet', `
import os
import signal
import threading

@transformer
def go_quiet(*args, **kwargs):
    threading.Timer(1, lambda: os.kill(os.getpid(), signal.SIGSTOP)).start()
    print('going ' + 'quiet')
`);
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    await run(page, 0);
    await expect(page.getByText('going quiet').first()).toBeVisible({ timeout: 60000 });
    await page.waitForTimeout(3000);
    const started = Date.now();
    await run(page, 1);
    await expect(page.getByText(/The kernel stopped before .* ran: it did not take the run/).first())
      .toBeVisible({ timeout: 90000 });
    console.log(`kernel recovery: a quiet kernel reported after ${Date.now() - started} ms`);
    await runUntilShown(page, 1, 'the next block ran', 'after the quiet kernel');
    console.log(`kernel recovery: next output after ${Date.now() - started} ms`);
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});

test('a block interrupted while it runs runs again from the keyboard', async ({ page }) => {
  // Ctrl+Enter kept the run function of the moment the block started: the editor took the
  // block for running after its run ended, and the next Ctrl+Enter did nothing (CI: the
  // block MageML asked to run again after a new kernel never ran; G1).
  test.setTimeout(240000);
  const flag = `/tmp/mage_rerun_${SUFFIX}`;
  const uuid = await api.createPipeline(`ui_kernel_rerun_${SUFFIX}`);
  await api.addBlock(uuid, {
    content: `
import os
import time

@transformer
def rerun(*args, **kwargs):
    if not os.path.exists('${flag}'):
        open('${flag}', 'w').close()
        print('first run ' + 'waits')
        time.sleep(3600)
    print('second run ' + 'ran')
`,
    name: `rerun_${SUFFIX}`,
    type: 'transformer',
  });
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    await run(page, 0);
    await expect(page.getByText('first run waits').first()).toBeVisible({ timeout: 60000 });
    await page.getByRole('button', { exact: true, name: 'Run' }).click();
    await page.getByText('Interrupt kernel', { exact: true }).click();
    await expect(page.getByText(/KeyboardInterrupt/).first()).toBeVisible({ timeout: 30000 });
    // In CI the kernel may not take the run after the interrupt: MageML says so and starts
    // a new kernel, and the run asked for again runs (I-939).
    await runUntilShown(page, 0, 'second run ran', 'the same block after the interrupt');
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
