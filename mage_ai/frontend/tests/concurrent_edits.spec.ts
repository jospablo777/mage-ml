import { APIRequestContext, Browser, Page } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Two people (or two tabs) editing one pipeline. A save sent the code of every block, so the
 * second editor to save wrote back the code it had opened over the first one's edit, in any
 * block, and autosave did it every 10 seconds without a click (I-875).
 */

const SUFFIX = Date.now().toString(36);

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
});

test.afterAll(async () => {
  await apiContext.dispose();
});

async function pipelineWithTwoBlocks(name: string): Promise<string> {
  const uuid = await api.createPipeline(`${name}_${SUFFIX}`);
  await api.addBlock(uuid, {
    content: '# first\nx = 1\n',
    name: `first_${name}_${SUFFIX}`,
    type: 'data_loader',
  });
  await api.addBlock(uuid, {
    content: '# second\ny = 1\n',
    name: `second_${name}_${SUFFIX}`,
    type: 'transformer',
    upstream_blocks: [`first_${name}_${SUFFIX}`],
  });

  return uuid;
}

async function codeOf(uuid: string): Promise<string[]> {
  const body = await api.call('GET', `pipelines/${uuid}?includes_content=true`);

  return body.pipeline.blocks.map(block => block.content);
}

// A second person: their own browser session, signed in.
async function secondEditor(browser: Browser, baseURL: string): Promise<Page> {
  const context = await browser.newContext({ baseURL });
  const page = await context.newPage();
  await page.goto('/sign-in');
  await page.getByRole('textbox').first().fill('admin@admin.com');
  await page.locator('input[type="password"]').fill('admin');
  await page.locator('input[type="password"]').press('Enter');
  await expect(page.getByRole('button', { name: 'New' })).toBeVisible();

  return page;
}

async function open(page: Page, uuid: string) {
  await page.goto(`/pipelines/${uuid}/edit`);
  await expect(page.locator('.monaco-editor .view-lines')).toHaveCount(2);
}

// Types a line at the end of the block's code and saves with Cmd/Ctrl+S.
async function editAndSave(page: Page, uuid: string, index: number, line: string) {
  const editor = page.locator('.monaco-editor .view-lines').nth(index);
  await editor.click();
  await page.keyboard.press('ControlOrMeta+End');
  await page.keyboard.press('Enter');
  // Inserted whole: typed a key at a time, Monaco's suggestions took a key on a slow CI
  // runner ("y = 1" then "_b = 3": the y was lost).
  await page.keyboard.insertText(line);
  const saved = page.waitForResponse(response => response.request().method() === 'PUT'
    && response.url().includes(`/api/pipelines/${uuid}`));
  await page.keyboard.press('ControlOrMeta+s');

  return (await saved).json();
}

test('a save keeps the change another editor made to a block it did not edit', async ({
  browser,
  page,
}, testInfo) => {
  const uuid = await pipelineWithTwoBlocks('ui_concurrent_untouched');
  const other = await secondEditor(browser, testInfo.project.use.baseURL);
  try {
    await open(page, uuid);
    await open(other, uuid);
    expect((await editAndSave(page, uuid, 0, 'x_a = 2')).error).toBeUndefined();
    expect((await editAndSave(other, uuid, 1, 'y_b = 3')).error).toBeUndefined();

    const [first, second] = await codeOf(uuid);
    expect(first).toContain('x_a = 2');
    expect(second).toContain('y_b = 3');
  } finally {
    await other.context().close();
    await api.deletePipelineAndFiles(uuid);
  }
});

test('a save over another editor\'s change to the same block is refused', async ({
  browser,
  page,
}, testInfo) => {
  const uuid = await pipelineWithTwoBlocks('ui_concurrent_same');
  const other = await secondEditor(browser, testInfo.project.use.baseURL);
  try {
    await open(page, uuid);
    await open(other, uuid);
    expect((await editAndSave(page, uuid, 0, 'x_a = 2')).error).toBeUndefined();
    const refused = await editAndSave(other, uuid, 0, 'x_b = 3');
    expect(refused.error?.code).toBe(409);
    await expect(other.getByText(/changed since this editor opened it/).first()).toBeVisible();

    const [first] = await codeOf(uuid);
    expect(first).toContain('x_a = 2');
    expect(first).not.toContain('x_b = 3');

    // The first editor keeps saving its own edits: its base follows its saves.
    expect((await editAndSave(page, uuid, 0, 'x_c = 4')).error).toBeUndefined();
    expect((await codeOf(uuid))[0]).toContain('x_c = 4');
  } finally {
    await other.context().close();
    await api.deletePipelineAndFiles(uuid);
  }
});

test('a file saved over another editor\'s change is refused', async ({
  browser,
  page,
}, testInfo) => {
  const uuid = await pipelineWithTwoBlocks('ui_concurrent_file');
  const name = `settings_${SUFFIX}.yaml`;
  await api.writeFile('utils', name, 'value: 1\n');
  const other = await secondEditor(browser, testInfo.project.use.baseURL);

  async function openFile(editor: Page) {
    await editor.goto(`/pipelines/${uuid}/edit`);
    await editor.getByText('utils', { exact: true }).first().click();
    await editor.getByText(name, { exact: true }).first().click();
    await expect(editor.locator('.monaco-editor').filter({ hasText: 'value: 1' })).toBeVisible();
  }

  async function editFileAndSave(editor: Page, line: string) {
    await editor.locator('.monaco-editor').filter({ hasText: 'value: 1' }).last().click();
    await editor.keyboard.press('ControlOrMeta+End');
    await editor.keyboard.type(`\n${line}`);
    const saved = editor.waitForResponse(response => response.request().method() === 'PUT'
      && response.url().includes('/api/file_contents/'));
    // The Text Editor's File menu: headless Chromium does not hand Cmd+S to the editor's
    // own key binding (the action runs when called).
    await editor.getByText('File', { exact: true }).last().click();
    await editor.getByText('Save file and all changes').click();

    return (await saved).json();
  }

  try {
    await openFile(page);
    await openFile(other);
    expect((await editFileAndSave(page, 'first: 2')).error).toBeUndefined();
    const refused = await editFileAndSave(other, 'second: 3');
    expect(refused.error?.code).toBe(409);
    await expect(other.getByText(/changed since this editor opened it/).first()).toBeVisible();
    const { file_content: file } = await api.call(
      'GET', `file_contents/${encodeURIComponent(`utils/${name}`)}`,
    );
    expect(file.content).toContain('first: 2');
    expect(file.content).not.toContain('second: 3');
    // The first editor saves again from what it saved.
    expect((await editFileAndSave(page, 'third: 4')).error).toBeUndefined();
  } finally {
    await other.context().close();
    await api.call('DELETE', `files/${encodeURIComponent(`utils/${name}`)}`).catch(() => null);
    await api.deletePipelineAndFiles(uuid);
  }
});

