import { APIRequestContext } from '@playwright/test';

import { MageApi, OUTPUT_LOADER, OUTPUT_TRANSFORMER } from './api';
import { expect, test } from './base';
import { scrollOutputToLastColumn } from './utils';

// Module scope is evaluated again in each worker, so a retry creates a new pipeline.
const SUFFIX = Date.now().toString(36);
const LOADER = `ui_load_${SUFFIX}`;
const TRANSFORMER = `ui_transform_${SUFFIX}`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({
    baseURL: testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_outputs_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: OUTPUT_LOADER,
    name: LOADER,
    type: 'data_loader',
  });
  await api.addBlock(pipelineUUID, {
    content: OUTPUT_TRANSFORMER,
    name: TRANSFORMER,
    type: 'transformer',
    upstream_blocks: [LOADER],
  });
});

// A fresh kernel for each test: on CI the kernel sometimes stopped running code after a
// few runs, and every later test of the server failed with it.
test.beforeEach(async () => {
  await api.restartKernel();
});

test.afterAll(async () => {
  await api.deletePipeline(pipelineUUID);
  await apiContext.dispose();
});

test('run a block in the editor and render its output table', async ({ page }) => {
  await page.goto(`/pipelines/${pipelineUUID}/edit`);

  // Monaco renders the code lines over its input element, so click a rendered line.
  const editor = page.locator('.monaco-editor .view-lines').first();
  await expect(editor).toBeVisible();
  await editor.click();
  await page.keyboard.press('ControlOrMeta+Enter');

  await expect(page.getByRole('columnheader', { exact: true, name: 'attrs' })).toBeVisible({
    timeout: 90000,
  });
  await scrollOutputToLastColumn(page);
  await expect(page.getByRole('columnheader', { exact: true, name: 'tags' })).toBeVisible();
  // Outputs open in ColumnAtlas; nested pandas values are stored as JSON text.
  await expect(page.getByRole('gridcell', { exact: true, name: '["y", "z"]' })).toBeVisible();
});

test('show the output of a block run started by a trigger', async ({ page }) => {
  // The scheduler picks up the trigger on its next tick, then runs both blocks.
  test.setTimeout(240000);
  const run = await api.runOnce(pipelineUUID, 'ui_outputs_once');
  expect(run.status).toBe('completed');

  await page.goto(`/pipelines/${pipelineUUID}/runs/${run.id}`);
  // The block runs table's row (it names the trigger); the run's timeline table has a row
  // for the block too.
  await page.getByRole('row')
    .filter({ hasText: TRANSFORMER })
    .filter({ hasText: 'ui_outputs_once' })
    .getByRole('cell', { name: 'completed' })
    .click();

  await expect(page.getByRole('button', { name: 'Block output' })).toBeVisible();
  await scrollOutputToLastColumn(page);
  await expect(page.getByRole('columnheader', { exact: true, name: 'n_tags' })).toBeVisible();
  // The transformer records the dtypes it received from the loader's stored output.
  const dtypes = page.getByRole('gridcell', { name: /^id=int64,ni=Int64,cat=category,/ }).first();
  await expect(dtypes).toBeVisible();
});

// I-973 and Q0 (owner, 2026-12-07): a Period column made the preview fail, the editor's
// request failed, and the block disappeared from the editor.
const HARD_LOADER = `import pandas as pd
import pyarrow as pa


class Tag:
    def __init__(self, name):
        self.name = name

    def __repr__(self):
        return f'Tag({self.name})'


@data_loader
def load(*args, **kwargs):
    return pd.DataFrame({
        'billing_period': pd.Series(pd.period_range('2026-01', periods=3, freq='M')),
        'amount_exact': pd.Series(
            pa.array(['1.10', '2.25', '3.00']).cast(pa.decimal128(12, 2)),
            dtype=pd.ArrowDtype(pa.decimal128(12, 2)),
        ),
        'tag': [Tag('a'), Tag('b'), Tag('c')],
        # Bytes that are not UTF-8 failed the notebook's preview; an ID past 2**53 was
        # rounded by the browser (I-993).
        'raw': [b'\\xff\\x00', b'abc', None],
        'big_id': pd.array([9007199254740993, 1, 2], dtype='Int64'),
    })
`;

// A scratchpad block's last expression is shown by the kernel itself (custom_output.py),
// not by the stored output: bytes that are not UTF-8 failed that preview, and a big ID was
// rounded (I-998).
const SCRATCH = `import pandas as pd

pd.DataFrame({
    'raw_scratch': [b'\\xff\\x00', b'abc', None],
    'big_scratch': pd.array([9007199254740993, 1, 2], dtype='Int64'),
})
`;

// HTML outputs run their scripts (a Plotly figure needs them). A script that does not parse,
// as an output cut while it streams in, threw from appendChild and failed the page (CI,
// 2026-12-08); and the renderer drew only the first HTML it got.
const HTML_CELL = `import random

from IPython.display import HTML

n = random.randint(1000000, 9999999)
HTML(f'<div id="ran_${SUFFIX}"></div>'
     f'<script>document.getElementById("ran_${SUFFIX}").textContent = "script-ran-{n}";</script>'
     f'<b>shown-{n}</b><script>if (</script>')
`;

test('an HTML output runs its scripts, survives a broken one, and updates', async ({ page }) => {
  const uuid = await api.createPipeline(`ui_html_outputs_${SUFFIX}`);
  await api.addBlock(uuid, { content: HTML_CELL, name: `html_${SUFFIX}`, type: 'scratchpad' });
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    const editor = page.locator('.monaco-editor .view-lines').first();
    await expect(editor).toBeVisible();
    const shown = async () => {
      const text = await page.getByText(/^shown-\d{7}$/).first().textContent();
      const ran = await page.getByText(/^script-ran-\d{7}$/).first().textContent();
      return [text.slice('shown-'.length), ran.slice('script-ran-'.length)];
    };
    await editor.click();
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect(page.getByText(/^shown-\d{7}$/).first()).toBeVisible({ timeout: 90000 });
    await expect(page.getByText(/^script-ran-\d{7}$/).first()).toBeVisible();
    const [first, firstRan] = await shown();
    expect(firstRan).toBe(first);

    // Run again: the new output is drawn, its script run (the old renderer kept the first).
    await editor.click();
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect.poll(async () => (await shown())[0], { timeout: 90000 }).not.toBe(first);
    const [second, secondRan] = await shown();
    expect(secondRan).toBe(second);
  } finally {
    await api.deletePipeline(uuid);
  }
});

test('a scratchpad shows bytes and big integers exactly', async ({ page }) => {
  const uuid = await api.createPipeline(`ui_scratch_outputs_${SUFFIX}`);
  await api.addBlock(uuid, { content: SCRATCH, name: `scratch_${SUFFIX}`, type: 'scratchpad' });
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    const editor = page.locator('.monaco-editor .view-lines').first();
    await expect(editor).toBeVisible();
    await editor.click();
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect(page.getByRole('columnheader', { exact: true, name: 'raw_scratch' }))
      .toBeVisible({ timeout: 90000 });
    await expect(page.getByRole('cell', { exact: true, name: '9007199254740993' })).toBeVisible();
    await expect(page.getByRole('cell', { exact: true, name: '\\xff00' })).toBeVisible();
  } finally {
    await api.deletePipeline(uuid);
  }
});

test('a block whose output pandas cannot write as JSON shows it and stays in the editor', async ({ page }) => {
  const uuid = await api.createPipeline(`ui_hard_outputs_${SUFFIX}`);
  await api.addBlock(uuid, { content: HARD_LOADER, name: `hard_load_${SUFFIX}`, type: 'data_loader' });
  try {
    await page.goto(`/pipelines/${uuid}/edit`);
    const editor = page.locator('.monaco-editor .view-lines').first();
    await expect(editor).toBeVisible();
    await editor.click();
    await page.keyboard.press('ControlOrMeta+Enter');
    await expect(page.getByRole('columnheader', { exact: true, name: 'billing_period' }))
      .toBeVisible({ timeout: 90000 });
    await expect(page.getByRole('cell', { exact: true, name: '2026-01' })).toBeVisible();
    await expect(page.getByRole('cell', { exact: true, name: '9007199254740993' })).toBeVisible();
    await expect(page.getByRole('cell', { exact: true, name: '\\xff00' })).toBeVisible();
    await expect(page.getByText(/stored with pickle, so the next blocks receive it as it is/)).toBeVisible();

    // Loaded again, as the page loads a pipeline: the block and its output are there.
    await page.reload();
    await expect(page.locator('.monaco-editor .view-lines').first()).toBeVisible({ timeout: 60000 });
    await expect(page.getByRole('columnheader', { exact: true, name: 'billing_period' }))
      .toBeVisible({ timeout: 60000 });
  } finally {
    await api.deletePipeline(uuid);
  }
});
