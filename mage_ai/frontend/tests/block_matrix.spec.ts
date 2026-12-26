import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Output text is built at run time ('a ' + 'b'), so the code in the editor never matches
 * what the test looks for.
 *
 * Each kind of block as a person runs it in the editor: one pipeline per case, the block
 * run with Cmd/Ctrl+Enter, its output (or its error, readably) on the page. The time from
 * the keystroke to the output is recorded in the report (annotations) and held under a
 * bound, so an editor that became slow fails here. R and Rust blocks have their own specs
 * (their toolchains build first).
 */

const SUFFIX = Date.now().toString(36);
// The first case starts the kernel; the others reuse it. Each time is printed and kept in
// the report's annotations.
const FIRST_RUN_MS = 60000;

type Case = {
  name: string;
  block: { content: string; language?: string; type: string; configuration?: Record<string, unknown> };
  // What shows on the page once the block ran.
  shows: (page) => Promise<void>;
};

const CASES: Case[] = [
  {
    block: {
      content: `
@data_loader
def load(*args, **kwargs):
    import pandas as pd
    return pd.DataFrame({'city': ['Zürich', 'São Paulo'], 'n': [1, 2]})
`,
      type: 'data_loader',
    },
    name: 'python_loader_frame',
    shows: page => expect(page.getByRole('gridcell', { exact: true, name: 'São Paulo' }))
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
  {
    block: {
      content: `
@transformer
def transform(*args, **kwargs):
    print('printed by ' + 'the block')
    return {'answer': 42}
`,
      type: 'transformer',
    },
    name: 'python_print_and_dict',
    shows: page => expect(page.getByText('printed by the block').first())
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
  {
    block: {
      content: `
@transformer
def transform(*args, **kwargs):
    raise ValueError('the value 7 is not allowed')
`,
      type: 'transformer',
    },
    name: 'python_error',
    shows: page => expect(page.getByText(/ValueError: the value 7 is not allowed/).first())
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
  {
    block: {
      content: `
@data_loader
def load(*args, **kwargs):
    import pandas as pd
    return pd.DataFrame({'id': range(100_000), 'v': ['x'] * 100_000})
`,
      type: 'data_loader',
    },
    name: 'python_large_frame',
    shows: page => expect(page.getByRole('columnheader', { exact: true, name: 'v' }))
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
  {
    block: {
      configuration: { data_provider: 'duckdb', data_provider_profile: 'default' },
      content: 'SELECT 41 + 1 AS answer, \'Zürich\' AS city',
      language: 'sql',
      type: 'transformer',
    },
    name: 'sql_duckdb',
    shows: page => expect(page.getByRole('columnheader', { exact: true, name: 'answer' }))
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
  {
    block: {
      content: `
@sensor
def check(*args, **kwargs) -> bool:
    print('sensor ' + 'checked')
    return True
`,
      type: 'sensor',
    },
    name: 'python_sensor',
    shows: page => expect(page.getByText('sensor checked').first())
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
  {
    block: {
      content: `
@data_exporter
def export(*args, **kwargs):
    print('exported ' + 'nothing')
`,
      type: 'data_exporter',
    },
    name: 'python_exporter',
    shows: page => expect(page.getByText('exported nothing').first())
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
  {
    block: {
      content: `
@custom
def run(*args, **kwargs):
    print('custom ' + 'block ran')
    return [1, 2, 3]
`,
      type: 'custom',
    },
    name: 'python_custom',
    shows: page => expect(page.getByText('custom block ran').first())
      .toBeVisible({ timeout: FIRST_RUN_MS }),
  },
];

let apiContext: APIRequestContext;
let api: MageApi;
const pipelines: Record<string, string> = {};

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
  for (const { block, name } of CASES) {
    const uuid = await api.createPipeline(`ui_matrix_${name}_${SUFFIX}`);
    await api.addBlock(uuid, { language: 'python', name: `${name}_${SUFFIX}`, ...block });
    pipelines[name] = uuid;
  }
});

test.afterAll(async () => {
  for (const uuid of Object.values(pipelines)) {
    await api.deletePipelineAndFiles(uuid);
  }
  await apiContext.dispose();
});

for (const { name, shows } of CASES) {
  test(`a ${name.replace(/_/g, ' ')} block runs in the editor`, async ({ page }, testInfo) => {
    test.setTimeout(180000);
    await page.goto(`/pipelines/${pipelines[name]}/edit`);
    const editor = page.locator('.monaco-editor .view-lines').first();
    await expect(editor).toBeVisible();
    await editor.click();
    const started = Date.now();
    await page.keyboard.press('ControlOrMeta+Enter');
    await shows(page);
    const took = Date.now() - started;
    testInfo.annotations.push({ description: `${took} ms`, type: 'run to output' });
    console.log(`block matrix: ${name} ${took} ms`);
  });
}

test('a markdown block renders its text', async ({ page }) => {
  const uuid = await api.createPipeline(`ui_matrix_markdown_${SUFFIX}`);
  try {
    await api.addBlock(uuid, {
      content: '# Daily orders\n\nRows **checked** against the contract.',
      language: 'markdown',
      name: `notes_${SUFFIX}`,
      type: 'markdown',
    });
    await page.goto(`/pipelines/${uuid}/edit`);
    await expect(page.getByRole('heading', { name: 'Daily orders' })).toBeVisible();
    // Rendered: the asterisks of the bold word are gone.
    await expect(page.getByText('Rows checked against the contract.', { exact: true }))
      .toBeVisible();
  } finally {
    await api.deletePipelineAndFiles(uuid);
  }
});
