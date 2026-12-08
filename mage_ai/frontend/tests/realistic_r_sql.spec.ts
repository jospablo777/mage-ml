import { APIRequestContext, Page } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Q2: a pipeline in three languages, run block by block from the editor: a Python loader,
 * a SQL block on DuckDB that reads its output, and an R block (tidyverse) on the SQL
 * block's output, each result checked on screen. Runs where the server has an R
 * environment (MAGE_E2E_R, CI's polyglot group).
 */

const SUFFIX = Date.now().toString(36);

const LOAD = `import numpy as np
import pandas as pd


@data_loader
def load_sales(*args, **kwargs):
    rng = np.random.default_rng(11)
    n = 200
    return pd.DataFrame({
        'sale_id': np.arange(1, n + 1),
        'sold_at': pd.date_range('2026-03-01', periods=n, freq='9h'),
        'store': rng.choice(['Heredia', 'Cartago', 'Limón'], n),
        'amount': rng.gamma(2.0, 30.0, n).round(2),
    })
`;

const MONTHLY = `SELECT
  store,
  date_trunc('month', sold_at) AS month,
  COUNT(*) AS sales,
  ROUND(SUM(amount), 2) AS revenue
FROM {{ df_1 }}
GROUP BY ALL
ORDER BY month, store
`;

const SHARES = `suppressPackageStartupMessages(library(tidyverse))

#* @transformer
transform <- function(df_1, ...) {
  df_1 |>
    group_by(month) |>
    mutate(share = round(revenue / sum(revenue), 3)) |>
    ungroup() |>
    arrange(month, desc(share))
}
`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.skip(!process.env.MAGE_E2E_R, 'The server has no R environment.');
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_polyglot_${SUFFIX}`);
  await api.addBlock(pipelineUUID, {
    content: LOAD, name: `load_sales_${SUFFIX}`, type: 'data_loader',
  });
  await api.addBlock(pipelineUUID, {
    configuration: { data_provider: 'duckdb', data_provider_profile: 'default' },
    content: MONTHLY,
    language: 'sql',
    name: `monthly_${SUFFIX}`,
    type: 'transformer',
    upstream_blocks: [`load_sales_${SUFFIX}`],
  });
  await api.addBlock(pipelineUUID, {
    content: SHARES,
    language: 'r',
    name: `shares_${SUFFIX}`,
    type: 'transformer',
    upstream_blocks: [`monthly_${SUFFIX}`],
  });
});

test.afterAll(async () => {
  if (api) {
    await api.deletePipelineAndFiles(pipelineUUID);
    await apiContext.dispose();
  }
});

async function runBlock(page: Page, index: number) {
  const editor = page.locator('.monaco-editor .view-lines').nth(index);
  await expect(editor).toBeVisible({ timeout: 60_000 });
  await editor.click();
  await page.keyboard.press('ControlOrMeta+Enter');
}

test('a Python, SQL and R pipeline runs block by block from the editor', async ({ page }) => {
  test.setTimeout(300_000);
  await page.goto(`/pipelines/${pipelineUUID}/edit`);
  await expect(page.locator('.monaco-editor .view-lines')).toHaveCount(3, { timeout: 60_000 });

  await runBlock(page, 0);
  await expect(page.getByRole('columnheader', { exact: true, name: 'store' }).first())
    .toBeVisible({ timeout: 120_000 });

  // DuckDB reads the loader's output as df_1.
  await runBlock(page, 1);
  await expect(page.getByRole('columnheader', { exact: true, name: 'revenue' }).first())
    .toBeVisible({ timeout: 120_000 });

  // R reads the SQL block's output, accents and all.
  await runBlock(page, 2);
  await expect(page.getByRole('columnheader', { exact: true, name: 'share' }).first())
    .toBeVisible({ timeout: 180_000 });
  await expect(page.getByText('Limón').first()).toBeVisible();

  await expect(page.getByText(/could not be shown|Traceback \(most recent call last\)/))
    .toHaveCount(0);
});
