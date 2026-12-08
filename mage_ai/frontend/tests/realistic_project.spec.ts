import { APIRequestContext, Page } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Q2: a pipeline as people write them, run block by block from the editor, each result
 * checked on screen. The values are the ones that broke the editor before: a month Period,
 * exact decimals, time-zoned times, categories (I-973), a fitted scikit-learn Pipeline whose
 * diagram the output shows (MA0), and a file written by the exporter.
 */

const SUFFIX = Date.now().toString(36);

const LOAD = `import decimal

import numpy as np
import pandas as pd


@data_loader
def load_orders(*args, **kwargs):
    rng = np.random.default_rng(3)
    n = 120
    placed = pd.date_range('2026-01-01', periods=n, freq='37h', tz='America/Costa_Rica')
    return pd.DataFrame({
        'order_id': np.arange(1000, 1000 + n),
        'placed_at': placed,
        'month': placed.tz_localize(None).to_period('M'),
        'region': pd.Categorical(rng.choice(['north', 'south', 'east'], n)),
        'amount': [decimal.Decimal(f'{v:.2f}') for v in rng.gamma(2.0, 40.0, n)],
        'items': rng.integers(1, 6, n),
    })
`;

const SUMMARIZE = `@transformer
def summarize(orders, *args, **kwargs):
    orders = orders.assign(amount=orders['amount'].astype(float))
    summary = orders.groupby(['month', 'region'], observed=True).agg(
        orders=('order_id', 'count'),
        revenue=('amount', 'sum'),
    ).reset_index()
    summary['revenue'] = summary['revenue'].round(2)
    return summary
`;

const TRAIN = `@transformer
def train(orders, *args, **kwargs):
    from sklearn.compose import ColumnTransformer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    data = orders.assign(amount=orders['amount'].astype(float))
    target = (data['amount'] > data['amount'].median()).astype(int)
    model = Pipeline([
        ('prepare', ColumnTransformer([
            ('numbers', StandardScaler(), ['items']),
            ('regions', OneHotEncoder(), ['region']),
        ])),
        ('classify', LogisticRegression(max_iter=500)),
    ])
    return model.fit(data[['items', 'region']], target)
`;

const EXPORT = `import os


@data_exporter
def export(summary, *args, **kwargs):
    path = os.path.join(kwargs.get('repo_path') or '.', 'realistic_${SUFFIX}.parquet')
    summary.to_parquet(path)
    print(f'wrote {len(summary)} rows to realistic_${SUFFIX}.parquet')
`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.setTimeout(240_000);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_realistic_${SUFFIX}`);
  await api.addBlock(pipelineUUID, { content: LOAD, name: `load_orders_${SUFFIX}`, type: 'data_loader' });
  await api.addBlock(pipelineUUID, {
    content: SUMMARIZE, name: `summarize_${SUFFIX}`, type: 'transformer',
    upstream_blocks: [`load_orders_${SUFFIX}`],
  });
  await api.addBlock(pipelineUUID, {
    content: TRAIN, name: `train_${SUFFIX}`, type: 'transformer',
    upstream_blocks: [`load_orders_${SUFFIX}`],
  });
  await api.addBlock(pipelineUUID, {
    content: EXPORT, name: `export_${SUFFIX}`, type: 'data_exporter',
    upstream_blocks: [`summarize_${SUFFIX}`],
  });
});

test.afterAll(async () => {
  await api.deletePipelineAndFiles(pipelineUUID);
  // The exporter's file, in the project's root.
  await api.call('DELETE', `files/${encodeURIComponent(`realistic_${SUFFIX}.parquet`)}`)
    .catch(() => null);
  await apiContext.dispose();
});

async function runBlock(page: Page, index: number) {
  const editor = page.locator('.monaco-editor .view-lines').nth(index);
  await expect(editor).toBeVisible({ timeout: 60_000 });
  await editor.click();
  await page.keyboard.press('ControlOrMeta+Enter');
}

test('a realistic pipeline runs block by block from the editor and shows each result', async ({
  page,
}) => {
  test.setTimeout(300_000);
  await page.setViewportSize({ height: 1000, width: 1500 });
  await page.goto(`/pipelines/${pipelineUUID}/edit`);

  // The loader: its table with the month Period, decimals and zoned times.
  await runBlock(page, 0);
  await expect(page.getByRole('columnheader', { exact: true, name: 'month' }))
    .toBeVisible({ timeout: 120_000 });
  // The month as pandas shows it, not its count since 1970 (I-1000: "672").
  await expect(page.getByText('2026-01', { exact: true }).first()).toBeVisible();
  await expect(page.getByText('672', { exact: true })).toHaveCount(0);
  await expect(page.getByRole('columnheader', { exact: true, name: 'amount' })).toBeVisible();

  // The summary, from the loader's stored output.
  await runBlock(page, 1);
  await expect(page.getByRole('columnheader', { exact: true, name: 'revenue' }))
    .toBeVisible({ timeout: 120_000 });

  // The model: scikit-learn's diagram with its nested steps.
  await runBlock(page, 2);
  await expect(page.getByText('LogisticRegression').first()).toBeVisible({ timeout: 120_000 });
  await expect(page.getByText('OneHotEncoder').first()).toBeVisible();

  // The exporter writes the file and says so.
  await runBlock(page, 3);
  await expect(page.getByText(new RegExp(`wrote \\d+ rows to realistic_${SUFFIX}`)).first())
    .toBeVisible({ timeout: 120_000 });

  // Nothing in the editor reports a failure, and the blocks are all still there.
  await expect(page.getByText(/could not be shown|Traceback \(most recent call last\)/))
    .toHaveCount(0);
  await page.reload();
  await expect(page.locator('.monaco-editor .view-lines')).toHaveCount(4, { timeout: 60_000 });
});
