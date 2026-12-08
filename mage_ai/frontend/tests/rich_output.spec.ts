import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Block output written with rich (markup, tables, panels, progress bars, RichHandler logs):
 * the editor shows it readable, in the theme's colors, as a terminal would, and the block's
 * DataFrame in Column Atlas beside it (RICH1, I-1008). A run without edits is not an
 * unsaved change (I-1009).
 */

const SUFFIX = Date.now().toString(36);
const BLOCK = `rich_${SUFFIX}`;

const CODE = `
import logging
import time

from rich import print as rprint
from rich.console import Console
from rich.logging import RichHandler
from rich.panel import Panel
from rich.progress import track
from rich.table import Table

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def load(*args, **kwargs):
    rprint(f'[bold red]alert[/bold red] total [green]{40 + 2}[/green] ${SUFFIX}')
    console = Console()
    table = Table(title='Stores')
    table.add_column('store')
    table.add_column('sales', justify='right')
    table.add_row('north', '120')
    table.add_row('south', '80')
    console.print(table)
    console.print(Panel('inside a panel'))
    for _ in track(range(3), description='working'):
        time.sleep(0.05)
    logger = logging.getLogger('rich_${SUFFIX}')
    logger.addHandler(RichHandler())
    logger.warning('a rich warning')
    import pandas as pd

    return pd.DataFrame({'store': ['north', 'south'], 'sales': [120, 80]})
`;

let apiContext: APIRequestContext;
let api: MageApi;
let pipelineUUID: string;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
  pipelineUUID = await api.createPipeline(`ui_rich_${SUFFIX}`);
  await api.addBlock(pipelineUUID, { content: CODE, name: BLOCK, type: 'data_loader' });
});

test.beforeEach(async () => {
  await api.restartKernel();
});

test.afterAll(async () => {
  await api.deletePipelineAndFiles(pipelineUUID);
  await apiContext.dispose();
});

test('rich output reads in the editor as in a terminal, in the theme\'s colors', async ({
  page,
}) => {
  test.setTimeout(150_000);
  await page.setViewportSize({ height: 1000, width: 1500 });
  await page.goto(`/pipelines/${pipelineUUID}/edit`);
  const editor = page.locator('.monaco-editor .view-lines').first();
  await expect(editor).toBeVisible();
  await editor.click();
  await page.keyboard.press('ControlOrMeta+Enter');

  const printed = page.getByText(`total 42 ${SUFFIX}`).first();
  await expect(printed).toBeVisible({ timeout: 90_000 });
  const output = printed.locator('xpath=ancestor::*[contains(@class, "OutputRowStyle")][1]/..');
  await expect(output).toContainText('a rich warning');
  const text = await output.innerText();
  // Not as Jupyter: no widget warning, the progress bar's final state as text.
  expect(text).not.toContain('ipywidgets');
  expect(text).toMatch(/working.*100%/);
  // Boxes keep their right edge: the panel fits the output's 100 columns.
  expect(text).toContain('╮');
  expect(text).toContain('┃ store ┃');
  // The returned DataFrame is in Column Atlas, as without rich.
  await expect(page.getByRole('columnheader', { name: /sales/ }).first()).toBeVisible();
  await expect(page.getByText('2 rows', { exact: false }).first()).toBeVisible();
  // rich's red, in the theme's red (dark theme: #FF6B81), readable on the dark output.
  const color = await page.getByText('alert', { exact: true }).first()
    .evaluate(element => getComputedStyle(element).color);
  expect(color).toBe('rgb(255, 107, 129)');
  if (process.env.RICH_SHOT) {
    await printed.scrollIntoViewIfNeeded();
    await page.screenshot({ path: process.env.RICH_SHOT });
  }
});

test('a run without edits is not an unsaved change, and its output is kept', async ({ page }) => {
  test.setTimeout(150_000);
  await page.setViewportSize({ height: 1000, width: 1500 });
  await page.goto(`/pipelines/${pipelineUUID}/edit`);
  const editor = page.locator('.monaco-editor .view-lines').first();
  await expect(editor).toBeVisible();
  await editor.click();
  await page.keyboard.press('ControlOrMeta+Enter');
  await expect(page.getByText(`total 42 ${SUFFIX}`).first()).toBeVisible({ timeout: 90_000 });
  // A run said "Unsaved changes" with the code as it was (I-1009).
  await page.waitForTimeout(1500);
  await expect(page.getByText('Unsaved changes')).toHaveCount(0);
  // Output messages arriving later (the autosave of outputs) do not make it one either.
  await page.waitForTimeout(11_000);
  await expect(page.getByText('Unsaved changes')).toHaveCount(0);
  // An edit is still an unsaved change.
  await page.locator('.monaco-editor .view-lines').first().click();
  await page.keyboard.press('End');
  await page.keyboard.type(' ');
  await expect(page.getByText('Unsaved changes')).toBeVisible();
});

