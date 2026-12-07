import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * The Workers page, from the home page's left navigation: a worker is created with its
 * packages and versions, prepared, its packages changed (a change that does not lock
 * changes nothing and says why), a package held below its newest release named with why,
 * renamed, and deleted.
 */

const SUFFIX = Date.now().toString(36);
const NAME = `e2e-page-${SUFFIX}`;

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  apiContext = await playwright.request.newContext({ baseURL: testInfo.project.use.baseURL });
  api = await MageApi.signIn(apiContext);
});

test.afterAll(async () => {
  for (const folder of [NAME, `${NAME}-file`]) {
    await api.call('DELETE', `folders/${encodeURIComponent(`python_workers/${folder}`)}`)
      .catch(() => null);
  }
  await apiContext.dispose();
});

test('a worker is created, changed and deleted from the Workers page', async ({ page }) => {
  test.setTimeout(300_000);
  await page.goto('/overview');
  // The navigation opens with its labels on hover, as people use it.
  await page.locator('[class*="NavigationItemStyle"]').first().hover();
  await page.getByText('Workers', { exact: true }).filter({ visible: true }).first().click();
  await expect(page).toHaveURL(/\/workers$/);
  await expect(page.getByText('Workers', { exact: true }).first()).toBeVisible();

  const add = page.getByRole('button', { name: /^(New worker|Add the first worker)$/ });
  await add.click();
  await page.getByRole('radio', { name: /^Empty/ }).click();
  await page.getByLabel('Name', { exact: true }).fill(NAME);
  await page.getByLabel('Display name').fill('Page worker');

  // Names people type that are not the package: translated, and said so.
  const quick = page.getByLabel('Add packages');
  await quick.fill('sklearn six==1.16.0');
  await quick.press('Enter');
  await expect(page.getByText('sklearn is installed as scikit-learn.')).toBeVisible();
  await page.getByRole('button', { name: 'Remove scikit-learn' }).click();
  await expect(page.getByLabel('Version of six')).toHaveValue('1.16.0', { timeout: 30_000 });

  await page.getByRole('button', { name: 'Create and prepare' }).click();
  await expect(page).toHaveURL(new RegExp(`/workers/${NAME}$`), { timeout: 120_000 });
  await expect(page.getByText('Page worker', { exact: true }).first()).toBeVisible();
  await expect(page.getByText('Ready', { exact: true }).first()).toBeVisible({
    timeout: 180_000,
  });

  // A version that does not exist: uv's reason, and nothing changed.
  await quick.fill('six==99.0');
  await quick.press('Enter');
  await page.getByRole('button', { name: 'Save and prepare' }).click();
  const alert = page.getByRole('alert').filter({ hasText: 'Not saved' });
  await expect(alert).toBeVisible({ timeout: 60_000 });
  await expect(alert).toContainText('so nothing changed');
  const { python_worker: unchanged } = await api.call('GET', `python_workers/${NAME}`);
  // The Empty template starts with pyarrow, for the tables that reach the worker.
  expect(unchanged.dependencies).toEqual(['pyarrow', 'six==1.16.0']);

  // Latest instead: the lock moves six on, and the page says from what to what.
  await page.getByLabel('Version of six').selectOption('');
  await page.getByRole('button', { name: 'Save and prepare' }).click();
  await expect(page.getByText(/Saved: 1 package changed/)).toBeVisible({ timeout: 120_000 });
  const { python_worker: latest } = await api.call('GET', `python_workers/${NAME}`);
  expect(latest.dependencies).toEqual(['pyarrow', 'six']);

  // The file itself: shown, and an edit that is not TOML changes nothing.
  await page.getByRole('button', { name: 'pyproject.toml' }).click();
  await expect(page.getByText(`python_workers/${NAME}/pyproject.toml`)).toBeVisible();
  await expect(page.getByText('six', { exact: false }).first()).toBeVisible();
  await page.locator('.view-lines').first().click();
  await page.keyboard.press('ControlOrMeta+A');
  // Not '[project': the editor closes the bracket, and [project] is TOML.
  await page.keyboard.type('name =');
  await page.getByRole('button', { name: 'Save and prepare' }).click();
  await expect(page.getByRole('alert').filter({ hasText: 'is not valid TOML' })).toBeVisible();
  await page.getByRole('button', { name: 'Discard changes' }).click();
  await page.getByText('Show uv.lock', { exact: true }).click();
  await expect(page.getByText('requires-python', { exact: false }).last()).toBeVisible();

  // A package the other requirements keep below its newest release (feast with pandas 3
  // locks feast 0.20.0 from 2022): here a constraint holds six at 1.16.0. The page says so,
  // with why, instead of calling it the latest.
  const { python_worker: current } = await api.call('GET', `python_workers/${NAME}`);
  const held = await api.call('PUT', `python_workers/${NAME}`, {
    python_worker: {
      pyproject: `${current.pyproject}\n[tool.uv]\nconstraint-dependencies = ["six<1.17"]\n`,
    },
  });
  // Asked first: nothing changed until the older release is accepted.
  expect(held.python_worker.confirm.map(p => p.package)).toEqual(['six']);
  await api.call('PUT', `python_workers/${NAME}`, {
    python_worker: {
      accept_older: true,
      pyproject: `${current.pyproject}\n[tool.uv]\nconstraint-dependencies = ["six<1.17"]\n`,
    },
  });
  await page.reload();
  await expect(page.getByText('Held back at 1.16.0')).toBeVisible({ timeout: 120_000 });
  await expect(page.getByText('1 package held back')).toBeVisible();
  await expect(page.getByLabel('Version of six').locator('option').first())
    .toHaveText('Newest that fits (1.16.0 locked)');
  await page.getByRole('button', { name: 'Keep 1.16.0' }).click();
  await expect(page.getByLabel('Version of six')).toHaveValue('1.16.0');
  await page.getByRole('button', { name: 'Discard changes' }).click();

  // From an older pin back to Newest that fits: the page asks before going on with 1.16.0.
  await page.getByLabel('Version of six').selectOption('1.15.0');
  await page.getByRole('button', { name: 'Save and prepare' }).click();
  await expect(page.getByText(/Saved: 1 package changed/)).toBeVisible({ timeout: 120_000 });
  await page.getByLabel('Version of six').selectOption('');
  await page.getByRole('button', { name: 'Save and prepare' }).click();
  const question = page.getByRole('alertdialog', { name: 'Older releases' });
  await expect(question).toContainText('uv would install six 1.16.0, not the newest',
    { timeout: 120_000 });
  await expect(question).toContainText(/uv would lock six 1\.16\.0 from .+ years old/);
  await question.getByRole('button', { name: 'Go on with six 1.16.0' }).click();
  await expect(question).toBeHidden({ timeout: 120_000 });
  await expect.poll(async () => (await api.call('GET', `python_workers/${NAME}`))
    .python_worker.dependencies).toEqual(['pyarrow', 'six']);
  await api.call('PUT', `python_workers/${NAME}`, {
    python_worker: { accept_older: true, pyproject: current.pyproject },
  });
  await page.reload();

  await page.getByRole('button', { name: /^Used by/ }).click();
  await expect(page.getByText('No block runs in it yet.')).toBeVisible();

  await page.getByRole('button', { name: /^Security/ }).click();
  await expect(page.getByText(/From uv audit, against the OSV database/)).toBeVisible({
    timeout: 120_000,
  });

  await page.getByRole('button', { name: /^Settings/ }).click();
  await page.getByLabel('Display name').fill('Renamed worker');
  await page.getByRole('button', { exact: true, name: 'Save' }).click();
  await expect(page.getByText('Renamed worker', { exact: true }).first()).toBeVisible();
  // A memory limit, kept in the worker's pyproject.toml.
  await page.getByLabel('Memory limit').fill('2 GiB');
  await page.getByRole('button', { exact: true, name: 'Save' }).click();
  await expect.poll(async () => (await api.call('GET', `python_workers/${NAME}`))
    .python_worker.memory_limit).toBe(2 * 2 ** 30);

  await page.getByRole('button', { name: 'Delete worker' }).click();
  await page.getByRole('button', { name: 'Yes, delete it' }).click();
  await expect(page).toHaveURL(/\/workers$/);
  const { python_workers: workers } = await api.call('GET', 'python_workers');
  expect(workers.map(w => w.name)).not.toContain(NAME);
});

test('MageML\'s own Python is shown with how to change it, and the app does not change it',
  async ({ page }) => {
    await page.goto('/workers/mage');
    await expect(page.getByText('MageML (default)', { exact: true })).toBeVisible();
    await expect(page.getByText('Change it with uv, then restart MageML')).toBeVisible();
    // From a checkout, uv add; in MageML's image, a line for the user's own Dockerfile; in
    // another image MageML was installed into, a line for that image's Dockerfile.
    await expect(page.getByLabel('Commands')).toContainText(
      /uv add scikit-learn|RUN uv pip install --python \/opt\/mage\/bin\/python scikit-learn|# In the Dockerfile of the image MageML runs in:/);
    await expect(page.getByRole('table', { name: 'Main packages' })).toContainText('pandas');

    await expect(api.call('PUT', 'python_workers/mage', {
      python_worker: { dependencies: ['six'] },
    })).rejects.toThrow(/change it with uv in a terminal/);
    await expect(api.call('DELETE', 'python_workers/mage')).rejects.toThrow(
      /change it with uv in a terminal/);
  });

test('a worker whose pyproject.toml cannot be read is shown broken, with why, and fixed',
  async ({ page }) => {
    const broken = `e2e-broken-${SUFFIX}`;
    await api.writeFile(`python_workers/${broken}`, 'pyproject.toml', '[project\nname =');
    try {
      await page.goto('/workers');
      const row = page.getByRole('link', { name: `Open ${broken}` });
      await expect(row).toContainText('Broken');
      await row.click();
      const problem = page.getByRole('alert').filter({ hasText: 'cannot run blocks' });
      await expect(problem).toContainText('pyproject.toml cannot be read');
      // It opens on its file, the place to fix it.
      await expect(page.getByText(`python_workers/${broken}/pyproject.toml`, { exact: true }))
        .toBeVisible();

      await api.call('PUT', `python_workers/${broken}`, {
        python_worker: {
          accept_older: true,
          pyproject: `[project]\nname = "mageml-worker-${broken}"\nversion = "0"\n`
            + 'requires-python = ">=3.12"\ndependencies = ["six==1.16.0"]\n',
        },
      });
      await page.reload();
      await expect(page.getByText(`python_workers/${broken}/`, { exact: true })).toBeVisible();
      await expect(problem).toBeHidden();
    } finally {
      await api.call('DELETE', `folders/${encodeURIComponent(`python_workers/${broken}`)}`)
        .catch(() => null);
    }
  });

test('a worker starts from a pyproject.toml people paste', async ({ page }) => {
  test.setTimeout(300_000);
  await page.goto('/workers');
  await page.getByRole('button', { name: /^(New worker|Add the first worker)$/ }).click();
  await page.getByRole('radio', { name: /^pyproject\.toml/ }).click();
  await page.getByLabel('Name', { exact: true }).fill(`${NAME}-file`);
  await page.getByLabel('pyproject.toml').fill([
    '[project]',
    'name = "their-tool"',
    'version = "1.0.0"',
    'requires-python = ">=3.12"',
    'dependencies = ["six==1.16.0"]',
    '',
    '[tool.uv]',
    'resolution = "highest"',
  ].join('\n'));
  await page.getByRole('button', { name: 'Create and prepare' }).click();

  await expect(page).toHaveURL(new RegExp(`/workers/${NAME}-file$`), { timeout: 120_000 });
  const worker = await api.call('GET', `python_workers/${NAME}-file`);
  const text = JSON.stringify(worker.python_worker);
  expect(text).toContain('six');
  expect(text).toContain('mageml-worker-');
});

test('a name and a pyproject.toml chosen before the templates arrive are kept', async ({ page }) => {
  // The templates come late: the default one replaced the choice and the name typed, so
  // the empty template's worker, named tools, was created.
  let release: () => void;
  const held = new Promise<void>((resolve) => { release = resolve; });
  await page.route('**/api/python_worker_templates**', async (route) => {
    await held;
    await route.continue();
  });
  await page.goto('/workers');
  await page.getByRole('button', { name: /^(New worker|Add the first worker)$/ }).click();
  await page.getByRole('radio', { name: /^pyproject\.toml/ }).click();
  await page.getByLabel('Name', { exact: true }).fill(`${NAME}-kept`);
  const arrived = page.waitForResponse(r => r.url().includes('python_worker_templates'));
  release();
  await arrived;
  await expect(page.getByRole('radio', { name: /^pyproject\.toml/ }))
    .toHaveAttribute('aria-checked', 'true');
  await expect(page.getByLabel('Name', { exact: true })).toHaveValue(`${NAME}-kept`);
  await expect(page.getByLabel('pyproject.toml')).toBeVisible();
  // One choice in the group: the empty template is not checked with it.
  await expect(page.getByRole('radio', { checked: true })).toHaveCount(1);
});
