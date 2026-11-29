import { execFileSync } from 'child_process';
import path from 'path';
import { APIRequestContext } from '@playwright/test';

import { MageApi } from './api';
import { expect, test } from './base';

/*
 * Guided ingestion from MySQL (ADR-0048): the page checks the binary log's settings, lists
 * the tables with their keys, copies one into PostgreSQL and starts the sync, the copy's
 * progress shown until it is done. Needs MySQL with binlog_row_metadata=FULL
 * (MAGE_E2E_MYSQL=host:port:user:password), PostgreSQL (MAGE_E2E_POSTGRES=host:port:database:
 * user:password) and an engine built with the mysql feature (MAGE_ENGINE_PATH on the server).
 * With MAGE_E2E_CLICKHOUSE=host:port:user:password, a second sync goes into ClickHouse.
 * Then a table is added to the first sync: its next start copies that table only.
 */

const MYSQL = process.env.MAGE_E2E_MYSQL;
const POSTGRES = process.env.MAGE_E2E_POSTGRES;
const SUFFIX = Date.now().toString(36);
const DATABASE = `ui_mysql_${SUFFIX}`;
const SCHEMA = `ui_mysql_copy_${SUFFIX}`;
const PIPELINE = `ui_mysql_sync_${SUFFIX}`;
const CLICKHOUSE = process.env.MAGE_E2E_CLICKHOUSE;
const CH_DATABASE = `ui_mysql_ch_${SUFFIX}`;
const CH_PIPELINE = `ui_mysql_ch_sync_${SUFFIX}`;
const PYTHON = process.env.MAGE_E2E_PYTHON
  || path.resolve(__dirname, '../../../.venv/bin/python');

function mysql(statements: string[]) {
  const [host, port, user, password] = MYSQL.split(':');
  execFileSync(PYTHON, ['-c', `
import json, sys
import mysql.connector
db = mysql.connector.connect(host=sys.argv[1], port=int(sys.argv[2]), user=sys.argv[3],
                             password=sys.argv[4], autocommit=True)
cursor = db.cursor()
for statement in json.loads(sys.argv[5]):
    cursor.execute(statement)
`, host, port, user, password, JSON.stringify(statements)]);
}

function postgres(statement: string): string {
  const [host, port, database, user, password] = POSTGRES.split(':');
  return execFileSync(PYTHON, ['-c', `
import psycopg2, sys
db = psycopg2.connect(host=sys.argv[1], port=sys.argv[2], dbname=sys.argv[3], user=sys.argv[4],
                      password=sys.argv[5], sslmode='disable')
db.autocommit = True
cursor = db.cursor()
cursor.execute(sys.argv[6])
if cursor.description:
    print('\\n'.join(str(row[0]) for row in cursor.fetchall()))
`, host, port, database, user, password, statement]).toString().trim();
}

// A ClickHouse query's first column, one row per line.
function clickhouse(statement: string): string {
  const [host, port, user, password] = CLICKHOUSE.split(':');
  return execFileSync(PYTHON, ['-c', `
import base64, sys, urllib.parse, urllib.request
host, port, user, password, query = sys.argv[1:6]
request = urllib.request.Request(
    f'http://{host}:{port}/?' + urllib.parse.urlencode(dict(query=query)), data=b'')
request.add_header('Authorization', 'Basic ' + base64.b64encode(
    f'{user}:{password}'.encode()).decode())
print(urllib.request.urlopen(request).read().decode().strip())
`, host, port, user, password, statement]).toString().trim();
}

let apiContext: APIRequestContext;
let api: MageApi;

test.beforeAll(async ({ playwright }, testInfo) => {
  test.skip(!MYSQL || !POSTGRES, 'MAGE_E2E_MYSQL and MAGE_E2E_POSTGRES name the servers');
  mysql([
    `CREATE DATABASE ${DATABASE}`,
    `CREATE TABLE ${DATABASE}.orders (id INT PRIMARY KEY, item VARCHAR(20), price DECIMAL(6,2))`,
    `CREATE TABLE ${DATABASE}.notes (body TEXT)`,
    `INSERT INTO ${DATABASE}.orders VALUES (1, 'tea', 2.50), (2, 'cake', 4.00)`,
  ]);
  apiContext = await playwright.request.newContext({
    baseURL: process.env.MAGE_E2E_API_URL || testInfo.project.use.baseURL,
  });
  api = await MageApi.signIn(apiContext);
});

test.afterAll(async () => {
  if (!MYSQL || !POSTGRES) {
    return;
  }
  for (const name of [PIPELINE, CH_PIPELINE]) {
    await api.call('DELETE', `pipelines/${name}/stream_runs/current`).catch(() => null);
    await api.deletePipeline(name).catch(() => null);
  }
  if (CLICKHOUSE) {
    clickhouse(`DROP DATABASE IF EXISTS ${CH_DATABASE}`);
  }
  await apiContext.dispose();
  mysql([`DROP DATABASE IF EXISTS ${DATABASE}`]);
  postgres(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
});

test('a MySQL table is checked, copied into PostgreSQL and kept in step', async ({ page }) => {
  test.setTimeout(180_000);
  const [host, port, user, password] = MYSQL.split(':');
  const [pgHost, pgPort, pgDatabase, pgUser, pgPassword] = POSTGRES.split(':');
  await page.goto('/ingestion');
  await expect(page.getByText('Copy a database into PostgreSQL and keep it in step'))
    .toBeVisible({ timeout: 60_000 });
  await page.getByLabel('Source type').selectOption('mysql');
  await expect(page.getByLabel('Source port')).toHaveValue('3306');
  await page.getByLabel('Source host').fill(host);
  await page.getByLabel('Source port').fill(port);
  await page.getByLabel('Source database').fill(DATABASE);
  await page.getByLabel('Source user').fill(user);
  await page.getByLabel('Source password').fill(password);
  await page.getByLabel('Source TLS').selectOption('disable');
  await page.getByRole('button', { name: 'Check the source' }).click();

  await expect(page.getByText(/Ready: binlog_row_metadata/)).toBeVisible({ timeout: 30_000 });
  await expect(page.getByRole('group', { name: `${DATABASE}.notes` })
    .getByText('no primary key')).toBeVisible();
  await page.getByRole('group', { name: `${DATABASE}.orders` }).getByText('Sample').click();
  await expect(page.getByRole('table', { name: `Sample of ${DATABASE}.orders` })
    .getByText('cake')).toBeVisible();
  await page.getByText(`${DATABASE}.orders`, { exact: true }).click();

  // A MySQL source goes into another server: PostgreSQL.
  await expect(page.getByText('The same server as the source')).toHaveCount(0);
  await page.getByLabel('Destination host').fill(pgHost);
  await page.getByLabel('Destination port').fill(pgPort);
  await page.getByLabel('Destination database').fill(pgDatabase);
  await page.getByLabel('Destination user').fill(pgUser);
  await page.getByLabel('Destination password').fill(pgPassword);
  await page.getByLabel('Destination TLS').selectOption('disable');
  await page.getByLabel('Destination schema').fill(SCHEMA);
  await page.getByRole('button', { name: 'Check the destination' }).click();
  await expect(page.getByText(/does not exist; it will be made/)).toBeVisible();

  await page.getByRole('button', { name: 'Review what the sync will do' }).click();
  await expect(page.getByRole('list', { name: 'What the sync does' })
    .getByText('(the binary log)', { exact: false })).toBeVisible();
  await page.getByLabel('Pipeline name').fill(PIPELINE);
  await page.getByRole('button', { name: 'Create the pipeline' }).click();
  await expect(page.getByText(`Created ${PIPELINE}.`, { exact: false })).toBeVisible();

  page.on('dialog', dialog => dialog.accept());
  await page.getByRole('button', { name: 'Start on the local engine' }).click();
  await expect(page.getByText('Initial copy done: 1 table, 2 rows'))
    .toBeVisible({ timeout: 90_000 });
  expect(postgres(`SELECT item || ' ' || price FROM ${SCHEMA}.copy_orders ORDER BY id`))
    .toBe('tea 2.50\ncake 4.00');

  // A change after the copy follows.
  mysql([`UPDATE ${DATABASE}.orders SET item = 'green tea' WHERE id = 1`]);
  await expect.poll(
    () => postgres(`SELECT item FROM ${SCHEMA}.copy_orders WHERE id = 1`),
    { intervals: [1000], timeout: 30_000 },
  ).toBe('green tea');
  await page.getByRole('button', { name: 'Stop' }).click();
  await expect(page.getByText('Stopped', { exact: true })).toBeVisible({ timeout: 60_000 });
});

test('a MySQL table is copied into ClickHouse as a ReplacingMergeTree', async ({ page }) => {
  test.skip(!CLICKHOUSE, 'MAGE_E2E_CLICKHOUSE names no ClickHouse server');
  test.setTimeout(180_000);
  const [host, port, user, password] = MYSQL.split(':');
  const [chHost, chPort, chUser, chPassword] = CLICKHOUSE.split(':');
  await page.goto('/ingestion');
  await page.getByLabel('Source type').selectOption('mysql');
  await page.getByLabel('Source host').fill(host);
  await page.getByLabel('Source port').fill(port);
  await page.getByLabel('Source database').fill(DATABASE);
  await page.getByLabel('Source user').fill(user);
  await page.getByLabel('Source password').fill(password);
  await page.getByLabel('Source TLS').selectOption('disable');
  await page.getByRole('button', { name: 'Check the source' }).click();
  await page.getByText(`${DATABASE}.orders`, { exact: true }).click({ timeout: 30_000 });

  await page.getByLabel('Destination type').selectOption('clickhouse');
  await expect(page.getByLabel('Destination port')).toHaveValue('8123');
  await expect(page.getByLabel('Destination schema')).toHaveCount(0);
  await expect(page.getByLabel('Deletes').locator('option')).toHaveCount(1);
  await page.getByLabel('Destination host').fill(chHost);
  await page.getByLabel('Destination port').fill(chPort);
  await page.getByLabel('Destination database').fill(CH_DATABASE);
  await page.getByLabel('Destination user').fill(chUser);
  await page.getByLabel('Destination password').fill(chPassword);
  await page.getByLabel('Destination TLS').selectOption('disable');
  await page.getByRole('button', { name: 'Check the destination' }).click();
  await expect(page.getByText(/does not exist; it will be made/)).toBeVisible();

  await page.getByRole('button', { name: 'Review what the sync will do' }).click();
  await expect(page.getByRole('list', { name: 'What the sync does' })
    .getByText('ReplacingMergeTree', { exact: false })).toBeVisible();
  await page.getByLabel('Pipeline name').fill(CH_PIPELINE);
  await page.getByRole('button', { name: 'Create the pipeline' }).click();
  await expect(page.getByText(`Created ${CH_PIPELINE}.`, { exact: false })).toBeVisible();

  page.on('dialog', dialog => dialog.accept());
  await page.getByRole('button', { name: 'Start on the local engine' }).click();
  await expect(page.getByText('Initial copy done: 1 table, 2 rows'))
    .toBeVisible({ timeout: 90_000 });
  // Exact decimals, compared as text: ClickHouse compares a Decimal with a float loosely.
  expect(clickhouse(
    `SELECT toString(price) FROM ${CH_DATABASE}.copy_orders FINAL ORDER BY id`,
  )).toBe('2.5\n4');
  await page.getByRole('button', { name: 'Stop' }).click();
  await expect(page.getByText('Stopped', { exact: true })).toBeVisible({ timeout: 60_000 });
});

test('a table added to a sync is copied at its next start, the others not', async ({ page }) => {
  test.setTimeout(180_000);
  mysql([
    `CREATE TABLE ${DATABASE}.customers (id INT PRIMARY KEY, label VARCHAR(20))`,
    `INSERT INTO ${DATABASE}.customers VALUES (7, 'ann'), (8, 'bo')`,
  ]);
  await page.goto('/ingestion');
  const sync = page.getByRole('group', { name: `Sync ${PIPELINE}` });
  await expect(sync.getByText('1 table', { exact: false })).toBeVisible({ timeout: 60_000 });
  await sync.getByRole('button', { name: 'Change tables' }).click();
  await expect(sync.getByRole('group', { name: `${DATABASE}.orders` }).getByText('synced'))
    .toBeVisible({ timeout: 30_000 });
  await expect(sync.getByRole('group', { name: `${DATABASE}.notes` })
    .getByText('no primary key')).toBeVisible();
  await expect(sync.getByRole('button', { name: 'Add the table' })).toBeDisabled();
  await sync.getByText(`${DATABASE}.customers`, { exact: true }).click();
  await sync.getByRole('button', { name: 'Add the table' }).click();
  await expect(sync.getByRole('list', { name: 'What adding does' })
    .getByText('the next start copies every row of it', { exact: false })).toBeVisible();
  await expect(sync.getByText('2 tables', { exact: false })).toBeVisible();

  page.on('dialog', dialog => dialog.accept());
  await sync.getByRole('button', { name: 'Start on the local engine' }).click();
  // Only the added table is copied; orders goes on from where the sync stopped.
  await expect(sync.getByText('Initial copy done: 1 table, 2 rows'))
    .toBeVisible({ timeout: 90_000 });
  expect(postgres(`SELECT label FROM ${SCHEMA}.copy_customers ORDER BY id`)).toBe('ann\nbo');
  mysql([
    `UPDATE ${DATABASE}.customers SET label = 'cy' WHERE id = 8`,
    `UPDATE ${DATABASE}.orders SET item = 'pie' WHERE id = 2`,
  ]);
  await expect.poll(
    () => postgres(`SELECT label FROM ${SCHEMA}.copy_customers WHERE id = 8`),
    { intervals: [1000], timeout: 30_000 },
  ).toBe('cy');
  await expect.poll(
    () => postgres(`SELECT item FROM ${SCHEMA}.copy_orders WHERE id = 2`),
    { intervals: [1000], timeout: 30_000 },
  ).toBe('pie');
  await sync.getByRole('button', { name: 'Stop' }).click();
  await expect(sync.getByText('Stopped', { exact: true })).toBeVisible({ timeout: 60_000 });
});

test('a table taken out of a sync is not read, and added again is copied as it is then', async ({ page }) => {
  test.setTimeout(240_000);
  await page.goto('/ingestion');
  const sync = page.getByRole('group', { name: `Sync ${PIPELINE}` });
  await expect(sync.getByText(/into PostgreSQL, 2 tables$/)).toBeVisible({ timeout: 60_000 });
  await sync.getByRole('button', { name: 'Change tables' }).click();
  const customers = sync.getByRole('group', { name: `${DATABASE}.customers` });
  await expect(customers.getByText('synced')).toBeVisible({ timeout: 30_000 });
  await customers.getByRole('button', { name: 'Take out' }).click();
  await expect(sync.getByRole('list', { name: 'What taking out does' })
    .getByText('it is copied again as it is then', { exact: false })).toBeVisible();
  await expect(sync.getByText(/into PostgreSQL, 1 table$/)).toBeVisible();

  // Out: its changes are not read; the others' are.
  page.on('dialog', dialog => dialog.accept());
  await sync.getByRole('button', { name: 'Start on the local engine' }).click();
  await expect(sync.getByRole('button', { name: 'Stop' })).toBeVisible({ timeout: 90_000 });
  mysql([
    `UPDATE ${DATABASE}.customers SET label = 'while out' WHERE id = 7`,
    `UPDATE ${DATABASE}.orders SET item = 'scone' WHERE id = 1`,
  ]);
  await expect.poll(
    () => postgres(`SELECT item FROM ${SCHEMA}.copy_orders WHERE id = 1`),
    { intervals: [1000], timeout: 60_000 },
  ).toBe('scone');
  expect(postgres(`SELECT label FROM ${SCHEMA}.copy_customers WHERE id = 7`)).toBe('ann');
  await sync.getByRole('button', { name: 'Stop' }).click();
  await expect(sync.getByText('Stopped', { exact: true })).toBeVisible({ timeout: 60_000 });

  // Added again: copied as it is now, the change made while it was out included.
  await sync.getByRole('button', { name: 'Change tables' }).click();
  await sync.getByText(`${DATABASE}.customers`, { exact: true }).click();
  await sync.getByRole('button', { name: 'Add the table' }).click();
  await expect(sync.getByText(/into PostgreSQL, 2 tables$/)).toBeVisible();
  await sync.getByRole('button', { name: 'Start on the local engine' }).click();
  await expect(sync.getByText('Initial copy done: 1 table, 2 rows'))
    .toBeVisible({ timeout: 90_000 });
  expect(postgres(`SELECT label FROM ${SCHEMA}.copy_customers WHERE id = 7`)).toBe('while out');
  await sync.getByRole('button', { name: 'Stop' }).click();
  await expect(sync.getByText('Stopped', { exact: true })).toBeVisible({ timeout: 60_000 });
});
