"""
docs/guides/integration-service.mdx as written: the page's project files, discovery, catalog
selection, export and runs, on the compose PostgreSQL (its host, port, user, password and
database, and schemas of the test's own for `shop` and `warehouse`). The lines the page
shows are checked against what the commands print.
"""
import json
import os
import re
import shlex
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from integration_tests.exported_services import RUST_BUILD_TIMEOUT
from integration_tests.postgres.test_integrations import singer_binary

PAGE = Path(__file__).resolve().parents[2] / 'docs' / 'guides' / 'integration-service.mdx'
MAGE = [sys.executable, '-c', 'from mage_ai.cli.main import app; app()']


def blocks(text, fence):
    """The page's code blocks with this fence: [(file name or None, code)]."""
    return [(name or None, code) for name, code in
            re.findall(rf'```{fence}(?: (\S+))?\n(.*?)\n```', text, re.DOTALL)]


def localized(text, settings, shop, warehouse):
    return (text.replace('127.0.0.1', settings['host'])
            .replace('5432', str(settings['port']))
            .replace('database: postgres', f"database: {settings['dbname']}")
            .replace('"database": "postgres"', f'"database": "{settings["dbname"]}"')
            .replace('username: postgres', f"username: {settings['user']}")
            .replace('"username": "postgres"', f'"username": "{settings["user"]}"')
            .replace('"password": "postgres"', f'"password": "{settings["password"]}"')
            .replace('schema: shop', f'schema: {shop}')
            .replace('"schema": "shop"', f'"schema": "{shop}"')
            .replace('schema: warehouse', f'schema: {warehouse}'))


@pytest.mark.timeout(RUST_BUILD_TIMEOUT)
def test_the_tutorial_runs_as_written(postgres_settings, pg, tmp_path):
    text = PAGE.read_text()
    shop, warehouse = (f'{name}_{uuid.uuid4().hex[:6]}' for name in ('shop', 'warehouse'))
    with pg.cursor() as cursor:
        cursor.execute(f'CREATE SCHEMA {shop}')
        cursor.execute(f'CREATE TABLE {shop}.orders '
                       '(id int PRIMARY KEY, item text, updated_at timestamptz NOT NULL)')
        cursor.execute(f"INSERT INTO {shop}.orders SELECT g, 'item ' || g, "
                       "timestamptz '2026-01-01' + g * interval '1 hour' "
                       'FROM generate_series(1, 100) g')
    pg.commit()
    env = dict(os.environ, PG_PASSWORD=postgres_settings['password'], TZ='UTC')
    engine = shlex.quote(str(singer_binary()))

    def shell(command):
        done = subprocess.run(['bash', '-c', command], cwd=tmp_path, env=env,
                              capture_output=True, text=True, timeout=600)
        assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
        return done.stdout + done.stderr

    try:
        subprocess.run([*MAGE, 'init', 'shop_project'], cwd=tmp_path, check=True,
                       capture_output=True, timeout=300)
        files = [(n, c) for n, c in blocks(text, 'yaml') if n]
        assert [n for n, _ in files] == [
            'shop_project/pipelines/copy_orders/metadata.yaml',
            'shop_project/data_loaders/orders_source.yaml',
            'shop_project/data_exporters/orders_destination.yaml',
            # The transformer step's pipeline.
            'shop_project/pipelines/copy_orders/metadata.yaml',
        ]
        for name, code in files[:3]:
            path = tmp_path / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(localized(code, postgres_settings, shop, warehouse) + '\n')

        bash = [code for name, code in blocks(text, 'bash')]
        discover = next(c for c in bash if 'singer source postgresql --discover' in c)
        shell(localized(discover, postgres_settings, shop, warehouse)
              .replace('mage-service', engine))

        export = next(c for c in bash if c.startswith('mage export service'))
        printed = subprocess.run(
            [*MAGE, *shlex.split(export)[1:]], cwd=tmp_path, env=env,
            capture_output=True, text=True, timeout=600)
        assert printed.returncode == 0, printed.stdout[-3000:] + printed.stderr[-3000:]
        shown = [c for n, c in blocks(text, 'text')]
        assert shown[0] in printed.stdout, printed.stdout
        assert shown[1] in printed.stdout, printed.stdout

        run = next(c for c in bash if c.startswith('mage-service --dir'))
        first = shell(run.replace('mage-service', engine))
        assert 'COMPLETED copy_orders' in first and re.search(r'ok\s+orders', first), first
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT count(*) FROM {warehouse}.orders')
            assert cursor.fetchone()[0] == 100
        pg.rollback()

        again = next(c for c in bash if 'generate_series(101, 120)' in c)
        insert = re.search(r'-c "(.*?)"', again, re.DOTALL).group(1).replace('shop.', f'{shop}.')
        with pg.cursor() as cursor:
            cursor.execute(insert)
        pg.commit()
        second = shell(again.splitlines()[-1].replace('mage-service', engine))
        assert 'COMPLETED copy_orders' in second, second
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT count(*), count(DISTINCT id) FROM {warehouse}.orders')
            assert cursor.fetchone() == (120, 120)
        pg.rollback()

        # The page's transformer step: its file, the pipeline with it, the export and a run.
        [(transformer_name, transformer_code)] = blocks(text, 'python')
        assert transformer_name == 'shop_project/transformers/label_orders.py'
        (tmp_path / transformer_name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / transformer_name).write_text(transformer_code + '\n')
        (tmp_path / files[3][0]).write_text(files[3][1] + '\n')
        step = next(c for c in bash if c.startswith('mage export service') and '--force' in c)
        transformed_export, transformed_run = step.splitlines()
        printed = subprocess.run(
            [*MAGE, *shlex.split(transformed_export)[1:]], cwd=tmp_path, env=env,
            capture_output=True, text=True, timeout=600)
        assert printed.returncode == 0, printed.stdout[-3000:] + printed.stderr[-3000:]
        assert shown[3] in printed.stdout, printed.stdout
        third = shell(transformed_run.replace('mage-service', engine))
        assert 'COMPLETED copy_orders' in third, third
        with pg.cursor() as cursor:
            cursor.execute(f'SELECT label FROM {warehouse}.orders WHERE id = 120')
            assert cursor.fetchone() == ('ITEM 120',)
        pg.rollback()

        # The page's Python variant: the line the export prints for it.
        destination = tmp_path / 'shop_project/data_exporters/orders_destination.yaml'
        destination.write_text(destination.read_text() + '  singer_runtime: python\n')
        python_export = subprocess.run(
            [*MAGE, *shlex.split(export)[1:], '--force'], cwd=tmp_path, env=env,
            capture_output=True, text=True, timeout=600)
        assert python_export.returncode == 0, python_export.stdout[-3000:]
        assert shown[4] in python_export.stdout, python_export.stdout
        assert json.loads((tmp_path / 'orders-service/service.json').read_text())[
            'pipelines'][0]['integration']['destination']['runtime'] == 'python'
    finally:
        with pg.cursor() as cursor:
            cursor.execute(f'DROP SCHEMA IF EXISTS {shop} CASCADE')
            cursor.execute(f'DROP SCHEMA IF EXISTS {warehouse} CASCADE')
        pg.commit()
