"""
The MySQL Singer source and destination on the engine through an SSH bastion
(`connection_method: ssh_tunnel`): OpenSSH's sshd in front of MySQL, which the bastion
reaches as mysql:3306 on the compose network. Password and key sign-ins (an OpenSSH
ed25519 key file, an RSA key's PEM text as paramiko read it, a key with a passphrase),
the bastion's host key pinned or refused, and a refused password.
"""
import json
import re
import subprocess

import pytest

from integration_tests.exported_services import stream_service_binary

# MySQL as the bastion sees it.
TARGET = dict(host='mysql', port=3306)


def tunnel_config(mysql_settings, database, ssh, **auth):
    config = dict(
        host=TARGET['host'], port=TARGET['port'], database=database,
        username=mysql_settings['user'], password=mysql_settings['password'],
        connection_method='ssh_tunnel', ssh_host=ssh['host'], ssh_port=ssh['port'],
        ssh_username=ssh['user'], ssh_pkey='',
    )
    config.update(auth or dict(ssh_password=ssh['password']))
    return config


def engine(role, *arguments, config, tmp_path, stdin=None):
    path = tmp_path / 'config.json'
    path.write_text(json.dumps(config))
    flag = '--config' if role == 'source' else '--config_json'
    value = str(path) if role == 'source' else json.dumps(config)
    return subprocess.run(
        [str(stream_service_binary()), 'singer', role, 'mysql', flag, value, *arguments],
        capture_output=True, text=True, timeout=120, input=stdin,
    )


def discover(config, tmp_path):
    result = engine('source', '--discover', config=config, tmp_path=tmp_path)
    assert result.returncode == 0, result.stderr[-3000:]
    lines = result.stdout.splitlines()
    return json.loads('\n'.join(lines[next(i for i, line in enumerate(lines)
                                              if line == '{'):])), result.stderr


def add_key(ssh, public_key):
    if ssh['container'] is None:
        pytest.fail('The ssh-bastion container is not running')
    subprocess.run(['docker', 'exec', ssh['container'], 'sh', '-c',
                    f"echo '{public_key}' >> /home/mage/.ssh/authorized_keys"], check=True)


def key_pair(tmp_path, name, *options):
    path = tmp_path / name
    subprocess.run(['ssh-keygen', '-q', '-f', str(path), '-C', 'mage-test', *options],
                   check=True)
    return path, path.with_suffix('.pub').read_text().strip()


@pytest.fixture
def orders(my):
    with my.cursor() as cursor:
        cursor.execute('CREATE TABLE orders (id bigint PRIMARY KEY, note varchar(20))')
        cursor.execute("INSERT INTO orders VALUES (1, 'one'), (2, 'two')")


def test_a_sync_reads_and_writes_through_the_bastion(mysql_settings, mysql_database, my,
                                                     orders, ssh_bastion, tmp_path):
    config = tunnel_config(mysql_settings, mysql_database, ssh_bastion)
    catalog, stderr = discover(config, tmp_path)
    # Unpinned, the bastion's key is taken and its fingerprint shown to pin it.
    assert re.search(r'host key SHA256:\S+, taken unchecked', stderr), stderr
    stream = next(s for s in catalog['streams'] if s['tap_stream_id'] == 'orders')
    stream['replication_method'] = 'FULL_TABLE'
    for metadata in stream['metadata']:
        metadata['metadata']['selected'] = True
    catalog['streams'] = [stream]
    catalog_path = tmp_path / 'catalog.json'
    catalog_path.write_text(json.dumps(catalog))
    read = engine('source', '--catalog', str(catalog_path), config=config, tmp_path=tmp_path)
    assert read.returncode == 0, read.stderr[-3000:]
    records = [json.loads(line) for line in read.stdout.splitlines()
               if line.startswith('{') and '"RECORD"' in line]
    assert sorted(r['record']['id'] for r in records) == [1, 2]
    lines = [json.dumps(dict(type='SCHEMA', stream='copy', key_properties=['id'],
                             replication_method='FULL_TABLE',
                             schema=dict(properties=dict(id=dict(type=['integer']),
                                                         note=dict(type=['null', 'string'])))))]
    lines += [json.dumps(dict(type='RECORD', stream='copy', record=r['record']))
              for r in records]
    write = engine('destination', '--state', str(tmp_path / 'state.json'),
                   config=dict(config, table='copy'), tmp_path=tmp_path,
                   stdin='\n'.join(lines) + '\n')
    assert write.returncode == 0, write.stderr[-3000:]
    with my.cursor() as cursor:
        cursor.execute('SELECT id, note FROM copy ORDER BY id')
        assert cursor.fetchall() == [(1, 'one'), (2, 'two')]


def test_keys_sign_in_as_files_text_and_with_passphrases(mysql_settings, mysql_database,
                                                         orders, ssh_bastion, tmp_path):
    ed25519, public = key_pair(tmp_path, 'ed25519', '-t', 'ed25519', '-N', '')
    add_key(ssh_bastion, public)
    rsa, public = key_pair(tmp_path, 'rsa', '-t', 'rsa', '-b', '2048', '-m', 'PEM', '-N', '')
    add_key(ssh_bastion, public)
    locked, public = key_pair(tmp_path, 'locked', '-t', 'ed25519', '-N', 'phrase')
    add_key(ssh_bastion, public)
    for auth in (dict(ssh_pkey=str(ed25519)),
                 # paramiko read an RSA key's text; the engine reads any key's.
                 dict(ssh_pkey=rsa.read_text()),
                 dict(ssh_pkey=str(locked), ssh_pkey_passphrase='phrase')):
        config = tunnel_config(mysql_settings, mysql_database, ssh_bastion, **auth)
        catalog, _ = discover(config, tmp_path)
        assert 'orders' in [s['tap_stream_id'] for s in catalog['streams']]
    config = tunnel_config(mysql_settings, mysql_database, ssh_bastion,
                           ssh_pkey=str(locked))
    result = engine('source', '--discover', config=config, tmp_path=tmp_path)
    assert result.returncode != 0 and 'ssh_pkey_passphrase' in result.stderr, result.stderr


def test_the_host_key_is_pinned_and_a_wrong_password_refused(mysql_settings, mysql_database,
                                                             orders, ssh_bastion, tmp_path):
    config = tunnel_config(mysql_settings, mysql_database, ssh_bastion)
    _, stderr = discover(config, tmp_path)
    fingerprint = re.search(r'host key (SHA256:\S+), taken unchecked', stderr).group(1)
    _, stderr = discover(dict(config, ssh_host_key=fingerprint), tmp_path)
    assert 'taken unchecked' not in stderr
    wrong = engine('source', '--discover', tmp_path=tmp_path,
                   config=dict(config, ssh_host_key='SHA256:' + 'A' * 43))
    assert wrong.returncode != 0 and 'not the one in ssh_host_key' in wrong.stderr, wrong.stderr
    refused = engine('source', '--discover', tmp_path=tmp_path,
                     config=dict(config, ssh_password='wrong'))
    assert refused.returncode != 0
    assert 'refused the password as mage' in refused.stderr, refused.stderr


def test_the_tutorial_pipeline_syncs_through_the_bastion(
    mage_project, mysql_settings, mysql_database, my, orders, ssh_bastion, pg,
    postgres_settings, schema, tmp_path, monkeypatch,
):
    """docs/guides/mysql-ssh-tunnel.mdx: a MySQL source through the bastion, its host key
    pinned, into PostgreSQL, run by Mage as its scheduler runs it."""
    import textwrap
    import uuid

    from integration_tests.mage_runner import run_integration_pipeline
    from mage_ai.data_preparation.models.block import Block
    from mage_ai.data_preparation.models.constants import PipelineType
    from mage_ai.data_preparation.models.pipeline import Pipeline

    monkeypatch.setenv('MAGE_ENGINE_PATH', str(stream_service_binary()))
    config = tunnel_config(mysql_settings, mysql_database, ssh_bastion)
    catalog, _ = discover(config, tmp_path)
    catalog['streams'] = [s for s in catalog['streams'] if s['tap_stream_id'] == 'orders']
    for stream in catalog['streams']:
        stream['replication_method'] = 'FULL_TABLE'
        stream['destination_table'] = 'orders'
        for metadata in stream['metadata']:
            metadata['metadata']['selected'] = True
    name = f'tunnel_{uuid.uuid4().hex[:8]}'
    pipeline = Pipeline.create(name, pipeline_type=PipelineType.INTEGRATION,
                               repo_path=mage_project)
    with open(pipeline.catalog_config_path, 'w') as file:
        json.dump(dict(catalog=catalog), file)
    source = Block.create(f'{name}_source', 'data_loader', mage_project, language='yaml')

    def source_config(config):
        with open(source.file_path, 'w') as file:
            file.write('source: mysql\nconfig:\n' + textwrap.indent(
                '\n'.join(f'{k}: {json.dumps(v)}' for k, v in config.items()), '  ') + '\n')

    def source_logs(run):
        return '\n'.join(str(block_run.logs) for block_run in run.block_runs
                         if '_source' in block_run.block_uuid)

    source_config(config)
    destination = Block.create(f'{name}_destination', 'data_exporter', mage_project,
                               language='yaml')
    with open(destination.file_path, 'w') as file:
        file.write(textwrap.dedent(f'''\
            destination: postgresql
            config:
              database: {postgres_settings['dbname']}
              host: {postgres_settings['host']}
              port: {postgres_settings['port']}
              username: {postgres_settings['user']}
              password: {postgres_settings['password']}
              schema: {schema}
        '''))
    pipeline.add_block(source)
    pipeline.add_block(destination, upstream_block_uuids=[source.uuid])

    # The block's logs give the bastion's key; pinned, the next run has no such line.
    found = re.search(r'host key (SHA256:[A-Za-z0-9+/=]+), taken unchecked',
                      source_logs(run_integration_pipeline(pipeline.uuid)))
    assert found
    source_config(dict(config, ssh_host_key=found.group(1)))
    assert 'taken unchecked' not in source_logs(run_integration_pipeline(pipeline.uuid))

    # Keyed by MySQL's primary key, the second run updates the rows.
    with pg.cursor() as cursor:
        cursor.execute(f'SELECT id, note FROM {schema}.orders ORDER BY id')
        assert cursor.fetchall() == [(1, 'one'), (2, 'two')]
