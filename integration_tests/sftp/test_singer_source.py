"""
The SFTP Singer source on the engine beyond the Python program's recordings: what the
Python source failed on or got wrong. GPG files (its gnupg package was not python-gnupg, so
decryption always failed), NaN numbers (the sync failed), files listed out of time order
(the bookmark could move back), samples (not supported); a private key, and errors.
"""
import http.server
import json
import subprocess
import tempfile
import threading

import pytest

from integration_tests.sftp.test_singer_source_parity import (
    DAY,
    EPOCH,
    config_of,
    discovered,
    run,
    selected,
)


def lines_of(result):
    assert result.returncode == 0, result.stdout[-3000:] + result.stderr[-3000:]
    return [json.loads(line) for line in result.stdout.splitlines()
            if line.startswith(('{"type": "RECORD"', '{"type": "STATE"'))]


def records(result):
    return [line['record'] for line in lines_of(result) if line['type'] == 'RECORD']


def sync(sftp, tmp_path, tables, env=None, **extra):
    config = config_of(sftp, tables, **extra)
    _, catalog = discovered('rust', config, sftp['folder'], env=env)
    path = selected(catalog, tmp_path, 'rust')
    return config, path, run('rust', config, ['--catalog', str(path)], env=env)


class FakeSsm(http.server.BaseHTTPRequestHandler):
    """SSM's GetParameter, for the GPG key (AWS_ENDPOINT_URL_SSM)."""
    parameters = {}

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        answer = json.dumps({'Parameter': {
            'Name': body['Name'], 'Type': 'SecureString', 'Version': 1,
            'Value': self.parameters[body['Name']]}}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/x-amz-json-1.1')
        self.send_header('Content-Length', str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *args):
        pass


@pytest.fixture
def ssm():
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), FakeSsm)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield FakeSsm.parameters, dict(
        AWS_ENDPOINT_URL_SSM=f'http://127.0.0.1:{server.server_address[1]}',
        AWS_ACCESS_KEY_ID='test', AWS_SECRET_ACCESS_KEY='test', AWS_REGION='us-east-1',
        AWS_EC2_METADATA_DISABLED='true')
    server.shutdown()


def test_gpg_files_are_decrypted_with_the_key_in_ssm(sftp, ssm, tmp_path):
    parameters, env = ssm
    folder = sftp['folder']
    with tempfile.TemporaryDirectory() as home:
        gpg = ['gpg', '--homedir', home, '--batch', '--yes', '--pinentry-mode', 'loopback',
               '--passphrase', 'secret words']
        subprocess.run([*gpg, '--quick-gen-key', 'sftp-test@example.com', 'rsa2048',
                        'encrypt', 'never'], check=True, capture_output=True)
        parameters['/sftp/key'] = subprocess.run(
            [*gpg, '--armor', '--export-secret-keys', 'sftp-test@example.com'],
            check=True, capture_output=True, text=True).stdout
        plain = tmp_path / 'secret.csv'
        plain.write_text('n,s\n1,hidden\n2,also\n')
        subprocess.run([*gpg, '--trust-model', 'always', '--recipient',
                        'sftp-test@example.com', '--output', f'{plain}.gpg', '--encrypt',
                        str(plain)], check=True, capture_output=True)
        sftp['put']('gpg/secret.csv.gpg', (tmp_path / 'secret.csv.gpg').read_bytes(), EPOCH)
    with tempfile.TemporaryDirectory() as gnupghome:
        _, _, result = sync(
            sftp, tmp_path, [dict(table_name='gpg', search_prefix=f'{folder}/gpg',
                                  search_pattern='gpg', delimiter=',')],
            env=env, decryption_configs=dict(SSM_key_name='/sftp/key', gnupghome=gnupghome,
                                             passphrase='secret words'))
    # The file's path on the server without .gpg (Python wrote a local temporary path).
    assert records(result) == [
        {'n': 1, 's': 'hidden', '_sdc_source_file': f'{folder}/gpg/secret.csv',
         '_sdc_source_lineno': 2, '_sdc_source_last_modified': '2024-01-01T00:00:00.000000Z'},
        {'n': 2, 's': 'also', '_sdc_source_file': f'{folder}/gpg/secret.csv',
         '_sdc_source_lineno': 3, '_sdc_source_last_modified': '2024-01-01T00:00:00.000000Z'},
    ]


def test_nan_numbers_are_null(sftp, tmp_path):
    """Python failed the sync: simplejson refuses NaN."""
    sftp['put']('nan/a.csv', 'f\n1.5\nnan\n+inf\n', EPOCH)
    _, _, result = sync(sftp, tmp_path, [dict(
        table_name='nan', search_prefix=f"{sftp['folder']}/nan", search_pattern='csv',
        delimiter=',')])
    assert [r['f'] for r in records(result)] == [1.5, None, None]


def test_files_are_read_oldest_first(sftp, tmp_path):
    """Whatever order the server lists them in, so the bookmark ends at the newest."""
    folder = sftp['folder']
    sftp['put']('order/a.csv', 'n\n3\n', EPOCH + 2 * DAY)
    sftp['put']('order/b.csv', 'n\n1\n', EPOCH)
    sftp['put']('order/c.csv', 'n\n2\n', EPOCH + DAY)
    _, _, result = sync(sftp, tmp_path, [dict(
        table_name='order', search_prefix=f'{folder}/order', search_pattern='csv',
        delimiter=',')])
    lines = lines_of(result)
    assert [r['record']['n'] for r in lines if r['type'] == 'RECORD'] == [1, 2, 3]
    assert lines[-1]['value'] == {'bookmarks': {'order': {
        'modified_since': '2024-01-03T00:00:00+00:00'}}}


def test_samples_are_the_newest_files_first_rows(sftp, tmp_path):
    folder = sftp['folder']
    sftp['put']('s/old.csv', 'n,s\n1,x\n', EPOCH)
    sftp['put']('s/new.csv', 'n,s\n2,y\n3,\n', EPOCH + DAY)
    config = config_of(sftp, [dict(table_name='s', search_prefix=f'{folder}/s',
                                   search_pattern='csv', delimiter=',')])
    _, catalog = discovered('rust', config, folder)
    path = selected(catalog, tmp_path, 'rust')
    sample = run('rust', config, ['--catalog', str(path), '--load_sample_data',
                                  '--selected_streams_json', '["s"]'])
    assert sample.returncode == 0, sample.stderr[-3000:]
    [line] = [json.loads(line) for line in sample.stdout.splitlines() if 'SAMPLE_DATA' in line]
    frame = json.loads(line['sample_data'])
    assert frame['n'] == {'0': 2, '1': 3}
    assert frame['s'] == {'0': 'y', '1': ''}
    counts = run('rust', config, ['--catalog', str(path), '--count_records',
                                  '--selected_streams_json', '["s"]'])
    assert '"count": 0' in counts.stdout


def test_a_private_key(sftp, tmp_path):
    key = tmp_path / 'id_rsa'
    subprocess.run(['ssh-keygen', '-q', '-t', 'rsa', '-b', '2048', '-N', '', '-f', str(key)],
                   check=True)
    subprocess.run(['docker', 'exec', '-i', sftp['container'], 'sh', '-c',
                    'cat >> /home/mage/.ssh/authorized_keys'],
                   input=(tmp_path / 'id_rsa.pub').read_bytes(), check=True)
    sftp['put']('k/a.csv', 'n\n1\n', EPOCH)
    tables = [dict(table_name='k', search_prefix=f"{sftp['folder']}/k", search_pattern='csv',
                   delimiter=',')]
    config = {k: v for k, v in config_of(sftp, tables).items() if k != 'password'}
    config['private_key_file'] = str(key)
    assert run('rust', config, ['--test_connection']).returncode == 0
    _, catalog = discovered('rust', config, sftp['folder'])
    path = selected(catalog, tmp_path, 'rust')
    assert [r['n'] for r in records(run('rust', config, ['--catalog', str(path)]))] == [1]


def test_errors_say_what_is_wrong(sftp, tmp_path):
    folder = sftp['folder']
    sftp['put']('e/a.csv', 'n\n1\n', EPOCH)
    tables = [dict(table_name='e', search_prefix=f'{folder}/e', search_pattern='csv',
                   delimiter=',', key_properties=['id'])]
    found = run('rust', config_of(sftp, tables), ['--discover'])
    assert found.returncode != 0
    assert 'CSV file missing required headers: ["id"]' in found.stdout + found.stderr

    wrong = run('rust', config_of(sftp, tables, password='wrong'), ['--test_connection'])
    assert wrong.returncode != 0
    assert 'The SFTP server' in wrong.stdout + wrong.stderr

    missing = run('rust', config_of(sftp, [dict(
        table_name='m', search_prefix=f'{folder}/none', search_pattern='csv',
        delimiter=',')]), ['--discover'])
    assert missing.returncode != 0
    assert f"Directory '{folder}/none' cannot be read" in missing.stdout + missing.stderr


def test_a_tap_sftp_encoding_format_and_request_timeout(sftp, tmp_path):
    """singer-io tap-sftp's `encoding_format` (the files' encoding for tables that name
    none) and `request_timeout`; `user_dir` is read and not used, by the tap too
    (SINGER_GAPS E5)."""
    sftp['put']('latin/a.csv', 'name\nJosé\nZoë\n'.encode('latin-1'), EPOCH)
    _, _, result = sync(sftp, tmp_path, [dict(
        table_name='latin', search_prefix=f"{sftp['folder']}/latin", search_pattern='csv',
        delimiter=',')], encoding_format='latin-1', request_timeout=60, user_dir='./')
    assert [r['name'] for r in records(result)] == ['José', 'Zoë']
