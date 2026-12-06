import json
import os
import stat
import subprocess
import sys
import unittest

from mage_ai.data_integrations.private_arguments import private_arguments

CONFIG = json.dumps(dict(host='db', password='s3cret-p4ss'))
PYTHON_SOURCE = [sys.executable, '/connectors/sources/postgresql/__init__.py']
PYTHON_DESTINATION = [sys.executable, '/connectors/destinations/postgresql/__init__.py']
ENGINE_DESTINATION = ['/bin/mage-service', 'singer', 'destination', 'postgresql']


def flag(command, name):
    return command[command.index(name) + 1]


class PrivateArgumentsTest(unittest.TestCase):
    def test_a_source_takes_its_config_catalog_and_state_from_private_files(self):
        catalog = json.dumps(dict(streams=[dict(tap_stream_id=f't{i}', schema=dict(
            properties={f'column_{c}': dict(type=['null', 'string']) for c in range(40)},
        )) for i in range(150)]))
        # Past Linux's 128 KiB for one argument, which refused to start the program.
        self.assertGreater(len(catalog), 1 << 17)
        args = PYTHON_SOURCE + ['--config_json', CONFIG, '--catalog_json', catalog,
                                '--state_json', '{"bookmarks": {}}', '--discover']
        with private_arguments(args, 'source') as command:
            self.assertNotIn('s3cret-p4ss', ' '.join(command))
            self.assertLess(max(len(part) for part in command), 1024)
            self.assertNotIn('--config_json', command)
            self.assertEqual(command[-1], '--discover')
            folder = os.path.dirname(flag(command, '--config'))
            self.assertEqual(stat.S_IMODE(os.stat(folder).st_mode), 0o700)
            for name, text in (('--config', CONFIG), ('--catalog', catalog),
                               ('--state', '{"bookmarks": {}}')):
                path = flag(command, name)
                self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)
                with open(path, encoding='utf-8') as file:
                    self.assertEqual(file.read(), text)
        self.assertFalse(os.path.exists(folder))

    def test_each_kind_of_program_gets_the_files_it_reads(self):
        args = ['--config_json', CONFIG, '--catalog_json', '{"streams": []}']
        with private_arguments(PYTHON_DESTINATION + args, 'destination') as command:
            # MageML's Python destinations read the catalog only as JSON.
            self.assertEqual(flag(command, '--catalog_json'), '{"streams": []}')
            self.assertIn('--config', command)
        with private_arguments(ENGINE_DESTINATION + args, 'destination') as command:
            self.assertNotIn('--catalog_json', command)
            self.assertNotIn('--config_json', command)

    def test_a_file_flag_already_given_keeps_its_json_one(self):
        """The program merges both in its own order; moving one would change it."""
        args = PYTHON_SOURCE + ['--config', '/project/config.json', '--config_json', CONFIG]
        with private_arguments(args, 'source') as command:
            self.assertEqual(command, args)

    def test_no_json_arguments_no_folder(self):
        args = PYTHON_SOURCE + ['--catalog', '/project/catalog.json', '--discover']
        with private_arguments(args, 'source') as command:
            self.assertEqual(command, args)

    def test_text_outside_ascii_is_escaped_for_any_locale(self):
        args = PYTHON_SOURCE + ['--config_json', json.dumps(dict(name='café'),
                                                            ensure_ascii=False)]
        with private_arguments(args, 'source') as command:
            with open(flag(command, '--config'), 'rb') as file:
                text = file.read()
        self.assertTrue(text.isascii())
        self.assertEqual(json.loads(text), dict(name='café'))

    def test_the_folder_goes_when_the_program_fails(self):
        script = 'import sys; open(sys.argv[sys.argv.index("--config") + 1]); sys.exit(3)'
        with self.assertRaises(subprocess.CalledProcessError):
            with private_arguments([sys.executable, '-c', script, '--config_json', CONFIG],
                                   'source') as command:
                subprocess.run(command, check=True)
        self.assertFalse(os.path.exists(os.path.dirname(flag(command, '--config'))))

    def test_a_program_reads_the_same_config(self):
        """MageML's Python source parser, as a program runs it."""
        script = (
            'import json, sys; from mage_integrations.sources.utils import parse_args; '
            'print(json.dumps(parse_args([]).config))'
        )
        with private_arguments([sys.executable, '-c', script, '--config_json', CONFIG],
                               'source') as command:
            output = subprocess.run(command, check=True, capture_output=True, text=True)
        self.assertEqual(json.loads(output.stdout.strip().splitlines()[-1]), json.loads(CONFIG))


if __name__ == '__main__':
    unittest.main()
