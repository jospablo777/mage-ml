"""scripts/dev/prepush.py: the integration commands it prints name the services they need."""
import importlib.util
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    'prepush', Path(__file__).resolve().parents[2] / 'scripts' / 'dev' / 'prepush.py',
)
prepush = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(prepush)


class ServicesOfTest(unittest.TestCase):
    def test_a_folder_named_like_a_service_needs_that_service(self):
        self.assertEqual(prepush.services_of('postgres'), 'postgres')

    def test_other_folders_take_their_ci_groups_services(self):
        # It printed SERVICES="?" for them, a command that starts nothing useful.
        for folder in ('r', 's3', 'streaming'):
            with self.subTest(folder=folder):
                services = prepush.services_of(folder).split()
                self.assertNotIn('?', services)
                self.assertTrue(services)
        self.assertIn('minio', prepush.services_of('s3').split())

    def test_an_unknown_folder_says_so(self):
        self.assertEqual(prepush.services_of('no_such_folder'), '?')
