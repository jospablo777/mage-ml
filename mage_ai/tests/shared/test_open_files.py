"""The server raises its limit of open files at start (I-904)."""
import unittest
from unittest.mock import patch

from mage_ai.shared import open_files
from mage_ai.shared.open_files import raise_open_files_limit


class OpenFilesTest(unittest.TestCase):
    def limits(self, soft, hard, refuse_above=None):
        import resource

        state = {'soft': soft}

        def setrlimit(kind, value):
            if refuse_above is not None and value[0] > refuse_above:
                raise ValueError('not allowed')
            state['soft'] = value[0]

        return (
            patch.object(resource, 'getrlimit', return_value=(soft, hard)),
            patch.object(resource, 'setrlimit', side_effect=setrlimit),
            state,
        )

    def run_with(self, soft, hard, environ, refuse_above=None):
        get, set_, state = self.limits(soft, hard, refuse_above)
        with get, set_:
            result = raise_open_files_limit(environ)
        return result, state['soft']

    def test_the_default_raises_a_low_limit(self):
        self.assertEqual(self.run_with(256, 65536, {}), ((256, 4096), 4096))

    def test_ulimit_no_file_is_applied_outside_docker(self):
        self.assertEqual(self.run_with(256, 65536, {'ULIMIT_NO_FILE': '16384'}),
                         ((256, 16384), 16384))

    def test_never_above_the_hard_limit_nor_lower_than_before(self):
        self.assertEqual(self.run_with(256, 1024, {'ULIMIT_NO_FILE': '16384'})[1], 1024)
        self.assertEqual(self.run_with(8192, 65536, {'ULIMIT_NO_FILE': '1024'})[1], 8192)

    def test_macos_caps_an_unlimited_hard_limit(self):
        import resource

        result, soft = self.run_with(256, resource.RLIM_INFINITY, {'ULIMIT_NO_FILE': '50000'},
                                     refuse_above=open_files.MACOS_OPEN_MAX)
        self.assertEqual(soft, open_files.MACOS_OPEN_MAX)

    def test_a_value_that_is_not_a_number_leaves_the_limit(self):
        self.assertEqual(self.run_with(256, 65536, {'ULIMIT_NO_FILE': 'lots'}), ((256, 256), 256))
