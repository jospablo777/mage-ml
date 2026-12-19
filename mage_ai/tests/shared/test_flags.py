"""mage_ai.shared.flags.flag: true/false settings from YAML and JSON (L-244, L-245)."""
import unittest

from mage_ai.shared.flags import FlagError, flag


class FlagTest(unittest.TestCase):
    def test_values(self):
        for value, expected in [
            (True, True), (False, False), (None, 'default'),
            ('true', True), ('True', True), (' TRUE ', True), ('yes', True), ('On', True),
            ('1', True), (1, True),
            ('false', False), ('False', False), (' no ', False), ('OFF', False), ('0', False),
            (0, False),
        ]:
            with self.subTest(value=value):
                found = flag(value, 'default', 'x')
                self.assertEqual(found, expected)

    def test_anything_else_names_the_setting_and_the_value(self):
        for value in ('maybe', '', 'falsey', 2, -1, 0.0, 1.5, [], {}, 'nope'):
            with self.subTest(value=value):
                with self.assertRaises(FlagError) as caught:
                    flag(value, False, 'The skip_if_previous_running setting of trigger t')
                self.assertEqual(
                    str(caught.exception),
                    f'The skip_if_previous_running setting of trigger t must be true or false, '
                    f'not {value!r}.')

    def test_a_flag_error_is_a_value_error(self):
        self.assertTrue(issubclass(FlagError, ValueError))
