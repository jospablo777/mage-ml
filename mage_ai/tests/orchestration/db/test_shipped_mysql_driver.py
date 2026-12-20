"""
Tests reach MySQL and MariaDB through the driver mage-ml[mysql] ships,
mysql-connector-python. An outage test through PyMySQL, installed by something else,
passed while the shipped driver raised other errors and a block ran twice (L-278).
"""
import pathlib
import re
import unittest

import mage_ai

URL = re.compile(r'\b(?:mysql|mariadb)\+(\w+)://')
SHIPPED = 'mysqlconnector'
# Names another driver on purpose: what a missing driver says.
ALLOWED = {'mage_ai/tests/orchestration/db/test_missing_driver.py'}


class ShippedMySQLDriverTest(unittest.TestCase):
    def test_tests_use_the_shipped_mysql_driver(self):
        repository = pathlib.Path(mage_ai.__file__).parent.parent
        found = []
        for folder in ('mage_ai/tests', 'integration_tests'):
            for path in sorted((repository / folder).rglob('*')):
                relative = path.relative_to(repository).as_posix()
                if not path.is_file() or path.suffix not in ('.py', '.yml', '.yaml', '.env',
                                                              '.sh') or \
                        '/results/' in relative or relative in ALLOWED or \
                        relative == 'mage_ai/tests/orchestration/db/' \
                                    'test_shipped_mysql_driver.py':
                    continue
                text = path.read_text(encoding='utf-8', errors='replace')
                found.extend(
                    f'{relative}: mysql+{driver}' for driver in URL.findall(text)
                    if driver != SHIPPED
                )
        self.assertEqual(found, [], 'Use mysql+mysqlconnector, the driver MageML ships.')
