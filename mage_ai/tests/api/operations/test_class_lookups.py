import importlib
import unittest
from unittest.mock import patch

from mage_ai.api.operations import base


class ClassLookupTest(unittest.TestCase):
    def test_a_missing_parser_or_monitor_module_is_searched_for_once(self):
        # Each resource an operation presents asked for its parser and monitor classes; most
        # resources have neither, and each ask searched the import path again.
        base._optional_class.cache_clear()
        with patch.object(importlib, 'import_module', wraps=importlib.import_module) as find:
            for _ in range(3):
                self.assertIsNone(base._optional_class(
                    'mage_ai.api.parsers.NoSuchThingParser', 'NoSuchThingParser'))
                monitor = base._optional_class(
                    'mage_ai.api.monitors.BaseMonitor', 'BaseMonitor')
        self.assertIs(monitor, base.BaseMonitor)
        self.assertEqual(find.call_count, 2)

    def test_singular_names_are_the_rules_answer(self):
        self.assertEqual(base.singularize('pipelines'), 'pipeline')
        self.assertEqual(base.singularize('browser_items'), 'browser_item')
        self.assertEqual(base.singularize('statuses'), 'status')
