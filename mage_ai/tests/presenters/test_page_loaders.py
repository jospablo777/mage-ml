"""
A client page loads only the resources it has loaders for. Each query parameter's name went to
importlib.import_module('mage_ai.presenters.pages.loaders.<name>'): any other name answered 500
(153 such answers in tools/query_fuzz.py), and a name such as `utils` imported that module
(Linux campaign).
"""
import asyncio
import unittest
from unittest import mock

from mage_ai.presenters.pages.loaders import utils


class PageLoadersTest(unittest.TestCase):
    def test_other_names_are_left_out(self):
        with mock.patch('importlib.import_module') as imported:
            found = asyncio.run(utils.load_resources(
                {'status': ['x'], 'utils': ['x'], 'base[]': ['x'], '..': ['x']}))
        self.assertEqual(found, {})
        imported.assert_not_called()

    def test_the_loaders_still_load(self):
        loader = mock.Mock()
        loader.load = mock.AsyncMock(return_value=['loaded'])
        with mock.patch.dict(utils.LOADERS, {'pipelines': lambda: loader}):
            found = asyncio.run(utils.load_resources({'pipelines[]': ['p']}))
        self.assertEqual(found, {'pipelines': ['loaded']})
