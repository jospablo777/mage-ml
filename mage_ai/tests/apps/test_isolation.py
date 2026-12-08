"""
The policy that keeps a data app's pages from the reader's MageML session
(mage_ai/apps/isolation.py, G7).
"""
from unittest import TestCase

from mage_ai.apps import isolation


class IsolationTest(TestCase):
    def test_the_host_as_the_browser_sees_it(self):
        self.assertEqual(isolation.hosts('mage.local:6789'), ['mage.local:6789'])
        self.assertEqual(isolation.hosts('10.0.0.3:6789', 'Mage.Example.com, inner'),
                         ['10.0.0.3:6789', 'mage.example.com'])
        self.assertEqual(isolation.hosts('[::1]:6789'), ['[::1]:6789'])
        # A host that would write into the header is left out.
        self.assertEqual(isolation.hosts("x; script-src *", 'y z'), [])

    def test_a_policy_without_a_host_allows_nothing_of_it(self):
        policy = isolation.policy([], '/apps/a')
        self.assertIn("connect-src 'none'", policy)
        self.assertIn("form-action 'none'", policy)

    def test_the_policy_names_the_apps_path_under_the_base_path(self):
        policy = isolation.policy(['h:1'], '/mage/apps/a', ['https://*.tiles.example'])
        directives = dict(d.split(' ', 1) for d in policy.split('; '))
        self.assertTrue(all(s.endswith('/mage/apps/a/') or s == 'https://*.tiles.example'
                            for s in directives['connect-src'].split()))
        self.assertEqual(directives['worker-src'].split(),
                         ['http://h:1/mage/apps/a/', 'https://h:1/mage/apps/a/', 'blob:'])

    def test_allowed_origins_naming_mageml_are_left_out(self):
        for entry in ('https://mage.example.com', 'https://*.example.com',
                      'wss://mage.example.com:443'):
            with self.subTest(entry=entry):
                policy = isolation.policy(['mage.example.com'], '/apps/a', [entry])
                self.assertNotIn(entry, policy.replace(';', '').split())
        policy = isolation.policy(['mage.example.com'], '/apps/a', ['https://other.org'])
        self.assertIn('https://other.org', policy)

    def test_allowed_origins_are_checked(self):
        self.assertEqual(isolation.check_allow(None), [])
        self.assertEqual(isolation.check_allow(['https://a.example/', 'wss://b.example:8443']),
                         ['https://a.example', 'wss://b.example:8443'])
        for bad in (['*'], ['https://*'], ['data:'], ['https://a.example/path'],
                    ['ftp://a.example'], ['https://a.example https://b.example']):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                isolation.check_allow(bad)
        with self.assertRaises(ValueError):
            isolation.check_allow('https://a.example')

    def test_headers_for_the_whole_origin_are_dropped(self):
        self.assertFalse(isolation.keeps_header('Service-Worker-Allowed', '/', 'oauth_token'))
        self.assertFalse(isolation.keeps_header('Set-Cookie', 'oauth_token=x', 'oauth_token'))
        self.assertTrue(isolation.keeps_header('Set-Cookie', 'oauth_token_2=x', 'oauth_token'))
        self.assertTrue(isolation.keeps_header('Content-Type', 'text/html', 'oauth_token'))

    def test_redirects(self):
        def may(location, method='GET', code=302, mode='cors', dest='empty'):
            return isolation.may_redirect(location, 'http://h:1/apps/a/x', ['h:1'], '/apps/a',
                                          method, code, mode, dest)

        self.assertTrue(may('/apps/a/y'))
        self.assertTrue(may('y'))
        self.assertTrue(may('/apps/a'))
        self.assertTrue(may('https://elsewhere.example/'))
        self.assertTrue(may('javascript:alert(1)'))
        for location in ('/api/x', '../../api', 'http://H:1/api', 'https://h:2/api',
                         '/apps/a/%2E%2E/api', '/apps/a\\..\\api', '/apps/b/', '/apps/ab'):
            with self.subTest(location=location):
                self.assertFalse(may(location))
                self.assertFalse(may(location, mode=None, dest=None))
        self.assertTrue(may('/pipelines', mode='navigate', dest='document'))
        self.assertTrue(may('/', method='POST', code=303, mode='navigate', dest='document'))
        self.assertFalse(may('/api/x', method='POST', code=307, mode='navigate',
                             dest='document'))
        # A frame of the app opening MageML's page: same-origin with the app, refused.
        self.assertFalse(may('/pipelines', mode='navigate', dest='iframe'))
