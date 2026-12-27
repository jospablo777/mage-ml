import os
from typing import Dict

from tornado.web import StaticFileHandler as TornadoStaticFileHandler


def package_files(folder: str, *parts: str) -> Dict:
    """
    The settings of a handler for a folder of the web interface. With uv's
    `link-mode = "symlink"` each installed file is a link into uv's cache, and Tornado refuses
    a link that leaves the folder: the page came up empty, every script a 403 (F-37). The
    links may go where the page itself is, and nowhere else.
    """
    page = os.path.realpath(os.path.join(folder, 'index.html'))
    return dict(path=os.path.join(folder, *parts), linked_folder=os.path.dirname(page))


class StaticFileHandler(TornadoStaticFileHandler):
    def initialize(self, path, default_filename=None, linked_folder=None):
        super().initialize(path, default_filename)
        if linked_folder:
            # Read by Tornado 6.6 on; earlier versions followed every link.
            self.allowed_symlink_directory = [os.path.realpath(path), linked_folder]

    def set_default_headers(self):
        super().set_default_headers()
        self.set_header('Access-Control-Allow-Origin', '*')
        self.set_header(
            'Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Requested-With'
        )
        self.set_header('Access-Control-Allow-Methods', 'GET, OPTIONS')

    def set_extra_headers(self, path):
        self.set_header('Access-Control-Allow-Origin', '*')
        self.set_header(
            'Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Requested-With'
        )
        self.set_header('Access-Control-Allow-Methods', 'GET, OPTIONS')

    def prepare(self):
        super().prepare()
        self.set_header('Access-Control-Allow-Origin', '*')

    def write_error(self, status_code, **kwargs):
        self.set_header('Access-Control-Allow-Origin', '*')
        self.set_header(
            'Access-Control-Allow-Headers', 'Content-Type, Authorization, X-Requested-With'
        )
        self.set_header('Access-Control-Allow-Methods', 'GET, OPTIONS')
        if status_code == 404:
            self.write({'error': 'File not found'})
        else:
            self.write({'error': 'Internal server error'})
