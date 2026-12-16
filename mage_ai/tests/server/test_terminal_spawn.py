"""A terminal's shell starts in a thread: forking the server held its event loop ~1 s."""
import asyncio
import os
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mage_ai.server.terminal_server import MageTermManager, spawn_pty, terminal_env


class TerminalSpawnTest(unittest.TestCase):
    def test_starting_a_terminal_leaves_the_event_loop_free(self):
        manager = MageTermManager(shell_command=['bash'], max_terminals=2)

        def slow_new_terminal(**kwargs):
            time.sleep(0.3)
            return SimpleNamespace(kill=lambda: None)

        async def scenario():
            ticks = []

            async def ticker():
                for _ in range(25):
                    ticks.append(time.monotonic())
                    await asyncio.sleep(0.02)

            with patch.object(manager, 'new_terminal', side_effect=slow_new_terminal), \
                    patch.object(manager, 'start_reading') as start_reading:
                ticking = asyncio.ensure_future(ticker())
                await asyncio.sleep(0.05)
                first, second = await asyncio.gather(
                    manager.get_terminal_async('tty'), manager.get_terminal_async('tty'),
                )
                await ticking
            return first, second, start_reading.call_count, max(
                b - a for a, b in zip(ticks, ticks[1:])
            )

        first, second, reads, longest_gap = asyncio.run(scenario())
        self.assertLess(longest_gap, 0.2)
        # Two connections asking at once share one terminal.
        self.assertIs(first, second)
        self.assertEqual(reads, 1)
        self.assertEqual(list(manager.terminals), ['tty'])

    def test_a_terminal_whose_shell_exited_is_started_again(self):
        manager = MageTermManager(shell_command=['bash'], max_terminals=2)
        dead = SimpleNamespace(ptyproc=SimpleNamespace(closed=True, isalive=lambda: False),
                               kill=lambda: None)
        fresh = SimpleNamespace(ptyproc=SimpleNamespace(closed=False, isalive=lambda: True),
                                kill=lambda: None)
        manager.terminals['tty'] = dead

        async def scenario():
            with patch.object(manager, 'new_terminal', return_value=fresh), \
                    patch.object(manager, 'start_reading'):
                return await manager.get_terminal_async('tty')

        self.assertIs(asyncio.run(scenario()), fresh)
        self.assertIs(manager.terminals['tty'], fresh)
        # A live one is kept.
        with patch.object(manager, 'new_terminal') as new_terminal:
            self.assertIs(manager.get_terminal('tty'), fresh)
        new_terminal.assert_not_called()

    def test_a_terminal_says_it_shows_colors(self):
        env = terminal_env({'TERM': 'xterm', 'PATH': '/bin'})
        self.assertEqual(env['TERM'], 'xterm-256color')
        self.assertEqual(env['COLORTERM'], 'truecolor')
        self.assertEqual(env['BASH_SILENCE_DEPRECATION_WARNING'], '1')
        # A TERM or COLORTERM the user chose stays.
        env = terminal_env({'TERM': 'screen-256color', 'COLORTERM': '24bit'})
        self.assertEqual((env['TERM'], env['COLORTERM']), ('screen-256color', '24bit'))

    def test_the_server_shells_prompt_stays_with_it(self):
        # A server started from zsh with an active virtualenv exported its PS1 (the venv's
        # activate script does): powerlevel10k's zsh prompt, which the terminal's bash
        # printed as text ending in "bad substitution".
        env = terminal_env({
            'PS1': '(venv) ${$((_p9k_on_expand()))+}%F{1}x', 'PS2': '> ', 'PS4': '+ ',
            'PROMPT': '%n', 'RPROMPT': '%T', 'RPS1': '%T', 'PROMPT_COMMAND': '_p9k_precmd',
            'PATH': '/venv/bin:/bin', 'VIRTUAL_ENV': '/venv', 'HOME': '/home/me',
        })
        for name in ('PS1', 'PS2', 'PS4', 'PROMPT', 'RPROMPT', 'RPS1', 'PROMPT_COMMAND'):
            self.assertNotIn(name, env)
        self.assertEqual((env['PATH'], env['VIRTUAL_ENV'], env['HOME']),
                         ('/venv/bin:/bin', '/venv', '/home/me'))

    def test_new_terminals_get_the_color_environment(self):
        manager = MageTermManager(shell_command=['bash'], max_terminals=2)
        with patch('mage_ai.server.terminal_server.SpawnedPty') as spawned:
            manager.new_terminal()
        self.assertEqual(spawned.call_args.args[1]['TERM'], 'xterm-256color')


@unittest.skipUnless(hasattr(os, 'posix_spawn'), 'POSIX terminals')
class SpawnedShellTest(unittest.TestCase):
    """The shell starts on its pty from a new interpreter, not a fork of the server (I-555)."""

    def output(self, process) -> str:
        text = ''
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            try:
                text += process.read(4096)
            except EOFError:
                break
        process.close()
        return text

    def test_the_shell_owns_its_terminal_in_its_folder_with_its_environment(self):
        folder = tempfile.mkdtemp()
        self.addCleanup(os.rmdir, folder)
        script = (
            'echo "tty=$(test -t 0 && echo yes)"; '
            'echo "foreground=$(ps -o tpgid= -p $$ | tr -d " ") pid=$$"; '
            'echo "cwd=$(pwd -P)"; echo "marker=$MAGE_TERMINAL_TEST"; '
            'echo "size=$(stty size)"'
        )
        process = spawn_pty(
            ['bash', '-c', script], dict(os.environ, MAGE_TERMINAL_TEST='set'), folder,
            dimensions=(30, 100),
        )
        text = self.output(process)
        values = dict(
            line.strip().split('=', 1) for line in text.splitlines() if '=' in line
        )
        self.assertEqual(values['tty'], 'yes', text)
        # The shell's process group is the terminal's foreground: Ctrl-C reaches it.
        foreground, pid = values['foreground'].split(' pid=')
        self.assertEqual(foreground, pid, text)
        self.assertEqual(values['cwd'], os.path.realpath(folder), text)
        self.assertEqual(values['marker'], 'set', text)
        self.assertEqual(values['size'], '30 100', text)

    def test_a_python_without_posix_spawn_setsid_still_gives_the_shell_its_terminal(self):
        """
        uv's Python builds for Linux (3.13, 3.14) answer posix_spawn(setsid=True) with
        NotImplementedError ("setsid unavailable on this platform"): every terminal of the
        editor failed to start on them (Linux campaign).
        """
        spawn = os.posix_spawn

        def without_setsid(*args, **kwargs):
            if kwargs.get('setsid'):
                raise NotImplementedError('posix_spawn: setsid unavailable on this platform')
            return spawn(*args, **kwargs)

        import shlex
        import sys

        # The shell's session from Python: ps has no sid keyword on macOS.
        session = shlex.quote(sys.executable) + (
            ' -c "import os; print(os.getsid(os.getppid()))"'
        )
        with patch('os.posix_spawn', without_setsid):
            process = spawn_pty(['bash', '-c', (
                'echo "tty=$(test -t 0 && echo yes)"; '
                'echo "foreground=$(ps -o tpgid= -p $$ | tr -d " ") pid=$$"; '
                f'echo "session=$({session})"'
            )], dict(os.environ))
        text = self.output(process)
        values = dict(
            line.strip().split('=', 1) for line in text.splitlines() if '=' in line
        )
        self.assertEqual(values['tty'], 'yes', text)
        foreground, pid = values['foreground'].split(' pid=')
        self.assertEqual(foreground, pid, text)
        self.assertEqual(values['session'], pid, text)

    def test_an_interactive_bash_shows_its_own_prompt(self):
        server_env = dict(os.environ, PS1='(venv) ${$((_p9k_on_expand()))+}%F{1}x')
        process = spawn_pty(['bash', '--norc', '--noprofile', '-i'], terminal_env(server_env))
        time.sleep(0.5)
        process.write('exit\n')
        text = self.output(process)
        self.assertNotIn('bad substitution', text)
        self.assertNotIn('_p9k', text)

    def test_a_shell_that_is_not_there_says_so(self):
        process = spawn_pty(['no-such-shell-mageml'], dict(os.environ))
        self.assertIn('could not start no-such-shell-mageml', self.output(process))

    def test_a_server_that_ignores_ctrl_c_still_gives_its_shells_ctrl_c(self):
        # `mage start ... &` from a script starts the server ignoring SIGINT. Its shells
        # inherited that, and Ctrl-C in the browser terminal stopped nothing.
        import signal
        import sys

        check = (
            'import signal; '
            'print("sigint=" + ("ignored" if signal.getsignal(signal.SIGINT) is '
            'signal.SIG_IGN else "default"))'
        )
        before = signal.signal(signal.SIGINT, signal.SIG_IGN)
        self.addCleanup(signal.signal, signal.SIGINT, before)
        process = spawn_pty([sys.executable, '-c', check], dict(os.environ))
        text = self.output(process)
        self.assertIn('sigint=default', text)


class ClosingATabTest(unittest.TestCase):
    """A closed tab's shell used to run until the server stopped."""

    def test_which_terminals_a_tab_may_close(self):
        from mage_ai.server.terminal_server import may_close_terminal

        own = '1--PortalTerminal--Main Mage'
        self.assertTrue(may_close_terminal(own, own))
        self.assertTrue(may_close_terminal(own, '1--PortalTerminal--brave_otter'))
        self.assertFalse(may_close_terminal(own, '2--PortalTerminal--brave_otter'))
        self.assertFalse(may_close_terminal(own, '1--OtherPage--brave_otter'))
        self.assertFalse(may_close_terminal(own, '1--PortalTerminalX--a'))
        self.assertFalse(may_close_terminal('tty', 'other'))
        self.assertTrue(may_close_terminal('tty', 'tty'))
        self.assertFalse(may_close_terminal(None, 'tty'))

    @unittest.skipUnless(hasattr(os, 'posix_spawn'), 'POSIX terminals')
    def test_closing_a_tab_ends_its_shell(self):
        from mage_ai.server.terminal_server import TerminalWebsocketServer

        manager = MageTermManager(shell_command=['bash'], max_terminals=4)
        socket = object.__new__(TerminalWebsocketServer)
        socket.term_manager = manager
        socket._term_name = '1--Page--main'
        socket._logger = SimpleNamespace(info=lambda *a: None, warning=lambda *a: None)

        async def scenario():
            kept = await manager.get_terminal_async('1--Page--main')
            closed = await manager.get_terminal_async('1--Page--other')
            foreign = await manager.get_terminal_async('2--Page--other')
            pid = closed.ptyproc.pid
            with patch('mage_ai.server.terminal_server.REQUIRE_USER_AUTHENTICATION', False), \
                    patch('mage_ai.server.terminal_server.is_disable_pipeline_edit_access',
                          return_value=False):
                await socket.on_message('{"command": ["close", "1--Page--other"]}')
                await socket.on_message('{"command": ["close", "2--Page--other"]}')
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    break
                await asyncio.sleep(0.05)
            names = sorted(manager.terminals)
            alive = closed.ptyproc.isalive()
            for term in (kept, foreign):
                await term.terminate(force=True)
            return names, alive

        names, alive = asyncio.run(scenario())
        self.assertEqual(names, ['1--Page--main', '2--Page--other'])
        self.assertFalse(alive)


class ShellFolderTest(unittest.TestCase):
    def test_a_shell_starts_in_the_project_folder(self):
        from mage_ai.server import terminal_server

        folder = tempfile.mkdtemp()
        self.addCleanup(os.rmdir, folder)
        with patch('mage_ai.settings.repo.get_repo_path', return_value=folder):
            self.assertEqual(terminal_server.project_folder(), folder)
        # A project folder that is not there leaves the default.
        with patch('mage_ai.settings.repo.get_repo_path', return_value=folder + '-gone'):
            self.assertIsNone(terminal_server.project_folder())
