# Terminal

*A shell on the MageML server, in the editor.*

The **Terminal** page (and the terminal in the editor's side panel) is a shell on the
machine that runs MageML, in the project's folder. It is a full terminal: programs that
redraw the screen work as in your own terminal, so you can use Python's REPL, `vim`, `less`,
`top`, progress bars and your shell's line editing.

## Use it

- **Type** as in any terminal; every key goes to the shell, so arrows, Tab completion,
  history (Up) and Ctrl-R work as the shell provides them.
- **Copy:** select text and press Cmd+C (Ctrl+C on Linux and Windows). Without a selection,
  Ctrl+C interrupts the running command.
- **Paste:** Cmd+V (Ctrl+V).
- **Find:** Cmd+F or Ctrl+Shift+F (Ctrl+F stays the shell's "forward one character").
  Matches are highlighted in the output and the scrollback, with "2 of 5" as you type;
  Enter goes to the next, Shift+Enter to the previous, Escape returns to the shell.
- **Zoom:** Cmd or Ctrl with `=` and `-` changes the font size, `0` restores
  13 px. The size is kept in this browser, and the shell is told the new rows and columns.
- **Links:** URLs that commands print open in a new tab when clicked, and so do the
  project's files: a path in a traceback (`File "/.../transformers/clean.py", line 12`),
  from `ls`, `grep -n` or a compiler (`rust/src/blocks/sum.rs:7:5`) opens in the file
  editor. Paths outside the project stay text.
- **Where it starts:** the shell starts in the project's folder, whatever folder the server
  was started from.
- **Which shell:** bash, or the one `SHELL_COMMAND` names (`SHELL_COMMAND=zsh mage start
  ...`). It gets the server's environment without the prompt of the shell that started the
  server (`PS1`, `PROMPT` and the like), and sets its own from its startup files.
- **Size:** the shell knows the pane's size and is told when it changes, so wide output and
  full-screen programs fit the pane.
- **Several shells:** the Terminal page has a tab per shell; switching tabs shows that shell's
  output. Right-click a tab to rename it (Enter keeps the name, Escape leaves it); the
  name stays in this browser and the shell is the same one. Closing a tab ends its shell
  and what runs in it; the Main MageML tab stays.
- **A shell that ended** (after `exit`) says so; press Enter to start a new one. When the
  connection drops (the server restarted, the network went away), the terminal connects
  again by itself; what you type meanwhile is sent once it is back.
- **Light and dark:** the terminal follows the editor's theme. In the light theme the
  ANSI colors are darker steps, so yellow, cyan and white output stays readable.
- **Colors:** the shell gets `TERM=xterm-256color` and `COLORTERM=truecolor`, so programs
  that color their output (`ls`, `git`, `grep`, Python 3.13+'s REPL) do. A `TERM` or
  `COLORTERM` set for the server is kept.

## Who can use it

Editors and owners, when the server requires sign-in. `DISABLE_TERMINAL=1` turns the terminal
off for everyone. Commands run as the user that runs the MageML server, with its permissions.

## Notes

- The shell is shared: everyone who opens the same terminal sees the same shell and its
  output.
- Ctrl+C reaches the running command even when the server was started in the background
  from a script (`mage start ... &`), which starts it ignoring Ctrl-C. Before MageML 0.9
  the shells inherited that, and Ctrl+C stopped nothing.
- Python 3.12's REPL has no colors; 3.13 and 3.14 color the prompt and tracebacks.
- Python's REPL works on Python 3.12, 3.13 and 3.14. Before MageML 0.9 the terminal printed
  each redraw of 3.13's REPL as a new line; `PYTHON_BASIC_REPL=1` was the workaround.
