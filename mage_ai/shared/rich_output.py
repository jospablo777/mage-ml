"""
rich in MageML's editor (RICH1, I-1008). The editor's kernel is an IPython kernel, so rich
took it for a Jupyter notebook: it wrote HTML in its light-background colors (dark red text
on the dark output), drew panels 115 columns wide, wider than the output, and a progress bar
printed "install ipywidgets for Jupyter support" instead of a bar.

configure() makes rich write to the editor as to a color terminal, which the output renders
in the theme's colors (components/shared/AnsiText.tsx):

- not Jupyter: rich's console detection is told so, for consoles made from now on, and the
  default console of rich.print is made again if it was made for Jupyter;
- TTY_COMPATIBLE=1: colors, though the kernel's stdout is not a terminal;
- TTY_INTERACTIVE=0: no live redraws (progress bars, status spinners, Live), which an output
  cannot replay: each prints its final state when it ends;
- COLUMNS=100: rules, panels and tables fit the output.

Values the user set (environment variables, rich.reconfigure) are kept. Block runs of
pipelines are not changed: their logs stay plain text.
"""
import os

SETTINGS = {'TTY_COMPATIBLE': '1', 'TTY_INTERACTIVE': '0', 'COLUMNS': '100'}


def configure() -> None:
    for name, value in SETTINGS.items():
        os.environ.setdefault(name, value)
    try:
        import rich
        import rich.console
    except Exception:
        return
    rich.console._is_jupyter = lambda: False
    console = getattr(rich, '_console', None)
    if console is not None and getattr(console, 'is_jupyter', False):
        rich._console = None


def rich_logger(name: str = 'pipeline', level: int = None):
    """
    A logger that writes with rich (time, level in color, the block's file and line) once:
    it does not propagate to the root logger, whose handler (MageML's logging.basicConfig)
    would print each message a second time as WARNING:name:message.

        from mage_ai.shared.rich_output import rich_logger

        logger = rich_logger(__name__)
        logger.info('loaded %s rows', len(df))
    """
    import logging

    from rich.logging import RichHandler

    logger = logging.getLogger(name)
    if not any(isinstance(h, RichHandler) for h in logger.handlers):
        logger.addHandler(RichHandler(rich_tracebacks=True, markup=True))
    logger.propagate = False
    logger.setLevel(level if level is not None else logging.INFO)
    return logger
