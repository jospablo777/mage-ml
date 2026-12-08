# Rich messages in blocks

*Colored messages, tables, panels and progress bars with rich: in the terminal of mage run, in the editor while you write them, and in the logs of scheduled runs.*

[rich](https://github.com/Textualize/rich) writes colored text, tables, panels, progress
bars and log lines to the terminal. Blocks can use it to report what they do, and MageML
shows the same messages wherever the block runs:

| Where the block runs | What you see |
| --- | --- |
| `mage run` in a terminal | rich as in any terminal program: colors, live progress bars, clickable file links |
| The pipeline editor | The same messages in the theme's colors, under the block, with its DataFrame in [ColumnAtlas](column-atlas.md) beside them |
| A run started by a trigger | Plain text in the run's logs (`mage logs`, the Logs page), so they stay easy to search |

In the editor a progress bar shows its final state when it ends (an output does not redraw),
and output is 100 columns wide; wider tables and panels scroll sideways instead of wrapping.

## A block that reports with rich

```python
import time

import pandas as pd
from rich import print as rprint
from rich.panel import Panel
from rich.progress import track
from rich.table import Table

from mage_ai.shared.rich_output import rich_logger

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

logger = rich_logger(__name__)

@data_loader
def load_sales(*args, **kwargs):
    stores = ['north', 'south', 'east']
    rows = []
    for store in track(stores, description='Loading stores'):
        time.sleep(0.1)
        rows.append({'store': store, 'sales': len(store) * 40})
    sales = pd.DataFrame(rows)

    table = Table(title='Sales by store')
    table.add_column('store')
    table.add_column('sales', justify='right')
    for row in rows:
        table.add_row(row['store'], str(row['sales']))
    rprint(table)

    total = int(sales['sales'].sum())
    rprint(Panel(f'[bold green]{total}[/bold green] in total', title='Done'))
    if total < 100:
        logger.warning('total below [bold]100[/bold]: %s', total)
    else:
        logger.info('loaded %s stores', len(rows))
    return sales
```

Run it in the editor (Ctrl+Enter) to see the messages as you write them, and the returned
DataFrame in ColumnAtlas. Then run the pipeline from a terminal:

```bash
mage run shop sales_report
```

## Logging with rich

`rich_logger(name)` is a logger that writes through rich's `RichHandler` (time, level in
color, the block's file and line) and only through it. A logger you set up yourself with
`logger.addHandler(RichHandler())` also passes each message to the root logger, which
MageML configures, so it prints twice; set `logger.propagate = False` on it to avoid that.

## In the editor

MageML runs blocks in an IPython kernel, which rich would take for a Jupyter notebook. The
editor tells rich it writes to a color terminal instead, through environment variables a
block can override:

| Variable | Editor value | Effect |
| --- | --- | --- |
| `TTY_COMPATIBLE` | `1` | Colors, though the output is not a terminal |
| `TTY_INTERACTIVE` | `0` | No live redraws: progress bars and spinners print their final state |
| `COLUMNS` | `100` | The width rules, panels and tables fill |

Set one in the server's environment, or in a block before it creates its first `Console`,
to change it (`COLUMNS=120`, say, for a wide screen).
