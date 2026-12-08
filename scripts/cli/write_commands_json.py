"""
Writes rust/mageml_cli/commands.json from the CLI's commands (mage_ai/cli/reference.py):
the Rust front end prints help and completes commands from it. Run after changing a
command; mage_ai/tests/cli/test_cli_reference.py fails while it is stale.

    uv run python scripts/cli/write_commands_json.py
"""
import json
from pathlib import Path

TARGET = Path(__file__).resolve().parents[2] / 'rust' / 'mageml_cli' / 'commands.json'


def text() -> str:
    from mage_ai.cli import reference

    return json.dumps(reference.export(), indent=1, ensure_ascii=False) + '\n'


if __name__ == '__main__':
    TARGET.write_text(text(), encoding='utf-8')
    print(f'wrote {TARGET.relative_to(TARGET.parents[2])}')
