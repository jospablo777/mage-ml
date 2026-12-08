"""
`python -m mage_ai.cli.python_cli`: the Python CLI, as the Rust front end (rust/mageml_cli)
runs it for the commands it does not answer itself. Usage messages say `mage`.
"""
from mage_ai.cli.launch import python_main

if __name__ == '__main__':
    python_main()
