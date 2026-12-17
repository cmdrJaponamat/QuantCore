"""Command-line presentation for QuantCore services."""

import sys


def entrypoint() -> int:
    if sys.argv[1:] == ["--version"]:
        from quantcore import __version__

        print(f"QuantCore {__version__}")
        return 0
    from quantcore.cli.main import main

    return main()
