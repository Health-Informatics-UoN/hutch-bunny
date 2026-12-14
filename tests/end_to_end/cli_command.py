import sys
from pathlib import Path

from tests.conftest import USE_FAKESNOW

# The command that starts the Bunny CLI. With TEST_USE_FAKESNOW=true it starts it through
# fakesnow_cli.py, so the CLI runs against Snowflake on fakesnow (see conftest.py).
CLI_COMMAND: list[str] = (
    [sys.executable, str(Path(__file__).parent / "fakesnow_cli.py")]
    if USE_FAKESNOW
    else [sys.executable, "-m", "hutch_bunny.cli"]
)
