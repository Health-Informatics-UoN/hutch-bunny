import sys
from pathlib import Path

from tests.conftest import USE_FAKESNOW

# The command that starts the Bunny CLI. With TEST_USE_FAKESNOW=true it starts it through
# run_cli_on_fakesnow.py instead, so the CLI runs against Snowflake on fakesnow
# (see tests/end_to_end/conftest.py).
CLI_COMMAND: list[str] = (
    [sys.executable, str(Path(__file__).parent / "run_cli_on_fakesnow.py")]
    if USE_FAKESNOW
    else [sys.executable, "-m", "hutch_bunny.cli"]
)
