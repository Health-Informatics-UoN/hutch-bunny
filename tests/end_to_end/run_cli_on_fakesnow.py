"""
Runs the Bunny CLI against Snowflake on fakesnow. Used in place of `python -m hutch_bunny.cli`
when TEST_USE_FAKESNOW=true; see tests/end_to_end/conftest.py for how it fits together.

fakesnow works by patching the Snowflake connector in memory, so a patch made in the test
process doesn't reach the CLI subprocess. This script applies it inside the subprocess.
"""

import os
from unittest.mock import patch

import fakesnow
from snowflake.sqlalchemy.snowdialect import SnowflakeDialect

from hutch_bunny.cli import main

# The dialect parses SELECT CURRENT_VERSION(), which fakesnow answers with DuckDB's version
with (
    fakesnow.patch(db_path=os.environ["FAKESNOW_DB_PATH"]),
    patch.object(SnowflakeDialect, "_get_server_version_info", return_value=(9, 0, 0)),
):
    # With no arguments, main() reads the CLI arguments this script was started with
    main()
