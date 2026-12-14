"""
Runs the Bunny CLI with the Snowflake connector patched to use fakesnow.

The end-to-end tests run the CLI in a subprocess, where the fakesnow patch applied in the
test process doesn't reach. With TEST_USE_FAKESNOW=true they run this script instead of
`python -m hutch_bunny.cli`, so the CLI connects to the fakesnow database in FAKESNOW_DB_PATH.
"""

import os
import runpy
from unittest.mock import patch

import fakesnow
from snowflake.sqlalchemy.snowdialect import SnowflakeDialect

# The dialect parses SELECT CURRENT_VERSION(), which fakesnow answers with DuckDB's version
with (
    fakesnow.patch(db_path=os.environ["FAKESNOW_DB_PATH"]),
    patch.object(SnowflakeDialect, "_get_server_version_info", return_value=(9, 0, 0)),
):
    runpy.run_module("hutch_bunny.cli", run_name="__main__", alter_sys=True)
