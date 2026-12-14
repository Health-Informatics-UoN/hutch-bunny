import shutil
from pathlib import Path
from typing import Iterator

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from tests.conftest import FAKESNOW_DATABASE, FAKESNOW_SCHEMA, USE_FAKESNOW

KEY_PASSPHRASE = "fake_passphrase"


@pytest.fixture(scope="session", autouse=True)
def fakesnow_cli_environment(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[None]:
    """
    With TEST_USE_FAKESNOW=true, point the CLI subprocesses at Snowflake on fakesnow.
    They inherit this process's environment, so the Snowflake settings are set here.
    """
    if not USE_FAKESNOW:
        yield
        return

    # The CLI gets its own copy, so it never shares a database file with this process
    source_path: Path = request.getfixturevalue("fakesnow_db_path")
    db_path = tmp_path_factory.mktemp("fakesnow_cli") / "db"
    shutil.copytree(source_path, db_path)

    # The Snowflake client always uses key pair authentication when created from settings.
    # fakesnow ignores credentials, but the client still loads and decrypts the key.
    key_path = tmp_path_factory.mktemp("fakesnow_key") / "private_key.p8"
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    key_path.write_bytes(
        key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.BestAvailableEncryption(KEY_PASSPHRASE.encode()),
        )
    )

    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("FAKESNOW_DB_PATH", str(db_path))
        mp.setenv("DATASOURCE_USE_SNOWFLAKE", "true")
        mp.setenv("DATASOURCE_DB_DRIVERNAME", "snowflake-connector-python")
        mp.setenv("DATASOURCE_DB_ACCOUNT", "fake_account")
        mp.setenv("DATASOURCE_DB_USERNAME", "fake_user")
        mp.setenv("DATASOURCE_DB_DATABASE", FAKESNOW_DATABASE)
        mp.setenv("DATASOURCE_DB_SCHEMA", FAKESNOW_SCHEMA)
        mp.setenv("DATASOURCE_DB_SNOWFLAKE_WAREHOUSE", "fake_warehouse")
        mp.setenv("DATASOURCE_DB_SNOWFLAKE_ROLE", "fake_role")
        mp.setenv("DATASOURCE_PRIVATE_KEY_PATH", str(key_path))
        mp.setenv("DATASOURCE_PRIVATE_KEY_PASSPHRASE", KEY_PASSPHRASE)
        # The distribution cache key ignores the database, so a cached DuckDB result
        # could otherwise stand in for the Snowflake one
        mp.setenv("CACHE_ENABLED", "false")
        yield
