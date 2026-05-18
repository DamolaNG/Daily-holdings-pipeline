"""Snowflake connection helper.

Key-pair auth, not passwords — the loader runs as a service account
and we don't want a long-lived password in env. Connection is cached
per-process; workers are long-running.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import snowflake.connector
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization


def _load_private_key() -> bytes:
    p = Path(os.path.expanduser(os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"]))
    with p.open("rb") as fh:
        pkey = serialization.load_pem_private_key(
            fh.read(),
            password=None,
            backend=default_backend(),
        )
    return pkey.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


@lru_cache(maxsize=1)
def connect() -> snowflake.connector.SnowflakeConnection:
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        private_key=_load_private_key(),
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
        client_session_keep_alive=True,
    )
