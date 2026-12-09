"""PostgreSQL connections (normal + logical replication) and LSN helpers."""
import psycopg2
from psycopg2.extras import LogicalReplicationConnection

from src.settings import Settings


def _kwargs(s: Settings) -> dict:
    return dict(
        host=s.pg_host, port=s.pg_port, dbname=s.pg_db, user=s.pg_user,
        password=s.pg_password, sslmode=s.pg_sslmode, connect_timeout=15,
        application_name="bq_cdc",
        keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=5,
    )


def connect_regular(s: Settings, autocommit: bool = True):
    conn = psycopg2.connect(**_kwargs(s))
    conn.autocommit = autocommit
    return conn


def connect_replication(s: Settings):
    return psycopg2.connect(**_kwargs(s), connection_factory=LogicalReplicationConnection)


def lsn_to_int(lsn: str) -> int:
    """'16/B374D848' -> integer, so LSNs can be compared and stored as INT64."""
    hi, lo = lsn.split("/")
    return (int(hi, 16) << 32) + int(lo, 16)


def int_to_lsn(value: int) -> str:
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"
