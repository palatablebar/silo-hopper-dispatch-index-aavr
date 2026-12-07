"""SQLite WAL storage engine with BEGIN IMMEDIATE transactional helpers."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS epoch_pointer (
    pointer_name TEXT PRIMARY KEY,
    active_epoch_id INTEGER NOT NULL,
    previous_epoch_id INTEGER NOT NULL,
    version_seq INTEGER NOT NULL,
    config_hash TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS epochs (
    epoch_id INTEGER PRIMARY KEY,
    parent_epoch_id INTEGER NOT NULL,
    status TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    upstream_digest TEXT NOT NULL,
    doc_count INTEGER NOT NULL,
    note TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ledger_vouchers (
    voucher_id TEXT PRIMARY KEY,
    voucher_type TEXT NOT NULL,
    epoch_id INTEGER NOT NULL,
    from_epoch_id INTEGER NOT NULL,
    config_hash TEXT NOT NULL,
    version_seq INTEGER NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS config_invalidations (
    invalidation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    old_config_hash TEXT NOT NULL,
    new_config_hash TEXT NOT NULL,
    epoch_id INTEGER NOT NULL,
    affected_modules TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


class WalStorageEngine:
    """Manages SQLite connections in WAL mode with immediate-lock transactions."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self.bootstrap()

    @property
    def db_path(self) -> Path:
        """Return configured SQLite database file path."""
        return self._db_path

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured with WAL mode and busy timeout."""
        conn = sqlite3.connect(str(self._db_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def bootstrap(self) -> None:
        """Create schema tables if missing."""
        conn = self.connect()
        try:
            conn.executescript(SCHEMA_SQL)
        finally:
            conn.close()

    @contextmanager
    def immediate_tx(self) -> Iterator[sqlite3.Connection]:
        """Execute a block inside a SQLite BEGIN IMMEDIATE serialized write transaction."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def journal_mode(self) -> str:
        """Return active SQLite journal_mode pragma string."""
        conn = self.connect()
        try:
            row = conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else ""
        finally:
            conn.close()
