"""Owned DELETE/FULL SQLite with process locking and short transactions."""

import fcntl
import json
import os
import re
import sqlite3
import stat
import threading
from contextlib import closing, contextmanager
from pathlib import Path

from .models import CAPACITY, SagaError

SCHEMA = """
CREATE TABLE metadata(role TEXT NOT NULL, available INTEGER NOT NULL);
CREATE TABLE operations(step_id TEXT PRIMARY KEY, request TEXT NOT NULL, receipt TEXT NOT NULL);
CREATE TABLE reservations(saga_id TEXT PRIMARY KEY, quantity INTEGER NOT NULL,
 active INTEGER NOT NULL);
CREATE TABLE sagas(saga_id TEXT PRIMARY KEY, request_key TEXT UNIQUE NOT NULL, body TEXT NOT NULL);
"""
TABLES = {"metadata", "operations", "reservations", "sagas"}
APP_ID = 100088


def safe_path(path):
    path = Path(path).absolute()
    root = Path.cwd().resolve()
    if path.resolve() != path or not path.is_relative_to(root) or not path.parent.is_dir():
        raise SagaError("unsafe_path", 422)
    if path.exists():
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > 16_000_000:
            raise SagaError("unsafe_path", 422)
    return path


class Database:
    def __init__(self, path, role, *, initialize=False):
        if role not in (*CAPACITY, "orchestrator"):
            raise SagaError("unknown_role", 422)
        self.path, self.role = safe_path(path), role
        self._mutex = threading.RLock()
        self._lock = None
        self._initializing = initialize
        self._identity = None
        try:
            for suffix in ("-journal", "-wal", "-shm"):
                sidecar = safe_path(str(self.path) + suffix)
                if initialize and sidecar.exists():
                    raise SagaError("initialization_requires_unused_path", 409)
            lock = safe_path(str(self.path) + ".lock")
            if initialize:
                if self.path.exists() or lock.exists():
                    raise SagaError("initialization_requires_unused_path", 409)
            elif not self.path.exists() or self.path.stat().st_size == 0 or not lock.exists():
                raise SagaError("missing_or_empty_database", 503)
            flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
            self._lock = os.open(lock, flags | (os.O_CREAT | os.O_EXCL if initialize else 0), 0o600)
            if not stat.S_ISREG(os.fstat(self._lock).st_mode) or os.fstat(self._lock).st_nlink != 1:
                raise SagaError("unsafe_path", 422)
            fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if initialize:
                descriptor = os.open(
                    self.path, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
                )
                os.close(descriptor)
            info = self.path.stat()
            self._identity = (info.st_dev, info.st_ino)
            marker = {
                "schema_version": 1,
                "role": role,
                "device": info.st_dev,
                "inode": info.st_ino,
            }
            if not initialize:
                os.lseek(self._lock, 0, os.SEEK_SET)
                raw = os.read(self._lock, 513)
                try:
                    previous = json.loads(raw)
                    if isinstance(previous, dict) and previous.get("role") != role:
                        raise SagaError("role_mismatch", 503)
                    if len(raw) > 512 or previous != marker:
                        raise ValueError("database owner marker mismatch")
                except (ValueError, UnicodeError) as error:
                    raise SagaError("database_identity_changed", 503) from error
            with closing(self.connect()) as connection:
                tables = {
                    row[0]
                    for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                application = connection.execute("PRAGMA application_id").fetchone()[0]
                if initialize and not tables and application == 0:
                    connection.execute("PRAGMA journal_mode=DELETE")
                    connection.executescript("BEGIN IMMEDIATE;" + SCHEMA)
                    connection.execute(
                        "INSERT INTO metadata VALUES (?,?)", (role, CAPACITY.get(role, 0))
                    )
                    connection.execute(f"PRAGMA application_id={APP_ID}")
                    connection.execute("PRAGMA user_version=1")
                    connection.commit()
                elif (
                    tables != TABLES
                    or application != APP_ID
                    or connection.execute("PRAGMA user_version").fetchone()[0] != 1
                    or connection.execute("PRAGMA journal_mode").fetchone()[0] != "delete"
                ):
                    raise SagaError("invalid_database", 503)
                expected = {
                    statement.strip().split("(", 1)[0].split()[-1]: re.sub(
                        r"\s+", " ", statement.strip()
                    )
                    for statement in SCHEMA.split(";")
                    if statement.strip()
                }
                actual = {
                    row["name"]: re.sub(r"\s+", " ", row["sql"].strip())
                    for row in connection.execute(
                        "SELECT name,sql FROM sqlite_master WHERE type='table'"
                    )
                }
                if actual != expected:
                    raise SagaError("invalid_database_schema", 503)
                metadata = list(connection.execute("SELECT * FROM metadata"))
                if len(metadata) != 1 or metadata[0]["role"] != role:
                    raise SagaError("role_mismatch", 503)
                if connection.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise SagaError("corrupt_database", 503)
                if connection.execute(
                    "SELECT count(*) FROM sqlite_master WHERE type IN ('trigger','view')"
                ).fetchone()[0]:
                    raise SagaError("invalid_database", 503)
            self._initializing = False
            if initialize:
                raw = json.dumps(marker, sort_keys=True).encode()
                os.lseek(self._lock, 0, os.SEEK_SET)
                if os.write(self._lock, raw) != len(raw):
                    raise SagaError("initialization_failed", 503)
                os.fsync(self._lock)
                directory = os.open(self.path.parent, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
        except (OSError, sqlite3.Error, SagaError) as error:
            self.close()
            if isinstance(error, SagaError):
                raise
            raise SagaError("database_unavailable", 503) from error

    def connect(self):
        for suffix in ("", "-journal", "-wal", "-shm"):
            safe_path(str(self.path) + suffix)
        if not self.path.exists():
            raise SagaError("missing_or_empty_database", 503)
        info = self.path.stat()
        if (info.st_dev, info.st_ino) != self._identity:
            raise SagaError("database_identity_changed", 503)
        if not self._initializing and info.st_size == 0:
            raise SagaError("missing_or_empty_database", 503)
        connection = None
        try:
            connection = sqlite3.connect(
                self.path.as_uri() + "?mode=rw", uri=True, isolation_level=None, timeout=0.05
            )
            after = self.path.stat()
            if (after.st_dev, after.st_ino) != self._identity:
                raise SagaError("database_identity_changed", 503)
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("PRAGMA max_page_count=3900")
            return connection
        except (OSError, sqlite3.Error, SagaError) as error:
            if connection is not None:
                connection.close()
            if isinstance(error, SagaError):
                raise
            raise SagaError("database_unavailable", 503) from error

    @contextmanager
    def transaction(self, write=False):
        with self._mutex:
            if self._lock is None:
                raise SagaError("database_closed", 503)
            with closing(self.connect()) as connection:
                try:
                    connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                    yield connection
                    connection.commit()
                except sqlite3.Error as error:
                    connection.rollback()
                    raise SagaError("database_unavailable", 503) from error
                except BaseException:
                    connection.rollback()
                    raise

    def close(self):
        if self._lock is not None:
            os.close(self._lock)
            self._lock = None
