"""SQLite cache shared by stdio sessions, including data stored by 0.1."""

import os
import pickle
import sqlite3
import threading
import time
from pathlib import Path

METADATA = ("databases", "tables", "schema")


def state_dir() -> Path:
    if path := os.getenv("CSMAR_MCP_STATE_DIR"):
        return Path(path).expanduser()
    root = os.getenv("LOCALAPPDATA" if os.name == "nt" else "XDG_CACHE_HOME")
    return (Path(root) if root else Path.home() / ".cache") / "csmar-mcp"


class Cache:
    def __init__(self, folder: Path, metadata_days: int = 30):
        folder.mkdir(parents=True, exist_ok=True)
        self.metadata_days = metadata_days
        self.lock = threading.Lock()
        self.db = sqlite3.connect(folder / "state.sqlite3", check_same_thread=False)
        self.db.executescript("""
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS cache_entries (
                namespace TEXT, cache_key TEXT, created_at REAL, payload BLOB,
                PRIMARY KEY(namespace, cache_key)
            );
            CREATE TABLE IF NOT EXISTS rate_limit_cooldowns (
                cache_key TEXT PRIMARY KEY, expires_at REAL
            );
        """)

    def _cutoff(self, namespace):
        days = self.metadata_days if namespace in METADATA else 3
        return time.time() - days * 86400

    def get(self, namespace, key):
        with self.lock:
            row = self.db.execute(
                "SELECT payload FROM cache_entries WHERE namespace=? AND cache_key=? AND created_at>?",
                (namespace, key, self._cutoff(namespace)),
            ).fetchone()
        return pickle.loads(row[0]) if row else None

    def items(self, namespace):
        with self.lock:
            rows = self.db.execute(
                "SELECT cache_key, payload FROM cache_entries WHERE namespace=? AND created_at>? ORDER BY cache_key",
                (namespace, self._cutoff(namespace)),
            ).fetchall()
        for key, blob in rows:
            yield key, pickle.loads(blob)

    def put(self, namespace, key, value):
        with self.lock, self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO cache_entries VALUES (?,?,?,?)",
                (namespace, key, time.time(), pickle.dumps(value)),
            )

    def clear(self, namespace, key=None):
        with self.lock, self.db:
            return self.db.execute(
                "DELETE FROM cache_entries WHERE namespace=? AND (? IS NULL OR cache_key=?)",
                (namespace, key, key),
            ).rowcount

    def cooldown(self, key, seconds):
        with self.lock, self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO rate_limit_cooldowns VALUES (?,?)",
                (key, time.time() + seconds),
            )

    def remaining(self, key):
        with self.lock:
            row = self.db.execute(
                "SELECT expires_at FROM rate_limit_cooldowns WHERE cache_key=?", (key,)
            ).fetchone()
        return max(0, int(row[0] - time.time())) if row else 0
