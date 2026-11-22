"""The worker's own record of what it trained (plan §7.2: idempotent on batch_id). SQLite next to
the model files. One row per model version; one row per training attempt, so a retrain after a
crash is visible."""
from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS versions (
  run_id TEXT NOT NULL, series_id TEXT NOT NULL, seq INTEGER NOT NULL, model_version TEXT NOT NULL,
  batch_id TEXT NOT NULL UNIQUE, uri TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
  published INTEGER NOT NULL DEFAULT 0, record TEXT NOT NULL,
  PRIMARY KEY (run_id, series_id, seq));
CREATE TABLE IF NOT EXISTS attempts (
  id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id TEXT NOT NULL, started_at_ms INTEGER NOT NULL,
  finished_at_ms INTEGER, outcome TEXT, error TEXT);
CREATE TABLE IF NOT EXISTS failed (batch_id TEXT PRIMARY KEY, error TEXT, at_ms INTEGER);
"""


def _now_ms() -> int:
    return int(time.time() * 1000)


class Registry:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(self.path), isolation_level=None, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)

    def close(self) -> None:
        self.db.close()

    @staticmethod
    def _rec(row) -> dict:
        rec = json.loads(row[0])
        rec["published"] = bool(row[1])
        return rec

    def done(self, batch_id: str) -> dict | None:
        row = self.db.execute("SELECT record, published FROM versions WHERE batch_id=?", (batch_id,)).fetchone()
        return None if row is None else self._rec(row)

    def failed(self, batch_id: str) -> bool:
        return self.db.execute("SELECT 1 FROM failed WHERE batch_id=?", (batch_id,)).fetchone() is not None

    def latest(self, run_id: str, series_id: str) -> dict | None:
        row = self.db.execute("SELECT record, published FROM versions WHERE run_id=? AND series_id=? "
                              "ORDER BY seq DESC LIMIT 1", (run_id, series_id)).fetchone()
        return None if row is None else self._rec(row)

    def record(self, rec: dict) -> None:
        body = {k: v for k, v in rec.items() if k != "published"}
        self.db.execute("INSERT INTO versions (run_id, series_id, seq, model_version, batch_id, uri, "
                        "created_at_ms, record) VALUES (?,?,?,?,?,?,?,?)",
                        (rec["run_id"], rec["series_id"], rec["seq"], rec["model_version"], rec["batch_id"],
                         rec["uri"], rec["created_at_ms"], json.dumps(body)))

    def mark_published(self, batch_id: str) -> None:
        self.db.execute("UPDATE versions SET published=1 WHERE batch_id=?", (batch_id,))

    def unpublished(self) -> list[dict]:
        rows = self.db.execute("SELECT record, published FROM versions WHERE published=0 ORDER BY created_at_ms")
        return [self._rec(r) for r in rows]

    def versions(self, run_id: str | None = None) -> list[dict]:
        q, args = "SELECT record, published FROM versions", ()
        if run_id is not None:
            q, args = q + " WHERE run_id=?", (run_id,)
        return [self._rec(r) for r in self.db.execute(q + " ORDER BY run_id, series_id, seq", args)]

    def uris(self) -> set[str]:
        return {r[0] for r in self.db.execute("SELECT uri FROM versions")}

    def start_attempt(self, batch_id: str) -> int:
        cur = self.db.execute("INSERT INTO attempts (batch_id, started_at_ms) VALUES (?,?)", (batch_id, _now_ms()))
        return int(cur.lastrowid)

    def finish_attempt(self, attempt_id: int, outcome: str, error: str | None = None) -> None:
        self.db.execute("UPDATE attempts SET finished_at_ms=?, outcome=?, error=? WHERE id=?",
                        (_now_ms(), outcome, error, attempt_id))

    def attempts(self, batch_id: str) -> list[dict]:
        rows = self.db.execute("SELECT id, started_at_ms, finished_at_ms, outcome, error FROM attempts "
                               "WHERE batch_id=? ORDER BY id", (batch_id,))
        return [dict(zip(("id", "started_at_ms", "finished_at_ms", "outcome", "error"), r)) for r in rows]

    def mark_failed(self, batch_id: str, error: str) -> None:
        self.db.execute("INSERT OR REPLACE INTO failed VALUES (?,?,?)", (batch_id, error, _now_ms()))
