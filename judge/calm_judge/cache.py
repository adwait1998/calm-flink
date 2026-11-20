"""SQLite verdict cache and per-run accounting (one file, e.g. /data/judge-cache.sqlite).

Key = SHA-256 over the model id, prompt version and the exact rendered prompt. The prompt is a
deterministic rendering of the request (values at six significant digits), so equal inputs
give equal keys, and replaying a stream makes no new LLM calls. The run id is not part of the
key: a second run over the same data is all cache hits.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from pathlib import Path

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS verdicts (
  key TEXT PRIMARY KEY, created_at REAL, model TEXT, prompt_version TEXT,
  decision TEXT, confidence REAL, reasoning TEXT, parse_failed INTEGER, refused INTEGER,
  input_tokens INTEGER, output_tokens INTEGER, usd REAL, prompt TEXT, raw_answer TEXT);
CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY, requests INTEGER DEFAULT 0, cache_hits INTEGER DEFAULT 0,
  llm_calls INTEGER DEFAULT 0, input_tokens INTEGER DEFAULT 0, output_tokens INTEGER DEFAULT 0,
  usd REAL DEFAULT 0, parse_failures INTEGER DEFAULT 0, budget_exhausted INTEGER DEFAULT 0,
  failures INTEGER DEFAULT 0, updated_at REAL);
"""
RUN_COUNTERS = ("requests", "cache_hits", "llm_calls", "input_tokens", "output_tokens", "usd",
                "parse_failures", "budget_exhausted", "failures")


def cache_key(model: str, prompt_version: str, system: str, user: str) -> str:
    h = hashlib.sha256()
    h.update(json.dumps([model, prompt_version, system, user], ensure_ascii=False).encode("utf-8"))
    return h.hexdigest()


class Store:
    def __init__(self, path: str | Path):
        if str(path) != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._lock = threading.Lock()
        with self._lock:
            if str(path) != ":memory:":
                self._db.execute("PRAGMA journal_mode=WAL")
            self._db.executescript(SCHEMA_SQL)

    def get(self, key: str) -> dict | None:
        with self._lock:
            row = self._db.execute(
                "SELECT decision, confidence, reasoning, parse_failed, refused, model, prompt_version "
                "FROM verdicts WHERE key=?",
                (key,)).fetchone()
        if row is None:
            return None
        return {"decision": row[0], "confidence": row[1], "reasoning": row[2], "parse_failed": bool(row[3]),
                "refused": bool(row[4]), "model": row[5], "prompt_version": row[6]}

    def put(self, key: str, v: dict, prompt: str, raw_answer: str | None) -> None:
        with self._lock:
            self._db.execute(
                "INSERT OR REPLACE INTO verdicts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (key, time.time(), v["model"], v["prompt_version"], v["decision"], v["confidence"],
                 v["reasoning"], int(v["parse_failed"]), int(v.get("refused", False)), v["input_tokens"],
                 v["output_tokens"], v["usd"], prompt, raw_answer))

    def add_to_run(self, run_id: str, **inc) -> None:
        cols = [c for c in inc if c in RUN_COUNTERS]
        if not cols:
            return
        sets = ", ".join(f"{c} = {c} + ?" for c in cols)
        with self._lock:
            self._db.execute("INSERT OR IGNORE INTO runs (run_id, updated_at) VALUES (?, ?)", (run_id, time.time()))
            self._db.execute(f"UPDATE runs SET {sets}, updated_at = ? WHERE run_id = ?",
                             [inc[c] for c in cols] + [time.time(), run_id])

    def run(self, run_id: str) -> dict:
        with self._lock:
            row = self._db.execute(f"SELECT {', '.join(RUN_COUNTERS)} FROM runs WHERE run_id=?", (run_id,)).fetchone()
        out = {"run_id": run_id, **{c: 0 for c in RUN_COUNTERS}}
        if row:
            out.update(dict(zip(RUN_COUNTERS, row)))
        return out

    def verdict_count(self) -> int:
        with self._lock:
            return self._db.execute("SELECT COUNT(*) FROM verdicts").fetchone()[0]
