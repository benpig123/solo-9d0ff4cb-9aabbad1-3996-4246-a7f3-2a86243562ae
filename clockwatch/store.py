"""SQLite persistence for samples, baseline and evaluation history.

The baseline row is kept across monitor process restarts.  It is replaced
only when an evaluation is conclusive (normal/anomaly) or when the host
has rebooted (re-established).  Inconclusive evaluations leave it intact.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import List, Optional

from .monitor import Decision, Sample

SCHEMA = """
CREATE TABLE IF NOT EXISTS baseline (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    sample_id    INTEGER,
    boot_id      TEXT    NOT NULL,
    t1_ns        INTEGER NOT NULL,
    wall_ns      INTEGER NOT NULL,
    t2_ns        INTEGER NOT NULL,
    source       TEXT    NOT NULL,
    set_at       TEXT    NOT NULL,
    reset_reason TEXT
);

CREATE TABLE IF NOT EXISTS samples (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    boot_id    TEXT    NOT NULL,
    t1_ns      INTEGER NOT NULL,
    wall_ns    INTEGER NOT NULL,
    t2_ns      INTEGER NOT NULL,
    source     TEXT    NOT NULL,
    created_at TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS evaluations (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    sample_id    INTEGER NOT NULL REFERENCES samples(id),
    baseline_id  INTEGER REFERENCES samples(id),
    kind         TEXT    NOT NULL,
    direction    TEXT,
    change_lo_ns INTEGER,
    change_hi_ns INTEGER,
    threshold_ns INTEGER NOT NULL,
    message      TEXT    NOT NULL,
    created_at   TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_samples_created ON samples(created_at);
CREATE INDEX IF NOT EXISTS idx_evaluations_created ON evaluations(created_at);
"""

_lock = threading.Lock()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Store:
    def __init__(self, path: str):
        self.path = path
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(SCHEMA)

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            yield conn
            conn.commit()
        finally:
            conn.close()

    # -- samples ---------------------------------------------------------
    def add_sample(self, sample: Sample, created_at: Optional[str] = None) -> int:
        created_at = created_at or _now()
        with _lock, self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO samples (boot_id,t1_ns,wall_ns,t2_ns,source,created_at)"
                " VALUES (?,?,?,?,?,?) RETURNING id",
                (sample.boot_id, sample.t1_ns, sample.wall_ns, sample.t2_ns,
                 sample.source, created_at),
            )
            return int(cur.fetchone()["id"])

    def get_sample(self, sample_id: int) -> Optional[Sample]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM samples WHERE id=?", (sample_id,)).fetchone()
        return _row_to_sample(row) if row else None

    def recent_samples(self, limit: int = 50) -> List[Sample]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM samples ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [_row_to_sample(r) for r in rows]

    # -- baseline --------------------------------------------------------
    def get_baseline_sample_id(self) -> Optional[int]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT sample_id FROM baseline WHERE id=1").fetchone()
        return row["sample_id"] if row else None

    def get_baseline(self) -> Optional[Sample]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM baseline WHERE id=1").fetchone()
        if not row:
            return None
        return Sample(
            boot_id=row["boot_id"], t1_ns=row["t1_ns"], wall_ns=row["wall_ns"],
            t2_ns=row["t2_ns"], source=row["source"],
        )

    def set_baseline(self, sample: Sample, reset_reason: Optional[str] = None,
                     sample_id: Optional[int] = None) -> None:
        with _lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO baseline"
                " (id,sample_id,boot_id,t1_ns,wall_ns,t2_ns,source,set_at,reset_reason)"
                " VALUES (1,?,?,?,?,?,?,?,?)"
                " ON CONFLICT(id) DO UPDATE SET"
                " sample_id=excluded.sample_id,"
                " boot_id=excluded.boot_id, t1_ns=excluded.t1_ns,"
                " wall_ns=excluded.wall_ns, t2_ns=excluded.t2_ns,"
                " source=excluded.source, set_at=excluded.set_at,"
                " reset_reason=excluded.reset_reason",
                (sample_id, sample.boot_id, sample.t1_ns, sample.wall_ns,
                 sample.t2_ns, sample.source, _now(), reset_reason),
            )

    # -- evaluations -----------------------------------------------------
    def add_evaluation(
        self, decision: Decision, sample_id: int, baseline_sample_id: Optional[int]
    ) -> int:
        with _lock, self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO evaluations"
                " (sample_id,baseline_id,kind,direction,change_lo_ns,change_hi_ns,"
                "  threshold_ns,message,created_at)"
                " VALUES (?,?,?,?,?,?,?,?,?) RETURNING id",
                (sample_id, baseline_sample_id, decision.kind, decision.direction,
                 decision.change_lo_ns, decision.change_hi_ns, decision.threshold_ns,
                 decision.message, _now()),
            )
            return int(cur.fetchone()["id"])

    def recent_evaluations(self, limit: int = 30) -> List[dict]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM evaluations ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        return [dict(r) for r in rows]


def _row_to_sample(row: sqlite3.Row) -> Sample:
    return Sample(
        id=row["id"], boot_id=row["boot_id"], t1_ns=row["t1_ns"],
        wall_ns=row["wall_ns"], t2_ns=row["t2_ns"],
        source=row["source"], created_at=row["created_at"],
    )
