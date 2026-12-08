"""Shared ingestion pipeline for every sampling path.

The standalone sampler (``python -m clockwatch.sampler``), the web process's
periodic sampler thread and the page's "立即采样" button all reach
:func:`ingest_sample` (the button calls ``Sampler.run_once``, which is a thin
adapter over it).

One call is one SQLite write transaction (``BEGIN IMMEDIATE``):

1. read the baseline row that is effective *at ingestion time*;
2. apply the late-arrival guard for the same ``boot_id``;
3. insert the sample;
4. evaluate it against that exact baseline;
5. insert the evaluation, recording the two samples actually compared;
6. upsert the baseline when the decision requires it.

Because all six steps commit together under the database write lock, two
interleaving samplers (threads in one web process or separate containers
sharing the SQLite file) can never record an evaluation against a baseline
different from the one the math used, and a process killed mid-ingest leaves
the last complete commit as the visible state.

Late-old rule
-------------
A sample is ordered by the instant its first ``CLOCK_BOOTTIME`` read happened
(``t1_ns``), not by its insertion id.  Within one ``boot_id``, if any sample
that started reading later is already committed in ``samples``, the arriving
sample is a late old reading and is discarded -- even when that later sample
itself returned "insufficient evidence" and did not move the baseline.  A new
``boot_id`` is never discarded here; :func:`clockwatch.monitor.evaluate`
rebuilds the baseline for it.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Optional

from .monitor import Sample, evaluate
from .store import Store, _baseline_row_to_sample, _now

#: Outcome kind for a sample rejected by the late-arrival guard.
KIND_DISCARDED = "discarded"

#: Process-local serialization for callers in the same interpreter.  Cross
#: process/container serialization is done by BEGIN IMMEDIATE in SQLite.
_INGEST_LOCK = threading.RLock()


@dataclass
class IngestResult:
    """Everything a caller (CLI log, HTTP JSON, page notice) needs."""

    kind: str
    message: str
    sample: Sample
    threshold_ns: int
    sample_id: Optional[int] = None
    discarded: bool = False
    discard_id: Optional[int] = None
    discard_reason: Optional[str] = None
    superseded_by_sample_id: Optional[int] = None
    evaluation_id: Optional[int] = None
    #: ``samples.id`` of the baseline sample the decision actually compared.
    baseline_sample_id: Optional[int] = None
    #: The baseline Sample object used for the decision (None on first sample).
    baseline: Optional[Sample] = None
    baseline_changed: bool = False
    new_baseline_sample_id: Optional[int] = None
    direction: Optional[str] = None
    change_lo_ns: Optional[int] = None
    change_hi_ns: Optional[int] = None
    reset_reason: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "message": self.message,
            "sample_id": self.sample_id,
            "discarded": self.discarded,
            "discard_reason": self.discard_reason,
            "discard_id": self.discard_id,
            "superseded_by_sample_id": self.superseded_by_sample_id,
            "evaluation_id": self.evaluation_id,
            "baseline_sample_id": self.baseline_sample_id,
            "baseline_changed": self.baseline_changed,
            "new_baseline_sample_id": self.new_baseline_sample_id,
            "direction": self.direction,
            "change_lo_ns": self.change_lo_ns,
            "change_hi_ns": self.change_hi_ns,
            "threshold_ns": self.threshold_ns,
            "reset_reason": self.reset_reason,
        }


def ingest_sample(
    store: Store, sample: Sample, threshold_ns: int
) -> IngestResult:
    """Persist and evaluate one sample through the shared atomic flow."""
    if threshold_ns <= 0:
        raise ValueError("threshold must be positive")

    with _INGEST_LOCK:
        with store.transaction() as conn:
            return _ingest_tx(conn, sample, threshold_ns)


def _ingest_tx(conn: Any, sample: Sample, threshold_ns: int) -> IngestResult:
    now = _now()

    # The baseline effective at the moment this ingestion acquires the write
    # lock.  This single row is what the decision is computed against and what
    # the evaluation record links to.
    brow = conn.execute("SELECT * FROM baseline WHERE id = 1").fetchone()
    baseline = _baseline_row_to_sample(brow) if brow is not None else None
    baseline_sample_id = brow["sample_id"] if brow is not None else None

    # Late-arrival guard, scoped to the same boot epoch.  "Later start" means
    # a larger t1_ns (the first CLOCK_BOOTTIME bracket read).  We look at all
    # committed samples, not just the current baseline, so the rule also
    # fires when the newer sample was inconclusive and kept the old baseline.
    newer = conn.execute(
        "SELECT id, t1_ns FROM samples "
        "WHERE boot_id = ? AND t1_ns > ? "
        "ORDER BY t1_ns DESC, id DESC LIMIT 1",
        (sample.boot_id, sample.t1_ns),
    ).fetchone()
    if newer is not None:
        superseded_id = int(newer["id"])
        reason = (
            f"迟到的旧样本已舍弃：本样本属于 boot_id {sample.boot_id}，"
            f"开始读钟 t1={sample.t1_ns} ns；同一 boot_id 下较晚开始读钟的"
            f"样本 #{superseded_id}（t1={int(newer['t1_ns'])} ns）已完整入库。"
            "按读钟先后顺序，本样本不再参与偏移判定，也不更新基线"
            "（即使取代它的较新样本当时证据不足）。"
        )
        dcur = conn.execute(
            "INSERT INTO discards "
            "(boot_id, t1_ns, wall_ns, t2_ns, source, reason, "
            " superseded_by_sample_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
            (sample.boot_id, sample.t1_ns, sample.wall_ns, sample.t2_ns,
             sample.source, reason, superseded_id, now),
        )
        discard_id = int(dcur.fetchone()["id"])
        return IngestResult(
            kind=KIND_DISCARDED,
            message=reason,
            sample=sample,
            threshold_ns=threshold_ns,
            discarded=True,
            discard_id=discard_id,
            discard_reason=reason,
            superseded_by_sample_id=superseded_id,
            baseline_sample_id=baseline_sample_id,
            baseline=baseline,
        )

    # Commit unit step 1: the sample itself.
    scur = conn.execute(
        "INSERT INTO samples (boot_id, t1_ns, wall_ns, t2_ns, source, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?) RETURNING id",
        (sample.boot_id, sample.t1_ns, sample.wall_ns, sample.t2_ns,
         sample.source, now),
    )
    sample_id = int(scur.fetchone()["id"])

    # Step 2: the decision against the baseline read inside this transaction.
    decision = evaluate(sample, baseline, threshold_ns)

    # Step 3: the evaluation row links the two samples actually compared.
    ecur = conn.execute(
        "INSERT INTO evaluations "
        "(sample_id, baseline_id, kind, direction, change_lo_ns, "
        " change_hi_ns, threshold_ns, message, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
        (sample_id, baseline_sample_id, decision.kind, decision.direction,
         decision.change_lo_ns, decision.change_hi_ns,
         decision.threshold_ns, decision.message, now),
    )
    evaluation_id = int(ecur.fetchone()["id"])

    # Step 4: the baseline update the decision calls for, in the same commit.
    baseline_changed = False
    new_baseline_sample_id: Optional[int] = None
    if decision.new_baseline is not None:
        conn.execute(
            "INSERT INTO baseline "
            "(id, sample_id, boot_id, t1_ns, wall_ns, t2_ns, source, "
            " set_at, reset_reason) "
            "VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(id) DO UPDATE SET "
            "sample_id = excluded.sample_id, boot_id = excluded.boot_id, "
            "t1_ns = excluded.t1_ns, wall_ns = excluded.wall_ns, "
            "t2_ns = excluded.t2_ns, source = excluded.source, "
            "set_at = excluded.set_at, reset_reason = excluded.reset_reason",
            (sample_id, sample.boot_id, sample.t1_ns, sample.wall_ns,
             sample.t2_ns, sample.source, now, decision.reset_reason),
        )
        baseline_changed = True
        new_baseline_sample_id = sample_id

    return IngestResult(
        kind=decision.kind,
        message=decision.message,
        sample=sample,
        threshold_ns=threshold_ns,
        sample_id=sample_id,
        evaluation_id=evaluation_id,
        baseline_sample_id=baseline_sample_id,
        baseline=baseline,
        baseline_changed=baseline_changed,
        new_baseline_sample_id=new_baseline_sample_id,
        direction=decision.direction,
        change_lo_ns=decision.change_lo_ns,
        change_hi_ns=decision.change_hi_ns,
        reset_reason=decision.reset_reason,
    )
