"""Core drift evaluation logic.

A sample brackets the wall-clock (CLOCK_REALTIME) read with two
CLOCK_BOOTTIME reads:

    t1  --(wall read W)-->  t2

Because boottime advances monotonically and is unaffected by wall-clock
steps, the offset ``W - boottime`` at the instant of the wall read is
bounded by ``[W - t2, W - t1]``.  The measurement uncertainty of a sample
is therefore ``t2 - t1`` (the time the read took).

An evaluation compares a current sample with a persisted baseline sample.
The *change* in offset lies in the interval

    [cur.lo - base.hi, cur.hi - base.lo]

Only if that whole interval is beyond ``+threshold`` (or ``-threshold``)
do we call it an anomaly.  If it straddles a threshold we cannot decide and
keep the previous baseline.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

CLOCK_BOOTTIME = getattr(time, "CLOCK_BOOTTIME", 7)


def read_boot_id() -> str:
    try:
        with open("/proc/sys/kernel/random/boot_id", "r", encoding="ascii") as fh:
            return fh.read().strip() or "unknown"
    except OSError:
        return "unknown"


def clock_gettime_ns(clock_id: int) -> int:
    return time.clock_gettime_ns(clock_id)


@dataclass(frozen=True)
class Sample:
    boot_id: str
    t1_ns: int          # CLOCK_BOOTTIME before the wall read
    wall_ns: int        # CLOCK_REALTIME
    t2_ns: int          # CLOCK_BOOTTIME after the wall read
    source: str = "live"  # live / replay_stall / replay_reboot / ...
    id: Optional[int] = None
    created_at: str = ""

    def __post_init__(self) -> None:
        if self.t1_ns < 0 or self.t2_ns < 0 or self.wall_ns <= 0:
            raise ValueError("clock readings must be non-negative and wall_ns > 0")
        if self.t2_ns < self.t1_ns:
            raise ValueError("CLOCK_BOOTTIME went backwards within a single read")

    @property
    def lo_ns(self) -> int:
        return self.wall_ns - self.t2_ns

    @property
    def hi_ns(self) -> int:
        return self.wall_ns - self.t1_ns

    @property
    def width_ns(self) -> int:
        return self.t2_ns - self.t1_ns

    @property
    def center_ns(self) -> int:
        return (self.lo_ns + self.hi_ns) // 2

    def wall_time_utc(self) -> str:
        return datetime.fromtimestamp(self.wall_ns / 1e9, tz=timezone.utc).isoformat()


def take_sample(source: str = "live") -> Sample:
    """Read boottime, wall clock, boottime -- in that order."""
    boot_id = read_boot_id()
    t1 = clock_gettime_ns(CLOCK_BOOTTIME)
    wall = clock_gettime_ns(time.CLOCK_REALTIME)
    t2 = clock_gettime_ns(CLOCK_BOOTTIME)
    return Sample(boot_id=boot_id, t1_ns=t1, wall_ns=wall, t2_ns=t2, source=source)


def make_sample(
    boot_id: str,
    t1_ns: int,
    t2_ns: int,
    center_offset_ns: int,
    source: str,
) -> Sample:
    """Build a synthetic sample whose offset interval is centred on
    ``center_offset_ns`` with width ``t2 - t1``."""
    if t2_ns < t1_ns:
        raise ValueError("t2 must not precede t1")
    wall = t1_ns + center_offset_ns + (t2_ns - t1_ns) // 2
    return Sample(
        boot_id=boot_id, t1_ns=t1_ns, wall_ns=wall, t2_ns=t2_ns, source=source
    )


# ---- decision ----------------------------------------------------------

KIND_NORMAL = "normal"
KIND_ANOMALY = "anomaly"
KIND_INSUFFICIENT = "insufficient"
KIND_REESTABLISHED = "baseline_reestablished"

DIR_FORWARD = "forward"    # wall clock gained time relative to baseline
DIR_BACKWARD = "backward"  # wall clock lost time relative to baseline


@dataclass
class Decision:
    kind: str
    current: Sample
    baseline: Optional[Sample]
    threshold_ns: int
    direction: Optional[str] = None
    change_lo_ns: Optional[int] = None
    change_hi_ns: Optional[int] = None
    message: str = ""
    new_baseline: Optional[Sample] = None
    reset_reason: Optional[str] = None

    @property
    def decided(self) -> bool:
        return self.kind != KIND_INSUFFICIENT


def _ns_to_ms(value: int) -> float:
    return round(value / 1e6, 3)


def boot_changed(base: Sample, cur: Sample) -> bool:
    return cur.boot_id != base.boot_id or cur.t1_ns < base.t1_ns


def evaluate(cur: Sample, base: Optional[Sample], threshold_ns: int) -> Decision:
    """Classify ``cur`` against the baseline ``base``.

    - no baseline            -> establish it (clear decision)
    - host boot changed      -> re-establish it (the old boottime epoch is gone)
    - whole change > +T      -> anomaly forward  (new baseline)
    - whole change < -T      -> anomaly backward (new baseline)
    - whole change in [-T,T] -> normal           (new baseline)
    - anything straddling    -> insufficient     (keep old baseline)
    """
    if threshold_ns <= 0:
        raise ValueError("threshold must be positive")

    if base is None:
        return Decision(
            kind=KIND_REESTABLISHED,
            current=cur,
            baseline=None,
            threshold_ns=threshold_ns,
            message="首次采样，建立基线。",
            new_baseline=cur,
            reset_reason="no_baseline",
        )

    if boot_changed(base, cur):
        why = (
            "宿主机 boot_id 已变化，CLOCK_BOOTTIME 重新计时"
            if cur.boot_id != base.boot_id
            else "CLOCK_BOOTTIME 小于基线中的读数，疑似宿主机已重启"
        )
        return Decision(
            kind=KIND_REESTABLISHED,
            current=cur,
            baseline=base,
            threshold_ns=threshold_ns,
            message=f"{why}；丢弃旧基线并重新建立。",
            new_baseline=cur,
            reset_reason="host_reboot",
        )

    change_lo = cur.lo_ns - base.hi_ns
    change_hi = cur.hi_ns - base.lo_ns

    if change_lo > threshold_ns:
        return Decision(
            kind=KIND_ANOMALY, direction=DIR_FORWARD,
            current=cur, baseline=base, threshold_ns=threshold_ns,
            change_lo_ns=change_lo, change_hi_ns=change_hi,
            message=(
                f"墙钟向前偏移，变化范围 {_ns_to_ms(change_lo)}..{_ns_to_ms(change_hi)} ms，"
                f"整体超出 +{_ns_to_ms(threshold_ns)} ms 门限。"
            ),
            new_baseline=cur,
        )
    if change_hi < -threshold_ns:
        return Decision(
            kind=KIND_ANOMALY, direction=DIR_BACKWARD,
            current=cur, baseline=base, threshold_ns=threshold_ns,
            change_lo_ns=change_lo, change_hi_ns=change_hi,
            message=(
                f"墙钟向后偏移，变化范围 {_ns_to_ms(change_lo)}..{_ns_to_ms(change_hi)} ms，"
                f"整体超出 -{_ns_to_ms(threshold_ns)} ms 门限。"
            ),
            new_baseline=cur,
        )
    if -threshold_ns <= change_lo and change_hi <= threshold_ns:
        return Decision(
            kind=KIND_NORMAL,
            current=cur, baseline=base, threshold_ns=threshold_ns,
            change_lo_ns=change_lo, change_hi_ns=change_hi,
            message=(
                f"偏移变化范围 {_ns_to_ms(change_lo)}..{_ns_to_ms(change_hi)} ms，"
                f"明确处于 ±{_ns_to_ms(threshold_ns)} ms 门限内。"
            ),
            new_baseline=cur,
        )

    # The range overlaps a threshold (or is wide enough to span both), so we
    # cannot say whether it crossed.  Keep the previous baseline.
    return Decision(
        kind=KIND_INSUFFICIENT,
        current=cur, baseline=base, threshold_ns=threshold_ns,
        change_lo_ns=change_lo, change_hi_ns=change_hi,
        message=(
            f"偏移变化范围 {_ns_to_ms(change_lo)}..{_ns_to_ms(change_hi)} ms，"
            f"跨越 ±{_ns_to_ms(threshold_ns)} ms 门限，证据不足；沿用上一基线。"
        ),
    )
