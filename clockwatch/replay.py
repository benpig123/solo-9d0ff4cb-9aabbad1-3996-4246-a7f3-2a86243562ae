"""Reproducible replay scenarios for the failure modes an operator needs to
recognise: a stalled clock read, a host reboot, and a clear wall-clock step.

Replays never touch the database: they evaluate a synthetic sample against
the current live baseline (or a synthetic baseline when none exists yet) via
the exact same ``evaluate`` code path, and return the two samples that frame
the decision (baseline + current).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Optional

from .monitor import (
    Decision, Sample, evaluate, read_boot_id,
)


@dataclass
class Replay:
    name: str
    description: str
    baseline: Sample
    sample: Sample
    decision: Decision


def _synthetic_baseline(offset_ns: int = 1_000_000_000_000_000,
                        width_ns: int = 80_000) -> Sample:
    boot = read_boot_id()
    t1 = 1_000_000_000_000  # arbitrary epoch, irrelevant to the comparison
    t2 = t1 + width_ns
    return Sample(
        boot_id=boot,
        t1_ns=t1,
        t2_ns=t2,
        wall_ns=t1 + offset_ns + width_ns // 2,
        source="replay_baseline",
    )


def growth_point(base: Sample) -> int:
    """A boottime value after both the baseline's boottime and its wall clock,
    so a replayed sample is always physically plausible (wall >= boottime on
    a sane host, because CLOCK_REALTIME counts from 1970)."""
    return max(base.t2_ns, base.wall_ns)


def replay_stall(threshold_ns: int, baseline: Optional[Sample] = None) -> Replay:
    """Wall-clock read itself stalls (scheduler pause, page fault, ...).

    The boottime reads around the wall read are far apart, so the offset
    interval is wide: its lower edge is inside the band while its upper
    edge is beyond it.  The correct verdict is "insufficient evidence",
    and the baseline must be left alone.
    """
    base = baseline or _synthetic_baseline()
    t1 = growth_point(base) + 5_000_000_000  # 5 s after the baseline
    stall_ns = max(threshold_ns * 3, 200_000_000)  # 3x threshold (>=200 ms)
    t2 = t1 + stall_ns
    # Centre the interval a little past the threshold, so one edge crosses.
    sample = _one_sided(t1, t2, base, threshold_ns * 2, "replay_stall")
    return Replay(
        name="read_stall",
        description=(
            f"墙钟读取卡顿 {round(stall_ns/1e6, 1)} ms：同一采样内两次 "
            "CLOCK_BOOTTIME 间隔过大，无法判定是否越线。"
        ),
        baseline=base,
        sample=sample,
        decision=evaluate(sample, base, threshold_ns),
    )


def _one_sided(t1: int, t2: int, base: Sample, centre_change_ns: int,
               source: str) -> Sample:
    """Build a sample whose offset relative to ``base`` is centred on
    ``centre_change_ns``; its width is ``t2 - t1``, unconstrained."""
    wall = t1 + base.center_ns + centre_change_ns + (t2 - t1) // 2
    return Sample(boot_id=base.boot_id, t1_ns=t1, t2_ns=t2, wall_ns=wall,
                  source=source)


def replay_reboot(threshold_ns: int, baseline: Optional[Sample] = None) -> Replay:
    """Host rebooted: boot_id changes and CLOCK_BOOTTIME restarts near zero.

    The old baseline belongs to a different boot epoch and cannot be
    compared; the baseline must be re-established from the new sample.
    """
    base = baseline or _synthetic_baseline()
    new_boot = str(uuid.uuid4())  # stands in for a new /proc boot_id
    t1 = 12_000_000_000          # 12 s after boot
    t2 = t1 + 60_000
    wall = t1 + 6_000_000_000 + 60_000 // 2  # offset meaningless on reboot
    sample = Sample(boot_id=new_boot, t1_ns=t1, t2_ns=t2, wall_ns=wall,
                    source="replay_reboot")
    return Replay(
        name="host_reboot",
        description="宿主机重启：boot_id 变化、CLOCK_BOOTTIME 重新计时，旧基线不可比。",
        baseline=base,
        sample=sample,
        decision=evaluate(sample, base, threshold_ns),
    )


def replay_backward_step(threshold_ns: int, baseline: Optional[Sample] = None) -> Replay:
    """Optional demo: a clear negative step (wraps to the backward case)."""
    base = baseline or _synthetic_baseline()
    t1 = growth_point(base) + 5_000_000_000
    t2 = t1 + 60_000
    delta = -(threshold_ns * 2 + 50_000_000)
    sample = _one_sided(t1, t2, base, delta, "replay_step")
    return Replay(
        name="backward_step",
        description=f"墙钟向后跳 {round(delta/1e6, 1)} ms，整体越线。",
        baseline=base,
        sample=sample,
        decision=evaluate(sample, base, threshold_ns),
    )


SCENARIOS = {
    "read_stall": replay_stall,
    "host_reboot": replay_reboot,
    "backward_step": replay_backward_step,
}
