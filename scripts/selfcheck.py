#!/usr/bin/env python3
"""End-to-end self-test without Docker.

Exercises the four things the task calls out:

  1. a normal sample against the live clock,
  2. a stalled clock read (replay),
  3. a monitor-process restart (baseline must survive in SQLite),
  4. a host reboot signalled by a boot_id change (baseline re-established),
     plus the two ways a reboot is detected: boot_id change and a
     CLOCK_BOOTTIME that went backwards.

Run with:  PYTHONPATH=. python3 scripts/selfcheck.py
"""

from __future__ import annotations

import os
import sys
import tempfile

from clockwatch.config import Config
from clockwatch.monitor import (
    KIND_REESTABLISHED, KIND_INSUFFICIENT, evaluate, make_sample, take_sample,
)
from clockwatch.replay import replay_reboot, replay_stall
from clockwatch.sampler import Sampler
from clockwatch.store import Store
from clockwatch.web import create_app

T = 50_000_000
EPOCH = 1_700_000_000_000_000_000
results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="clockwatch-selfcheck-")
    db = os.path.join(tmp, "clock.sqlite3")

    # 1. live sample establishes the baseline ---------------------------------
    store = Store(db)
    sampler = Sampler(store, T)
    first = sampler.run_once()
    check("live sample establishes baseline", first["kind"] == KIND_REESTABLISHED,
          first["message"])
    second = sampler.run_once()
    check("second live sample evaluates against stored baseline",
          second["kind"] in ("normal", "insufficient"), second["message"])

    # 2. stalled clock read ---------------------------------------------------
    r = replay_stall(T, store.get_baseline())
    check("read stall => insufficient evidence, baseline kept",
          r.decision.kind == KIND_INSUFFICIENT and r.decision.new_baseline is None,
          r.decision.message)
    check("read stall evidence interval is wide",
          r.sample.width_ns >= 200_000_000,
          f"width={r.sample.width_ns/1e6:.1f} ms")

    # 3. monitor process restart ---------------------------------------------
    before = store.get_baseline()
    del store, sampler
    reopened = Store(db)                    # new process, same file
    after = reopened.get_baseline()
    check("baseline survives monitor restart",
          after is not None and before is not None
          and after.t1_ns == before.t1_ns and after.wall_ns == before.wall_ns,
          f"baseline t1={after.t1_ns if after else None}")
    resumed = Sampler(reopened, T).run_once()
    check("restarted monitor compares against old baseline",
          resumed["kind"] in ("normal", "insufficient"), resumed["message"])

    # 4a. host reboot via boot_id change -------------------------------------
    r = replay_reboot(T, reopened.get_baseline())
    check("host reboot (boot_id change) re-establishes baseline",
          r.decision.kind == KIND_REESTABLISHED
          and r.decision.reset_reason == "host_reboot"
          and r.decision.new_baseline is not None,
          r.decision.message)

    # 4b. host reboot via boottime going backwards ---------------------------
    old = make_sample("boot-old", 10_000_000, 10_000_080, EPOCH, "base")
    new = make_sample("boot-old", 1_000_000, 1_000_080, EPOCH + T, "cur")
    d = evaluate(new, old, T)
    check("host reboot (boottime backwards) re-establishes baseline",
          d.kind == KIND_REESTABLISHED and d.reset_reason == "host_reboot",
          d.message)

    # 5. web page + replay endpoint ------------------------------------------
    app = create_app(Config(db_path=db), start_sampler=False)
    client = app.test_client()
    page = client.get("/")
    check("Flask page renders with two-sample evidence",
          page.status_code == 200 and "时钟偏移排查" in page.data.decode())
    body = client.post("/api/replay/read_stall").get_json()
    check("replay endpoint reports kept baseline",
          body["baseline_action"] == "kept" and body["persisted"] is False,
          body["message"])

    failed = [n for n, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
