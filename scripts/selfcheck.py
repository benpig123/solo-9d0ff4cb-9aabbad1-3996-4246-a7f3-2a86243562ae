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
    KIND_REESTABLISHED, KIND_INSUFFICIENT, KIND_NORMAL, evaluate, make_sample,
    take_sample,
)
from clockwatch.pipeline import KIND_DISCARDED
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

    # 4c. two-route interleaving: late old same-boot readings ----------------
    # Shared atomic pipeline via Sampler.run_once(sample=...) -- the same
    # entry the standalone sampler loop and the web "立即采样" button use.
    itmp = tempfile.mkdtemp(prefix="clockwatch-interleave-")
    idb = os.path.join(itmp, "interleave.sqlite3")
    ist = Store(idb)
    ism = Sampler(ist, T)

    b0 = make_sample("boot-X", 1_000_000_000, 1_000_000_080, EPOCH, "base")
    r0 = ism.run_once(b0)
    check("interleave: first sample establishes baseline",
          r0["kind"] == KIND_REESTABLISHED and r0["sample_id"] == 1,
          r0["message"])

    # Later-starting N has a 300 ms read width and is centred on the
    # threshold -> insufficient; its baseline stays B0.
    n_later = make_sample("boot-X", 2_000_000_000, 2_300_000_000,
                          EPOCH + T, "live")
    rn = ism.run_once(n_later)
    check("interleave: later wide sample is insufficient, baseline kept",
          rn["kind"] == KIND_INSUFFICIENT
          and rn["baseline_sample_id"] == r0["sample_id"]
          and ist.get_baseline_sample_id() == r0["sample_id"],
          rn["message"])

    # O started earlier than N (t1=1.5 s) but is ingested afterwards.
    o_old = make_sample("boot-X", 1_500_000_000, 1_500_000_080, EPOCH, "live")
    ro = ism.run_once(o_old)
    check("interleave: late old sample discarded (even though newer was "
          "insufficient)",
          ro["discarded"] is True and ro["kind"] == KIND_DISCARDED
          and ro["superseded_by_sample_id"] == rn["sample_id"],
          ro["discard_reason"] or ro["message"])
    check("interleave: discard leaves baseline and sample table intact",
          ist.get_baseline_sample_id() == r0["sample_id"]
          and all(s.t1_ns != o_old.t1_ns for s in ist.recent_samples(100))
          and len(ist.recent_discards()) == 1,
          f"baseline_id={ist.get_baseline_sample_id()}")

    # A conclusive newer sample moves the baseline; an even older late
    # arrival must still be discarded instead of becoming a fake reboot.
    idb2 = os.path.join(itmp, "false-reboot.sqlite3")
    st2i = Store(idb2)
    sm2 = Sampler(st2i, T)
    sm2.run_once(make_sample("boot-Y", 1_000_000_000, 1_000_000_080, EPOCH, "base"))
    n_new = make_sample("boot-Y", 2_000_000_000, 2_000_000_080,
                         EPOCH + 5_000_000, "live")
    rn2 = sm2.run_once(n_new)
    o_late = make_sample("boot-Y", 1_500_000_000, 1_500_000_080,
                         EPOCH + 5_000_000, "live")
    ro2 = sm2.run_once(o_late)
    check("interleave: older late read after baseline move is not a reboot",
          rn2["kind"] == KIND_NORMAL
          and ro2["discarded"] is True and ro2["kind"] == KIND_DISCARDED
          and st2i.get_baseline_sample_id() == rn2["sample_id"],
          ro2["discard_reason"] or ro2["message"])

    # A genuine new boot_id still rebuilds through the same pipeline.
    rnb = ism.run_once(
        make_sample("boot-NEW", 12_000_000_000, 12_000_000_060, EPOCH, "live"))
    check("interleave: new boot_id still re-establishes baseline",
          rnb["kind"] == KIND_REESTABLISHED
          and rnb["baseline_sample_id"] == r0["sample_id"]
          and ist.get_baseline_sample_id() == rnb["sample_id"],
          rnb["message"])

    # Every evaluation link must reproduce its stored change interval.
    link_ok = True
    for ev in ist.recent_evaluations(limit=100):
        cur = ist.get_sample(ev["sample_id"])
        base = ist.get_sample(ev["baseline_id"]) if ev["baseline_id"] else None
        if ev["change_lo_ns"] is not None and cur and base:
            if (ev["change_lo_ns"], ev["change_hi_ns"]) != (
                    cur.lo_ns - base.hi_ns, cur.hi_ns - base.lo_ns):
                link_ok = False
    check("interleave: all evaluation records match their two linked samples",
          link_ok)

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

    # 5b. a discarded manual sample must surface its reason on the page ------
    import clockwatch.sampler as sampler_mod
    from clockwatch.pipeline import ingest_sample

    wstore = app.config["CLOCKWATCH_STORE"]
    page_boot = "boot-PAGE-INTERLEAVE"
    ingest_sample(wstore, make_sample(page_boot, 5_000_000_000,
                                       5_000_000_080, EPOCH, "seed"), T)
    later_page = ingest_sample(wstore, make_sample(page_boot, 6_000_000_000,
                                                   6_000_000_080, EPOCH, "seed"), T)
    old_page = make_sample(page_boot, 5_500_000_000, 5_500_000_080, EPOCH, "live")
    orig_take = sampler_mod.take_sample
    sampler_mod.take_sample = lambda source="live": old_page
    try:
        dr = client.post("/api/sample").get_json()
        page_after = client.get("/").data.decode()
    finally:
        sampler_mod.take_sample = orig_take
    check("web: discarded manual sample returns reason and page banner",
          dr.get("discarded") is True and dr.get("kind") == KIND_DISCARDED
          and "迟到的旧样本" in (dr.get("discard_reason") or "")
          and "manual-notice" in page_after
          and "notice-discarded" in page_after
          and "迟到的旧样本已舍弃" in page_after
          and f"#{later_page.sample_id}" in page_after,
          dr.get("discard_reason", ""))

    failed = [n for n, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
