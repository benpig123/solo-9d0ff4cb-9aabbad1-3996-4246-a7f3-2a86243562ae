"""Tests for the shared atomic ingestion pipeline and the two interleaving
failure modes called out in the task:

* a late old same-boot sample must be discarded once a later-starting sample
  is committed (even if that newer sample was inconclusive);
* a same-boot older reading must never be classified as a host reboot;
* a new boot_id still rebuilds the baseline;
* every evaluation record links the exact two samples the decision used;
* a failure mid-ingest rolls the whole unit back (last commit wins);
* a discarded manual sample is reported on the original web page.
"""

from __future__ import annotations

import threading

import pytest

from clockwatch.config import Config
from clockwatch.monitor import (
    KIND_INSUFFICIENT, KIND_NORMAL, KIND_REESTABLISHED, make_sample,
)
from clockwatch.pipeline import KIND_DISCARDED, ingest_sample
from clockwatch.sampler import Sampler
from clockwatch.store import Store

T = 50_000_000  # 50 ms
W = 80_000       # 80 us
EPOCH = 1_700_000_000_000_000_000


def _sample(boot, t1, width=W, change_ns=0, source="live"):
    return make_sample(boot, t1, t1 + width, EPOCH + change_ns, source)


def _baseline(db: str):
    st = Store(db)
    r = ingest_sample(st, _sample("boot-A", 1_000_000_000), T)
    assert r.kind == KIND_REESTABLISHED
    return st, r


# ---- late-arrival guard -------------------------------------------------

def test_late_old_sample_discarded_even_if_newer_was_insufficient(tmp_path):
    """The exact rule: later-starting N is committed but 'insufficient' and
    keeps the old baseline; the older-starting O arriving afterwards is still
    discarded."""
    db = str(tmp_path / "interleave.sqlite3")
    st, base_res = _baseline(db)
    base_id = base_res.sample_id

    # N starts 1 s later than the baseline but its read is wide enough to
    # straddle the +50 ms threshold -> insufficient, baseline untouched.
    n = _sample("boot-A", 2_000_000_000, width=300_000_000, change_ns=T)
    rn = ingest_sample(st, n, T)
    assert rn.kind == KIND_INSUFFICIENT
    assert rn.sample_id is not None and rn.baseline_sample_id == base_id
    assert st.get_baseline_sample_id() == base_id

    # O starts between B and N (t1=1.5 s) but is ingested after N.  Without
    # the guard the t1 ordering against... it is older than N; the guard keys
    # off ANY committed later sample.
    o = _sample("boot-A", 1_500_000_000)
    ro = ingest_sample(st, o, T)

    assert ro.kind == KIND_DISCARDED and ro.discarded is True
    assert "舍弃" in ro.discard_reason
    assert ro.superseded_by_sample_id == rn.sample_id
    assert ro.sample_id is None and ro.evaluation_id is None

    # The old baseline is still the effective one; O has no sample row and
    # no evaluation; an audit row explains the drop.
    assert st.get_baseline_sample_id() == base_id
    sample_t1s = [s.t1_ns for s in st.recent_samples(100)]
    assert o.t1_ns not in sample_t1s
    discards = st.recent_discards(10)
    assert len(discards) == 1
    assert discards[0]["superseded_by_sample_id"] == rn.sample_id
    assert "迟到的旧样本" in discards[0]["reason"]
    eval_kinds = [e["kind"] for e in st.recent_evaluations(100)]
    assert KIND_DISCARDED not in eval_kinds


def test_late_old_sample_after_conclusive_newer_is_not_false_reboot(tmp_path):
    """Pre-fix this interleaving produced a fake host_reboot and rolled the
    baseline back to the old sample."""
    db = str(tmp_path / "false-reboot.sqlite3")
    st, base_res = _baseline(db)

    # Newer N is a clean normal sample -> baseline moves to N (t1=2 s).
    n = _sample("boot-A", 2_000_000_000, change_ns=5_000_000)
    rn = ingest_sample(st, n, T)
    assert rn.kind == KIND_NORMAL and st.get_baseline_sample_id() == rn.sample_id

    # Late O started at t1=1.5 s (< N's 2 s): the old non-atomic flow compared
    # it with N and read cur.t1 < base.t1 as a host reboot.
    o = _sample("boot-A", 1_500_000_000, change_ns=5_000_000)
    ro = ingest_sample(st, o, T)

    assert ro.discarded is True
    assert ro.kind == KIND_DISCARDED
    assert st.get_baseline_sample_id() == rn.sample_id  # baseline stays on N
    # O produced no evaluation at all: the only reestablished record is the
    # very first baseline (baseline_id NULL); N was a normal decision.
    evs = st.recent_evaluations(100)
    assert [(e["kind"], e["baseline_id"]) for e in evs] == [
        (KIND_NORMAL, base_res.sample_id),
        (KIND_REESTABLISHED, None),
    ]


def test_new_boot_id_still_rebuilds_baseline(tmp_path):
    db = str(tmp_path / "new-boot.sqlite3")
    st, base_res = _baseline(db)
    old_base_id = base_res.sample_id

    # A genuine new boot must pass the same-boot guard and rebuild.
    rebooted = make_sample("boot-B-new", 12_000_000_000, 12_000_000_060,
                           EPOCH, "live")
    r = ingest_sample(st, rebooted, T)
    assert r.kind == KIND_REESTABLISHED
    assert r.reset_reason == "host_reboot"
    assert r.baseline_sample_id == old_base_id      # compared with old baseline
    assert st.get_baseline_sample_id() == r.sample_id
    assert st.get_baseline().boot_id == "boot-B-new"

    # A second sample on the new boot evaluates against the rebuilt baseline.
    again = _sample("boot-B-new", 13_000_000_000, change_ns=1_000_000)
    r2 = ingest_sample(st, again, T)
    assert r2.kind == KIND_NORMAL
    assert r2.baseline_sample_id == r.sample_id


def test_in_order_samples_are_never_discarded(tmp_path):
    db = str(tmp_path / "in-order.sqlite3")
    st = Store(db)
    prev_id = None
    for i in range(10):
        s = _sample("boot-A", 1_000_000_000 + i * 1_000_000, change_ns=0)
        r = ingest_sample(st, s, T)
        assert not r.discarded, r.message
        if i == 0:
            assert r.kind == KIND_REESTABLISHED
        else:
            assert r.kind == KIND_NORMAL
        prev_id = r.sample_id
    assert st.get_baseline_sample_id() == prev_id
    assert st.recent_discards() == []


# ---- evaluation evidence linkage ---------------------------------------

def test_every_evaluation_links_the_exact_two_compared_samples(tmp_path):
    db = str(tmp_path / "links.sqlite3")
    st = Store(db)
    ingest_sample(st, _sample("boot-A", 1_000_000_000), T)
    for i in range(20):
        ingest_sample(st, _sample(
            "boot-A", 2_000_000_000 + i * 1_000_000,
            width=W if i % 4 else 300_000_000,
            change_ns=(i % 5 - 2) * 15_000_000), T)

    for ev in st.recent_evaluations(limit=1000):
        cur = st.get_sample(ev["sample_id"])
        base = st.get_sample(ev["baseline_id"]) if ev["baseline_id"] else None
        assert cur is not None
        if ev["change_lo_ns"] is not None and base is not None:
            # The stored interval must be the one computed from the very two
            # samples the row links (the pre-fix race broke this invariant).
            assert (ev["change_lo_ns"], ev["change_hi_ns"]) == (
                cur.lo_ns - base.hi_ns, cur.hi_ns - base.lo_ns)


def test_concurrent_ingest_from_separate_stores_keeps_invariants(tmp_path):
    """Threads each own a Store (separate connections, like separate
    processes); scripted samples arrive in shuffled start-time order."""
    import random

    db = str(tmp_path / "concurrent.sqlite3")
    st0 = Store(db)
    ingest_sample(st0, _sample("boot-C", 1_000_000), T)

    samples = [
        _sample("boot-C", 10_000_000_000 + i * 1_000_000,
                width=W if i % 3 else 250_000_000,
                change_ns=(i % 7 - 3) * 9_000_000)
        for i in range(42)
    ]
    order = list(range(len(samples)))
    random.Random(20261208).shuffle(order)

    errors: list[BaseException] = []

    def worker(idx: int) -> None:
        try:
            store = Store(db)  # independent connection / simulated process
            ingest_sample(store, samples[idx], T)
        except BaseException as exc:  # pragma: no cover - collected below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in order]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []

    st = Store(db)
    baseline_id = st.get_baseline_sample_id()
    baseline = st.get_baseline()
    assert baseline_id is not None and baseline is not None
    assert st.get_sample(baseline_id) is not None
    assert (baseline.boot_id, baseline.t1_ns, baseline.wall_ns, baseline.t2_ns) == (
        st.get_sample(baseline_id).boot_id,
        st.get_sample(baseline_id).t1_ns,
        st.get_sample(baseline_id).wall_ns,
        st.get_sample(baseline_id).t2_ns,
    )

    for ev in st.recent_evaluations(limit=1000):
        cur = st.get_sample(ev["sample_id"])
        base = st.get_sample(ev["baseline_id"]) if ev["baseline_id"] else None
        assert cur is not None
        if ev["change_lo_ns"] is not None and base is not None:
            assert (ev["change_lo_ns"], ev["change_hi_ns"]) == (
                cur.lo_ns - base.hi_ns, cur.hi_ns - base.lo_ns)
        # A same-boot t1-backwards "reboot" can no longer be recorded: the
        # guard discards such arrivals before evaluation.
        if ev["kind"] == KIND_REESTABLISHED and ev["baseline_id"]:
            assert cur.boot_id != base.boot_id or cur.t1_ns >= base.t1_ns


# ---- atomic commit / crash semantics ------------------------------------

def test_failure_mid_ingest_rolls_back_entire_unit(tmp_path, monkeypatch):
    import clockwatch.pipeline as pipeline

    db = str(tmp_path / "atomic.sqlite3")
    st = Store(db)
    first = ingest_sample(st, _sample("boot-A", 1_000_000_000), T)
    baseline_id = first.sample_id
    n_samples = len(st.recent_samples(100))
    n_evals = len(st.recent_evaluations(100))

    def boom(*_args, **_kwargs):
        raise RuntimeError("simulated sampler exit inside the transaction")

    monkeypatch.setattr(pipeline, "evaluate", boom)
    victim = _sample("boot-A", 2_000_000_000)
    with pytest.raises(RuntimeError):
        ingest_sample(st, victim, T)

    # Nothing from the failed unit is visible: last complete commit wins.
    assert len(st.recent_samples(100)) == n_samples
    assert len(st.recent_evaluations(100)) == n_evals
    assert st.get_baseline_sample_id() == baseline_id

    monkeypatch.undo()
    recovery = ingest_sample(st, victim, T)
    assert not recovery.discarded
    assert recovery.kind in (KIND_NORMAL, KIND_INSUFFICIENT)
    assert st.get_baseline_sample_id() in (baseline_id, recovery.sample_id)


# ---- Sampler adapter and web page --------------------------------------

def test_sampler_run_once_uses_shared_pipeline(tmp_path):
    st = Store(str(tmp_path / "sampler.sqlite3"))
    sampler = Sampler(st, T)
    r1 = sampler.run_once(_sample("boot-D", 1_000_000_000))
    assert r1["kind"] == KIND_REESTABLISHED and r1["sample_id"] == 1
    r2 = sampler.run_once(_sample("boot-D", 2_000_000_000, change_ns=1_000_000))
    assert r2["kind"] == KIND_NORMAL
    # The payload carries the two samples for JSON callers.
    assert r2["current_sample"].t1_ns == 2_000_000_000
    assert r2["baseline_sample"] is not None


@pytest.fixture()
def web_client(tmp_path):
    from clockwatch.web import create_app

    cfg = Config(db_path=str(tmp_path / "web.sqlite3"), threshold_ms=50)
    app = create_app(cfg, start_sampler=False)
    app.config["TESTING"] = True
    with app.test_client() as client:
        yield client, app


def test_manual_discard_is_reported_on_the_page(web_client, monkeypatch):
    client, app = web_client
    store = app.config["CLOCKWATCH_STORE"]

    # Seed a baseline and a later-starting committed sample via the SAME
    # shared pipeline the button uses.
    b = ingest_sample(store, _sample("boot-W", 1_000_000_000), T)
    n = ingest_sample(store, _sample("boot-W", 2_000_000_000,
                                     change_ns=5_000_000), T)
    assert n.kind == KIND_NORMAL

    # The next manual clock read is an older-starting sample that arrives
    # after the later sample N (deterministic stand-in for interleaving).
    old = _sample("boot-W", 1_500_000_000, change_ns=5_000_000)
    import clockwatch.sampler as sampler_mod
    monkeypatch.setattr(sampler_mod, "take_sample", lambda source="live": old)

    resp = client.post("/api/sample")
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["discarded"] is True
    assert data["kind"] == KIND_DISCARDED
    assert "迟到的旧样本" in data["discard_reason"]
    assert data["superseded_by_sample_id"] == n.sample_id

    # The reloaded original page renders the reason in a notice banner and
    # lists the discard in the audit table.
    page = client.get("/").data.decode()
    assert "manual-notice" in page
    assert "notice-discarded" in page
    assert "迟到的旧样本已舍弃" in page
    assert f"#{n.sample_id}" in page
    assert "舍弃的迟到样本" in page

    # The discarded manual sample never became a sample row.
    assert all(s.t1_ns != old.t1_ns for s in store.recent_samples(100))
    assert b.sample_id is not None and store.get_baseline_sample_id() == n.sample_id


def test_manual_normal_result_shows_banner_and_evidence(web_client):
    client, _app = web_client
    r1 = client.post("/api/sample").get_json()  # real live sample -> baseline
    assert r1["kind"] == KIND_REESTABLISHED
    page1 = client.get("/").data.decode()
    assert "manual-notice" in page1
    assert "notice-baseline_reestablished" in page1

    r2 = client.post("/api/sample").get_json()
    assert r2["kind"] in (KIND_NORMAL, KIND_INSUFFICIENT, KIND_REESTABLISHED)
    page2 = client.get("/").data.decode()
    assert "实际比较的两笔样本" in page2
    assert "查看 #" in page2
    assert "时钟偏移排查" in page2


def test_index_shows_evidence_for_evaluation_records(web_client):
    client, _app = web_client
    client.post("/api/sample")
    client.post("/api/sample")
    page = client.get("/").data.decode()
    # The evidence <details> blocks carry raw bracket readings and intervals.
    assert "偏移区间" in page
    assert "实际比较的两笔样本" in page
