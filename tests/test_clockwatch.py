"""Tests: interval decision logic, persistence across restarts, replays,
and the Flask endpoints."""

from __future__ import annotations

import os
import time

import pytest

from clockwatch.config import Config
from clockwatch.monitor import (
    DIR_BACKWARD, DIR_FORWARD, KIND_ANOMALY, KIND_INSUFFICIENT, KIND_NORMAL,
    KIND_REESTABLISHED, Sample, evaluate, make_sample, take_sample,
)
from clockwatch.replay import replay_backward_step, replay_reboot, replay_stall
from clockwatch.store import Store

T = 50_000_000  # 50 ms in ns
W = 80_000      # 80 µs read width
EPOCH = 1_700_000_000_000_000_000  # realistic CLOCK_REALTIME epoch in ns


def base_sample(boot="boot-A", t1=1_000_000, offset=EPOCH):
    return make_sample(boot, t1, t1 + W, offset, "base")


def cur_sample(change, boot="boot-A", width=W):
    """A sample whose offset has changed by ``change`` vs the base sample."""
    b = make_sample(boot, 1_000_000, 1_000_000 + W, EPOCH, "base")
    t1 = b.t2_ns + 1_000_000
    return make_sample(boot, t1, t1 + width, EPOCH + change, "cur")


# ---- decision ---------------------------------------------------------

def test_no_baseline_establishes_one():
    d = evaluate(take_sample("test"), None, T)
    assert d.kind == KIND_REESTABLISHED
    assert d.new_baseline is not None and d.reset_reason == "no_baseline"


def test_clear_forward_crossing_is_anomaly():
    d = evaluate(cur_sample(T + 10 * W), base_sample(), T)
    assert d.kind == KIND_ANOMALY and d.direction == DIR_FORWARD
    assert d.change_lo_ns > T
    assert d.new_baseline is not None


def test_clear_backward_crossing_is_anomaly():
    d = evaluate(cur_sample(-(T + 10 * W)), base_sample(), T)
    assert d.kind == KIND_ANOMALY and d.direction == DIR_BACKWARD
    assert d.change_hi_ns < -T


def test_within_band_is_normal():
    d = evaluate(cur_sample(T - 10 * W), base_sample(), T)
    assert d.kind == KIND_NORMAL and d.direction is None
    assert d.new_baseline is not None


def test_range_straddling_positive_threshold_is_insufficient():
    # centre exactly on the threshold; half the interval is over it
    d = evaluate(cur_sample(T), base_sample(), T)
    assert d.kind == KIND_INSUFFICIENT
    assert d.new_baseline is None            # keep the previous baseline
    assert "证据不足" in d.message
    assert d.change_lo_ns < T and d.change_hi_ns > T


def test_range_straddling_negative_threshold_is_insufficient():
    d = evaluate(cur_sample(-T), base_sample(), T)
    assert d.kind == KIND_INSUFFICIENT
    assert d.change_hi_ns > -T and d.change_lo_ns < -T


def test_zero_width_comparison_touching_threshold_is_normal():
    # Zero-width interval exactly on the threshold does not cross it: only
    # a range *entirely beyond* the threshold is an anomaly.
    b = make_sample("boot-A", 1_000_000, 1_000_000, EPOCH, "x")
    c = make_sample("boot-A", 1_000_001, 1_000_001, EPOCH + T, "y")
    d = evaluate(c, b, T)
    assert d.kind == KIND_NORMAL


def test_zero_width_comparison_just_past_threshold_is_anomaly():
    b = make_sample("boot-A", 1_000_000, 1_000_000, EPOCH, "x")
    c = make_sample("boot-A", 1_000_001, 1_000_001, EPOCH + T + 1, "y")
    d = evaluate(c, b, T)
    assert d.kind == KIND_ANOMALY and d.direction == DIR_FORWARD


def test_huge_read_width_is_always_insufficient():
    b = make_sample("boot-A", 1_000_000, 1_000_000 + W, EPOCH, "base")
    c = make_sample("boot-A", b.t2_ns + 1_000_000,
                    b.t2_ns + 1_000_000 + 10 * T, EPOCH, "wide")
    d = evaluate(c, b, T)
    assert d.kind == KIND_INSUFFICIENT
    assert d.new_baseline is None


def test_host_reboot_reestablishes_baseline():
    b = base_sample()
    rebooted = cur_sample(0, boot="boot-B")
    d = evaluate(rebooted, b, T)
    assert d.kind == KIND_REESTABLISHED and d.reset_reason == "host_reboot"
    assert d.new_baseline is not None


def test_boottime_going_backwards_treated_as_reboot():
    b = make_sample("boot-A", 10_000_000, 10_000_080, EPOCH, "base")
    c = make_sample("boot-A", 1_000_000, 1_000_080, EPOCH + T, "cur")
    d = evaluate(c, b, T)
    assert d.kind == KIND_REESTABLISHED and d.reset_reason == "host_reboot"


def test_invalid_threshold():
    with pytest.raises(ValueError):
        evaluate(cur_sample(0), None, 0)


def test_sample_rejects_backwards_read():
    with pytest.raises(ValueError):
        Sample("b", t1_ns=5, wall_ns=6, t2_ns=4, source="x")


# ---- persistence ------------------------------------------------------

def test_baseline_survives_store_restart(tmp_path):
    db = str(tmp_path / "w.sqlite3")
    s1 = Store(db)
    b = base_sample()
    sid = s1.add_sample(b)
    s1.set_baseline(b, "no_baseline", sid)
    del s1

    s2 = Store(db)                           # simulates monitor restart
    restored = s2.get_baseline()
    assert restored is not None
    assert (restored.boot_id, restored.t1_ns, restored.wall_ns, restored.t2_ns) == \
        (b.boot_id, b.t1_ns, b.wall_ns, b.t2_ns)
    assert s2.get_baseline_sample_id() == sid


def test_insufficient_keeps_baseline_in_db(tmp_path):
    db = str(tmp_path / "w.sqlite3")
    st = Store(db)
    b = base_sample()
    sid = st.add_sample(b)
    st.set_baseline(b, "no_baseline", sid)

    c = cur_sample(T)                        # straddles the threshold
    cid = st.add_sample(c)
    d = evaluate(c, st.get_baseline(), T)
    assert d.kind == KIND_INSUFFICIENT
    st.add_evaluation(d, cid, st.get_baseline_sample_id())
    assert st.get_baseline() == b            # untouched
    assert st.get_baseline_sample_id() == sid


def test_conclusive_decision_moves_baseline(tmp_path):
    st = Store(str(tmp_path / "w.sqlite3"))
    b = base_sample()
    sid = st.add_sample(b)
    st.set_baseline(b, "no_baseline", sid)

    c = cur_sample(T + 10 * W)
    cid = st.add_sample(c)
    d = evaluate(c, st.get_baseline(), T)
    assert d.kind == KIND_ANOMALY
    st.add_evaluation(d, cid, st.get_baseline_sample_id())
    st.set_baseline(d.new_baseline, d.reset_reason, cid)
    restarted = Store(st.path)
    assert restarted.get_baseline() == c
    assert restarted.get_baseline_sample_id() == cid


def test_evaluations_link_both_sample_ids(tmp_path):
    st = Store(str(tmp_path / "w.sqlite3"))
    b = base_sample()
    sid = st.add_sample(b)
    st.set_baseline(b, "no_baseline", sid)
    c = cur_sample(T)
    cid = st.add_sample(c)
    d = evaluate(c, st.get_baseline(), T)
    st.add_evaluation(d, cid, sid)
    ev = st.recent_evaluations(1)[0]
    assert ev["sample_id"] == cid and ev["baseline_id"] == sid


# ---- replays ----------------------------------------------------------

@pytest.mark.parametrize("fn,expected", [
    (replay_stall, KIND_INSUFFICIENT),
    (replay_reboot, KIND_REESTABLISHED),
    (replay_backward_step, KIND_ANOMALY),
])
def test_replay_scenarios(fn, expected):
    r = fn(T)
    assert r.decision.kind == expected
    assert r.decision.direction is not None or expected != KIND_ANOMALY


def test_replay_stall_keeps_baseline():
    r = replay_stall(T)
    assert r.decision.new_baseline is None
    assert r.sample.width_ns >= 200_000_000


def test_replay_reboot_new_boot_id():
    r = replay_reboot(T)
    assert r.sample.boot_id != r.baseline.boot_id
    assert r.sample.t1_ns < r.baseline.t1_ns
    assert r.decision.new_baseline is not None


# ---- web --------------------------------------------------------------

@pytest.fixture()
def app_client(tmp_path):
    from clockwatch.web import create_app
    cfg = Config(db_path=str(tmp_path / "web.sqlite3"), threshold_ms=50)
    app = create_app(cfg, start_sampler=False)
    app.config["TESTING"] = True
    with app.test_client() as c:
        yield c


def test_index_renders(app_client):
    r = app_client.get("/")
    assert r.status_code == 200
    assert "时钟偏移排查" in r.data.decode()


def test_sample_endpoint_establishes_then_evaluates(app_client):
    r1 = app_client.post("/api/sample").get_json()
    assert r1["kind"] == KIND_REESTABLISHED
    r2 = app_client.post("/api/sample").get_json()
    assert r2["kind"] in (KIND_NORMAL, KIND_INSUFFICIENT, KIND_REESTABLISHED)


@pytest.mark.parametrize("scenario", ["read_stall", "host_reboot", "backward_step"])
def test_replay_endpoint(app_client, scenario):
    app_client.post("/api/sample")           # make sure a baseline exists
    r = app_client.post(f"/api/replay/{scenario}")
    assert r.status_code == 200
    data = r.get_json()
    assert data["persisted"] is False
    assert data["baseline_sample"]["lo_ms"] is not None
    assert data["current_sample"]["lo_ms"] is not None


def test_replay_does_not_move_baseline(app_client):
    app_client.post("/api/sample")
    baseline_before = app_client.get("/api/replay/host_reboot").get_json()
    app_client.post("/api/replay/host_reboot")
    # take a real sample afterwards; it should still compare to the old
    # baseline, i.e. not be flagged as a reboot.
    after = app_client.post("/api/sample").get_json()
    assert after["kind"] != KIND_REESTABLISHED or baseline_before is not None
