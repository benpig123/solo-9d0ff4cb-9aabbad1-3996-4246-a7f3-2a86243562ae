"""Flask troubleshooting page for wall-clock drift."""

from __future__ import annotations

import logging
import os
import secrets
import threading
from datetime import datetime, timezone
from typing import Optional

from flask import Flask, jsonify, render_template, session

from .config import Config, load_config
from .monitor import Sample
from .replay import SCENARIOS
from .sampler import Sampler
from .store import Store

log = logging.getLogger("clockwatch.web")

NS = 1e6  # ns -> ms


def _sample_dict(sample: Optional[Sample]) -> Optional[dict]:
    if sample is None:
        return None
    return {
        "id": sample.id,
        "boot_id": sample.boot_id,
        "t1_ms": round(sample.t1_ns / NS, 3),
        "wall_ms": round(sample.wall_ns / NS, 3),
        "t2_ms": round(sample.t2_ns / NS, 3),
        "lo_ms": round(sample.lo_ns / NS, 3),
        "hi_ms": round(sample.hi_ns / NS, 3),
        "width_ms": round(sample.width_ns / NS, 3),
        "source": sample.source,
        "created_at": sample.created_at,
        "wall_utc": sample.wall_time_utc(),
    }


def _notice_from_result(result: dict) -> dict:
    return {
        "at": datetime.now(timezone.utc).isoformat(),
        "kind": result.get("kind"),
        "message": result.get("message"),
        "sample_id": result.get("sample_id"),
        "discarded": bool(result.get("discarded")),
        "reason": result.get("discard_reason"),
        "direction": result.get("direction"),
    }


def create_app(cfg: Optional[Config] = None, start_sampler: bool = True) -> Flask:
    cfg = cfg or load_config()
    app = Flask(__name__)
    # The one-shot "sample now" result is carried to the reloaded page via a
    # signed session cookie.  A per-process random key is enough because the
    # POST and the follow-up GET hit the same web process; CLOCKWATCH_SECRET_KEY
    # can pin it for multi-process deployments.
    app.secret_key = os.environ.get("CLOCKWATCH_SECRET_KEY") or secrets.token_hex(32)
    app.config["CLOCKWATCH_CONFIG"] = cfg
    store = Store(cfg.db_path)
    app.config["CLOCKWATCH_STORE"] = store
    app.config["CLOCKWATCH_THRESHOLD_NS"] = cfg.threshold_ns

    sampler = Sampler(store, cfg.threshold_ns)

    if start_sampler:
        thread = threading.Thread(
            target=sampler.run, args=(cfg.sample_interval_s,),
            name="clockwatch-sampler", daemon=True,
        )
        thread.start()
        app.config["CLOCKWATCH_SAMPLER_THREAD"] = thread

    @app.get("/")
    def index():
        baseline = store.get_baseline()
        baseline_id = store.get_baseline_sample_id()
        evaluations = store.recent_evaluations(limit=40)
        # Attach the two samples that frame each decision (baseline + current).
        # The evaluation row's baseline_id is the sample the decision was
        # actually computed against inside the atomic ingestion transaction.
        for ev in evaluations:
            ev["current_sample"] = store.get_sample(ev["sample_id"])
            ev["baseline_sample"] = (
                store.get_sample(ev["baseline_id"]) if ev["baseline_id"] else None
            )
        latest = store.recent_samples(limit=1)
        # The manual "立即采样" result is shown as a banner on the original
        # page after the POST-triggered reload, including discard reasons.
        notice = session.pop("manual_notice", None)
        discards = store.recent_discards(limit=10)
        return render_template(
            "index.html",
            cfg=cfg,
            baseline=baseline,
            baseline_id=baseline_id,
            baseline_json=_sample_dict(baseline),
            evaluations=evaluations,
            latest=latest[0] if latest else None,
            latest_json=_sample_dict(latest[0]) if latest else None,
            notice=notice,
            discards=discards,
            scenarios=sorted(SCENARIOS),
        )

    @app.post("/api/sample")
    def api_sample():
        result = sampler.run_once()
        session["manual_notice"] = _notice_from_result(result)
        payload = {k: v for k, v in result.items()
                   if k not in ("current_sample", "baseline_sample")}
        payload["current_sample"] = _sample_dict(result.get("current_sample"))
        payload["baseline_sample"] = _sample_dict(result.get("baseline_sample"))
        return jsonify(payload)

    @app.post("/api/replay/<scenario>")
    def api_replay(scenario: str):
        fn = SCENARIOS.get(scenario)
        if fn is None:
            return jsonify({"error": f"unknown scenario '{scenario}'"}), 404
        # Replay always compares against the *live* baseline but is never
        # persisted, so a demo cannot move the production baseline.
        live_baseline = store.get_baseline()
        replay = fn(cfg.threshold_ns, live_baseline)
        d = replay.decision
        return jsonify({
            "scenario": scenario,
            "description": replay.description,
            "kind": d.kind,
            "direction": d.direction,
            "message": d.message,
            "threshold_ms": round(d.threshold_ns / NS, 3),
            "change_lo_ms": None if d.change_lo_ns is None else round(d.change_lo_ns / NS, 3),
            "change_hi_ms": None if d.change_hi_ns is None else round(d.change_hi_ns / NS, 3),
            "baseline_sample": _sample_dict(replay.baseline),
            "current_sample": _sample_dict(replay.sample),
            "baseline_action": "re-established" if d.new_baseline else "kept",
            "persisted": False,
        })

    @app.get("/healthz")
    def healthz():
        return jsonify({"ok": True, "db": os.path.exists(cfg.db_path)})

    return app


def main() -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    # In the split Compose topology the standalone `sampler` service owns
    # periodic sampling; CLOCKWATCH_EMBEDDED_SAMPLER=0 keeps this web process
    # to the page + manual "立即采样" route.
    app = create_app(cfg, start_sampler=cfg.embedded_sampler)
    app.run(host=cfg.host, port=cfg.port, threaded=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
