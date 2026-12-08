"""Periodic sampler: take a sample, evaluate it, persist the result.

Runs standalone (``python -m clockwatch.sampler``) so it can be restarted
independently of the web UI; the baseline survives in SQLite.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import time
from typing import Optional

from .monitor import Sample, evaluate, take_sample
from .store import Store

log = logging.getLogger("clockwatch.sampler")


class Sampler:
    def __init__(self, store: Store, threshold_ns: int):
        self.store = store
        self.threshold_ns = threshold_ns
        self._stop = False

    def stop(self, *_args) -> None:
        self._stop = True

    def run_once(self) -> dict:
        sample = take_sample("live")
        sample_id = self.store.add_sample(sample)
        base = self.store.get_baseline()
        baseline_sample_id = self.store.get_baseline_sample_id()
        decision = evaluate(sample, base, self.threshold_ns)
        self.store.add_evaluation(decision, sample_id, baseline_sample_id)
        if decision.new_baseline is not None:
            self.store.set_baseline(
                decision.new_baseline, decision.reset_reason, sample_id
            )
        log.info("[%s] %s", decision.kind, decision.message)
        return {
            "sample_id": sample_id,
            "kind": decision.kind,
            "direction": decision.direction,
            "message": decision.message,
        }

    def run(self, interval_s: float) -> None:
        log.info("sampler started (interval=%.1fs, threshold=%d ns)",
                 interval_s, self.threshold_ns)
        while not self._stop:
            try:
                self.run_once()
            except Exception:
                log.exception("sample failed")
            deadline = time.monotonic() + interval_s
            while not self._stop and time.monotonic() < deadline:
                time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
        log.info("sampler stopped")


def main(argv: Optional[list] = None) -> int:
    from .config import load_config

    cfg = load_config()
    parser = argparse.ArgumentParser(description="clock drift sampler")
    parser.add_argument("--once", action="store_true", help="take one sample and exit")
    parser.add_argument("--interval", type=float, default=cfg.sample_interval_s)
    parser.add_argument("--db", default=cfg.db_path)
    parser.add_argument("--threshold-ms", type=float, default=cfg.threshold_ns / 1e6)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    store = Store(args.db)
    sampler = Sampler(store, int(args.threshold_ms * 1e6))
    if args.once:
        result = sampler.run_once()
        print(result["message"])
        return 0

    signal.signal(signal.SIGTERM, sampler.stop)
    signal.signal(signal.SIGINT, sampler.stop)
    sampler.run(args.interval)
    return 0


if __name__ == "__main__":
    sys.exit(main())
