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

from .monitor import Sample, take_sample
from .pipeline import ingest_sample
from .store import Store

log = logging.getLogger("clockwatch.sampler")


class Sampler:
    """Periodic/one-shot sampler.

    All persistence and evaluation goes through
    :func:`clockwatch.pipeline.ingest_sample`, the same atomic flow the web
    page's "立即采样" endpoint uses (the web app keeps one ``Sampler`` and both
    its background thread and the request handler call ``run_once``).
    """

    def __init__(self, store: Store, threshold_ns: int):
        self.store = store
        self.threshold_ns = threshold_ns
        self._stop = False

    def stop(self, *_args) -> None:
        self._stop = True

    def run_once(self, sample: Optional[Sample] = None) -> dict:
        # ``sample`` is only injected by tests/verification drivers; production
        # callers read the clocks themselves at the start of the ingestion.
        if sample is None:
            sample = take_sample("live")
        result = ingest_sample(self.store, sample, self.threshold_ns)
        if result.discarded:
            log.warning("[discarded] %s", result.discard_reason)
        else:
            log.info("[%s] %s", result.kind, result.message)
        payload = result.to_dict()
        payload["current_sample"] = result.sample
        payload["baseline_sample"] = result.baseline
        return payload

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
