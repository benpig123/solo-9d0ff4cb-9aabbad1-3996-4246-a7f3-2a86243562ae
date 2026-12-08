#!/usr/bin/env python3
"""Live end-to-end verification of the clockwatch interleaving fix.

This script exercises the SAME two processes the Docker Compose `split`
profile starts, without needing a Docker daemon in the build sandbox:

  * standalone sampler  ->  python -m clockwatch.sampler (the `sampler`
                            service command, same env vars and SQLite file)
  * web page             ->  python -m clockwatch.web with
                            CLOCKWATCH_EMBEDDED_SAMPLER=0 (the `clockwatch`
                            service plus docker-compose.split.yml override)
  * "立即采样"            ->  POST /api/sample on the real Flask server

Scenarios
---------
A. Two-route interleaving: the standalone sampler keeps sampling while 40
   concurrent manual POSTs hit the page; afterwards every evaluation row is
   checked against the two samples it links.
B. Deterministic late-old discard over the REAL HTTP path: a same-boot sample
   whose start time is 120 s in the future is committed through the shared
   pipeline, so the next live manual sample is a "late old reading"; the POST
   returns discarded=true and the reloaded original page renders the reason
   banner.
C. Process exit: SIGKILL the standalone sampler mid-run; a child driver dies
   with an SQLite transaction left open (os._exit); a follow-up `sampler
   --once` and the web page must both work from the last complete commit.

Run:  PYTHONPATH=<flask/pytest libs if needed> python3 scripts/verify_interleave.py
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.cookiejar import CookieJar
from pathlib import Path
from urllib import error as urlerror
from urllib import request

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from clockwatch.monitor import (  # noqa: E402
    CLOCK_BOOTTIME,
    clock_gettime_ns,
    make_sample,
    read_boot_id,
    take_sample,
)
from clockwatch.pipeline import ingest_sample  # noqa: E402
from clockwatch.store import Store  # noqa: E402

T = 50_000_000
EPOCH = 1_700_000_000_000_000_000

results: list[tuple[str, bool, str]] = []
_procs: list[tuple[subprocess.Popen, object]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, bool(ok), detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""),
          flush=True)
    return bool(ok)


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def tail(path: Path, lines: int = 40) -> str:
    try:
        return "\n".join(path.read_text(errors="replace").splitlines()[-lines:])
    except OSError:
        return "<no log>"


def base_env(db: str) -> dict:
    env = os.environ.copy()
    env.update({
        "CLOCKWATCH_DB": db,
        "CLOCKWATCH_THRESHOLD_MS": "50",
        "PYTHONUNBUFFERED": "1",
    })
    return env


def start_web(db: str, port: int, log_path: Path) -> subprocess.Popen:
    env = base_env(db)
    env.update({
        "CLOCKWATCH_HOST": "127.0.0.1",
        "CLOCKWATCH_PORT": str(port),
        "CLOCKWATCH_EMBEDDED_SAMPLER": "0",  # split topology: page + button only
    })
    log_fh = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "clockwatch.web"],
        cwd=str(REPO), env=env, stdout=log_fh, stderr=subprocess.STDOUT,
    )
    _procs.append((proc, log_fh))
    return proc


def start_sampler(db: str, log_path: Path, interval: str = "0.2") -> subprocess.Popen:
    log_fh = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "clockwatch.sampler",
         "--db", db, "--interval", interval, "--threshold-ms", "50"],
        cwd=str(REPO), env=base_env(db), stdout=log_fh, stderr=subprocess.STDOUT,
    )
    _procs.append((proc, log_fh))
    return proc


def stop_proc(proc: subprocess.Popen, grace: float = 6.0) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=grace)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def wait_health(port: int, proc: subprocess.Popen, log_path: Path,
                timeout: float = 45.0) -> None:
    url = f"http://127.0.0.1:{port}/healthz"
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"web exited early rc={proc.returncode}\n"
                               + tail(log_path))
        try:
            with request.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return
        except (urlerror.URLError, ConnectionError, OSError):
            time.sleep(0.3)
    raise TimeoutError(f"web did not become healthy on {port}\n" + tail(log_path))


def http_request(url: str, opener=None, method: str = "GET", payload: bytes | None = None):
    req = request.Request(url, data=payload, method=method)
    op = opener or request.build_opener()
    with op.open(req, timeout=15) as resp:
        raw = resp.read().decode()
        return resp.status, raw


def post_json(url: str, opener=None) -> tuple[int, dict]:
    status, raw = http_request(url, opener, "POST", b"")
    return status, json.loads(raw)


def link_invariants(db: str) -> tuple[int, int, list[str]]:
    """Recompute every evaluation interval from its linked two samples."""
    st = Store(db)
    bad: list[str] = []
    evs = st.recent_evaluations(limit=100000)
    for ev in evs:
        cur = st.get_sample(ev["sample_id"])
        base = st.get_sample(ev["baseline_id"]) if ev["baseline_id"] else None
        if cur is None:
            bad.append(f"eval {ev['id']}: current sample {ev['sample_id']} missing")
            continue
        if ev["change_lo_ns"] is not None and base is not None:
            expected = (cur.lo_ns - base.hi_ns, cur.hi_ns - base.lo_ns)
            if (ev["change_lo_ns"], ev["change_hi_ns"]) != expected:
                bad.append(
                    f"eval {ev['id']}: stored {ev['change_lo_ns']}.."
                    f"{ev['change_hi_ns']} vs linked recompute {expected[0]}..{expected[1]}")
    bid = st.get_baseline_sample_id()
    if bid is not None and st.get_sample(bid) is None:
        bad.append(f"baseline row points at missing sample {bid}")
    return len(evs), len(st.recent_samples(limit=100000)), bad


# ---- scenarios -----------------------------------------------------------

def scenario_interleave(root: Path) -> dict:
    print("\n=== Scenario A: standalone sampler + concurrent 立即采样 ===", flush=True)
    db = str(root / "A.sqlite3")
    port = free_port()
    web_log = root / "webA.log"
    sam_log = root / "samA.log"
    web = start_web(db, port, web_log)
    sam = start_sampler(db, sam_log, interval="0.2")
    summary: dict = {}
    try:
        wait_health(port, web, web_log)
        time.sleep(1.5)  # let the standalone route commit a few samples

        outcomes: list[tuple[int, dict]] = []
        lock = threading.Lock()

        def click(_i: int) -> None:
            try:
                status, data = post_json(f"http://127.0.0.1:{port}/api/sample")
                with lock:
                    outcomes.append((status, data))
            except Exception as exc:  # noqa: BLE001
                with lock:
                    outcomes.append((0, {"error": repr(exc)}))

        threads = [threading.Thread(target=click, args=(i,)) for i in range(40)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        time.sleep(1.0)

        ok_http = sum(1 for status, _ in outcomes if status == 200)
        check("A1: 40 concurrent manual POSTs all succeed", ok_http == 40,
              f"{ok_http}/40 HTTP 200")

        kinds: dict[str, int] = {}
        discarded_live = 0
        fields_ok = True
        for _status, data in outcomes:
            kinds[data.get("kind", "?")] = kinds.get(data.get("kind", "?"), 0) + 1
            if data.get("discarded"):
                discarded_live += 1
            if "baseline_sample_id" not in data or "current_sample" not in data:
                fields_ok = False
        check("A2: every manual response uses the shared pipeline payload", fields_ok,
              f"kinds={kinds}; live discards under contention={discarded_live}")
        summary["kinds"] = kinds
        summary["discarded_live"] = discarded_live

        status, html = http_request(f"http://127.0.0.1:{port}/")
        check("A3: original page renders under interleaving",
              status == 200 and "时钟偏移排查" in html
              and "实际比较的两笔样本" in html, f"HTTP {status}")

        n_evals, n_samples, bad = link_invariants(db)
        check("A4: all evaluation records match their actually-compared samples",
              not bad, f"evaluations={n_evals}, samples={n_samples}, mismatches={len(bad)}"
              + (f"; first={bad[0]}" if bad else ""))
        summary.update(n_evals=n_evals, n_samples=n_samples, mismatches=len(bad))
    finally:
        stop_proc(sam)
        stop_proc(web)
    return summary


def scenario_discard_on_page(root: Path) -> dict:
    print("\n=== Scenario B: deterministic late-old discard via real HTTP + page ===",
          flush=True)
    db = str(root / "B.sqlite3")
    port = free_port()
    web_log = root / "webB.log"
    web = start_web(db, port, web_log)
    try:
        wait_health(port, web, web_log)

        st = Store(db)
        boot = read_boot_id()
        s0 = take_sample("verify_seed")
        r0 = ingest_sample(st, s0, T)
        check("B0: seed baseline through shared pipeline",
              r0.kind == "baseline_reestablished" and r0.sample_id is not None,
              r0.message)

        # A same-boot sample that started 120 s LATER than the current
        # boottime is committed first; the live manual read (real boottime
        # now) is therefore the "late old reading".
        t1_future = clock_gettime_ns(CLOCK_BOOTTIME) + 120_000_000_000
        future = make_sample(boot, t1_future, t1_future + 80_000,
                             s0.center_ns + 1_000_000, "verify_future")
        rn = ingest_sample(st, future, T)
        check("B1: later-starting same-boot seed committed",
              not rn.discarded and rn.sample_id is not None,
              f"kind={rn.kind} id={rn.sample_id}")

        jar = CookieJar()
        opener = request.build_opener(request.HTTPCookieProcessor(jar))
        status, data = post_json(f"http://127.0.0.1:{port}/api/sample", opener)
        reason = data.get("discard_reason") or ""
        check("B2: 立即采样 POST reports the late-old discard",
              status == 200 and data.get("discarded") is True
              and data.get("kind") == "discarded" and "迟到的旧样本" in reason
              and data.get("superseded_by_sample_id") == rn.sample_id,
              f"HTTP {status}; reason={reason[:140]}")

        status, html = http_request(f"http://127.0.0.1:{port}/", opener)
        check("B3: reloaded original page shows the discard reason banner",
              status == 200 and "manual-notice" in html
              and "notice-discarded" in html and "迟到的旧样本已舍弃" in html
              and f"#{rn.sample_id}" in html,
              f"HTTP {status}")

        discards = Store(db).recent_discards(limit=10)
        check("B4: discard audit row links the superseding sample",
              any(d["superseded_by_sample_id"] == rn.sample_id for d in discards),
              f"discards={len(discards)}")

        # The discarded live sample must not have entered the samples table.
        st2 = Store(db)
        manual_t1 = data.get("current_sample", {}).get("t1_ms")
        rows = st2.recent_samples(limit=100)
        check("B5: discarded manual sample is not persisted as a sample",
              all(abs(s.t1_ns / 1e6 - manual_t1) > 0.001 for s in rows)
              if manual_t1 is not None else True,
              f"manual t1_ms={manual_t1}, samples={len(rows)}")
    finally:
        stop_proc(web)
    return {}


def crash_driver(db: str) -> int:
    """Child mode: open an ingestion transaction, insert a sample, die with
    SIGKILL-style exit BEFORE commit."""
    st = Store(db)
    ghost = make_sample(read_boot_id(), 9_999_999_999_999,
                        9_999_999_999_999 + 80_000, EPOCH, "crash-driver")
    with st.transaction() as conn:
        conn.execute(
            "INSERT INTO samples (boot_id,t1_ns,wall_ns,t2_ns,source,created_at)"
            " VALUES (?,?,?,?,?,?)",
            (ghost.boot_id, ghost.t1_ns, ghost.wall_ns, ghost.t2_ns,
             ghost.source, "crash-uncommitted"),
        )
        sys.stdout.write("crash-driver: insert in open tx, exiting via os._exit\n")
        sys.stdout.flush()
        os._exit(137)
    return 0  # pragma: no cover


def scenario_crash(root: Path) -> dict:
    print("\n=== Scenario C: sampler exit / mid-transaction death ===", flush=True)
    db = str(root / "C.sqlite3")
    sam_log = root / "samC.log"
    sam = start_sampler(db, sam_log, interval="0.05")
    try:
        time.sleep(1.6)  # many short commits
        sam.kill()       # SIGKILL: no graceful drain
        sam.wait(timeout=10)
        check("C1: standalone sampler killed with SIGKILL", sam.returncode == -9,
              f"rc={sam.returncode}")
    finally:
        stop_proc(sam)

    st = Store(db)
    n_evals, n_samples, bad = link_invariants(db)
    check("C2: DB consistent after kill -9 (last complete commits only)",
          n_evals > 0 and not bad,
          f"samples={n_samples}, evaluations={n_evals}, mismatches={len(bad)}"
          + (f"; {bad[0]}" if bad else ""))
    baseline_before = st.get_baseline_sample_id()

    # Child dies inside an open transaction.
    driver = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--crash-driver", db],
        cwd=str(REPO), env=os.environ.copy(),
        capture_output=True, text=True, timeout=30,
    )
    check("C3: crash driver terminated with status 137",
          driver.returncode == 137,
          (driver.stdout.strip() or driver.stderr.strip())[-200:])

    st2 = Store(db)
    with st2._connect() as conn:  # noqa: SLF001 (read-only check)
        ghost = conn.execute(
            "SELECT COUNT(*) FROM samples WHERE source='crash-driver'").fetchone()[0]
    check("C4: uncommitted insert rolled back after process death", ghost == 0,
          f"ghost rows={ghost}")
    check("C5: baseline is still the last complete commit",
          st2.get_baseline_sample_id() == baseline_before,
          f"before={baseline_before} after={st2.get_baseline_sample_id()}")

    # Next sampling process starts and evaluates against the persisted baseline.
    once = subprocess.run(
        [sys.executable, "-m", "clockwatch.sampler", "--db", db,
         "--once", "--threshold-ms", "50"],
        cwd=str(REPO), env=base_env(db),
        capture_output=True, text=True, timeout=30,
    )
    check("C6: next sampler --once completes from persisted state",
          once.returncode == 0,
          (once.stdout.strip()[-160:] or once.stderr.strip()[-160:]))

    st3 = Store(db)
    last_ev = st3.recent_evaluations(limit=1)[0]
    check("C7: next sample's evaluation references the persisted baseline",
          last_ev["baseline_id"] == baseline_before
          or last_ev["kind"] == "baseline_reestablished",
          f"last eval kind={last_ev['kind']} baseline_id={last_ev['baseline_id']} "
          f"expected={baseline_before}")

    # The page on this DB shows the last complete baseline.
    port = free_port()
    web_log = root / "webC.log"
    web = start_web(db, port, web_log)
    try:
        wait_health(port, web, web_log)
        status, html = http_request(f"http://127.0.0.1:{port}/")
        current_bid = st3.get_baseline_sample_id()
        check("C8: web page renders the last committed baseline",
              status == 200 and "当前基线" in html and str(current_bid) in html,
              f"HTTP {status}, baseline sample #{current_bid}")
    finally:
        stop_proc(web)
    return {"baseline_before": baseline_before}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="clockwatch interleaving verification")
    parser.add_argument("--crash-driver", metavar="DB",
                        help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if args.crash_driver:
        return crash_driver(args.crash_driver)

    root = Path(tempfile.mkdtemp(prefix="clockwatch-verify-"))
    print(f"verification workdir: {root}", flush=True)
    try:
        summary_a = scenario_interleave(root)
        scenario_discard_on_page(root)
        summary_c = scenario_crash(root)
    finally:
        for proc, log_fh in reversed(_procs):
            stop_proc(proc)
            try:
                log_fh.close()
            except OSError:
                pass

    passed = sum(1 for _, ok, _ in results if ok)
    failed = len(results) - passed
    print("\n" + "=" * 72)
    print(f"verify summary: {passed}/{len(results)} checks passed")
    print(f"scenario A live contention summary: {json.dumps(summary_a, ensure_ascii=False)}")
    print(f"scenario C baseline: {json.dumps(summary_c, ensure_ascii=False)}")
    print("logs kept in:", root)
    if failed:
        print("FAILED CHECKS:")
        for name, ok, detail in results:
            if not ok:
                print(f"  - {name}: {detail}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
