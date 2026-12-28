#!/usr/bin/env python3
"""R16 benchmark runner: 20 cold starts vs 20 annotation-based restores.

Pre-condition: the demo image is already pulled on the Vessi node and the
checkpoint named by --checkpoint already exists under /var/lib/vessi/checkpoints/.

Measures wall-clock seconds from `kubectl apply` submission to the first valid
HTTP 200 JSON response from GET /state. Reports median and p95 honestly,
including if restore is not faster than cold start.
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path


def run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, check=check, text=True, capture_output=True)


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(s[int(k)], 4)
    return round(s[f] + (s[c] - s[f]) * (k - f), 4)


def pod_manifest(name: str, image: str, warmup: str, checkpoint: str | None) -> str:
    annotations = ""
    if checkpoint:
        annotations = (
            "  annotations:\n"
            f'    vessi.dev/restore-from: "{checkpoint}"\n'
        )
    return f"""apiVersion: v1
kind: Pod
metadata:
  name: {name}
  namespace: default
{annotations}spec:
  restartPolicy: Never
  enableServiceLinks: false
  automountServiceAccountToken: false
  runtimeClassName: vessi
  nodeSelector:
    vessi.dev/runtime: "true"
  tolerations:
    - key: vessi.dev/runtime
      operator: Equal
      value: "true"
      effect: NoSchedule
  containers:
    - name: app
      image: {image}
      imagePullPolicy: IfNotPresent
      command: ["python3"]
      args: ["/srv/server.py"]
      workingDir: /srv
      env:
        - name: PORT
          value: "8080"
        - name: WARMUP_SECONDS
          value: "{warmup}"
      resources:
        requests:
          cpu: "1"
          memory: "512Mi"
        limits:
          cpu: "1"
          memory: "512Mi"
"""


def wait_for_state(pod_name: str, timeout_s: float) -> tuple[float, dict]:
    deadline = time.monotonic() + timeout_s
    probe = (
        "import urllib.request; "
        "print(urllib.request.urlopen('http://127.0.0.1:8080/state', timeout=2).read().decode())"
    )
    while time.monotonic() < deadline:
        res = run(
            ["kubectl", "exec", pod_name, "--", "python3", "-c", probe],
            check=False,
        )
        if res.returncode == 0:
            try:
                data = json.loads(res.stdout.strip())
                if data.get("ready") is True and data.get("token"):
                    return time.monotonic(), data
            except json.JSONDecodeError:
                pass
        time.sleep(0.1)
    raise TimeoutError(f"pod {pod_name} did not serve /state within {timeout_s}s")


def collect_hardware() -> dict[str, str]:
    info: dict[str, str] = {}
    for key, cmd in [
        ("git_commit", ["git", "rev-parse", "HEAD"]),
        ("uname", ["uname", "-a"]),
        ("lscpu", ["lscpu"]),
        ("memory", ["free", "-h"]),
    ]:
        res = run(cmd, check=False)
        info[key] = res.stdout.strip() if res.returncode == 0 else "unavailable"
    return info


def run_series(
    label: str,
    runs: int,
    image: str,
    warmup: str,
    checkpoint: str | None,
    expected_token: str | None,
    timeout_s: float,
) -> tuple[list[float], list[str]]:
    durations: list[float] = []
    tokens: list[str] = []
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(runs):
            name = f"bench-{label}-{i}"
            manifest = Path(tmp) / f"{name}.yaml"
            manifest.write_text(
                pod_manifest(name, image, warmup, checkpoint), encoding="utf-8"
            )
            run(["kubectl", "delete", "pod", name, "--ignore-not-found", "--wait=true"])
            t0 = time.monotonic()
            run(["kubectl", "apply", "-f", str(manifest)])
            try:
                t1, payload = wait_for_state(name, timeout_s)
                elapsed = round(t1 - t0, 4)
                tok = str(payload["token"])
                if expected_token and tok != expected_token:
                    raise RuntimeError(
                        f"R9 violation on {name}: token mismatch after restore"
                    )
                durations.append(elapsed)
                tokens.append(tok)
                print(f"[{label}] {i + 1}/{runs}: {elapsed:.4f}s", flush=True)
            finally:
                run(
                    ["kubectl", "delete", "pod", name, "--ignore-not-found", "--wait=true"],
                    check=False,
                )
    return durations, tokens


def main() -> int:
    parser = argparse.ArgumentParser(description="Vessi R16 cold vs restore benchmark")
    parser.add_argument("--runs", type=int, default=20)
    parser.add_argument("--image", default="docker.io/library/vessi-demo:1")
    parser.add_argument("--warmup", default="5")
    parser.add_argument("--checkpoint", default="warm-demo")
    parser.add_argument("--expected-token", default=None)
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--out", default="docs/evidence/r16_benchmark.json")
    args = parser.parse_args()

    cold, _ = run_series(
        "cold", args.runs, args.image, args.warmup, None, None, args.timeout
    )
    restore, _ = run_series(
        "restore",
        args.runs,
        args.image,
        args.warmup,
        args.checkpoint,
        args.expected_token,
        args.timeout,
    )

    result = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "runs_per_mode": args.runs,
        "image": args.image,
        "warmup_seconds": args.warmup,
        "checkpoint": args.checkpoint,
        "hardware": collect_hardware(),
        "cold_seconds": cold,
        "restore_seconds": restore,
        "summary": {
            "cold_median_s": percentile(cold, 50),
            "cold_p95_s": percentile(cold, 95),
            "restore_median_s": percentile(restore, 50),
            "restore_p95_s": percentile(restore, 95),
        },
    }

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result["summary"], indent=2))
    print(f"wrote {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
