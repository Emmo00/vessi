#!/usr/bin/env python3
"""R16 benchmark runner: 20 cold starts vs 20 annotation-based restores.

Queries http://<podIP>:8080/state directly from the Vessi node (verified
reachable in Spike S3) and measures wall-clock seconds from `kubectl apply`
to the first HTTP 200 JSON /state response.
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
import tempfile
import time
import urllib.request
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


def cleanup_stopped_sandboxes(socket_path: str) -> None:
    res = run(
        [
            "sudo",
            "crictl",
            "--runtime-endpoint",
            f"unix://{socket_path}",
            "pods",
            "--state",
            "NotReady",
            "-q",
        ],
        check=False,
    )
    if res.returncode == 0:
        for sbx in res.stdout.split():
            if sbx.strip():
                run(
                    [
                        "sudo",
                        "crictl",
                        "--runtime-endpoint",
                        f"unix://{socket_path}",
                        "rmp",
                        sbx.strip(),
                    ],
                    check=False,
                )


def load_template(path: Path, name: str, checkpoint: str | None) -> str:
    text = path.read_text(encoding="utf-8")
    # Replace metadata.name cleanly while preserving container spec verbatim.
    out_lines: list[str] = []
    in_meta = False
    replaced_name = False
    for line in text.splitlines():
        if line == "metadata:":
            in_meta = True
            out_lines.append(line)
            continue
        if in_meta and line and not line.startswith(" "):
            in_meta = False
        if in_meta and not replaced_name and line.startswith("  name: "):
            out_lines.append(f"  name: {name}")
            replaced_name = True
            continue
        if checkpoint and line.startswith("    vessi.dev/restore-from: "):
            out_lines.append(f"    vessi.dev/restore-from: {checkpoint}")
            continue
        out_lines.append(line)
    return "\n".join(out_lines) + "\n"


def wait_for_state(pod_name: str, timeout_s: float) -> tuple[float, dict]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        ip_res = run(
            [
                "kubectl",
                "get",
                "pod",
                pod_name,
                "-o",
                "jsonpath={.status.podIP}",
            ],
            check=False,
        )
        pod_ip = ip_res.stdout.strip() if ip_res.returncode == 0 else ""
        if pod_ip:
            try:
                with urllib.request.urlopen(
                    f"http://{pod_ip}:8080/state", timeout=1.5
                ) as resp:
                    if resp.status == 200:
                        data = json.loads(resp.read().decode("utf-8"))
                        if data.get("ready") is True and data.get("token"):
                            return time.monotonic(), data
            except Exception:
                pass
        time.sleep(0.1)
    raise TimeoutError(f"pod {pod_name} did not serve /state within {timeout_s}s")


def collect_hardware() -> dict[str, str]:
    info: dict[str, str] = {}
    for key, cmd in [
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
    template: Path,
    checkpoint: str | None,
    expected_token: str | None,
    socket_path: str,
    timeout_s: float,
) -> list[float]:
    durations: list[float] = []
    with tempfile.TemporaryDirectory() as tmp:
        for i in range(runs):
            name = f"bench-{label}-{i}"
            manifest = Path(tmp) / f"{name}.yaml"
            manifest.write_text(
                load_template(template, name, checkpoint), encoding="utf-8"
            )
            run(["kubectl", "delete", "pod", name, "--ignore-not-found", "--wait=true"])
            cleanup_stopped_sandboxes(socket_path)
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
                print(f"[{label}] {i + 1}/{runs}: {elapsed:.4f}s", flush=True)
            finally:
                run(
                    ["kubectl", "delete", "pod", name, "--ignore-not-found", "--wait=true"],
                    check=False,
                )
                cleanup_stopped_sandboxes(socket_path)
    return durations


def main() -> int:
    parser = argparse.ArgumentParser(description="Vessi R16 cold vs restore benchmark")
    parser.add_argument("--runs", type=int, default=20)
    parser.add_argument("--cold-manifest", default="demo/manifests/cold-pod.yaml")
    parser.add_argument("--restore-manifest", default="demo/manifests/restore-pod.yaml")
    parser.add_argument("--checkpoint", default="warm-demo")
    parser.add_argument("--expected-token", default=None)
    parser.add_argument("--socket", default="/run/vessi/vessid.sock")
    parser.add_argument("--commit", default="unknown")
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--out", default="docs/evidence/r16_benchmark.json")
    args = parser.parse_args()

    cold = run_series(
        "cold",
        args.runs,
        Path(args.cold_manifest),
        None,
        None,
        args.socket,
        args.timeout,
    )
    restore = run_series(
        "restore",
        args.runs,
        Path(args.restore_manifest),
        args.checkpoint,
        args.expected_token,
        args.socket,
        args.timeout,
    )

    result = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "commit": args.commit,
        "runs_per_mode": args.runs,
        "checkpoint": args.checkpoint,
        "image": "docker.io/library/python:3.13-alpine",
        "warmup_seconds": 5,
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
