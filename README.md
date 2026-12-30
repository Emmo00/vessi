# Vessi

Kubernetes pods that resume warm, with their memory already loaded, built on [virtax](https://github.com/boxd-sh/virtax).

> **Status:** **3 consecutive clean live E2E runs (R1–R14 + S3 pod-to-pod)** passed on EC2 (`virtax 0.1.26`, stock Kubernetes `v1.38.0`, commit `1f1db11`). **R16** benchmark measured on `b25239a` (20 runs each, token verified on all 20 restores). `critest v1.38.0` run recorded on `b25239a` (**not** full CRI conformant; `StopContainer` idempotency and `PodSandbox` metadata uniqueness were subsequently fixed in `1f1db11`). Demo video script ready at [docs/demo-script.md](docs/demo-script.md); recording pending.

## Measured Results (R16)

Measured on EC2 `vessi-ec2` (`Intel(R) Xeon(R) Platinum 8488C`, 2 vCPU, 7.6 GiB RAM, nested KVM/VT-x, Ubuntu 26.04.1 LTS, kernel `7.0.0-1021-aws`, `virtax 0.1.26`, Kubernetes `v1.38.0`, commit `b25239a287d5bcd280cf0391bf93b69d8107f08a`).
Workload: `docker.io/library/python:3.13-alpine` HTTP server with a **5 s** synthetic warmup that populates a 1M-item in-memory table and generates a random 32-hex-char token. Timing measures wall-clock seconds from `kubectl apply` to the first HTTP 200 `/state` JSON response (`expected-token` verified identical on all 20 restores).

| Mode | Runs | Median | p95 |
| --- | ---: | ---: | ---: |
| Cold boot + 5 s warmup | 20 | **6.9015 s** | **6.9827 s** |
| Warm restore (`vessi.dev/restore-from: warm-demo`) | 20 | **0.4759 s** | **0.5090 s** |

Raw data & hardware details: [docs/evidence/r16_benchmark.json](docs/evidence/r16_benchmark.json).  
Note: roughly 5.0 s of the 6.90 s cold time is the app's synthetic warmup and ~1.90 s is VM/K8s cold boot; even excluding warmup, warm restore (`0.476 s`) is ~4.0× faster than cold boot (`~1.90 s`), and ~14.5× faster end-to-end with the 5 s warmup included.

## Architecture

Vessi runs as a Kubernetes CRI runtime daemon (`vessid`) plus a control CLI (`vessictl`):

- **`vessid`** (Rust/`tonic`): serves CRI v1 (`v1.38.0`) `RuntimeService` and `ImageService` over `/run/vessi/vessid.sock`, translating single-container pods into virtax microVMs via the public `virtax` Rust SDK (`=0.1.24`). Persists node state atomically in `/var/lib/vessi/state.json` and reconciles orphan machines/disks on startup.
- **`vessictl`**: calls CRI `CheckpointPod`, `RestorePod`, and inspects on-disk `manifest.json` checkpoints (which store SHA-256 `env_hashes`, never plaintext secrets).
- **Two restore entry points** (because stock Kubernetes `v1.38.0` kubelet does not drive `CheckpointPod`, `RestorePod`, or `Pod.spec.restoreFrom`):
  1. Direct CRI API via `vessictl checkpoint` / `vessictl restore`.
  2. Pod annotation `vessi.dev/restore-from: <name>` resolving `/var/lib/vessi/checkpoints/<name>/manifest.json` with strict compatibility checks and no silent fallback to cold boot.

Workspace crates: `vessi-cri` (vendored CRI `v1.38.0` proto + log formatter), `vessi-backend` (`VirtaxBackend` trait, `RealVirtaxBackend`, `FakeVirtaxBackend`), `vessi-core` (state store, R14 validation, checkpoint manifest), `vessi-daemon` (`vessid`), `vessi-ctl` (`vessictl`).

## Reproducing

Prerequisites: Linux host with `/dev/kvm`, `virtax 0.1.26` single-node cluster (`ctl-0`, `ingress-0`, `worker-0`, **no Docker**), Rust `1.101.0` (WSL/Linux), stock Kubernetes `v1.38.0` binaries (`kube-apiserver`, `kube-controller-manager`, `kube-scheduler`, `kubelet`, `kubectl`, `etcd`, `crictl`/`critest v1.38.0`).

1. Build and run unit/contract tests locally:
   ```sh
   make check   # rustfmt --check, clippy -D warnings, 20 unit/contract tests
   make build   # build vessid and vessictl
   ```
2. Configure `vessi-kubelet` on the worker node with `KubeletConfiguration`:
   ```yaml
   cgroupDriver: systemd
   containerRuntimeEndpoint: unix:///run/vessi/vessid.sock
   cgroupsPerQOS: false          # required: virtax VMs run outside host systemd pod slices
   enforceNodeAllocatable: []    # required when cgroupsPerQOS is false
   ```
   Taint the node `vessi.dev/runtime=true:NoSchedule`, label `vessi.dev/runtime=true`, and create `RuntimeClass` `vessi` (`handler: vessi`).
3. Start `vessid` with `VIRTAX_API` and `VIRTAX_API_KEY` set (never commit keys).
4. Run the live suite, benchmark, and `critest`:
   ```sh
   VIRTAX_API=<addr> VIRTAX_API_KEY=<key> KUBECONFIG=~/.kube/config bash tests/e2e/run_e2e.sh
   python3 tests/e2e/bench_r16.py --runs 20 --checkpoint warm-demo --expected-token "$(cat /tmp/vessi-warm-token.txt)"
   sudo critest --runtime-endpoint unix:///run/vessi/vessid.sock --image-endpoint unix:///run/vessi/vessid.sock
   ```

## Evidence & Documentation

- [Spikes S1–S5](docs/spikes.md) (all 5 **pass**, including `S3_POD_TO_POD=REACHABLE`)
- [Conformance & `critest` breakdown](docs/conformance.md) (`41 Passed | 75 Failed | 0 Pending | 53 Skipped` on `critest v1.38.0`)
- [Live E2E logs — 3 consecutive passes on `1f1db11`](docs/evidence/e2e-20261230T174415Z.log): [run 1](docs/evidence/e2e-20261230T174415Z.log), [run 2](docs/evidence/e2e-20261230T175027Z.log), [run 3](docs/evidence/e2e-20261230T175639Z.log) (plus earlier `b25239a` [log](docs/evidence/e2e-20261230T130418Z.log))
- [Demo video script (2:30)](docs/demo-script.md)
- [R16 benchmark JSON](docs/evidence/r16_benchmark.json)
- [`critest v1.38.0` raw log](docs/evidence/critest.log)

## Known Limits & Clone Safety

- **Out of scope by design (explicitly rejected):** multi-container/init pods, user volumes (including service account tokens), `hostNetwork`, host ports, live pod migration, cross-node restore, `Pod.spec.restoreFrom`, streaming `Exec`/`Attach`/`PortForward`, and edits to virtax or Kubernetes source.
- **Clone safety:** restored pods inherit the parent microVM's memory verbatim — including in-memory secrets/tokens, PRNG state, and any open network connections at capture time. Only snapshot workloads before they open client connections or generate per-instance cryptographic material (or re-seed/re-authenticate on resume).
- **Not full CRI conformant:** `critest v1.38.0` (on `b25239a`) passed 41/116 executed specs; known gaps include incomplete OCI image metadata/multi-tag tracking (7 specs), unimplemented Linux security context/AppArmor/Seccomp/sysctl/OOM semantics (33 specs), and out-of-scope volumes/mounts/multi-container/streaming. (`PodSandbox` metadata uniqueness and `StopContainer` idempotency on unknown IDs were subsequently fixed in `1f1db11` with contract tests; `critest` has not yet been re-run on `1f1db11`.) See [docs/conformance.md](docs/conformance.md).
- **Prior art:** Vessi is not the first microVM Kubernetes CRI runtime (see e.g. a3s-box, Pullrun). Its contribution is wiring Kubernetes CRI `CheckpointPod`/`RestorePod` and warm annotation-based memory restore directly onto virtax points.
