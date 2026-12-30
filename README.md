# Vessi

**Vessi** is a Rust-based Kubernetes container runtime that makes applications start faster by restoring them from snapshots with their memory already loaded.

Instead of booting every pod from scratch, Vessi runs single-container Kubernetes pods inside [Virtax](https://github.com/boxd-sh/virtax) microVMs. It can checkpoint a running pod and use that snapshot to launch a new pod with its previous in-memory state intact.

> **Status:** **3 consecutive clean live E2E runs (R1–R14 + S3 pod-to-pod)** passed on EC2 (`virtax 0.1.26`, stock Kubernetes `v1.38.0`, commit `1f1db11`). **R16** benchmark measured on `b25239a` (20 runs each, token verified on all 20 restores). `critest v1.38.0` run recorded on `b25239a` (**not** full CRI conformant; `StopContainer` idempotency and `PodSandbox` metadata uniqueness were subsequently fixed in `1f1db11`). Demo video script ready at [docs/demo-script.md](docs/demo-script.md); recording pending.

## How it works

Vessi implements Kubernetes CRI v1, providing the runtime and image services that allow a stock Kubernetes `v1.38.0` kubelet to manage Vessi workloads through a `RuntimeClass`. It provides checkpoint and restore through `vessictl` and a Kubernetes pod annotation (`vessi.dev/restore-from`), without requiring patches to Kubernetes or Virtax.

Under the hood, Vessi uses Virtax's public Rust SDK (`virtax = "=0.1.24"` against a `0.1.26` cluster):

- **Images & disks:** `disks().from_image(...)` pulls OCI images into labelled base disks; `disk().copy()` clones either the base disk (cold boot) or a saved point's boot disk (warm restore).
- **Checkpointing:** `machine().capture()` saves a running microVM to a Virtax **point** and waits for `point().ready()` while keeping the source pod running. Checkpoint manifests (`manifest.json`) store SHA-256 hashes of environment variables (`env_hashes`) — never plaintext secrets.
- **Warm restore:** `machines().create_from_point(...)` launches a new microVM from the saved point with a fresh machine identity and routable pod IP while preserving application memory. Bad or mismatched restore specs fail explicitly instead of silently falling back to a cold boot.
- **Logs, probes & lifecycle:** `machine().logs()`, `machine().exec()`, and `machine().watch()` power `kubectl logs`, readiness probes, and exit-code reporting; startup reconciliation cleans up orphan machines and disks after daemon restarts.

Workspace crates: `vessi-cri` (vendored CRI `v1.38.0` proto + log formatter), `vessi-backend` (`VirtaxBackend` trait, `RealVirtaxBackend`, `FakeVirtaxBackend`), `vessi-core` (state store, R14 validation, checkpoint manifest), `vessi-daemon` (`vessid`), `vessi-ctl` (`vessictl`).

## Measured results

On an AWS EC2 instance (`Intel(R) Xeon(R) Platinum 8488C`, 2 vCPUs, 7.6 GiB RAM, nested KVM/VT-x, Ubuntu 26.04.1 LTS, kernel `7.0.0-1021-aws`, `virtax 0.1.26`, Kubernetes `v1.38.0`, commit `b25239a287d5bcd280cf0391bf93b69d8107f08a`), using 20 runs each of a `docker.io/library/python:3.13-alpine` HTTP server with a **5 s** synthetic warmup:

| Mode | Runs | Median | p95 |
| --- | ---: | ---: | ---: |
| Cold start (+ 5 s app warmup) | 20 | **6.9015 s** | **6.9827 s** |
| Warm restore (`vessi.dev/restore-from: warm-demo`) | 20 | **0.4759 s** | **0.5090 s** |

- After accounting for the cold-start test's 5-second application warm-up, the startup comparison shows approximately **4× faster restoration** (`0.476 s` vs `~1.90 s`), and **~14.5× faster** end-to-end with warmup included.
- The same randomly generated in-memory token survived all **20/20 restores**.
- Three consecutive clean live end-to-end runs passed the implemented R1–R14 checks (plus `S3_POD_TO_POD=REACHABLE`).
- Vessi also handles container logs, execution and readiness probes, exit codes, resource cleanup, and daemon recovery (`kill -9 vessid`).

Raw data & hardware details: [docs/evidence/r16_benchmark.json](docs/evidence/r16_benchmark.json).

## Current limitations

- **Single-container scope:** Multi-container and init pods, user volumes (including service account tokens), host networking, host ports, live pod migration, cross-node restore, `Pod.spec.restoreFrom`, and streaming `Exec`/`Attach`/`PortForward` are explicitly rejected or out of scope.
- **Not full CRI conformant:** `critest v1.38.0` (on `b25239a`) reports **41 passed, 75 failed, and 53 skipped** tests (116 executed). Known gaps include incomplete OCI image metadata/multi-tag tracking (7 specs), unimplemented Linux security context/AppArmor/Seccomp/sysctl/OOM semantics (33 specs), and out-of-scope volumes/mounts/multi-container/streaming. (`PodSandbox` metadata uniqueness and `StopContainer` idempotency on unknown IDs were subsequently fixed in `1f1db11` with contract tests; `critest` has not yet been re-run on `1f1db11`.) See [docs/conformance.md](docs/conformance.md).
- **Clone safety:** Restored workloads inherit their snapshot's memory verbatim, so applications must account for things like existing open connections, secrets/tokens, and random-number generator state (snapshot before creating per-instance secrets or client connections).
- **Prior art:** Vessi is not the first microVM Kubernetes CRI runtime (see e.g. a3s-box, Pullrun). Its contribution is wiring Kubernetes CRI `CheckpointPod`/`RestorePod` and warm annotation-based memory restore directly onto Virtax points.

**The goal:** make restoring a pre-initialized workload a practical alternative to repeatedly starting applications from scratch, using Kubernetes and microVM snapshots.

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
