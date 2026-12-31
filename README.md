# Vessi

**Vessi** is a Rust-based Kubernetes container runtime that makes applications start faster by restoring them from snapshots with their memory already loaded.

Instead of booting every pod from scratch, Vessi runs single-container Kubernetes pods inside [Virtax](https://github.com/boxd-sh/virtax) microVMs. It can checkpoint a running pod and use that snapshot to launch a new pod with its previous in-memory state intact.

**Demo video:** https://youtu.be/9qxbhKxVQBU

> **Status:** **3 consecutive clean live E2E runs (R1–R14 + S3 pod-to-pod)** passed on EC2 (`virtax 0.1.26`, stock Kubernetes `v1.38.0`, commit `1f1db11`). **R16** benchmark measured on `b25239a` (20 runs each, token verified on all 20 restores). `critest v1.38.0` run recorded on `b25239a` (**not** full CRI conformant; `StopContainer` idempotency and `PodSandbox` metadata uniqueness were subsequently fixed in `1f1db11`). Demo video recorded at <https://youtu.be/9qxbhKxVQBU>.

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

## Quick start (copy-pasteable)

### Prerequisites

- **Build machine:** Linux or WSL with **Rust `1.101.0`** (`protoc` is vendored via `protoc-bin-vendored`).
- **Worker / test node:** Linux x86-64 with `/dev/kvm`, running:
  - A **[Virtax](https://docs.virtax.dev)** `0.1.26` cluster (e.g. single-node `ctl-0`, `ingress-0`, `worker-0`) and the `vx` CLI. Follow the official Virtax installation docs at <https://docs.virtax.dev> to install the cluster and get your `VIRTAX_API` address and `VIRTAX_API_KEY`.
  - **Do not install Docker** on the Virtax host — Docker sets iptables `FORWARD` policy to `DROP`, which breaks Virtax microVM egress.
  - Stock **Kubernetes `v1.38.0`** binaries (`kube-apiserver`, `kube-controller-manager`, `kube-scheduler`, `kubelet`, `kubectl`), `etcd`, and `cri-tools v1.38.0` (`crictl`, `critest`).

### 1. Clone, test, build, and install

```sh
git clone https://github.com/Emmo00/vessi.git
cd vessi

make check   # rustfmt --check, clippy -D warnings, 20 unit/contract tests
make build   # builds target/debug/vessid and target/debug/vessictl

# Install both binaries onto the worker node's PATH:
sudo install -m 755 target/debug/vessid /usr/local/bin/vessid
sudo install -m 755 target/debug/vessictl /usr/local/bin/vessictl
```

### 2. Start `vessid`

Run on the Kubernetes worker node (replace `<virtax-api-ip>` and `<api-key>` with your Virtax credentials; never commit API keys):

```sh
sudo env VIRTAX_API=<virtax-api-ip> VIRTAX_API_KEY=<api-key> \
  vessid \
  --socket /run/vessi/vessid.sock \
  --state-dir /var/lib/vessi \
  --node-name vessi-node \
  --network vessi-pods
```

*(To try CRI and kubelet registration without a Virtax cluster, add `--fake` to use the in-memory fake backend instead of setting `VIRTAX_API` / `VIRTAX_API_KEY`.)*

### 3. Configure stock `kubelet` v1.38.0 & create `RuntimeClass`

Include these required fields in your `kubelet-config.yaml` (because Virtax microVMs run outside host systemd pod slices, `cgroupsPerQOS: false` and `enforceNodeAllocatable: []` are required on systemd hosts — otherwise kubelet kills running pods right after `ContainerStarted`):

```yaml
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cgroupDriver: systemd
containerRuntimeEndpoint: unix:///run/vessi/vessid.sock
cgroupsPerQOS: false
enforceNodeAllocatable: []
```

Start `kubelet` with the matching taint and label:

```sh
sudo kubelet \
  --hostname-override=vessi-node \
  --node-ip=<node-ip> \
  --root-dir=/var/lib/vessi-kubelet \
  --kubeconfig=/etc/vessi-k8s/kubelet.kubeconfig \
  --config=/etc/vessi-k8s/kubelet-config.yaml \
  --register-with-taints=vessi.dev/runtime=true:NoSchedule \
  --node-labels=vessi.dev/runtime=true
```

Register the `vessi` `RuntimeClass` and verify the node is `Ready`:

```sh
kubectl apply -f - <<'EOF'
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata:
  name: vessi
handler: vessi
EOF

kubectl get node vessi-node -o wide
# Expect: STATUS=Ready  VERSION=v1.38.0  CONTAINER-RUNTIME=vessi://0.1.0
```

### 4. Use Vessi: cold pod → checkpoint → warm restore

```sh
# 1. Start a cold pod (5 s synthetic warmup populates an in-memory table + random token)
kubectl apply -f demo/manifests/cold-pod.yaml
kubectl wait --for=condition=Ready pod/vessi-demo-cold --timeout=60s
IP1=$(kubectl get pod vessi-demo-cold -o jsonpath='{.status.podIP}')
curl -sS "http://${IP1}:8080/state"

# 2. Checkpoint the running pod without stopping it (via CRI CheckpointPod)
SBX=$(sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock pods --name vessi-demo-cold -q)
sudo mkdir -p /var/lib/vessi/checkpoints/warm-demo
sudo vessictl checkpoint "$SBX" --output /var/lib/vessi/checkpoints/warm-demo --timeout 60
sudo vessictl inspect /var/lib/vessi/checkpoints/warm-demo | head -n 20
curl -sS "http://${IP1}:8080/healthz"   # prints "ok"

# 3. Restore a second pod warm using the pod annotation (same token, new IP & microVM)
kubectl apply -f demo/manifests/restore-pod.yaml
kubectl wait --for=condition=Ready pod/vessi-demo-restore --timeout=30s
IP2=$(kubectl get pod vessi-demo-restore -o jsonpath='{.status.podIP}')
curl -sS "http://${IP2}:8080/state"

# 4. Clean up both pods
kubectl delete pod vessi-demo-restore vessi-demo-cold --wait=true
```

### 5. Run the automated E2E suite, benchmark, and `critest`

```sh
# Full live E2E suite (R1–R14 + S3 pod-to-pod)
VIRTAX_API=<virtax-api-ip> VIRTAX_API_KEY=<api-key> KUBECONFIG=~/.kube/config \
  bash tests/e2e/run_e2e.sh

# R16 cold vs restore benchmark (20 runs each; requires warm-demo from run_e2e.sh or step 4)
python3 tests/e2e/bench_r16.py \
  --runs 20 \
  --checkpoint warm-demo \
  --expected-token "$(cat /tmp/vessi-warm-token.txt)"

# CRI validation suite (do not pass --parallel=1 on cri-tools v1.38.0)
sudo critest \
  --runtime-endpoint unix:///run/vessi/vessid.sock \
  --image-endpoint unix:///run/vessi/vessid.sock \
  --ginkgo.no-color --ginkgo.fail-fast=false | tee docs/evidence/critest.log
```

## Evidence & Documentation

- [Spikes S1–S5](docs/spikes.md) (all 5 **pass**, including `S3_POD_TO_POD=REACHABLE`)
- [Conformance & `critest` breakdown](docs/conformance.md) (`41 Passed | 75 Failed | 0 Pending | 53 Skipped` on `critest v1.38.0`)
- [Live E2E logs — 3 consecutive passes on `1f1db11`](docs/evidence/e2e-20261230T174415Z.log): [run 1](docs/evidence/e2e-20261230T174415Z.log), [run 2](docs/evidence/e2e-20261230T175027Z.log), [run 3](docs/evidence/e2e-20261230T175639Z.log) (plus earlier `b25239a` [log](docs/evidence/e2e-20261230T130418Z.log))
- [Demo video](https://youtu.be/9qxbhKxVQBU) & [recording script (2:30)](docs/demo-script.md)
- [R16 benchmark JSON](docs/evidence/r16_benchmark.json)
- [`critest v1.38.0` raw log](docs/evidence/critest.log)
