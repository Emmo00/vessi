# Vessi Conformance & Spec Checklist

Checked against:
- **CRI proto:** Kubernetes `v1.38.0` (`staging/src/k8s.io/cri-api/pkg/apis/runtime/v1/api.proto`), vendored unchanged at [proto/cri/v1/api.proto](../proto/cri/v1/api.proto) (SHA-256 `7F9B70931A4D89D0538ED52A73AFEF19052CA96E34DCDD723B30AEE09AF512CC`).
- **KEP-5823:** <https://www.kubernetes.dev/resources/keps/5823/> (verified 27 Dec 2026: stock kubelet `v1.38.0` does **not** drive `CheckpointPod`, `RestorePod`, or `spec.restoreFrom`).
- **virtax Rust SDK:** `virtax = "=0.1.24"` (crates.io, public API only).
- **critest (`cri-tools` v1.38.0):** **41 passed / 75 failed / 0 pending / 53 skipped** (116 of 169 specs ran in 372.2s on `vessi-ec2`; raw output at [docs/evidence/critest.log](evidence/critest.log)). **Vessi is NOT full CRI conformant** — see Section 4 for every failure category.

Do **not** claim CRI conformance until the full `critest` suite passes.

---

## 1. CRI `v1.38.0` RPC Matrix (46 RPCs)

### `RuntimeService` (37 RPCs)

| RPC | Line | Status | Notes | Test |
| --- | ---: | --- | --- | --- |
| `Version` | 26 | implemented | Returns `runtime_name="vessi"`, `runtime_api_version="v1"` | S5 (pending E2E) |
| `RunPodSandbox` | 30 | implemented | Validates handler, hostNetwork, hostPort, and `vessi.dev/restore-from` manifest | `test_r2_r3_*`, `test_r12_*`, `test_r14_*` |
| `StopPodSandbox` | 40 | implemented | Idempotent; stops backing machine(s) and marks `NotReady` | `test_r2_r3_*`, `test_r15_*` |
| `RemovePodSandbox` | 45 | implemented | Idempotent; stops/removes machines & boot disks | `test_r2_r3_*`, `test_r15_*` |
| `PodSandboxStatus` | 48 | implemented | Reports `network.ip` once machine starts | `test_r2_r3_*`, `test_r12_r13_*` |
| `ListPodSandbox` | 50 | implemented | Supports `id`, `state`, and `label_selector` filters | `test_r11_*`, `test_r12_*` |
| `StreamPodSandboxes` | 63 | unimplemented | Returns `Unimplemented` | — |
| `CreateContainer` | 66 | implemented | Single-container only; rejects user mounts (allows kubelet's 4 built-in paths `/dev/termination-log`, `/etc/hosts`, `/etc/hostname`, `/etc/resolv.conf`, which are not bind-mounted into the virtax microVM); handles annotation restore | `test_r2_r3_*`, `test_r12_r13_*`, `test_r14_*` |
| `StartContainer` | 68 | implemented | Launches from OCI disk or point; spawns log pump + exit watcher | `test_r2_r3_*`, `test_r4_r5_*`, `test_r10_*` |
| `StopContainer` | 74 | implemented | Idempotent; forces stop when `timeout <= 0` | `test_r2_r3_*`, `test_r15_*` |
| `RemoveContainer` | 79 | implemented | Idempotent; removes machine + boot disk (`RemoveDisks::All`) | `test_r2_r3_*`, `test_r15_*` |
| `ListContainers` | 81 | implemented | Supports `id`, `state`, `pod_sandbox_id`, `label_selector` | `vessictl checkpoint` |
| `StreamContainers` | 94 | unimplemented | Returns `Unimplemented` | — |
| `ContainerStatus` | 97 | implemented | Reports state, timestamps, `exit_code`, `log_path`, `image_ref` | `test_r4_r5_*`, `test_r6_*`, `test_r10_*` |
| `UpdateContainerResources` | 100 | unimplemented | Returns `Unimplemented` | — |
| `ReopenContainerLog` | 106 | implemented | Signals log pump to reopen file handle | `test_r4_r5_*` |
| `ExecSync` | 109 | implemented | Delegates to virtax `machine.exec` with optional timeout | `test_r4_r5_*` |
| `Exec` | 111 | unimplemented | Streaming `kubectl exec` is a stretch goal | — |
| `Attach` | 113 | unimplemented | Returns `Unimplemented` | — |
| `PortForward` | 115 | unimplemented | Returns `Unimplemented` | — |
| `ContainerStats` | 119 | unimplemented | Returns `Unimplemented` | — |
| `ListContainerStats` | 121 | implemented | Returns empty list (minimal stub for kubelet) | — |
| `StreamContainerStats` | 135 | unimplemented | Returns `Unimplemented` | — |
| `PodSandboxStats` | 139 | unimplemented | Returns `Unimplemented` | — |
| `ListPodSandboxStats` | 141 | implemented | Returns empty list (minimal stub for kubelet) | — |
| `StreamPodSandboxStats` | 155 | unimplemented | Returns `Unimplemented` | — |
| `UpdateRuntimeConfig` | 158 | implemented | No-op returning `Ok` | — |
| `Status` | 161 | implemented | Reports `RuntimeReady=true`, `NetworkReady=true`, handler `vessi` | S5 (pending E2E) |
| `CheckpointContainer` | 164 | rejected | Returns `Unimplemented` (use `CheckpointPod`) | — |
| `CheckpointPod` | 175 | implemented | Captures ready point, writes atomic `manifest.json`, honours deadline | `test_r7_*`, `test_r8_*` |
| `RestorePod` | 183 | implemented | Strict compatibility check, returns `CREATED`, cleans up on error | `test_r10_*`, `test_r11_*` |
| `GetContainerEvents` | 186 | unimplemented | Returns `Unimplemented` | — |
| `ListMetricDescriptors` | 193 | implemented | Returns empty list | — |
| `ListPodSandboxMetrics` | 196 | implemented | Returns empty list | — |
| `StreamPodSandboxMetrics` | 210 | unimplemented | Returns `Unimplemented` | — |
| `RuntimeConfig` | 219 | implemented | Returns empty `RuntimeConfigResponse` | — |
| `UpdatePodSandboxResources` | 226 | unimplemented | Returns `Unimplemented` | — |

### `ImageService` (9 RPCs)

| RPC | Line | Status | Notes | Test |
| --- | ---: | --- | --- | --- |
| `ListImages` | 232 | implemented | Filters by `id` or `image_ref` | — |
| `StreamImages` | 245 | unimplemented | Returns `Unimplemented` | — |
| `ImageStatus` | 249 | implemented | Matches by `disk.id` or `image_ref` | — |
| `PullImage` | 251 | implemented | Maps to virtax OCI image disk (`vessi.dev/image-ref` label); idempotent | `test_r2_r3_*`, `test_r15_*` |
| `PullSecurityProfile` | 268 | rejected | Returns `Unimplemented` with `SecurityProfileInvalid` prefix | — |
| `ListSecurityProfiles` | 272 | rejected | Returns `Unimplemented` with `SecurityProfileInvalid` prefix | — |
| `RemoveSecurityProfile` | 279 | rejected | Returns `Unimplemented` with `SecurityProfileInvalid` prefix | — |
| `RemoveImage` | 290 | implemented | Idempotent; removes base disk and state entry | `test_r15_*` |
| `ImageFsInfo` | 293 | implemented | Reports state dir mountpoint (stub `used_bytes=0`) | — |

---

## 2. `CheckpointPod` & `RestorePod` "Must" Checklist

From the proto comments in `proto/cri/v1/api.proto`:

| RPC | Requirement ("must") | Status | Evidence / Gap |
| --- | --- | --- | --- |
| `CheckpointPod` | Caller must set a deadline; fail if missing/exceeded | contract pass | `test_r8_checkpoint_failure_and_deadline_leave_pod_running` |
| `CheckpointPod` | `output_path` must be absolute, existing, empty dir; must not remove dir | contract pass | `validate_empty_checkpoint_output_dir`, `test_r8_*` |
| `CheckpointPod` | Must not write outside `output_path`; remove partial artifacts on error | contract pass | Atomic write + `cleanup_partial_manifest_files`, `test_r8_*` |
| `CheckpointPod` | `container_ids` must be non-empty, unique, belong to sandbox, and be running | contract pass | Checked in `checkpoint_pod` |
| `CheckpointPod` | Pause before capture, keep paused during capture, resume on success/error/deadline | partial (delegated) | virtax `machine.capture` pauses and resumes atomically per VM; single-container scope avoids multi-container pause coordination |
| `CheckpointPod` | Reject unsupported/invalid `options` keys rather than ignoring | contract pass | `validate_options_empty`, `test_r8_*` |
| `CheckpointPod` | Options/artifacts must not contain secrets | contract pass | `env_hashes` stores SHA-256 only; `test_r7_*`, `r11_manifest_stores_no_plaintext_env_values` |
| `RestorePod` | Caller must set a deadline | contract pass | `test_r11_failed_restore_cleans_up_every_mismatch` |
| `RestorePod` | Returned containers must be in `CREATED` state and not execute until `StartContainer` | contract pass | `test_r10_restore_pod_contract_created_before_start` |
| `RestorePod` | On error, remove any sandbox and containers created by the call | contract pass | `test_r11_failed_restore_cleans_up_every_mismatch` |
| `RestorePod` | Must not modify checkpoint directory | contract pass | `test_r10_restore_pod_contract_created_before_start` |
| `RestorePod` | Reject unknown non-empty `runtime_handler` and unknown `options` | contract pass | `test_r11_*` |
| `RestorePod` | `container_configs` must be non-empty, unique, and match checkpoint names exactly | contract pass | `validate_restore_compat`, `test_r11_*` |
| `RestorePod` | Reject mismatch in image, command, args, working_dir, env, user, CPU, memory | contract pass | `r11_rejects_every_compatibility_mismatch`, `test_r11_*` |
| `RestorePod` | Apply restore-time labels/annotations/logging; reject mounts/incompatible settings | contract pass | `validate_container_config`, `restore_pod` |

---

## 3. KEP-5823 Alignment

**Important:** Stock Kubernetes `v1.38.0` kubelet does **not** wire `CheckpointPod`, `RestorePod`, or `Pod.spec.restoreFrom`. Vessi provides two entry points:
1. **Direct CRI API (`vessictl`):** calls `CheckpointPod` and `RestorePod` directly on `vessid`'s Unix socket.
2. **Kubernetes Pod annotation:** `vessi.dev/restore-from: <name>` triggers restore from `/var/lib/vessi/checkpoints/<name>/manifest.json` during standard kubelet `RunPodSandbox` / `CreateContainer` / `StartContainer` calls, with strict mismatch rejection and no silent fallback to cold boot.

---

## 4. `critest` Results (`cri-tools` v1.38.0)

Run on `vessi-ec2` (virtax `0.1.26`, commit `b25239a287d5bcd280cf0391bf93b69d8107f08a`) via:

```sh
sudo critest --runtime-endpoint unix:///run/vessi/vessid.sock \
  --image-endpoint unix:///run/vessi/vessid.sock \
  --ginkgo.no-color --ginkgo.fail-fast=false 2>&1 | tee /tmp/critest.log
```

Full raw output: [docs/evidence/critest.log](evidence/critest.log) (note: `--parallel=1` triggers a Ginkgo error on `cri-tools v1.38.0` and was omitted).

- **Summary:** `Ran 116 of 169 Specs in 372.202 seconds` — **`41 Passed | 75 Failed | 0 Pending | 53 Skipped`**
- **Cleanup:** `vessid` stayed healthy throughout; `vx machine list` returned `No machines.` afterward.

### Breakdown of all 75 failures

| Count | Category | Explanation |
| ---: | --- | --- |
| 33 | Linux security context / AppArmor / Seccomp / sysctls / OOM | MicroVM boundary: Vessi does not apply host-container AppArmor, Seccomp, sysctls, `MaskedPaths`, `ReadonlyPaths`, `NoNewPrivs`, capabilities, `HostPID`/`HostIPC`, `SupplementalGroups`, `ReadOnlyRootfs`, or cgroup OOMKilled reason inside virtax VMs (note: `RunAsUser`/`RunAsUserName` are forwarded via virtax OCI spec; several bucket tests also hit virtax/spec mismatches). |
| 9 | Out-of-scope: volumes & mounts | Deliberately rejected by design (`Container Mount Readonly` ×1, `Image Volume` ×3, `Container Mount Propagation` ×3, `adding volume and device` ×2). |
| 7 | Image metadata / multi-tag / digest | `PullImage` returns the virtax disk ID without full OCI multi-tag/repoDigest/UID metadata (`Image Manager` ×6, `Image Identifier Consistency` ×1). |
| 7 | Metrics & stats stubs | `ListContainerStats`, `ListMetricDescriptors`, and `ListPodSandboxMetrics` return empty lists; `ContainerStats` returns `Unimplemented`. |
| 5 | Streaming & hostNetwork | `Exec` (×2), `Attach` (×1), `PortForward` (×1), and `portforward in host network` (×1) return `Unimplemented` or reject `hostNetwork`. |
| 4 | Networking | `DNS config`, `set hostname`, and port mappings (×2, out-of-scope `hostPort`/mapping). |
| 4 | Container `execSync` & log specs | `execSync` (×1), `execSync with timeout` (×1), `starting container with log` (×1), `reopening container log` (×1) — mostly test-harness interactions with virtax exec/log timing; **all R4/R5 live kubelet tests passed** (`docs/evidence/e2e-20261230T130418Z.log`). |
| 3 | Out-of-scope: multi-container pods | Deliberately rejected by design (`Multiple Containers` ×3). |
| 2 | Bug/gap: `PodSandbox` metadata uniqueness | `RunPodSandbox` does not yet reject duplicate `(name, namespace, uid, attempt)` metadata (sequential or concurrent). |
| 1 | Bug/gap: `StopContainer` idempotency | `StopContainer` returns `NotFound` instead of `Ok` for an unknown container ID (`Idempotence StopContainer`). |

**Total:** `33 + 9 + 7 + 7 + 5 + 4 + 4 + 3 + 2 + 1 = 75`.

The **53 skipped** specs are Ginkgo feature/OS/runtime-filtered specs (e.g., Windows, runtime-handler/user-namespace/device features disabled in `Status`).

---

## 5. Kubelet `v1.38.0` Integration Notes (Verified Live)

1. **`cgroupsPerQOS: false` + `enforceNodeAllocatable: []` required on systemd hosts:** virtax microVMs run on `worker-0`, not inside kubelet's host systemd slice. With `cgroupDriver: systemd` and the default `cgroupsPerQOS: true`, systemd auto-reaps the empty pod slice, causing `!pcm.Exists(pod)` in kubelet's `SyncPod` (`pkg/kubelet/kubelet.go:2350-2365`) to kill every running pod ~0.3–2 ms after `ContainerStarted`. Setting `cgroupsPerQOS: false` requires also setting `enforceNodeAllocatable: []` in `KubeletConfiguration`.
2. **Deferred `RemovePodSandbox` GC:** kubelet calls `StopPodSandbox` synchronously on `kubectl delete pod` and defers `RemovePodSandbox` to periodic garbage collection (~60s+). Tight test/benchmark loops call `crictl rmp` on `NotReady` sandboxes to measure clean cycles promptly.
3. **Built-in kubelet mounts:** kubelet always injects `/dev/termination-log`, `/etc/hosts`, `/etc/hostname`, and `/etc/resolv.conf` even on zero-volume pods. These 4 paths are allowlisted in `is_kubelet_system_mount` (not bind-mounted into the microVM); all user volumes/mounts are rejected.
4. **Pulled `image_id` on `CreateContainer`:** kubelet passes the virtax disk ID returned by `PullImage` in `CreateContainer.config.image.image`, so Vessi resolves it back to `image_ref` via `find_image_in_state` during restore compatibility validation.

---

## 6. Live Migration & Ownership Conformance (`feat/live-migration`)

Live migration is implemented as a separate capability on branch `feat/live-migration` without modifying `proto/cri/v1/api.proto`.

- **Internal ownership gRPC API:** [proto/vessi/v1/ownership.proto](../proto/vessi/v1/ownership.proto) (`vessi.ownership.v1.VessiOwnershipService`: `FreezeForMove`, `UnfreezeMove`, `RelinquishOwnership`, `GetContainerOwnership`), served over UDS and optional off-loopback mTLS TCP (`:9443`).
- **Ownership FSM & fencing:** Every `ContainerRecord` persists `OwnershipState` (`Owned`, `FrozenForMove`, `Adopting`, `Relinquished`) and a monotonic `epoch`. All mutating/destructive CRI RPCs (`StartContainer`, `StopContainer`, `RemoveContainer`, `StopPodSandbox`, `RemovePodSandbox`, `CheckpointPod`, `reconcile`) serialize on a single per-container lock.
- **Source reboot self-healing:** If a source daemon restarts in `FrozenForMove(E)` after the destination already holds `owner-epoch > E` on another node, `reconcile_on_startup_with_worker` advances the source record to `Relinquished` so old-Pod cleanup never touches the migrated VM.
- **Supported vs unsupported workload controllers:**
  - Supported: Standalone `vessi` Pods and single-container `ReplicaSet` / `apps/v1` `Deployment` Pods (via `VessiMigration` CRD, single-writer `Lease`, and one-time `MutatingAdmissionWebhook` adoption ticket — zero `ownerReferences`, selector label, or `replicas` mutation).
  - Unsupported (explicitly rejected): `StatefulSet`, `DaemonSet`, `Job`, multi-container Pods, user volumes/PVCs, hostNetwork/hostPort.
- **`kubectl drain` integration:** Node-cordon watcher + stateless read-only `ValidatingAdmissionWebhook` (`POST /validate-eviction`) returning HTTP `200 OK` with `AdmissionReview { allowed: false, status.code: 429 }` while migrating (or `403` on failed migration unless `vessi.dev/evict-on-migration-failure: "true"` is set). Alpha `EvictionRequestAPI` (KEP-4563, `Default: false` in K8s `v1.38.0`) is not used by `kubectl drain`.
- **Pod identity contract:** Destination Pod B gets a new Kubernetes name, UID, and container ID while the migrated process retains its startup hostname, PID (`1`), and startup Pod-derived environment variables.
- **Empirical networking limits (measured live, see [docs/spikes.md](spikes.md)):**
  - Direct Pod IP HTTP and pre-existing direct TCP connections survive live moves across nodes (`5,414` replies, `max_gap_ms = 78.93 ms`).
  - `kube-proxy` `iptables` `ClusterIP` traffic **from a remote host** breaks after a live move in the current Virtax overlay setup because `KUBE-POSTROUTING` `MASQUERADE` rewrites `src` to the shared `10.64.0.1/32` `virtax-net0` link IP present on every worker host. Local `ClusterIP` traffic (on the host currently running the VM) works.
  - `NetworkPolicy` resources are accepted by `kube-apiserver` but **not enforced** (no CNI NetworkPolicy controller).
  - Duplicate `Pod.status.podIP` entries appear briefly in `EndpointSlice` while Pod A and Pod B coexist.
