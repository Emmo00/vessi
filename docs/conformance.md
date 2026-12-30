# Vessi Conformance & Spec Checklist

Checked against:
- **CRI proto:** Kubernetes `v1.38.0` (`staging/src/k8s.io/cri-api/pkg/apis/runtime/v1/api.proto`), vendored unchanged at [proto/cri/v1/api.proto](../proto/cri/v1/api.proto) (SHA-256 `7F9B70931A4D89D0538ED52A73AFEF19052CA96E34DCDD723B30AEE09AF512CC`).
- **KEP-5823:** <https://www.kubernetes.dev/resources/keps/5823/> (verified 27 Dec 2026: stock kubelet `v1.38.0` does **not** drive `CheckpointPod`, `RestorePod`, or `spec.restoreFrom`).
- **virtax Rust SDK:** `virtax = "=0.1.24"` (crates.io, public API only).
- **critest (`cri-tools` v1.38):** **pending** — not yet run against a live node (`make critest` writes `docs/evidence/critest.log`).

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

## 4. `critest` Results

Status: **pending** (requires live Linux node running `vessid` + real virtax).  
Run with: `make critest` -> saves full output to `docs/evidence/critest.log`.
Every failure and skip will be documented here after the live run.
