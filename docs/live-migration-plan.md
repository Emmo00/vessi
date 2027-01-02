# Vessi Live Migration Design & Implementation Plan

> **Branch:** `feat/live-migration` (leaving `main` untouched at `fe28477`).  
> **Scope:** New runtime capability built on Virtax's native pre-copy live move (`machine().move_()`), separate from Vessi's existing checkpoint/restore workflow.  
> **Verification note:** Virtax APIs referenced here were verified directly against `virtax = "0.1.24"` SDK source (`moving.rs`, `machines.rs`, `machine.rs`, `nodes.rs`, `error.rs`). Kubernetes `EvictionRequestAPI` status was verified against Kubernetes `v1.38.0` `pkg/features/kube_features.go`.

---

## 1. Architecture & Separation of Concerns

```text
┌─────────────────────────────────────────────────────────────────────────┐
│ Cluster Orchestration Layer: vessi-migrator (Phase 3+)                  │
│  • Reconciles VessiMigration CRs (durable single-writer workflow state) │
│  • Schedules destination Pod via kube-scheduler (no spec.nodeName hack) │
│  • Drives formal ownership RPCs on source & destination vessid (mTLS)   │
│  • Phase 5: Node-cordon watcher + stateless pods/eviction webhook       │
│    (optional KEP-4563 EvictionRequest integration kept separate)        │
└───────────────┬─────────────────────────┬───────────────────────────────┘
                │ mTLS ownership RPCs     │ Virtax Control API
                ▼                         ▼
┌───────────────────────────────┐   ┌─────────────────────────────────────┐
│ Runtime Layer: vessid         │   │ Backend Layer: vessi-backend        │
│  • CRI v1 Runtime & Image RPCs│   │  • Virtax SDK wrapper (real + fake) │
│  • 1:1 --virtax-worker binding│──►│  • list_workers, move_machine,      │
│  • Formal OwnershipState FSM  │   │    watch_move, bring_machine_back,  │
│  • Shared destructive op lock │   │    update_machine_labels, on(worker)│
│  • Usable standalone          │   │  • Zero K8s or CRI knowledge        │
└───────────────────────────────┘   └─────────────────────────────────────┘
```

| Component | Owns | Does NOT Own |
| --- | --- | --- |
| `vessi-backend` | Virtax SDK calls (machines, disks, points, workers, live move, labels) and multi-worker `FakeVirtaxBackend`. | CRI types, `state.json`, Kubernetes concepts. |
| `vessid` (`vessi-daemon` + `vessi-core`) | CRI v1 RPCs, `--virtax-worker` placement, durable `OwnershipState` + epochs, unified destructive-op lock, machine adoption/relinquishment, cross-node reconciliation. | Kubernetes API client, Pod scheduling, admission webhooks, `VessiMigration` CRs. |
| `vessi-migrator` | `VessiMigration` CRD controller (single-writer Lease), scheduler-driven destination Pod creation, Deployment handoff (Phase 4), drain integration (Phase 5). | Direct CRI socket calls or host-local state files. |

---

## 2. Locked Design Requirements (7 Tightened Review Points)

### 2.1 Exact Ownership Transition Ordering & Crash Recovery

Every `ContainerRecord` persists `OwnershipState` and a monotonic `owner_epoch: u64`. Transitions MUST follow this exact order (each persisted with `sync_all` + atomic rename before advancing):

```text
Source:      Owned(E)
               │
               ▼
Source:      FrozenForMove(E, token, to_worker=B)   [persisted BEFORE move_()]
               │
               ▼
Virtax:      machine.move_().to(B).held_still_at_most(budget).wait() -> Arrived on B
               │
               ▼
Destination: Adopting(E+1, token)                   [persisted BEFORE label update]
               │
               ▼
Destination: Update Virtax ownership labels (node=node-b, owner-epoch=E+1, clear migration-token)
               │
               ▼
Destination: Owned(E+1)                             [persisted AFTER label update succeeds]
               │
               ▼
Source:      Relinquished(E+1, token)               [persisted; local cleanup only]
```

Crash recovery rules:
- **Destination crash before updating Virtax labels:** On restart, destination sees `Adopting(E+1, token)` locally and Virtax still reporting `E` with `on_worker == B` and `migration-token == token` → replays label update, then persists `Owned(E+1)`.
- **Destination crash after updating Virtax labels, before persisting `Owned(E+1)`:** On restart, destination sees `Adopting(E+1, token)` locally and Virtax already reporting `owner-epoch == E+1` and `vessi.dev/node == node-b` → advances directly to `Owned(E+1)`.
- **Controller crash after `Owned(E+1)`, before source `Relinquished(E+1)`:** On restart, `vessi-migrator` observes Virtax `owner-epoch == E+1` on `B` and replays idempotent `RelinquishOwnership(E+1, token)` to source `vessid`.
- **Single-writer protection:** `vessi-migrator` acquires a Kubernetes `Lease` (leader election) and serializes reconciliation per `VessiMigration` / `machine_id` so two controller instances cannot concurrently advance the same migration.

### 2.2 Unified Per-Container Destructive-Operation Lock

Virtax `StopRequest`, `RemoveRequest`, and `UpdateRequest` carry **no** server-side CAS / expected-epoch precondition, and stopping a machine held still for a move *lets the move go and terminates the machine*. A `get_machine()` check followed by `stop_machine()` is therefore a TOCTOU race.

In Phase 2, `vessid` MUST enforce a **single per-container async lock** covering:
1. Ownership-state check
2. Destructive Virtax backend call
3. Corresponding `state.json` update

Every path that can stop, remove, or mutate a machine must acquire this same lock:
- `StopContainer`
- `RemoveContainer`
- `StopPodSandbox`
- `RemovePodSandbox`
- `cleanup_container_resources`
- `reconcile_on_startup`
- Any future administrative cleanup operation

### 2.3 Cross-Node `reconcile_on_startup` Recovery

The existing `reconcile_on_startup` filters `list_machines()` by the local `vessi.dev/node` label. Once a machine moves from Node A to Node B and its label updates, Node A's reconciler would otherwise stop seeing it and falsely mark the source container `Exited`.

Required Phase 2 rule:
- For any container in `FrozenForMove`, `Adopting`, or `Relinquished`, `reconcile_on_startup` MUST inspect its referenced machine directly via `get_machine(machine_id)` regardless of `vessi.dev/node` or `on_worker`.
- A changed `vessi.dev/node` or `on_worker` MUST **never** be interpreted as proof that the container exited.
- Orphan reaping MUST skip any machine with an active `vessi.dev/migration-token`, an `owner-epoch` newer than local state, or `on_worker != Some(self.virtax_worker)`.
- Phase 2 tests MUST restart both daemons at every transition boundary.

### 2.4 Kubernetes Drain & Webhook Semantics

- **`EvictionRequestAPI` (KEP-4563):** Exists in Kubernetes `v1.38.0` as **Alpha, disabled by default** (`Default: false`). Current `kubectl drain` uses API-initiated `policy/v1` `pods/eviction` and does not respect `EvictionRequest` responders. Keep `EvictionRequest` as a separate optional integration, **not** a replacement for the eviction webhook.
- **`ValidatingAdmissionWebhook` semantics (default `v1.38.0`):**
  - Stateless and read-only (`VessiMigration` CR is the sole durable source of truth, created by the controller watching `Node.spec.unschedulable` / operator requests).
  - Scoped via `namespaceSelector` (never `objectSelector` expecting Pod labels, because the admission object for `pods/eviction` is an `Eviction`, not the `Pod`).
  - When migration is still in progress, the webhook returns **HTTP `200 OK`** with an `AdmissionReview` payload containing `allowed: false` and `status.code: 429` (the API server then returns HTTP `429` to `kubectl drain`, which retries). Do **not** return HTTP `429` directly from the webhook server.

### 2.5 Destination `StartContainer` Startup Ordering

Do not assume stock `kubelet v1.38.0` retries failed CRI `StartContainer` calls cleanly without testing. Phase 3 must explicitly select and verify one strategy against stock `kubelet v1.38.0`:
- **(a)** Hold destination `StartContainer` for a bounded wait strictly shorter than kubelet's `runtimeRequestTimeout` (default `2m`) until the move arrives, OR
- **(b)** Complete the Virtax move to worker B before creating/releasing the destination container start.

Test slow moves, called-off moves, and destination `vessid` restarts against both paths before locking Phase 3.

### 2.6 Pod Identity, Image Validation & Pod Naming

- **Retained startup identity:** Pod B gets a new Kubernetes UID while adopting the running guest process from Pod A; Pod-derived values captured at startup (e.g., Pod UID in env vars) remain Pod A's values. Document this explicitly in the migration compatibility contract.
- **Image handling on adoption:** The adoption `CreateContainer` path skips boot-disk creation and VM creation while still validating the requested image identity/digest against the source container's image metadata.
- **Pod naming:** Pod B cannot share Pod A's name in the same namespace while both coexist; Phase 3 uses a distinct temporary/suffixed destination Pod name (e.g. `<pod>-mig-<short-id>`).

### 2.7 Empirical Networking Verification (No Assumptions)

Retaining the Virtax IP does **not** guarantee transparent connection continuity. Live 2-node testing MUST explicitly measure and record:
1. Pre-existing open TCP connections (survive, stall-and-recover, or reset).
2. New direct Pod IP HTTP requests.
3. Kubernetes `ClusterIP` Service requests.
4. `EndpointSlice` updates.
5. `NetworkPolicy` behaviour.
6. The transient window where Pod A and Pod B both report the same `Pod.status.podIP`.

---

## 3. Implementation Phases (Status on `feat/live-migration`)

| Phase | Focus | Status | Exit Condition / Evidence |
| :---: | --- | :---: | --- |
| **0** | Virtax live-move spike (`vessictl spike s6`) | **DONE** (`ba7e37c`) | 2-worker Virtax `0.1.30`: `held_still=26–32 ms`, wall `~298 ms`, TCP survived (`max_gap=61 ms`), `1 ms` budget called off cleanly (`docs/spikes.md`). |
| **1** | Backend integration (`vessi-backend` + `--virtax-worker`) | **DONE** | `list_workers`, `move_machine`, `watch_move`, `bring_machine_back`, `update_machine_labels`, `.on(worker)` + multi-worker `fake.rs`. |
| **2** | CRI ownership handoff (`vessid` + `vessi-core`) | **DONE** (`5e7e40a`) | `Owned`/`FrozenForMove`/`Adopting`/`Relinquished` + epochs, unified lock, mTLS `ownership.proto`, cross-node reconcile, dual-daemon restart tests. |
| **3** | Manual standalone Pod migration (`vessi-migrator`) | **DONE** (`0fa1e51`, `a61960b`) | Live 2-node K8s `v1.38.0`: Move-Before-Create-Pod-B, `nodeAffinity` (no `spec.nodeName`), `RESTARTS=0`, `TOKEN_MATCH=true`, TCP `299` replies (`docs/spikes.md`). |
| **4** | Deployment support | **DONE** (`8081800`) | `VessiMigration` CRD, single-writer `Lease`, atomic `/mutate-pods` ticket; live `apps/v1` `Deployment` migrated cleanly (`1665` TCP replies, `docs/spikes.md`). |
| **5** | Drain integration | **DONE** (`d4f0976`) | Node-cordon watcher + stateless `/validate-eviction` (`HTTP 200`, `status.code: 429/403`); live `kubectl drain node-a` drained solo + Deployment (`26.9 s`, `docs/spikes.md`). |
| **6** | Hardening | **DONE** | Source reboot self-healing, stuck-arriving & `NotReady` rollback, dead-source finalize, webhook TLS hot-reload, **48/48 workspace tests**, live `kube-proxy` networking matrix + `kill -9` chaos (`docs/spikes.md`, `docs/conformance.md`). |

---

## 4. Infrastructure Prerequisite (Phase 0 & 3+)

Two compatible Linux/KVM hosts (`worker-0` / `node-a`, `worker-1` / `node-b`) with the same CPU architecture (`x86-64` or `arm64`), joined into a 2-worker Virtax cluster with working worker-to-worker fabric sessions.
