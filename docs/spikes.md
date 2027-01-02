# Day-one spikes (S1–S5)

Measured **29 Dec 2026** on EC2 (`ubuntu@ec2-13-53-151-222.eu-north-1.compute.amazonaws.com`, Ubuntu 26.04.1 LTS, x86-64, kernel `7.0.0-1021-aws`, 2 vCPU, 7.6 GiB RAM, `/dev/kvm`, `enp39s0`, private IP `172.31.13.148`).

- **virtax cluster release:** `0.1.26` (single-node: `ctl-0`, `ingress-0`, `worker-0`, build `8879778c328afbbf`, rules `5-14`, host module `virtax_host.ko` DKMS ABI 2, 40 GiB local pool).
- **virtax Rust SDK in `Cargo.toml`:** `virtax = "=0.1.24"` (verified working against cluster `0.1.26`).

| ID | Question | Status | Result |
| --- | --- | --- | --- |
| S1 | Can the Rust SDK boot an image, capture it and start a second machine with memory intact? | **pass** | Identical random in-memory token `0xf9d0d1ea9c0f06a7` survived capture and fork |
| S2 | Does the clone get a new, working network address? What happens to its hostname? | **pass** | Distinct IP (`10.64.0.3` vs `10.64.0.2`) and new hostname (`vessi-s1-fork` vs `vessi-s1-src`) |
| S3 | Can the Vessi node and other pods reach a machine's address? | **pass** | Vessi node reaches `10.64.0.2:8080` directly via `virtax-net0` (`HTTP 200`); restored pod `10.64.0.3` reached source pod `10.64.0.2:8080/healthz` (`S3_POD_TO_POD=REACHABLE`) |
| S4 | Can program output and exit code be read? | **pass** | `Ended::Code(0)`, `Ended::Code(7)`, and `vx machine logs` returned `VESSI_S4_STDOUT_OK` |
| S5 | Does a stock v1.38.0 kubelet register a node with a minimal fake `vessid`? | **pass** | `vessi-node` registered `Ready` in 2s with `v1.38.0` and `vessi://0.1.0` |
| S6 | Can `virtax-backend` live-move a running microVM across two workers with memory & direct TCP stream intact, and handle tight-budget call-off cleanly? | **pass** | `worker-0 → worker-1`: `held_still=32ms`, wall `298.9ms`, TCP `survived=true`, `max_gap=60.79ms`. `worker-1 → worker-0`: `held_still=26ms`, wall `297.3ms`, TCP `survived=true`, `max_gap=61.30ms`. Call-off (`--max-downtime-ms 1`): aborted cleanly in `78.8ms` on `worker-0` with zero TCP drop |

## Commands and raw output

### Cluster verification (`vx node list` & `vx cluster totals`)

```text
NAME       KIND     ARCHITECTURE  ADDRESS         MEMBERSHIP  PLACEMENT  HEALTH  BUILD             RULES
ctl-0      control  x86-64        10.255.255.251                                 8879778c328afbbf  5-14
ingress-0  ingress  x86-64        10.255.255.250  serving                alive   8879778c328afbbf  5-14
worker-0   worker   x86-64        10.255.255.249  serving     included   alive   8879778c328afbbf  5-14
        Workers: 1
       Machines: 0
     Processors: 2
         Memory: 1.3 GiB of 7.6 GiB in use
           Pool: 0 B of 40 GiB in use
By architecture: x86-64: workers 1, machines 0, processors 2, memory 1.3 GiB of 7.6 GiB in use
```

### S1 & S2 — Boot, capture point, restore with memory intact, IP & hostname

Command: `VIRTAX_API=172.31.13.148 VIRTAX_API_KEY=<redacted> vessictl spike s1s2`

```text
network: net_6c91719628a568574b32
base_disk: dsk_5a17772927d0fbcbdd86 boot1: dsk_b45e31b424ef9a4914ad
src machine: mch_bcf1940a17a4a0c0a339 addr=Some("10.64.0.2")
src check (exit 0): 0xf9d0d1ea9c0f06a7 vessi-s1-src
point ready: pnt_bc6809312130e96a0f8c
fork machine: mch_abdeb6bbf64e5b6005b5 addr=Some("10.64.0.3")
fork check (exit 0): 0xf9d0d1ea9c0f06a7 vessi-s1-fork
```

Conclusion: memory survived intact (`0xf9d0d1ea9c0f06a7`), the fork received a new IP (`10.64.0.3`), and virtax init updated the fork's hostname to its new machine name (`vessi-s1-fork`).

### S3 — Reachability from node and other pods

Command (node -> machine): start `python3 -m http.server 8080` machine on `vessi-spike`, then `ip route get 10.64.0.2` and `curl -sS --max-time 4 http://10.64.0.2:8080/` from EC2 host.

```text
S3_ID=mch_ebee0365dde6d3396db3 S3_IP=10.64.0.2
--- ip route get 10.64.0.2 ---
10.64.0.2 dev virtax-net0 src 10.255.255.249 uid 1000
    cache
--- curl http://10.64.0.2:8080/ ---
<!DOCTYPE HTML>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Directory listing for /</title>
S3_RESULT=REACHABLE
The machine mch_ebee0365dde6d3396db3 is stopped.
Removed the machine mch_ebee0365dde6d3396db3.
Removed its disks dsk_9badeb27a68ddf4a65dd.
```

Command (pod -> pod, run inside `tests/e2e/run_e2e.sh`, log `docs/evidence/e2e-20261230T130418Z.log`, commit `b25239a`): `crictl exec --sync` inside `vessi-demo-restore` (`10.64.0.3`) requesting `http://10.64.0.2:8080/healthz` on `vessi-demo-cold`.

```text
R7 source ip=10.64.0.2 token_len=32
R9/R13 restore ip=10.64.0.3 token_match=yes
S3_POD_TO_POD=REACHABLE
```

Conclusion: both the Vessi node (over `virtax-net0`) and separate Kubernetes pods on `vessi-pods` can directly reach virtax machine IPs.

### S4 — Program output and exit codes (0 and 7)

Command: `VIRTAX_API=172.31.13.148 VIRTAX_API_KEY=<redacted> vessictl spike s4` and `vx machine logs` / `vx machine get` on a short-lived busybox machine (`sh -c 'echo VESSI_S4_STDOUT_OK; sleep 5; exit 7'`).

```text
expected=0 phase=Stopped ended=Some(Code(0))
expected=7 phase=Stopped ended=Some(Code(7))
VESSI_S4_STDOUT_OK
       Phase: stopped
       Ended: with code 7
```

Cleanup check after S1–S4:

```text
No machines.
No points.
```

### S5 — Stock v1.38.0 kubelet registers node with minimal `vessid`

Control plane: stock Kubernetes `v1.38.0` binaries (`kube-apiserver`, `kube-controller-manager`, `kube-scheduler`, `kubectl`) + `etcd 3.5.16` + `cri-tools v1.38.0` (`crictl`, `critest`) running on `vessi-ec2` without Docker.
Worker runtime: `vessid --fake --socket /run/vessi/vessid.sock --state-dir /var/lib/vessi-s5 --node-name vessi-node --network vessi-pods` with stock `v1.38.0` `kubelet`.

```text
Client Version: v1.38.0
Server Version: v1.38.0
NODE_READY_OK after 2s
NAME         STATUS   ROLES    AGE   VERSION   INTERNAL-IP     EXTERNAL-IP   OS-IMAGE             KERNEL-VERSION           CONTAINER-RUNTIME
vessi-node   Ready    <none>   1s    v1.38.0   172.31.13.148   <none>        Ubuntu 26.04.1 LTS   7.0.0-1021-aws (amd64)   vessi://0.1.0
Taints:      vessi.dev/runtime=true:NoSchedule
  Ready            True    Wed, 30 Dec 2026 00:02:01 +0000   KubeletReady   kubelet is posting ready status
  Container Runtime Version:  vessi://0.1.0
  Normal  NodeReady  1s    kubelet  Node vessi-node status is now: NodeReady
```

---

### S6 — Cross-worker live move, persistent TCP continuity & call-off (`feat/live-migration`)

Measured **1 Jan 2027** on a dedicated 2-host AWS EC2 cluster (same VPC subnet `172.31.16.0/20`, `0.20–0.35 ms` private RTT):

- **Host A (`vessi-host-a`, `172.31.28.86`):** Ubuntu 26.04.1 LTS, kernel `7.0.0-1021-aws`, `Intel(R) Xeon(R) Platinum 8488C` (2 vCPU), 7.6 GiB RAM, `/dev/kvm`. Runs `ctl-0` (`192.168.254.1` over point-to-point VXLAN `vxctl0`), `worker-0` (`172.31.28.86`), and shared kernel NVMe-oF TCP target `virtax-nvmet.service` (`172.31.28.86:4420`, 200 GiB sparse file).
- **Host B (`vessi-host-b`, `172.31.19.22`):** identical hardware/OS/CPU. Runs `worker-1` (`172.31.19.22`).
- **Virtax cluster release:** `0.1.30` (DKMS host module ABI 2 loaded on both workers; Intel APICv active).
- **Virtax Rust SDK in `Cargo.toml`:** `virtax = "=0.1.24"` (verified wire-compatible with `0.1.30` for `list_workers`, `.on(worker)`, `move_()`, `moving()`, and `Arrival::{Arrived, CalledOff}`).

| Run | Direction | Outcome | `held_still` | Move wall time | TCP `survived` | Client `max_gap_ms` | `token_match` / `monotonic` |
| --- | --- | --- | ---: | ---: | :---: | ---: | :---: |
| A | `worker-0 → worker-1` | **SUCCEEDED** | `32 ms` | `298.9 ms` | `true` (63 replies, `err=None`) | `60.79 ms` | `true` / `true` (`1 → 65`) |
| B | `worker-1 → worker-0` | **SUCCEEDED** | `26 ms` | `297.3 ms` | `true` (64 replies, `err=None`) | `61.30 ms` | `true` / `true` (`1 → 66`) |
| C | `worker-0 → worker-1` (`--dirty-mb 96 --max-downtime-ms 1`) | **CALLED OFF** | — | `78.8 ms` | `true` (131 replies, `err=None`) | `25.54 ms` | `true` / `true` (`1 → 133`, stayed on `worker-0`) |

#### Raw output (secrets redacted)

```text
================ S6 RUN A: worker-0 -> worker-1 (persistent TCP) ================
discovered 2 worker(s):
  worker-0 addr=172.31.28.86 arch=Some("x86-64") membership=Serving placement=Included health=Alive
  worker-1 addr=172.31.19.22 arch=Some("x86-64") membership=Serving placement=Included health=Alive
architectures: from=worker-0 (Some("x86-64")) -> to=worker-1 (Some("x86-64"))
created machine id=mch_7df93deed0af253302cb name=vessi-s6-live addr=Some("10.64.0.2") on_worker=Some("worker-0")
pre-move state: token=d5195960230f7f0df25a43c2734910c5 counter=1 host=vessi-s6-live
starting persistent TCP probe to 10.64.0.2:9090
move progress: step=Preparing round=None remaining_bytes=None held_still=None why=None
move progress: step=CopyingMemory round=Some(0) remaining_bytes=Some(819200) held_still=None why=None
move progress: step=SwitchingOver round=None remaining_bytes=None held_still=None why=None
move progress: step=Done round=None remaining_bytes=None held_still=Some(32ms) why=None
move SUCCEEDED in 298.9ms: id=mch_7df93deed0af253302cb on_worker=Some("worker-1") addr=Some("10.64.0.2") moving_to=None arriving_from=None
post-move state: token=d5195960230f7f0df25a43c2734910c5 counter=65 host=vessi-s6-live
checks: same_id=true same_addr=true token_match=true counter_monotonic=true on_dest=true
tcp probe: survived=true replies=63 max_gap_ms=60.79 monotonic=true token_match=true first_ctr=Some(2) last_ctr=Some(64) err=None

================ S6 RUN B: worker-1 -> worker-0 (persistent TCP) ================
created machine id=mch_822e3b6b52a049d103fe name=vessi-s6-live addr=Some("10.64.0.2") on_worker=Some("worker-1")
pre-move state: token=35254de220d58c73d8c1d2cea1c68834 counter=1 host=vessi-s6-live
starting persistent TCP probe to 10.64.0.2:9090
move progress: step=Preparing round=None remaining_bytes=None held_still=None why=None
move progress: step=CopyingMemory round=Some(0) remaining_bytes=Some(1003520) held_still=None why=None
move progress: step=SwitchingOver round=None remaining_bytes=None held_still=None why=None
move progress: step=Done round=None remaining_bytes=None held_still=Some(26ms) why=None
move SUCCEEDED in 297.3ms: id=mch_822e3b6b52a049d103fe on_worker=Some("worker-0") addr=Some("10.64.0.2") moving_to=None arriving_from=None
post-move state: token=35254de220d58c73d8c1d2cea1c68834 counter=66 host=vessi-s6-live
checks: same_id=true same_addr=true token_match=true counter_monotonic=true on_dest=true
tcp probe: survived=true replies=64 max_gap_ms=61.30 monotonic=true token_match=true first_ctr=Some(2) last_ctr=Some(65) err=None

================ S6 RUN C: dirty-mb=96, max-downtime-ms=1 ================
created machine id=mch_d297f97e96823056821f name=vessi-s6-live addr=Some("10.64.0.2") on_worker=Some("worker-0")
pre-move state: token=e6600cddcde408978012cff3d86a8aa3 counter=1 host=vessi-s6-live
starting persistent TCP probe to 10.64.0.2:9090
move CALLED OFF after 78.8ms: why='it may be held still 1 ms, less than the least a switch takes on this worker (33 ms: 10 ms for the last at the least and 23 ms for the rest of a switch here): it is not held still only to be called off' on_worker=Some("worker-0") phase=Running token_match=true counter=133 host=vessi-s6-live
tcp probe: survived=true replies=131 max_gap_ms=25.54 monotonic=true token_match=true first_ctr=Some(2) last_ctr=Some(132) err=None

================ S6 CLEANUP CHECK ================
No machines.
```

Observations & limits:
- Virtax's `held_still` (`26–32 ms`) is strictly smaller than the client-observed TCP reply gap (`~61 ms`), confirming we must report **both** metrics separately.
- In Run C, Virtax rejected the `1 ms` budget *before* pausing the VM because the worker's estimated minimum switch time was `33 ms` (`10 ms` final copy + `23 ms` switch overhead); the VM stayed `Running` on `worker-0` with zero TCP error.
- **Scope caveat:** S6 validates **Virtax-layer** live move and direct TCP continuity from the control host to the VM overlay IP. Kubernetes-layer networking (`ClusterIP` Services, `EndpointSlice` updates, `NetworkPolicy`, and transient duplicate `Pod.status.podIP`) is **not** yet tested and belongs to Phase 3+.

---

### Phase 3 — Live 2-Node Kubernetes Standalone Pod Migration (`feat/live-migration`)

Measured **1 Jan 2027** across two stock **Kubernetes `v1.38.0`** nodes (`node-a` / `worker-0` at `172.31.28.86`, `node-b` / `worker-1` at `172.31.19.22`) running `vessid` (`vessi://0.1.0`, mTLS ownership RPCs on `:9443`) over the same **Virtax `0.1.30`** 2-worker cluster (`virtax = "=0.1.24"` SDK).

#### Verified Strategy & Compatibility Contract

- **`StartContainer` ordering (§2.5):** Locked on **Move-Before-Create-Pod-B**. `vessi-migrator` freezes source Pod A (`FreezeForMove`), completes the Virtax live move to `worker-1`, and only then creates destination Pod B using `nodeAffinity` (never `spec.nodeName`). Stock `kube-scheduler` bound Pod B to `node-b` and destination `kubelet` adopted the running microVM on its first `StartContainer` (`RESTART_COUNT=0`).
- **Scheduler affinity replacement fix:** Found live during Run 1 when a source Pod already carried `kubernetes.io/hostname In ["node-a"]`. `build_destination_pod` now strips existing `kubernetes.io/hostname` terms before inserting `dest_node`. In Run 1, `vessi-migrator` cleanly rolled back the Virtax move to `worker-0`, deleted Pod B, and unfroze Pod A (`1/1 Running`, `0` restarts).
- **Pod identity contract (§2.6):** Destination Pod B receives a new Kubernetes name (`mig-demo-mig-99df7c`), UID, and container ID (`ctr-923ec9f6384e4d77ac74c255413693c7`), while the migrated guest process retains its startup hostname (`vessi-ctr-44b6b1f9a43c479ca3de47ffdc2bec96`), PID (`1`), and startup environment/Pod-derived values.

#### Live Run 2 Results (`vessi-migrator migrate mig-demo --to-node node-b --max-downtime-ms 100 --delete-source --json`)

| Metric | Measured Value |
| --- | --- |
| Source Pod / Node / Worker | `mig-demo` / `node-a` / `worker-0` (`ctr-44b6b1f9a43c479ca3de47ffdc2bec96`) |
| Destination Pod / Node / Worker | `mig-demo-mig-99df7c` / `node-b` / `worker-1` (`ctr-923ec9f6384e4d77ac74c255413693c7`) |
| Same Virtax Machine ID | `mch_cfeebfc87b8d33c92d66` |
| Ownership Epoch | `1 → 2` (mTLS on `:9443`) |
| Pod IP (before → after) | `10.64.0.2 → 10.64.0.2` |
| Destination `restartCount` | `0` |
| `freeze_ms` / `move_ms` / `adopt_ready_ms` / `total_ms` | `19.18 ms` / `314.77 ms` / `1385.40 ms` / `2310.96 ms` |
| In-memory token (`TOKEN_MATCH`) | `76adc37eb5748eab11d6adc55b29a1af` (`true`, counter `1 → 2`) |
| 100 Hz persistent TCP stream | `survived=true`, `299` replies, `max_gap_ms=57.68 ms`, `token_mismatch=false`, `error=null` |
| Source Pod A deleted | `true` (migrated microVM stayed `Running` and served HTTP `/state`) |

#### Empirical Networking Status (§2.7)

| Path | Result |
| --- | --- |
| Pre-existing direct TCP connection (`10.64.0.2:9000`) | **Survived** (`299` replies, `max_gap_ms=57.68 ms`, `err=None`) |
| New direct Pod IP HTTP request (`10.64.0.2:8080/state`) | **Passed** after Pod A deletion |
| `EndpointSlice` (`mig-demo-svc-8gz26`) | Remained `10.64.0.2` before and after migration |
| `ClusterIP` (`10.100.90.204`) / `NetworkPolicy` / duplicate-`PodIP` race | **Not yet tested** (`kube-proxy` and NetworkPolicy controller not installed on this test cluster; belongs to Phase 6) |

---

### Phase 4 — Live 2-Node `apps/v1` `Deployment` Migration (`feat/live-migration`)

Measured **2 Jan 2027** on the same 2-node Kubernetes `v1.38.0` + Virtax `0.1.30` cluster with `vessi-migrator controller` (single-writer `coordination.k8s.io/v1` `Lease`), `VessiMigration` CRD (`deploy/crd/vessimigrations.yaml`), and HTTPS `MutatingAdmissionWebhook` (`vessi-pod-adoption` on `:9444`).

#### Architecture Summary (No `ownerReferences`, Label, or `replicas` Hacks)

1. `VessiMigration` CR tracks durable state (`Pending → Frozen → Moved → AwaitingReplacement → Adopted → Succeeded`).
2. Preflight validates the owning `ReplicaSet` (`replicas >= 1`, template image match), destination node taints/tolerations, and remaining `allocatable` CPU/memory.
3. Controller freezes source Pod A (`FreezeForMove`), moves the microVM in Virtax to `worker-1`, arms a one-time atomic `AdoptionTicket` in `/mutate-pods`, and calls non-blocking `delete_pod_nowait` on Pod A.
4. Source `kubelet` hits `FailedPrecondition` while Pod A is fenced (`FrozenForMove`), keeping the VM alive. Native `ReplicaSetController` creates replacement Pod B with authentic `ReplicaSet` `ownerReferences` and labels; `/mutate-pods` claims the ticket once (so concurrent scale-ups cold-boot) and injects adoption annotations + `nodeAffinity` (never `spec.nodeName`).
5. Destination `kubelet` adopts the running microVM at `epoch = 2` on first `StartContainer` (`RESTARTS=0`). Controller verifies `Owned(2)`, calls `RelinquishOwnership(2)` on source `vessid`, and source `kubelet`'s next retry finishes deleting Pod A locally with zero Virtax stop/remove calls.

#### Live Run Results (`vessi-deploy-demo`, `replicas: 1`)

| Metric | Measured Value |
| --- | --- |
| `VessiMigration` | `default/vessi-deploy-demo-78897ffd67-wb7p2-8ca721` (`PHASE=Succeeded`) |
| Source Pod / Node / Worker | `vessi-deploy-demo-78897ffd67-wb7p2` / `node-a` / `worker-0` |
| Destination Pod / Node / Worker | `vessi-deploy-demo-78897ffd67-8nhph` / `node-b` / `worker-1` |
| Authentic Owner Reference | `ReplicaSet/vessi-deploy-demo-78897ffd67` (unchanged `spec.replicas=1`, `POD_COUNT=1`) |
| Deployment Status | `READY=1/1`, `UP-TO-DATE=1`, `AVAILABLE=1` |
| Same Virtax Machine ID | `mch_a9eae4c884382894705f` (epoch `1 → 2`) |
| Pod IP (before → after) | `10.64.0.2 → 10.64.0.2` |
| Destination `restartCount` | `0` |
| `freeze_ms` / `move_ms` / `adopt_ready_ms` / `total_ms` | `19.07 ms` / `306.84 ms` / `2326.13 ms` / `16126.65 ms` (includes kubelet retry backoff waiting to finalize terminating Pod A) |
| In-memory token (`TOKEN_MATCH`) | `b6d814ee8a5ddc2ec552bb555600a008` (`true`, counter `1 → 2`, PID `1`) |
| 100 Hz persistent TCP stream | `survived=true`, `1665` replies, `max_gap_ms=93.49 ms`, `token_mismatch=false`, `error=null` |
| `EndpointSlice` (`vessi-deploy-svc-l8d9p`) | Remained `10.64.0.2` before and after migration |

---

### Phase 5 — Live `kubectl drain node-a` Integration (`feat/live-migration`)

Measured **2 Jan 2027** on the same 2-node Kubernetes `v1.38.0` + Virtax `0.1.30` cluster running `vessi-migrator controller` (with `--default-max-downtime-ms=100`), `MutatingWebhookConfiguration` (`vessi-pod-adoption`, `/mutate-pods`), and stateless read-only `ValidatingWebhookConfiguration` (`vessi-eviction-guard`, `/validate-eviction`, returning HTTP `200 OK` with `AdmissionReview { allowed: false, status.code: 429/403 }`).

- **`EvictionRequestAPI` (KEP-4563):** Kept separate/unimplemented as Alpha-disabled (`Default: false`) in stock Kubernetes `v1.38.0`; `kubectl drain` uses `policy/v1` `pods/eviction`.
- **Drain semantics:** Node-cordon watcher deterministically creates `drain-<pod>-<uid8>` `VessiMigration` CRs (serialized per source node), cancels `Pending` drain CRs if the node is uncordoned, allows eviction once `Adopted`/`Succeeded` (or `AwaitingReplacement` for `ReplicaSet`), and returns `403` on `Failed` migration unless `vessi.dev/evict-on-migration-failure: "true"` is set.

#### Live Dual-Workload Drain (`kubectl drain node-a --force --ignore-daemonsets --timeout=120s`)

| Metric | Standalone (`drain-solo`) | Deployment (`drain-deploy`) |
| --- | --- | --- |
| Auto-created `VessiMigration` | `drain-drain-solo-e849458a` (`Succeeded`) | `drain-drain-deploy-5fcf69cf95-n9k6t-2029996a` (`Succeeded`) |
| Destination Pod (`node-b`) | `drain-solo-mig-6eaeac` (`1/1 Running`, `RESTARTS=0`) | `drain-deploy-5fcf69cf95-qwrdx` (`1/1 Running`, `RESTARTS=0`) |
| Pod IP (before → after) | `10.64.0.2 → 10.64.0.2` | `10.64.0.3 → 10.64.0.3` |
| Ownership Epoch | `1 → 2` | `1 → 2` |
| In-memory token (`TOKEN_MATCH`) | `38557e9f861ddbd071f5ab2ac331ede6` (`true`, counter `1 → 2`) | `46defbdc3eee11b26902082184af4b6a` (`true`, counter `1 → 2`) |
| 100 Hz persistent TCP stream | `survived=true`, `2609` replies, `max_gap_ms=75.52 ms`, `err=null` | `survived=true`, `2608` replies, `max_gap_ms=62.86 ms`, `err=null` |

- **`kubectl drain` outcome:** `node/node-a drained` in `26,940 ms` (`PODS_ON_NODE_A=0`), retrying on HTTP `429` from `eviction.vessi.dev` across `cordoned → Pending → AwaitingReplacement` before permitting final eviction.
- **Cleanup verified:** `node-a` uncordoned, `PODS_REMAINING=0`.

---

### Phase 6 — Empirical Networking Matrix (`kube-proxy v1.38.0`), `kill -9` Chaos & TLS Hot-Reload (`feat/live-migration`)

Measured **2 Jan 2027** on the same 2-node Kubernetes `v1.38.0` + Virtax `0.1.30` cluster with stock `kube-proxy v1.38.0` (`--proxy-mode=iptables --cluster-cidr=10.64.0.0/16`) + `conntrack` on both hosts (no Docker).

#### Empirical Networking Matrix (§2.7 Items 1–6)

| Path | Result | Measured Detail |
| --- | --- | --- |
| 1a. Pre-existing direct Pod IP TCP (`10.64.0.2:9000` from `node-a`) | **Survived** | `replies=5414`, `max_gap_ms=78.93 ms`, `token_mismatch=false`, `error=null` |
| 1b. Pre-existing `ClusterIP` TCP (`10.107.72.69:9000` from `node-a`) | **Dropped on move** | `replies=147`, `max_gap_ms=78.61 ms`, `error="TimeoutError('timed out')"` (**see root cause below**) |
| 2. New direct Pod IP HTTP (`10.64.0.2:8080/state`) | **Passed (both nodes)** | `node-a` (`counter=3`) & `node-b` (`counter=4`), same token `28f607b340d149d1275c694d43a68dd9` |
| 3. Kubernetes `ClusterIP` HTTP (`10.107.72.69:8080/state`) | **Local-only after move** | Works on `node-a` **before** move (`counter=2`) and on `node-b` **after** move (`counter=6`); times out from `node-a` **after** move (**root cause below**) |
| 4. `EndpointSlice` (`net-demo-svc`) | **Updated cleanly** | Pre-move: 1 entry (`net-demo`); coexistence: 2 entries both at `10.64.0.2`; post-delete: 1 entry (`net-demo-mig-cebda2`) |
| 5. `NetworkPolicy` (`net-demo-deny-all`) | **Not enforced** | Accepted by `kube-apiserver`, `HTTP 200` on `10.64.0.2:8080/healthz` (no CNI NetworkPolicy controller installed) |
| 6. Duplicate `Pod.status.podIP` window (`deleteSource: false`) | **Observed** | Both `net-demo` (`node-a`) and `net-demo-mig-cebda2` (`node-b`) reported `10.64.0.2` (`ready: true`, `serving: true`, `terminating: false`) in `EndpointSlice` simultaneously until Pod A was deleted |

> **Root cause of remote `ClusterIP` failure after live move (verified via `conntrack -L` & `iptables -t nat`):**  
> Both `node-a` and `node-b` configure `virtax-net0` with the same local link IP `10.64.0.1/32`. `kube-proxy`'s `KUBE-POSTROUTING` `MASQUERADE` rule rewrites the source IP of host-originated `ClusterIP` traffic (`172.31.28.86 -> 10.107.72.69`) to `10.64.0.1` after DNAT to `10.64.0.2`. Once the VM moves to `node-b`, replies sent to `10.64.0.1` terminate on **`node-b`'s local `virtax-net0`** instead of returning to `node-a`. Direct Pod IP traffic (which preserves the unique VPC source IP `172.31.28.86` with no masquerade) survives seamlessly across hosts.

#### Live Chaos & Cert Rotation Verification

- **`kill -9` on `vessid` (`node-b`) + `vessi-migrator` (`node-a`):** Both auto-restarted cleanly (`active`); migrated Pod `net-demo-mig-cebda2` remained `Running` with `TOKEN_MATCH=true` (`counter=7`, `28f607b340d149d1275c694d43a68dd9`).
- **Live webhook TLS hot-reload (zero restart):** Rotated `/etc/vessi-tls/webhook.{crt,key}` on disk (`serial=3470197512CF8AE6FF3075AD197A79EC8B2F37D6` → `serial=3470197512CF8AE6FF3075AD197A79EC8B2F37D7`); `WEBHOOK_HOT_RELOADED=true`, `WEBHOOK_HEALTHZ=OK`.
- **Cleanup verified:** `PODS_REMAINING=0`.
