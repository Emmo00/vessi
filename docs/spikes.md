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
