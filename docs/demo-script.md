# Vessi Demo Video Script (Target: 2:30, Hard Limit: 3:00)

Record at **1080p** with a large monospace font (**16–18 pt**) using a **top/bottom split screen** — both panes are SSH sessions into the **EC2 node** (`vessi-ec2`).

---

## Terminal & System Setup (Before Recording)

All demo commands run **on the EC2 server (`vessi-ec2`)**, not directly on Windows. Open two SSH sessions from your local machine (WSL Ubuntu is easiest because `~/.ssh/vessi-tests.pem` and the `vessi-ec2` alias are already configured there).

### Terminal 1 — Top pane (EC2: Kubernetes & Vessi CLI)
*Use this pane for `kubectl`, `curl`, `crictl`, and `vessictl`.*

```sh
# From your local WSL terminal:
ssh vessi-ec2

# Once logged into EC2 (ip-172-31-13-148):
cd ~/vessi-run
export PATH="/home/ubuntu/.local/bin:/usr/local/bin:$PATH"
export KUBECONFIG="$HOME/.kube/config"
```
What this does: connects to EC2, moves into the folder containing `demo/manifests/`, and puts `kubectl`, `crictl`, and `vessictl` on `PATH` with the right kubeconfig.

### Terminal 2 — Bottom pane (EC2: Virtax watcher)
*Use this pane for `vx` commands so judges see Virtax microVMs and points appear in real time.*

```sh
# From a second local WSL terminal:
ssh vessi-ec2

# Once logged into EC2 (ip-172-31-13-148):
export PATH="/home/ubuntu/.local/bin:/usr/local/bin:$PATH"
export VIRTAX_API=172.31.13.148
export VIRTAX_API_KEY="$(cat ~/.virtax-api-key)"
```
What this does: connects to EC2 and loads the Virtax API endpoint and key into memory for `vx` without ever printing the key on screen.

> If you are connecting from PowerShell instead of WSL, use `ssh -i "vessi\vessi-tests.pem" ubuntu@ec2-13-53-151-222.eu-north-1.compute.amazonaws.com` (make sure the `.pem` file permissions are accepted by OpenSSH, or just use WSL).

---

## Pre-Record Reset (Off-Camera)

**Where to run:** **Terminal 1 (EC2)**  
**What this block does:** deletes any leftover demo pods, clears stopped pod sandboxes, removes the old `/var/lib/vessi/checkpoints/warm-demo` directory so checkpoint capture runs fresh on camera, and verifies there are no lingering Virtax machines.

```sh
kubectl delete pod vessi-demo-cold vessi-demo-restore e2e-r12-bad --ignore-not-found --wait=true
for sbx in $(sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock pods --state NotReady -q 2>/dev/null || true); do
  sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock rmp "$sbx" >/dev/null || true
done
sudo rm -rf /var/lib/vessi/checkpoints/warm-demo
```

**Where to run:** **Terminal 2 (EC2)**  
**What this block does:** removes any old Virtax points so `vx point list` starts empty before recording, then confirms zero running machines.

```sh
for p in $(vx point list --json | python3 -c 'import json,sys; d=json.load(sys.stdin); items=d if isinstance(d,list) else d.get("points",d.get("items",[])); print("\n".join(x["id"] for x in items))'); do
  vx point remove "$p" >/dev/null || true
done
vx machine list
vx point list
```
Expected: `No machines.` and `No points.`.

---

## `0:00–0:20` — Scene 1: What Vessi Is & Cluster Setup

**Where to run:** **Terminal 1 (EC2)**  
**What this block does:** shows the stock Kubernetes `v1.38.0` node registered with Vessi (`vessi://0.1.0`).

```sh
kubectl get node vessi-node -o wide
```

**Where to run:** **Terminal 2 (EC2)**  
**What this block does:** shows the live single-node Virtax `0.1.26` cluster (`ctl-0`, `ingress-0`, `worker-0`) that backs Vessi.

```sh
vx node list
```

**Point out on screen:** `VERSION: v1.38.0`, `CONTAINER-RUNTIME: vessi://0.1.0`, `Ready`, and `worker-0` healthy.

**Voiceover:**
> "This is Vessi — a Rust-based Kubernetes CRI runtime that runs single-container pods inside Virtax microVMs and starts new pods faster by restoring them from snapshots with their memory already loaded. Here is a stock Kubernetes v1.38.0 node talking to `vessid` over CRI, backed by Virtax."

---

## `0:20–0:55` — Scene 2: Cold Boot & In-Memory State

**Where to run:** **Terminal 1 (EC2)**  
**What this block does:** applies the cold-start Python HTTP server pod (which takes ~5 s to populate a 1,000,000-entry table and generate a random 32-hex-char token), waits until it is `Ready`, records its pod IP (`IP1`), and fetches `/state`.

```sh
time (kubectl apply -f demo/manifests/cold-pod.yaml && \
  kubectl wait --for=condition=Ready pod/vessi-demo-cold --timeout=60s)
IP1=$(kubectl get pod vessi-demo-cold -o jsonpath='{.status.podIP}')
echo "Cold pod IP: $IP1"
curl -sS "http://${IP1}:8080/state"
```

**Where to run:** **Terminal 2 (EC2)**  
**What this block does:** confirms Kubernetes scheduled the pod as exactly **one** running Virtax microVM.

```sh
vx machine list
```

**Point out on screen:** ~6–7 s cold startup (with 5 s warmup), the random `token`, `table_len: 1000000`, `Cold pod IP: 10.64.0.2`, and 1 running machine in `vx machine list`.

**Voiceover:**
> "I apply a cold pod running a Python HTTP server with a five-second warmup that fills a one-million-entry table and generates a random in-memory token. Wait for Ready — about 6.9 seconds — and curl `/state`. Keep an eye on that token and pod IP. Underneath, Virtax is running one microVM."

---

## `0:55–1:15` — Scene 3: Checkpoint Without Stopping

**Where to run:** **Terminal 1 (EC2)**  
**What this block does:** looks up the running pod's sandbox ID via `crictl`, creates an empty checkpoint directory, calls CRI `CheckpointPod` via `vessictl` to capture the VM's memory and disk to a Virtax point, prints the top of `manifest.json` (showing `point_id` and SHA-256 `env_hashes` — no plaintext secrets), and checks `/healthz` to prove the source pod never stopped.

```sh
SBX=$(sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock pods --name vessi-demo-cold -q)
sudo mkdir -p /var/lib/vessi/checkpoints/warm-demo
sudo vessictl checkpoint "$SBX" --output /var/lib/vessi/checkpoints/warm-demo --timeout 60
sudo vessictl inspect /var/lib/vessi/checkpoints/warm-demo | head -n 20
curl -sS "http://${IP1}:8080/healthz"
```

**Where to run:** **Terminal 2 (EC2)**  
**What this block does:** shows the newly captured Virtax point (`pnt_...`, `READY: yes`).

```sh
vx point list
```

**Point out on screen:** `point_id: "pnt_..."`, `env_hashes` (SHA-256 only), `ok` from `/healthz`, and the ready point in `vx point list`.

**Voiceover:**
> "Because stock kubelet v1.38.0 doesn't drive `CheckpointPod` yet, `vessictl` calls it directly over CRI. Vessi captures a Virtax point and writes a manifest containing SHA-256 env hashes — never plaintext secrets. The source pod stays alive and still answers `/healthz`."

---

## `1:15–1:50` — Scene 4: Warm Restore via Pod Annotation

**Where to run:** **Terminal 1 (EC2)**  
**What this block does:** applies a second pod carrying the annotation `vessi.dev/restore-from: warm-demo`, waits for it to become `Ready`, fetches `/state` from the new pod IP (`IP2`), and curls the original pod's `/healthz` to prove both pods stay healthy side by side.

```sh
time (kubectl apply -f demo/manifests/restore-pod.yaml && \
  kubectl wait --for=condition=Ready pod/vessi-demo-restore --timeout=30s)
IP2=$(kubectl get pod vessi-demo-restore -o jsonpath='{.status.podIP}')
echo "Restore pod IP: $IP2"
curl -sS "http://${IP2}:8080/state"
curl -sS "http://${IP1}:8080/healthz"
```

**Where to run:** **Terminal 2 (EC2)**  
**What this block does:** proves the restored pod is a **second, distinct** Virtax microVM running alongside the original.

```sh
vx machine list
```

**Point out on screen:** identical `token` on both pods, distinct pod IP (`10.64.0.3` vs `10.64.0.2`), 2 running machines in `vx machine list`, and `ok` from the original pod. *(Note: `kubectl wait` polls every second, so mention the R16 direct-HTTP measurement below for the sub-second `0.48s` restore time.)*

**Voiceover:**
> "Now I apply a second pod with the annotation `vessi.dev/restore-from: warm-demo`. It skips the five-second warmup and cold boot, serves the exact same in-memory token on a brand-new pod IP and microVM, and the original pod keeps running."

---

## `1:50–2:15` — Scene 5: Failure Honesty & R16 Numbers

**Where to run:** **Terminal 1 (EC2)**  
**What this block does:** applies a pod referencing a non-existent checkpoint (`does-not-exist`) to prove Vessi refuses to silently fall back to cold boot, then deletes it immediately. *(Optional: if tight on time, show a slide card with the output from `docs/evidence/e2e-20261230T175639Z.log` instead.)*

```sh
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r12-bad
  annotations:
    vessi.dev/restore-from: does-not-exist
spec:
  restartPolicy: Never
  enableServiceLinks: false
  automountServiceAccountToken: false
  runtimeClassName: vessi
  nodeSelector: { vessi.dev/runtime: "true" }
  tolerations: [{ key: vessi.dev/runtime, operator: Equal, value: "true", effect: NoSchedule }]
  containers: [{ name: app, image: docker.io/library/busybox:1.37, command: ["sh", "-c", "sleep 30"] }]
EOF
sleep 4
kubectl get pod e2e-r12-bad
kubectl delete pod e2e-r12-bad --wait=true
```

**On-screen card / summary (measured on `vessi-ec2`, 20 runs each, `docs/evidence/r16_benchmark.json`):**
- Cold start (+ 5 s app warmup): median **`6.9015 s`** | p95 **`6.9827 s`**
- Warm restore: median **`0.4759 s`** | p95 **`0.5090 s`** (~4× faster even excluding the 5 s warmup)
- In-memory token matched **20/20** restores; **3 consecutive** clean live E2E runs (`R1`–`R14` + `S3_POD_TO_POD=REACHABLE`).

**Voiceover:**
> "Bad restore annotations fail loudly in Pending instead of silently booting cold, and out-of-scope features like multi-container pods, user volumes, and hostNetwork are rejected clearly. Across 20 runs each on EC2, cold start median was 6.90 seconds versus 0.48 seconds for warm restore — roughly 4× faster even excluding the five-second app warmup, with the token matched 20 out of 20 times."

---

## `2:15–2:30` — Scene 6: Honest Limits & Close

**On-screen card:**
- **Repo:** `https://github.com/Emmo00/vessi`
- Single-container pods only; no user volumes, `hostNetwork`, host ports, live migration, or `spec.restoreFrom`.
- **Clone safety:** restored pods inherit memory (tokens, RNG state, open connections).
- **`critest v1.38.0`:** `41 passed / 75 failed / 53 skipped` — **not** full CRI conformant (details in `docs/conformance.md`).

**Voiceover:**
> "Vessi is intentionally focused and honest about its limits: restored pods inherit snapshot memory, so snapshot before client connections or per-instance secrets, and `critest` passes 41 of 116 executed specs today — it's not full CRI conformant. Code, raw logs, and reproduction steps are all in the repo. Thanks for watching."

---

## Post-Record Cleanup (Off-Camera)

**Where to run:** **Terminal 1 (EC2)**  
**What this block does:** deletes both demo pods and cleans up stopped sandboxes so the EC2 node goes back to idle with 0 running machines.

```sh
kubectl delete pod vessi-demo-restore vessi-demo-cold --ignore-not-found --wait=true
for sbx in $(sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock pods --state NotReady -q 2>/dev/null || true); do
  sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock rmp "$sbx" >/dev/null || true
done
```

**Where to run:** **Terminal 2 (EC2)**  
**What this block does:** confirms 0 running Virtax machines remain.

```sh
vx machine list
```
