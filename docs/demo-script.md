# Vessi Demo Video Script (Target: 2:30, Hard Limit: 3:00)

Record at 1080p, large terminal font (16–18 pt), single split-screen layout:
- **Top pane:** `kubectl` / `curl` / `vessictl`
- **Bottom pane:** `vx machine list` / `vx point list`

Pre-record setup (not on camera):
- Clean node: `vx machine list` shows `No machines.`, no leftover `vessi-demo-*` pods.
- `docker.io/library/python:3.13-alpine` already pulled on `vessi-node`.
- `/var/lib/vessi/checkpoints/warm-demo` deleted so checkpoint capture runs live.

---

## `0:00–0:20` — What Vessi Is & Cluster Setup

**On screen:**
```sh
kubectl get node vessi-node -o wide
vx node list
```
Show `v1.38.0`, `vessi://0.1.0`, `ctl-0`, `ingress-0`, `worker-0` (`virtax 0.1.26`).

**Voiceover:**
> "This is Vessi — a Kubernetes CRI runtime written in Rust that runs single-container pods as virtax microVMs and resumes new pods warm, with their memory already loaded, from a virtax point. Here's a stock Kubernetes v1.38.0 node talking to `vessid` over CRI."

---

## `0:20–0:55` — Cold Pod & In-Memory State

**On screen:**
```sh
kubectl apply -f demo/manifests/cold-pod.yaml
kubectl wait --for=condition=Ready pod/vessi-demo-cold --timeout=60s
IP1=$(kubectl get pod vessi-demo-cold -o jsonpath='{.status.podIP}')
curl -sS "http://${IP1}:8080/state"
vx machine list
```
Highlight: ~6.9s end-to-end (5s synthetic warmup), random 32-hex-char `token`, `table_len: 1000000`, 1 running virtax machine.

**Voiceover:**
> "I apply a cold pod running a Python HTTP server with a five-second warmup that fills a one-million-entry table and generates a random in-memory token. Wait for Ready — about 6.9 seconds — and curl `/state`. Note that token and pod IP, and in virtax there's exactly one microVM running."

---

## `0:55–1:15` — Checkpoint Without Stopping

**On screen:**
```sh
SBX=$(sudo crictl --runtime-endpoint unix:///run/vessi/vessid.sock pods --name vessi-demo-cold -q)
sudo mkdir -p /var/lib/vessi/checkpoints/warm-demo
sudo vessictl checkpoint "$SBX" --output /var/lib/vessi/checkpoints/warm-demo --timeout 60
sudo vessictl inspect /var/lib/vessi/checkpoints/warm-demo | head -n 20
curl -sS "http://${IP1}:8080/healthz"
```
Highlight: `point_id: "pnt_..."`, SHA-256 `env_hashes` (no plaintext secrets), source pod still returns `ok`.

**Voiceover:**
> "Next, `vessictl` calls CRI `CheckpointPod` directly — stock kubelet v1.38.0 doesn't drive it yet. Vessi captures a virtax point and writes a manifest with SHA-256 env hashes, never plaintext secrets. The source pod stays up and still answers `/healthz`."

---

## `1:15–1:50` — Warm Restore via Pod Annotation

**On screen:**
```sh
time kubectl apply -f demo/manifests/restore-pod.yaml && \
  kubectl wait --for=condition=Ready pod/vessi-demo-restore --timeout=30s
IP2=$(kubectl get pod vessi-demo-restore -o jsonpath='{.status.podIP}')
curl -sS "http://${IP2}:8080/state"
curl -sS "http://${IP1}:8080/healthz"
vx machine list
```
Highlight: identical `token`, distinct pod IP (`10.64.0.3` vs `10.64.0.2`), 2 distinct virtax machines running, both answering.

**Voiceover:**
> "Now I apply a second pod with the annotation `vessi.dev/restore-from: warm-demo`. It skips the five-second warmup and cold boot, comes back in under half a second, and serves the exact same in-memory token on a brand-new pod IP and microVM — while the original pod keeps running."

---

## `1:50–2:15` — Failure Honesty & R16 Numbers

**On screen:**
Show quick terminal output / slide card:
- Bad annotation (`vessi.dev/restore-from: does-not-exist`) -> `Pending`, zero new machines, no silent cold-boot fallback.
- Out-of-scope rejection (`multi-container`, `volumes`, `hostNetwork`) -> explicit `InvalidArgument` / `CreateContainerError`.
- R16 benchmark (20 runs each, `docs/evidence/r16_benchmark.json`):
  - Cold + 5s warmup: median **`6.9015 s`** | p95 **`6.9827 s`**
  - Warm restore: median **`0.4759 s`** | p95 **`0.5090 s`**

**Voiceover:**
> "Bad restore annotations fail loudly instead of silently booting cold, and out-of-scope features like multi-container pods, user volumes, and hostNetwork are rejected clearly. Across 20 runs each on EC2, cold start median was 6.90 seconds versus 0.48 seconds for warm restore — about 4× faster even excluding the five-second app warmup, with the token matched 20 out of 20 times."

---

## `2:15–2:30` — Honest Limits & Close

**On screen:**
Single concise card + repo URL (`https://github.com/Emmo00/vessi`):
- Single-container pods only; no user volumes, `hostNetwork`, host ports, live migration, or `spec.restoreFrom`.
- Clone safety: restored pods inherit memory (tokens, RNG state, open connections).
- `critest v1.38.0`: `41 passed / 75 failed / 53 skipped` — **not** full CRI conformant (details in `docs/conformance.md`).

**Voiceover:**
> "Vessi is intentionally scoped and honest about its limits: restored pods inherit memory, so snapshot before secrets or client connections, and `critest` passes 41 of 116 executed specs today — it's not full CRI conformant. Code, raw logs, and reproduction steps are all in the repo. Thanks for watching."
