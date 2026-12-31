# Vessi Demo Video Script
**Target duration:** 2:30  
**Hard limit:** 3:00  
**Recording:** 1080p, top/bottom split screen, large monospace font (16–18 pt). Both panes should show SSH sessions into the EC2 node (`vessi-ec2`).

---

## 1. Terminal Setup (Before Recording)

All demo commands run on the EC2 server, not directly on Windows. Open two SSH sessions from WSL Ubuntu.

### Terminal 1 — Top pane (Kubernetes & Vessi CLI)

```sh
# From local WSL terminal
ssh vessi-ec2

# Once logged into EC2
cd ~/vessi-run
export PATH="/home/ubuntu/.local/bin:/usr/local/bin:$PATH"
export KUBECONFIG="$HOME/.kube/config"
```

### Terminal 2 — Bottom pane (Virtax watcher)

```sh
# From a second local WSL terminal
ssh vessi-ec2

# Once logged into EC2
export PATH="/home/ubuntu/.local/bin:/usr/local/bin:$PATH"
export VIRTAX_API=172.31.13.148
export VIRTAX_API_KEY="$(cat ~/.virtax-api-key)"
```

The API key is loaded into memory and never printed on screen.

---

## 2. Pre-Record Reset (Off-Camera)

**Terminal 1 — Remove old demo pods and checkpoints**

```sh
kubectl delete pod vessi-demo-cold vessi-demo-restore e2e-r12-bad \
  --ignore-not-found --wait=true

for sbx in $(sudo crictl \
  --runtime-endpoint unix:///run/vessi/vessid.sock \
  pods --state NotReady -q 2>/dev/null || true); do
  sudo crictl --runtime-endpoint \
    unix:///run/vessi/vessid.sock rmp "$sbx" >/dev/null || true
done

sudo rm -rf /var/lib/vessi/checkpoints/warm-demo
```

**Terminal 2 — Remove old Virtax points**

```sh
for p in $(vx point list --json | python3 -c \
  'import json,sys; d=json.load(sys.stdin); items=d if isinstance(d,list) else d.get("points",d.get("items",[])); print("\n".join(x["id"] for x in items))'); do
  vx point remove "$p" >/dev/null || true
done

vx machine list
vx point list
```

**Expected:** `No machines.` and `No points.`

Confirm the demo image is available and both SSH sessions work before recording.

---

## 3. Demo

### 0:00–0:15 — The Hook

**On-screen:** Show the restored pod's state beside the original pod's state. Highlight the identical token and different IP addresses. This can be a short pre-recorded result card.

**Voiceover:**

"What if a Kubernetes pod could start with its application already initialized? Instead of repeating the entire startup process, Vessi can restore an application's memory from a snapshot and launch a new pod from it."

**Title overlay:** Vessi — Warm-starting Kubernetes workloads with microVM snapshots.

### 0:15–0:30 — What Vessi Does

**Terminal 1:**

```sh
kubectl get node vessi-node -o wide
```

**Terminal 2:**

```sh
vx node list
```

**Highlight:** Kubernetes v1.38.0, `vessi://0.1.0`, Ready node, healthy Virtax worker.

**Voiceover:**

"Vessi is a Rust-based Kubernetes container runtime. It connects to a stock Kubernetes kubelet through the Container Runtime Interface and uses Virtax microVMs to run workloads. Its key feature is checkpointing and restoring those workloads with their memory intact."

### 0:30–0:55 — Start a Pod From Scratch

**Terminal 1:**

```sh
time (kubectl apply -f demo/manifests/cold-pod.yaml && \
  kubectl wait --for=condition=Ready pod/vessi-demo-cold --timeout=60s)

IP1=$(kubectl get pod vessi-demo-cold \
  -o jsonpath='{.status.podIP}')

STATE1=$(curl -fsS "http://${IP1}:8080/state")

TOKEN1=$(printf '%s' "$STATE1" | python3 -c \
  'import json,sys; print(json.load(sys.stdin)["token"])')

echo "Cold pod IP: $IP1"
echo "$STATE1"
```

**Terminal 2:**

```sh
vx machine list
```

**Highlight:**
- Approximately 6.9 seconds until Ready.
- Five-second application warmup.
- One-million-entry table.
- Random in-memory token.
- One running Virtax microVM.

**Voiceover:**

"First, I deploy a normal pod. Its Python application takes five seconds to initialize a million-entry table and generate a random token. Once Kubernetes reports it Ready, I check its state and record its IP. Virtax confirms that it's running inside a microVM."

### 0:55–1:15 — Checkpoint Without Stopping

**Terminal 1:**

```sh
SBX=$(sudo crictl \
  --runtime-endpoint unix:///run/vessi/vessid.sock \
  pods --name vessi-demo-cold -q)

sudo mkdir -p /var/lib/vessi/checkpoints/warm-demo

sudo vessictl checkpoint "$SBX" \
  --output /var/lib/vessi/checkpoints/warm-demo \
  --timeout 60

sudo vessictl inspect \
  /var/lib/vessi/checkpoints/warm-demo | head -n 20

curl -fsS "http://${IP1}:8080/healthz"
```

**Terminal 2:**

```sh
vx point list
```

**Highlight:** Ready Virtax point, checkpoint manifest, SHA-256 environment hashes, successful health check.

**Voiceover:**

"Now I checkpoint the running pod through Vessi. This captures its state as a Virtax point and stores the metadata needed to restore it. Notice that the original pod is still running and responding to health checks. Checkpointing doesn't require stopping it."

### 1:15–1:48 — Restore a New Pod From Memory

**Terminal 1:**

```sh
time (kubectl apply -f demo/manifests/restore-pod.yaml && \
  kubectl wait --for=condition=Ready pod/vessi-demo-restore \
  --timeout=30s)

IP2=$(kubectl get pod vessi-demo-restore \
  -o jsonpath='{.status.podIP}')

STATE2=$(curl -fsS "http://${IP2}:8080/state")

TOKEN2=$(printf '%s' "$STATE2" | python3 -c \
  'import json,sys; print(json.load(sys.stdin)["token"])')

echo "Restored pod IP: $IP2"
echo "$STATE2"

if [ "$TOKEN1" = "$TOKEN2" ]; then
  echo "MEMORY TOKEN MATCH: YES"
else
  echo "MEMORY TOKEN MATCH: NO"
  exit 1
fi

[ "$IP1" != "$IP2" ] && echo "NEW POD IP: YES"

curl -fsS "http://${IP1}:8080/healthz"
```

**Terminal 2:**

```sh
vx machine list
```

**Highlight:**
- Same random token in both pods.
- Different pod IP addresses.
- Two distinct running Virtax microVMs.
- Original pod still healthy.

**Voiceover:**

"Now I create another pod using the `vessi.dev/restore-from` annotation. Instead of initializing the application again, Vessi restores it from the saved point. Look at the result: the new pod has a different IP and runs in a different microVM, but its in-memory token is exactly the same. The original pod is still alive too. That's the core of Vessi."

### 1:48–2:02 — Fail Safely

**Terminal 1:**

Apply a pod referencing a checkpoint that doesn't exist.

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
  nodeSelector:
    vessi.dev/runtime: "true"
  tolerations:
  - key: vessi.dev/runtime
    operator: Equal
    value: "true"
    effect: NoSchedule
  containers:
  - name: app
    image: docker.io/library/busybox:1.37
    command: ["sh", "-c", "sleep 30"]
EOF

sleep 4
kubectl describe pod e2e-r12-bad | sed -n '/Events:/,$p'
```

**Terminal 2:**

```sh
vx machine list
```

**Highlight:** Checkpoint-not-found error and no additional microVM.

**Voiceover:**

"Vessi also fails safely. When a pod requests a checkpoint that doesn't exist, it reports the error instead of silently falling back to a cold start."

### 2:02–2:20 — Performance Results

**On-screen results card:**

| Metric | Cold start | Warm restore |
|---|---:|---:|
| Median | 6.90 s | 0.48 s |
| p95 | 6.98 s | 0.51 s |

Additional results:
- 20 cold runs and 20 restore runs.
- Same in-memory token preserved in 20/20 restores.
- 3 consecutive clean live E2E runs.
- Pod-to-pod networking verified.

**Voiceover:**

"Across 20 runs each, cold readiness took a median of 6.90 seconds, including the five-second application warmup. Warm restoration took just 0.48 seconds. Even after excluding the application warmup, restoration was about four times faster than the remaining cold-start overhead. The in-memory token matched in all 20 restores."

### 2:20–2:30 — Limits and Close

**On-screen card:**

**Vessi**
- Single-container workloads only.
- No user volumes, host networking, host ports or live migration yet.
- Not fully CRI conformant: 41 passed, 75 failed, 53 skipped.
- Source code, benchmarks and test evidence:  
  `github.com/Emmo00/vessi`

**Voiceover:**

"Vessi is still a focused implementation, not a fully CRI-conformant runtime. The code, benchmarks, test evidence and known limitations are all public. That's Vessi: Kubernetes workloads that can resume with their memory already loaded."

---

## 4. Post-Record Cleanup (Off-Camera)

**Terminal 1 — Delete demo pods and clean stopped sandboxes**

```sh
kubectl delete pod vessi-demo-restore vessi-demo-cold \
  --ignore-not-found --wait=true

for sbx in $(sudo crictl \
  --runtime-endpoint unix:///run/vessi/vessid.sock \
  pods --state NotReady -q 2>/dev/null || true); do
  sudo crictl --runtime-endpoint \
    unix:///run/vessi/vessid.sock rmp "$sbx" >/dev/null || true
done
```

**Terminal 2 — Verify no running Virtax machines remain**

```sh
vx machine list
```

**Expected:** No running machines.

---

## Recording Checklist

**Before recording**
- Reset the dedicated demo environment.
- Confirm there are no old Virtax points or machines.
- Confirm both terminals connect to the same EC2 machine.
- Confirm the demo image and manifests are ready.
- Confirm R16 benchmark results match the displayed numbers.
- Ensure the Virtax API key is never printed.

**After recording**
- Delete both demo pods.
- Remove leftover stopped sandboxes.
- Verify no running Virtax machines remain.
- Preserve benchmark and E2E evidence in the repository.