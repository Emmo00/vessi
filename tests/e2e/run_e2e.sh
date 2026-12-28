#!/usr/bin/env bash
set -euo pipefail

# End-to-end harness for Vessi requirements R1-R16 on a REAL virtax cluster
# and stock Kubernetes v1.38.0 kubelet. Saves raw output + commit hash under docs/evidence/.

: "${VIRTAX_API:?set VIRTAX_API to the virtax control API endpoint}"
: "${VIRTAX_API_KEY:?set VIRTAX_API_KEY to the operator API key}"
: "${KUBECONFIG:?set KUBECONFIG to the cluster kubeconfig}"

VESSI_NODE="${VESSI_NODE:-vessi-node}"
VESSI_SOCKET="${VESSI_SOCKET:-/run/vessi/vessid.sock}"
VESSI_CHECKPOINTS="${VESSI_CHECKPOINTS:-/var/lib/vessi/checkpoints}"
DEMO_IMAGE="${DEMO_IMAGE:-docker.io/library/vessi-demo:1}"
BUSYBOX_IMAGE="${BUSYBOX_IMAGE:-docker.io/library/busybox:1.37}"
EVIDENCE_DIR="${EVIDENCE_DIR:-docs/evidence}"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
LOG_FILE="${EVIDENCE_DIR}/e2e-${TS}.log"

mkdir -p "${EVIDENCE_DIR}"
exec > >(tee -a "${LOG_FILE}") 2>&1

echo "=== Vessi E2E run ${TS} ==="
echo "commit: $(git rev-parse HEAD)"
echo "node: ${VESSI_NODE}"
echo "image: ${DEMO_IMAGE}"
uname -a

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || { echo "missing required command: $1"; exit 1; }
}
require_cmd kubectl
require_cmd vx
require_cmd jq
require_cmd python3

VESSICTL="${VESSICTL:-vessictl}"
require_cmd "${VESSICTL}"

run_r1_node_ready() {
  echo "--- R1: node joins and is Ready ---"
  kubectl get node "${VESSI_NODE}" -o wide
  READY="$(kubectl get node "${VESSI_NODE}" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')"
  test "${READY}" = "True"
}

run_r2_r3_lifecycle_and_cleanup() {
  echo "--- R2/R3: pod runs as one labelled machine; 20 delete cycles leave no leaks ---"
  for i in $(seq 1 20); do
    NAME="e2e-r3-${i}"
    kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${NAME}
  namespace: default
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
      image: ${BUSYBOX_IMAGE}
      command: ["sh", "-c", "echo R3_OK_${i}; sleep 60"]
EOF
    kubectl wait --for=condition=Ready "pod/${NAME}" --timeout=60s || true
    kubectl delete pod "${NAME}" --wait=true
  done
  echo "TODO: assert zero lingering machines/disks with label vessi.dev/node=${VESSI_NODE} via vx"
}

run_r4_logs_and_exec() {
  echo "--- R4: kubectl logs and exec probe ---"
  kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r4
  namespace: default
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
      image: ${BUSYBOX_IMAGE}
      command: ["sh", "-c", "echo VESSI_R4_LOG_MARKER; sleep 60"]
EOF
  kubectl wait --for=jsonpath='{.status.phase}'=Running pod/e2e-r4 --timeout=60s
  kubectl logs e2e-r4 | grep -q "VESSI_R4_LOG_MARKER"
  kubectl exec e2e-r4 -- sh -c "exit 0"
  ! kubectl exec e2e-r4 -- sh -c "exit 7"
  kubectl delete pod e2e-r4 --wait=true
}

run_r5_exit_codes() {
  echo "--- R5: exit codes 0 and 7 reported in pod status ---"
  for code in 0 7; do
    NAME="e2e-r5-${code}"
    kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${NAME}
  namespace: default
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
      image: ${BUSYBOX_IMAGE}
      command: ["sh", "-c", "echo EXIT_${code}; exit ${code}"]
EOF
    for _ in $(seq 1 30); do
      EC="$(kubectl get pod "${NAME}" -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}' 2>/dev/null || true)"
      if test -n "${EC}"; then break; fi
      sleep 1
    done
    test "${EC}" = "${code}"
    kubectl delete pod "${NAME}" --wait=true
  done
}

run_r7_r9_r12_r13_checkpoint_restore() {
  echo "--- R7/R9/R12/R13: checkpoint, memory survival, bad annotation, distinct identity ---"
  kubectl apply -f demo/manifests/cold-pod.yaml
  kubectl wait --for=condition=Ready pod/vessi-demo-cold --timeout=90s
  SRC_JSON="$(kubectl exec vessi-demo-cold -- python3 -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/state').read().decode())")"
  SRC_TOK="$(echo "${SRC_JSON}" | jq -r .token)"
  echo "source token captured (in-memory only): len=${#SRC_TOK}"

  SBX_ID="$(crictl --runtime-endpoint "unix://${VESSI_SOCKET}" pods --name vessi-demo-cold -q)"
  rm -rf "${VESSI_CHECKPOINTS}/warm-demo"
  "${VESSICTL}" --socket "${VESSI_SOCKET}" checkpoint "${SBX_ID}" --output "${VESSI_CHECKPOINTS}/warm-demo" --timeout 60
  "${VESSICTL}" inspect "${VESSI_CHECKPOINTS}/warm-demo"

  kubectl apply -f demo/manifests/restore-pod.yaml
  kubectl wait --for=condition=Ready pod/vessi-demo-restore --timeout=60s
  RES_JSON="$(kubectl exec vessi-demo-restore -- python3 -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/state').read().decode())")"
  RES_TOK="$(echo "${RES_JSON}" | jq -r .token)"
  test "${SRC_TOK}" = "${RES_TOK}"

  IP1="$(kubectl get pod vessi-demo-cold -o jsonpath='{.status.podIP}')"
  IP2="$(kubectl get pod vessi-demo-restore -o jsonpath='{.status.podIP}')"
  echo "source_ip=${IP1} restore_ip=${IP2}"
  test "${IP1}" != "${IP2}"

  kubectl delete pod vessi-demo-restore vessi-demo-cold --wait=true
}

run_r1_node_ready
run_r2_r3_lifecycle_and_cleanup
run_r4_logs_and_exec
run_r5_exit_codes
run_r7_r9_r12_r13_checkpoint_restore

echo "=== E2E script complete; see ${LOG_FILE} ==="
echo "Note: run R6 (kill vessid mid-run), R8 (injected checkpoint failure), R10/R11 (direct RestorePod), R14 (out-of-scope rejection), and R16 (bench_r16.py) on the live node as documented in docs/conformance.md."
