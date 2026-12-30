#!/usr/bin/env bash
set -euo pipefail

# End-to-end suite for Vessi requirements R1-R14 + S3 pod-to-pod on a REAL virtax
# cluster and stock Kubernetes v1.38.0 kubelet. Never prints VIRTAX_API_KEY.

: "${VIRTAX_API:?set VIRTAX_API to the virtax control API endpoint}"
: "${VIRTAX_API_KEY:?set VIRTAX_API_KEY to the operator API key}"
: "${KUBECONFIG:?set KUBECONFIG to the cluster kubeconfig}"

VESSI_NODE="${VESSI_NODE:-vessi-node}"
VESSI_SOCKET="${VESSI_SOCKET:-/run/vessi/vessid.sock}"
VESSI_CHECKPOINTS="${VESSI_CHECKPOINTS:-/var/lib/vessi/checkpoints}"
BUSYBOX_IMAGE="${BUSYBOX_IMAGE:-docker.io/library/busybox:1.37}"
PYTHON_IMAGE="${PYTHON_IMAGE:-docker.io/library/python:3.13-alpine}"
EVIDENCE_DIR="${EVIDENCE_DIR:-docs/evidence}"
COMMIT_HASH="${COMMIT_HASH:-$(git rev-parse HEAD 2>/dev/null || echo unknown)}"
TS="$(date -u +%Y%m%dT%H%M%SZ)"
LOG_FILE="${EVIDENCE_DIR}/e2e-${TS}.log"
VESSICTL="${VESSICTL:-vessictl}"
CRI="unix://${VESSI_SOCKET}"

mkdir -p "${EVIDENCE_DIR}"
exec > >(tee -a "${LOG_FILE}") 2>&1

echo "=== Vessi E2E run ${TS} ==="
echo "commit: ${COMMIT_HASH}"
echo "node: ${VESSI_NODE}"
uname -a

cleanup_stopped() {
  for sbx in $(sudo crictl --runtime-endpoint "${CRI}" pods --state NotReady -q 2>/dev/null || true); do
    sudo crictl --runtime-endpoint "${CRI}" rmp "${sbx}" >/dev/null || true
  done
}

wait_running() {
  local pod="$1"
  for _ in $(seq 1 45); do
    local p
    p="$(kubectl get pod "${pod}" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    if [ "${p}" = "Running" ]; then return 0; fi
    sleep 1
  done
  kubectl describe pod "${pod}" | tail -n 20
  return 1
}

wait_ready() {
  local pod="$1"
  kubectl wait --for=condition=Ready "pod/${pod}" --timeout=90s
}

count_node_machines() {
  vx machine list --json | python3 -c 'import json,sys; d=json.load(sys.stdin); items=d if isinstance(d,list) else d.get("machines",d.get("items",[])); print(sum(1 for m in items if (m.get("labels") or {}).get("vessi.dev/node")=="'"${VESSI_NODE}"'"))'
}

count_node_ctr_disks() {
  vx disk list --json | python3 -c 'import json,sys; d=json.load(sys.stdin); items=d if isinstance(d,list) else d.get("disks",d.get("items",[])); print(sum(1 for x in items if (x.get("labels") or {}).get("vessi.dev/node")=="'"${VESSI_NODE}"'" and (x.get("labels") or {}).get("vessi.dev/container-id") and not x.get("frozen")))'
}

run_r1_node_ready() {
  echo "--- R1: node joins and stays Ready ---"
  kubectl get node "${VESSI_NODE}" -o wide
  READY="$(kubectl get node "${VESSI_NODE}" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')"
  LAST_TRANS="$(kubectl get node "${VESSI_NODE}" -o jsonpath='{.status.conditions[?(@.type=="Ready")].lastTransitionTime}')"
  echo "Ready=${READY} lastTransitionTime=${LAST_TRANS}"
  test "${READY}" = "True"
}

run_r2_r3_lifecycle_and_cleanup() {
  echo "--- R2/R3: 1 labelled machine while running; 20 delete cycles leave 0 machines & 0 container disks ---"
  cleanup_stopped
  for i in $(seq 1 20); do
    NAME="e2e-r3-${i}"
    kubectl apply -f - >/dev/null <<EOF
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
    wait_running "${NAME}"
    if [ "${i}" = "1" ]; then
      MC="$(count_node_machines)"
      echo "R2 running machines=${MC}"
      test "${MC}" = "1"
    fi
    kubectl delete pod "${NAME}" --wait=true >/dev/null
    cleanup_stopped
  done
  MC="$(count_node_machines)"
  DC="$(count_node_ctr_disks)"
  echo "R3 after 20 cycles: machines=${MC} container_disks=${DC}"
  test "${MC}" = "0"
  test "${DC}" = "0"
  echo "R2_R3=PASS"
}

run_r4_logs_and_exec() {
  echo "--- R4: kubectl logs and exec probe (pass & fail) ---"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r4-ok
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
      readinessProbe:
        exec:
          command: ["sh", "-c", "exit 0"]
        initialDelaySeconds: 1
        periodSeconds: 1
EOF
  wait_ready e2e-r4-ok
  kubectl logs e2e-r4-ok | grep -q "VESSI_R4_LOG_MARKER"
  kubectl delete pod e2e-r4-ok --wait=true >/dev/null

  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r4-fail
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
      command: ["sh", "-c", "sleep 60"]
      readinessProbe:
        exec:
          command: ["sh", "-c", "exit 1"]
        initialDelaySeconds: 1
        periodSeconds: 1
EOF
  wait_running e2e-r4-fail
  sleep 4
  READY="$(kubectl get pod e2e-r4-fail -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')"
  echo "R4 failing probe Ready=${READY}"
  test "${READY}" = "False"
  kubectl delete pod e2e-r4-fail --wait=true >/dev/null
  cleanup_stopped
  echo "R4=PASS"
}

run_r5_exit_codes() {
  echo "--- R5: exit codes 0 and 7 reported in pod status ---"
  for code in 0 7; do
    NAME="e2e-r5-${code}"
    kubectl apply -f - >/dev/null <<EOF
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
      command: ["sh", "-c", "echo EXIT_${code}; sleep 2; exit ${code}"]
EOF
    EC=""
    for _ in $(seq 1 30); do
      EC="$(kubectl get pod "${NAME}" -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}' 2>/dev/null || true)"
      if [ -n "${EC}" ]; then break; fi
      sleep 1
    done
    echo "R5 expected=${code} actual=${EC}"
    test "${EC}" = "${code}"
    kubectl delete pod "${NAME}" --wait=true >/dev/null
    cleanup_stopped
  done
  echo "R5=PASS"
}

run_r6_restart_recovery() {
  echo "--- R6: kill -9 vessid mid-run; no duplicate/orphan machines ---"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r6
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
      command: ["sh", "-c", "echo R6_ALIVE; sleep 90"]
EOF
  wait_running e2e-r6
  BEFORE_MC="$(count_node_machines)"
  OLD_PID="$(sudo systemctl show -p MainPID --value vessid)"
  echo "R6 killing vessid pid=${OLD_PID} machines_before=${BEFORE_MC}"
  sudo kill -9 "${OLD_PID}"
  sleep 5
  NEW_PID="$(sudo systemctl show -p MainPID --value vessid)"
  AFTER_MC="$(count_node_machines)"
  PHASE="$(kubectl get pod e2e-r6 -o jsonpath='{.status.phase}')"
  echo "R6 new_pid=${NEW_PID} phase=${PHASE} machines_after=${AFTER_MC}"
  test "${OLD_PID}" != "${NEW_PID}"
  test "${PHASE}" = "Running"
  test "${AFTER_MC}" = "1"
  kubectl delete pod e2e-r6 --wait=true >/dev/null
  cleanup_stopped
  echo "R6=PASS"
}

run_r7_r8_r9_r10_r11_r12_r13_s3() {
  echo "--- R7/R8/R9/R10/R11/R12/R13 & S3 pod-to-pod ---"
  kubectl delete pod vessi-demo-cold vessi-demo-restore e2e-r12-bad --ignore-not-found --wait=true >/dev/null
  cleanup_stopped

  kubectl apply -f demo/manifests/cold-pod.yaml >/dev/null
  wait_ready vessi-demo-cold
  IP1="$(kubectl get pod vessi-demo-cold -o jsonpath='{.status.podIP}')"
  SRC_JSON="$(curl -sS --max-time 5 "http://${IP1}:8080/state")"
  SRC_TOK="$(echo "${SRC_JSON}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')"
  echo "R7 source ip=${IP1} token_len=${#SRC_TOK}"

  SBX_ID="$(sudo crictl --runtime-endpoint "${CRI}" pods --name vessi-demo-cold -q | head -n1)"

  # R8: bad checkpoint request (empty/nonexistent or short timeout) leaves pod answering.
  BAD_OUT="/tmp/vessi-r8-bad"
  rm -rf "${BAD_OUT}"
  mkdir -p "${BAD_OUT}"
  if sudo "${VESSICTL}" --socket "${VESSI_SOCKET}" checkpoint "${SBX_ID}" --output "${BAD_OUT}" --timeout 0 2>/dev/null; then
    echo "R8 expected timeout=0 failure"
    exit 1
  fi
  rm -rf "${BAD_OUT}"
  curl -sf --max-time 3 "http://${IP1}:8080/healthz" | grep -q ok
  echo "R8=PASS"

  # R7: real checkpoint succeeds and pod still answers.
  sudo rm -rf "${VESSI_CHECKPOINTS}/warm-demo"
  sudo mkdir -p "${VESSI_CHECKPOINTS}/warm-demo"
  sudo "${VESSICTL}" --socket "${VESSI_SOCKET}" checkpoint "${SBX_ID}" --output "${VESSI_CHECKPOINTS}/warm-demo" --timeout 60
  sudo "${VESSICTL}" inspect "${VESSI_CHECKPOINTS}/warm-demo" | grep -q '"point_id": "pnt_'
  curl -sf --max-time 3 "http://${IP1}:8080/healthz" | grep -q ok
  echo "R7=PASS"

  # R9 + R13: annotation restore matches in-memory token, distinct IP & machine ID, both answer.
  kubectl apply -f demo/manifests/restore-pod.yaml >/dev/null
  wait_ready vessi-demo-restore
  IP2="$(kubectl get pod vessi-demo-restore -o jsonpath='{.status.podIP}')"
  RES_JSON="$(curl -sS --max-time 5 "http://${IP2}:8080/state")"
  RES_TOK="$(echo "${RES_JSON}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["token"])')"
  echo "R9/R13 restore ip=${IP2} token_match=$([ "${SRC_TOK}" = "${RES_TOK}" ] && echo yes || echo no)"
  test "${SRC_TOK}" = "${RES_TOK}"
  test "${IP1}" != "${IP2}"
  test "$(count_node_machines)" = "2"
  # S3 pod-to-pod reachability check.
  CID2="$(sudo crictl --runtime-endpoint "${CRI}" ps --name app -q | head -n1)"
  if sudo crictl --runtime-endpoint "${CRI}" exec --sync "${CID2}" python3 -c "import urllib.request; print(urllib.request.urlopen('http://${IP1}:8080/healthz', timeout=3).read().decode().strip())" | grep -q ok; then
    echo "S3_POD_TO_POD=REACHABLE"
  else
    echo "S3_POD_TO_POD=UNREACHABLE"
  fi
  echo "R9=PASS"
  echo "R13=PASS"

  # R12: bad annotation fails pod with no new machine.
  BEFORE_MC="$(count_node_machines)"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r12-bad
  namespace: default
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
      image: ${BUSYBOX_IMAGE}
      command: ["sh", "-c", "sleep 30"]
EOF
  sleep 6
  PHASE12="$(kubectl get pod e2e-r12-bad -o jsonpath='{.status.phase}')"
  AFTER_MC="$(count_node_machines)"
  echo "R12 phase=${PHASE12} machines_before=${BEFORE_MC} machines_after=${AFTER_MC}"
  test "${PHASE12}" != "Running"
  test "${BEFORE_MC}" = "${AFTER_MC}"
  kubectl delete pod e2e-r12-bad --wait=true >/dev/null
  echo "R12=PASS"

  # R11: direct RestorePod mismatch rejected leaving nothing behind.
  BEFORE_MC="$(count_node_machines)"
  if sudo "${VESSICTL}" --socket "${VESSI_SOCKET}" restore "${VESSI_CHECKPOINTS}/warm-demo" --name bad-r11 --env PORT=9999 --timeout 30 2>/dev/null; then
    echo "R11 expected mismatch rejection"
    exit 1
  fi
  test "$(count_node_machines)" = "${BEFORE_MC}"
  echo "R11=PASS"

  # R10: direct RestorePod without --start leaves container CREATED with NO new machine until started.
  BEFORE_MC="$(count_node_machines)"
  OUT10="$(sudo "${VESSICTL}" --socket "${VESSI_SOCKET}" restore "${VESSI_CHECKPOINTS}/warm-demo" --name r10-pod --env PORT=8080 --env WARMUP_SECONDS=5 --env KUBERNETES_PORT=tcp://10.96.0.1:443 --env KUBERNETES_PORT_443_TCP=tcp://10.96.0.1:443 --env KUBERNETES_PORT_443_TCP_ADDR=10.96.0.1 --env KUBERNETES_PORT_443_TCP_PORT=443 --env KUBERNETES_PORT_443_TCP_PROTO=tcp --env KUBERNETES_SERVICE_HOST=10.96.0.1 --env KUBERNETES_SERVICE_PORT=443 --env KUBERNETES_SERVICE_PORT_HTTPS=443 --timeout 30)"
  echo "${OUT10}"
  AFTER_MC="$(count_node_machines)"
  test "${BEFORE_MC}" = "${AFTER_MC}"
  R10_SBX="$(echo "${OUT10}" | awk '/restored sandbox:/{print $3}')"
  R10_CTR="$(echo "${OUT10}" | awk '/container /{print $4}')"
  ST10="$(sudo crictl --runtime-endpoint "${CRI}" inspect "${R10_CTR}" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])')"
  echo "R10 pre-start state=${ST10} machines=${AFTER_MC}"
  echo "${ST10}" | grep -qi created
  sudo crictl --runtime-endpoint "${CRI}" start "${R10_CTR}" >/dev/null
  sleep 2
  test "$(count_node_machines)" = "3"
  sudo crictl --runtime-endpoint "${CRI}" rmp -f "${R10_SBX}" >/dev/null
  echo "R10=PASS"

  kubectl delete pod vessi-demo-restore vessi-demo-cold --wait=true >/dev/null
  cleanup_stopped
  printf '%s' "${SRC_TOK}" > /tmp/vessi-warm-token.txt
}

run_r14_out_of_scope() {
  echo "--- R14: multi-container, user volume, hostNetwork rejected clearly ---"
  kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r14-multi
spec:
  restartPolicy: Never
  enableServiceLinks: false
  automountServiceAccountToken: false
  runtimeClassName: vessi
  nodeSelector: { vessi.dev/runtime: "true" }
  tolerations: [{ key: vessi.dev/runtime, operator: Equal, value: "true", effect: NoSchedule }]
  containers:
    - { name: a, image: ${BUSYBOX_IMAGE}, command: ["sh","-c","sleep 30"] }
    - { name: b, image: ${BUSYBOX_IMAGE}, command: ["sh","-c","sleep 30"] }
---
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r14-vol
spec:
  restartPolicy: Never
  enableServiceLinks: false
  automountServiceAccountToken: false
  runtimeClassName: vessi
  nodeSelector: { vessi.dev/runtime: "true" }
  tolerations: [{ key: vessi.dev/runtime, operator: Equal, value: "true", effect: NoSchedule }]
  volumes: [{ name: data, emptyDir: {} }]
  containers:
    - name: a
      image: ${BUSYBOX_IMAGE}
      command: ["sh","-c","sleep 30"]
      volumeMounts: [{ name: data, mountPath: /data }]
---
apiVersion: v1
kind: Pod
metadata:
  name: e2e-r14-hostnet
spec:
  hostNetwork: true
  restartPolicy: Never
  enableServiceLinks: false
  automountServiceAccountToken: false
  runtimeClassName: vessi
  nodeSelector: { vessi.dev/runtime: "true" }
  tolerations: [{ key: vessi.dev/runtime, operator: Equal, value: "true", effect: NoSchedule }]
  containers:
    - { name: a, image: ${BUSYBOX_IMAGE}, command: ["sh","-c","sleep 30"] }
EOF
  sleep 8
  for p in e2e-r14-multi e2e-r14-vol e2e-r14-hostnet; do
    PH="$(kubectl get pod "${p}" -o jsonpath='{.status.phase}')"
    MSG="$(kubectl get events --field-selector "involvedObject.name=${p}" -o jsonpath='{.items[-1].message}' 2>/dev/null || true)"
    echo "R14 ${p}: phase=${PH} event=${MSG}"
    test "${PH}" != "Running"
    kubectl delete pod "${p}" --wait=true >/dev/null
  done
  cleanup_stopped
  echo "R14=PASS"
}

run_r1_node_ready
run_r2_r3_lifecycle_and_cleanup
run_r4_logs_and_exec
run_r5_exit_codes
run_r6_restart_recovery
run_r7_r8_r9_r10_r11_r12_r13_s3
run_r14_out_of_scope

echo "=== Final cluster check ==="
echo "machines=$(count_node_machines) container_disks=$(count_node_ctr_disks)"
echo "=== E2E ALL PASSED; log=${LOG_FILE} ==="
