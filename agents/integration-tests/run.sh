#!/usr/bin/env bash
# Integration tests (Step 19): run the scenarios as Jobs in the cluster, one Job per scenario, in parallel.
#
#   run.sh start   [tag] [scenario ...]  start a run, prints RUN_ID=<id>   (tag: integration-tests image, default latest)
#   run.sh status  <run id>              one line per Job; prints STATE=running|passed|failed, exit 0 passed / 1 failed / 2 running
#   run.sh logs    <run id>              pytest output of every Job
#   run.sh cleanup [run id]              delete the run's Jobs and e2e workloads (no id: every e2e run);
#                                        the web-apps part runs as an e2e-runner Job
#   run.sh wait    <run id> [minutes]    poll status until done (needs direct kubectl access)
#
# Scenarios: platform kill_pods oom broken_image overload (tests/test_<scenario>.py).
# Needs only bash + kubectl, so it runs inside `az aks command invoke` (no kubelogin needed):
#   az aks command invoke -g rg-smartaks-dev -n aks-smartaks-dev --file run.sh --command "bash run.sh start"
# The runner identity, RBAC and settings (ConfigMap e2e-runner) are kept by Flux:
# agents/integration-tests/manifests. Callers need, in namespace e2e only: Jobs (read/write/delete),
# ConfigMaps (read) and pods (read, incl. logs): the CI identity's custom Azure role (terraform/main.tf).
set -euo pipefail

NS=e2e
RUN_LABEL=agents.io/e2e-run
ALL_SCENARIOS="platform kill_pods oom broken_image overload"

die() { echo "error: $*" >&2; exit 64; }

jobs_of() { kubectl -n "$NS" get jobs -l "$RUN_LABEL=$1" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'; }

image_repo() {
  kubectl -n "$NS" get configmap e2e-runner -o jsonpath='{.data.E2E_IMAGE_REPO}' \
    || die "ConfigMap $NS/e2e-runner not found: is the Flux Kustomization integration-tests applied?"
}

# job_manifest <name> <run label> <image> <deadline seconds> <args JSON> [command JSON]
job_manifest() {
  local job="$1" run_id="$2" image="$3" deadline="$4" args="$5" command="${6:-}" command_line=""
  [[ -n "$command" ]] && command_line="          command: $command"
  cat <<MANIFEST
apiVersion: batch/v1
kind: Job
metadata:
  name: $job
  namespace: $NS
  labels: {$RUN_LABEL: "$run_id", app.kubernetes.io/name: e2e-runner, app.kubernetes.io/part-of: intelligent-aks}
spec:
  backoffLimit: 0
  activeDeadlineSeconds: $deadline
  ttlSecondsAfterFinished: 86400
  template:
    metadata:
      labels: {$RUN_LABEL: "$run_id", app.kubernetes.io/name: e2e-runner}
    spec:
      serviceAccountName: e2e-runner
      restartPolicy: Never
      nodeSelector: {role: agent}
      tolerations: [{key: role, operator: Equal, value: agent, effect: NoSchedule}]
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: pytest
          image: $image
$command_line
          args: $args
          envFrom: [{configMapRef: {name: e2e-runner}}]
          env:
            - {name: E2E_RUN_ID, value: "$run_id"}
            - {name: E2E_IMAGE, value: "$image"}
            - {name: E2E_KEEP, value: "${E2E_KEEP:-0}"}
          resources:
            requests: {cpu: 50m, memory: 128Mi}
            limits: {cpu: 500m, memory: 256Mi}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: [ALL]}
          volumeMounts: [{name: tmp, mountPath: /tmp}]
      volumes: [{name: tmp, emptyDir: {}}]
MANIFEST
}

start() {
  local tag="${1:-latest}"
  shift || true
  local scenarios="${*:-$ALL_SCENARIOS}"
  [[ "$tag" =~ ^[A-Za-z0-9_.-]{1,128}$ ]] || die "invalid image tag: $tag"
  local repo run_id image
  repo=$(image_repo)
  image="$repo:$tag"
  run_id="$(date -u +%d%H%M%S)$(printf '%02d' $((RANDOM % 100)))"
  for s in $scenarios; do
    [[ " $ALL_SCENARIOS " == *" $s "* ]] || die "unknown scenario: $s (one of: $ALL_SCENARIOS)"
    local job="e2e-${s//_/-}-$run_id"
    job_manifest "$job" "$run_id" "$image" 3000 "[\"tests/test_$s.py\"]" | kubectl apply -f - >/dev/null
    echo "started job/$job"
  done
  echo "image $image"
  echo "RUN_ID=$run_id"
}

status() {
  local run_id="${1:?run id}" state=passed n=0
  while read -r job; do
    [[ -n "$job" ]] || continue
    n=$((n + 1))
    local s f a
    s=$(kubectl -n "$NS" get job "$job" -o jsonpath='{.status.succeeded}')
    f=$(kubectl -n "$NS" get job "$job" -o jsonpath='{.status.failed}')
    a=$(kubectl -n "$NS" get job "$job" -o jsonpath='{.status.active}')
    if [[ "${s:-0}" -ge 1 ]]; then
      echo "$job passed"
    elif [[ "${f:-0}" -ge 1 ]]; then
      echo "$job FAILED"
      [[ "$state" == running ]] || state=failed
    else
      echo "$job running (active=${a:-0})"
      state=running
    fi
  done < <(jobs_of "$run_id")
  [[ $n -gt 0 ]] || die "no Jobs for run $run_id"
  echo "STATE=$state"
  case "$state" in passed) return 0 ;; failed) return 1 ;; *) return 2 ;; esac
}

logs() {
  local run_id="${1:?run id}"
  while read -r job; do
    [[ -n "$job" ]] || continue
    echo "==================== $job"
    kubectl -n "$NS" logs "job/$job" --tail=-1 2>&1 || true
  done < <(jobs_of "$run_id")
}

cleanup() {
  local run_id="${1:-}" sel="$RUN_LABEL" args="[]" job
  if [[ -n "$run_id" ]]; then
    [[ "$run_id" =~ ^[a-z0-9]{1,12}$ ]] || die "invalid run id: $run_id"
    sel="$RUN_LABEL=$run_id"
    args="[\"$run_id\"]"
  fi
  kubectl -n "$NS" delete jobs -l "$sel" --ignore-not-found --wait=false
  # web-apps: deleted by a Job under the e2e-runner ServiceAccount (callers have no rights there)
  job="e2e-cleanup-$(date -u +%d%H%M%S)"
  job_manifest "$job" cleanup "$(image_repo):${E2E_TAG:-latest}" 300 "$args" '["python", "-m", "e2e.cleanup"]' \
    | kubectl apply -f - >/dev/null
  kubectl -n "$NS" wait --for=condition=complete "job/$job" --timeout=240s >/dev/null \
    || echo "warning: job/$job did not complete in time"
  kubectl -n "$NS" logs "job/$job" --tail=-1 2>&1 || true
}

wait_run() {
  local run_id="${1:?run id}" minutes="${2:-50}" rc=2
  local deadline=$((SECONDS + minutes * 60))
  while [[ $SECONDS -lt $deadline ]]; do
    rc=0
    status "$run_id" >/dev/null || rc=$?
    [[ $rc -ne 2 ]] && break
    sleep 60
  done
  logs "$run_id"
  status "$run_id"
}

cmd="${1:-}"
shift || true
case "$cmd" in
  start) start "$@" ;;
  status) status "$@" ;;
  logs) logs "$@" ;;
  cleanup) cleanup "$@" ;;
  wait) wait_run "$@" ;;
  *) sed -n '2,16p' "$0"; exit 64 ;;
esac
