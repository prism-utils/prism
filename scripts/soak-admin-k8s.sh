#!/usr/bin/env bash
# 768Mi pod soak of prism-store against a *copy* of the admin hot store.
# hostPath is /tmp/soak-runs/<label>/data — never /var/lib/homelab/prism-store.
#
# STRESS=1: HOT_SNAPSHOT_SECONDS=5 and POST /sql COUNT DISTINCT each ingest
# so snapshot + distinct overlap under load (the 1.0.31 OOM shape).
# DUCKDB_MEMORY_LIMIT is the *total* DuckDB budget (store splits engine 2/3 +
# extra 1/3). Two concurrent /sql hits the extra-instance semaphore (200 vs 429).
set -euo pipefail

LABEL="${LABEL:?}"
IMAGE="${IMAGE:?}"
NS="${NS:-soak-prism}"
SRC="${SRC:-/tmp/soak-admin-src}"
ROOT="${ROOT:-/tmp/soak-runs/${LABEL}}"
PORT="${PORT:-18080}"
DURATION_SEC="${DURATION_SEC:-1800}"
INGEST_EVERY_SEC="${INGEST_EVERY_SEC:-10}"
LIMITS="${LIMITS:-1}"
STRESS="${STRESS:-0}"
WINDOW="${WINDOW:-/tmp/soak-ingest/window.parquet}"
TENANT="${TENANT:-user-fknjdouh-apps}"
PF_LOG="${ROOT}/port-forward.log"
SNAP_SEC=15
if [[ "$STRESS" == "1" ]]; then
  SNAP_SEC=5
fi

if [[ ! -d "$SRC/$TENANT" ]]; then
  echo "missing copy $SRC/$TENANT" >&2
  exit 1
fi
if [[ ! -f "$WINDOW" ]]; then
  echo "missing $WINDOW" >&2
  exit 1
fi

export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
kubectl get ns "$NS" >/dev/null 2>&1 || kubectl create ns "$NS"

sudo rm -rf "$ROOT"
mkdir -p "$ROOT/data" "$ROOT/cold"
cp -a "$SRC/$TENANT" "$ROOT/data/$TENANT"
sudo chown -R 472:472 "$ROOT/data" "$ROOT/cold"

LIMIT_ENV=""
if [[ "$LIMITS" == "1" ]]; then
  LIMIT_ENV=$(cat <<'EOF'
        - name: MAX_SERIES_PER_TENANT
          value: "250000"
        - name: MAX_INGEST_BYTES_PER_TENANT_PER_MIN
          value: "67108864"
EOF
)
fi

POD="soak-${LABEL}"
kubectl -n "$NS" delete pod "$POD" --ignore-not-found --wait=false >/dev/null 2>&1 || true
sleep 1

cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: ${POD}
  namespace: ${NS}
  labels:
    app: soak-prism-store
spec:
  restartPolicy: Never
  containers:
    - name: store
      image: ${IMAGE}
      imagePullPolicy: IfNotPresent
      ports:
        - containerPort: 8080
      env:
        - name: DATA_DIR
          value: /data
        - name: COLD_DATA_DIR
          value: /data-cold
        - name: LISTEN_ADDR
          value: ":8080"
        - name: AUTH_MODE
          value: none
        - name: ROUTE_PREFIX
          value: /prism-proxy
        - name: RUN_JOBS
          value: "true"
        - name: HOT_WINDOW_MINUTES
          value: "1440"
        - name: HOT_SNAPSHOT_SECONDS
          value: "${SNAP_SEC}"
        - name: HOT_SEGMENT_FORMAT
          value: duckdb
        - name: DUCKDB_MEMORY_LIMIT
          value: 307MB
        - name: DUCKDB_THREADS
          value: "1"
        - name: SQL_API_QUEUE_ENABLED
          value: "false"
        - name: SQL_API_MAX_INFLIGHT
          value: "1"
        - name: GOMEMLIMIT
          value: 268MiB
        - name: MEMORY_OBSERVE
          value: "true"
        - name: METRICS_ENABLED
          value: "true"
        - name: ALLOWED_ARTIFACTS
          value: metrics-raw,logs-raw,logs-template,logs-summary,alert-events
${LIMIT_ENV}
      resources:
        requests:
          cpu: 100m
          memory: 768Mi
        limits:
          cpu: "2"
          memory: 768Mi
      volumeMounts:
        - name: data
          mountPath: /data
        - name: cold
          mountPath: /data-cold
  volumes:
    - name: data
      hostPath:
        path: ${ROOT}/data
        type: Directory
    - name: cold
      hostPath:
        path: ${ROOT}/cold
        type: Directory
EOF

kubectl -n "$NS" wait --for=condition=Ready "pod/${POD}" --timeout=180s || {
  kubectl -n "$NS" describe pod "$POD" | tail -40
  kubectl -n "$NS" logs "$POD" | tail -40 || true
  exit 1
}

kubectl -n "$NS" port-forward "pod/${POD}" "${PORT}:8080" >"$PF_LOG" 2>&1 &
PFPID=$!
trap 'kill $PFPID 2>/dev/null || true' EXIT
sleep 2

LOG="$ROOT/store.log"
CSV="$ROOT/rss.csv"
echo "unix_s,elapsed_s,cgroup_bytes,rss_bytes,heap_inuse,cgroup_metric,duckdb_limit,phase,restart" >"$CSV"

cgroup_path() {
  local cid
  cid=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.containerStatuses[0].containerID}' | sed 's#.*://##')
  find /sys/fs/cgroup -path "*${cid}*" -name memory.current 2>/dev/null | head -1
}

CGFILE=""
for i in $(seq 1 30); do
  CGFILE=$(cgroup_path || true)
  [[ -n "$CGFILE" ]] && break
  sleep 1
done
echo "cgroup_file=$CGFILE" | tee "$ROOT/cgroup.txt"

READY=0
for i in $(seq 1 120); do
  if curl -sf "http://127.0.0.1:${PORT}/metrics" >/dev/null; then
    READY=1
    break
  fi
  phase=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || echo Missing)
  if [[ "$phase" != "Pending" && "$phase" != "Running" ]]; then
    echo "pod phase=$phase before ready" >&2
    break
  fi
  sleep 1
done
echo "ready=$READY" | tee "$ROOT/ready.txt"
kubectl -n "$NS" logs "$POD" >"$LOG" 2>/dev/null || true

sample() {
  local elapsed="$1"
  kubectl -n "$NS" logs "$POD" --tail=5000 >"$LOG" 2>/dev/null || true
  local phase restart rss cg heap cgm ddb
  phase=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || echo missing)
  restart=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.containerStatuses[0].restartCount}' 2>/dev/null || echo 0)
  local pid
  pid=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.containerStatuses[0].containerID}' >/dev/null
    docker inspect -f '{{.State.Pid}}' 2>/dev/null || true)
  rss=0
  if [[ -n "${CGFILE}" && -f "${CGFILE}" ]]; then
    cg=$(cat "$CGFILE")
  else
    cg=0
  fi
  heap=$(curl -sf "http://127.0.0.1:${PORT}/metrics" 2>/dev/null | awk '$1=="go_memstats_heap_inuse_bytes"{print $2;exit}') || true
  cgm=$(curl -sf "http://127.0.0.1:${PORT}/metrics" 2>/dev/null | awk '/prism_store_cgroup_memory_bytes\{kind="current"\}/{print $2;exit}') || true
  ddb=$(curl -sf "http://127.0.0.1:${PORT}/metrics" 2>/dev/null | awk '$1=="prism_store_duckdb_memory_limit_bytes"{print $2;exit}') || true
  rss=$(curl -sf "http://127.0.0.1:${PORT}/metrics" 2>/dev/null | awk '$1=="process_resident_memory_bytes"{print $2;exit}') || true
  echo "$(date +%s),${elapsed},${cg:-0},${rss:-0},${heap:-},${cgm:-},${ddb:-},${phase},${restart}" >>"$CSV"
}

START=$(date +%s)
INGEST_URL="http://127.0.0.1:${PORT}/prism-proxy/${TENANT}/ingest/metrics-raw"
POSTS=0
OK=0
FAIL=0
SQL_OK=0
SQL_REJECT=0
SQL_OTHER=0
next_ingest=$START
elapsed=0
while [[ $elapsed -lt $DURATION_SEC ]]; do
  now=$(date +%s)
  elapsed=$((now - START))
  phase=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || echo missing)
  if [[ "$phase" != "Running" ]]; then
    sample "$elapsed"
    echo "stopped at ${elapsed}s phase=$phase" | tee "$ROOT/stop.txt"
    kubectl -n "$NS" get pod "$POD" -o json | python3 -c "import json,sys; p=json.load(sys.stdin); cs=p['status']['containerStatuses'][0]; print('oom', cs.get('state',{}).get('terminated',{}).get('reason'), 'exit', cs.get('state',{}).get('terminated',{}).get('exitCode'))" | tee -a "$ROOT/stop.txt" || true
    break
  fi
  if [[ $now -ge $next_ingest ]]; then
    code=$(curl -sS -o /tmp/soak-ingest-body-${LABEL}.txt -w '%{http_code}' \
      -H 'Content-Type: application/vnd.apache.parquet' \
      --data-binary "@${WINDOW}" \
      --max-time 30 \
      "$INGEST_URL" || echo 000)
    POSTS=$((POSTS + 1))
    if [[ "$code" == "204" ]]; then
      OK=$((OK + 1))
    else
      FAIL=$((FAIL + 1))
      echo "ingest http=$code at ${elapsed}s $(head -c 200 /tmp/soak-ingest-body-${LABEL}.txt)" >>"$ROOT/ingest-errors.log"
    fi
    next_ingest=$((now + INGEST_EVERY_SEC))
    if [[ "$STRESS" == "1" ]]; then
      SQL_URL="http://127.0.0.1:${PORT}/prism-proxy/${TENANT}/sql"
      SQL_BODY='{"sql":"SELECT COUNT(*) FROM (SELECT DISTINCT \"__name__\", labels FROM metrics)"}'
      record_sql() {
        local n="$1" code
        code=$(curl -sS -o "${ROOT}/sql-body-${n}.txt" -w '%{http_code}' \
          -H 'Content-Type: application/json' \
          --data "$SQL_BODY" --max-time 60 "$SQL_URL" || echo 000)
        echo "$code" >"${ROOT}/sql-code-${n}.txt"
      }
      sample "$elapsed"
      record_sql 1 &
      sql_pid1=$!
      record_sql 2 &
      sql_pid2=$!
      wait "$sql_pid1" "$sql_pid2" || true
      for n in 1 2; do
        code=$(cat "${ROOT}/sql-code-${n}.txt" 2>/dev/null || echo 000)
        echo "sql http=$code at ${elapsed}s n=$n" >>"$ROOT/sql-stress.log"
        case "$code" in
          200) SQL_OK=$((SQL_OK + 1)) ;;
          429|503) SQL_REJECT=$((SQL_REJECT + 1)) ;;
          *) SQL_OTHER=$((SQL_OTHER + 1)) ;;
        esac
      done
    fi
  fi
  sample "$elapsed"
  sleep 5
done
sample "$(($(date +%s) - START))" || true

{
  echo "label=$LABEL image=$IMAGE posts=$POSTS ok=$OK fail=$FAIL sql_ok=$SQL_OK sql_reject=$SQL_REJECT sql_other=$SQL_OTHER duration=$(($(date +%s) - START))"
  kubectl -n "$NS" get pod "$POD" -o jsonpath='phase={.status.phase}{"\n"}' || true
  echo "--- COUNT DISTINCT refresh ---"
  grep -c "hot series count refresh" "$LOG" || echo 0
  grep "hot series count refresh" "$LOG" || true
  echo "--- EXCEPT against hot ---"
  grep -c "hot series except" "$LOG" || echo 0
  grep "hot series except" "$LOG" || true
  echo "--- csv ---"
  python3 - <<PY
import csv
p="$CSV"
rows=list(csv.DictReader(open(p)))
def num(x):
    try: return int(float(x))
    except: return 0
cgs=[num(r["cgroup_bytes"]) for r in rows]
rss=[num(r["rss_bytes"]) for r in rows]
print(f"samples={len(rows)} cgroup_peak={max(cgs) if cgs else 0} rss_peak={max(rss) if rss else 0}")
if len(cgs)>=6:
    a=sum(cgs[:3])/3; b=sum(cgs[-3:])/3
    print(f"cgroup_trend_start={a:.0f} end={b:.0f} delta={b-a:.0f}")
PY
} | tee "$ROOT/summary.txt"

kill "$PFPID" 2>/dev/null || true
echo "wrote $ROOT"
