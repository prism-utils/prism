#!/usr/bin/env bash
# 768Mi cgroup soak of prism-store against a *copy* of the admin hot store.
# Never touches /var/lib/homelab/prism-store (live hostPath).
#
# Usage:
#   BINARY=/tmp/prism-store-1.0.31 LABEL=v1.0.31-limits \
#     LIMITS=1 DURATION_SEC=1800 PORT=18081 \
#     ./scripts/soak-admin-cgroup.sh
set -euo pipefail

LABEL="${LABEL:-soak}"
BINARY="${BINARY:?set BINARY to a prism-store executable}"
SRC="${SRC:-/tmp/soak-admin-src}"
ROOT="${ROOT:-/tmp/soak-runs/${LABEL}}"
PORT="${PORT:-18080}"
DURATION_SEC="${DURATION_SEC:-1800}"
INGEST_EVERY_SEC="${INGEST_EVERY_SEC:-10}"
LIMITS="${LIMITS:-1}"
WINDOW="${WINDOW:-/tmp/soak-ingest/window.parquet}"
MEM_BYTES="${MEM_BYTES:-805306368}" # 768Mi
TENANT="${TENANT:-user-fknjdouh-apps}"

if [[ ! -x "$BINARY" && ! -f "$BINARY" ]]; then
  echo "missing BINARY=$BINARY" >&2
  exit 1
fi
chmod +x "$BINARY" || true
if [[ ! -d "$SRC/$TENANT" ]]; then
  echo "missing copy $SRC/$TENANT (copy engine.duckdb off the live hostPath first)" >&2
  exit 1
fi
if [[ ! -f "$WINDOW" ]]; then
  echo "missing ingest parquet $WINDOW" >&2
  exit 1
fi

rm -rf "$ROOT"
mkdir -p "$ROOT/data" "$ROOT/cold" "$ROOT/logs"
cp -a "$SRC/$TENANT" "$ROOT/data/$TENANT"
chmod -R a+rX "$ROOT/data"
# store uid 472 must write WAL
if command -v sudo >/dev/null; then
  sudo chown -R 472:472 "$ROOT/data" "$ROOT/cold" || chown -R "$(id -u):$(id -g)" "$ROOT/data" "$ROOT/cold"
fi

ENV_ARGS=(
  -e DATA_DIR=/data
  -e COLD_DATA_DIR=/data-cold
  -e LISTEN_ADDR=:${PORT}
  -e AUTH_MODE=none
  -e ROUTE_PREFIX=/prism-proxy
  -e RUN_JOBS=true
  -e HOT_WINDOW_MINUTES=1440
  -e HOT_SNAPSHOT_SECONDS=15
  -e HOT_SEGMENT_FORMAT=duckdb
  -e DUCKDB_MEMORY_LIMIT=307MB
  -e DUCKDB_THREADS=1
  -e GOMEMLIMIT=268MiB
  -e MEMORY_OBSERVE=true
  -e METRICS_ENABLED=true
  -e ALLOWED_ARTIFACTS=metrics-raw,logs-raw,logs-template,logs-summary,alert-events
)
if [[ "$LIMITS" == "1" ]]; then
  ENV_ARGS+=(
    -e MAX_SERIES_PER_TENANT=250000
    -e MAX_INGEST_BYTES_PER_TENANT_PER_MIN=67108864
  )
fi

IMAGE=debian:trixie-slim
docker pull "$IMAGE" >/dev/null
CID=$(docker run -d --name "soak-${LABEL}" \
  --memory="${MEM_BYTES}" --memory-swap="${MEM_BYTES}" \
  --user 472:472 \
  -p "127.0.0.1:${PORT}:${PORT}" \
  -v "$BINARY:/usr/local/bin/prism-store:ro" \
  -v "$ROOT/data:/data" \
  -v "$ROOT/cold:/data-cold" \
  "${ENV_ARGS[@]}" \
  --entrypoint /usr/local/bin/prism-store \
  "$IMAGE")
echo "$CID" >"$ROOT/cid"
echo "started $LABEL cid=$CID port=$PORT"

cgroup_current() {
  local id="${CID}"
  local short="${id:0:12}"
  local p
  for p in \
    "/sys/fs/cgroup/system.slice/docker-${id}.scope/memory.current" \
    "/sys/fs/cgroup/system.slice/docker-${short}.scope/memory.current" \
    "/sys/fs/cgroup/docker/${id}/memory.current" \
    "/sys/fs/cgroup/docker/${short}/memory.current"; do
    if [[ -f "$p" ]]; then
      cat "$p"
      return
    fi
  done
  docker stats --no-stream --format '{{.MemUsage}}' "$id" 2>/dev/null | awk '{print $1}'
}

CSV="$ROOT/rss.csv"
echo "unix_s,elapsed_s,cgroup_bytes,rss_bytes,heap_inuse,cgroup_metric,duckdb_limit,status,exit" >"$CSV"
LOG="$ROOT/store.log"
docker logs -f "$CID" >"$LOG" 2>&1 &
LOGPID=$!

READY=0
for i in $(seq 1 120); do
  if curl -sf "http://127.0.0.1:${PORT}/metrics" >/dev/null 2>&1; then
    READY=1
    break
  fi
  if ! docker inspect -f '{{.State.Running}}' "$CID" | grep -q true; then
    echo "container died before ready" >&2
    docker logs "$CID" | tail -50 >&2
    break
  fi
  sleep 1
done
echo "ready=$READY after ${i}s" | tee "$ROOT/ready.txt"

metric() {
  local name="$1"
  curl -sf "http://127.0.0.1:${PORT}/metrics" 2>/dev/null | awk -v n="$name" '$1==n {print $2; exit}'
}

sample() {
  local elapsed="$1"
  local status exitc rss cg heap cgm ddb
  status=$(docker inspect -f '{{.State.Status}}' "$CID" 2>/dev/null || echo missing)
  exitc=$(docker inspect -f '{{.State.OOMKilled}} {{.State.ExitCode}}' "$CID" 2>/dev/null || echo "false -1")
  cg=$(cgroup_current || echo 0)
  rss=$(docker inspect -f '{{.State.Pid}}' "$CID" 2>/dev/null | awk '{print $1}' | xargs -I{} awk '/VmRSS:/ {print $2*1024}' /proc/{}/status 2>/dev/null || echo 0)
  heap=$(metric go_memstats_heap_inuse_bytes)
  cgm=$(metric 'prism_store_cgroup_memory_bytes{kind="current"}')
  if [[ -z "$cgm" ]]; then
    cgm=$(curl -sf "http://127.0.0.1:${PORT}/metrics" 2>/dev/null | awk '/prism_store_cgroup_memory_bytes{kind="current"}/ {print $2; exit}')
  fi
  ddb=$(metric prism_store_duckdb_memory_limit_bytes)
  echo "$(date +%s),${elapsed},${cg:-0},${rss:-0},${heap:-},${cgm:-},${ddb:-},${status},${exitc}" >>"$CSV"
}

START=$(date +%s)
INGEST_URL="http://127.0.0.1:${PORT}/prism-proxy/${TENANT}/ingest/metrics-raw"
POSTS=0
OK=0
FAIL=0
next_ingest=$START
elapsed=0
while [[ $elapsed -lt $DURATION_SEC ]]; do
  now=$(date +%s)
  elapsed=$((now - START))
  if ! docker inspect -f '{{.State.Running}}' "$CID" 2>/dev/null | grep -q true; then
    sample "$elapsed"
    echo "stopped at ${elapsed}s $(docker inspect -f 'oom={{.State.OOMKilled}} exit={{.State.ExitCode}}' "$CID")" | tee "$ROOT/stop.txt"
    break
  fi
  if [[ $now -ge $next_ingest ]]; then
    code=$(curl -sS -o /tmp/soak-ingest-body.txt -w '%{http_code}' \
      -H 'Content-Type: application/vnd.apache.parquet' \
      --data-binary "@${WINDOW}" \
      --max-time 30 \
      "$INGEST_URL" || echo 000)
    POSTS=$((POSTS + 1))
    if [[ "$code" == "204" ]]; then
      OK=$((OK + 1))
    else
      FAIL=$((FAIL + 1))
      echo "ingest http=$code at ${elapsed}s" >>"$ROOT/ingest-errors.log"
    fi
    next_ingest=$((now + INGEST_EVERY_SEC))
  fi
  sample "$elapsed"
  sleep 5
done
sample "$(($(date +%s) - START))" || true
kill "$LOGPID" 2>/dev/null || true

{
  echo "label=$LABEL posts=$POSTS ok=$OK fail=$FAIL duration=$(($(date +%s) - START))"
  docker inspect -f 'oom={{.State.OOMKilled}} exit={{.State.ExitCode}} status={{.State.Status}}' "$CID" || true
  echo "--- COUNT DISTINCT refresh ---"
  grep -c "hot series count refresh" "$LOG" || echo 0
  grep "hot series count refresh" "$LOG" || true
  echo "--- EXCEPT against hot ---"
  grep -c "hot series except" "$LOG" || echo 0
  grep "hot series except" "$LOG" || true
  echo "--- csv peak ---"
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

docker rm -f "$CID" >/dev/null 2>&1 || true
echo "wrote $ROOT"
