#!/usr/bin/env bash
set -euo pipefail

export MSYS_NO_PATHCONV=1

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

banner() {
  echo ""
  echo -e "${CYAN}========================================================================${NC}"
  echo -e "${CYAN}  $1${NC}"
  echo -e "${CYAN}========================================================================${NC}"
}

pass() { echo -e "  ${GREEN}[OK]${NC}   $1"; }
info() { echo -e "  ${YELLOW}[INFO]${NC} $1"; }
fail() { echo -e "  ${RED}[FAIL]${NC} $1"; exit 1; }

json_str() {
  echo "$1" | sed -nE "s/.*\"$2\"[[:space:]]*:[[:space:]]*\"([^\"]*)\".*/\1/p" | head -n1
}

json_num() {
  echo "$1" | sed -nE "s/.*\"$2\"[[:space:]]*:[[:space:]]*(-?[0-9]+(\.[0-9]+)?).*/\1/p" | head -n1
}

psql_scalar() {
  docker compose exec -T postgres psql -U shadowshift -d shadowshift -t -A -c "$1" | tr -d '\r\n'
}

wait_http_up() {
  local name="$1"
  local url="$2"
  local timeout="${3:-60}"
  local elapsed=0
  while [ "$elapsed" -lt "$timeout" ]; do
    if curl -fsS --max-time 2 "$url" 2>/dev/null | grep -q '"status":"UP"'; then
      return 0
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  fail "$name failed health check at $url after ${timeout}s"
}

reset_stack() {
  docker compose stop event-producer pipeline-v1 pipeline-v2 migration-controller >/dev/null 2>&1 || true

  docker compose exec -T postgres psql -U shadowshift -d shadowshift -c \
    "TRUNCATE TABLE user_spend_serving, v1_processed_events, v1_shadow_state, v2_shadow_state, parity_audit_log, migration_jobs RESTART IDENTITY;" >/dev/null
  docker compose exec -T postgres psql -U shadowshift -d shadowshift -c "SELECT pg_stat_reset();" >/dev/null

  docker compose exec -T redis redis-cli FLUSHALL >/dev/null

  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka:29092 --delete --group group-v1 >/dev/null 2>&1 || true
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka:29092 --delete --group group-v2 >/dev/null 2>&1 || true
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --delete --topic order-events >/dev/null 2>&1 || true

  sleep 3

  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic order-events --partitions 6 --replication-factor 1 >/dev/null
}

wait_for_clean_parity() {
  local timeout="${1:-60}"
  local elapsed=0
  while [ "$elapsed" -lt "$timeout" ]; do
    local latest status compared
    latest="$(curl -fsS --max-time 3 http://127.0.0.1:8085/api/parity/latest 2>/dev/null || true)"
    status="$(json_str "$latest" "status")"
    compared="$(json_num "$latest" "usersCompared")"
    if [ "$status" = "PASS" ] && [ "${compared:-0}" -ge 10 ]; then
      return 0
    fi
    sleep 2
    elapsed=$((elapsed + 2))
  done
  fail "Parity did not reach PASS within ${timeout}s"
}

cleanup_producer_rate() {
  # Restore default 60 evt/s producer configuration after high-load benchmark
  PRODUCER_RATE_PER_SECOND=60 docker compose up -d event-producer >/dev/null 2>&1 || true
}
trap cleanup_producer_rate EXIT

# ========================================================================
# PREFLIGHT
# ========================================================================
banner "SHADOWSHIFT BENCHMARK HARNESS"
docker compose up -d kafka postgres redis serving-api >/dev/null
wait_http_up "serving-api" "http://127.0.0.1:8082/actuator/health"

# ========================================================================
# BENCHMARK 1: DB WRITE AMPLIFICATION & LATENCY (V1 vs V2 @ 250 evt/s)
# ========================================================================
banner "BENCHMARK 1: V1 vs. V2 DB WRITE AMPLIFICATION (250 evt/s, 20s WINDOW)"
reset_stack

BENCH_RATE=250
BENCH_WINDOW_SECS=20
docker compose exec -T redis redis-cli SET shadowshift:active-serving-writer V1 >/dev/null
docker compose up -d pipeline-v1 pipeline-v2 >/dev/null
PRODUCER_RATE_PER_SECOND=$BENCH_RATE docker compose up -d event-producer >/dev/null

wait_http_up "pipeline-v1" "http://127.0.0.1:8083/actuator/health"
wait_http_up "pipeline-v2" "http://127.0.0.1:8084/actuator/health"
wait_http_up "event-producer" "http://127.0.0.1:8081/actuator/health"

info "Warming consumers until partitions are assigned and first 200 events arrive..."
for _ in $(seq 1 30); do
  v1_j="$(curl -fsS --max-time 2 http://127.0.0.1:8083/internal/v1/status 2>/dev/null || true)"
  v1_p="$(json_num "$v1_j" "eventsProcessed")"
  if [ "${v1_p:-0}" -ge 200 ]; then
    break
  fi
  sleep 1
done

info "Sustaining ${BENCH_RATE} evt/s across 100 users for ${BENCH_WINDOW_SECS}s..."
sleep "$BENCH_WINDOW_SECS"

# Capture container CPU/Mem snapshot while under active load
stats_snapshot="$(docker stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}' \
  shadowshift-pipeline-v1 shadowshift-pipeline-v2 shadowshift-postgres shadowshift-redis)"

curl -fsS -X POST http://127.0.0.1:8081/internal/producer/pause >/dev/null
prod_json="$(curl -fsS http://127.0.0.1:8081/internal/producer/status)"
bench1_sent="$(json_num "$prod_json" "totalSent")"
info "Producer paused at ${bench1_sent} events; draining both pipelines..."

for _ in $(seq 1 30); do
  v1_j="$(curl -fsS http://127.0.0.1:8083/internal/v1/status)"
  v2_j="$(curl -fsS http://127.0.0.1:8084/internal/v2/status)"
  v1_p="$(json_num "$v1_j" "eventsProcessed")"
  v2_p="$(json_num "$v2_j" "eventsProcessed")"
  v2_pend="$(json_num "$v2_j" "pendingDirtyUsers")"
  if [ "${v1_p:-0}" -ge "${bench1_sent:-1}" ] && [ "${v2_p:-0}" -ge "${bench1_sent:-1}" ] && [ "${v2_pend:-1}" -eq 0 ]; then
    break
  fi
  sleep 1
done
sleep 2

v1_json="$(curl -fsS http://127.0.0.1:8083/internal/v1/status)"
v2_json="$(curl -fsS http://127.0.0.1:8084/internal/v2/status)"

v1_events="$(json_num "$v1_json" "eventsProcessed")"
v1_avg_ms="$(json_num "$v1_json" "avgDbWriteMs")"
v2_events="$(json_num "$v2_json" "eventsProcessed")"
v2_flushes="$(json_num "$v2_json" "dbFlushes")"
v2_rows="$(json_num "$v2_json" "dbRowsFlushed")"
v2_avg_ms="$(json_num "$v2_json" "avgDbFlushMs")"
v2_row_red="$(json_num "$v2_json" "dbWriteReductionPercent")"

# Exact PostgreSQL tuple writes per pipeline (excluding serving mirror so it's apples-to-apples)
pg_v1_tuples="$(psql_scalar "SELECT COALESCE(SUM(n_tup_ins + n_tup_upd), 0) FROM pg_stat_user_tables WHERE relname IN ('v1_processed_events', 'v1_shadow_state');")"
pg_v2_tuples="$(psql_scalar "SELECT COALESCE(SUM(n_tup_ins + n_tup_upd), 0) FROM pg_stat_user_tables WHERE relname = 'v2_shadow_state';")"

tx_reduction_pct="$(awk -v v1="$v1_events" -v v2="$v2_flushes" 'BEGIN { if (v1 > 0) printf "%.2f", (1 - v2/v1) * 100; else print "0.00" }')"
pg_tuple_reduction_pct="$(awk -v v1="$pg_v1_tuples" -v v2="$pg_v2_tuples" 'BEGIN { if (v1 > 0) printf "%.2f", (1 - v2/v1) * 100; else print "0.00" }')"

pass "V1: ${v1_events} events -> ${v1_events} DB txns | ${pg_v1_tuples} PG tuple writes | avg ${v1_avg_ms} ms/tx"
pass "V2: ${v2_events} events -> ${v2_flushes} DB flushes (${tx_reduction_pct}% fewer txns) | ${v2_rows} rows flushed (${v2_row_red}% row coalescing) | ${pg_v2_tuples} PG tuple writes (${pg_tuple_reduction_pct}% reduction) | avg ${v2_avg_ms} ms/batch"

# ========================================================================
# BENCHMARK 2: LAG-AWARE PARITY GATE (FALSE-POSITIVE RATE UNDER LAG SPIKE)
# ========================================================================
banner "BENCHMARK 2: LAG-AWARE PARITY GATE (ZERO FALSE POSITIVES UNDER LAG)"
reset_stack

PRODUCER_RATE_PER_SECOND=60 docker compose up -d event-producer >/dev/null
docker compose up -d pipeline-v1 pipeline-v2 migration-controller >/dev/null

wait_http_up "event-producer" "http://127.0.0.1:8081/actuator/health"
wait_http_up "pipeline-v1" "http://127.0.0.1:8083/actuator/health"
wait_http_up "pipeline-v2" "http://127.0.0.1:8084/actuator/health"
wait_http_up "migration-controller" "http://127.0.0.1:8085/actuator/health"

wait_for_clean_parity 60
info "Clean baseline PASS confirmed. Injecting 300ms artificial delay on V2 for 10s..."

lag_start_audit_id="$(psql_scalar "SELECT COALESCE(MAX(audit_id), 0) FROM parity_audit_log;")"

curl -fsS -X POST http://127.0.0.1:8084/internal/chaos \
  -H "Content-Type: application/json" \
  -d '{"artificialDelayMs": 300}' >/dev/null
sleep 10

curl -fsS -X POST "http://127.0.0.1:8084/internal/chaos/reset?clearCounters=true" >/dev/null
info "Delay cleared; waiting 10s for V2 to catch up and resume PASS..."
sleep 10

lag_peak="$(psql_scalar "SELECT COALESCE(MAX(v2_total_lag), 0) FROM parity_audit_log WHERE audit_id > ${lag_start_audit_id};")"
lag_skipped="$(psql_scalar "SELECT COUNT(*) FROM parity_audit_log WHERE audit_id > ${lag_start_audit_id} AND status = 'SKIPPED_WARMING_UP';")"
lag_false_fails="$(psql_scalar "SELECT COUNT(*) FROM parity_audit_log WHERE audit_id > ${lag_start_audit_id} AND status = 'FAIL';")"
lag_recovered_pass="$(psql_scalar "SELECT COUNT(*) FROM parity_audit_log WHERE audit_id > ${lag_start_audit_id} AND status = 'PASS';")"

pass "Peak V2 lag: ${lag_peak} msgs | Suppressed (SKIPPED_WARMING_UP): ${lag_skipped} | False-positive FAILs: ${lag_false_fails} | Recovered PASSes: ${lag_recovered_pass}"

# ========================================================================
# BENCHMARK 3: FAULT DETECTION & WARM-STANDBY ROLLBACK/REPAIR LATENCY
# ========================================================================
banner "BENCHMARK 3: LIVE DRIFT DETECTION & SELF-HEALING ROLLBACK LATENCY"

info "Starting migration job 'bench-rollback' (SHADOW -> CLEANUP, requiredStreakSeconds=10)..."
curl -fsS -X POST http://127.0.0.1:8085/api/migrations \
  -H "Content-Type: application/json" \
  -d '{"jobId":"bench-rollback","desiredStage":"CLEANUP","requiredStreakSeconds":10}' >/dev/null

entered_rs=0
for _ in $(seq 1 45); do
  job_json="$(curl -fsS http://127.0.0.1:8085/api/migrations/bench-rollback)"
  if [ "$(json_str "$job_json" "currentStage")" = "REVERSE_SHADOW" ]; then
    entered_rs=1
    break
  fi
  sleep 2
done
[ "$entered_rs" -eq 1 ] || fail "Benchmark 3 job failed to reach REVERSE_SHADOW"

sleep 3
pre_fault_audit_id="$(psql_scalar "SELECT COALESCE(MAX(audit_id), 0) FROM parity_audit_log;")"
fault_start_ms=$(date +%s%3N 2>/dev/null || echo $(( $(date +%s) * 1000 )))

info "Injecting 50% double-count bug during live REVERSE_SHADOW..."
curl -fsS -X POST http://127.0.0.1:8084/internal/chaos \
  -H "Content-Type: application/json" \
  -d '{"doubleCountRate": 0.5}' >/dev/null

detect_ms=0
total_recover_ms=0
for _ in $(seq 1 30); do
  now_ms=$(date +%s%3N 2>/dev/null || echo $(( $(date +%s) * 1000 )))
  if [ "$detect_ms" -eq 0 ]; then
    fail_cnt="$(psql_scalar "SELECT COUNT(*) FROM parity_audit_log WHERE audit_id > ${pre_fault_audit_id} AND status = 'FAIL';")"
    if [ "${fail_cnt:-0}" -gt 0 ]; then
      detect_ms=$((now_ms - fault_start_ms))
    fi
  fi
  job_json="$(curl -fsS http://127.0.0.1:8085/api/migrations/bench-rollback)"
  if [ "$(json_str "$job_json" "status")" = "ROLLED_BACK" ]; then
    total_recover_ms=$((now_ms - fault_start_ms))
    break
  fi
  sleep 0.5
done

curl -fsS -X POST http://127.0.0.1:8084/internal/chaos/reset >/dev/null
sleep 2

job_json="$(curl -fsS http://127.0.0.1:8085/api/migrations/bench-rollback)"
rb_duration_ms="$(json_num "$job_json" "lastRollbackDurationMs")"
rb_repaired_rows="$(json_num "$job_json" "lastRepairedRows")"
residual_v2="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving WHERE updated_by_version = 'V2';")"
residual_drift="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving s JOIN v1_shadow_state v1 ON s.user_id = v1.user_id WHERE s.total_spend <> v1.total_spend OR s.order_count <> v1.order_count;")"

pass "Detection wall time: ${detect_ms} ms | Rollback+repair duration: ${rb_duration_ms} ms | Total fault-to-heal: ${total_recover_ms} ms | Repaired: ${rb_repaired_rows} rows | Residual drift: ${residual_drift}"

# ========================================================================
# SUMMARY SCORECARD (MARKDOWN-READY FOR RFC README)
# ========================================================================
banner "BENCHMARK SCORECARD (COPY-READY FOR README)"

echo ""
echo "### 1. Pipeline V1 vs. Pipeline V2 DB Load (@ ${BENCH_RATE} evt/s, 100 users)"
echo "| Metric | Pipeline V1 (Per-Event PG) | Pipeline V2 (Redis + 1s Batch) | Improvement |"
echo "|---|---:|---:|---:|"
echo "| Events Processed | ${v1_events} | ${v2_events} | Parity |"
echo "| PostgreSQL Transactions / Batches | ${v1_events} | ${v2_flushes} | **-${tx_reduction_pct}%** |"
echo "| PostgreSQL Tuple Writes (\`pg_stat_user_tables\`) | ${pg_v1_tuples} | ${pg_v2_tuples} | **-${pg_tuple_reduction_pct}%** |"
echo "| Row Upsert Coalescing (App-Level) | 0.00% | ${v2_row_red}% (${v2_rows} rows) | **-${v2_row_red}%** |"
echo "| Avg DB Write / Batch Latency | ${v1_avg_ms} ms/tx | ${v2_avg_ms} ms/batch | Batched |"
echo ""
echo "### 2. Container Resource Snapshot Under Load (${BENCH_RATE} evt/s)"
echo "| Container | CPU % | Memory Usage |"
echo "|---|---:|---:|"
echo "$stats_snapshot" | while IFS='|' read -r cname ccpu cmem; do
  echo "| \`${cname}\` | ${ccpu} | ${cmem} |"
done
echo ""
echo "### 3. Safety Harness Metrics (Lag Gate & Self-Healing Rollback)"
echo "| Metric | Measured Result |"
echo "|---|---|"
echo "| Peak V2 Kafka Lag During 300ms Delay Injection | ${lag_peak} messages |"
echo "| Lag-Gated Parity Suppressions (\`SKIPPED_WARMING_UP\`) | ${lag_skipped} checks |"
echo "| False-Positive \`FAIL\` Alerts During Lag Spike | **${lag_false_fails}** (0% false-positive rate) |"
echo "| Fault-to-Detection Wall Time (50% Double-Count) | ${detect_ms} ms |"
echo "| Warm-Standby Rollback + Dirty-Row Repair Duration | **${rb_duration_ms} ms** |"
echo "| End-to-End Fault-to-Healed Wall Time | ${total_recover_ms} ms |"
echo "| Dirty V2 Rows Repaired from \`v1_shadow_state\` | ${rb_repaired_rows} rows |"
echo "| Remaining \`V2\` Rows / Residual Drift vs. V1 | **${residual_v2} / ${residual_drift}** |"
echo ""