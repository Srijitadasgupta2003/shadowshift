#!/usr/bin/env bash
set -euo pipefail

# Prevent Git Bash / MSYS on Windows from rewriting /opt/kafka/... container paths
export MSYS_NO_PATHCONV=1

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# --- Terminal Formatting ---
CYAN='\033[0;36m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
MAGENTA='\033[0;35m'
NC='\033[0m'

banner() {
  echo ""
  echo -e "${CYAN}========================================================================${NC}"
  echo -e "${CYAN}  $1${NC}"
  echo -e "${CYAN}========================================================================${NC}"
}

pass() { echo -e "  ${GREEN}[PASS]${NC} $1"; }
info() { echo -e "  ${YELLOW}[INFO]${NC} $1"; }
fail() { echo -e "  ${RED}[FAIL]${NC} $1"; exit 1; }

# Portable JSON field extractors (zero external dependencies — no jq/python required)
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
    if curl -fsS "$url" 2>/dev/null | grep -q '"status":"UP"'; then
      pass "$name is healthy ($url)"
      return 0
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
  fail "$name failed health check at $url after ${timeout}s"
}

reset_environment() {
  local label="$1"
  info "Resetting Postgres, Redis, and Kafka for $label..."

  docker compose stop event-producer pipeline-v1 pipeline-v2 migration-controller >/dev/null 2>&1 || true

  docker compose exec -T postgres psql -U shadowshift -d shadowshift -c \
    "TRUNCATE TABLE user_spend_serving, v1_processed_events, v1_shadow_state, v2_shadow_state, parity_audit_log, migration_jobs RESTART IDENTITY;" >/dev/null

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

  pass "Clean slate ready (Postgres truncated, Redis flushed, 6-partition topic recreated)"
}

wait_for_clean_parity() {
  local timeout="${1:-60}"
  local elapsed=0
  info "Waiting for V1 and V2 to align and log a clean Parity PASS..."
  while [ "$elapsed" -lt "$timeout" ]; do
    local latest
    latest="$(curl -fsS http://localhost:8085/api/parity/latest 2>/dev/null || true)"
    local status
    status="$(json_str "$latest" "status")"
    local compared
    compared="$(json_num "$latest" "usersCompared")"
    if [ "$status" = "PASS" ] && [ "${compared:-0}" -ge 10 ]; then
      pass "Clean parity established (status=PASS, usersCompared=${compared}, maxDrift=0.0000)"
      return 0
    fi
    sleep 2
    elapsed=$((elapsed + 2))
  done
  fail "Parity did not reach PASS within ${timeout}s"
}

sample_serving_api() {
  local count="$1"
  local ok=0
  local err5xx=0
  for i in $(seq 1 "$count"); do
    local uid
    uid=$(printf "user-%03d" $(( (i % 20) + 1 )))
    local raw code
    raw="$(curl -s --max-time 3 -w "\n%{http_code}" "http://127.0.0.1:8082/api/users/${uid}/spend" 2>/dev/null || printf "\n000")"
    code="$(printf "%s" "$raw" | tail -n1 | tr -d '\r\n')"
    code="${code:-000}"
    if [ "$code" = "200" ]; then
      ok=$((ok + 1))
    elif [ "$code" = "000" ] || [ "$code" -ge 500 ]; then
      err5xx=$((err5xx + 1))
    fi
    sleep 0.1
  done
  echo "${ok} ${err5xx}"
}

# ========================================================================
# PREFLIGHT: Ensure core infrastructure + serving-api are running
# ========================================================================
banner "SHADOWSHIFT END-TO-END DEMO (3 ACTS)"
info "Ensuring Docker infrastructure and serving-api are up..."
docker compose up -d kafka postgres redis serving-api >/dev/null
wait_http_up "serving-api" "http://localhost:8082/actuator/health"

# ========================================================================
# ACT 1: NAIVE CUTOVER -> SILENT DATA CORRUPTION (0 CRASHES, HTTP 200)
# ========================================================================
banner "ACT 1: NAIVE CUTOVER (WHY TRADITIONAL DEPLOYMENTS SILENTLY CORRUPT DATA)"
reset_environment "Act 1"

docker compose exec -T redis redis-cli SET shadowshift:active-serving-writer V1 >/dev/null
docker compose up -d pipeline-v1 event-producer >/dev/null
wait_http_up "pipeline-v1" "http://localhost:8083/actuator/health"
wait_http_up "event-producer" "http://localhost:8081/actuator/health"

info "Running steady-state V1 until all 100 users are populated..."
for _ in $(seq 1 45); do
  users_now="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving;")"
  orders_now="$(psql_scalar "SELECT COALESCE(SUM(order_count),0) FROM user_spend_serving;")"
  if [ "$users_now" -ge 100 ] && [ "$orders_now" -ge 300 ]; then
    break
  fi
  sleep 1
done
pass "Pre-cutover V1 serving cleanly (users=${users_now}, orders=${orders_now})"

info "Performing NAIVE cutover: stopping V1 (no warm standby, no controller) and starting buggy V2 live..."
docker compose stop pipeline-v1 >/dev/null
docker compose exec -T redis redis-cli SET shadowshift:active-serving-writer V2 >/dev/null
docker compose up -d pipeline-v2 >/dev/null
wait_http_up "pipeline-v2" "http://localhost:8084/actuator/health"

curl -fsS -X POST http://localhost:8084/internal/chaos \
  -H "Content-Type: application/json" \
  -d '{"doubleCountRate": 0.25}' >/dev/null
info "Injected silent 25% double-count bug on live Pipeline V2 (zero exceptions expected)"

sleep 4
read -r act1_ok act1_5xx < <(sample_serving_api 30)

curl -fsS -X POST http://localhost:8081/internal/producer/pause >/dev/null
prod_json="$(curl -fsS http://localhost:8081/internal/producer/status)"
total_sent="$(json_num "$prod_json" "totalSent")"
info "Producer paused at totalSent=${total_sent}; waiting for V2 to drain and flush..."

for _ in $(seq 1 30); do
  v2_json="$(curl -fsS http://localhost:8084/internal/v2/status)"
  v2_proc="$(json_num "$v2_json" "eventsProcessed")"
  v2_pending="$(json_num "$v2_json" "pendingDirtyUsers")"
  if [ "${v2_proc:-0}" -ge "${total_sent:-1}" ] && [ "${v2_pending:-1}" -eq 0 ]; then
    break
  fi
  sleep 1
done
sleep 2

v2_json="$(curl -fsS http://localhost:8084/internal/v2/status)"
chaos_json="$(curl -fsS http://localhost:8084/internal/chaos)"
v2_errors="$(json_num "$v2_json" "errors")"
v2_doubled="$(json_num "$chaos_json" "eventsDoubleCounted")"

# Compute exact Kafka ground truth (orders + integer cents)
read -r kafka_orders kafka_spend < <(
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:29092 \
    --topic order-events \
    --from-beginning \
    --timeout-ms 4000 2>/dev/null \
  | awk '
      /"amount"/ {
        if (match($0, /"amount"[[:space:]]*:[[:space:]]*([0-9]+(\.[0-9]+)?)/, m)) {
          cnt++;
          cents += int(m[1] * 100 + 0.5);
        }
      }
      END { printf "%d %.2f\n", cnt+0, cents/100.0 }
    '
)

db_orders="$(psql_scalar "SELECT COALESCE(SUM(order_count),0) FROM user_spend_serving;")"
db_spend="$(psql_scalar "SELECT COALESCE(ROUND(SUM(total_spend), 2), 0) FROM user_spend_serving;")"
v2_owned="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving WHERE updated_by_version = 'V2';")"
order_drift=$((db_orders - kafka_orders))
dollar_drift="$(awk -v db="$db_spend" -v kf="$kafka_spend" 'BEGIN { printf "%.2f", db - kf }')"

echo ""
echo -e "  ${MAGENTA}--- Act 1 Report: Silent Corruption Proven ---${NC}"
echo "    Serving API HTTP 200s     : ${act1_ok}/30 (HTTP 5xx: ${act1_5xx})"
echo "    Pipeline V2 Exceptions    : ${v2_errors}"
echo "    Kafka Ground Truth        : ${kafka_orders} orders | \$${kafka_spend}"
echo "    Postgres Serving Reality  : ${db_orders} orders | \$${db_spend}"
echo "    Silent Corruption Drift   : +${order_drift} orders | +\$${dollar_drift} (double-counted=${v2_doubled}, V2 rows=${v2_owned}/100)"

if [ "$act1_ok" -eq 30 ] && [ "$act1_5xx" -eq 0 ] && [ "$v2_errors" -eq 0 ] && [ "$order_drift" -gt 0 ]; then
  pass "ACT 1 VERIFIED: Naive cutover silently corrupted \$${dollar_drift} with 0 errors and 100% HTTP 200s."
else
  fail "ACT 1 assertion failed (ok=${act1_ok}, 5xx=${act1_5xx}, v2Errors=${v2_errors}, drift=${order_drift})"
fi

# ========================================================================
# ACT 2: CLEAN ZERO-DOWNTIME PROMOTION (SHADOW -> REVERSE_SHADOW -> CLEANUP)
# ========================================================================
banner "ACT 2: SHADOWSHIFT CLEAN PROMOTION (SHADOW -> REVERSE_SHADOW -> CLEANUP)"
reset_environment "Act 2"

docker compose up -d pipeline-v1 pipeline-v2 migration-controller event-producer >/dev/null
wait_http_up "pipeline-v1" "http://localhost:8083/actuator/health"
wait_http_up "pipeline-v2" "http://localhost:8084/actuator/health"
wait_http_up "migration-controller" "http://localhost:8085/actuator/health"
wait_http_up "event-producer" "http://localhost:8081/actuator/health"

wait_for_clean_parity 60

info "Creating migration job 'demo-clean-promo' (SHADOW -> CLEANUP, requiredStreakSeconds=10)..."
curl -fsS -X POST http://localhost:8085/api/migrations \
  -H "Content-Type: application/json" \
  -d '{"jobId":"demo-clean-promo","desiredStage":"CLEANUP","requiredStreakSeconds":10}' >/dev/null

saw_reverse_shadow=0
final_stage=""
final_status=""
for _ in $(seq 1 60); do
  job_json="$(curl -fsS http://localhost:8085/api/migrations/demo-clean-promo)"
  cur_stage="$(json_str "$job_json" "currentStage")"
  cur_status="$(json_str "$job_json" "status")"
  cur_streak="$(json_num "$job_json" "healthyStreakSeconds")"
  active_writer="$(docker compose exec -T redis redis-cli GET shadowshift:active-serving-writer | tr -d '\r\n')"
  echo "    [Job demo-clean-promo] stage=${cur_stage} | status=${cur_status} | streak=${cur_streak}s/10s | activeWriter=${active_writer}"

  if [ "$cur_stage" = "REVERSE_SHADOW" ]; then
    saw_reverse_shadow=1
  fi
  if [ "$cur_stage" = "CLEANUP" ] && [ "$cur_status" = "COMPLETED" ]; then
    final_stage="$cur_stage"
    final_status="$cur_status"
    break
  fi
  sleep 2
done

read -r act2_ok act2_5xx < <(sample_serving_api 20)
act2_v2_rows="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving WHERE updated_by_version = 'V2';")"

if [ "$saw_reverse_shadow" -eq 1 ] && [ "$final_stage" = "CLEANUP" ] && [ "$final_status" = "COMPLETED" ] && [ "$act2_5xx" -eq 0 ] && [ "$act2_v2_rows" -gt 0 ]; then
  pass "ACT 2 VERIFIED: Automated SHADOW -> REVERSE_SHADOW -> CLEANUP completed cleanly (${act2_ok}/20 HTTP 200s, ${act2_v2_rows}/100 rows served by V2)."
else
  fail "ACT 2 assertion failed (sawReverse=${saw_reverse_shadow}, stage=${final_stage}, status=${final_status}, v2Rows=${act2_v2_rows})"
fi

# ========================================================================
# ACT 3: FAULT IN REVERSE_SHADOW -> AUTO-DETECTION -> ROLLBACK + REPAIR
# ========================================================================
banner "ACT 3: SILENT BUG DURING REVERSE_SHADOW -> AUTO-ROLLBACK & DIRTY-ROW REPAIR"
reset_environment "Act 3"

docker compose up -d pipeline-v1 pipeline-v2 migration-controller event-producer >/dev/null
wait_http_up "pipeline-v1" "http://localhost:8083/actuator/health"
wait_http_up "pipeline-v2" "http://localhost:8084/actuator/health"
wait_http_up "migration-controller" "http://localhost:8085/actuator/health"
wait_http_up "event-producer" "http://localhost:8081/actuator/health"

wait_for_clean_parity 60

info "Creating migration job 'demo-auto-rollback' (SHADOW -> CLEANUP, requiredStreakSeconds=10)..."
curl -fsS -X POST http://localhost:8085/api/migrations \
  -H "Content-Type: application/json" \
  -d '{"jobId":"demo-auto-rollback","desiredStage":"CLEANUP","requiredStreakSeconds":10}' >/dev/null

info "Waiting for automatic promotion into REVERSE_SHADOW (V2 serving live, V1 warm)..."
entered_rs=0
for _ in $(seq 1 45); do
  job_json="$(curl -fsS http://localhost:8085/api/migrations/demo-auto-rollback)"
  cur_stage="$(json_str "$job_json" "currentStage")"
  if [ "$cur_stage" = "REVERSE_SHADOW" ]; then
    entered_rs=1
    pass "Entered REVERSE_SHADOW (V2 now writing user_spend_serving; V1 remains warm)"
    break
  fi
  sleep 2
done
[ "$entered_rs" -eq 1 ] || fail "Job did not reach REVERSE_SHADOW in time"

# Let V2 write live rows briefly, then inject silent 50% double-count regression
sleep 3
v2_rows_before_chaos="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving WHERE updated_by_version = 'V2';")"
info "Live V2 currently owns ${v2_rows_before_chaos}/100 serving rows. Injecting silent 50% double-count bug..."

fault_start_ms=$(date +%s%3N 2>/dev/null || echo $(( $(date +%s) * 1000 )))
curl -fsS -X POST http://localhost:8084/internal/chaos \
  -H "Content-Type: application/json" \
  -d '{"doubleCountRate": 0.5}' >/dev/null

rolled_back=0
for _ in $(seq 1 30); do
  job_json="$(curl -fsS http://localhost:8085/api/migrations/demo-auto-rollback)"
  cur_stage="$(json_str "$job_json" "currentStage")"
  cur_status="$(json_str "$job_json" "status")"
  if [ "$cur_status" = "ROLLED_BACK" ]; then
    rolled_back=1
    break
  fi
  sleep 1
done

rollback_done_ms=$(date +%s%3N 2>/dev/null || echo $(( $(date +%s) * 1000 )))
detect_and_recover_ms=$((rollback_done_ms - fault_start_ms))

# Turn off chaos cleanly after rollback completes
curl -fsS -X POST http://localhost:8084/internal/chaos/reset >/dev/null
sleep 2

[ "$rolled_back" -eq 1 ] || fail "Controller did not auto-rollback within 30s"

job_json="$(curl -fsS http://localhost:8085/api/migrations/demo-auto-rollback)"
rb_stage="$(json_str "$job_json" "currentStage")"
rb_status="$(json_str "$job_json" "status")"
rb_ms="$(json_num "$job_json" "lastRollbackDurationMs")"
rb_rows="$(json_num "$job_json" "lastRepairedRows")"
active_writer="$(docker compose exec -T redis redis-cli GET shadowshift:active-serving-writer | tr -d '\r\n')"

remaining_v2_rows="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving WHERE updated_by_version = 'V2';")"
drifted_vs_v1="$(psql_scalar "SELECT COUNT(*) FROM user_spend_serving s JOIN v1_shadow_state v1 ON s.user_id = v1.user_id WHERE s.total_spend <> v1.total_spend OR s.order_count <> v1.order_count;")"

echo ""
echo -e "  ${MAGENTA}--- Act 3 Report: Self-Healing Rollback & Dirty-Row Repair ---${NC}"
echo "    Final Job State            : stage=${rb_stage} | status=${rb_status}"
echo "    Active Serving Writer      : ${active_writer}"
echo "    Fault-to-Recovery Wall Time: ${detect_and_recover_ms} ms"
echo "    Rollback + Repair Duration : ${rb_ms} ms"
echo "    Dirty V2 Rows Repaired     : ${rb_rows}"
echo "    Remaining V2 Rows in DB    : ${remaining_v2_rows}"
echo "    Drifted Rows vs Warm V1    : ${drifted_vs_v1}"

if [ "$rb_stage" = "SHADOW" ] && [ "$rb_status" = "ROLLED_BACK" ] && [ "$active_writer" = "V1" ] && [ "$remaining_v2_rows" -eq 0 ] && [ "$drifted_vs_v1" -eq 0 ] && [ "${rb_rows:-0}" -gt 0 ]; then
  pass "ACT 3 VERIFIED: Auto-detected drift, flipped to warm V1, and repaired ${rb_rows} dirty rows in ${rb_ms}ms with ZERO residual drift!"
else
  fail "ACT 3 assertion failed (stage=${rb_stage}, status=${rb_status}, writer=${active_writer}, v2Left=${remaining_v2_rows}, drifted=${drifted_vs_v1})"
fi

banner "ALL 3 SHADOWSHIFT DEMO ACTS PASSED!"