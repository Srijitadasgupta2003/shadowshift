# ShadowShift

**Zero-downtime, crash-safe stateful stream migration control plane for Kafka-to-PostgreSQL pipelines.**

Built with Java 21, Spring Boot 4, Apache Kafka 4 (KRaft), PostgreSQL 18, Redis 8, and Docker Compose.

---

## Why I Built This

Stateless deployments are mostly a solved problem—run a canary, watch HTTP 5xx rates and pod crashes, roll back if alerts fire. Stateful stream migrations are much uglier.

When you rewrite a stateful Kafka consumer (for example, moving from per-event PostgreSQL transactions to an in-memory/Redis batched aggregator), the worst bugs don't throw exceptions or crash containers. A subtle double-count, dropped message, or rounding error will happily return **100% HTTP 200s**, keep Kafka lag at **0**, and quietly corrupt production revenue tables until finance notices weeks later.

Inspired by Meta's engineering post [*From Batch to Streaming: Reusing a Migration Methodology*](https://engineering.fb.com/), I built **ShadowShift** to treat stateful migration safety as a reusable **control plane** instead of one-off cutover scripts. The goal was to prove both halves on a real, containerized stack:

1. **Prove the failure mode:** Run a naive cutover with a silent 25% double-count bug and verify that every standard health check stays green while `$104K` of phantom spend lands in Postgres.
2. **Automate the safety harness:** Drive migrations declaratively across `SHADOW → REVERSE_SHADOW → CLEANUP` using lag-gated parity checks, zero-restart traffic flips, and sub-second warm-standby rollback with automatic dirty-row repair.

---

## Architecture

ShadowShift separates the **Data Plane** (two independent Kafka consumers maintaining isolated shadow tables and dynamically mirroring to `user_spend_serving`) from the **Control Plane** (`migration-controller`), which monitors lag, audits parity, promotes stages, and heals corrupted rows.

```mermaid
flowchart LR
    P["event-producer (:8081)"] -->|"order-events (6 partitions)"| K[("Apache Kafka<br/>KRaft")]

    K -->|"group-v1"| V1["pipeline-v1 (:8083)<br/>Per-Event PG TX"]
    K -->|"group-v2"| V2["pipeline-v2 (:8084)<br/>Redis Lua + 1s Batch"]

    V1 --> V1S[("v1_shadow_state")]
    V2 --> R[("Redis 8<br/>State + Routing Key")]
    V2 --> V2S[("v2_shadow_state")]

    R -. "active-serving-writer" .-> V1
    R -. "active-serving-writer" .-> V2

    V1 -. "when V1 active" .-> SERV[("user_spend_serving")]
    V2 -. "when V2 active" .-> SERV

    SERV --> API["serving-api (:8082)<br/>Read-Only"]

    subgraph CP ["Control Plane: migration-controller (:8085)"]
        LAG["KafkaLagMonitor<br/>AdminClient"]
        PAR["RollingParityValidator<br/>Aligned Watermarks"]
        REC["Desired-State Reconciler<br/>PG Advisory Lock"]
        LAG --> PAR --> REC
    end

    K -. "offsets" .-> LAG
    V1S -. "aligned diff" .-> PAR
    V2S -. "aligned diff" .-> PAR
    REC -->|"flip V1 / V2"| R
    REC -->|"repair dirty V2 rows"| SERV
    REC <--> JOBS[("migration_jobs<br/>parity_audit_log")]
```

### Migration State Machine

```mermaid
stateDiagram-v2
    [*] --> SHADOW: POST /api/migrations (activeWriter = V1)

    SHADOW --> REVERSE_SHADOW: PromotionGate READY<br/>(CAUGHT_UP + PASS >= soak streak)
    note right of REVERSE_SHADOW
        activeWriter = V2
        V1 stays warm on v1_shadow_state
    end note

    REVERSE_SHADOW --> CLEANUP: PromotionGate READY<br/>(live V2 clean >= soak streak)
    CLEANUP --> [*]: status = COMPLETED

    REVERSE_SHADOW --> SHADOW: Parity FAIL detected<br/>RollbackAndRepairer runs
    note left of SHADOW
        1. Flip Redis V2 -> V1 immediately
        2. Wait 250ms in-flight batch fence
        3. Overwrite V2-stamped rows from v1_shadow_state
        status = ROLLED_BACK
    end note
```

### Pluggable Control-Plane Interfaces

Rather than hard-coding migration logic into a single pipeline, the reconciler delegates policy, routing, and recovery to three small SPIs inside `migration-controller`:

| Interface | Concrete Implementation | What It Owns |
|---|---|---|
| `PromotionGate` | `LagAndParityPromotionGate` | Enforces Kafka `CAUGHT_UP`, post-stage parity freshness, minimum aligned user coverage, and continuous soak time (`required_streak_seconds`). Returns `READY_TO_PROMOTE`, `HOLD_HEALTHY`, `HOLD_UNHEALTHY`, or `ROLLBACK_REQUIRED`. |
| `StageTransitioner` | `RedisStageTransitioner` | Updates `migration_jobs` under optimistic locking (`WHERE version = :expectedVersion`) and flips `shadowshift:active-serving-writer` in Redis without restarting either Kafka consumer. |
| `RollbackAndRepairer` | `StandbyRollbackAndRepairer` | Cuts live serving back to warm V1, fences in-flight V2 batches, repairs every V2-stamped dirty row from `v1_shadow_state`, and persists recovery telemetry. |

---

## Benchmarks & Proof

All numbers below were measured against the 9-container Docker Compose stack using `./scripts/demo.sh` and `./scripts/benchmark.sh`.

### 1. The Baseline Failure (Naive Cutover — Act 1)
Stopping V1 and pointing a buggy V2 (`25%` double-count) directly at `user_spend_serving`:

| Signal | Measured Result |
|---|---|
| Serving API HTTP 200s | `30 / 30` (100%, `0` HTTP 5xx) |
| Pipeline V2 Exceptions / Crashes | `0` |
| Kafka Ground Truth | `3,222` orders · `$414,630.19` |
| PostgreSQL `user_spend_serving` | `4,042` orders · `$518,633.51` |
| **Silent Production Corruption** | **`+820` orders · `+$104,003.32`** |

### 2. Why Migrate at All: V1 vs. V2 DB Load (`250 evt/s`, 100 users, 20s)

| Metric | Pipeline V1 (Per-Event PG) | Pipeline V2 (Redis + 1s Batch) | Delta |
|---|---:|---:|---:|
| Events Processed | `9,550` | `9,550` | Exact parity |
| PostgreSQL Transactions / Batches | `9,550` | `23` | **-99.76%** |
| PostgreSQL Tuple Writes (`pg_stat_user_tables`) | `18,150` | `1,980` | **-89.09%** |
| App-Level Row Coalescing | `0.00%` | `79.27%` (`1,980` rows) | **-79.27%** |
| Avg DB Latency | `7.23 ms/tx` | `23.41 ms/batch` | Batched |
| Container CPU (Memory) | `68.03%` (`290.6 MiB`) | `15.63%` (`285.0 MiB`) | **-77.0% CPU** |

*(Under load: Postgres used `27.94%` CPU / `126.8 MiB`; Redis used `5.90%` CPU / `17.05 MiB`.)*

### 3. Safety Harness & Self-Healing Scorecard

| Metric | Measured Result |
|---|---|
| Peak V2 Kafka Lag During `300 ms` Delay Injection | `456` messages |
| Lag-Gated Parity Suppressions (`SKIPPED_WARMING_UP`) | `3` checks |
| False-Positive `FAIL` Alerts Under Lag | **`0`** (`0%` false-positive rate) |
| Fault Injection → Fully Healed Wall Time (`50%` Double-Count) | `2,321 ms` |
| Warm-Standby Rollback + Dirty-Row Repair Duration | **`273 ms`** (includes `250 ms` fence) |
| Dirty `V2` Rows Repaired from `v1_shadow_state` | `86` rows |
| Remaining `V2` Rows / Residual Drift vs. V1 | **`0 / 0`** |

---

## Build Journey: Real Hurdles & How We Solved Them

Most of the real engineering happened when things broke under live traffic. Here is the short log of what went wrong and what fixed it.

### Distributed Systems & Data Integrity
* **Async-flush parity races:** V1 writes to Postgres per event (~7 ms) while V2 flushes Redis batches every 1,000 ms, so naive row diffs constantly fired false alarms on in-flight orders. **Fix:** Compare users whose `last_event_ts` watermarks align within `< 2 ms` (plus a `250 ms` settle buffer and a `3 s` settled-user fallback).
* **100% silent-drop blind spot:** If V2 dropped *every* event while still committing Kafka offsets, it looked `CAUGHT_UP` and no timestamps ever aligned. **Fix:** Added a stale-shadow guard that forces a full-table diff whenever V1 advances while `v2_shadow_state` stays frozen past `4 s`.
* **Lag-induced false alarms:** Cold starts and processing slowdowns made V2 trail V1, looking identical to lost revenue. **Fix:** Gated parity checks and promotions on `KafkaLagMonitorService` (`WARMING_UP` vs. `CAUGHT_UP`).
* **Redis floating-point drift:** `HINCRBYFLOAT` introduced IEEE-754 drift against Postgres `NUMERIC(19, 4)`. **Fix:** Scaled `BigDecimal` by `10^4` in Java and used exact 64-bit integer `HINCRBY` inside the Lua script.
* **Rollback overwrite races & delta corruption:** Repairing Postgres before an in-flight V2 batch committed let V2 overwrite healed rows, and relative `+ amount` writes in V1 would build on corrupted totals. **Fix:** Flip Redis `V2 → V1` first, wait a `250 ms` in-flight fence, filter repairs to `updated_by_version = 'V2'`, and have V1 mirror absolute `RETURNING` snapshots from `v1_shadow_state`.
* **Cold-Redis wipe:** Restarting V2 against an empty Redis (or hitting a live `FLUSHALL` during testing) reset user balances to `$0`. **Fix:** `V2StateBootstrapService` scans Redis on boot and rehydrates from `v2_shadow_state` strictly before `@KafkaListener` begins polling.
* **Unmonitored soak gaps & clock skew:** Controller crashes or Windows-host vs. Linux-Docker clock drift risked premature promotion or missed dirty rows. **Fix:** PostgreSQL session advisory locks (auto-release on `SIGKILL`), `maxCheckGapSeconds` streak resets, and a `2 s` buffer on `stage_entered_at`.
* **Java 24 vs. Postgres timestamp rounding:** Sub-microsecond `Instant.now()` rounded *up* in Postgres `TIMESTAMPTZ`, making `Duration.getSeconds()` truncate `6 s` streaks down to `5 s` in integration tests. **Fix:** Truncate persisted `Instant`s to `ChronoUnit.MICROS` at the repository boundary.

### Build, Docker & Local Tooling
* **Maven multi-module & restart quirks:** Running `-pl <module>` before a root `clean install` failed to resolve sibling `shadowshift-common`, while `-am` on `spring-boot:run` tried to launch a `mainClass` on the parent POM. Also hit `application.yml` discovery timing, port-8084 collisions on stale restarts, a `https://https://` Git remote typo, and a PowerShell Vim merge prompt (`Esc → :wq`). **Fix:** Root `clean install` first, module-scoped runs, and port-free preflight checks.
* **Windows `javapath` shim orphans:** Stopping a spawned `java` wrapper PID on Windows left the real child JVM alive, causing V1 and V2 to race on `user_spend_serving` during baseline tests. **Fix:** Switched to `taskkill /PID <id> /T /F` with port-release verification.
* **Docker `503` & Git Bash path mangling:** `serving-api` returned `503 DOWN` in Docker because `localhost:5432` was still hardcoded in its `application.yml`. Later, exporting `MSYS_NO_PATHCONV=1` fixed `/opt/kafka/bin/...` container paths in Git Bash, but stopped `-o /dev/null` from translating for Windows `curl.exe`. **Fix:** Parameterized `${DB_HOST:localhost}` across all services and dropped `-o /dev/null` in `demo.sh`.

---

## Quick Start

### Prerequisites
* Docker with Compose v2 (`docker compose`)
* Bash (macOS/Linux shell, or Git Bash on Windows)
* Java 21+ *(optional — only needed to run Maven tests locally)*

### 1. Boot the 9-Container Stack
```bash
docker compose up --build -d
docker compose ps
```

### 2. Run the 3-Act End-to-End Demo (~2 min)
Runs Act 1 (naive cutover corruption), Act 2 (clean `SHADOW → REVERSE_SHADOW → CLEANUP`), and Act 3 (live bug injection → auto-rollback → dirty-row repair):
```bash
bash ./scripts/demo.sh
```

### 3. Reproduce the Benchmarks (~2 min)
```bash
bash ./scripts/benchmark.sh
```

### 4. Run Control-Plane Unit & Integration Tests
With `kafka`, `postgres`, and `redis` running:
```bash
./mvnw test -pl migration-controller
```

---

## Service & API Reference

| Service | Port | Endpoints |
|---|---:|---|
| `event-producer` | `8081` | `GET /internal/producer/status`, `POST /internal/producer/pause`, `POST /internal/producer/resume` |
| `serving-api` | `8082` | `GET /api/users/{userId}/spend`, `GET /api/serving/summary` |
| `pipeline-v1` | `8083` | `GET /internal/v1/status` |
| `pipeline-v2` | `8084` | `GET /internal/v2/status`, `GET/POST /internal/chaos`, `POST /internal/chaos/reset` |
| `migration-controller` | `8085` | `GET /api/lag`, `GET /api/parity/latest`, `GET /api/parity/history`, `POST /api/migrations`, `GET /api/migrations/{jobId}`, `PATCH /api/migrations/{jobId}/desired-stage`, `POST /api/migrations/{jobId}/pause\|resume\|rollback` |
| Adminer | `8088` | Postgres web UI (`server: postgres`, `user: shadowshift`, `db: shadowshift`) |

---

## Known Limitations & Production Path

* **Single-Node Infra:** Local Kafka KRaft, PostgreSQL, and Redis run single-replica for fast laptop reproduction. Production requires RF=3 Kafka (`min.insync.replicas=2`), synchronous Postgres standbys, and Redis Sentinel/Cluster.
* **Redis Write-Behind Window:** V2 acknowledges Kafka offsets after the atomic Redis Lua update and flushes to Postgres every `1,000 ms`. An unrecoverable Redis crash without AOF durability could lose up to 1 second of dirty state; production systems close that gap with Kafka Streams RocksDB changelog topics or flush-before-commit batching.
* **Timestamp vs. Offset Watermarks:** Aligned-watermark parity relies on producer event timestamps (`last_event_ts`) and a `2 s` rollback scan buffer. Across multi-region writers, tracking monotonic per-key Kafka `(partition, offset)` watermarks removes wall-clock skew entirely.
