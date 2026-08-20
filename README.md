# job-orchestrator

A small distributed job orchestration engine: accept jobs, move them through an explicit
state machine, dispatch them to downstream services under rate-limit protection, retry with
backoff + idempotency, and expose observability. Built from scratch at small scale so every
design decision is defensible.

This is being built in phases. **Phase 1 (done)**: submission API + Redis state store + the
state machine. **Phase 2 (done)**: concurrent dispatcher workers + mock downstream service.
**Phase 3 (done)**: retries with exponential backoff, dead-lettering with failure reasons, and
idempotency keys. **Phase 4 (done)**: per-service token-bucket rate limiting via an atomic
Redis Lua script. **Phase 5 (done)**: Micrometer + Prometheus metrics, Grafana starter
dashboard. **Phase 6 (done)**: full containerization (multi-stage arm64 Dockerfile, compose
stack with API tier + 2 workers + mock), OCI deployment guide, k6 load tests.
**Phase 7 (done)**: "Order Up!" kitchen presentation layer — /orders API + live kanban board.

## Architecture (target)

```
Client → Job Submission API → Redis (queue + job state)
                                     ↓
                          Dispatcher Worker(s)
                                     ↓
                    Rate Limiter (Redis token bucket, Lua)
                                     ↓
                        Downstream Service (mock)
                                     ↓
             Success → completed | Failure → retry w/ backoff → dead-letter after N
```

## Phase 1 scope

- `POST /jobs` — accepts `{ type, payload, targetService }`, generates a UUID, stores job
  state in a Redis hash, and pushes the id onto a Redis list (the queue). Returns `201`.
- `GET /jobs/{id}` — returns the current job state, or `404`.
- An **explicit, table-driven state machine** (`JobStateMachine`) with states
  `QUEUED → RUNNING → RETRYING → COMPLETED | DEAD_LETTERED`, validating every transition.
- Unit tests covering all valid and invalid transitions.

### State machine

```
QUEUED        → RUNNING
RUNNING       → COMPLETED | RETRYING | DEAD_LETTERED
RETRYING      → RUNNING
COMPLETED     → (terminal)
DEAD_LETTERED → (terminal)
```

Design notes (defensible on purpose):
- **No `FAILED` state.** A failure is never a resting state — each failed attempt resolves
  immediately into `RETRYING` (attempts remain) or `DEAD_LETTERED` (none do). This removes an
  ambiguous state that would otherwise need its own transition rules.
- **Dead-lettering happens from `RUNNING`**, at the moment a worker sees the final failed
  attempt. `RETRYING` is a pure "waiting for backoff" holding state; the only thing that can
  happen to it is being re-dispatched (`RETRYING → RUNNING`).
- **The transition table is the single source of truth.** The API and the (future) dispatcher
  both go through it, and the test asserts every one of the 25 ordered state pairs individually.

### Redis data model

- Job state: hash at `job:{id}` with fields
  `id, type, state, attempts, payload, targetService, createdAt, updatedAt`.
- Queue: list at `jobs:queue`. New jobs are `RPUSH`-ed to the tail; workers `LPOP` from the
  head → FIFO. Uses plain string serialization so state is inspectable with
  `redis-cli HGETALL job:{id}`.

## Phase 2 scope

- **Dispatcher workers** — `orchestrator.worker.count` threads per process (plus any number of
  extra processes against the same Redis), each looping on BLPOP → claim job as `RUNNING` →
  HTTP dispatch → `COMPLETED` on 2xx, `DEAD_LETTERED` on failure (retry/backoff lands in
  Phase 3). Every transition goes through the Phase 1 state machine.
- **Mock downstream service** — `POST /mock/downstream` behaves per query params:
  `?mode=fail` → 500, `?delayMs=2000` → slow 200, combinable. Jobs pick behaviour by carrying
  these params in their `targetService` URL. Per-job hit counts at `GET /mock/downstream/hits`.
- **Exactly-once integration test** — 2 workers vs 20 jobs against a real throwaway
  `redis-server`; asserts every job COMPLETED with downstream hits == 1, attempts == 1, queue
  drained. Observed split: 10 jobs per worker.

Design notes:
- **BLPOP over Streams+consumer groups.** BLPOP delivers each popped id to exactly one blocked
  consumer, atomically — N workers need zero coordination code. Trade-off accepted: a worker
  crash mid-job leaves that job `RUNNING` with no redelivery (Streams' pending-entries would
  recover it). That's crash-recovery, owned by Phase 3 alongside retries — and the honest
  framing is "exactly-once dispatch under no-crash conditions," which is what the test proves.
- **`targetService` doubles as routing.** A full URL is called directly (how jobs carry mock
  params); a bare name (`email-svc`) routes to `orchestrator.downstream.default-url` with
  `?service=<name>`. A real registry can replace this later without touching workers.
- **Workers are `SmartLifecycle`, not `@PostConstruct`** — they start only after the whole
  context (web server, Redis client) is up, and stop before it tears down.
- **A worker loop survives anything a single job throws** — dispatch failures are return
  values, not exceptions; Redis outages back off 1s and retry; only shutdown exits the loop.

## Phase 3 scope

- **Retry with exponential backoff** — a failed dispatch moves the job to `RETRYING` and parks
  it in a Redis sorted set (`jobs:retry`, score = ready-time). A scheduler polls and promotes
  due jobs back onto the work queue. Backoff = `base-delay * 2^(n-1)`, capped at `max-delay`
  (defaults: 500ms → 1s → 2s ..., cap 30s), all configurable under `orchestrator.retry.*`.
- **Dead-lettering with reasons** — after `max-attempts` (default 4) total attempts, the job is
  `DEAD_LETTERED` with `failureReason` recorded in the hash and shown by `GET /jobs/{id}`.
  The reason is also visible mid-`RETRYING` and cleared on success.
- **Idempotency keys** — every dispatch carries the job id as `X-Idempotency-Key`, so an
  original call and its retries present the same key. The mock downstream rejects a key it has
  already *committed* within a window (default 10s) with `409 Conflict`.
- **Duplicate = done, not failed** — a 409 means the downstream already accepted this job (the
  original response was lost). The orchestrator resolves the job `COMPLETED`: re-dispatching
  would double-process, dead-lettering would discard finished work.

Design notes:
- **Workers never sleep out a backoff** — that would pin a worker thread per retrying job.
  Parking retries in Redis keeps workers available, makes pending retries inspectable
  (`ZRANGE jobs:retry 0 -1 WITHSCORES`), and survives restarts.
- **Promotion is race-safe without locks or Lua**: ZREM returns 1 to exactly one caller, so
  concurrent schedulers (multiple processes) can never double-promote a job.
- **Mock failure modes are deliberately distinct**: `?mode=fail` is a clean rejection (nothing
  committed, no key recorded — a retry is legitimately fresh), `?mode=commit-fail` commits the
  work *then* reports failure — the exact race idempotency keys exist for.
- **No jitter, deliberately** — deterministic delays keep tests and log forensics simple at
  this scale; `RetryPolicy` is the single seam to add full jitter if fleets ever stampede.

## Phase 4 scope

- **Token bucket per targetService** — capacity (max burst) + refill rate (sustained
  dispatches/sec), configurable per service under `orchestrator.rate-limit.services` with a
  default for everything else. State lives in Redis (`ratelimit:{service}`), so the limit is
  **global across all workers and processes** — the downstream sees the sum of all workers,
  so a per-worker limit would be meaningless.
- **Atomic check-and-take as a Lua script** ([rate_limiter.lua](src/main/resources/scripts/rate_limiter.lua)) —
  the operation is read-modify-write (read tokens, refill by elapsed time, take one). Done as
  separate commands, two workers could both see "1 token left" and both dispatch. Redis runs a
  script on its single command thread, making check-and-take indivisible — no locks.
- **Rate-limited ≠ failed** — a denied dispatch moves the job to `RETRYING` with a short fixed
  delay (`retry-delay`, default 250ms) and consumes **no attempt**: `attempts` keeps meaning
  "real dispatches", so sustained throttling can never dead-letter a job that was never tried.
- **Proof** — integration test: 3 workers, 13 jobs, one service, bucket = burst 3 + 2/s.
  Asserted from downstream arrival timestamps: ≤ 5 dispatches in any sliding 1s window, ≥ 5s
  first-to-last span, and every job COMPLETED with exactly 1 attempt.

Design notes:
- **Time comes from Redis (`TIME` inside the script), not the JVMs** — one clock authority
  means refill arithmetic is immune to clock skew between worker processes.
- **Lazy refill, fractional tokens** — tokens accrue continuously based on elapsed time at
  check-time; no background refill job needed.
- **Buckets self-clean** — each key gets a TTL that expires once the bucket would be full
  anyway; a missing bucket and a full bucket are indistinguishable by design.
- **Fail closed** — if the script can't run, dispatch is denied (deferred), not allowed: the
  limiter exists to protect the downstream, and a deferred job is retried anyway.

## Phase 5 scope

All metrics live in one file — [OrchestratorMetrics.java](src/main/java/com/orchestrator/metrics/OrchestratorMetrics.java)
— so the full surface is readable at a glance. Exposed at `/actuator/prometheus`:

| Metric | Type | Meaning |
|---|---|---|
| `orchestrator_jobs_transitions_total{state}` | counter | times a job entered each state |
| `orchestrator_jobs_retries_total` | counter | retries after real failures (deferrals excluded) |
| `orchestrator_ratelimit_rejections_total` | counter | dispatches deferred by the token bucket |
| `orchestrator_dispatch_latency_seconds{outcome}` | histogram | downstream round-trip, full buckets → p50/p95/p99 |
| `orchestrator_queue_depth` / `orchestrator_retry_pending` | gauge | live LLEN / ZCARD at scrape time |

Design notes:
- **Not tagged by targetService** — targets can be full URLs, which would make label
  cardinality unbounded (the classic way to blow up a Prometheus). Revisit if/when
  targetService becomes a small registry of names.
- **Gauges read Redis live** (LLEN/ZCARD, both O(1)) rather than tracking counts in-process —
  correct even with multiple orchestrator processes, and survives restarts.
- Verified by an integration test that drives success + dead-letter paths and asserts the
  numbers on the actual scrape endpoint (`@AutoConfigureObservability` needed in tests —
  Spring Boot Test disables exporters by default).

### Observability stack

```bash
docker compose up -d              # Redis + Prometheus (:9090) + Grafana (:3000)
./mvnw spring-boot:run            # the app, on the host
```

- Prometheus scrapes `host.docker.internal:8080/actuator/prometheus` every 5s
  ([ops/prometheus/prometheus.yml](ops/prometheus/prometheus.yml)).
- Grafana auto-provisions the Prometheus datasource and the **Job Orchestrator** dashboard
  ([ops/grafana/dashboards/job-orchestrator.json](ops/grafana/dashboards/job-orchestrator.json)):
  jobs by state, state transitions/min, queue depth over time, dispatch latency percentiles,
  retries & rate-limit deferrals. Anonymous access is on for demo friction-freeness — tighten
  before deploying.

## Phase 6 scope

- **One image, four roles** — the multi-stage [Dockerfile](Dockerfile) (Temurin 21, native
  arm64: same architecture on an M-series Mac and OCI's Ampere A1) builds a single image;
  compose runs it as `api` (workers off), `worker-1`/`worker-2` (2 threads each = 4
  dispatchers), and `mock`. Roles are configuration, not builds.
- **Exposure policy in compose mirrors the cloud security list**: api :8080 and Grafana
  :3000 public; Prometheus and worker metrics bound to 127.0.0.1; **Redis has no ports at
  all** — it exists only on the Docker-internal network.
- **OCI deployment**: step-by-step in [docs/DEPLOY_OCI.md](docs/DEPLOY_OCI.md) — A1.Flex
  provisioning, security-list rules, the in-VM iptables gotcha, SSH deploy via rsync.
- **k6 load tests** ([loadtest/k6/load-test.js](loadtest/k6/load-test.js)): a ramp scenario
  (5→100 jobs/s) to find the ceiling where queue depth starts growing unbounded, and a burst
  scenario (500 jobs in 10s). A monitor samples queue depth from the app's own metrics during
  the run, and teardown waits for drain then prints dispatch-latency percentiles (computed
  from histogram-bucket deltas) and rate-limiter deferral counts.

Measured on this machine (containerized stack, Colima 4 CPU):

| Run | Result |
|---|---|
| Burst 500 jobs / 10s, default limits | 501/501 completed, 0 lost, queue drained; dispatch p50 ≤ 2.4ms, p95 ≤ 3.1ms, p99 ≤ 3.5ms; 0 deferrals; submission p95 2.9ms, 0 failed |
| Burst 150 jobs / 5s, bucket 10 + 10/s | 151/151 completed, 0 lost; **1626 rate-limit deferrals**, retry-set peaked at 82 parked jobs, drained fully; p99 rose to ~22ms under contention; every job dispatched exactly once |

### Finding the ceiling (full ramp + probes)

Two distinct ceilings, both measured:

- **Ramp 5→100 jobs/s (full 2¾ min)**: 7,125 jobs, queue depth **never left zero** at any
  stage — 100/s is comfortably inside capacity. dispatch p95 ≤ 5.6ms, 0 failures.
- **Configured ceiling = the rate limiter, proven at 200 jobs/s** vs the default 100/s
  bucket: backlog grew at almost exactly the 100/s excess (2,897 parked at t=30s vs 3,000
  theoretical), then drained at exactly 100/s once submissions stopped. 6,001/6,001
  completed, 24,505 deferrals, zero lost, zero dead-lettered.
- **Intrinsic ceiling (limiter removed): > 1,500 jobs/s sustained.** 30,002 jobs at
  1,500/s for 20s: queue peaked at 27 (effectively empty), dispatch p95 ≤ 1.4ms, all
  completed. Latency math (4 worker threads × ~1.4ms/dispatch ≈ 2,800/s theoretical) says
  the true buckle point is higher, but beyond ~1,500/s the load generator shares this
  laptop's CPU with the system under test — attribution gets dishonest, so the claim stops
  here: **the engine's ceiling on this machine is whatever you configure the limiter to,
  up to at least 1,500 jobs/s.**

```bash
docker compose up -d --build       # the whole system
k6 run -e SCENARIO=burst loadtest/k6/load-test.js
k6 run loadtest/k6/load-test.js    # ramp to find the ceiling
# throttled demo: RATE_LIMIT_CAPACITY=10 RATE_LIMIT_REFILL_PER_SEC=10 docker compose up -d worker-1 worker-2
```

## Phase 7 scope — "Order Up!" (presentation only)

A naming + demo-UI layer over the engine; **zero changes to state machine, retry, rate-limit,
or Redis logic**. The codebase stays technically named (Job, JobState); the kitchen
vocabulary exists only at the presentation edge.

- **Kitchen API** ([orderup/](src/main/java/com/orchestrator/orderup/)): `POST /orders`,
  `GET /orders/{id}`, `GET /orders` (recent listing the board polls), `POST /orders/demo`
  (flavours: normal / slow / problem). States map to **Queued / Cooking / Remaking / Done /
  Sent Back to Kitchen**; responses carry both the label and the raw state. `/jobs` remains
  the canonical technical API, unchanged.
- **Chefs**: workers log and attribute as **Chef 1..N** (`CHEF_OFFSET` per container → the
  compose stack shows Chef 1–2 and Chef 3–4). The claiming chef is persisted on the job
  (one additive `assignedWorker` hash field, written by the existing claim-time save) so
  every card shows exactly one chef — the no-duplicate-processing guarantee made visible.
- **Kanban board** at **`/orderup`** ([static/orderup/index.html](src/main/resources/static/orderup/index.html)):
  five columns, per-card live timer + attempt count + colour-coded chef badge (glows while
  Cooking), 1.5s polling. Demo buttons: place order / slow / problem / dinner rush ×15.
- **Failure visibility**: orders parked by the **rate limiter** are detectable as
  Remaking-with-no-failure-reason → amber *"kitchen's at capacity"* banner + per-card badge.
  **Redis down** → listing fails → red *"kitchen paused"* banner (honest wording: the engine
  fails closed; chefs hold and resume). Kill `job-orchestrator-redis` mid-demo to show it.
- Demo-scale listing uses `KEYS job:*` capped at 2000 — documented as presentation-only; the
  production answer (a write-path-maintained index) would touch core logic, which this phase
  deliberately does not.

## Requirements

- Java 17+ (built and tested on OpenJDK **21**)
- Maven 3.9+ (a Maven Wrapper `./mvnw` is included, so a global Maven install is optional)
- Redis (`brew install redis`, or Redis 7 via Docker Compose) — needed to run the app and for
  the worker integration test (which spawns its own throwaway `redis-server`; the test is
  skipped with a clear message if the binary is missing)

## Toolchain

The toolchain is installed system-wide via Homebrew (Apple Silicon). If setting up a fresh
machine, run these yourself (they prompt for your password):

```bash
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
eval "$(/opt/homebrew/bin/brew shellenv)"
brew install openjdk@21 maven
sudo ln -sfn /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk /Library/Java/JavaVirtualMachines/openjdk-21.jdk
```

Homebrew's `maven` pulls the *latest* `openjdk` as a dependency, so pin Maven to JDK 21 (add to
`~/.zprofile`) to match what this project builds with:

```bash
echo 'export JAVA_HOME="$(/usr/libexec/java_home -v 21)"' >> ~/.zprofile
```

Verify both agree on 21: `java -version && mvn -version`.

## Build & test

```bash
./mvnw test                # runs the state-machine unit tests (no Redis needed)
./mvnw package             # builds the runnable fat jar in target/
```

## Run locally

```bash
redis-server --daemonize yes           # Redis via Homebrew (or: docker compose up -d redis)
./mvnw spring-boot:run                 # app on http://localhost:8080 (starts 2 workers)
```

Submit a job:

```bash
curl -sS -X POST http://localhost:8080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"send-email","payload":{"to":"a@b.com"},"targetService":"email-svc"}'
```

Fetch it (use the `id` from the response above):

```bash
curl -sS http://localhost:8080/jobs/<id>
```

Metrics (for the Prometheus/Grafana phase): `http://localhost:8080/actuator/prometheus`.
```
