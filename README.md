# Synapse Core

Phase 1 of the Synapse Bridge ecosystem: a fiat gateway callback processor for
the [Stellar Anchor Platform](https://github.com/stellar/anchor-platform). It
receives deposit callbacks, persists transactions, validates state transitions,
groups completed transactions into settlements, exposes REST, GraphQL, and
WebSocket APIs, and hands completed transactions to the Phase 2 swap engine.

This service does not perform swaps or cross-chain bridging. It owns the
transaction and settlement pipeline up to the `swap_ready` hand-off boundary.

## Part of a three-repository split

| Repository | Phase | Role |
|---|---|---|
| `synapse-common` | Shared foundation | Data models, config, errors, validation, auth, cache, telemetry |
| `synapse-core` | Phase 1 | Fiat gateway API, transaction pipeline, settlements, operations |
| `synapse-swap-engine` | Phase 2 | Swap hand-off contract, oracle quorum, fiat-to-swap backfill |

`synapse-core` depends on `synapse-common` through a local path dependency
(`../synapse-common`), so the repositories must sit side by side during
development.

## Architecture

```
                       Stellar Anchor Platform
                                |
                                | POST /callback, /callback/transaction, /webhook
                                v
+-------------------------------------------------------------+
|                        synapse-core                         |
|                                                             |
|  Axum router (src/lib.rs)                                   |
|    |                                                        |
|    +-- middleware: request logger, error enrichment,        |
|    |   panic recovery, versioning, IP filter, HMAC,         |
|    |   quota, tenant context, admin auth                    |
|    |                                                        |
|    +-- handlers (REST, GraphQL, WebSocket, admin)           |
|    +-- services (processor pool, settlement, webhooks,      |
|    |   reconciliation, backup, scheduler, lock manager)     |
|    +-- GraphQL schema (depth, complexity, alias limits)     |
|                                                             |
+---------+-------------------+-------------------+-----------+
          |                   |                   |
          v                   v                   v
   PostgreSQL           Redis               Stellar Horizon
   (sqlx, RLS)     (cache, idempotency,     (account and payment
                     rate limits, locks)     verification)
          |
          v
   synapse-common
   (models, queries, config, validation, metrics)
```

### Request path

1. The Anchor Platform sends a signed callback to `/callback`,
   `/callback/transaction`, or `/webhook`.
2. The IP filter rejects non-allowlisted callback sources before any expensive
   work runs.
3. The signature middleware verifies the HMAC over the raw body.
4. The quota middleware enforces the tenant rate limit.
5. The handler sanitizes and validates the payload, then calls
   `db::queries::insert_transaction`, which writes the transaction and its audit
   log entry in one SQL transaction, and invalidates aggregate caches after
   commit.
6. The response is returned with an enrichment `request_id` from the request
   logger.

### Transaction lifecycle

```
created -> pending -> processing -> completed
   |          |           |            |
   |          |           +----------> failed
   |          +----------------------> completed / failed
   +---------------------------------> failed

failed -> pending            (reprocess)
dlq    -> pending            (requeue)
completed -> swap_ready -> failed
```

The transition table is the single source of truth and lives in
`synapse_common::validation::state_transitions`. It is consumed by the database
query layer, the GraphQL mutation layer, and the swap hand-off code.

## Repository layout

```
synapse-core/
├── src/
│   ├── lib.rs                 # AppState, ApiState, create_app, router assembly
│   ├── main.rs                # startup, background workers, graceful shutdown
│   ├── cli.rs                 # serve, tx, db, backup, config subcommands
│   ├── handlers/              # REST, GraphQL, WebSocket, admin handlers
│   ├── middleware/            # auth, quota, tenant, HMAC, IP filter, versioning
│   ├── graphql/               # schema, resolvers, pagination, rate limiting
│   ├── services/              # processor, settlement, webhooks, scheduler, backup
│   ├── ws/                    # WebSocket connection pool, health, metrics
│   ├── security/              # session handling, connection pool guards
│   ├── startup.rs             # startup environment and RLS assertions
│   ├── readiness.rs           # readiness and graceful drain state
│   └── health.rs              # dependency health checks
├── migrations/                # 47 migration pairs (94 SQL files)
├── tests/                     # 60 integration test files
├── benches/                   # Criterion benchmarks for the critical paths
├── xtask/                     # setup, test, lint, release task runner
├── docs/                      # operator runbooks, ADRs, API references
├── docker-compose*.yml        # development, load, and production-style stacks
└── scripts/                   # migration safety, unreachable module checks, data tools
```

## HTTP API

The router is assembled in `src/lib.rs`. Both `/api/v1` and `/api/v2` expose the
same core routes with version headers; unversioned routes behave as v2.

### Public probes

| Method | Path | Purpose |
|---|---|---|
| GET | `/live` | Liveness. Always 200 while the process runs |
| GET | `/ready` | Readiness. 503 while draining or not initialized |
| GET | `/health` | Dependency health and database pool statistics |
| GET | `/errors` | Error code catalog |

### Inbound callbacks

| Method | Path | Protection |
|---|---|---|
| POST | `/callback` | IP allowlist, HMAC signature, quota, payload validation |
| POST | `/callback/transaction` | Same as above |
| POST | `/webhook` | HMAC signature, quota, payload validation |

### Tenant-scoped data

| Method | Path |
|---|---|
| GET | `/transactions` |
| GET | `/transactions/:id` |
| GET | `/transactions/search` |
| GET | `/settlements` |
| GET | `/settlements/:id` |

These handlers resolve the tenant from the request through the
`TenantContext` extractor and scope every query with Row-Level Security.

### Admin routes

All admin routes are wrapped in `admin_auth`.

| Method | Path |
|---|---|
| PATCH | `/admin/transactions/bulk-status` |
| POST | `/graphql` |
| GET | `/export` |
| GET | `/stats/status`, `/stats/daily`, `/stats/assets` |
| GET | `/cache/metrics` |
| GET | `/admin/webhooks/health`, `/admin/webhooks/health/:id` |
| GET/PUT/DELETE | `/admin/quotas`, `/admin/quotas/:tenant_id`, `/admin/quotas/:tenant_id/reset` |
| GET | `/admin/locks` |
| GET | `/admin/audit/search` |
| GET/POST | `/admin/compliance/reports` |
| PATCH | `/admin/settlements/:id/status` |
| GET/POST | `/admin/reconciliation/reports`, `/admin/reconciliation/reports/:id`, `/admin/reconciliation/run` |

### WebSocket and docs

| Path | Purpose |
|---|---|
| `/ws?token=...` | Transaction status stream, resync, focus tracking |
| `/api/docs` | Swagger UI |
| `/api/docs/openapi.json` | OpenAPI document |

Some handler modules expose routers that are not mounted in `create_app` yet:
`handlers::dlq` (`/dlq`, `/dlq/:id/requeue`) and
`handlers::admin::webhook_replay_routes` (`/admin/webhooks/...`). They are
present in the code but not reachable from the live router.

## How the pieces fit

### Shared state

`AppState` is cloned into every handler through Axum state extraction.

```rust
#[derive(Clone)]
pub struct AppState {
    pub db: sqlx::PgPool,
    pub pool_manager: PoolManager,
    pub horizon_client: HorizonClient,
    pub feature_flags: FeatureFlagService,
    pub redis_url: String,
    pub start_time: std::time::Instant,
    pub readiness: ReadinessState,
    pub tx_broadcast: broadcast::Sender<TransactionStatusUpdate>,
    pub query_cache: QueryCache,
    pub allowed_ips: AllowedIps,
    pub trusted_proxy_depth: usize,
    pub profiling_manager: ProfilingManager,
    pub tenant_configs: Arc<tokio::sync::RwLock<HashMap<Uuid, TenantConfig>>>,
    pub secrets_store: Option<SecretsStore>,
    pub pending_queue_depth: Arc<AtomicU64>,
    pub current_batch_size: Arc<AtomicU64>,
    pub metrics_handle: MetricsHandle,
    pub ws_connection_pool: Arc<ConnectionPool>,
}
```

### Router assembly

The core routes are split so each group gets exactly the middleware it needs.

```rust
let callback_routes = Router::new()
    .route("/callback", post(handlers::webhook::callback))
    .route("/callback/transaction", post(handlers::webhook::callback))
    .layer(axum_middleware::from_fn_with_state(
        app_state.clone(),
        crate::middleware::quota::rate_limit_middleware,
    ))
    .layer(axum_middleware::from_fn(
        crate::middleware::validate::validate_callback,
    ))
    .layer(axum_middleware::from_fn_with_state(
        app_state.clone(),
        crate::middleware::webhook_signature::verify_anchor_signature,
    ))
    .layer(crate::middleware::ip_filter::IpFilterLayer::new(
        app_state.allowed_ips.clone(),
        app_state.trusted_proxy_depth,
    ));
```

### Callback payload

```rust
#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub struct CallbackPayload {
    pub stellar_account: String,
    pub amount: String,
    pub asset_code: String,
    pub callback_type: Option<String>,
    pub callback_status: Option<String>,
    pub anchor_transaction_id: Option<String>,
    pub memo: Option<String>,
    pub memo_type: Option<String>,
    pub metadata: Option<serde_json::Value>,
}
```

### GraphQL

The schema is built with depth, complexity, alias, and rate limits in
`src/graphql/schema.rs`. All fields are tenant-scoped.

```graphql
query RecentDeposits {
  transactions(limit: 20, offset: 0) {
    id
    stellarAccount
    amount
    assetCode
    status
    createdAt
  }
}

mutation Repair {
  forceCompleteTransaction(id: "00000000-0000-0000-0000-000000000000") {
    id
    status
  }
}
```

Root operations:

- Query: `transaction(id)`, `transactions(filter, limit, offset)`, `settlements(limit, offset)`
- Mutation: `forceCompleteTransaction(id)`, `replayDlq(id)`
- Subscription: transaction status updates

### WebSocket messages

```json
{"type": "resync", "limit": 50}
{"type": "focus", "session_id": "abc", "target": "deposit-table"}
{"type": "reconnect", "session_id": "abc"}
```

Server messages use the same tagged shape: `messages_dropped`, `resync`, and
`reconnect_ack`. Slow consumers receive `messages_dropped` and can request a
resync of up to 100 recent events.

## Configuration

Configuration is loaded by `synapse_common::config::Config::load()`, which reads
the base `.env` first and then `.env.<APP_ENV>` (development, staging, or
production). The profile defaults are applied only when a variable is unset.

| Variable | Purpose |
|---|---|
| `APP_ENV` | Selects the environment profile |
| `DATABASE_URL` | PostgreSQL connection string |
| `DATABASE_REPLICA_URL` | Optional read replica |
| `REDIS_URL` | Cache, idempotency, and distributed locks |
| `STELLAR_HORIZON_URL` | Horizon endpoint |
| `ANCHOR_WEBHOOK_SECRET` | HMAC secret for anchor callbacks |
| `SERVER_PORT` | Listen port, default 3000 |
| `WHITELISTED_IPS`, `ALLOWED_IPS`, `TRUSTED_PROXY_DEPTH` | Callback source filtering |
| `DEFAULT_RATE_LIMIT`, `WHITELIST_RATE_LIMIT` | Quota defaults |
| `DB_MIN_CONNECTIONS`, `DB_MAX_CONNECTIONS`, `DB_STATEMENT_TIMEOUT_MS` | Pool sizing and statement timeout |
| `PROCESSOR_WORKERS`, `PROCESSOR_POLL_INTERVAL_MS`, `PROCESSOR_MIN_BATCH`, `PROCESSOR_MAX_BATCH` | Processor pool tuning |
| `SETTLEMENT_MAX_BATCH_SIZE`, `SETTLEMENT_MIN_TX_COUNT` | Settlement batching |
| `MAX_PENDING_QUEUE` | Back-pressure threshold |
| `OTLP_ENDPOINT`, `RUST_LOG`, `LOG_FORMAT` | Observability |
| `VAULT_ROLE_ID`, `VAULT_SECRET_ID` | Optional Vault-backed secret rotation |
| `BACKUP_DIR`, `BACKUP_ENCRYPTION_KEY`, `BACKUP_DATABASE_URL` | Backup CLI |

See `synapse-common/src/config.rs` for the complete list and parsing rules.

## Getting started

### Prerequisites

- Rust stable (2021 edition)
- PostgreSQL 14 or later (native partitioning required)
- Redis 6 or later
- Docker and Docker Compose for the local stack
- OpenSSL development headers when building `sqlx` with `native-tls`

### Start dependencies

```bash
docker compose up -d postgres redis vault
```

`docker-compose.dev.yml` adds Adminer and cached Cargo volumes.
`docker-compose.load.yml` adds a k6 load test runner.

### Configure

```bash
cp .env.development .env
```

Then set `DATABASE_URL`, `REDIS_URL`, `STELLAR_HORIZON_URL`, and
`ANCHOR_WEBHOOK_SECRET` for your environment.

### Run

```bash
cargo run
```

Migrations run automatically at startup. The service also refuses to serve
traffic if the connected database role can bypass Row-Level Security. Create the
restricted application role with `scripts/db-init/01-create-app-role.sql` when
setting up a new database.

### Build and test

```bash
cargo build --release
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Most integration tests need a PostgreSQL instance:

```bash
DATABASE_URL=postgres://synapse:synapse@localhost:5432/synapse_test cargo test
```

The suite has 60 test files covering webhooks, idempotency, tenant isolation,
settlements, partitioning, reconciliation, WebSocket resync, backups, rate
limits, and chaos scenarios. Some suites use testcontainers and need Docker, and
tests that require external services are marked `#[ignore]`.

### xtask

`xtask` is a separate package, not a workspace member, so run it through its
manifest:

```bash
cargo run --manifest-path xtask/Cargo.toml -- setup
cargo run --manifest-path xtask/Cargo.toml -- test
cargo run --manifest-path xtask/Cargo.toml -- lint
cargo run --manifest-path xtask/Cargo.toml -- release --version 0.1.0
```

## CLI

```bash
cargo run -- serve
cargo run -- tx force-complete <uuid>
cargo run -- tx reconcile --account <stellar-account> --start <date> --end <date> --format json
cargo run -- db migrate
cargo run -- backup run --backup-type daily
cargo run -- backup list
cargo run -- backup restore --filename <file>
cargo run -- backup restore-pitr --timestamp <rfc3339>
cargo run -- backup cleanup
cargo run -- config
```

## Operations

- Health probes: `/live` for process liveness, `/ready` for traffic readiness,
  `/health` for dependency status and pool statistics.
- Graceful shutdown: SIGTERM or SIGINT starts a drain, stops background
  workers, closes the processor pool, and shuts down database pools and the
  OpenTelemetry exporter.
- Metrics: OpenTelemetry metrics and traces are exported over OTLP when
  `OTLP_ENDPOINT` is set. There is no Prometheus scrape endpoint mounted by the
  router.
- Profiling: `ProfilingManager` exists in `AppState` and the pprof-based CPU and
  memory profiling functions live in `handlers::profiling`, but no profiling
  routes are mounted in `create_app` in this snapshot.
- Backups: `BackupService` writes encrypted dumps and
  `BackupVerificationJob` checks them on a schedule.
- Reconciliation: the scheduled job compares the local ledger against Horizon
  and writes reconciliation reports.

## Security model

- Row-Level Security: every pooled connection starts in an admin session
  context, and customer-facing routes narrow it per request with `SET LOCAL`
  through `queries::with_tenant`. Startup fails if the database role can bypass
  RLS.
- Tenant isolation: the `TenantContext` extractor resolves `X-Tenant-Id` and the
  API key, and every data query is tenant-scoped.
- Callback authentication: HMAC verification over the raw request body with a
  replay window.
- Admin authentication: `admin_auth` gates every admin route, with
  Vault-backed key rotation when configured.
- Quotas: per-tenant rate limits are read from the `tenants` table and enforced
  in middleware.
- Idempotency: `X-Idempotency-Key` is required on writes and backed by Redis
  with stale-lock recovery.
- CORS: enabled only for the origins listed in `CORS_ALLOWED_ORIGINS`.

## Known gaps in this snapshot

- `synapse-common` declares `db::bridge_handoff` and `db::cold_storage` without
  corresponding source files, so the workspace does not build as checked out.
- Building requires OpenSSL development headers. This environment does not have
  them, so the build stops in `openssl-sys` before reaching application code.
- The Phase 2 code lives in `synapse-swap-engine`. This repository keeps only
  the Phase 1 pipeline and the hand-off boundary.
- The path dependency on `synapse-common` means a standalone clone needs that
  repository next to this one, or a git dependency.
