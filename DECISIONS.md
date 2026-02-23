# Design Decisions

## Frankfurter as FX Provider

frankfurter.dev requires no API key or authentication, unlike many other alternatives. It's free, open-source, and reliable for the use case. The API supports direct `from`/`to` query parameters (`/v1/latest?from=USD&to=EUR`), returning the exact exchange rate without cross-rate computation.

## Same-Currency Requests Rejected

`from == to` returns an error instead of silently returning rate=1. Every request creates a database row with a UUID and enqueues a background job — allowing trivial same-currency requests would flood the database with junk rows and waste worker capacity. The rejection is enforced at two levels: a CEL validation rule in the proto definition (`this.from != this.to`) and an explicit check in the provider client.

## gRPC over REST

Protobuf schema is the single source of truth for the API contract. buf validate provides declarative request validation via CEL expressions, string allowlists, and UUID format checks — validation logic lives in the proto definition, not scattered across handler code. Server reflection is enabled only when `ASYNC_RATES_ENV=dev` — disabled in staging and production to avoid exposing the schema.

## River as Job Queue

River is a PostgreSQL-backed job queue — no separate infrastructure like Redis or RabbitMQ. The job is inserted in the same database transaction as the rate row (`riverClient.InsertTx`), which guarantees the job exists if and only if the rate row exists. If either insert fails, both are rolled back.

## Idempotency via Advisory Locks

Idempotent rate creation uses `pg_advisory_xact_lock(hashtextextended(key, 0))` combined with a UNIQUE constraint on `idempotency_key`. Same key with same currencies replays the original response. Same key with different currencies returns a conflict error. The advisory lock, idempotency check, rate insert, and job enqueue all happen in a single transaction — no TOCTOU races.

## Retryable Error Classification

The provider client returns a `Retryable` flag based on HTTP status: 429 (Too Many Requests), 5xx, and network errors are retryable; 4xx (except 429) are not. The worker uses this flag to decide whether to let River retry the job or mark it as FAILED immediately. This avoids retrying requests that will never succeed (e.g., invalid currency pair) while correctly retrying transient failures.

## Shopspring/decimal for Rates

Exchange rates use `shopspring/decimal` instead of `float64` to avoid floating-point precision errors. The provider response is parsed via `json.Number` → `decimal.NewFromString`, with no intermediate float representation. The database stores rates as `NUMERIC(20, 10)`. The gRPC response sends rates as strings — clients parse at their own precision.

## Testing Strategy

No mocking frameworks — hand-written fakes with explicit struct fields. gRPC handler tests use `bufconn` for in-memory connections (no network, deterministic, fast). Provider HTTP tests use `httptest`. Integration tests for the repository layer are gated behind a `//go:build integration` build tag and run in CI with a PostgreSQL service container.

## Uber/Fx for Dependency Injection

Modular Fx structure: `database.Module`, `riverjobs.Module`, `grpcapi.Module`. Each layer depends on interfaces, not concrete types (`RateProvider`, `RateStore`, `Store`). Lifecycle hooks ensure ordered startup (config → logger → database → River → gRPC) and graceful shutdown in reverse, with a configurable timeout before force-stopping.

## Migrations

The binary has two subcommands: `serve` and `migrate`. In Docker Compose, migrations run as a separate init service that must complete before the app starts — schema management is decoupled from the application lifecycle.
