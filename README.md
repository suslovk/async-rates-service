# Async Rates Service

Asynchronous currency exchange rates service built with Go and gRPC. Clients enqueue rate fetch requests and retrieve results later by rate ID or get the latest known rate for a currency pair.

## Getting Started

The service exposes a gRPC API (protobuf contract at `proto/async_rates/v1/async_rates.proto`) and processes rate fetches in the background via [River](https://github.com/riverqueue/river) job queue. PostgreSQL is used for persistence, [Frankfurter](https://frankfurter.dev/) as the external rates provider.

### Prerequisites

- [Docker + Docker Compose](https://docs.docker.com/compose/) (recommended), **or** [Go 1.26+](https://go.dev/dl/) and [PostgreSQL 16+](https://www.postgresql.org/download/)
- [buf](https://buf.build/) (only if modifying proto definitions)
- [grpcurl](https://github.com/fullstorydev/grpcurl) (optional, for manual testing)

### Configuration

Copy the environment template and fill in the required values (`ASYNC_RATES_POSTGRES_USER`, `ASYNC_RATES_POSTGRES_PASSWORD`, `ASYNC_RATES_POSTGRES_DB`):

```bash
cp .env.example .env
# edit .env — the three Postgres credentials above have no defaults and must be set
```

### Running with Docker Compose

```bash
docker compose up --build
```

This starts PostgreSQL, runs migrations, and launches the gRPC server. All three services read from `.env`.

### Running locally

Run database migrations:

```bash
set -a && source .env && set +a && go run ./cmd/async-rates migrate
```

Start the service:

```bash
set -a && source .env && set +a && go run ./cmd/async-rates serve
```

Enqueue a rate fetch, then retrieve the result:

```bash
# Enqueue
grpcurl -plaintext -d '{
  "from": "EUR",
  "to": "MXN",
  "idempotency_key": "req-123"
}' localhost:12500 async_rates.v1.RatesService/EnqueueRate

# Poll by rate ID
grpcurl -plaintext -d '{"rate_id": "<rate_id>"}' \
  localhost:12500 async_rates.v1.RatesService/GetRate

# Or get latest known rate for a pair
grpcurl -plaintext -d '{"from": "EUR", "to": "MXN"}' \
  localhost:12500 async_rates.v1.RatesService/GetLatestRate
```

## Running the tests

Unit tests run without any external dependencies:

```bash
go test ./...
```

Integration tests for the repository layer require a running PostgreSQL instance and the `integration` build tag. The easiest way is to use the Docker Compose database:

```bash
# Start only the database
docker compose up db -d

# Run integration tests (creates a temporary database, drops it when done)
set -a && source .env && set +a && go test -tags=integration ./internal/repository/...
```

The tests read the standard `ASYNC_RATES_POSTGRES_*` variables from `.env` to connect.

## Design Decisions

See [DECISIONS.md](DECISIONS.md) for architectural choices and their rationale.
