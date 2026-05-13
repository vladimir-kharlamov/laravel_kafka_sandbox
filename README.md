# Laravel Kafka Reliability Testbed

This repository is a Laravel 10 reliability testbed for PostgreSQL and Kafka integration.

The local runtime is intentionally isolated in Docker Compose. A clean machine only needs Docker with the Compose plugin installed. PHP, Composer, PostgreSQL, Kafka, and Node are not required on the host.

## Services

- `app`: PHP 8.2 CLI container with Composer, Node, PostgreSQL extensions, and `ext-rdkafka` installed for later Kafka work.
- `postgres`: PostgreSQL 16.
- `kafka`: single-node Apache Kafka broker in KRaft mode. Containers use `kafka:19092`; host tools can use `localhost:9094`.
- `kafka-ui`: Kafka UI at <http://localhost:8080>.

## Start From A Clean Machine

1. Build and start the containers:

```bash
docker compose up -d
```

The `app` container creates `.env` from `.env.example`, installs Composer dependencies if `vendor/` is missing, generates `APP_KEY` when needed, and starts Laravel on <http://localhost:8000>.

2. Install or refresh PHP dependencies explicitly when needed:

```bash
make install
```

3. Run database migrations:

```bash
make migrate
```

4. Run the test suite:

```bash
make test
```

5. Open a shell inside the Laravel container:

```bash
make shell
```

6. Reset local Docker state, including PostgreSQL data:

```bash
make reset
```

Then start again with:

```bash
docker compose up -d
```

## Direct Docker Commands

```bash
docker compose up -d
docker compose run --rm app composer install
docker compose exec app php artisan migrate
docker compose exec app php artisan test
docker compose exec app sh
docker compose down -v --remove-orphans
```

## Current Scope

This initial skeleton prepares only the isolated Docker runtime and Laravel base structure.

Not implemented yet:

- business Kafka logic;
- transactional outbox tables;
- outbox dispatcher;
- Kafka consumers;
- reliability tests for outbox behavior.

Those pieces must follow `AGENTS.md` and `docs/architecture/kafka-reliability-notes.md`.
