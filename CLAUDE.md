# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A fork of `omniti-labs/pg_amqp` (forked at version 0.4.2, now 0.4.3; upstream untouched since 2019): a PostgreSQL C extension that lets SQL publish messages to an AMQP broker (`amqp.publish`, `amqp.autonomous_publish`, `amqp.exchange_declare`, `amqp.disconnect`).

The code differs from upstream in three ways: build fixes, the vendored librabbitmq replaced by current rabbitmq-c, and `src/pg_amqp.c` rewritten so that messages are buffered and sent after commit (see Architecture). **`TODO.md` (in Russian) is the authoritative description of why the fork exists and what must be reworked** — read it before any non-trivial change. In short: row changes will be published from triggers to RabbitMQ (replacing the WAL-based `../replication-stream` service path), message loss is acceptable, and writes to the database must not depend on the broker. Status as of 2026-12-23: it builds and loads on the cluster's PostgreSQL 18.6 and publishes to RabbitMQ 4.4.1 in containers (see Build); it has not run against the real database.

## Build

There is no `pg_config` on this machine (NixOS); build in Docker, in the image the cluster runs (PostgreSQL 18.6, Debian 11 — the same digest-pinned base as `../pg-jwt/docker/Dockerfile`; the two must change together):

    docker build -f docker/Dockerfile -t pg-amqp .                    # extension-only image: /lib/pg_amqp.so, /share/extension/amqp*
    docker build --target build -f docker/Dockerfile -t pg-amqp-build .   # build stage, has PostgreSQL + the installed files under /out

Inside the container it is a plain PGXS build (`make with_llvm=no && make install`). The only warnings are three in vendored `src/librabbitmq` (`amqp_connection.c`, `amqp_api.c`).

To try it: start a container from the build stage (`--user root --entrypoint sleep ... infinity`), `cp -a /out/. /`, `initdb` as `postgres` with `shared_preload_libraries = pg_amqp`, then `CREATE EXTENSION amqp`. For a broker use `rabbitmq:4.4-management` (the cluster's version) on a shared Docker network; run `docker exec` against it with `-u rabbitmq` and only after "Server startup complete" — an earlier exec as root creates a root-owned Erlang cookie and the broker fails to start.

Verified this way on 2026-12-23 against RabbitMQ 4.4.1 (results in `TODO.md`): commit, rollback, savepoints, plpgsql `EXCEPTION` blocks, 5×20 000 messages, frozen broker with a 64 MB transaction, stopped and restarted broker, memory alarm. PostgreSQL never crashed. There are still no automated tests — these scenarios were run by hand. `docker pause` freezes the broker, `rabbitmqctl set_vm_memory_high_watermark absolute 1MB` raises the alarm.

- `make` generates `sql/amqp--<version>.sql` by concatenating `sql/tables/*.sql` then `sql/functions/*.sql`. Edit the sources, never the generated file (removed by `make clean`).
- There are no tests and no lint. The `TESTS`/`REGRESS` lines in the `Makefile` are commented out and no `test/` directory exists; restoring tests (publish, rollback, broker unavailable) is a `TODO.md` item.

To load: `shared_preload_libraries = 'pg_amqp.so'`, then `CREATE EXTENSION amqp;` and insert broker rows into `amqp.broker`.

## Architecture

All extension logic is in `src/pg_amqp.c`. `src/librabbitmq/` is rabbitmq-c 0.18.2, vendored unchanged and compiled directly into the module (`RMQ_OBJS` in the `Makefile`); `config.h` and `include/rabbitmq-c/export.h` there are hand-written replacements for what upstream generates with CMake, and TLS is left out. `src/librabbitmq/README.md` says what was copied and how to update. The old vendored copy spoke AMQP 0-8 and aborted the backend on RabbitMQ 4.4's `bad_version` reply — do not go back to it.

- **`publish` never touches the network.** It copies the message into `msgs` (memory context `msgcxt`, reset at the end of every transaction) tagged with the current subtransaction id. `amqp_subxact_callback` drops a rolled-back subtransaction's messages and hands a committed one's to its parent; it relies on a subtransaction's own messages always being the tail of the array.
- **Sending happens in `amqp_xact_callback` on `XACT_EVENT_COMMIT`** (`local_amqp_flush`): after the commit is durable, before locks are released. One channel, plain `basic.publish`, no AMQP transactions, no confirms, nothing awaited. **Nothing there may raise an error or read the database** — the transaction is already committed — so it reports with `WARNING`/`LOG` only.
- **Broker addresses are therefore read at publish time** (`local_amqp_load_hosts`, SPI, as the calling user): only while there is no connection, at most once per transaction (`xact_serial`), and cached per backend. Several rows with the same `broker_id` (PK is `broker_id, host, port`) are failover hosts. The password is stored in plain text.
- **Per-backend connection state.** `struct brokerstate` is a linked list (`HEAD_BS`) in `TopMemoryContext`, one entry per `broker_id`. The connection is opened at the first commit that has messages and closed politely in `amqp_on_exit` — registered lazily in the backend, because with `shared_preload_libraries` `_PG_init` runs in the postmaster and backends start with an empty exit-callback list. Dropping a socket without `connection.close` loses messages still in flight (seen in testing).
- **Failure handling.** Any failure (`local_amqp_fail`) drops the connection, loses the transaction's remaining messages with one `WARNING`, and starts a pause (`amqp.retry_pause`) during which the broker is not touched and messages are dropped silently (counted, logged on reconnect). Timeouts are settings: `amqp.connect_timeout` per connect step, `amqp.send_timeout` per transaction (poll before each message, plus `TCP_USER_TIMEOUT` as the backstop for a write already in progress), `amqp.buffer_limit` per transaction.
- **`local_amqp_drain` reads unsolicited frames before each flush**: channel/connection close (e.g. a publish to a missing exchange — detected only at the *next* send) means reconnect; `connection.blocked` (requested as a client capability at login, the library does not ask for it) means drop messages until unblocked.
- `autonomous_publish` and `exchange_declare` do talk to the broker inside the transaction, with the same timeouts and pause. `PREPARE TRANSACTION` drops the transaction's messages with a `WARNING`.

`TODO.md` lists what is still open (commit LSN header, DNS lookup without a timeout, tests, connections per backend).

## SQL and versioning

- The extension is non-relocatable with schema `amqp`. The SQL sources mix `@extschema@.` and a hard-coded `amqp.` prefix.
- The SQL functions are `VOLATILE` since 0.4.3 (upstream declared them `IMMUTABLE` despite the side effects). Keep them that way.
- A version bump touches `amqp.control` (`default_version`, which the `Makefile` reads), `META.json`, `CHANGELOG`, and a new `updates/amqp--<old>--<new>.sql`. The fork is at 0.4.3; upstream never shipped an `amqp--0.4.1--0.4.2.sql`, so that step of the update chain is missing.
- `doc/amqp.md` is installed as extension documentation (`DOCS`) and duplicates much of `README.md`.

## Related projects

`TODO.md` references sibling directories outside this repository: `../replication-stream` (the service that will consume the messages; see its `TODO.md`) and `../Documentation/TP4x-RLS-POLICIES.md` (the RLS policies whose chains the triggers must unfold).
