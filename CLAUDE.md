# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A fork of `omniti-labs/pg_amqp` (forked at version 0.4.2, now 0.5.0; upstream untouched since 2019): a PostgreSQL C extension that lets SQL publish messages to an AMQP broker (`amqp.publish`, `amqp.autonomous_publish`, `amqp.exchange_declare`, `amqp.disconnect`).

The code differs from upstream in three ways: build fixes, the vendored librabbitmq replaced by current rabbitmq-c, and `src/pg_amqp.c` rewritten so that messages are buffered and sent after commit (see Architecture). **`TODO.md` (in Russian) is the authoritative description of why the fork exists and what must be reworked** — read it before any non-trivial change. In short: row changes will be published from triggers to RabbitMQ (replacing the WAL-based `../replication-stream` service path), message loss is acceptable, and writes to the database must not depend on the broker. **Status as of 2026-12-23: not running on the cluster.** It is not installed in any database — the image has not been published and nothing in `../infrastructure` refers to it (no extension image, no `shared_preload_libraries`, no `amqp.*` settings, no password secret, no monitoring); there are no triggers calling it and no consumer. Everything described as verified was verified only on the two-container test stand (see Build). Do not describe it as deployed or as working in production.

## Build

There is no `pg_config` on this machine (NixOS); build in Docker, in the image the cluster runs (PostgreSQL 18.6, Debian 11 — the same digest-pinned base as `../pg-jwt/docker/Dockerfile`; the two must change together):

    docker build -f docker/Dockerfile -t pg-amqp .                    # extension-only image: /lib/pg_amqp.so, /share/extension/amqp*
    docker build --target build -f docker/Dockerfile -t pg-amqp-build .   # build stage, has PostgreSQL + the installed files under /out

Inside the container it is a plain PGXS build (`make with_llvm=no && make install`). The only warnings are three in vendored `src/librabbitmq` (`amqp_connection.c`, `amqp_api.c`).

To try it: start a container from the build stage (`--user root --entrypoint sleep ... infinity`), `cp -a /out/. /`, `initdb` as `postgres` with `shared_preload_libraries = pg_amqp`, then `CREATE EXTENSION amqp`. For a broker use `rabbitmq:4.4-management` (the cluster's version) on a shared Docker network; run `docker exec` against it with `-u rabbitmq` and only after "Server startup complete" — an earlier exec as root creates a root-owned Erlang cookie and the broker fails to start.

Tests (all in Docker, the stand is rebuilt from scratch each time; shared helpers in `test/lib.sh`):

    bash test/check.sh    # 60 checks: commit/rollback/savepoints, settings, frozen/stopped/blocking broker, update from 0.4.2; ~2 min
    bash test/load.sh     # 50 sessions through a trigger, broker with the cluster's limits, restarted and frozen under load; ~3 min
    KEEP=1 bash test/check.sh   # leave the containers (pg-amqp-test, pg-amqp-test-rabbit) for a look around
    python3 test/tcp_user_timeout.py   # kernel probe behind amqp.send_timeout, runs anywhere (passed on the cluster node, kernel 6.18.58-talos, on 2026-12-23)

Run both scripts before calling a change to `src/pg_amqp.c` done. There is no single-test switch: `check.sh` is one sequence of `section`s sharing sessions; to iterate on one, keep the stand (`KEEP=1`) and paste that section's `s '...'` calls into a shell that has sourced `test/lib.sh` after `session_open`. In the scripts `docker pause` freezes the broker and `rabbitmqctl set_vm_memory_high_watermark absolute 1MB` raises the memory alarm. Message bodies are words like `m:name` so that `payloads` can grep them out of `rabbitmqadmin`'s table.

- `make` generates `sql/amqp--<version>.sql` from `sql/functions/*.sql`. Edit the sources, never the generated file (removed by `make clean`).
- There is no lint and no PostgreSQL regression suite (`REGRESS` in the `Makefile` stays commented out: the tests need a broker). `.github/workflows/build.yaml` only builds and pushes the image, by hand; it does not run the tests.

To load: `shared_preload_libraries = 'pg_amqp'`, `amqp.host` and the other broker settings (see Architecture), then `CREATE EXTENSION amqp;`.

## Architecture

All extension logic is in `src/pg_amqp.c`. `src/librabbitmq/` is rabbitmq-c 0.18.2, vendored unchanged and compiled directly into the module (`RMQ_OBJS` in the `Makefile`); `config.h` and `include/rabbitmq-c/export.h` there are hand-written replacements for what upstream generates with CMake, and TLS is left out. `src/librabbitmq/README.md` says what was copied and how to update. The old vendored copy spoke AMQP 0-8 and aborted the backend on RabbitMQ 4.4's `bad_version` reply — do not go back to it.

- **`publish` never touches the network.** It copies the message into `msgs` (memory context `msgcxt`, reset at the end of every transaction) tagged with the current subtransaction id. `amqp_subxact_callback` drops a rolled-back subtransaction's messages and hands a committed one's to its parent; it relies on a subtransaction's own messages always being the tail of the array.
- **Sending happens in `amqp_xact_callback` on `XACT_EVENT_COMMIT`** (`local_amqp_flush`): after the commit is durable, before locks are released. One channel, plain `basic.publish`, no AMQP transactions, no confirms, nothing awaited. **Nothing there may raise an error or read the database** — the transaction is already committed — so it reports with `WARNING`/`LOG` only. Each message gets the header `x-pg-commit-lsn` = `XactLastCommitEnd` as int64; `XACT_EVENT_PRE_COMMIT` saves the old value so that a transaction without a commit record (nothing changed — the variable is then stale) gets no header.
- **The broker is described by settings, not a table** (since 0.5.0; `amqp.broker` and the `broker_id` parameter are gone, and with them multiple brokers and failover hosts): `amqp.host`, `amqp.port`, `amqp.vhost`, `amqp.username`, `amqp.password_file` (first line is the password, read at every connect with plain `open`/`read` because that happens in the commit callback) or `amqp.password`. All are `PGC_SUSET`, the password ones also `GUC_SUPERUSER_ONLY`, so the calling user needs no privileges and cannot redirect messages. Their assign hooks set `config_changed`; the next attempt then closes the old connection and ends the pause. Empty `amqp.host` means no broker: one `WARNING` per backend, messages dropped. This mirrors `pg_jwt`'s key files — in the cluster the password is to come from a Secret projected into the pod, never from git.
- **Per-backend connection state** is the single static `the_broker`. The connection is opened at the first commit that has messages and closed politely in `amqp_on_exit` — registered lazily in the backend (`local_amqp_configured`), because with `shared_preload_libraries` `_PG_init` runs in the postmaster and backends start with an empty exit-callback list. Dropping a socket without `connection.close` loses messages still in flight (seen in testing).
- **Failure handling.** Any failure (`local_amqp_fail`) drops the connection, loses the transaction's remaining messages with one `WARNING`, and starts a pause (`amqp.retry_pause`) during which the broker is not touched and messages are dropped silently (counted, logged on reconnect). Timeouts are settings: `amqp.connect_timeout` per connect step, `amqp.send_timeout` per transaction (poll before each message, plus `TCP_USER_TIMEOUT` as the backstop for a write already in progress), `amqp.buffer_limit` per transaction.
- **`local_amqp_drain` reads unsolicited frames before each flush**: channel/connection close (e.g. a publish to a missing exchange — detected only at the *next* send) means reconnect; `connection.blocked` (requested as a client capability at login, the library does not ask for it) means drop messages until unblocked.
- `autonomous_publish` and `exchange_declare` do talk to the broker inside the transaction, with the same timeouts and pause. `PREPARE TRANSACTION` drops the transaction's messages with a `WARNING`.

- **Counters** (`struct amqp_stats`, shared memory, `amqp.stats()`): sent, dropped, failures, last failure. Requested in `shmem_request_hook`, so they exist only with `shared_preload_libraries`; without it `stats` is NULL and the function returns NULLs. Every path that gives up on a message must call `local_amqp_count_dropped`. `doc/monitoring.md` shows how to scrape and alert on them (not deployed).

`TODO.md` lists what is still open (DNS lookup without a timeout, the cluster side: settings, secret, monitoring, kernel probe).

## SQL and versioning

- The extension is non-relocatable with schema `amqp`; the SQL sources use `@extschema@.` throughout.
- The SQL functions are `VOLATILE` since 0.5.0 (upstream declared them `IMMUTABLE` despite the side effects). Keep them that way.
- A version bump touches `amqp.control` (`default_version`, which the `Makefile` reads), `META.json`, `CHANGELOG`, and a new `updates/amqp--<old>--<new>.sql`. The fork is at 0.5.0 (`updates/amqp--0.4.2--0.5.0.sql` recreates the functions and drops `amqp.broker`); upstream never shipped an `amqp--0.4.1--0.4.2.sql`, so that step of the update chain is missing.
- `doc/amqp.md` is installed as extension documentation (`DOCS`) and duplicates much of `README.md`.

## Related projects

`TODO.md` references sibling directories outside this repository: `../replication-stream` (the service that will consume the messages; see its `TODO.md`) and `../Documentation/TP4x-RLS-POLICIES.md` (the RLS policies whose chains the triggers must unfold).
