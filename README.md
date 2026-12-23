pg_amqp
=============

The pg_amqp package provides the ability for postgres statements to directly
publish messages to an [AMQP](http://www.amqp.org/) broker.

This is a fork of [omniti-labs/pg_amqp](http://github.com/omniti-labs/pg_amqp)
0.4.2, reworked for our own use; `TODO.md` (in Russian) says why and what is
left.

**Status: not running on the cluster yet.** The extension is not installed in
any database: the image has not been published and nothing in the
`infrastructure` repository refers to it. It has only been exercised on the
test stand (`test/check.sh`, `test/load.sh`).


Building
--------

To build pg_amqp, just do this:

    make
    make install

If you encounter an error such as:

    "Makefile", line 8: Need an operator

You need to use GNU make, which may well be installed on your system as
`gmake`:

    gmake
    gmake install

If you encounter an error such as:

    make: pg_config: Command not found

Be sure that you have `pg_config` installed and in your path. If you used a
package management system such as RPM to install PostgreSQL, be sure that the
`-devel` package is also installed. If necessary tell the build process where
to find it:

    env PG_CONFIG=/path/to/pg_config make && make install

Some prepackaged Mac installs of postgres might need a little coaxing with
modern XCodes.  If you encounter an error such as:

    make: /Applications/Xcode.app/Contents/Developer/Toolchains/OSX10.8.xctoolchain/usr/bin/cc: No such file or directory

Then you'll need to link the toolchain

    sudo ln -s /Applications/Xcode.app/Contents/Developer/Toolchains/XcodeDefault.xctoolchain /Applications/Xcode.app/Contents/Developer/Toolchains/OSX10.8.xctoolchain

And if you encounter an error about a missing `/usr/bin/postgres`:

    ld: file not found: /usr/bin/postgres

You might need to link in your real postgres:

    sudo ln -s /usr/bin/postgres_real /usr/bin/postgres

Loading
-------

Once amqp is installed, you can add it to a database. Add this line to your
postgresql config

    shared_preload_libraries = 'pg_amqp.so'

This extension requires PostgreSQL 9.1.0 or greater, so loading amqp is as simple
as connecting to a database as a super user and running 

    CREATE EXTENSION amqp;

If you've upgraded your cluster to PostgreSQL 9.1 and already had amqp
installed, you can upgrade it to a properly packaged extension with:

    CREATE EXTENSION amqp FROM unpackaged;

This is required to update to any versions >= 0.4.0.

To update to the latest version, run the following command after running "make install" again:

    ALTER EXTENSION amqp UPDATE;

Basic Usage
-----------

The broker is described by server settings, not by a table. There is one
broker per database:

    amqp.host          = 'rabbitmq.example.com'   # empty (default): no broker, messages are dropped
    amqp.port          = 5672
    amqp.vhost         = '/'
    amqp.username      = 'guest'
    amqp.password_file = '/path/to/file'          # the first line of the file is the password

They can be set in `postgresql.conf`, with `ALTER SYSTEM`, or per database or
role with `ALTER DATABASE ... SET` / `ALTER ROLE ... SET`, by a superuser only:
an ordinary user cannot send the messages elsewhere, and cannot see the two
password settings. The file must be readable by the PostgreSQL server; it is
read at every connect, so a changed password needs no reload. For setups
without a file there is `amqp.password`; do not use it with `ALTER DATABASE` or
`ALTER ROLE`, whose settings every user can read in `pg_db_role_setting`.
A changed setting takes effect at the next message.

A process starts and connects to PostgreSQL and runs:

    SELECT amqp.publish('amq.direct', 'foo', 'message');

`amqp.publish` does not talk to the broker when it is called. The message is
kept in memory and written to the broker after the PostgreSQL transaction has
committed; a rollback, or a rollback to a savepoint set before the call,
discards it. Nothing is awaited from the broker, so `true` only means that the
message was accepted for sending. **Messages can be lost**: if the broker is
down, hung, or does not take the data in time, the messages of the transaction
are dropped with a `WARNING` and the transaction itself is not affected.

`amqp.autonomous_publish` writes the message immediately, inside the
transaction, whatever happens to the transaction later.

Every message sent by `amqp.publish` carries the header `x-pg-commit-lsn`: the
WAL position of the end of the commit record of its transaction, as a signed
64-bit integer (`'0/0'::pg_lsn + value` in SQL). All messages of one
transaction have the same value and arrive in the order they were published;
a receiver can use the value to put messages of different sessions in commit
order. A transaction that changed nothing has no commit record, so its
messages have no such header, and neither have those of
`amqp.autonomous_publish`.

Limits
------

    amqp.connect_timeout = 1s    # longest wait for each step of connecting (TCP connect, login, channel open)
    amqp.send_timeout    = 1s    # longest time spent writing the messages of one transaction
    amqp.retry_pause     = 5s    # after a failure the broker is not tried again for this long
    amqp.buffer_limit    = 64MB  # most memory one transaction may use for unsent messages

Messages published while the broker is not being tried, or beyond
`amqp.buffer_limit`, are dropped. `PREPARE TRANSACTION` drops the messages of
the transaction.

The connection to the broker belongs to the PostgreSQL session and is closed
when the session ends. To close it earlier:

    select amqp.disconnect();

It is opened again by the next message.

Monitoring
----------

    SELECT * FROM amqp.stats();   -- messages_sent, messages_dropped, failures, last_failure

Counters of the whole server since it started; they need the library in
`shared_preload_libraries`. What to alert on, an example for CloudNativePG and
the lines the extension writes to the server log are in `doc/monitoring.md`.

Tests
-----

Everything runs in Docker (PostgreSQL from the image the cluster runs and
RabbitMQ 4.4); nothing is needed on the host but Docker and bash.

    bash test/check.sh    # behaviour, broker outages, settings, update from 0.4.2; ~2 min
    bash test/load.sh     # 50 sessions writing through a trigger, broker restarted and frozen; ~3 min
    python3 test/tcp_user_timeout.py   # does this kernel break a connection nobody reads from

Kubernetes
----------

`docker/Dockerfile` builds an image with nothing but the extension's files, for
a CloudNativePG image volume (`postgresql.extensions`), in the same way as
pg_jwt. The workflow `build image` (started by hand) pushes it to
`ghcr.io/<owner>/pg-amqp`. The library is built for one PostgreSQL major
version and one Debian release, both named in the tag (`0.5.0-pg18-bullseye`).

