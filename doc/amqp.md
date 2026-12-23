pg_amqp
==========

Usage
-----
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

    SELECT amqp.publish('amq.direct', 'foo', 'message', 1,
                        'application/json', 'some_reply_to', 'correlation_id');

The last four parameters are optional and define the message properties. The parameters
are: delivery_mode (either 1 or 2, non-persistent, persistent respectively), content_type,
reply_to and correlation_id.

Given that message parameters are optional, the function can be called without any of those in
which case no message properties are sent, as in:

    SELECT amqp.publish('amq.direct', 'foo', 'message');

The message is kept in memory and written to the broker after the PostgreSQL
transaction has committed; a rollback, or a rollback to a savepoint set before
the call, discards it. Nothing is awaited from the broker: `true` only means
that the message was accepted for sending, and **messages can be lost** - if
the broker is down, hung, or does not take the data in time, they are dropped
with a `WARNING` and the transaction is not affected.

Every message sent by `amqp.publish` carries the header `x-pg-commit-lsn`: the
WAL position of the end of the commit record of its transaction, as a signed
64-bit integer (`'0/0'::pg_lsn + value` in SQL). All messages of one
transaction have the same value and arrive in the order they were published;
a receiver can use the value to put messages of different sessions in commit
order. A transaction that changed nothing has no commit record, so its
messages have no such header, and neither have those of
`amqp.autonomous_publish`.

    amqp.connect_timeout = 1s    # longest wait for each step of connecting
    amqp.send_timeout    = 1s    # longest time spent writing the messages of one transaction
    amqp.retry_pause     = 5s    # after a failure the broker is not tried again for this long
    amqp.buffer_limit    = 64MB  # most memory one transaction may use for unsent messages

The connection to the broker belongs to the PostgreSQL session and is closed
when the session ends. To close it earlier:

    select amqp.disconnect();

Support
-------

This library is stored in an open [GitHub
repository](http://github.com/omniti-labs/pg_amqp). Feel free to fork and
contribute! Please file bug reports via [GitHub
Issues](http://github.com/omniti-labs/pg_amqp/issues/).

Authors
------

[Theo Schlossnagle](http://lethargy.org/~jesus/)
[Keith Fiske](http://www.keithf4.com)
