CREATE FUNCTION @extschema@.autonomous_publish(
    exchange varchar
    , routing_key varchar
    , message varchar
    , delivery_mode integer default null
    , content_type varchar default null
    , reply_to varchar default null
    , correlation_id varchar default null
)
RETURNS boolean AS 'pg_amqp.so', 'pg_amqp_autonomous_publish'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION @extschema@.autonomous_publish(varchar, varchar, varchar, integer, varchar, varchar, varchar) IS
'Works as amqp.publish does, but the message is written to the broker immediately,
inside the transaction, irrespective of the current transaction state.  PostgreSQL commit
and rollback at a later point will have no effect on this message being sent to AMQP.
Returns false if the message could not be written.';


CREATE FUNCTION @extschema@.disconnect()
RETURNS void AS 'pg_amqp.so', 'pg_amqp_disconnect'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION @extschema@.disconnect() IS
'Closes this session''s connection to the broker, if there is one, and ends the pause that
follows a failure. The connection otherwise lives until the PostgreSQL backend terminates
and is opened again by the next message.';


CREATE FUNCTION @extschema@.exchange_declare(
    exchange varchar
    , exchange_type varchar
    , passive boolean
    , durable boolean
    , auto_delete boolean DEFAULT false
)
RETURNS boolean AS 'pg_amqp.so', 'pg_amqp_exchange_declare'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION @extschema@.exchange_declare(varchar, varchar, boolean, boolean, boolean) IS
'Declares a exchange (exchange_name, exchange_type, passive, durable, auto_delete)
auto_delete should be set to false (default) as unexpected errors can cause disconnect/reconnect which
would trigger the auto deletion of the exchange.';


CREATE FUNCTION @extschema@.publish(
    exchange varchar
    , routing_key varchar
    , message varchar
    , delivery_mode integer default null
    , content_type varchar default null
    , reply_to varchar default null
    , correlation_id varchar default null
)
RETURNS boolean AS 'pg_amqp.so', 'pg_amqp_publish'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION @extschema@.publish(varchar, varchar, varchar, integer, varchar, varchar, varchar) IS
'Publishes a message (exchange, routing_key, message) to the broker named by the amqp.host,
amqp.port, amqp.vhost, amqp.username and amqp.password_file settings.
The message is kept in memory and written to the broker after the PostgreSQL transaction
has committed. A rolled back transaction, or a rollback to a savepoint set before the call,
discards it. The last four parameters are optional and set the following message properties:
delivery_mode (either 1 or 2), content_type, reply_to and correlation_id.

Returns true if the message was accepted for sending. This says nothing about delivery:
nothing is awaited from the broker, and a message that cannot be written within
amqp.send_timeout, or while the broker is not being tried (amqp.retry_pause), is dropped
with a WARNING.';


CREATE FUNCTION @extschema@.stats(
    OUT messages_sent bigint
    , OUT messages_dropped bigint
    , OUT failures bigint
    , OUT last_failure timestamptz
)
RETURNS record AS 'pg_amqp.so', 'pg_amqp_stats'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION @extschema@.stats() IS
'Counters of the whole server since it started: messages written to the broker, messages
dropped for any reason, failed attempts to reach the broker (each starts a pause of
amqp.retry_pause) and the time of the latest failure. All NULL unless the library is in
shared_preload_libraries.';
