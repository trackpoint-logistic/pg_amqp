-- The functions were declared IMMUTABLE although they send to the broker. The planner may evaluate an immutable call once at plan time or drop it altogether, so a publish could be sent at the wrong moment or not at all. They are VOLATILE now.
-- amqp.publish no longer talks to the broker inside the transaction: messages are kept in memory and written after commit, without AMQP transactions and without waiting for the broker. Rollback to a savepoint discards the messages published after it. New settings: amqp.connect_timeout, amqp.send_timeout, amqp.retry_pause, amqp.buffer_limit. C code only, "make install" required.
-- The bundled AMQP client library was replaced with rabbitmq-c 0.18.2 (C code only, "make install" required): the old one spoke AMQP 0-8, which current RabbitMQ refuses.

ALTER FUNCTION @extschema@.autonomous_publish(integer, varchar, varchar, varchar, integer, varchar, varchar, varchar) VOLATILE;
ALTER FUNCTION @extschema@.publish(integer, varchar, varchar, varchar, integer, varchar, varchar, varchar) VOLATILE;
ALTER FUNCTION @extschema@.exchange_declare(integer, varchar, varchar, boolean, boolean, boolean) VOLATILE;
ALTER FUNCTION @extschema@.disconnect(integer) VOLATILE;

COMMENT ON FUNCTION @extschema@.publish(integer, varchar, varchar, varchar, integer, varchar, varchar, varchar) IS
'Publishes a message (broker_id, exchange, routing_key, message).
The message is kept in memory and written to the broker after the PostgreSQL transaction
has committed. A rolled back transaction, or a rollback to a savepoint set before the call,
discards it. The last four parameters are optional and set the following message properties:
delivery_mode (either 1 or 2), content_type, reply_to and correlation_id.

Returns true if the message was accepted for sending. This says nothing about delivery:
nothing is awaited from the broker, and a message that cannot be written within
amqp.send_timeout, or while the broker is not being tried (amqp.retry_pause), is dropped
with a WARNING.';

COMMENT ON FUNCTION @extschema@.autonomous_publish(integer, varchar, varchar, varchar, integer, varchar, varchar, varchar) IS
'Works as amqp.publish does, but the message is written to the broker immediately,
inside the transaction, irrespective of the current transaction state.  PostgreSQL commit
and rollback at a later point will have no effect on this message being sent to AMQP.
Returns false if the message could not be written.';
