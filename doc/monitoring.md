Monitoring pg_amqp
==================

The extension never fails a transaction because of the broker: messages are
dropped instead. So the only signs of trouble are the counters and the server
log, and nobody will notice a dead broker unless something watches them.

Counters
--------

    SELECT * FROM amqp.stats();

     messages_sent | messages_dropped | failures |         last_failure
    ---------------+------------------+----------+-------------------------------
           1047312 |              214 |        3 | 2026-12-23 15:29:54.621+00

* `messages_sent` - messages written to the broker;
* `messages_dropped` - messages given up on, for any reason: the broker could
  not be reached or did not take the data in time, the pause after a failure,
  `amqp.buffer_limit`, `PREPARE TRANSACTION`, an empty `amqp.host`;
* `failures` - failed attempts to reach the broker, each followed by a pause of
  `amqp.retry_pause`; with N sessions writing, a broker outage adds about N
  failures per pause;
* `last_failure` - when the latest one happened.

The counters cover the whole server, live in shared memory and start from zero
when the server starts. They exist only if the library is in
`shared_preload_libraries`; otherwise all four columns are NULL.

Not counted: a message written to a connection that broke before the broker
read it, and a message published to an exchange that does not exist. The
second leaves a line in the server log (see below).

CloudNativePG
-------------

**Not tried on a cluster - an example to start from.** The operator's exporter
can run the query above; the metrics then appear as `cnpg_pg_amqp_*`.

    apiVersion: v1
    kind: ConfigMap
    metadata:
      name: pg-amqp-monitoring
      namespace: postgres
      labels:
        cnpg.io/reload: ""
    data:
      custom-queries: |
        pg_amqp:
          query: |
            SELECT messages_sent, messages_dropped, failures,
                   COALESCE(extract(epoch FROM last_failure), 0) AS last_failure_timestamp
              FROM amqp.stats()
          target_databases: ["app"]     # a database where CREATE EXTENSION amqp was run
          metrics:
            - messages_sent:
                usage: COUNTER
                description: Messages written to the AMQP broker
            - messages_dropped:
                usage: COUNTER
                description: Messages dropped instead of being sent
            - failures:
                usage: COUNTER
                description: Failed attempts to reach the AMQP broker
            - last_failure_timestamp:
                usage: GAUGE
                description: Unix time of the latest failure, 0 if none

and in the `Cluster`:

    spec:
      monitoring:
        enablePodMonitor: true
        customQueriesConfigMap:
          - name: pg-amqp-monitoring
            key: custom-queries

Alerts (Prometheus Operator):

    apiVersion: monitoring.coreos.com/v1
    kind: PrometheusRule
    metadata:
      name: pg-amqp
      namespace: postgres
    spec:
      groups:
        - name: pg-amqp
          rules:
            - alert: PgAmqpMessagesDropped
              expr: increase(cnpg_pg_amqp_messages_dropped[10m]) > 0
              for: 5m
              labels:
                severity: warning
              annotations:
                summary: pg_amqp is dropping messages
                description: >-
                  {{ $value | printf "%.0f" }} messages were dropped in 10 minutes.
                  Clients miss online updates until they reload.
            - alert: PgAmqpBrokerUnreachable
              expr: >-
                increase(cnpg_pg_amqp_failures[10m]) > 0
                and increase(cnpg_pg_amqp_messages_sent[10m]) == 0
              for: 5m
              labels:
                severity: critical
              annotations:
                summary: pg_amqp cannot reach the broker at all
                description: Messages are published but none has been sent for 10 minutes.

Server log
----------

Every line of the extension starts with `amqp:` or `amqp `.

* `WARNING: amqp: <reason>; N message(s) dropped, broker will not be tried for M ms` -
  a failure; the same text goes to the client whose commit hit it. Messages
  dropped during the pause that follows are not logged one by one.
* `LOG: amqp: connected again, N message(s) were dropped while the broker was unavailable` -
  the end of an outage for one session.
* `LOG: amqp: broker closed the channel: 404 NOT_FOUND - no exchange ...; reconnecting` -
  a message went to an exchange that does not exist. This is a mistake in the
  caller, not an outage; the message is lost and nothing is counted.
* `WARNING: amqp: amqp.host is not set, messages are dropped` - once per session.

With Loki: `{namespace="postgres"} |~ "(WARNING|LOG): +amqp"`.
