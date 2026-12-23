#!/usr/bin/env bash
# Проверки расширения на стенде из двух контейнеров (PostgreSQL из образа кластера и
# RabbitMQ). Стенд каждый раз собирается с нуля.
#
#   bash test/check.sh          собрать, проверить, убрать стенд
#   KEEP=1 bash test/check.sh   оставить контейнеры после проверки
#
# Код возврата 0 - все проверки прошли. Занимает около двух минут.
. "$(dirname "$0")/lib.sh"

echo "building and starting the stand..."
env_up
echo "$(sql -c 'select version()' | cut -d, -f1), RabbitMQ $(mq rabbitmqctl -q version)"

counter() { sql -c "select $1 from amqp.stats()"; }

# ---------------------------------------------------------------------------
section "commit, rollback, savepoints"
session_open
s "select amqp.publish('amq.direct', 'k', 'm:autocommit');"
eq "publish returns true" "$S_OUT" t
s "begin;
   select amqp.publish('amq.direct', 'k', 'm:in_tx');
   select amqp.publish('amq.direct', 'k', 'm:props', 2, 'application/json', 'reply-q', 'corr-1');
   commit;"
s "begin; select amqp.publish('amq.direct', 'k', 'm:XX_rolled_back'); rollback;"
s "begin;
   select amqp.publish('amq.direct', 'k', 'm:before_savepoint');
   savepoint s1;
   select amqp.publish('amq.direct', 'k', 'm:XX_in_s1');
   savepoint s2;
   select amqp.publish('amq.direct', 'k', 'm:XX_in_s2_released');
   release s2;
   rollback to s1;
   select amqp.publish('amq.direct', 'k', 'm:after_rollback_to');
   savepoint s3;
   select amqp.publish('amq.direct', 'k', 'm:in_s3_released');
   release s3;
   commit;"
s "do \$\$
   begin
     perform amqp.publish('amq.direct', 'k', 'm:plpgsql_before');
     begin
       perform amqp.publish('amq.direct', 'k', 'm:XX_block_that_fails');
       raise exception 'boom';
     exception when others then
       perform amqp.publish('amq.direct', 'k', 'm:plpgsql_handler');
     end;
     begin
       perform amqp.publish('amq.direct', 'k', 'm:plpgsql_block_ok');
     exception when others then null;
     end;
   end \$\$;"
s "begin; select amqp.autonomous_publish('amq.direct', 'k', 'm:autonomous'); rollback;"
has "autonomous_publish returns true" "$S_OUT" t
wait_queue q 9 >/dev/null
eq "only committed messages arrive, in order" "$(payloads q)" \
   "m:autocommit m:in_tx m:props m:before_savepoint m:after_rollback_to m:in_s3_released m:plpgsql_before m:plpgsql_handler m:plpgsql_block_ok m:autonomous"

s "select amqp.publish('amq.direct', 'k', 'm:with_props', 2, 'application/json', 'reply-q', 'corr-1');"
wait_queue q 1 >/dev/null
props=$(mq rabbitmqadmin get messages --queue q --count 1 2>/dev/null | tr -d '\n')
has "delivery_mode is passed" "$props" 'delivery_mode: 2'
has "content_type is passed" "$props" 'content_type: "application/json"'
has "reply_to is passed" "$props" 'reply_to: "reply-q"'
has "correlation_id is passed" "$props" 'correlation_id: "corr-1"'

# ---------------------------------------------------------------------------
section "commit LSN in the header x-pg-commit-lsn"
# lsns N - значение заголовка у каждого из N первых сообщений очереди через пробел,
# "-" если заголовка нет. Сообщения забираются по одному: так таблицу rabbitmqadmin не
# надо разбирать по строкам.
lsns() {
    local i v out=""
    for i in $(seq 1 "$1"); do
        v=$(mq rabbitmqadmin get messages --queue q --count 1 2>/dev/null | grep -oE '"x-pg-commit-lsn":[0-9]+' | cut -d: -f2)
        out="$out ${v:--}"
    done
    echo "${out# }"
}
wal() { sql -c "select (pg_current_wal_lsn() - '0/0')::bigint"; }
s "create table lsn_test (i int);"
l0=$(wal)
s "begin;
   insert into lsn_test values (1);
   select amqp.publish('amq.direct', 'k', 'm:first');
   select amqp.publish('amq.direct', 'k', 'm:second', 2, 'text/plain');
   commit;"
l1=$(wal)
s "insert into lsn_test select amqp.publish('amq.direct', 'k', 'm:third')::int;"
l2=$(wal)
s "select amqp.publish('amq.direct', 'k', 'm:no_changes');"
s "begin; insert into lsn_test values (2); select amqp.autonomous_publish('amq.direct', 'k', 'm:autonomous'); commit;"
wait_queue q 5 >/dev/null
read -r a b c d e <<< "$(lsns 5)"
eq "both messages of one transaction carry the same LSN" "$a" "$b"
if [ "$a" -gt "$l0" ] 2>/dev/null && [ "$a" -le "$l1" ]; then ok "it is the WAL position of that commit ($l0 < $a <= $l1)"; else bad "it is the WAL position of that commit" "$l0 < [$a] <= $l1"; fi
if [ "$c" -gt "$l1" ] 2>/dev/null && [ "$c" -le "$l2" ]; then ok "the next commit has a greater one ($l1 < $c <= $l2)"; else bad "the next commit has a greater one" "$l1 < [$c] <= $l2"; fi
eq "a transaction that changed nothing has no LSN" "$d" "-"
eq "autonomous_publish has no LSN" "$e" "-"

# ---------------------------------------------------------------------------
section "exchange_declare, a missing exchange, disconnect"
s "select amqp.exchange_declare('pgx', 'direct', false, true);"
eq "exchange_declare returns true" "$S_OUT" t
eq "the exchange exists" "$(mq rabbitmqctl -q list_exchanges name type | grep -c '^pgx.direct')" 1
s "select amqp.exchange_declare('pgx', 'fanout', false, true);"
has "a conflicting declare is refused with the broker's text" "$S_OUT" "PRECONDITION_FAILED"
s "select amqp.publish('amq.direct', 'k', 'm:after_declare_error');"
s "select amqp.publish('no-such-exchange', 'k', 'm:XX_bad_exchange');"
eq "publish to a missing exchange still returns true" "$S_OUT" t
s "select pg_sleep(0.5);"
s "select amqp.publish('amq.direct', 'k', 'm:after_bad_exchange');"
s "select amqp.disconnect();"
s "select amqp.publish('amq.direct', 'k', 'm:after_disconnect');"
wait_queue q 3 >/dev/null
eq "sending recovers after each of them" "$(payloads q)" "m:after_declare_error m:after_bad_exchange m:after_disconnect"
has "the closed channel is reported in the server log" "$(docker exec "$PG" grep -c "NOT_FOUND - no exchange 'no-such-exchange'" /pgdata/log)" 1

# ---------------------------------------------------------------------------
section "limits and PREPARE"
d0=$(counter messages_dropped)
s "begin; select amqp.publish('amq.direct', 'k', 'm:XX_prepared'); prepare transaction 't1';"
has "PREPARE drops the messages with a WARNING" "$S_OUT" "PREPARE TRANSACTION is not supported"
s "rollback prepared 't1';"
s "set amqp.buffer_limit = '64kB';"
s "begin;
   select count(*) filter (where ok) from (select amqp.publish('amq.direct', 'k', repeat('L', 1000)) ok from generate_series(1, 200)) x;
   rollback;"
has "amqp.buffer_limit is reported" "$S_OUT" "has reached amqp.buffer_limit"
has "messages beyond the limit are refused" "$S_OUT" "
61
"
s "reset amqp.buffer_limit;"
eq "dropped messages are counted (1 prepared + 139 over the limit)" "$(( $(counter messages_dropped) - d0 ))" 140
eq "nothing of this reached the queue" "$(wait_queue q 0 2)" 0
session_close

# ---------------------------------------------------------------------------
section "settings"
session_open app
s "select amqp.publish('amq.direct', 'k', 'm:as_app');"
eq "a role without privileges publishes" "$S_OUT" t
s "show amqp.password_file;"
has "it cannot see amqp.password_file" "$S_OUT" "permission denied"
s "show amqp.password;"
has "it cannot see amqp.password" "$S_OUT" "permission denied"
s "set amqp.host = 'evil';"
has "it cannot change amqp.host" "$S_OUT" "permission denied"
session_close

session_open
s "set amqp.retry_pause = '60s';"
s "set amqp.host = '';"
s "select amqp.publish('amq.direct', 'k', 'm:XX_no_host');"
has "an empty amqp.host is reported" "$S_OUT" "amqp.host is not set"
has "and publish returns false" "$S_OUT" "
f"
s "select amqp.publish('amq.direct', 'k', 'm:XX_no_host');"
eq "but only once per session" "$S_OUT" f
s "reset amqp.host;"
s "select amqp.publish('amq.direct', 'k', 'm:host_back');"
s "set amqp.password_file = '/nonexistent';"
s "select amqp.publish('amq.direct', 'k', 'm:XX_no_password_file');"
has "an unreadable password file is reported" "$S_OUT" 'cannot open amqp.password_file "/nonexistent"'
s "set amqp.password_file = ''; set amqp.password = 'wrong';"
s "select amqp.publish('amq.direct', 'k', 'm:XX_wrong_password');"
has "a wrong password is reported with the broker's text" "$S_OUT" "ACCESS_REFUSED"
s "set amqp.password = 's3cret';"
s "select amqp.publish('amq.direct', 'k', 'm:right_password');"
hasnt "a changed setting ends the pause at once" "$S_OUT" "WARNING"
s "reset amqp.password; reset amqp.password_file;"
s "select amqp.publish('amq.direct', 'k', 'm:back_to_file');"
session_close
sql -q -c "alter database postgres set amqp.port = 5999"
has "a per-database setting is used" "$(sql -c "select amqp.publish('amq.direct', 'k', 'm:XX_wrong_port')" 2>&1)" ":5999: connect failed"
sql -q -c "alter database postgres reset amqp.port"
sql -q -c "select amqp.publish('amq.direct', 'k', 'm:port_reset')" >/dev/null
wait_queue q 5 >/dev/null
eq "exactly the expected messages arrived" "$(payloads q)" "m:as_app m:host_back m:right_password m:back_to_file m:port_reset"

# ---------------------------------------------------------------------------
section "bulk: 3 sessions x 20000 messages, each session ends right after its commit"
s0=$(counter messages_sent)
for i in 1 2 3; do
    sql -q -c "begin" -c "select count(*) from (select amqp.publish('amq.direct', 'k', 'bulk ' || i) from generate_series(1, 20000) i) x" -c "commit" >/dev/null
done
eq "all of them arrive" "$(wait_queue q 60000 30)" 60000
eq "and are counted as sent" "$(( $(counter messages_sent) - s0 ))" 60000
purge q

# ---------------------------------------------------------------------------
section "broker frozen (docker pause)"
session_open
s "set amqp.retry_pause = '2s';"
s "select amqp.publish('amq.direct', 'k', 'm:before_freeze');"
f0=$(counter failures)
docker pause "$MQ" >/dev/null
s "begin;
   select count(*) from (select amqp.publish('amq.direct', 'k', repeat('x', 1000000)) from generate_series(1, 60)) x;
   commit;"
has "a 60 MB transaction is given up on with a WARNING" "$S_OUT" "60 message(s) dropped"
lt "its commit is not held longer than amqp.send_timeout allows, ms" "$S_MS" 3000
s "select amqp.publish('amq.direct', 'k', 'm:XX_in_pause');"
eq "inside the pause publish says nothing" "$S_OUT" t
lt "and the commit is not delayed, ms" "$S_MS" 300
s "select pg_sleep(2.2);"
s "select amqp.publish('amq.direct', 'k', 'm:XX_still_frozen');"
has "after the pause one attempt is made and fails" "$S_OUT" "login failed: request timed out"
lt "it takes about amqp.connect_timeout, ms" "$S_MS" 2500
ge "the failures are counted" "$(( $(counter failures) - f0 ))" 2
docker unpause "$MQ" >/dev/null
s "select pg_sleep(2.2);"
s "select amqp.publish('amq.direct', 'k', 'm:after_unfreeze');"
hasnt "once the broker is back, sending resumes by itself" "$S_OUT" "WARNING"
has "the message sent after it arrives" "$(sleep 1; payloads q)" "m:after_unfreeze"
purge q

# ---------------------------------------------------------------------------
section "broker stopped and started again"
docker stop -t 10 "$MQ" >/dev/null
s "select amqp.publish('amq.direct', 'k', 'm:XX_stopped');"
has "a stopped broker is reported" "$S_OUT" "connect failed"
lt "without waiting, ms" "$S_MS" 1000
docker start "$MQ" >/dev/null; wait_broker
s "select pg_sleep(2.2);"
s "select amqp.publish('amq.direct', 'k', 'm:after_restart', 2);"
hasnt "after the restart sending resumes" "$S_OUT" "WARNING"
eq "the message arrives" "$(wait_queue q 1)" 1
purge q

# ---------------------------------------------------------------------------
section "broker blocks publishers (memory alarm)"
s "select amqp.publish('amq.direct', 'k', 'm:before_alarm');"
mq rabbitmqctl -q set_vm_memory_high_watermark absolute 1MB
s "select amqp.publish('amq.direct', 'k', 'm:first_under_alarm');"
s "select pg_sleep(1);"
s "select amqp.publish('amq.direct', 'k', 'm:XX_blocked');"
has "the block is noticed and reported" "$S_OUT" "broker blocks publishers"
lt "the commit is not delayed, ms" "$S_MS" 300
mq rabbitmqctl -q set_vm_memory_high_watermark 0.6
s "select pg_sleep(2.2);"
s "select amqp.publish('amq.direct', 'k', 'm:after_alarm');"
hasnt "after the alarm sending resumes" "$S_OUT" "WARNING"
wait_queue q 3 >/dev/null
eq "the blocked message did not arrive, the others did" "$(payloads q)" "m:before_alarm m:first_under_alarm m:after_alarm"
session_close

# ---------------------------------------------------------------------------
section "update from 0.4.2"
sql -q -c "drop extension amqp" -c "create extension amqp version '0.4.2'"
eq "0.4.2 has the table" "$(sql -c "select count(*) from pg_class where relname = 'broker' and relnamespace = 'amqp'::regnamespace")" 1
sql -q -c "alter extension amqp update"
eq "updated to the current version" "$(sql -c "select extversion from pg_extension where extname = 'amqp'")" \
   "$(grep default_version "$ROOT/amqp.control" | cut -d"'" -f2)"
eq "the table is gone" "$(sql -c "select count(*) from pg_class where relnamespace = 'amqp'::regnamespace")" 0
eq "all functions are VOLATILE and none takes a broker id" \
   "$(sql -c "select string_agg(proname || '/' || pronargs || provolatile::text, ' ' order by proname) from pg_proc where pronamespace = 'amqp'::regnamespace")" \
   "autonomous_publish/7v disconnect/0v exchange_declare/5v publish/7v stats/0v"
sql -q -c "select amqp.publish('amq.direct', 'k', 'm:after_update')" >/dev/null
eq "and it publishes" "$(wait_queue q 1)" 1

# ---------------------------------------------------------------------------
section "the server"
no_crash

[ -n "$KEEP" ] || env_down
finish
