#!/usr/bin/env bash
# Нагрузочная проверка: много сессий одновременно пишут в таблицу с триггером, который
# публикует строку. Брокер - с лимитами кластера (1 CPU, 1 ГБ).
#
#   bash test/load.sh                    50 сессий, как max_connections в кластере
#   CLIENTS=20 TX=500 SECS=15 bash test/load.sh
#   KEEP=1 ...                           оставить контейнеры
#
# Что проверяется: все закоммиченные строки доходят до очереди; соединений с брокером не
# больше, чем сессий; перезапуск и зависание брокера под нагрузкой не роняют сервер и не
# обрывают транзакции; память серверного процесса не растёт. Что печатается для сведения:
# сколько транзакций в секунду с триггером и без, при живом и при зависшем брокере.
# Занимает около трёх минут.
. "$(dirname "$0")/lib.sh"

CLIENTS=${CLIENTS:-50}
TX=${TX:-2000}        # транзакций на сессию в замерах с точным счётом
SECS=${SECS:-30}      # длительность замеров с перезапуском и зависанием брокера

echo "building and starting the stand..."
env_up "max_connections = $((CLIENTS + 10))"
declare_queue load load
sql -q <<'SQL'
create table plain (id bigserial primary key, v text);
create table published (id bigserial primary key, v text);
create function published_notify() returns trigger language plpgsql as $$
begin
    perform amqp.publish('amq.direct', 'load', row_to_json(new)::text);
    return null;
end $$;
create trigger published_notify after insert on published for each row execute function published_notify();
SQL
docker exec "$PG" bash -c "echo \"insert into plain (v) values ('x');\" > /plain.sql; echo \"insert into published (v) values ('x');\" > /published.sql; chmod 644 /*.sql"

# pgb аргументы... - pgbench всеми сессиями; печатает его итог, предупреждения - в /tmp/pgb.err
pgb() { docker exec -u postgres "$PG" bash -c "\$(pg_config --bindir)/pgbench -n -c $CLIENTS -j 4 $* postgres 2>/tmp/pgb.err"; }
tps()      { echo "$1" | awk '/^tps/ {print int($3)}'; }
done_tx()  { echo "$1" | awk -F': ' '/number of transactions actually processed/ {split($2, a, "/"); print a[1]}'; }
failed_tx(){ echo "$1" | awk -F': ' '/number of failed transactions/ {split($2, a, " "); print a[1]}'; }
aborted()  { docker exec "$PG" grep -c "aborted" /tmp/pgb.err; }
counter()  { sql -c "select $1 from amqp.stats()"; }
connections() { mq rabbitmqctl -q list_connections user | grep -c pguser; }

# ---------------------------------------------------------------------------
section "$CLIENTS sessions x $TX inserts, broker up"
out=$(pgb -t "$TX" -f /plain.sql);     tps_plain=$(tps "$out")
s0=$(counter messages_sent)
( sleep 2; connections > /tmp/pg-amqp-load-conns ) &
out=$(pgb -t "$TX" -f /published.sql); tps_pub=$(tps "$out"); wait
eq "every transaction committed" "$(done_tx "$out")" "$((CLIENTS * TX))"
eq "every row reached the queue" "$(wait_queue load $((CLIENTS * TX)) 60)" "$((CLIENTS * TX))"
eq "and was counted as sent" "$(( $(counter messages_sent) - s0 ))" "$((CLIENTS * TX))"
eq "one broker connection per session" "$(cat /tmp/pg-amqp-load-conns)" "$CLIENTS"
eq "connections are closed when the sessions end" "$(sleep 1; connections)" 0
purge load

# ---------------------------------------------------------------------------
section "memory of one backend over 3000 transactions x 100 messages"
session_open
s "select pg_backend_pid();"; pid=$S_OUT
rss() { docker exec "$PG" awk '/VmRSS/ {print $2}' "/proc/$pid/status"; }
loop="do \$\$ begin for i in 1..1000 loop perform amqp.publish('amq.direct', 'nowhere', repeat('x', 200)) from generate_series(1, 100); commit; end loop; end \$\$;"
s "$loop"; r1=$(rss)
s "$loop"; s "$loop"; r2=$(rss)
lt "resident memory does not grow after the first 1000 transactions, kB" "$((r2 - r1))" 2048
session_close

# ---------------------------------------------------------------------------
section "broker restarted under load ($SECS s)"
f0=$(counter failures); d0=$(counter messages_dropped)
( sleep 8; docker restart -t 10 "$MQ" >/dev/null ) &
out=$(pgb -T "$SECS" -f /published.sql); tps_restart=$(tps "$out"); wait
eq "no session was aborted" "$(aborted)" 0
eq "no transaction failed" "$(failed_tx "$out")" 0
ge "the failure was noticed by the sessions" "$(( $(counter failures) - f0 ))" 1
dropped_restart=$(( $(counter messages_dropped) - d0 )); tx_restart=$(done_tx "$out")
wait_broker; sleep 6; purge load
s0=$(counter messages_sent)
( sleep 2; connections > /tmp/pg-amqp-load-conns ) &
out=$(pgb -t "$TX" -f /published.sql); wait
eq "afterwards every row reaches the queue again" "$(wait_queue load $((CLIENTS * TX)) 60)" "$((CLIENTS * TX))"
eq "with one connection per session, no leftovers" "$(cat /tmp/pg-amqp-load-conns)" "$CLIENTS"
purge load

# ---------------------------------------------------------------------------
section "broker frozen under load ($SECS s)"
d0=$(counter messages_dropped)
docker pause "$MQ" >/dev/null
out=$(pgb -T "$SECS" -f /published.sql); tps_frozen=$(tps "$out")
docker unpause "$MQ" >/dev/null
eq "no session was aborted" "$(aborted)" 0
eq "no transaction failed" "$(failed_tx "$out")" 0
ge "writes keep at least 40% of their speed" "$tps_frozen" "$((tps_pub * 40 / 100))"
dropped_frozen=$(( $(counter messages_dropped) - d0 )); tx_frozen=$(done_tx "$out")

section "the server"
no_crash

cat <<REPORT

transactions per second, $CLIENTS sessions (single-row insert, fsync on)
  no trigger                      $tps_plain
  trigger, broker up              $tps_pub
  trigger, broker restarted       $tps_restart   ($dropped_restart of $tx_restart messages dropped)
  trigger, broker frozen          $tps_frozen   ($dropped_frozen of $tx_frozen messages dropped)
REPORT
rm -f /tmp/pg-amqp-load-conns
[ -n "$KEEP" ] || env_down
finish
