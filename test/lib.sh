# Общая часть стенда: два контейнера и вспомогательные функции. Подключается из
# check.sh и load.sh (source), сама не запускается.
#
#   pg-amqp-test         PostgreSQL из образа кластера с собранным расширением
#   pg-amqp-test-rabbit  RabbitMQ той же версии, что в кластере, с его лимитами
#
# На машине нет pg_config (NixOS), поэтому всё собирается и работает в Docker.

PG=pg-amqp-test
MQ=pg-amqp-test-rabbit
NET=pg-amqp-test-net
IMG=pg-amqp-test-build
MQ_IMAGE=${MQ_IMAGE:-rabbitmq:4.4-management}
# лимиты брокера в кластере: services/rabbitmq/rabbitmqcluster.yaml (infrastructure)
MQ_CPUS=${MQ_CPUS:-1}
MQ_MEM=${MQ_MEM:-1g}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

mq()   { docker exec -u rabbitmq "$MQ" "$@"; }
# psql от суперпользователя, одна команда или файл со стандартного ввода
sql()  { docker exec -i -u postgres "$PG" psql -X -At -v ON_ERROR_STOP=1 "$@"; }

wait_broker() {
    local i
    for i in $(seq 1 90); do
        mq rabbitmq-diagnostics -q check_port_listener 5672 >/dev/null 2>&1 \
            && mq rabbitmqctl -q await_startup >/dev/null 2>&1 && return 0
        sleep 1
    done
    echo "broker did not start" >&2; return 1
}

# env_up [строки для postgresql.conf] - собрать расширение и поднять оба контейнера с нуля
env_up() {
    docker build -q --target build -f "$ROOT/docker/Dockerfile" -t "$IMG" "$ROOT" >/dev/null
    docker rm -f -v "$PG" "$MQ" >/dev/null 2>&1
    docker network create "$NET" >/dev/null 2>&1
    docker run -d --name "$MQ" --network "$NET" --cpus "$MQ_CPUS" --memory "$MQ_MEM" "$MQ_IMAGE" >/dev/null
    docker run -d --name "$PG" --network "$NET" --user root --entrypoint sleep "$IMG" infinity >/dev/null
    docker cp "$ROOT/test/fixtures/amqp--0.4.2.sql" "$PG:/tmp/amqp--0.4.2.sql" >/dev/null
    docker exec -i "$PG" bash -s -- "$1" <<'SH'
set -e
cp -a /out/. /
cp /tmp/amqp--0.4.2.sql "$(pg_config --sharedir)/extension/"
install -d -o postgres /pgdata
printf 's3cret\n' > /pw; chown postgres /pw; chmod 400 /pw
su postgres -c "$(pg_config --bindir)/initdb -D /pgdata" >/dev/null 2>&1
cat >> /pgdata/postgresql.conf <<CONF
shared_preload_libraries = 'pg_amqp'
max_prepared_transactions = 5
amqp.host = 'pg-amqp-test-rabbit'
amqp.username = 'pguser'
amqp.password_file = '/pw'
$1
CONF
su postgres -c "$(pg_config --bindir)/pg_ctl -D /pgdata -l /pgdata/log -w start" >/dev/null
SH
    sql -q -c "create extension amqp" -c "create role app login" -c "grant usage on schema amqp to app"
    # до первого вызова от rabbitmq: вызов от root создал бы cookie-файл, который брокер не прочтёт
    wait_broker
    mq rabbitmqctl -q add_user pguser s3cret
    mq rabbitmqctl -q set_permissions pguser '.*' '.*' '.*'
    declare_queue q k
}

env_down() {
    docker rm -f -v "$PG" "$MQ" >/dev/null 2>&1
    docker network rm "$NET" >/dev/null 2>&1
}

# declare_queue имя ключ - постоянная очередь, привязанная к amq.direct
declare_queue() {
    mq rabbitmqadmin declare queue --name "$1" --durable true >/dev/null
    mq rabbitmqadmin declare binding --source amq.direct --destination "$1" \
        --destination-type queue --routing-key "$2" >/dev/null
}
queue_len() { mq rabbitmqctl -q list_queues name messages | awk -v q="$1" '$1==q {print $2}'; }
purge()     { mq rabbitmqadmin purge queue --name "$1" >/dev/null 2>&1; }
# wait_queue очередь число [секунд] - ждать, пока в очереди станет столько сообщений
wait_queue() {
    local i n
    for i in $(seq 1 $(( ${3:-10} * 5 ))); do
        n=$(queue_len "$1"); [ "$n" = "$2" ] && break; sleep 0.2
    done
    echo "$n"
}
# Тела сообщений в тестах - слова вида m:имя. payloads забирает до 1000 сообщений и
# печатает эти слова через пробел, в порядке очереди.
payloads()  { mq rabbitmqadmin get messages --queue "$1" --count 1000 2>/dev/null | grep -oE 'm:[A-Za-z0-9_]+' | tr '\n' ' ' | sed 's/ $//'; }

# --- одна долгая сессия psql: состояние соединения с брокером живёт в серверном процессе ---
# session_open [роль базы]; s 'запрос' выполняет его в этой сессии; вывод - в S_OUT, длительность в мс - в S_MS.
session_open() {
    S_DIR=$(mktemp -d); mkfifo "$S_DIR/in"; : > "$S_DIR/out"
    docker exec -i -u postgres "$PG" psql -X -At -v VERBOSITY=terse -d postgres -U "${1:-postgres}" \
        < "$S_DIR/in" > "$S_DIR/out" 2>&1 &
    S_PID=$!; exec 3> "$S_DIR/in"; S_N=0; S_POS=0
}
s() {
    local t0
    S_N=$((S_N + 1)); t0=$(date +%s%N)
    printf '%s\n\\echo ::done%s\n' "$1" "$S_N" >&3
    while ! grep -q "^::done$S_N\$" "$S_DIR/out"; do
        kill -0 "$S_PID" 2>/dev/null || break
        sleep 0.02
    done
    S_MS=$(( ($(date +%s%N) - t0) / 1000000 ))
    S_OUT=$(tail -c +$((S_POS + 1)) "$S_DIR/out" | grep -v '^::done')
    S_POS=$(stat -c %s "$S_DIR/out")
}
session_close() { printf '\\q\n' >&3; exec 3>&-; wait "$S_PID" 2>/dev/null; rm -rf "$S_DIR"; }

# --- проверки ---
PASSED=0; FAILED=0
ok()   { PASSED=$((PASSED + 1)); echo "  ok    $1"; }
bad()  { FAILED=$((FAILED + 1)); echo "  FAIL  $1"; [ -n "$2" ] && echo "        $2"; }
eq()   { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1" "got: [$2] expected: [$3]"; fi; }
has()  { case "$2" in *"$3"*) ok "$1";; *) bad "$1" "no [$3] in: [$2]";; esac; }
hasnt(){ case "$2" in *"$3"*) bad "$1" "unexpected [$3] in: [$2]";; *) ok "$1";; esac; }
lt()   { if [ "$2" -lt "$3" ]; then ok "$1 ($2 < $3)"; else bad "$1" "$2 is not < $3"; fi; }
ge()   { if [ "$2" -ge "$3" ]; then ok "$1 ($2 >= $3)"; else bad "$1" "$2 is not >= $3"; fi; }
section() { echo; echo "== $1"; }
# Сервер ни разу не упал: в журнале нет процессов, убитых сигналом.
no_crash() { eq "PostgreSQL never crashed" "$(docker exec "$PG" grep -cE 'terminated by signal|PANIC|TRAP:' /pgdata/log)" 0; }
finish() {
    echo; echo "passed: $PASSED, failed: $FAILED"
    [ "$FAILED" -eq 0 ]
}
