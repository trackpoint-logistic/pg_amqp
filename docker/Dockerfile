# syntax=docker/dockerfile:1

# =============================================================================
# Образ расширения amqp (pg_amqp) для PostgreSQL в Kubernetes (CloudNativePG).
#
# Устроен так же, как образ pg_jwt (../pg-jwt/docker/Dockerfile): это НЕ образ
# PostgreSQL, в нём только файлы расширения:
#   /lib/pg_amqp.so
#   /share/extension/amqp.control
#   /share/extension/amqp--<версия>.sql (и скрипты обновления)
#
#   docker build -f docker/Dockerfile -t pg-amqp .
# Сборка запускается из корня репозитория.
# =============================================================================

# Сборка идёт в том же образе, в котором библиотека будет работать: образ
# PostgreSQL кластера (services/postgres/cluster.yaml в репозитории
# infrastructure) - PostgreSQL 18.6, Debian 11. Дайджест тот же, что у pg_jwt;
# менять их нужно вместе. Версия PostgreSQL (18) указана здесь и в PG_MAJOR.
FROM ghcr.io/cloudnative-pg/postgresql:18@sha256:899d3ed526b659d77935dde0e6bf2d69dbbf17d3d8c6486ca8cfd04bd3c18533 AS build

ARG PG_MAJOR=18

USER root

# Хранилища пакетов из образа не работают (Debian 11 снят с поддержки), поэтому
# они заменяются на архивные; подробности - в Dockerfile pg_jwt.
RUN sed -i -E -e 's|^deb http://deb\.debian\.org|# &|' \
              -e 's|^# (deb http://snapshot\.debian\.org)|\1|' /etc/apt/sources.list \
 && grep -q '^deb http://snapshot\.debian\.org' /etc/apt/sources.list \
 && echo 'deb http://apt-archive.postgresql.org/pub/repos/apt bullseye-pgdg-archive main' \
        > /etc/apt/sources.list.d/pgdg.list \
 && apt-get -o Acquire::Check-Valid-Until=false update \
 && apt-get install -y --no-install-recommends \
        build-essential \
        "postgresql-server-dev-${PG_MAJOR}=$(dpkg-query -W -f='${Version}' "postgresql-${PG_MAJOR}")" \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /ext
COPY Makefile amqp.control ./
COPY src/ src/
COPY sql/ sql/
COPY updates/ updates/
COPY doc/ doc/

# with_llvm=no: не собирать код для JIT (нужен clang, которого в образе нет).
# DESTDIR=/out: файлы ставятся в отдельный каталог, откуда их берёт вторая стадия.
RUN make with_llvm=no \
 && make with_llvm=no install DESTDIR=/out \
 && mkdir -p /image/lib /image/share/extension \
 && cp "/out$(pg_config --pkglibdir)/pg_amqp.so" /image/lib/ \
 && cp "/out$(pg_config --sharedir)/extension/"amqp* /image/share/extension/ \
 # Проверка: все библиотеки, от которых зависит pg_amqp.so, в образе сервера есть.
 && ! ldd /image/lib/pg_amqp.so | grep 'not found'

FROM scratch
COPY --from=build /image/ /
