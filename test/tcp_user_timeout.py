#!/usr/bin/env python3
"""Проверка ядра: обрывает ли TCP_USER_TIMEOUT запись в соединение, из которого не читают.

На этом держится срок amqp.send_timeout для сообщения, которое уже начали писать: если
брокер жив, но перестал читать (завис, защита по памяти), ядро должно само оборвать
соединение, иначе коммит ждал бы без срока. Проверка не зависит от PostgreSQL и RabbitMQ:
слушающий сокет принимает соединение и ничего не читает, клиент пишет, пока буферы не
заполнятся, и ждёт.

Запуск там, где работает PostgreSQL (нужен только python3):

    python3 tcp_user_timeout.py
    kubectl run tcp-check --rm -i --restart=Never --image=python:3-alpine -- \
        python3 - < test/tcp_user_timeout.py

Код возврата 0 и строка PASS - ядро обрывает соединение в срок.
"""
import select, socket, sys, time

TIMEOUT_MS = 1000
TCP_USER_TIMEOUT = getattr(socket, "TCP_USER_TIMEOUT", 18)

srv = socket.socket()
srv.bind(("127.0.0.1", 0))
srv.listen(1)
cli = socket.socket()
cli.connect(srv.getsockname())
peer, _ = srv.accept()          # принято, но читать из него никто не будет
cli.setblocking(False)
cli.setsockopt(socket.IPPROTO_TCP, TCP_USER_TIMEOUT, TIMEOUT_MS)

sent = 0
chunk = b"x" * 65536
start = None
while True:
    try:
        sent += cli.send(chunk)
        start = None
    except BlockingIOError:
        if start is None:
            start = time.monotonic()        # буферы полны: отсюда считаем срок
        r = select.select([], [cli], [cli], 10)
        if not r[1] and not r[2]:
            print("FAIL: 10 s with full buffers and the connection is still open "
                  "(sent %d bytes)" % sent)
            sys.exit(1)
    except OSError as e:
        took = time.monotonic() - start
        print("%s: write failed with '%s' %.2f s after the buffers filled up "
              "(TCP_USER_TIMEOUT = %d ms, %d bytes sent)"
              % ("PASS" if took < 5 else "FAIL", e.strerror, took, TIMEOUT_MS, sent))
        sys.exit(0 if took < 5 else 1)
