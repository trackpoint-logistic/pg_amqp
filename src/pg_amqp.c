/*
 * Copyright (c) 2009, OmniTI Computer Consulting, Inc.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are
 * met:
 *
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above
 *       copyright notice, this list of conditions and the following
 *       disclaimer in the documentation and/or other materials provided
 *       with the distribution.
 *     * Neither the name OmniTI Computer Consulting, Inc. nor the names
 *       of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written
 *       permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 * OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 * LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 * Author: Theo Schlossnagle
 *
 */

/*
 * How this works
 *
 * amqp.publish() does not touch the network. It copies the message into a
 * buffer that lives until the end of the PostgreSQL transaction. Rolling back
 * the transaction throws the buffer away, rolling back to a savepoint throws
 * away the messages published since that savepoint.
 *
 * The buffer is written to the broker in the commit callback, after the commit
 * is durable. Nothing is awaited from the broker there: no AMQP transactions,
 * no publisher confirms. A message that cannot be written in time is lost, and
 * the broker is then left alone for amqp.retry_pause, so that a broker that is
 * down or hung costs a backend one short attempt per pause and not one per
 * transaction.
 *
 * No error may be raised in the commit callback (the transaction is already
 * committed), so everything there reports with WARNING/LOG and nothing there
 * reads the database. The broker is described by settings (amqp.host and the
 * rest), not by a table; there is one broker.
 */

#include "postgres.h"

#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "portability/instr_time.h"
#include "port/atomics.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#include <rabbitmq-c/amqp.h>
#include <rabbitmq-c/tcp_socket.h>

#ifdef PG_MODULE_MAGIC
PG_MODULE_MAGIC;
#endif
void _PG_init(void);
Datum pg_amqp_exchange_declare(PG_FUNCTION_ARGS);
Datum pg_amqp_publish(PG_FUNCTION_ARGS);
Datum pg_amqp_autonomous_publish(PG_FUNCTION_ARGS);
Datum pg_amqp_disconnect(PG_FUNCTION_ARGS);
Datum pg_amqp_stats(PG_FUNCTION_ARGS);

/* The one channel everything is sent on. */
#define AMQP_CHANNEL 1

/*
 * Header that carries the commit LSN of the transaction that published the
 * message: the end of its commit record, as a signed 64-bit integer (in SQL:
 * '0/0'::pg_lsn + value). Commits are written to the WAL in this order, so a
 * receiver can put messages of different sessions back in commit order.
 */
#define AMQP_LSN_HEADER "x-pg-commit-lsn"

/* Settings (amqp.*): the broker. */
static char *amqp_host = NULL;
static int amqp_port = 5672;
static char *amqp_vhost = NULL;
static char *amqp_username = NULL;
static char *amqp_password = NULL;
static char *amqp_password_file = NULL;
/* Settings (amqp.*): limits, all but the last in milliseconds. */
static int amqp_connect_timeout = 1000;
static int amqp_send_timeout = 1000;
static int amqp_retry_pause = 5000;
static int amqp_buffer_limit = 65536; /* kB */

/* A broker setting was changed: the connection, if any, is to the old broker. */
static bool config_changed = false;
/* "amqp.host is not set" was already reported in this backend. */
static bool nohost_warned = false;

/* The broker and this backend's connection to it. */
struct brokerstate {
  amqp_connection_state_t conn;
  /* after a failure the broker is not tried again until the pause is over */
  bool paused;
  instr_time paused_at;
  bool blocked;           /* broker sent connection.blocked (resource alarm) */
  uint64 pause_dropped;   /* messages dropped without a WARNING of their own */
  char reason[300];       /* why the last attempt failed */
  bool failed;            /* the attempt that is running has failed */
};

static struct brokerstate the_broker;

/*
 * Counters for the whole server, in shared memory, read with amqp.stats().
 * They exist only if the library is in shared_preload_libraries; without it
 * "stats" stays NULL and nothing is counted. Zeroed when the server restarts.
 */
struct amqp_stats {
  pg_atomic_uint64 sent;         /* messages written to the broker */
  pg_atomic_uint64 dropped;      /* messages given up on, for any reason */
  pg_atomic_uint64 failures;     /* failed attempts (each starts a pause) */
  pg_atomic_uint64 last_failure; /* TimestampTz of the latest one, 0: none */
};

static struct amqp_stats *stats = NULL;
static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

static void
local_amqp_count_sent(uint64 n) {
  if(stats && n) pg_atomic_fetch_add_u64(&stats->sent, n);
}

static void
local_amqp_count_dropped(uint64 n) {
  if(stats && n) pg_atomic_fetch_add_u64(&stats->dropped, n);
}

static void
local_amqp_count_failure(void) {
  if(stats) {
    pg_atomic_fetch_add_u64(&stats->failures, 1);
    pg_atomic_write_u64(&stats->last_failure, (uint64) GetCurrentTimestamp());
  }
}

/* A message waiting for the end of the transaction. */
struct pending {
  SubTransactionId subid;
  amqp_bytes_t exchange;
  amqp_bytes_t routing_key;
  amqp_bytes_t body;
  amqp_basic_properties_t *props; /* NULL: none */
  Size size;
};

static MemoryContext msgcxt = NULL; /* reset at the end of every transaction */
static struct pending *msgs = NULL;
static int nmsgs = 0;
static int maxmsgs = 0;
static Size msgbytes = 0;
static bool limit_warned = false;
/* XactLastCommitEnd as it was just before the commit that is running. */
static XLogRecPtr lsn_before_commit = InvalidXLogRecPtr;

/* ---------------------------------------------------------------- helpers */

static struct timeval
local_amqp_timeval(int ms) {
  struct timeval tv;
  tv.tv_sec = ms / 1000;
  tv.tv_usec = (ms % 1000) * 1000;
  return tv;
}

/* Milliseconds since "since". */
static double
local_amqp_elapsed_ms(instr_time since) {
  instr_time now;
  INSTR_TIME_SET_CURRENT(now);
  INSTR_TIME_SUBTRACT(now, since);
  return INSTR_TIME_GET_MILLISEC(now);
}

/* Text for a reply that is not AMQP_RESPONSE_NORMAL. */
static void
local_amqp_reply_text(amqp_rpc_reply_t reply, char *buf, size_t len) {
  switch(reply.reply_type) {
    case AMQP_RESPONSE_LIBRARY_EXCEPTION:
      snprintf(buf, len, "%s", amqp_error_string2(reply.library_error));
      break;
    case AMQP_RESPONSE_SERVER_EXCEPTION:
      if(reply.reply.id == AMQP_CONNECTION_CLOSE_METHOD) {
        amqp_connection_close_t *m = reply.reply.decoded;
        snprintf(buf, len, "broker closed the connection: %d %.*s",
                 m->reply_code, (int)m->reply_text.len, (char *)m->reply_text.bytes);
      } else if(reply.reply.id == AMQP_CHANNEL_CLOSE_METHOD) {
        amqp_channel_close_t *m = reply.reply.decoded;
        snprintf(buf, len, "broker closed the channel: %d %.*s",
                 m->reply_code, (int)m->reply_text.len, (char *)m->reply_text.bytes);
      } else {
        snprintf(buf, len, "broker replied with method 0x%08X", reply.reply.id);
      }
      break;
    default:
      snprintf(buf, len, "no reply");
      break;
  }
}

static void local_amqp_drop(struct brokerstate *bs, bool polite);

/*
 * The backend is exiting. Say goodbye to the broker instead of just closing
 * the socket: the broker answers connection.close only after it has handled
 * everything sent before it, while messages still on their way through a
 * connection that simply drops are thrown away.
 */
static void
amqp_on_exit(int code, Datum arg) {
  local_amqp_drop(&the_broker, true);
}

/*
 * Called by every SQL function. Returns false, after one WARNING per backend,
 * if no broker is configured.
 */
static bool
local_amqp_configured(void) {
  static bool exit_registered = false;
  /*
   * Registered here and not in _PG_init: with shared_preload_libraries
   * _PG_init runs in the postmaster, and a backend starts with an empty list
   * of exit callbacks.
   */
  if(!exit_registered) {
    on_proc_exit(amqp_on_exit, 0);
    exit_registered = true;
  }
  if(amqp_host && amqp_host[0]) return true;
  if(!nohost_warned) {
    elog(WARNING, "amqp: amqp.host is not set, messages are dropped");
    nohost_warned = true;
  }
  local_amqp_count_dropped(1);
  return false;
}

/* ------------------------------------------------------------- connection */

/*
 * Close the connection. With "polite" the broker is told first
 * (connection.close and its reply, at most amqp.connect_timeout).
 */
static void
local_amqp_drop(struct brokerstate *bs, bool polite) {
  if(bs->conn) {
    if(polite) amqp_connection_close(bs->conn, AMQP_REPLY_SUCCESS);
    amqp_destroy_connection(bs->conn); /* closes the socket too */
    bs->conn = NULL;
  }
  bs->blocked = false;
}

/* Start the pause: the broker is not tried again for amqp.retry_pause. */
static void
local_amqp_pause(struct brokerstate *bs) {
  bs->paused = true;
  INSTR_TIME_SET_CURRENT(bs->paused_at);
  local_amqp_count_failure();
}

/* Record a failure (the reason is already in bs->reason). */
static void
local_amqp_fail(struct brokerstate *bs) {
  local_amqp_drop(bs, false);
  local_amqp_pause(bs);
  bs->failed = true;
}

static bool
local_amqp_is_paused(struct brokerstate *bs) {
  if(bs->paused && local_amqp_elapsed_ms(bs->paused_at) >= amqp_retry_pause)
    bs->paused = false;
  return bs->paused;
}

/*
 * The password: the first line of amqp.password_file if that is set, otherwise
 * amqp.password. Returns false with "reason" set if the file cannot be read.
 * Plain system calls: this runs in the commit callback.
 */
static bool
local_amqp_password(char *buf, size_t len, char *reason, size_t reasonlen) {
  int fd;
  ssize_t n;
  if(!amqp_password_file || !amqp_password_file[0]) {
    snprintf(buf, len, "%s", amqp_password ? amqp_password : "");
    return true;
  }
  fd = open(amqp_password_file, O_RDONLY | O_CLOEXEC);
  if(fd < 0) {
    snprintf(reason, reasonlen, "cannot open amqp.password_file \"%s\": %s",
             amqp_password_file, strerror(errno));
    return false;
  }
  n = read(fd, buf, len - 1);
  if(n < 0) {
    snprintf(reason, reasonlen, "cannot read amqp.password_file \"%s\": %s",
             amqp_password_file, strerror(errno));
    close(fd);
    return false;
  }
  close(fd);
  buf[n] = '\0';
  buf[strcspn(buf, "\r\n")] = '\0';
  return true;
}

/*
 * Connect to the broker named by the settings. Each step (TCP connect, login,
 * channel.open) waits at most amqp.connect_timeout. On failure bs->reason says
 * why. Does not use the database.
 */
static bool
local_amqp_connect(struct brokerstate *bs) {
  struct timeval tv = local_amqp_timeval(amqp_connect_timeout);
  amqp_socket_t *sock;
  amqp_rpc_reply_t reply;
  amqp_table_entry_t capability, property;
  amqp_table_t properties;
  char password[512];
  char text[200];
  int rc;

  if(!local_amqp_password(password, sizeof(password), bs->reason, sizeof(bs->reason)))
    return false;

  bs->conn = amqp_new_connection();
  if(!bs->conn) {
    snprintf(bs->reason, sizeof(bs->reason), "out of memory");
    return false;
  }
  /* the socket belongs to the connection and is freed with it */
  sock = amqp_tcp_socket_new(bs->conn);
  if(!sock) {
    snprintf(bs->reason, sizeof(bs->reason), "out of memory");
    local_amqp_drop(bs, false);
    return false;
  }
  rc = amqp_socket_open_noblock(sock, amqp_host, amqp_port, &tv);
  if(rc != AMQP_STATUS_OK) {
    snprintf(bs->reason, sizeof(bs->reason), "%s:%d: connect failed: %s",
             amqp_host, amqp_port, amqp_error_string2(rc));
    local_amqp_drop(bs, false);
    return false;
  }
  amqp_set_handshake_timeout(bs->conn, &tv);
  amqp_set_rpc_timeout(bs->conn, &tv);
  /*
   * Ask to be told when the broker stops taking messages (memory or disk
   * alarm); the library does not ask for this itself. Without it the
   * messages would pile up in the socket and arrive when the alarm clears.
   */
  capability.key = amqp_cstring_bytes("connection.blocked");
  capability.value.kind = AMQP_FIELD_KIND_BOOLEAN;
  capability.value.value.boolean = 1;
  property.key = amqp_cstring_bytes("capabilities");
  property.value.kind = AMQP_FIELD_KIND_TABLE;
  property.value.value.table.num_entries = 1;
  property.value.value.table.entries = &capability;
  properties.num_entries = 1;
  properties.entries = &property;
  reply = amqp_login_with_properties(bs->conn, amqp_vhost, 0, 131072, 0,
                                     &properties, AMQP_SASL_METHOD_PLAIN,
                                     amqp_username, password);
  if(reply.reply_type != AMQP_RESPONSE_NORMAL) {
    local_amqp_reply_text(reply, text, sizeof(text));
    snprintf(bs->reason, sizeof(bs->reason), "%s:%d: login failed: %s",
             amqp_host, amqp_port, text);
    local_amqp_drop(bs, false);
    return false;
  }
  amqp_channel_open(bs->conn, AMQP_CHANNEL);
  reply = amqp_get_rpc_reply(bs->conn);
  if(reply.reply_type != AMQP_RESPONSE_NORMAL) {
    local_amqp_reply_text(reply, text, sizeof(text));
    snprintf(bs->reason, sizeof(bs->reason), "%s:%d: channel open failed: %s",
             amqp_host, amqp_port, text);
    local_amqp_drop(bs, false);
    return false;
  }
  if(bs->pause_dropped > 0) {
    elog(LOG, "amqp: connected again, " UINT64_FORMAT " message(s) were dropped while the broker was unavailable",
         bs->pause_dropped);
    bs->pause_dropped = 0;
  }
  return true;
}

/*
 * Read what the broker has sent us, without waiting. Nothing is expected, so
 * anything that arrives is news: the broker closed the channel (for example a
 * message went to an exchange that does not exist) or the connection, the
 * connection broke, or the broker blocked or unblocked publishers.
 * Returns false, with bs->reason set, if the connection can no longer be used.
 */
static bool
local_amqp_drain(struct brokerstate *bs) {
  int i;
  for(i = 0; i < 1000; i++) {
    amqp_frame_t frame;
    struct timeval zero = { 0, 0 };
    int rc;

    if(!amqp_frames_enqueued(bs->conn) && !amqp_data_in_buffer(bs->conn)) {
      struct pollfd p;
      p.fd = amqp_get_sockfd(bs->conn);
      p.events = POLLIN;
      p.revents = 0;
      rc = poll(&p, 1, 0);
      if(rc == 0) return true;
      if(rc < 0) {
        if(errno == EINTR) continue;
        snprintf(bs->reason, sizeof(bs->reason), "poll failed: %s", strerror(errno));
        return false;
      }
    }
    rc = amqp_simple_wait_frame_noblock(bs->conn, &frame, &zero);
    if(rc == AMQP_STATUS_TIMEOUT) return true;
    if(rc != AMQP_STATUS_OK) {
      snprintf(bs->reason, sizeof(bs->reason), "connection lost: %s", amqp_error_string2(rc));
      return false;
    }
    if(frame.frame_type != AMQP_FRAME_METHOD) continue;
    switch(frame.payload.method.id) {
      case AMQP_CHANNEL_CLOSE_METHOD: {
        amqp_channel_close_t *m = frame.payload.method.decoded;
        snprintf(bs->reason, sizeof(bs->reason), "broker closed the channel: %d %.*s",
                 m->reply_code, (int)m->reply_text.len, (char *)m->reply_text.bytes);
        return false;
      }
      case AMQP_CONNECTION_CLOSE_METHOD: {
        amqp_connection_close_t *m = frame.payload.method.decoded;
        snprintf(bs->reason, sizeof(bs->reason), "broker closed the connection: %d %.*s",
                 m->reply_code, (int)m->reply_text.len, (char *)m->reply_text.bytes);
        return false;
      }
      case AMQP_CONNECTION_BLOCKED_METHOD:
        bs->blocked = true;
        break;
      case AMQP_CONNECTION_UNBLOCKED_METHOD:
        bs->blocked = false;
        break;
      default:
        break;
    }
  }
  return true;
}

/*
 * Make the connection ready for sending: check an existing one, reconnect if
 * it is gone. On failure the pause starts and bs->reason says why.
 */
static bool
local_amqp_ensure_ready(struct brokerstate *bs) {
  bs->failed = false;
  if(bs->conn && !local_amqp_drain(bs)) {
    /*
     * The connection was lost or closed since we last used it; messages sent
     * after that moment are gone. That is worth a line in the log, and the
     * broker itself may be fine, so reconnect right away.
     */
    elog(LOG, "amqp: %s; reconnecting", bs->reason);
    local_amqp_drop(bs, false);
  }
  if(!bs->conn && !local_amqp_connect(bs)) {
    local_amqp_fail(bs);
    return false;
  }
  if(bs->blocked) {
    /* keep the connection: this is where "unblocked" will arrive */
    snprintf(bs->reason, sizeof(bs->reason), "broker blocks publishers (memory or disk alarm)");
    local_amqp_pause(bs);
    bs->failed = true;
    return false;
  }
#ifdef TCP_USER_TIMEOUT
  {
    /*
     * Backstop for a write that is already in progress: if the broker stops
     * taking data, the kernel breaks the connection after this long and the
     * write returns with an error.
     */
    unsigned int ms = amqp_send_timeout;
    setsockopt(amqp_get_sockfd(bs->conn), IPPROTO_TCP, TCP_USER_TIMEOUT, &ms, sizeof(ms));
  }
#endif
  return true;
}

/*
 * Write one message. "start" is when sending began; everything sent since then
 * shares one amqp.send_timeout. A valid "lsn" is added as the header
 * AMQP_LSN_HEADER. Returns false with bs->reason set.
 */
static bool
local_amqp_send(struct brokerstate *bs, struct pending *m, instr_time start, XLogRecPtr lsn) {
  const amqp_basic_properties_t *props = m->props;
  amqp_basic_properties_t with_lsn;
  amqp_table_entry_t header;
  int rc;

  if(lsn != InvalidXLogRecPtr) {
    if(m->props)
      with_lsn = *m->props;
    else
      memset(&with_lsn, 0, sizeof(with_lsn));
    header.key = amqp_cstring_bytes(AMQP_LSN_HEADER);
    header.value.kind = AMQP_FIELD_KIND_I64;
    header.value.value.i64 = (int64_t) lsn;
    with_lsn.headers.num_entries = 1;
    with_lsn.headers.entries = &header;
    with_lsn._flags |= AMQP_BASIC_HEADERS_FLAG;
    props = &with_lsn;
  }
  for(;;) {
    struct pollfd p;
    double left = amqp_send_timeout - local_amqp_elapsed_ms(start);
    p.fd = amqp_get_sockfd(bs->conn);
    p.events = POLLOUT;
    p.revents = 0;
    rc = poll(&p, 1, left > 0 ? (int) left : 0);
    if(rc < 0 && errno == EINTR) continue;
    if(rc < 0) {
      snprintf(bs->reason, sizeof(bs->reason), "poll failed: %s", strerror(errno));
      return false;
    }
    if(rc == 0) {
      snprintf(bs->reason, sizeof(bs->reason), "send timed out after %d ms", amqp_send_timeout);
      return false;
    }
    if(p.revents & (POLLERR | POLLHUP | POLLNVAL)) {
      snprintf(bs->reason, sizeof(bs->reason), "connection lost");
      return false;
    }
    break;
  }
  rc = amqp_basic_publish(bs->conn, AMQP_CHANNEL, m->exchange, m->routing_key,
                          0, 0, props, m->body);
  if(rc != AMQP_STATUS_OK) {
    snprintf(bs->reason, sizeof(bs->reason), "send failed: %s", amqp_error_string2(rc));
    return false;
  }
  return true;
}

/* ----------------------------------------------------- transaction buffer */

static void
local_amqp_reset_buffer(void) {
  if(msgcxt) MemoryContextReset(msgcxt);
  msgs = NULL;
  nmsgs = 0;
  maxmsgs = 0;
  msgbytes = 0;
  limit_warned = false;
}

/*
 * A broker setting was changed since the connection was made: close it, the
 * next attempt goes to the new broker at once.
 */
static void
local_amqp_apply_config(struct brokerstate *bs) {
  if(config_changed) {
    local_amqp_drop(bs, true);
    bs->paused = false;
    config_changed = false;
  }
}

/*
 * Send the messages of the committed transaction, in the order they were
 * published. Must not raise an error.
 */
static void
local_amqp_flush(void) {
  struct brokerstate *bs = &the_broker;
  instr_time start;
  XLogRecPtr lsn;
  int sent = 0;

  /*
   * The end of this transaction's commit record. A transaction that changed
   * nothing has no commit record and leaves XactLastCommitEnd as the previous
   * one set it; such a transaction gets no header.
   */
  lsn = XactLastCommitEnd != lsn_before_commit ? XactLastCommitEnd : InvalidXLogRecPtr;

  local_amqp_apply_config(bs);
  if(local_amqp_is_paused(bs)) {
    /* already reported when the pause began */
    bs->pause_dropped += nmsgs;
    local_amqp_count_dropped(nmsgs);
    return;
  }
  if(local_amqp_ensure_ready(bs)) {
    INSTR_TIME_SET_CURRENT(start);
    for(sent = 0; sent < nmsgs; sent++) {
      if(!local_amqp_send(bs, &msgs[sent], start, lsn)) {
        local_amqp_fail(bs);
        break;
      }
    }
  }
  if(bs->conn) amqp_maybe_release_buffers(bs->conn);
  local_amqp_count_sent(sent);
  local_amqp_count_dropped(nmsgs - sent);
  if(sent < nmsgs)
    elog(WARNING, "amqp: %s; %d message(s) dropped, broker will not be tried for %d ms",
         bs->reason, nmsgs - sent, amqp_retry_pause);
}

static void
amqp_xact_callback(XactEvent event, void *arg) {
  switch(event) {
    case XACT_EVENT_COMMIT:
      if(nmsgs > 0) local_amqp_flush();
      break;
    case XACT_EVENT_PREPARE:
      /* the transaction leaves this backend; its messages cannot follow it */
      if(nmsgs > 0) {
        elog(WARNING, "amqp: %d message(s) dropped, PREPARE TRANSACTION is not supported", nmsgs);
        local_amqp_count_dropped(nmsgs);
      }
      break;
    case XACT_EVENT_ABORT:
    case XACT_EVENT_PARALLEL_COMMIT:
    case XACT_EVENT_PARALLEL_ABORT:
      break;
    case XACT_EVENT_PRE_COMMIT:
      /* the transaction can still fail; only note where the WAL stood */
      lsn_before_commit = XactLastCommitEnd;
      return;
    default:
      /* pre-prepare, pre-commit of a parallel worker */
      return;
  }
  local_amqp_reset_buffer();
}

/*
 * Savepoints. Messages are kept in the order they were published, and a
 * subtransaction's own messages are always the last ones: those of its
 * finished children were either removed (child rolled back) or handed over to
 * it (child committed).
 */
static void
amqp_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
                      SubTransactionId parentSubid, void *arg) {
  int i;
  switch(event) {
    case SUBXACT_EVENT_ABORT_SUB:
      while(nmsgs > 0 && msgs[nmsgs - 1].subid == mySubid) {
        struct pending *m = &msgs[--nmsgs];
        msgbytes -= m->size;
        if(m->exchange.bytes) pfree(m->exchange.bytes);
        if(m->routing_key.bytes) pfree(m->routing_key.bytes);
        if(m->body.bytes) pfree(m->body.bytes);
        if(m->props) {
          if(m->props->content_type.bytes) pfree(m->props->content_type.bytes);
          if(m->props->reply_to.bytes) pfree(m->props->reply_to.bytes);
          if(m->props->correlation_id.bytes) pfree(m->props->correlation_id.bytes);
          pfree(m->props);
        }
      }
      break;
    case SUBXACT_EVENT_COMMIT_SUB:
      for(i = nmsgs - 1; i >= 0 && msgs[i].subid == mySubid; i--)
        msgs[i].subid = parentSubid;
      break;
    default:
      break;
  }
}

/* ---------------------------------------------------------- SQL functions */

/*
 * Argument "n" as bytes, or "dflt" if it is NULL. With a memory context the
 * bytes are copied into it, without one they point into the argument.
 */
static amqp_bytes_t
local_amqp_arg(FunctionCallInfo fcinfo, int n, MemoryContext cxt, const char *dflt) {
  amqp_bytes_t b;
  const char *src;
  if(PG_ARGISNULL(n)) {
    src = dflt;
    b.len = strlen(dflt);
  } else {
    text *txt = PG_GETARG_TEXT_PP(n);
    src = VARDATA_ANY(txt);
    b.len = VARSIZE_ANY_EXHDR(txt);
  }
  if(cxt) {
    b.bytes = MemoryContextAlloc(cxt, b.len + 1);
    memcpy(b.bytes, src, b.len);
  } else {
    b.bytes = unconstify(char *, src);
  }
  return b;
}

/*
 * Build a message from the arguments of publish/autonomous_publish
 * (exchange, routing_key, message, delivery_mode, content_type, reply_to,
 * correlation_id). "props" is storage for the properties; m->props
 * points to it if any were given.
 */
static void
local_amqp_message(FunctionCallInfo fcinfo, MemoryContext cxt, struct pending *m,
                   amqp_basic_properties_t *props) {
  memset(m, 0, sizeof(*m));
  memset(props, 0, sizeof(*props));
  m->exchange = local_amqp_arg(fcinfo, 0, cxt, "amq.direct");
  m->routing_key = local_amqp_arg(fcinfo, 1, cxt, "");
  m->body = local_amqp_arg(fcinfo, 2, cxt, "");
  m->size = sizeof(*m) + m->exchange.len + m->routing_key.len + m->body.len;

  if(!PG_ARGISNULL(3)) {
    int mode = PG_GETARG_INT32(3);
    if(mode == 1 || mode == 2) {
      props->_flags |= AMQP_BASIC_DELIVERY_MODE_FLAG;
      props->delivery_mode = mode;
    } else {
      elog(WARNING, "Ignored delivery_mode %d, value should be 1 or 2", mode);
    }
  }
  if(!PG_ARGISNULL(4)) {
    props->_flags |= AMQP_BASIC_CONTENT_TYPE_FLAG;
    props->content_type = local_amqp_arg(fcinfo, 4, cxt, "");
    m->size += props->content_type.len;
  }
  if(!PG_ARGISNULL(5)) {
    props->_flags |= AMQP_BASIC_REPLY_TO_FLAG;
    props->reply_to = local_amqp_arg(fcinfo, 5, cxt, "");
    m->size += props->reply_to.len;
  }
  if(!PG_ARGISNULL(6)) {
    props->_flags |= AMQP_BASIC_CORRELATION_ID_FLAG;
    props->correlation_id = local_amqp_arg(fcinfo, 6, cxt, "");
    m->size += props->correlation_id.len;
  }
  if(props->_flags != 0) {
    m->props = props;
    m->size += sizeof(*props);
  }
}

/*
 * amqp.publish: remember the message until the end of the transaction.
 * Returns true if it was accepted. That says nothing about delivery.
 */
PG_FUNCTION_INFO_V1(pg_amqp_publish);
Datum
pg_amqp_publish(PG_FUNCTION_ARGS) {
  struct pending m;
  amqp_basic_properties_t props;

  if(!local_amqp_configured()) PG_RETURN_BOOL(false);

  if(msgbytes / 1024 >= (Size) amqp_buffer_limit) {
    if(!limit_warned) {
      elog(WARNING, "amqp: this transaction has reached amqp.buffer_limit (%d kB), further messages are dropped",
           amqp_buffer_limit);
      limit_warned = true;
    }
    local_amqp_count_dropped(1);
    PG_RETURN_BOOL(false);
  }

  if(nmsgs == maxmsgs) {
    int newmax = maxmsgs ? maxmsgs * 2 : 64;
    if(msgs)
      msgs = repalloc_huge(msgs, (Size) newmax * sizeof(struct pending));
    else
      msgs = MemoryContextAllocHuge(msgcxt, (Size) newmax * sizeof(struct pending));
    maxmsgs = newmax;
  }
  local_amqp_message(fcinfo, msgcxt, &m, &props);
  if(m.props) {
    m.props = MemoryContextAlloc(msgcxt, sizeof(props));
    memcpy(m.props, &props, sizeof(props));
  }
  m.subid = GetCurrentSubTransactionId();
  msgs[nmsgs++] = m;
  msgbytes += m.size;
  PG_RETURN_BOOL(true);
}

/*
 * amqp.autonomous_publish: write the message now, whatever happens to the
 * transaction. Unlike publish this talks to the broker inside the
 * transaction; it honours the same timeouts and the same pause.
 */
PG_FUNCTION_INFO_V1(pg_amqp_autonomous_publish);
Datum
pg_amqp_autonomous_publish(PG_FUNCTION_ARGS) {
  struct brokerstate *bs = &the_broker;
  struct pending m;
  amqp_basic_properties_t props;
  instr_time start;

  if(!local_amqp_configured()) PG_RETURN_BOOL(false);
  local_amqp_apply_config(bs);
  if(local_amqp_is_paused(bs)) {
    bs->pause_dropped++;
    local_amqp_count_dropped(1);
    PG_RETURN_BOOL(false);
  }
  local_amqp_message(fcinfo, NULL, &m, &props);
  if(local_amqp_ensure_ready(bs)) {
    INSTR_TIME_SET_CURRENT(start);
    if(local_amqp_send(bs, &m, start, InvalidXLogRecPtr)) {
      amqp_maybe_release_buffers(bs->conn);
      local_amqp_count_sent(1);
      PG_RETURN_BOOL(true);
    }
    local_amqp_fail(bs);
  }
  local_amqp_count_dropped(1);
  elog(WARNING, "amqp: %s; message dropped, broker will not be tried for %d ms",
       bs->reason, amqp_retry_pause);
  PG_RETURN_BOOL(false);
}

PG_FUNCTION_INFO_V1(pg_amqp_exchange_declare);
Datum
pg_amqp_exchange_declare(PG_FUNCTION_ARGS) {
  struct brokerstate *bs = &the_broker;
  amqp_rpc_reply_t reply;
  amqp_bytes_t exchange_b, exchange_type_b;
  amqp_boolean_t passive, durable, auto_delete;

  if(!local_amqp_configured()) PG_RETURN_BOOL(false);
  local_amqp_apply_config(bs);
  if(local_amqp_is_paused(bs)) PG_RETURN_BOOL(false);
  if(!local_amqp_ensure_ready(bs)) {
    elog(WARNING, "amqp: %s; broker will not be tried for %d ms",
         bs->reason, amqp_retry_pause);
    PG_RETURN_BOOL(false);
  }
  exchange_b = local_amqp_arg(fcinfo, 0, NULL, "");
  exchange_type_b = local_amqp_arg(fcinfo, 1, NULL, "");
  passive = !PG_ARGISNULL(2) && PG_GETARG_BOOL(2);
  durable = !PG_ARGISNULL(3) && PG_GETARG_BOOL(3);
  auto_delete = !PG_ARGISNULL(4) && PG_GETARG_BOOL(4);
  amqp_exchange_declare(bs->conn, AMQP_CHANNEL, exchange_b, exchange_type_b,
                        passive, durable, auto_delete, 0 /* internal */,
                        amqp_empty_table);
  reply = amqp_get_rpc_reply(bs->conn);
  if(reply.reply_type == AMQP_RESPONSE_NORMAL) {
    amqp_maybe_release_buffers(bs->conn);
    PG_RETURN_BOOL(true);
  }
  local_amqp_reply_text(reply, bs->reason, sizeof(bs->reason));
  elog(WARNING, "amqp exchange declare failed: %s", bs->reason);
  if(reply.reply_type == AMQP_RESPONSE_SERVER_EXCEPTION) {
    /* the broker refused and closed the channel; it is fine itself, so no pause */
    local_amqp_drop(bs, true);
  } else {
    local_amqp_fail(bs);
  }
  PG_RETURN_BOOL(false);
}

/*
 * amqp.disconnect: close the connection and end the pause, so that the next
 * message starts from scratch. Messages already published in the current
 * transaction stay in the buffer.
 */
PG_FUNCTION_INFO_V1(pg_amqp_disconnect);
Datum
pg_amqp_disconnect(PG_FUNCTION_ARGS) {
  local_amqp_drop(&the_broker, true);
  the_broker.paused = false;
  PG_RETURN_VOID();
}

/*
 * amqp.stats(): the counters of the whole server since it started, or NULLs
 * if the library is not in shared_preload_libraries.
 */
PG_FUNCTION_INFO_V1(pg_amqp_stats);
Datum
pg_amqp_stats(PG_FUNCTION_ARGS) {
  TupleDesc desc;
  Datum values[4];
  bool nulls[4] = { true, true, true, true };

  if(get_call_result_type(fcinfo, NULL, &desc) != TYPEFUNC_COMPOSITE)
    elog(ERROR, "amqp.stats: return type must be a row type");
  if(stats) {
    uint64 last = pg_atomic_read_u64(&stats->last_failure);
    values[0] = Int64GetDatum((int64) pg_atomic_read_u64(&stats->sent));
    values[1] = Int64GetDatum((int64) pg_atomic_read_u64(&stats->dropped));
    values[2] = Int64GetDatum((int64) pg_atomic_read_u64(&stats->failures));
    nulls[0] = nulls[1] = nulls[2] = false;
    if(last != 0) {
      values[3] = TimestampTzGetDatum((TimestampTz) last);
      nulls[3] = false;
    }
  }
  PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(BlessTupleDesc(desc), values, nulls)));
}

static void
amqp_shmem_request(void) {
  if(prev_shmem_request_hook) prev_shmem_request_hook();
  RequestAddinShmemSpace(MAXALIGN(sizeof(struct amqp_stats)));
}

static void
amqp_shmem_startup(void) {
  bool found;
  if(prev_shmem_startup_hook) prev_shmem_startup_hook();
  LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
  stats = ShmemInitStruct("pg_amqp stats", sizeof(struct amqp_stats), &found);
  if(!found) {
    pg_atomic_init_u64(&stats->sent, 0);
    pg_atomic_init_u64(&stats->dropped, 0);
    pg_atomic_init_u64(&stats->failures, 0);
    pg_atomic_init_u64(&stats->last_failure, 0);
  }
  LWLockRelease(AddinShmemInitLock);
}

static void
amqp_assign_string(const char *newval, void *extra) {
  config_changed = true;
  nohost_warned = false;
}

static void
amqp_assign_int(int newval, void *extra) {
  config_changed = true;
}

void _PG_init(void) {
  /*
   * The broker. PGC_SUSET: postgresql.conf, ALTER SYSTEM, ALTER DATABASE/ROLE
   * ... SET by a superuser; an ordinary user cannot point the messages
   * elsewhere. The password settings are hidden from ordinary users.
   */
  DefineCustomStringVariable("amqp.host",
                             "Host name or address of the AMQP broker.",
                             "Empty: no broker, messages are dropped.",
                             &amqp_host, "", PGC_SUSET, 0,
                             NULL, amqp_assign_string, NULL);
  DefineCustomIntVariable("amqp.port",
                          "TCP port of the AMQP broker.",
                          NULL, &amqp_port, 5672, 1, 65535, PGC_SUSET, 0,
                          NULL, amqp_assign_int, NULL);
  DefineCustomStringVariable("amqp.vhost",
                             "Virtual host on the AMQP broker.",
                             NULL, &amqp_vhost, "/", PGC_SUSET, 0,
                             NULL, amqp_assign_string, NULL);
  DefineCustomStringVariable("amqp.username",
                             "User name on the AMQP broker.",
                             NULL, &amqp_username, "guest", PGC_SUSET, 0,
                             NULL, amqp_assign_string, NULL);
  DefineCustomStringVariable("amqp.password_file",
                             "File whose first line is the password on the AMQP broker.",
                             "Read at every connect. Takes precedence over amqp.password.",
                             &amqp_password_file, "", PGC_SUSET, GUC_SUPERUSER_ONLY,
                             NULL, amqp_assign_string, NULL);
  DefineCustomStringVariable("amqp.password",
                             "Password on the AMQP broker, for setups without amqp.password_file.",
                             NULL, &amqp_password, "guest", PGC_SUSET,
                             GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL,
                             NULL, amqp_assign_string, NULL);
  DefineCustomIntVariable("amqp.connect_timeout",
                          "Longest wait for each step of connecting to the broker (TCP connect, login, channel open).",
                          NULL, &amqp_connect_timeout, 1000, 1, 600000,
                          PGC_USERSET, GUC_UNIT_MS, NULL, NULL, NULL);
  DefineCustomIntVariable("amqp.send_timeout",
                          "Longest time spent writing the messages of one transaction to the broker.",
                          "Messages not written in time are dropped.",
                          &amqp_send_timeout, 1000, 1, 600000,
                          PGC_USERSET, GUC_UNIT_MS, NULL, NULL, NULL);
  DefineCustomIntVariable("amqp.retry_pause",
                          "After a failure the broker is not tried again for this long.",
                          "Messages published meanwhile are dropped.",
                          &amqp_retry_pause, 5000, 0, 3600000,
                          PGC_USERSET, GUC_UNIT_MS, NULL, NULL, NULL);
  DefineCustomIntVariable("amqp.buffer_limit",
                          "Most memory one transaction may use for messages waiting for commit.",
                          "Messages published beyond it are dropped.",
                          &amqp_buffer_limit, 65536, 64, MAX_KILOBYTES,
                          PGC_USERSET, GUC_UNIT_KB, NULL, NULL, NULL);
#if PG_VERSION_NUM >= 150000
  MarkGUCPrefixReserved("amqp");
#endif

  /* shared memory can be asked for only while the server is starting */
  if(process_shared_preload_libraries_in_progress) {
    prev_shmem_request_hook = shmem_request_hook;
    shmem_request_hook = amqp_shmem_request;
    prev_shmem_startup_hook = shmem_startup_hook;
    shmem_startup_hook = amqp_shmem_startup;
  }

  msgcxt = AllocSetContextCreate(TopMemoryContext, "pg_amqp messages",
                                 ALLOCSET_DEFAULT_SIZES);
  RegisterXactCallback(amqp_xact_callback, NULL);
  RegisterSubXactCallback(amqp_subxact_callback, NULL);
}
