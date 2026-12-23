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
 * reads the database: the broker addresses are read from amqp.broker when a
 * message is published and kept in backend memory.
 */

#include "postgres.h"

#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#include "fmgr.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "executor/spi.h"
#include "portability/instr_time.h"
#include "storage/ipc.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"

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

/* The one channel everything is sent on. */
#define AMQP_CHANNEL 1

/* Settings (amqp.*), all but the last in milliseconds. */
static int amqp_connect_timeout = 1000;
static int amqp_send_timeout = 1000;
static int amqp_retry_pause = 5000;
static int amqp_buffer_limit = 65536; /* kB */

struct brokerhost {
  char *host;
  int port;
  char *vhost;
  char *user;
  char *pass;
};

struct brokerstate {
  int broker_id;
  amqp_connection_state_t conn;
  /* rows of amqp.broker for this broker_id, in hostcxt */
  MemoryContext hostcxt;
  struct brokerhost *hosts;
  int nhosts;
  int idx;                /* host tried last */
  uint64 loaded_serial;   /* value of xact_serial when the rows were read */
  /* after a failure the broker is not tried again until the pause is over */
  bool paused;
  instr_time paused_at;
  bool blocked;           /* broker sent connection.blocked (resource alarm) */
  uint64 pause_dropped;   /* messages dropped without a WARNING of their own */
  char reason[300];       /* why the last attempt failed */
  /* state of the flush that is running */
  bool checked;
  bool usable;
  bool failed;
  instr_time send_start;
  uint64 flush_dropped;
  struct brokerstate *next;
};

static struct brokerstate *HEAD_BS = NULL;

/* A message waiting for the end of the transaction. */
struct pending {
  int broker_id;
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
/* Counts transactions; tells whether amqp.broker was already read in this one. */
static uint64 xact_serial = 1;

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

static struct brokerstate *
local_amqp_find_bs(int broker_id) {
  struct brokerstate *bs;
  for(bs = HEAD_BS; bs; bs = bs->next) {
    if(bs->broker_id == broker_id) return bs;
  }
  return NULL;
}

static void local_amqp_drop(struct brokerstate *bs, bool polite);

/*
 * The backend is exiting. Say goodbye to the brokers instead of just closing
 * the sockets: the broker answers connection.close only after it has handled
 * everything sent before it, while messages still on their way through a
 * connection that simply drops are thrown away.
 */
static void
amqp_on_exit(int code, Datum arg) {
  struct brokerstate *bs;
  for(bs = HEAD_BS; bs; bs = bs->next) local_amqp_drop(bs, true);
}

static struct brokerstate *
local_amqp_get_a_bs(int broker_id) {
  static bool exit_registered = false;
  struct brokerstate *bs = local_amqp_find_bs(broker_id);
  if(bs) return bs;
  /*
   * Registered here and not in _PG_init: with shared_preload_libraries
   * _PG_init runs in the postmaster, and a backend starts with an empty list
   * of exit callbacks.
   */
  if(!exit_registered) {
    on_proc_exit(amqp_on_exit, 0);
    exit_registered = true;
  }
  bs = MemoryContextAllocZero(TopMemoryContext, sizeof(*bs));
  bs->broker_id = broker_id;
  bs->hostcxt = AllocSetContextCreate(TopMemoryContext, "pg_amqp broker",
                                      ALLOCSET_SMALL_SIZES);
  bs->next = HEAD_BS;
  HEAD_BS = bs;
  return bs;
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
}

/* Record a failure (the reason is already in bs->reason). */
static void
local_amqp_fail(struct brokerstate *bs) {
  local_amqp_drop(bs, false);
  local_amqp_pause(bs);
  bs->failed = true;
  bs->usable = false;
}

static bool
local_amqp_is_paused(struct brokerstate *bs) {
  if(bs->paused && local_amqp_elapsed_ms(bs->paused_at) >= amqp_retry_pause)
    bs->paused = false;
  return bs->paused;
}

/*
 * Read the rows of amqp.broker for this broker. Runs inside a transaction (it
 * is called when a message is published), at most once per transaction and
 * only while there is no connection. Returns false if there are no rows.
 */
static bool
local_amqp_load_hosts(struct brokerstate *bs) {
  char sql[256];
  int i;
  if(bs->conn) return true;
  if(bs->loaded_serial == xact_serial) return bs->nhosts > 0;

  MemoryContextReset(bs->hostcxt);
  bs->hosts = NULL;
  bs->nhosts = 0;
  bs->loaded_serial = xact_serial;

  if(SPI_connect() != SPI_OK_CONNECT) {
    elog(WARNING, "amqp broker lookup query failed");
    return false;
  }
  snprintf(sql, sizeof(sql), "SELECT host, port, vhost, username, password "
                             "  FROM amqp.broker "
                             " WHERE broker_id = %d "
                             " ORDER BY host DESC, port", bs->broker_id);
  if(SPI_execute(sql, true, 100) == SPI_OK_SELECT && SPI_processed > 0) {
    int n = (int) SPI_processed;
    TupleDesc desc = SPI_tuptable->tupdesc;
    bs->hosts = MemoryContextAllocZero(bs->hostcxt, n * sizeof(struct brokerhost));
    for(i = 0; i < n; i++) {
      HeapTuple row = SPI_tuptable->vals[i];
      struct brokerhost *h = &bs->hosts[i];
      char *host, *vhost, *user, *pass;
      Datum port_datum;
      bool is_null;
      host = SPI_getvalue(row, desc, 1);
      vhost = SPI_getvalue(row, desc, 3);
      user = SPI_getvalue(row, desc, 4);
      pass = SPI_getvalue(row, desc, 5);
      port_datum = SPI_getbinval(row, desc, 2, &is_null);
      h->host = MemoryContextStrdup(bs->hostcxt, host ? host : "localhost");
      h->port = is_null ? 5672 : DatumGetInt32(port_datum);
      h->vhost = MemoryContextStrdup(bs->hostcxt, vhost ? vhost : "/");
      h->user = MemoryContextStrdup(bs->hostcxt, user ? user : "guest");
      h->pass = MemoryContextStrdup(bs->hostcxt, pass ? pass : "guest");
    }
    bs->nhosts = n;
    if(bs->idx >= n) bs->idx = 0;
  }
  SPI_finish();
  if(bs->nhosts == 0) elog(WARNING, "amqp can't find broker %d", bs->broker_id);
  return bs->nhosts > 0;
}

/*
 * Connect to the broker: every host once, starting after the one tried last.
 * Each step (TCP connect, login, channel.open) waits at most
 * amqp.connect_timeout. On failure bs->reason says why the last host failed.
 * Does not use the database.
 */
static bool
local_amqp_connect(struct brokerstate *bs) {
  struct timeval tv = local_amqp_timeval(amqp_connect_timeout);
  int tries;
  if(bs->nhosts == 0) {
    snprintf(bs->reason, sizeof(bs->reason), "no hosts in amqp.broker");
    return false;
  }
  for(tries = 0; tries < bs->nhosts; tries++) {
    struct brokerhost *h;
    amqp_socket_t *sock;
    amqp_rpc_reply_t reply;
    amqp_table_entry_t capability, property;
    amqp_table_t properties;
    char text[200];
    int rc;

    bs->idx = (bs->idx + 1) % bs->nhosts;
    h = &bs->hosts[bs->idx];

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
    rc = amqp_socket_open_noblock(sock, h->host, h->port, &tv);
    if(rc != AMQP_STATUS_OK) {
      snprintf(bs->reason, sizeof(bs->reason), "%s:%d: connect failed: %s",
               h->host, h->port, amqp_error_string2(rc));
      local_amqp_drop(bs, false);
      continue;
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
    reply = amqp_login_with_properties(bs->conn, h->vhost, 0, 131072, 0,
                                       &properties, AMQP_SASL_METHOD_PLAIN,
                                       h->user, h->pass);
    if(reply.reply_type != AMQP_RESPONSE_NORMAL) {
      local_amqp_reply_text(reply, text, sizeof(text));
      snprintf(bs->reason, sizeof(bs->reason), "%s:%d: login failed: %s",
               h->host, h->port, text);
      local_amqp_drop(bs, false);
      continue;
    }
    amqp_channel_open(bs->conn, AMQP_CHANNEL);
    reply = amqp_get_rpc_reply(bs->conn);
    if(reply.reply_type != AMQP_RESPONSE_NORMAL) {
      local_amqp_reply_text(reply, text, sizeof(text));
      snprintf(bs->reason, sizeof(bs->reason), "%s:%d: channel open failed: %s",
               h->host, h->port, text);
      local_amqp_drop(bs, false);
      continue;
    }
    if(bs->pause_dropped > 0) {
      elog(LOG, "amqp broker %d: connected again, " UINT64_FORMAT " message(s) were dropped while it was unavailable",
           bs->broker_id, bs->pause_dropped);
      bs->pause_dropped = 0;
    }
    return true;
  }
  return false;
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
  if(bs->conn && !local_amqp_drain(bs)) {
    /*
     * The connection was lost or closed since we last used it; messages sent
     * after that moment are gone. That is worth a line in the log, and the
     * broker itself may be fine, so reconnect right away.
     */
    elog(LOG, "amqp broker %d: %s; reconnecting", bs->broker_id, bs->reason);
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
    bs->usable = false;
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
 * shares one amqp.send_timeout. Returns false with bs->reason set.
 */
static bool
local_amqp_send(struct brokerstate *bs, struct pending *m, instr_time start) {
  int rc;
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
                          0, 0, m->props, m->body);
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
 * Send the messages of the committed transaction, in the order they were
 * published. Must not raise an error.
 */
static void
local_amqp_flush(void) {
  struct brokerstate *bs;
  int i;

  for(bs = HEAD_BS; bs; bs = bs->next) {
    bs->checked = false;
    bs->usable = false;
    bs->failed = false;
    bs->flush_dropped = 0;
  }
  bs = NULL;
  for(i = 0; i < nmsgs; i++) {
    struct pending *m = &msgs[i];
    if(!bs || bs->broker_id != m->broker_id) bs = local_amqp_find_bs(m->broker_id);
    if(!bs) continue;
    if(!bs->checked) {
      bs->checked = true;
      bs->usable = !local_amqp_is_paused(bs) && local_amqp_ensure_ready(bs);
      INSTR_TIME_SET_CURRENT(bs->send_start);
    }
    if(bs->usable && !local_amqp_send(bs, m, bs->send_start)) local_amqp_fail(bs);
    if(!bs->usable) bs->flush_dropped++;
  }
  for(bs = HEAD_BS; bs; bs = bs->next) {
    if(bs->conn && bs->checked) amqp_maybe_release_buffers(bs->conn);
    if(bs->flush_dropped == 0) continue;
    if(bs->failed) {
      elog(WARNING, "amqp broker %d: %s; " UINT64_FORMAT " message(s) dropped, broker will not be tried for %d ms",
           bs->broker_id, bs->reason, bs->flush_dropped, amqp_retry_pause);
    } else {
      /* inside the pause: already reported when it began */
      bs->pause_dropped += bs->flush_dropped;
    }
  }
}

static void
amqp_xact_callback(XactEvent event, void *arg) {
  switch(event) {
    case XACT_EVENT_COMMIT:
      if(nmsgs > 0) local_amqp_flush();
      break;
    case XACT_EVENT_PREPARE:
      /* the transaction leaves this backend; its messages cannot follow it */
      if(nmsgs > 0)
        elog(WARNING, "amqp: %d message(s) dropped, PREPARE TRANSACTION is not supported", nmsgs);
      break;
    case XACT_EVENT_ABORT:
    case XACT_EVENT_PARALLEL_COMMIT:
    case XACT_EVENT_PARALLEL_ABORT:
      break;
    default:
      /* pre-commit and pre-prepare: the transaction can still fail */
      return;
  }
  local_amqp_reset_buffer();
  xact_serial++;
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
 * (broker_id, exchange, routing_key, message, delivery_mode, content_type,
 * reply_to, correlation_id). "props" is storage for the properties; m->props
 * points to it if any were given.
 */
static void
local_amqp_message(FunctionCallInfo fcinfo, MemoryContext cxt, struct pending *m,
                   amqp_basic_properties_t *props) {
  memset(m, 0, sizeof(*m));
  memset(props, 0, sizeof(*props));
  m->broker_id = PG_GETARG_INT32(0);
  m->exchange = local_amqp_arg(fcinfo, 1, cxt, "amq.direct");
  m->routing_key = local_amqp_arg(fcinfo, 2, cxt, "");
  m->body = local_amqp_arg(fcinfo, 3, cxt, "");
  m->size = sizeof(*m) + m->exchange.len + m->routing_key.len + m->body.len;

  if(!PG_ARGISNULL(4)) {
    int mode = PG_GETARG_INT32(4);
    if(mode == 1 || mode == 2) {
      props->_flags |= AMQP_BASIC_DELIVERY_MODE_FLAG;
      props->delivery_mode = mode;
    } else {
      elog(WARNING, "Ignored delivery_mode %d, value should be 1 or 2", mode);
    }
  }
  if(!PG_ARGISNULL(5)) {
    props->_flags |= AMQP_BASIC_CONTENT_TYPE_FLAG;
    props->content_type = local_amqp_arg(fcinfo, 5, cxt, "");
    m->size += props->content_type.len;
  }
  if(!PG_ARGISNULL(6)) {
    props->_flags |= AMQP_BASIC_REPLY_TO_FLAG;
    props->reply_to = local_amqp_arg(fcinfo, 6, cxt, "");
    m->size += props->reply_to.len;
  }
  if(!PG_ARGISNULL(7)) {
    props->_flags |= AMQP_BASIC_CORRELATION_ID_FLAG;
    props->correlation_id = local_amqp_arg(fcinfo, 7, cxt, "");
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
  struct brokerstate *bs;
  struct pending m;
  amqp_basic_properties_t props;

  if(PG_ARGISNULL(0)) PG_RETURN_BOOL(false);
  bs = local_amqp_get_a_bs(PG_GETARG_INT32(0));
  if(!local_amqp_load_hosts(bs)) PG_RETURN_BOOL(false);

  if(msgbytes / 1024 >= (Size) amqp_buffer_limit) {
    if(!limit_warned) {
      elog(WARNING, "amqp: this transaction has reached amqp.buffer_limit (%d kB), further messages are dropped",
           amqp_buffer_limit);
      limit_warned = true;
    }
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
  struct brokerstate *bs;
  struct pending m;
  amqp_basic_properties_t props;
  instr_time start;

  if(PG_ARGISNULL(0)) PG_RETURN_BOOL(false);
  bs = local_amqp_get_a_bs(PG_GETARG_INT32(0));
  if(!local_amqp_load_hosts(bs)) PG_RETURN_BOOL(false);
  if(local_amqp_is_paused(bs)) {
    bs->pause_dropped++;
    PG_RETURN_BOOL(false);
  }
  local_amqp_message(fcinfo, NULL, &m, &props);
  bs->failed = false;
  if(local_amqp_ensure_ready(bs)) {
    INSTR_TIME_SET_CURRENT(start);
    if(local_amqp_send(bs, &m, start)) {
      amqp_maybe_release_buffers(bs->conn);
      PG_RETURN_BOOL(true);
    }
    local_amqp_fail(bs);
  }
  elog(WARNING, "amqp broker %d: %s; message dropped, broker will not be tried for %d ms",
       bs->broker_id, bs->reason, amqp_retry_pause);
  PG_RETURN_BOOL(false);
}

PG_FUNCTION_INFO_V1(pg_amqp_exchange_declare);
Datum
pg_amqp_exchange_declare(PG_FUNCTION_ARGS) {
  struct brokerstate *bs;
  amqp_rpc_reply_t reply;
  amqp_bytes_t exchange_b, exchange_type_b;
  amqp_boolean_t passive, durable, auto_delete;

  if(PG_ARGISNULL(0)) PG_RETURN_BOOL(false);
  bs = local_amqp_get_a_bs(PG_GETARG_INT32(0));
  if(!local_amqp_load_hosts(bs)) PG_RETURN_BOOL(false);
  if(local_amqp_is_paused(bs)) PG_RETURN_BOOL(false);
  bs->failed = false;
  if(!local_amqp_ensure_ready(bs)) {
    elog(WARNING, "amqp broker %d: %s; broker will not be tried for %d ms",
         bs->broker_id, bs->reason, amqp_retry_pause);
    PG_RETURN_BOOL(false);
  }
  exchange_b = local_amqp_arg(fcinfo, 1, NULL, "");
  exchange_type_b = local_amqp_arg(fcinfo, 2, NULL, "");
  passive = !PG_ARGISNULL(3) && PG_GETARG_BOOL(3);
  durable = !PG_ARGISNULL(4) && PG_GETARG_BOOL(4);
  auto_delete = !PG_ARGISNULL(5) && PG_GETARG_BOOL(5);
  amqp_exchange_declare(bs->conn, AMQP_CHANNEL, exchange_b, exchange_type_b,
                        passive, durable, auto_delete, 0 /* internal */,
                        amqp_empty_table);
  reply = amqp_get_rpc_reply(bs->conn);
  if(reply.reply_type == AMQP_RESPONSE_NORMAL) {
    amqp_maybe_release_buffers(bs->conn);
    PG_RETURN_BOOL(true);
  }
  local_amqp_reply_text(reply, bs->reason, sizeof(bs->reason));
  elog(WARNING, "amqp exchange declare failed on broker %d: %s", bs->broker_id, bs->reason);
  if(reply.reply_type == AMQP_RESPONSE_SERVER_EXCEPTION) {
    /* the broker refused and closed the channel; it is fine itself, so no pause */
    local_amqp_drop(bs, true);
  } else {
    local_amqp_fail(bs);
  }
  PG_RETURN_BOOL(false);
}

/*
 * amqp.disconnect: close the connection, end the pause and forget the rows of
 * amqp.broker, so that the next message starts from scratch. Messages already
 * published in the current transaction stay in the buffer.
 */
PG_FUNCTION_INFO_V1(pg_amqp_disconnect);
Datum
pg_amqp_disconnect(PG_FUNCTION_ARGS) {
  if(!PG_ARGISNULL(0)) {
    struct brokerstate *bs = local_amqp_find_bs(PG_GETARG_INT32(0));
    if(bs) {
      local_amqp_drop(bs, true);
      bs->paused = false;
      bs->loaded_serial = 0;
    }
  }
  PG_RETURN_VOID();
}

void _PG_init(void) {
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

  msgcxt = AllocSetContextCreate(TopMemoryContext, "pg_amqp messages",
                                 ALLOCSET_DEFAULT_SIZES);
  RegisterXactCallback(amqp_xact_callback, NULL);
  RegisterSubXactCallback(amqp_subxact_callback, NULL);
}
