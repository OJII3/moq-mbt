#include <arpa/inet.h>
#include <errno.h>
#include <moonbit.h>
#include <msquic.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/pkcs7.h>
#include <openssl/x509.h>
#include <openssl/x509_vfy.h>
#include <openssl/x509v3.h>

#include "native_contracts_generated.h"

_Static_assert(MOQ_DATAGRAM_SEND_STATE_SENT == QUIC_DATAGRAM_SEND_SENT,
               "datagram send state contract");
_Static_assert(MOQ_DATAGRAM_SEND_STATE_LOST_SUSPECT == QUIC_DATAGRAM_SEND_LOST_SUSPECT,
               "datagram send state contract");
_Static_assert(MOQ_DATAGRAM_SEND_STATE_LOST_DISCARDED == QUIC_DATAGRAM_SEND_LOST_DISCARDED,
               "datagram send state contract");
_Static_assert(MOQ_DATAGRAM_SEND_STATE_ACKNOWLEDGED == QUIC_DATAGRAM_SEND_ACKNOWLEDGED,
               "datagram send state contract");
_Static_assert(MOQ_DATAGRAM_SEND_STATE_ACKNOWLEDGED_SPURIOUS == QUIC_DATAGRAM_SEND_ACKNOWLEDGED_SPURIOUS,
               "datagram send state contract");
_Static_assert(MOQ_DATAGRAM_SEND_STATE_CANCELED == QUIC_DATAGRAM_SEND_CANCELED,
               "datagram send state contract");

typedef struct event_batch {
    unsigned remaining;
} event_batch;

typedef struct event {
    struct event *next;
    event_batch *batch;
    int type;
    uint64_t id, code, aux;
    HQUIC stream;
    size_t size;
    uint8_t data[];
} event;

typedef struct datagram_send {
    struct datagram_send *next;
    uint64_t id;
    QUIC_BUFFER buffer;
    uint8_t data[];
} datagram_send;

typedef struct paused_stream {
    struct paused_stream *next;
    HQUIC stream;
} paused_stream;

typedef struct connection connection;
typedef struct server_state server_state;

struct connection {
    const QUIC_API_TABLE *api;
    HQUIC registration, configuration, connection;
    pthread_mutex_t mutex;
    pthread_cond_t shutdown_complete;
    pthread_cond_t event_ready;
    event *head, *tail, *current;
    datagram_send *pending_datagrams;
    paused_stream *paused;
    size_t queued_bytes;
    unsigned queued_events;
    size_t max_queued_bytes;
    unsigned max_queued_events;
    size_t resume_queued_bytes;
    unsigned resume_queued_events;
    moq_event_codes codes;
    int connection_started;
    int failed, closed;
    server_state *server;
    int owns_endpoint;
    char *registration_name;
    connection *accept_next;
};

struct server_state {
    const QUIC_API_TABLE *api;
    HQUIC registration, configuration, listener;
    pthread_mutex_t mutex;
    pthread_cond_t activity_changed;
    uint64_t activity;
    int closed;
    atomic_int refs;
    connection *accept_head, *accept_tail;
    char *cert_path, *key_path, *registration_name;
    size_t max_queued_bytes;
    unsigned max_queued_events;
    size_t resume_queued_bytes;
    unsigned resume_queued_events;
    moq_event_codes codes;
};

typedef struct stream_ctx {
    connection *owner;
    uint64_t id;
} stream_ctx;

static void server_activity_locked(server_state *s) {
    s->activity++;
    pthread_cond_broadcast(&s->activity_changed);
}

static void connection_notify_server(connection *c) {
    server_state *s = c ? c->server : NULL;
    if (!s) return;
    pthread_mutex_lock(&s->mutex);
    server_activity_locked(s);
    pthread_mutex_unlock(&s->mutex);
}

int32_t moq_tls_custom_roots_supported(void) {
#if defined(__linux__)
    return 1;
#else
    return 0;
#endif
}

static QUIC_EXECUTION_PROFILE execution_profile(int32_t profile) {
    switch (profile) {
    case 1: return QUIC_EXECUTION_PROFILE_TYPE_MAX_THROUGHPUT;
    case 2: return QUIC_EXECUTION_PROFILE_TYPE_SCAVENGER;
    case 3: return QUIC_EXECUTION_PROFILE_TYPE_REAL_TIME;
    default: return QUIC_EXECUTION_PROFILE_LOW_LATENCY;
    }
}

static connection *connection_alloc(void) {
    connection *c = calloc(1, sizeof(*c));
    if (!c) return NULL;
    pthread_mutex_init(&c->mutex, NULL);
    pthread_cond_init(&c->shutdown_complete, NULL);
    pthread_cond_init(&c->event_ready, NULL);
    return c;
}

static void server_release(server_state *s);
static void connection_free(connection *c);
static char *copy_cstr(const char *src);

#define STREAM_ID_UNKNOWN UINT64_MAX

static int get_stream_id(connection *c, HQUIC s, uint64_t *id) {
    uint32_t len = sizeof(*id);
    return !QUIC_FAILED(c->api->GetParam(s, QUIC_PARAM_STREAM_ID, &len, id));
}

static int unlink_datagram_locked(connection *c, datagram_send *send) {
    datagram_send **link = &c->pending_datagrams;
    while (*link) {
        if (*link == send) {
            *link = send->next;
            return 1;
        }
        link = &(*link)->next;
    }
    return 0;
}

static void release_event(event *e) {
    if (!e) return;
    if (e->batch) {
        if (--e->batch->remaining == 0) free(e->batch);
    } else {
        free(e);
    }
}

/* Forward one event. C owns only the receive queue bounds used to pause
 * receive callbacks; send and datagram accounting lives in MoonBit, which
 * receives the exact completed buffer length in aux. */
static int push_with_aux(connection *c, int type, uint64_t id, uint64_t code, uint64_t aux, HQUIC stream, const uint8_t *data, size_t size) {
    pthread_mutex_lock(&c->mutex);
    event *e = c->failed ? NULL : malloc(sizeof(*e) + size);
    if (!e) {
        c->failed = 1;
        pthread_cond_broadcast(&c->event_ready);
        pthread_mutex_unlock(&c->mutex);
        connection_notify_server(c);
        return -1;
    }
    *e = (event){ .batch = NULL, .type = type, .id = id, .code = code, .aux = aux, .stream = stream, .size = size };
    if (size) memcpy(e->data, data, size);
    if (c->tail) c->tail->next = e; else c->head = e;
    c->tail = e;
    c->queued_bytes += size;
    c->queued_events++;
    int over = c->queued_bytes >= c->max_queued_bytes ||
        c->queued_events >= c->max_queued_events;
    pthread_cond_broadcast(&c->event_ready);
    pthread_mutex_unlock(&c->mutex);
    connection_notify_server(c);
    return over;
}

static int push(connection *c, int type, uint64_t id, uint64_t code, HQUIC stream, const uint8_t *data, size_t size) {
    return push_with_aux(c, type, id, code, 0, stream, data, size);
}

static int push_receive_batch(connection *c, uint64_t id, const QUIC_BUFFER *buffers, uint32_t count) {
    if (count == 0) return 0;
    size_t align = _Alignof(event);
    size_t header = (sizeof(event_batch) + align - 1) & ~(align - 1);
    size_t total = header;
    size_t bytes = 0;
    for (uint32_t i = 0; i < count; i++) {
        size_t len = buffers[i].Length;
        size_t sz = sizeof(event) + len;
        total += (sz + align - 1) & ~(align - 1);
        bytes += len;
    }
    uint8_t *block = malloc(total);
    if (!block) {
        pthread_mutex_lock(&c->mutex);
        c->failed = 1;
        pthread_cond_broadcast(&c->event_ready);
        pthread_mutex_unlock(&c->mutex);
        connection_notify_server(c);
        return -1;
    }
    event_batch *batch = (event_batch *)block;
    batch->remaining = count;
    event *head = NULL, *tail = NULL;
    uint8_t *p = block + header;
    for (uint32_t i = 0; i < count; i++) {
        uint32_t len = buffers[i].Length;
        event *e = (event *)p;
        *e = (event){ .next = NULL, .batch = batch, .type = c->codes.stream_data, .id = id, .code = 0, .stream = NULL, .size = len };
        if (len) memcpy(e->data, buffers[i].Buffer, len);
        if (tail) tail->next = e; else head = e;
        tail = e;
        size_t sz = sizeof(event) + len;
        p += (sz + align - 1) & ~(align - 1);
    }
    pthread_mutex_lock(&c->mutex);
    if (c->failed) {
        pthread_mutex_unlock(&c->mutex);
        free(block);
        return -1;
    }
    if (c->tail) c->tail->next = head; else c->head = head;
    c->tail = tail;
    c->queued_bytes += bytes;
    c->queued_events += count;
    int over = c->queued_bytes >= c->max_queued_bytes ||
        c->queued_events >= c->max_queued_events;
    pthread_cond_broadcast(&c->event_ready);
    pthread_mutex_unlock(&c->mutex);
    connection_notify_server(c);
    return over;
}

static void pause_stream(connection *c, HQUIC s) {
    if (!s) return;
    pthread_mutex_lock(&c->mutex);
    for (paused_stream *p = c->paused; p; p = p->next) {
        if (p->stream == s) {
            pthread_mutex_unlock(&c->mutex);
            return;
        }
    }
    paused_stream *p = malloc(sizeof(*p));
    if (p) {
        p->stream = s;
        p->next = c->paused;
        c->paused = p;
    }
    pthread_mutex_unlock(&c->mutex);
    if (p) c->api->StreamReceiveSetEnabled(s, FALSE);
}

static void forget_paused_stream(connection *c, HQUIC s) {
    if (!c || !s) return;
    pthread_mutex_lock(&c->mutex);
    paused_stream **link = &c->paused;
    while (*link) {
        if ((*link)->stream == s) {
            paused_stream *p = *link;
            *link = p->next;
            free(p);
            break;
        }
        link = &(*link)->next;
    }
    pthread_mutex_unlock(&c->mutex);
}

static paused_stream *take_resumable_locked(connection *c) {
    if (c->queued_bytes > c->resume_queued_bytes ||
        c->queued_events > c->resume_queued_events) {
        return NULL;
    }
    paused_stream *paused = c->paused;
    c->paused = NULL;
    return paused;
}

static void resume_streams(connection *c, paused_stream *paused) {
    while (paused) {
        paused_stream *next = paused->next;
        c->api->StreamReceiveSetEnabled(paused->stream, TRUE);
        free(paused);
        paused = next;
    }
}

static QUIC_STATUS QUIC_API stream_cb(HQUIC s, void *ctx, QUIC_STREAM_EVENT *e) {
    stream_ctx *sc = ctx;
    if (!sc) return QUIC_STATUS_SUCCESS;
    connection *c = sc->owner;
    uint64_t id = sc->id;
    if (id == STREAM_ID_UNKNOWN) {
        if (!get_stream_id(c, s, &id)) return QUIC_STATUS_SUCCESS;
        sc->id = id;
    }
    switch (e->Type) {
    case QUIC_STREAM_EVENT_RECEIVE: {
        int result = push_receive_batch(c, id, e->RECEIVE.Buffers, e->RECEIVE.BufferCount);
        if (result < 0) return QUIC_STATUS_SUCCESS;
        if (result > 0) pause_stream(c, s);
        break;
    }
    case QUIC_STREAM_EVENT_PEER_SEND_SHUTDOWN:
        push(c, c->codes.stream_peer_send_shutdown, id, 0, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_PEER_SEND_ABORTED:
        push(c, c->codes.stream_peer_send_aborted, id, e->PEER_SEND_ABORTED.ErrorCode, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_PEER_RECEIVE_ABORTED:
        push(c, c->codes.stream_peer_receive_aborted, id, e->PEER_RECEIVE_ABORTED.ErrorCode, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_SEND_COMPLETE: {
        QUIC_BUFFER *buf = e->SEND_COMPLETE.ClientContext;
        uint64_t length = buf ? (uint64_t)buf->Length : 0;
        free(buf);
        push_with_aux(c, c->codes.stream_send_complete, id,
                      e->SEND_COMPLETE.Canceled ? 1 : 0, length, NULL, NULL, 0);
        break;
    }
    case QUIC_STREAM_EVENT_SEND_SHUTDOWN_COMPLETE:
        push(c, c->codes.stream_send_shutdown_complete, id,
             e->SEND_SHUTDOWN_COMPLETE.Graceful ? 1 : 0, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE:
        forget_paused_stream(c, s);
        push(c, c->codes.stream_shutdown_complete, id, 0, NULL, NULL, 0);
        free(sc);
        break;
    default:
        break;
    }
    return QUIC_STATUS_SUCCESS;
}

static QUIC_STATUS QUIC_API conn_cb(HQUIC conn, void *ctx, QUIC_CONNECTION_EVENT *e) {
    (void)conn;
    connection *c = ctx;
    switch (e->Type) {
    case QUIC_CONNECTION_EVENT_DATAGRAM_STATE_CHANGED:
        push(c, c->codes.connection_datagram_state_changed,
             e->DATAGRAM_STATE_CHANGED.SendEnabled,
             e->DATAGRAM_STATE_CHANGED.MaxSendLength, NULL, NULL, 0);
        break;
    case QUIC_CONNECTION_EVENT_DATAGRAM_RECEIVED:
        push(c, c->codes.connection_datagram_received, 0, 0, NULL,
             e->DATAGRAM_RECEIVED.Buffer->Buffer,
             e->DATAGRAM_RECEIVED.Buffer->Length);
        break;
    case QUIC_CONNECTION_EVENT_DATAGRAM_SEND_STATE_CHANGED:
        {
            datagram_send *send = e->DATAGRAM_SEND_STATE_CHANGED.ClientContext;
            if (send) {
                push(c, c->codes.connection_datagram_send_state_changed, send->id,
                     e->DATAGRAM_SEND_STATE_CHANGED.State, NULL, NULL, 0);
                if (QUIC_DATAGRAM_SEND_STATE_IS_FINAL(e->DATAGRAM_SEND_STATE_CHANGED.State)) {
                    pthread_mutex_lock(&c->mutex);
                    unlink_datagram_locked(c, send);
                    pthread_mutex_unlock(&c->mutex);
                    free(send);
                }
            }
        }
        break;
    case QUIC_CONNECTION_EVENT_CONNECTED: {
        const uint8_t *alpn = e->CONNECTED.NegotiatedAlpn;
        uint8_t length = e->CONNECTED.NegotiatedAlpnLength;
        push(c, c->codes.connection_connected, 0, 0, NULL, alpn,
             alpn ? (size_t)length : 0);
        break;
    }
    case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT:
        push(c, c->codes.connection_transport_shutdown, 0,
             (uint32_t)e->SHUTDOWN_INITIATED_BY_TRANSPORT.Status, NULL, NULL, 0);
        break;
    case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER:
        push(c, c->codes.connection_peer_shutdown, 0,
             e->SHUTDOWN_INITIATED_BY_PEER.ErrorCode, NULL, NULL, 0);
        break;
    case QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE: {
        /* MsQuic does not report final states for sends still owned here;
         * this callback is the last one for the connection, so the buffers
         * can be freed. */
        pthread_mutex_lock(&c->mutex);
        datagram_send *pending = c->pending_datagrams;
        c->pending_datagrams = NULL;
        pthread_mutex_unlock(&c->mutex);
        while (pending) {
            datagram_send *next = pending->next;
            free(pending);
            pending = next;
        }
        connection_notify_server(c);
        push(c, c->codes.connection_shutdown_complete, 0, 0, NULL, NULL, 0);
        pthread_mutex_lock(&c->mutex);
        c->closed = 1;
        pthread_cond_broadcast(&c->shutdown_complete);
        pthread_cond_broadcast(&c->event_ready);
        pthread_mutex_unlock(&c->mutex);
        break;
    }
    case QUIC_CONNECTION_EVENT_PEER_CERTIFICATE_RECEIVED: {
        /* With USE_PORTABLE_CERTIFICATES the OpenSSL backend passes the
         * portable leaf DER as a QUIC_BUFFER in the Certificate field;
         * returning PENDING keeps the handshake open until
         * QUIC_PARAM_CONN_PEER_CERTIFICATE_VALID reports the decision. */
        const QUIC_BUFFER* portable =
            (const QUIC_BUFFER*)e->PEER_CERTIFICATE_RECEIVED.Certificate;
        if (!portable || !portable->Buffer || portable->Length == 0)
            return QUIC_STATUS_BAD_CERTIFICATE;
        const QUIC_BUFFER* chain =
            (const QUIC_BUFFER*)e->PEER_CERTIFICATE_RECEIVED.Chain;
        uint32_t leaf_len = portable->Length;
        uint32_t chain_len = (chain && chain->Buffer) ? chain->Length : 0;
        /* Forward [leaf length][leaf DER][chain DER] so MoonBit applies the
         * configured trust policy from plain DER bytes. */
        size_t total = 4 + (size_t)leaf_len + (size_t)chain_len;
        uint8_t *blob = malloc(total);
        if (!blob) return QUIC_STATUS_OUT_OF_MEMORY;
        blob[0] = (uint8_t)(leaf_len & 0xff);
        blob[1] = (uint8_t)((leaf_len >> 8) & 0xff);
        blob[2] = (uint8_t)((leaf_len >> 16) & 0xff);
        blob[3] = (uint8_t)((leaf_len >> 24) & 0xff);
        memcpy(blob + 4, portable->Buffer, leaf_len);
        if (chain_len) memcpy(blob + 4 + leaf_len, chain->Buffer, chain_len);
        int pushed = push(c, c->codes.connection_peer_certificate_received, 0,
                          0, NULL, blob, total);
        free(blob);
        if (pushed < 0) return QUIC_STATUS_OUT_OF_MEMORY;
        return QUIC_STATUS_PENDING;
    }
    case QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED: {
        HQUIC stream = e->PEER_STREAM_STARTED.Stream;
        stream_ctx *sc = malloc(sizeof(*sc));
        if (!sc) {
            pthread_mutex_lock(&c->mutex);
            c->failed = 1;
            pthread_cond_broadcast(&c->event_ready);
            pthread_mutex_unlock(&c->mutex);
            connection_notify_server(c);
            c->api->SetCallbackHandler(stream, (void *)stream_cb, NULL);
            break;
        }
        sc->owner = c;
        sc->id = 0;
        get_stream_id(c, stream, &sc->id);
        c->api->SetCallbackHandler(stream, (void *)stream_cb, sc);
        push(c, c->codes.connection_peer_stream_started, sc->id, 0, stream, NULL, 0);
        break;
    }
    default:
        break;
    }
    return QUIC_STATUS_SUCCESS;
}

void moq_sleep_ms(int32_t ms) { if (ms > 0) usleep((useconds_t)ms * 1000); }

uint64_t moq_monotonic_now_ms(void) {
    struct timespec now;
#if defined(CLOCK_MONOTONIC)
    if (clock_gettime(CLOCK_MONOTONIC, &now) == 0) {
        return (uint64_t)now.tv_sec * 1000ULL + (uint64_t)now.tv_nsec / 1000000ULL;
    }
#endif
#if defined(CLOCK_REALTIME)
    if (clock_gettime(CLOCK_REALTIME, &now) == 0) {
        return (uint64_t)now.tv_sec * 1000ULL + (uint64_t)now.tv_nsec / 1000000ULL;
    }
#endif
    time_t seconds = time(NULL);
    return seconds > 0 ? (uint64_t)seconds * 1000ULL : 0;
}

int32_t moq_connection_valid(connection *c) { return c != NULL; }

static int purge_code_listed(const uint8_t *codes, int32_t count, int type) {
    for (int32_t i = 0; i < count; i++) {
        if (moq_read_i32_le(codes, i * 4) == type) return 1;
    }
    return 0;
}

static void purge_stream_events(connection *c, uint64_t id,
                                const uint8_t *codes, int32_t count) {
    pthread_mutex_lock(&c->mutex);
    event **link = &c->head;
    event *tail = NULL;
    while (*link) {
        event *e = *link;
        if (e->id == id && purge_code_listed(codes, count, e->type)) {
            *link = e->next;
            c->queued_bytes -= e->size;
            c->queued_events--;
            release_event(e);
        } else {
            tail = e;
            link = &e->next;
        }
    }
    c->tail = tail;
    pthread_cond_broadcast(&c->event_ready);
    pthread_mutex_unlock(&c->mutex);
}

void moq_connection_stream_close(connection *c, HQUIC s, moonbit_bytes_t purge_codes, int32_t purge_codes_len) {
    if (!c || !s) return;
    uint64_t id = STREAM_ID_UNKNOWN;
    int have_id = get_stream_id(c, s, &id);
    forget_paused_stream(c, s);
    c->api->StreamClose(s);
    if (have_id && purge_codes && purge_codes_len > 0) {
        purge_stream_events(c, id, (const uint8_t *)purge_codes,
                            purge_codes_len / 4);
    }
}

int32_t moq_connection_orig_dest_cid(connection *c, moonbit_bytes_t out, int32_t capacity) {
    if (!c || !c->connection || capacity <= 0) return -1;
    uint32_t len = (uint32_t)capacity;
    if (QUIC_FAILED(c->api->GetParam(c->connection, QUIC_PARAM_CONN_ORIG_DEST_CID, &len, out)))
        return -1;
    return (int32_t)len;
}

void moq_connection_shutdown(connection *c, int64_t code) {
    if (c && c->connection)
        c->api->ConnectionShutdown(c->connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, (uint64_t)code & QUIC_UINT62_MAX);
}

int32_t moq_connection_set_peer_certificate_valid(connection *c, int32_t valid) {
    if (!c || !c->connection) return -1;
    BOOLEAN value = valid ? TRUE : FALSE;
    QUIC_STATUS status = c->api->SetParam(
        c->connection, QUIC_PARAM_CONN_PEER_CERTIFICATE_VALID,
        (uint32_t)sizeof(value), &value);
    return QUIC_FAILED(status) ? (int32_t)status : 0;
}

int32_t moq_connection_shutdown_complete(connection *c) {
    if (!c) return 1;
    pthread_mutex_lock(&c->mutex);
    int complete = c->closed;
    pthread_mutex_unlock(&c->mutex);
    return complete;
}

/* MsQuic still delivers SHUTDOWN_COMPLETE asynchronously; the handle and
 * context stay alive until then. */
void moq_connection_force_close(connection *c, int64_t code) {
    if (!c) return;
    if (c->connection)
        c->api->ConnectionShutdown(c->connection, QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT,
                                   (uint64_t)code & QUIC_UINT62_MAX);
}

void moq_connection_abandon_keep_context(connection *c) {
    if (!c) return;
    HQUIC handle = c->connection;
    c->connection = NULL;
    if (handle) c->api->ConnectionClose(handle);
    pthread_mutex_lock(&c->mutex);
    c->closed = 1;
    pthread_cond_broadcast(&c->shutdown_complete);
    pthread_cond_broadcast(&c->event_ready);
    pthread_mutex_unlock(&c->mutex);
}

static void connection_free(connection *c) {
    if (!c) return;
    if (c->connection && c->connection_started) {
        pthread_mutex_lock(&c->mutex);
        int complete = c->closed;
        pthread_mutex_unlock(&c->mutex);
        if (!complete) {
            c->api->ConnectionShutdown(c->connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
            pthread_mutex_lock(&c->mutex);
            while (!c->closed) pthread_cond_wait(&c->shutdown_complete, &c->mutex);
            pthread_mutex_unlock(&c->mutex);
        }
    }
    if (c->connection) c->api->ConnectionClose(c->connection);
    if (c->owns_endpoint) {
        if (c->configuration) c->api->ConfigurationClose(c->configuration);
        if (c->registration) c->api->RegistrationClose(c->registration);
        if (c->api) MsQuicClose(c->api);
    }
    for (event *e = c->head, *next; e; e = next) { next = e->next; release_event(e); }
    release_event(c->current);
    for (paused_stream *p = c->paused, *next; p; p = next) {
        next = p->next;
        free(p);
    }
    for (datagram_send *send = c->pending_datagrams, *next; send; send = next) {
        next = send->next;
        free(send);
    }
    pthread_cond_destroy(&c->shutdown_complete);
    pthread_cond_destroy(&c->event_ready);
    pthread_mutex_destroy(&c->mutex);
    server_state *server = c->server;
    free(c->registration_name);
    free(c);
    if (server) server_release(server);
}

void moq_connection_free(connection *c) {
    connection_free(c);
}

connection *moq_connection_connect(moonbit_bytes_t host, int32_t port, moonbit_bytes_t alpn, int32_t alpn_len,
                           moonbit_bytes_t extra_alpn, int32_t extra_alpn_len,
                           int32_t credential_mode, moonbit_bytes_t ca_path, int32_t ca_path_len,
                           int32_t max_queued_bytes, int32_t max_queued_events,
                           int32_t resume_queued_bytes, int32_t resume_queued_events,
                           int32_t max_peer_bidi_streams, int32_t max_peer_unidi_streams,
                           int32_t handshake_timeout_ms, int32_t idle_timeout_ms,
                           int32_t execution_profile_value, int32_t send_buffering,
                           int32_t datagram_receive, moonbit_bytes_t registration_name,
                           moonbit_bytes_t event_codes_bytes, int32_t event_codes_len) {
    moq_event_codes codes;
    if (!registration_name || !alpn || alpn_len <= 0 || extra_alpn_len < 0 ||
        (!extra_alpn && extra_alpn_len > 0) ||
        !moq_read_event_codes((const uint8_t *)event_codes_bytes,
                              event_codes_len, &codes))
        return NULL;
    connection *c = connection_alloc();
    if (!c) return NULL;
    c->registration_name = copy_cstr((const char *)registration_name);
    if (!c->registration_name) {
        connection_free(c);
        return NULL;
    }
    c->owns_endpoint = 1;
    c->codes = codes;
    c->max_queued_bytes = (size_t)max_queued_bytes;
    c->max_queued_events = (unsigned)max_queued_events;
    c->resume_queued_bytes = (size_t)resume_queued_bytes;
    c->resume_queued_events = (unsigned)resume_queued_events;
    QUIC_REGISTRATION_CONFIG reg = {
        c->registration_name,
        execution_profile(execution_profile_value),
    };
    QUIC_BUFFER alpn_bufs[2] = {
        { (uint32_t)alpn_len, alpn },
        { (uint32_t)extra_alpn_len, extra_alpn },
    };
    uint32_t alpn_count = extra_alpn_len > 0 ? 2 : 1;
    QUIC_SETTINGS settings = {
        .IsSet = { .SendBufferingEnabled = 1, .DatagramReceiveEnabled = 1, .PeerBidiStreamCount = 1, .PeerUnidiStreamCount = 1, .HandshakeIdleTimeoutMs = 1, .IdleTimeoutMs = 1 },
        .SendBufferingEnabled = send_buffering ? TRUE : FALSE,
        .DatagramReceiveEnabled = datagram_receive ? TRUE : FALSE,
        .PeerBidiStreamCount = (uint16_t)max_peer_bidi_streams,
        .PeerUnidiStreamCount = (uint16_t)max_peer_unidi_streams,
        .HandshakeIdleTimeoutMs = (uint64_t)handshake_timeout_ms,
        .IdleTimeoutMs = (uint64_t)idle_timeout_ms,
    };
    QUIC_CREDENTIAL_CONFIG cred = {0};
    cred.Type = QUIC_CREDENTIAL_TYPE_NONE;
    QUIC_CREDENTIAL_FLAGS credential_flags = QUIC_CREDENTIAL_FLAG_CLIENT;
    switch (credential_mode) {
    case MOQ_CREDENTIAL_MODE_SYSTEM:
        break;
    case MOQ_CREDENTIAL_MODE_ROOTS:
        if (!ca_path || ca_path_len <= 0) {
            connection_free(c);
            return NULL;
        }
        credential_flags |= QUIC_CREDENTIAL_FLAG_SET_CA_CERTIFICATE_FILE;
        cred.CaCertificateFile = (const char *)ca_path;
        break;
    case MOQ_CREDENTIAL_MODE_ROOTS_DEFERRED:
        credential_flags |= QUIC_CREDENTIAL_FLAG_INDICATE_CERTIFICATE_RECEIVED |
                            QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION |
                            QUIC_CREDENTIAL_FLAG_USE_PORTABLE_CERTIFICATES;
        break;
    case MOQ_CREDENTIAL_MODE_FINGERPRINTS:
        credential_flags |= QUIC_CREDENTIAL_FLAG_INDICATE_CERTIFICATE_RECEIVED |
                            QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION |
                            QUIC_CREDENTIAL_FLAG_USE_PORTABLE_CERTIFICATES;
        break;
    case MOQ_CREDENTIAL_MODE_INSECURE:
        credential_flags |= QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION;
        break;
    default:
        connection_free(c);
        return NULL;
    }
    cred.Flags = credential_flags;
    if (QUIC_FAILED(MsQuicOpen2(&c->api)) ||
        QUIC_FAILED(c->api->RegistrationOpen(&reg, &c->registration)) ||
        QUIC_FAILED(c->api->ConfigurationOpen(c->registration, alpn_bufs, alpn_count, &settings, sizeof(settings), NULL, &c->configuration)) ||
        QUIC_FAILED(c->api->ConfigurationLoadCredential(c->configuration, &cred)) ||
        QUIC_FAILED(c->api->ConnectionOpen(c->registration, conn_cb, c, &c->connection))) {
        connection_free(c);
        return NULL;
    }
    QUIC_STATUS status = c->api->ConnectionStart(c->connection, c->configuration, QUIC_ADDRESS_FAMILY_UNSPEC, (const char *)host, (uint16_t)port);
    if (QUIC_FAILED(status)) {
        connection_free(c);
        return NULL;
    }
    c->connection_started = 1;
    return c;
}

static HQUIC open_stream(connection *c, uint32_t flags) {
    stream_ctx *sc = malloc(sizeof(*sc));
    if (!sc) return NULL;
    sc->owner = c;
    sc->id = STREAM_ID_UNKNOWN;
    HQUIC s = NULL;
    if (QUIC_FAILED(c->api->StreamOpen(c->connection, flags, stream_cb, sc, &s))) {
        free(sc);
        return NULL;
    }
    if (QUIC_FAILED(c->api->StreamStart(s, QUIC_STREAM_START_FLAG_IMMEDIATE))) {
        // StreamClose may synchronously deliver SHUTDOWN_COMPLETE, which
        // releases the stream context in stream_cb.
        c->api->StreamClose(s);
        return NULL;
    }
    uint64_t id = STREAM_ID_UNKNOWN;
    if (get_stream_id(c, s, &id)) sc->id = id;
    return s;
}

HQUIC moq_connection_open_uni(connection *c) {
    return open_stream(c, QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL);
}

HQUIC moq_connection_open_bidi(connection *c) {
    return open_stream(c, QUIC_STREAM_OPEN_FLAG_NONE);
}

int64_t moq_connection_stream_id(connection *c, HQUIC s) {
    uint64_t id = 0;
    return (!c || !s || !get_stream_id(c, s, &id)) ? -1 : (int64_t)id;
}

int32_t moq_connection_send(connection *c, HQUIC s, moonbit_bytes_t data, int32_t len, int32_t fin) {
    QUIC_BUFFER *buf = malloc(sizeof(*buf) + (size_t)len);
    if (!buf) return -1;
    *buf = (QUIC_BUFFER){ (uint32_t)len, (uint8_t *)(buf + 1) };
    if (len) memcpy(buf->Buffer, data, (size_t)len);
    QUIC_STATUS status = c->api->StreamSend(s, buf, 1, fin ? QUIC_SEND_FLAG_FIN : QUIC_SEND_FLAG_NONE, buf);
    if (status == QUIC_STATUS_ABORTED || status == QUIC_STATUS_INVALID_STATE) {
        free(buf);
        return MOQ_SEND_ABORTED;
    }
    if (QUIC_FAILED(status)) { free(buf); return (int32_t)status; }
    return 0;
}

int32_t moq_connection_abort_send(connection *c, HQUIC s, int64_t error_code) {
    QUIC_STATUS status = c->api->StreamShutdown(
        s, QUIC_STREAM_SHUTDOWN_FLAG_ABORT_SEND, (uint64_t)error_code);
    return QUIC_FAILED(status) ? (int32_t)status : 0;
}

int32_t moq_connection_stop_receiving(connection *c, HQUIC s, int64_t error_code) {
    QUIC_STATUS status = c->api->StreamShutdown(
        s, QUIC_STREAM_SHUTDOWN_FLAG_ABORT_RECEIVE, (uint64_t)error_code);
    return QUIC_FAILED(status) ? (int32_t)status : 0;
}

static void write_i32_le(moonbit_bytes_t out, int32_t value) {
    if (!out) return;
    uint8_t *p = (uint8_t *)out;
    uint32_t v = (uint32_t)value;
    p[0] = (uint8_t)(v & 0xff);
    p[1] = (uint8_t)((v >> 8) & 0xff);
    p[2] = (uint8_t)((v >> 16) & 0xff);
    p[3] = (uint8_t)((v >> 24) & 0xff);
}

/* Verify the presented server chain against caller-provided root PEM bytes
 * and the server host name. Writes a status code (0 = trusted) and the
 * OpenSSL verify error into result_out as two little-endian 32-bit values.
 * This is a primitive: MoonBit owns the trust policy and the accept/reject
 * decision reported back to MsQuic. */
void moq_tls_verify_server_chain(
    moonbit_bytes_t leaf_der, int32_t leaf_len,
    moonbit_bytes_t chain_der, int32_t chain_len,
    moonbit_bytes_t roots_pem, int32_t roots_pem_len,
    moonbit_bytes_t host, int32_t host_len,
    moonbit_bytes_t result_out) {
    int32_t code = 0;
    int32_t detail = 0;
    X509_STORE *store = NULL;
    X509_STORE_CTX *ctx = NULL;
    X509 *leaf = NULL;
    STACK_OF(X509) *untrusted = NULL;
    BIO *bio = NULL;
    PKCS7 *p7 = NULL;
    const unsigned char *p;
    if (!leaf_der || leaf_len <= 0 || !roots_pem || roots_pem_len <= 0 ||
        !host || host_len <= 0) {
        code = 1;
        goto done;
    }
    store = X509_STORE_new();
    if (!store) { code = 2; goto done; }
    bio = BIO_new_mem_buf(roots_pem, roots_pem_len);
    if (!bio) { code = 2; goto done; }
    for (;;) {
        X509 *root = PEM_read_bio_X509(bio, NULL, NULL, NULL);
        if (!root) break;
        if (X509_STORE_add_cert(store, root) != 1) {
            X509_free(root);
            code = 3;
            goto done;
        }
        X509_free(root);
    }
    ERR_clear_error();
    p = leaf_der;
    leaf = d2i_X509(NULL, &p, leaf_len);
    if (!leaf) { code = 4; goto done; }
    untrusted = sk_X509_new_null();
    if (!untrusted) { code = 2; goto done; }
    if (chain_der && chain_len > 0) {
        p = chain_der;
        p7 = d2i_PKCS7(NULL, &p, chain_len);
        if (!p7) { code = 5; goto done; }
        if (PKCS7_type_is_signed(p7) && p7->d.sign && p7->d.sign->cert) {
            STACK_OF(X509) *certs = p7->d.sign->cert;
            for (int i = 0; i < sk_X509_num(certs); i++) {
                X509 *cert = sk_X509_value(certs, i);
                if (!cert) continue;
                if (!X509_up_ref(cert)) { code = 2; goto done; }
                if (sk_X509_push(untrusted, cert) <= 0) {
                    X509_free(cert);
                    code = 2;
                    goto done;
                }
            }
        }
    }
    ctx = X509_STORE_CTX_new();
    if (!ctx) { code = 2; goto done; }
    if (X509_STORE_CTX_init(ctx, store, leaf, untrusted) != 1) {
        code = 6;
        goto done;
    }
    {
        X509_VERIFY_PARAM *param = X509_STORE_CTX_get0_param(ctx);
        char *name = malloc((size_t)host_len + 1);
        if (!name) { code = 2; goto done; }
        memcpy(name, host, host_len);
        name[host_len] = '\0';
        X509_VERIFY_PARAM_set_hostflags(
            param, X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS);
        if (X509_VERIFY_PARAM_set1_ip_asc(param, name) != 1) {
            (void)X509_VERIFY_PARAM_set1_host(param, name, 0);
        }
        free(name);
    }
    if (X509_verify_cert(ctx) != 1) {
        code = 7;
        detail = X509_STORE_CTX_get_error(ctx);
        goto done;
    }
done:
    if (ctx) X509_STORE_CTX_free(ctx);
    if (p7) PKCS7_free(p7);
    if (untrusted) sk_X509_pop_free(untrusted, X509_free);
    if (leaf) X509_free(leaf);
    if (bio) BIO_free(bio);
    if (store) X509_STORE_free(store);
    write_i32_le(result_out, code);
    write_i32_le((moonbit_bytes_t)((uint8_t *)result_out + 4), detail);
}

static void write_datagram_send_result(moonbit_bytes_t out, int32_t status,
                                       int32_t allocation_failed) {
    if (!out) return;
    write_i32_le(out, status);
    write_i32_le((moonbit_bytes_t)((uint8_t *)out + 4), allocation_failed);
}

void moq_connection_send_datagram(connection *c, moonbit_bytes_t data, int32_t len, int64_t id, moonbit_bytes_t result_out) {
    if (len < 0) {
        write_datagram_send_result(result_out, EINVAL, 0);
        return;
    }
    datagram_send *send = malloc(sizeof(*send) + (size_t)len);
    if (!send) {
        write_datagram_send_result(result_out, 0, 1);
        return;
    }
    send->id = (uint64_t)id;
    send->buffer = (QUIC_BUFFER){ (uint32_t)len, send->data };
    if (len) memcpy(send->data, data, (size_t)len);
    pthread_mutex_lock(&c->mutex);
    send->next = c->pending_datagrams;
    c->pending_datagrams = send;
    pthread_mutex_unlock(&c->mutex);
    QUIC_STATUS status = c->api->DatagramSend(c->connection, &send->buffer, 1,
                                               QUIC_SEND_FLAG_NONE, send);
    if (QUIC_FAILED(status)) {
        pthread_mutex_lock(&c->mutex);
        unlink_datagram_locked(c, send);
        pthread_mutex_unlock(&c->mutex);
        free(send);
        write_datagram_send_result(result_out, (int32_t)status, 0);
        return;
    }
    write_datagram_send_result(result_out, 0, 0);
}

int32_t moq_connection_pop_wait(connection *c, int32_t timeout_ms) {
    release_event(c->current);
    c->current = NULL;
    pthread_mutex_lock(&c->mutex);
    if (!c->failed && !c->head && !c->closed) {
        if (timeout_ms < 0) {
            while (!c->failed && !c->head && !c->closed) {
                pthread_cond_wait(&c->event_ready, &c->mutex);
            }
        } else if (timeout_ms > 0) {
            struct timespec deadline;
            clock_gettime(CLOCK_REALTIME, &deadline);
            deadline.tv_sec += timeout_ms / 1000;
            deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
            if (deadline.tv_nsec >= 1000000000L) {
                deadline.tv_sec++;
                deadline.tv_nsec -= 1000000000L;
            }
            while (!c->failed && !c->head && !c->closed) {
                if (pthread_cond_timedwait(&c->event_ready, &c->mutex, &deadline) != 0)
                    break;
            }
        }
    }
    if (c->failed) {
        int32_t failed_code = c->codes.event_queue_failed;
        pthread_mutex_unlock(&c->mutex);
        return failed_code;
    }
    event *e = c->head;
    if (e) {
        c->head = e->next;
        if (!c->head) c->tail = NULL;
        c->queued_bytes -= e->size;
        c->queued_events--;
        c->current = e;
    }
    int type = e ? e->type : 0;
    paused_stream *paused = take_resumable_locked(c);
    pthread_mutex_unlock(&c->mutex);
    resume_streams(c, paused);
    return type;
}

int32_t moq_connection_pop(connection *c) {
    return moq_connection_pop_wait(c, 0);
}

int64_t moq_connection_event_id(connection *c) { return c->current ? (int64_t)c->current->id : 0; }
int64_t moq_connection_event_code(connection *c) { return c->current ? (int64_t)c->current->code : 0; }
int64_t moq_connection_event_aux(connection *c) { return c->current ? (int64_t)c->current->aux : 0; }
HQUIC moq_connection_event_stream(connection *c) { return c->current ? c->current->stream : NULL; }
moonbit_bytes_t moq_connection_event_data(connection *c) {
    event *e = c->current;
    moonbit_bytes_t data = moonbit_make_bytes_raw((int32_t)e->size);
    if (e->size) memcpy(data, e->data, e->size);
    return data;
}

static void server_write_status(moonbit_bytes_t out, int32_t code, int32_t detail) {
    if (!out) return;
    write_i32_le(out, code);
    write_i32_le((moonbit_bytes_t)((uint8_t *)out + 4), detail);
}

static int32_t check_credential_file(const char *path, int32_t ok,
                                     int32_t missing, int32_t inaccessible,
                                     int32_t not_file, int32_t unreadable,
                                     int32_t *detail) {
    if (!path) {
        *detail = 0;
        return missing;
    }
    struct stat st;
    if (stat(path, &st) != 0) {
        *detail = errno;
        return errno == ENOENT ? missing : inaccessible;
    }
    if (!S_ISREG(st.st_mode)) {
        *detail = 0;
        return not_file;
    }
    if (access(path, R_OK) != 0) {
        *detail = errno;
        return unreadable;
    }
    return ok;
}

static char *copy_cstr(const char *src) {
    size_t len = strlen(src) + 1;
    char *copy = malloc(len);
    if (copy) memcpy(copy, src, len);
    return copy;
}

static int32_t resolve_bind_address(const char *host, uint16_t port,
                                    QUIC_ADDR *out, int32_t *detail,
                                    int32_t prefer_ipv6,
                                    const moq_server_status_codes *codes) {
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    struct addrinfo *res = NULL;
    int rc = getaddrinfo(host, NULL, &hints, &res);
    if (rc != 0) {
        *detail = rc;
        return codes->invalid_host;
    }
    const struct addrinfo *ipv6 = NULL;
    const struct addrinfo *ipv4 = NULL;
    for (const struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        if (ai->ai_family == AF_INET && ai->ai_addrlen >= sizeof(struct sockaddr_in)) {
            ipv4 = ai;
            break;
        }
        if (ai->ai_family == AF_INET6 && ai->ai_addrlen >= sizeof(struct sockaddr_in6) &&
            !ipv6) {
            ipv6 = ai;
        }
    }
    const struct addrinfo *chosen = prefer_ipv6 ? (ipv6 ? ipv6 : ipv4)
                                                : (ipv4 ? ipv4 : ipv6);
    if (!chosen) {
        freeaddrinfo(res);
        *detail = 0;
        return codes->host_no_address;
    }
    memset(out, 0, sizeof(*out));
    if (chosen->ai_family == AF_INET) {
        memcpy(&out->Ipv4, chosen->ai_addr, sizeof(struct sockaddr_in));
        out->Ipv4.sin_family = AF_INET;
        out->Ipv4.sin_port = htons(port);
    } else {
        memcpy(&out->Ipv6, chosen->ai_addr, sizeof(struct sockaddr_in6));
        out->Ipv6.sin6_family = AF_INET6;
        out->Ipv6.sin6_port = htons(port);
    }
    freeaddrinfo(res);
    return codes->ok;
}

static int addr_port(const QUIC_ADDR *addr) {
    if (addr->Ip.sa_family == AF_INET6)
        return (int)ntohs(addr->Ipv6.sin6_port);
    return (int)ntohs(addr->Ipv4.sin_port);
}

static void server_retain(server_state *s) {
    atomic_fetch_add(&s->refs, 1);
}

static void server_state_destroy(server_state *s) {
    if (!s) return;
    if (s->api) {
        if (s->listener) {
            s->api->ListenerClose(s->listener);
            s->listener = NULL;
        }
        if (s->configuration) s->api->ConfigurationClose(s->configuration);
        if (s->registration) s->api->RegistrationClose(s->registration);
        MsQuicClose(s->api);
    }
    free(s->cert_path);
    free(s->key_path);
    free(s->registration_name);
    pthread_cond_destroy(&s->activity_changed);
    pthread_mutex_destroy(&s->mutex);
    free(s);
}

static void server_release(server_state *s) {
    if (!s) return;
    if (atomic_fetch_sub(&s->refs, 1) == 1) server_state_destroy(s);
}

static QUIC_STATUS handle_listener_event(server_state *s,
                                         QUIC_LISTENER_EVENT *event) {
    if (event->Type != QUIC_LISTENER_EVENT_NEW_CONNECTION)
        return QUIC_STATUS_SUCCESS;

    pthread_mutex_lock(&s->mutex);
    if (s->closed) {
        pthread_mutex_unlock(&s->mutex);
        return QUIC_STATUS_ABORTED;
    }
    server_activity_locked(s);
    size_t max_bytes = s->max_queued_bytes;
    unsigned max_events = s->max_queued_events;
    size_t resume_bytes = s->resume_queued_bytes;
    unsigned resume_events = s->resume_queued_events;
    pthread_mutex_unlock(&s->mutex);

    connection *c = connection_alloc();
    if (!c) return QUIC_STATUS_OUT_OF_MEMORY;
    server_retain(s);
    c->api = s->api;
    c->server = s;
    c->owns_endpoint = 0;
    c->max_queued_bytes = max_bytes;
    c->max_queued_events = max_events;
    c->resume_queued_bytes = resume_bytes;
    c->resume_queued_events = resume_events;
    c->codes = s->codes;
    HQUIC conn = event->NEW_CONNECTION.Connection;
    c->connection = conn;

    s->api->SetCallbackHandler(conn, (void *)conn_cb, c);
    QUIC_STATUS status = s->api->ConnectionSetConfiguration(conn, s->configuration);
    if (QUIC_FAILED(status)) {
        /* QUIC_LISTENER_CALLBACK in msquic.h: a failed status rejects the
         * connection and MsQuic owns the event's Connection handle. */
        c->connection = NULL;
        connection_free(c);
        return status;
    }
    c->connection_started = 1;

    pthread_mutex_lock(&s->mutex);
    c->accept_next = NULL;
    if (s->accept_tail) s->accept_tail->accept_next = c;
    else s->accept_head = c;
    s->accept_tail = c;
    server_activity_locked(s);
    pthread_mutex_unlock(&s->mutex);
    return QUIC_STATUS_SUCCESS;
}

static QUIC_STATUS QUIC_API listener_cb(HQUIC listener, void *ctx,
                                        QUIC_LISTENER_EVENT *event) {
    (void)listener;
    server_state *s = ctx;
    server_retain(s);
    QUIC_STATUS status = handle_listener_event(s, event);
    server_release(s);
    return status;
}

server_state *moq_server_listen(
    moonbit_bytes_t cert_path,
    moonbit_bytes_t key_path,
    moonbit_bytes_t host,
    int32_t port,
    moonbit_bytes_t alpn,
    int32_t alpn_len,
    moonbit_bytes_t extra_alpn,
    int32_t extra_alpn_len,
    int32_t max_queued_bytes,
    int32_t max_queued_events,
    int32_t resume_queued_bytes,
    int32_t resume_queued_events,
    int32_t max_peer_bidi_streams,
    int32_t max_peer_unidi_streams,
    int32_t handshake_timeout_ms,
    int32_t idle_timeout_ms,
    int32_t execution_profile_value,
    int32_t send_buffering,
    int32_t datagram_receive,
    int32_t bind_address_family,
    moonbit_bytes_t registration_name,
    moonbit_bytes_t event_codes_bytes,
    int32_t event_codes_len,
    moonbit_bytes_t status_codes_bytes,
    int32_t status_codes_len,
    moonbit_bytes_t status_out) {
    moq_server_status_codes codes;
    if (!moq_read_server_status_codes((const uint8_t *)status_codes_bytes,
                                      status_codes_len, &codes)) {
        server_write_status(status_out, -1, 0);
        return NULL;
    }
    server_write_status(status_out, codes.ok, 0);
    const char *cert = (const char *)cert_path;
    const char *key = (const char *)key_path;
    const char *bind_host = (const char *)host;
    const char *alpn_bytes = (const char *)alpn;
    const char *extra_alpn_bytes = (const char *)extra_alpn;
    moq_event_codes event_kinds;
    if (!cert || !key || !bind_host || !alpn || alpn_len <= 0 ||
        extra_alpn_len < 0 || (!extra_alpn && extra_alpn_len > 0) ||
        !registration_name ||
        !moq_read_event_codes((const uint8_t *)event_codes_bytes,
                              event_codes_len, &event_kinds)) {
        server_write_status(status_out, codes.invalid_argument, 0);
        return NULL;
    }
    int32_t detail = 0;
    int32_t code = check_credential_file(
        cert,
        codes.ok,
        codes.cert_missing,
        codes.cert_inaccessible,
        codes.cert_not_file,
        codes.cert_unreadable,
        &detail);
    if (code != codes.ok) {
        server_write_status(status_out, code, detail);
        return NULL;
    }
    code = check_credential_file(
        key,
        codes.ok,
        codes.key_missing,
        codes.key_inaccessible,
        codes.key_not_file,
        codes.key_unreadable,
        &detail);
    if (code != codes.ok) {
        server_write_status(status_out, code, detail);
        return NULL;
    }
    QUIC_ADDR addr;
    code = resolve_bind_address(bind_host, (uint16_t)port, &addr, &detail,
                                bind_address_family != 0, &codes);
    if (code != codes.ok) {
        server_write_status(status_out, code, detail);
        return NULL;
    }

    server_state *s = calloc(1, sizeof(*s));
    if (!s) {
        server_write_status(status_out, codes.out_of_memory, 0);
        return NULL;
    }
    pthread_mutex_init(&s->mutex, NULL);
    pthread_cond_init(&s->activity_changed, NULL);
    atomic_init(&s->refs, 1);
    s->max_queued_bytes = (size_t)max_queued_bytes;
    s->max_queued_events = (unsigned)max_queued_events;
    s->resume_queued_bytes = (size_t)resume_queued_bytes;
    s->resume_queued_events = (unsigned)resume_queued_events;
    s->codes = event_kinds;
    s->cert_path = copy_cstr(cert);
    s->key_path = copy_cstr(key);
    s->registration_name = copy_cstr((const char *)registration_name);
    if (!s->cert_path || !s->key_path || !s->registration_name) {
        server_write_status(status_out, codes.out_of_memory, 0);
        server_state_destroy(s);
        return NULL;
    }

    QUIC_REGISTRATION_CONFIG reg = {
        s->registration_name,
        execution_profile(execution_profile_value),
    };
    QUIC_BUFFER alpn_bufs[2] = {
        { (uint32_t)alpn_len, (uint8_t *)alpn_bytes },
        { (uint32_t)extra_alpn_len, (uint8_t *)extra_alpn_bytes },
    };
    uint32_t alpn_count = extra_alpn_len > 0 ? 2 : 1;
    QUIC_SETTINGS settings = {
        .IsSet = { .SendBufferingEnabled = 1, .DatagramReceiveEnabled = 1, .PeerBidiStreamCount = 1, .PeerUnidiStreamCount = 1, .HandshakeIdleTimeoutMs = 1, .IdleTimeoutMs = 1 },
        .SendBufferingEnabled = send_buffering ? TRUE : FALSE,
        .DatagramReceiveEnabled = datagram_receive ? TRUE : FALSE,
        .PeerBidiStreamCount = (uint16_t)max_peer_bidi_streams,
        .PeerUnidiStreamCount = (uint16_t)max_peer_unidi_streams,
        .HandshakeIdleTimeoutMs = (uint64_t)handshake_timeout_ms,
        .IdleTimeoutMs = (uint64_t)idle_timeout_ms,
    };
    QUIC_CREDENTIAL_CONFIG cred = {0};
    QUIC_CERTIFICATE_FILE cert_file = {
        .PrivateKeyFile = s->key_path,
        .CertificateFile = s->cert_path,
    };
    cred.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE;
    cred.Flags = QUIC_CREDENTIAL_FLAG_NONE;
    cred.CertificateFile = &cert_file;

    QUIC_STATUS status;
    if (QUIC_FAILED(status = MsQuicOpen2(&s->api))) {
        server_write_status(status_out, codes.msquic_open, (int32_t)status);
        server_state_destroy(s);
        return NULL;
    }
    if (QUIC_FAILED(status = s->api->RegistrationOpen(&reg, &s->registration))) {
        server_write_status(status_out, codes.registration, (int32_t)status);
        server_state_destroy(s);
        return NULL;
    }
    if (QUIC_FAILED(status = s->api->ConfigurationOpen(
            s->registration, alpn_bufs, alpn_count, &settings, sizeof(settings), NULL,
            &s->configuration))) {
        server_write_status(status_out, codes.configuration, (int32_t)status);
        server_state_destroy(s);
        return NULL;
    }
    if (QUIC_FAILED(status = s->api->ConfigurationLoadCredential(s->configuration, &cred))) {
        server_write_status(status_out, codes.credential, (int32_t)status);
        server_state_destroy(s);
        return NULL;
    }
    if (QUIC_FAILED(status = s->api->ListenerOpen(
            s->registration, listener_cb, s, &s->listener))) {
        server_write_status(status_out, codes.listener_open, (int32_t)status);
        server_state_destroy(s);
        return NULL;
    }
    if (QUIC_FAILED(status = s->api->ListenerStart(s->listener, alpn_bufs, alpn_count, &addr))) {
        server_write_status(status_out, codes.listener_start, (int32_t)status);
        server_state_destroy(s);
        return NULL;
    }
    return s;
}

int32_t moq_server_valid(server_state *s) { return s != NULL; }

connection *moq_server_accept(server_state *s, int32_t timeout_ms) {
    if (!s) return NULL;
    server_retain(s);
    connection *result = NULL;
    struct timespec deadline;
    if (timeout_ms > 0) {
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += timeout_ms / 1000;
        deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
        if (deadline.tv_nsec >= 1000000000L) {
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }
    }
    pthread_mutex_lock(&s->mutex);
    while (!s->closed && !s->accept_head) {
        if (timeout_ms == 0) {
            break;
        } else if (timeout_ms < 0) {
            pthread_cond_wait(&s->activity_changed, &s->mutex);
        } else if (pthread_cond_timedwait(&s->activity_changed, &s->mutex, &deadline) != 0) {
            break;
        }
    }
    if (!s->closed && s->accept_head) {
        result = s->accept_head;
        s->accept_head = result->accept_next;
        if (!s->accept_head) s->accept_tail = NULL;
        result->accept_next = NULL;
    }
    pthread_mutex_unlock(&s->mutex);
    server_release(s);
    return result;
}

int64_t moq_server_activity(server_state *s) {
    if (!s) return 0;
    server_retain(s);
    pthread_mutex_lock(&s->mutex);
    uint64_t activity = s->activity;
    pthread_mutex_unlock(&s->mutex);
    server_release(s);
    return (int64_t)activity;
}

int64_t moq_server_wait(server_state *s, int64_t activity_in, int32_t timeout_ms) {
    uint64_t activity = (uint64_t)activity_in;
    if (!s) return activity_in;
    server_retain(s);
    struct timespec deadline;
    if (timeout_ms > 0) {
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += timeout_ms / 1000;
        deadline.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
        if (deadline.tv_nsec >= 1000000000L) {
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }
    }
    pthread_mutex_lock(&s->mutex);
    while (!s->closed && s->activity == activity) {
        if (timeout_ms == 0) {
            break;
        } else if (timeout_ms < 0) {
            pthread_cond_wait(&s->activity_changed, &s->mutex);
        } else if (pthread_cond_timedwait(&s->activity_changed, &s->mutex, &deadline) != 0) {
            break;
        }
    }
    uint64_t current = s->activity;
    pthread_mutex_unlock(&s->mutex);
    server_release(s);
    return (int64_t)current;
}

int32_t moq_server_port(server_state *s) {
    if (!s) return -1;
    server_retain(s);
    int32_t result = -2;
    pthread_mutex_lock(&s->mutex);
    if (s->closed || !s->listener) {
        result = -1;
    } else {
        QUIC_ADDR addr;
        uint32_t len = sizeof(addr);
        if (!QUIC_FAILED(s->api->GetParam(
                s->listener, QUIC_PARAM_LISTENER_LOCAL_ADDRESS, &len, &addr))) {
            result = (int32_t)addr_port(&addr);
        }
    }
    pthread_mutex_unlock(&s->mutex);
    server_release(s);
    return result;
}

void moq_server_close(server_state *s) {
    if (!s) return;
    pthread_mutex_lock(&s->mutex);
    if (s->closed) {
        pthread_mutex_unlock(&s->mutex);
        return;
    }
    s->closed = 1;
    server_activity_locked(s);
    HQUIC listener = s->listener;
    s->listener = NULL;
    pthread_mutex_unlock(&s->mutex);
    if (listener) s->api->ListenerClose(listener);
    connection *queued = NULL;
    pthread_mutex_lock(&s->mutex);
    queued = s->accept_head;
    s->accept_head = s->accept_tail = NULL;
    pthread_mutex_unlock(&s->mutex);
    while (queued) {
        connection *next = queued->accept_next;
        queued->accept_next = NULL;
        connection_free(queued);
        queued = next;
    }
    server_release(s);
}
