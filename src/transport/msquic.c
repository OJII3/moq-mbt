#include <moonbit.h>
#include <msquic.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

typedef struct event_batch {
    unsigned remaining;
} event_batch;

typedef struct event {
    struct event *next;
    event_batch *batch;
    int type;
    uint64_t id, code;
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

typedef struct client {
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
    uint16_t max_datagram_length;
    int datagram_send_enabled;
    int connection_started;
    int failed, closed;
} client;

typedef struct stream_ctx {
    client *client;
    uint64_t id;
} stream_ctx;

#define STREAM_ID_UNKNOWN UINT64_MAX

static int get_stream_id(client *c, HQUIC s, uint64_t *id) {
    uint32_t len = sizeof(*id);
    return !QUIC_FAILED(c->api->GetParam(s, QUIC_PARAM_STREAM_ID, &len, id));
}

static int unlink_datagram_locked(client *c, datagram_send *send) {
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

static int push(client *c, int type, uint64_t id, uint64_t code, HQUIC stream, const uint8_t *data, size_t size) {
    pthread_mutex_lock(&c->mutex);
    event *e = c->failed ? NULL : malloc(sizeof(*e) + size);
    if (!e) {
        c->failed = 1;
        pthread_cond_broadcast(&c->event_ready);
        pthread_mutex_unlock(&c->mutex);
        if (c->connection)
            c->api->ConnectionShutdown(c->connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 1);
        return -1;
    }
    *e = (event){ .batch = NULL, .type = type, .id = id, .code = code, .stream = stream, .size = size };
    if (size) memcpy(e->data, data, size);
    if (c->tail) c->tail->next = e; else c->head = e;
    c->tail = e;
    c->queued_bytes += size;
    c->queued_events++;
    int over = c->queued_bytes >= c->max_queued_bytes ||
        c->queued_events >= c->max_queued_events;
    pthread_cond_broadcast(&c->event_ready);
    pthread_mutex_unlock(&c->mutex);
    return over;
}

static int push_receive_batch(client *c, uint64_t id, const QUIC_BUFFER *buffers, uint32_t count) {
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
        if (c->connection)
            c->api->ConnectionShutdown(c->connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 1);
        return -1;
    }
    event_batch *batch = (event_batch *)block;
    batch->remaining = count;
    event *head = NULL, *tail = NULL;
    uint8_t *p = block + header;
    for (uint32_t i = 0; i < count; i++) {
        uint32_t len = buffers[i].Length;
        event *e = (event *)p;
        *e = (event){ .next = NULL, .batch = batch, .type = 2, .id = id, .code = 0, .stream = NULL, .size = len };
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
    return over;
}

/* Stop receive callbacks on one stream until the application drains the
 * shared event queue. The current receive callback still copies its buffers,
 * so the queue may exceed max_queued_bytes by at most that callback. */
static void pause_stream(client *c, HQUIC s) {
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

static void forget_paused_stream(client *c, HQUIC s) {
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

static paused_stream *take_resumable_locked(client *c) {
    if (c->queued_bytes > c->max_queued_bytes / 2 ||
        c->queued_events > c->max_queued_events / 2) {
        return NULL;
    }
    paused_stream *paused = c->paused;
    c->paused = NULL;
    return paused;
}

static void resume_streams(client *c, paused_stream *paused) {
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
    client *c = sc->client;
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
        push(c, 3, id, 0, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_PEER_SEND_ABORTED:
        push(c, 7, id, e->PEER_SEND_ABORTED.ErrorCode, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_PEER_RECEIVE_ABORTED:
        push(c, 9, id, e->PEER_RECEIVE_ABORTED.ErrorCode, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_SEND_COMPLETE:
        free(e->SEND_COMPLETE.ClientContext);
        push(c, 8, id, e->SEND_COMPLETE.Canceled ? 1 : 0, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_SEND_SHUTDOWN_COMPLETE:
        if (e->SEND_SHUTDOWN_COMPLETE.Graceful)
            push(c, 15, id, 0, NULL, NULL, 0);
        break;
    case QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE:
        forget_paused_stream(c, s);
        push(c, 10, id, 0, NULL, NULL, 0);
        free(sc);
        break;
    default:
        break;
    }
    return QUIC_STATUS_SUCCESS;
}

static QUIC_STATUS QUIC_API conn_cb(HQUIC conn, void *ctx, QUIC_CONNECTION_EVENT *e) {
    client *c = ctx;
    switch (e->Type) {
    case QUIC_CONNECTION_EVENT_DATAGRAM_STATE_CHANGED:
        pthread_mutex_lock(&c->mutex);
        c->datagram_send_enabled = e->DATAGRAM_STATE_CHANGED.SendEnabled;
        c->max_datagram_length = e->DATAGRAM_STATE_CHANGED.MaxSendLength;
        pthread_mutex_unlock(&c->mutex);
        push(c, 14, e->DATAGRAM_STATE_CHANGED.SendEnabled,
             e->DATAGRAM_STATE_CHANGED.MaxSendLength, NULL, NULL, 0);
        break;
    case QUIC_CONNECTION_EVENT_DATAGRAM_RECEIVED:
        push(c, 12, 0, 0, NULL,
             e->DATAGRAM_RECEIVED.Buffer->Buffer,
             e->DATAGRAM_RECEIVED.Buffer->Length);
        break;
    case QUIC_CONNECTION_EVENT_DATAGRAM_SEND_STATE_CHANGED:
        {
            datagram_send *send = e->DATAGRAM_SEND_STATE_CHANGED.ClientContext;
            if (send) {
                push(c, 13, send->id, e->DATAGRAM_SEND_STATE_CHANGED.State, NULL, NULL, 0);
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
        push(c, 1, 0, 0, NULL, NULL, 0);
        break;
    }
    case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT:
        push(c, 5, 0, (uint32_t)e->SHUTDOWN_INITIATED_BY_TRANSPORT.Status, NULL, NULL, 0);
        break;
    case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER:
        push(c, 4, 0, e->SHUTDOWN_INITIATED_BY_PEER.ErrorCode, NULL, NULL, 0);
        break;
    case QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE: {
        /* MsQuic will not report final states for sends still owned here.
         * This callback is the last one for the connection, so buffers can be
         * freed safely; MoonBit abandons the matching datagram waiters when it
         * observes the connection-close event. */
        pthread_mutex_lock(&c->mutex);
        datagram_send *pending = c->pending_datagrams;
        c->pending_datagrams = NULL;
        pthread_mutex_unlock(&c->mutex);
        while (pending) {
            datagram_send *next = pending->next;
            free(pending);
            pending = next;
        }
        pthread_mutex_lock(&c->mutex);
        c->closed = 1;
        pthread_cond_broadcast(&c->shutdown_complete);
        pthread_cond_broadcast(&c->event_ready);
        pthread_mutex_unlock(&c->mutex);
        break;
    }
    case QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED: {
        HQUIC stream = e->PEER_STREAM_STARTED.Stream;
        stream_ctx *sc = malloc(sizeof(*sc));
        if (!sc) {
            pthread_mutex_lock(&c->mutex);
            c->failed = 1;
            pthread_cond_broadcast(&c->event_ready);
            pthread_mutex_unlock(&c->mutex);
            c->api->SetCallbackHandler(stream, (void *)stream_cb, NULL);
            if (c->connection)
                c->api->ConnectionShutdown(c->connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 1);
            break;
        }
        sc->client = c;
        sc->id = 0;
        get_stream_id(c, stream, &sc->id);
        c->api->SetCallbackHandler(stream, (void *)stream_cb, sc);
        push(c, 11, sc->id, 0, stream, NULL, 0);
        break;
    }
    default:
        break;
    }
    return QUIC_STATUS_SUCCESS;
}

void moq_sleep_ms(int32_t ms) { if (ms > 0) usleep((useconds_t)ms * 1000); }
int32_t moq_client_valid(client *c) { return c != NULL; }
void moq_client_stream_close(client *c, HQUIC s) {
    if (!c || !s) return;
    forget_paused_stream(c, s);
    c->api->StreamClose(s);
}

int32_t moq_client_orig_dest_cid(client *c, moonbit_bytes_t out, int32_t capacity) {
    if (!c || !c->connection || capacity <= 0) return -1;
    uint32_t len = (uint32_t)capacity;
    if (QUIC_FAILED(c->api->GetParam(c->connection, QUIC_PARAM_CONN_ORIG_DEST_CID, &len, out)))
        return -1;
    return (int32_t)len;
}

int32_t moq_client_negotiated_alpn(client *c, moonbit_bytes_t out, int32_t capacity) {
    if (!c || !c->connection || capacity <= 0) return -1;
    uint32_t len = (uint32_t)capacity;
    if (QUIC_FAILED(c->api->GetParam(c->connection, QUIC_PARAM_TLS_NEGOTIATED_ALPN, &len, out)))
        return -1;
    return (int32_t)len;
}

void moq_client_shutdown(client *c, int64_t code) {
    if (c && c->connection)
        c->api->ConnectionShutdown(c->connection, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, (uint64_t)code & QUIC_UINT62_MAX);
}

int32_t moq_client_shutdown_complete(client *c) {
    if (!c) return 1;
    pthread_mutex_lock(&c->mutex);
    int complete = c->closed;
    pthread_mutex_unlock(&c->mutex);
    return complete;
}

void moq_client_free(client *c) {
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
    if (c->configuration) c->api->ConfigurationClose(c->configuration);
    if (c->registration) c->api->RegistrationClose(c->registration);
    if (c->api) MsQuicClose(c->api);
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
    free(c);
}

client *moq_client_connect(moonbit_bytes_t host, int32_t port, moonbit_bytes_t alpn, int32_t alpn_len, int32_t insecure,
                           int32_t max_queued_bytes, int32_t max_queued_events, int32_t max_streams,
                           int32_t handshake_timeout_ms, int32_t idle_timeout_ms) {
    client *c = calloc(1, sizeof(*c));
    if (!c) return NULL;
    c->max_queued_bytes = (size_t)max_queued_bytes;
    c->max_queued_events = (unsigned)max_queued_events;
    pthread_mutex_init(&c->mutex, NULL);
    pthread_cond_init(&c->shutdown_complete, NULL);
    pthread_cond_init(&c->event_ready, NULL);
    QUIC_REGISTRATION_CONFIG reg = { "moq-mbt", QUIC_EXECUTION_PROFILE_LOW_LATENCY };
    QUIC_BUFFER alpn_buf = { (uint32_t)alpn_len, alpn };
    QUIC_SETTINGS settings = {
        .IsSet = { .SendBufferingEnabled = 1, .DatagramReceiveEnabled = 1, .PeerBidiStreamCount = 1, .PeerUnidiStreamCount = 1, .HandshakeIdleTimeoutMs = 1, .IdleTimeoutMs = 1 },
        .SendBufferingEnabled = FALSE, .DatagramReceiveEnabled = TRUE, .PeerBidiStreamCount = (uint16_t)max_streams, .PeerUnidiStreamCount = (uint16_t)max_streams, .HandshakeIdleTimeoutMs = (uint64_t)handshake_timeout_ms, .IdleTimeoutMs = (uint64_t)idle_timeout_ms,
    };
    QUIC_CREDENTIAL_CONFIG cred = { .Type = QUIC_CREDENTIAL_TYPE_NONE, .Flags = QUIC_CREDENTIAL_FLAG_CLIENT | (insecure ? QUIC_CREDENTIAL_FLAG_NO_CERTIFICATE_VALIDATION : 0) };
    if (QUIC_FAILED(MsQuicOpen2(&c->api)) ||
        QUIC_FAILED(c->api->RegistrationOpen(&reg, &c->registration)) ||
        QUIC_FAILED(c->api->ConfigurationOpen(c->registration, &alpn_buf, 1, &settings, sizeof(settings), NULL, &c->configuration)) ||
        QUIC_FAILED(c->api->ConfigurationLoadCredential(c->configuration, &cred)) ||
        QUIC_FAILED(c->api->ConnectionOpen(c->registration, conn_cb, c, &c->connection))) {
        moq_client_free(c);
        return NULL;
    }
    QUIC_STATUS status = c->api->ConnectionStart(c->connection, c->configuration, QUIC_ADDRESS_FAMILY_UNSPEC, (const char *)host, (uint16_t)port);
    if (QUIC_FAILED(status)) {
        moq_client_free(c);
        return NULL;
    }
    c->connection_started = 1;
    return c;
}

static HQUIC open_stream(client *c, uint32_t flags) {
    stream_ctx *sc = malloc(sizeof(*sc));
    if (!sc) return NULL;
    sc->client = c;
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

HQUIC moq_client_open_uni(client *c) {
    return open_stream(c, QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL);
}

HQUIC moq_client_open_bidi(client *c) {
    return open_stream(c, QUIC_STREAM_OPEN_FLAG_NONE);
}

int64_t moq_client_stream_id(client *c, HQUIC s) {
    uint64_t id = 0;
    return (!c || !s || !get_stream_id(c, s, &id)) ? -1 : (int64_t)id;
}

int32_t moq_client_send(client *c, HQUIC s, moonbit_bytes_t data, int32_t len, int32_t fin) {
    QUIC_BUFFER *buf = malloc(sizeof(*buf) + (size_t)len);
    if (!buf) return -1;
    *buf = (QUIC_BUFFER){ (uint32_t)len, (uint8_t *)(buf + 1) };
    if (len) memcpy(buf->Buffer, data, (size_t)len);
    QUIC_STATUS status = c->api->StreamSend(s, buf, 1, fin ? QUIC_SEND_FLAG_FIN : QUIC_SEND_FLAG_NONE, buf);
    if (QUIC_FAILED(status)) { free(buf); return (int32_t)status; }
    return 0;
}

int32_t moq_client_abort_send(client *c, HQUIC s, int64_t error_code) {
    QUIC_STATUS status = c->api->StreamShutdown(
        s, QUIC_STREAM_SHUTDOWN_FLAG_ABORT_SEND, (uint64_t)error_code);
    return QUIC_FAILED(status) ? (int32_t)status : 0;
}

int32_t moq_client_stop_receiving(client *c, HQUIC s, int64_t error_code) {
    QUIC_STATUS status = c->api->StreamShutdown(
        s, QUIC_STREAM_SHUTDOWN_FLAG_ABORT_RECEIVE, (uint64_t)error_code);
    return QUIC_FAILED(status) ? (int32_t)status : 0;
}

int32_t moq_client_send_datagram(client *c, moonbit_bytes_t data, int32_t len, int64_t id) {
    if (len < 0) return -1;
    pthread_mutex_lock(&c->mutex);
    int enabled = c->datagram_send_enabled;
    uint16_t max_length = c->max_datagram_length;
    pthread_mutex_unlock(&c->mutex);
    if (!enabled) return 1;
    if ((uint32_t)len > max_length) return 2;

    datagram_send *send = malloc(sizeof(*send) + (size_t)len);
    if (!send) return 3;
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
        return (int32_t)status;
    }
    return 0;
}

int64_t moq_client_datagram_state(client *c) {
    pthread_mutex_lock(&c->mutex);
    int64_t state = ((int64_t)c->max_datagram_length << 1) | (c->datagram_send_enabled ? 1 : 0);
    pthread_mutex_unlock(&c->mutex);
    return state;
}

int32_t moq_client_pop_wait(client *c, int32_t timeout_ms) {
    release_event(c->current);
    c->current = NULL;
    pthread_mutex_lock(&c->mutex);
    if (!c->failed && !c->head && !c->closed && timeout_ms > 0) {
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
    if (c->failed) { pthread_mutex_unlock(&c->mutex); return 6; }
    event *e = c->head;
    if (e) {
        c->head = e->next;
        if (!c->head) c->tail = NULL;
        c->queued_bytes -= e->size;
        c->queued_events--;
        c->current = e;
    }
    int type = e ? e->type : (c->closed ? 4 : 0);
    paused_stream *paused = take_resumable_locked(c);
    pthread_mutex_unlock(&c->mutex);
    resume_streams(c, paused);
    return type;
}

int32_t moq_client_pop(client *c) {
    return moq_client_pop_wait(c, 0);
}

int64_t moq_client_event_id(client *c) { return c->current ? (int64_t)c->current->id : 0; }
int64_t moq_client_event_code(client *c) { return c->current ? (int64_t)c->current->code : 0; }
HQUIC moq_client_event_stream(client *c) { return c->current ? c->current->stream : NULL; }
moonbit_bytes_t moq_client_event_data(client *c) {
    event *e = c->current;
    moonbit_bytes_t data = moonbit_make_bytes_raw((int32_t)e->size);
    if (e->size) memcpy(data, e->data, e->size);
    return data;
}
