#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <moonbit.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

/* Small POSIX primitives for TLS material files, secure randomness, and the
 * certificate fingerprint HTTP listener. Policy and protocol handling stay in
 * MoonBit; these helpers only perform the system calls and report raw
 * outcomes. */

#define MOQ_FILE_STATUS_OK 0
#define MOQ_FILE_STATUS_OPEN 1
#define MOQ_FILE_STATUS_STAT 2
#define MOQ_FILE_STATUS_NOT_REGULAR 3
#define MOQ_FILE_STATUS_TOO_LARGE 4
#define MOQ_FILE_STATUS_READ 5
#define MOQ_FILE_STATUS_OUT_OF_MEMORY 6
#define MOQ_FILE_STATUS_WRITE 7

static void moq_write_i32(moonbit_bytes_t out, int32_t value) {
    if (!out) return;
    uint8_t *p = (uint8_t *)out;
    uint32_t v = (uint32_t)value;
    p[0] = (uint8_t)(v & 0xff);
    p[1] = (uint8_t)((v >> 8) & 0xff);
    p[2] = (uint8_t)((v >> 16) & 0xff);
    p[3] = (uint8_t)((v >> 24) & 0xff);
}

static void moq_write_file_status(moonbit_bytes_t out, int32_t code, int32_t detail) {
    if (!out) return;
    moq_write_i32(out, code);
    moq_write_i32((moonbit_bytes_t)((uint8_t *)out + 4), detail);
}

static int moq_set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

moonbit_bytes_t moq_file_read(moonbit_bytes_t path, int32_t max_bytes, int32_t initial_capacity, moonbit_bytes_t status_out) {
    moq_write_file_status(status_out, MOQ_FILE_STATUS_OK, 0);
    if (!path || max_bytes < 0) {
        moq_write_file_status(status_out, MOQ_FILE_STATUS_OPEN, EINVAL);
        return moonbit_make_bytes(0, 0);
    }
    int fd = open((const char *)path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        moq_write_file_status(status_out, MOQ_FILE_STATUS_OPEN, errno);
        return moonbit_make_bytes(0, 0);
    }
    struct stat st;
    if (fstat(fd, &st) != 0) {
        int err = errno;
        close(fd);
        moq_write_file_status(status_out, MOQ_FILE_STATUS_STAT, err);
        return moonbit_make_bytes(0, 0);
    }
    if (!S_ISREG(st.st_mode)) {
        close(fd);
        moq_write_file_status(status_out, MOQ_FILE_STATUS_NOT_REGULAR, 0);
        return moonbit_make_bytes(0, 0);
    }
    if (st.st_size > (off_t)max_bytes) {
        close(fd);
        moq_write_file_status(status_out, MOQ_FILE_STATUS_TOO_LARGE, 0);
        return moonbit_make_bytes(0, 0);
    }
    size_t initial = initial_capacity > 0 ? (size_t)initial_capacity : 1;
    size_t cap = st.st_size > 0 ? (size_t)st.st_size : initial;
    if (cap > (size_t)max_bytes) cap = (size_t)max_bytes;
    size_t len = 0;
    uint8_t *buffer = malloc(cap > 0 ? cap : 1);
    if (!buffer) {
        close(fd);
        moq_write_file_status(status_out, MOQ_FILE_STATUS_OUT_OF_MEMORY, 0);
        return moonbit_make_bytes(0, 0);
    }
    for (;;) {
        if (len == cap) {
            if (cap >= (size_t)max_bytes) {
                free(buffer);
                close(fd);
                moq_write_file_status(status_out, MOQ_FILE_STATUS_TOO_LARGE, 0);
                return moonbit_make_bytes(0, 0);
            }
            size_t next = cap ? cap * 2 : initial;
            if (next > (size_t)max_bytes) next = (size_t)max_bytes;
            uint8_t *grown = realloc(buffer, next);
            if (!grown) {
                free(buffer);
                close(fd);
                moq_write_file_status(status_out, MOQ_FILE_STATUS_OUT_OF_MEMORY, 0);
                return moonbit_make_bytes(0, 0);
            }
            buffer = grown;
            cap = next;
        }
        ssize_t n = read(fd, buffer + len, cap - len);
        if (n < 0) {
            if (errno == EINTR) continue;
            int err = errno;
            free(buffer);
            close(fd);
            moq_write_file_status(status_out, MOQ_FILE_STATUS_READ, err);
            return moonbit_make_bytes(0, 0);
        }
        if (n == 0) break;
        len += (size_t)n;
    }
    close(fd);
    moonbit_bytes_t result = moonbit_make_bytes((int32_t)len, 0);
    if (len) memcpy(result, buffer, len);
    free(buffer);
    return result;
}

moonbit_bytes_t moq_file_write_temp(
    moonbit_bytes_t prefix,
    moonbit_bytes_t data,
    int32_t len,
    int32_t mode,
    moonbit_bytes_t status_out) {
    moq_write_file_status(status_out, MOQ_FILE_STATUS_OK, 0);
    if (!prefix || !data || len < 0 || mode < 0) {
        moq_write_file_status(status_out, MOQ_FILE_STATUS_OPEN, EINVAL);
        return moonbit_make_bytes(0, 0);
    }
    const char *tmpdir = getenv("TMPDIR");
    if (!tmpdir || !*tmpdir) tmpdir = "/tmp";
    const char *name = (const char *)prefix;
    size_t tmpdir_len = strlen(tmpdir);
    size_t name_len = strlen(name);
    size_t template_len = tmpdir_len + 1 + name_len + 6 + 1;
    char *template = malloc(template_len);
    if (!template) {
        moq_write_file_status(status_out, MOQ_FILE_STATUS_OUT_OF_MEMORY, 0);
        return moonbit_make_bytes(0, 0);
    }
    memcpy(template, tmpdir, tmpdir_len);
    template[tmpdir_len] = '/';
    memcpy(template + tmpdir_len + 1, name, name_len);
    memcpy(template + tmpdir_len + 1 + name_len, "XXXXXX", 6);
    template[template_len - 1] = '\0';
    int fd = mkstemp(template);
    if (fd < 0) {
        int err = errno;
        free(template);
        moq_write_file_status(status_out, MOQ_FILE_STATUS_OPEN, err);
        return moonbit_make_bytes(0, 0);
    }
    int fd_flags = fcntl(fd, F_GETFD, 0);
    if (fd_flags >= 0) fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC);
    if (fchmod(fd, (mode_t)mode) != 0) {
        int err = errno;
        close(fd);
        unlink(template);
        free(template);
        moq_write_file_status(status_out, MOQ_FILE_STATUS_OPEN, err);
        return moonbit_make_bytes(0, 0);
    }
    size_t written = 0;
    while (written < (size_t)len) {
        ssize_t n = write(fd, data + written, (size_t)len - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            int err = errno;
            close(fd);
            unlink(template);
            free(template);
            moq_write_file_status(status_out, MOQ_FILE_STATUS_WRITE, err);
            return moonbit_make_bytes(0, 0);
        }
        written += (size_t)n;
    }
    if (close(fd) != 0) {
        int err = errno;
        unlink(template);
        free(template);
        moq_write_file_status(status_out, MOQ_FILE_STATUS_WRITE, err);
        return moonbit_make_bytes(0, 0);
    }
    size_t path_len = strlen(template);
    moonbit_bytes_t path = moonbit_make_bytes((int32_t)path_len, 0);
    memcpy(path, template, path_len);
    free(template);
    return path;
}

int32_t moq_file_remove(moonbit_bytes_t path) {
    if (!path) return EINVAL;
    return unlink((const char *)path) == 0 ? 0 : errno;
}

int32_t moq_secure_random(moonbit_bytes_t out, int32_t len) {
    if (!out || len < 0) return EINVAL;
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd < 0) return errno;
    int32_t offset = 0;
    while (offset < len) {
        ssize_t n = read(fd, out + offset, (size_t)(len - offset));
        if (n < 0) {
            if (errno == EINTR) continue;
            int err = errno;
            close(fd);
            return err;
        }
        if (n == 0) {
            close(fd);
            return EIO;
        }
        offset += (int32_t)n;
    }
    close(fd);
    return 0;
}

uint64_t moq_unix_time_seconds(void) {
    time_t now = time(NULL);
    return now > 0 ? (uint64_t)now : 0;
}

/* Minimal nonblocking TCP listener/stream used by CertificateHttpServer. */

typedef struct moq_tcp_listener {
    int fd;
    int32_t port;
} moq_tcp_listener;

typedef struct moq_tcp_stream {
    int fd;
} moq_tcp_stream;

#define MOQ_TCP_STATUS_OK 0
#define MOQ_TCP_STATUS_RESOLVE 1
#define MOQ_TCP_STATUS_BIND 2

moq_tcp_listener *moq_tcp_listen(moonbit_bytes_t host, int32_t port, int32_t backlog, moonbit_bytes_t status_out) {
    moq_write_file_status(status_out, MOQ_TCP_STATUS_OK, 0);
    if (port < 0 || port > 65535 || backlog <= 0) {
        moq_write_file_status(status_out, MOQ_TCP_STATUS_RESOLVE, EINVAL);
        return NULL;
    }
    const char *host_str = host ? (const char *)host : NULL;
    if (host_str && !*host_str) host_str = NULL;
    struct addrinfo hints;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    char port_text[16];
    snprintf(port_text, sizeof(port_text), "%d", (int)port);
    struct addrinfo *resolved = NULL;
    int gai = getaddrinfo(host_str, port_text, &hints, &resolved);
    if (gai != 0) {
        moq_write_file_status(status_out, MOQ_TCP_STATUS_RESOLVE, gai);
        return NULL;
    }
    int last_error = 0;
    for (struct addrinfo *ai = resolved; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) {
            last_error = errno;
            continue;
        }
        int one = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        if (bind(fd, ai->ai_addr, ai->ai_addrlen) != 0) {
            last_error = errno;
            close(fd);
            continue;
        }
        if (listen(fd, (int)backlog) != 0) {
            last_error = errno;
            close(fd);
            continue;
        }
        if (moq_set_nonblocking(fd) != 0) {
            last_error = errno;
            close(fd);
            continue;
        }
        int fd_flags = fcntl(fd, F_GETFD, 0);
        if (fd_flags >= 0) fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC);
        struct sockaddr_storage addr;
        socklen_t addr_len = sizeof(addr);
        int32_t bound_port = port;
        if (getsockname(fd, (struct sockaddr *)&addr, &addr_len) == 0) {
            if (addr.ss_family == AF_INET) {
                bound_port = ntohs(((struct sockaddr_in *)&addr)->sin_port);
            } else if (addr.ss_family == AF_INET6) {
                bound_port = ntohs(((struct sockaddr_in6 *)&addr)->sin6_port);
            }
        }
        freeaddrinfo(resolved);
        moq_tcp_listener *listener = malloc(sizeof(*listener));
        if (!listener) {
            close(fd);
            moq_write_file_status(status_out, MOQ_TCP_STATUS_BIND, ENOMEM);
            return NULL;
        }
        listener->fd = fd;
        listener->port = bound_port;
        return listener;
    }
    freeaddrinfo(resolved);
    moq_write_file_status(status_out, MOQ_TCP_STATUS_BIND, last_error);
    return NULL;
}

int32_t moq_tcp_listener_valid(moq_tcp_listener *listener) {
    return listener != NULL;
}

int32_t moq_tcp_listener_port(moq_tcp_listener *listener) {
    return listener ? listener->port : -1;
}

moq_tcp_stream *moq_tcp_try_accept(moq_tcp_listener *l) {
    if (!l) return NULL;
    int fd;
    do {
        fd = accept(l->fd, NULL, NULL);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0) return NULL;
    if (moq_set_nonblocking(fd) != 0) {
        close(fd);
        return NULL;
    }
    int fd_flags = fcntl(fd, F_GETFD, 0);
    if (fd_flags >= 0) fcntl(fd, F_SETFD, fd_flags | FD_CLOEXEC);
#ifdef SO_NOSIGPIPE
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
    moq_tcp_stream *stream = malloc(sizeof(*stream));
    if (!stream) {
        close(fd);
        return NULL;
    }
    stream->fd = fd;
    return stream;
}

int32_t moq_tcp_stream_valid(moq_tcp_stream *stream) {
    return stream != NULL;
}

int32_t moq_tcp_read(moq_tcp_stream *s, moonbit_bytes_t out, int32_t capacity) {
    if (!s || !out || capacity <= 0) return -2;
    ssize_t n;
    do {
        n = recv(s->fd, out, (size_t)capacity, 0);
    } while (n < 0 && errno == EINTR);
    if (n > 0) return (int32_t)n;
    if (n == 0) return 0;
    if (errno == EAGAIN || errno == EWOULDBLOCK) return -1;
    return -2;
}

int32_t moq_tcp_write(moq_tcp_stream *s, moonbit_bytes_t data, int32_t offset, int32_t len) {
    if (!s || !data || offset < 0 || len <= 0) return -2;
#ifdef MSG_NOSIGNAL
    int flags = MSG_NOSIGNAL;
#else
    int flags = 0;
#endif
    ssize_t n;
    do {
        n = send(s->fd, data + offset, (size_t)len, flags);
    } while (n < 0 && errno == EINTR);
    if (n > 0) return (int32_t)n;
    if (n == 0) return -2;
    if (errno == EAGAIN || errno == EWOULDBLOCK) return -1;
    return -2;
}

void moq_tcp_stream_close(moq_tcp_stream *s) {
    if (!s) return;
    close(s->fd);
    free(s);
}

void moq_tcp_listener_close(moq_tcp_listener *l) {
    if (!l) return;
    close(l->fd);
    free(l);
}
