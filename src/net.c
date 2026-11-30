#include "net.h"

#include <errno.h>
#include <inttypes.h>
#include <netdb.h>
#include <poll.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

int number(const char *text, uint64_t min, uint64_t max, uint64_t *value)
{
    if (!text || !*text || strspn(text, "0123456789") != strlen(text))
        return 0;
    errno = 0;
    unsigned long long parsed = strtoull(text, NULL, 10);
    if (errno || parsed < min || parsed > max)
        return 0;
    *value = parsed;
    return 1;
}

int parse_id(const char *text, uint64_t *id)
{
    return strncmp(text, "T08-", 4) == 0 && text[4] != '0' &&
           number(text + 4, 1, UINT64_MAX, id);
}

void format_id(char id[ID_SIZE], uint64_t value)
{
    snprintf(id, ID_SIZE, "T08-%" PRIu64, value);
}

int finished(const char *state)
{
    return strcmp(state, "QUEUED") && strcmp(state, "RUNNING");
}

int valid_state(const char *state)
{
    uint64_t value;
    return !finished(state) || strcmp(state, "CANCELLED") == 0 ||
           strcmp(state, "KILLED TIMEOUT") == 0 ||
           (strncmp(state, "DONE ", 5) == 0 &&
            number(state + 5, 0, 255, &value)) ||
           (strncmp(state, "KILLED SIGNAL ", 14) == 0 &&
            number(state + 14, 1, 255, &value));
}

uint64_t monotonic_ms(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000 + (uint64_t)now.tv_nsec / 1000000;
}

static int socket_for(const char *host, const char *port, int listening)
{
    struct addrinfo hints = { .ai_family = listening ? AF_INET : AF_UNSPEC,
        .ai_socktype = SOCK_STREAM, .ai_flags = listening ? AI_PASSIVE : 0 };
    struct addrinfo *addresses;
    if (getaddrinfo(host, port, &hints, &addresses) != 0)
        return -1;

    int fd = -1;
    for (struct addrinfo *a = addresses; a; a = a->ai_next) {
        fd = socket(a->ai_family, a->ai_socktype | SOCK_CLOEXEC, a->ai_protocol);
        if (fd < 0)
            continue;
        if (listening) {
            int reuse = 1;
            setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
            if (bind(fd, a->ai_addr, a->ai_addrlen) == 0 && listen(fd, 128) == 0)
                break;
        } else if (connect(fd, a->ai_addr, a->ai_addrlen) == 0) {
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(addresses);
    return fd;
}

int tcp_connect(const char *host, const char *port)
{
    return socket_for(host, port, 0);
}

int tcp_listen(const char *port)
{
    return socket_for(NULL, port, 1);
}

static int refill(Reader *reader)
{
    if (reader->interrupt_fd > 0) {
        struct pollfd p[] = {
            { .fd = reader->fd, .events = POLLIN },
            { .fd = reader->interrupt_fd, .events = POLLIN }
        };
        int rc;
        do {
            rc = poll(p, 2, -1);
        } while (rc < 0 && errno == EINTR);
        if (rc < 0 || p[1].revents) {
            if (rc >= 0)
                errno = ECANCELED;
            return -1;
        }
    }
    ssize_t n;
    do {
        n = recv(reader->fd, reader->bytes, sizeof reader->bytes, 0);
    } while (n < 0 && errno == EINTR);
    if (n <= 0)
        return (int)n;
    reader->begin = 0;
    reader->end = (size_t)n;
    return 1;
}

int net_line(Reader *reader, char *line, size_t capacity)
{
    size_t size = 0;
    for (;;) {
        if (reader->begin == reader->end) {
            int rc = refill(reader);
            if (rc <= 0)
                return rc == 0 && size == 0 ? 0 : -1;
        }
        unsigned char byte = reader->bytes[reader->begin++];
        if (byte == '\n') {
            line[size] = '\0';
            return 1;
        }
        if (byte == '\0' || size + 1 >= capacity)
            return -1;
        line[size++] = (char)byte;
    }
}

int net_copy(Reader *reader, FILE *dest, uint64_t size)
{
    while (size > 0) {
        if (reader->begin == reader->end && refill(reader) != 1)
            return -1;
        size_t chunk = reader->end - reader->begin;
        if (size < chunk)
            chunk = (size_t)size;
        if (fwrite(reader->bytes + reader->begin, 1, chunk, dest) != chunk)
            return -1;
        reader->begin += chunk;
        size -= chunk;
    }
    return 0;
}

int net_send(int fd, const void *bytes, size_t count, int idle_ms,
             const volatile sig_atomic_t *stop)
{
    const unsigned char *next = bytes;
    uint64_t deadline = monotonic_ms() + (uint64_t)idle_ms;
    while (count) {
        if (stop && *stop)
            return -1;
        ssize_t n = send(fd, next, count, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n > 0) {
            next += n;
            count -= (size_t)n;
            deadline = monotonic_ms() + (uint64_t)idle_ms;
            continue;
        }
        if (n == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR))
            return -1;
        uint64_t now = monotonic_ms();
        if (now >= deadline)
            return -1;
        struct pollfd p = { .fd = fd, .events = POLLOUT };
        int remaining = (int)(deadline - now);
        int rc = poll(&p, 1, remaining > 100 ? 100 : remaining);
        if (rc < 0 && errno != EINTR)
            return -1;
        if (p.revents & (POLLERR | POLLHUP | POLLNVAL))
            return -1;
    }
    return 0;
}

int net_send_file(int fd, FILE *file, uint64_t size,
                  const volatile sig_atomic_t *stop)
{
    char chunk[16384];
    while (size > 0) {
        size_t amount = size < sizeof chunk ? (size_t)size : sizeof chunk;
        if (fread(chunk, 1, amount, file) != amount ||
            net_send(fd, chunk, amount, 500, stop) != 0)
            return -1;
        size -= amount;
    }
    return 0;
}
