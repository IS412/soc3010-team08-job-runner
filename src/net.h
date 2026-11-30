#ifndef NET_H
#define NET_H

#include <signal.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#define LINE_SIZE 4096
#define MAX_SLOTS 256
#define MAX_COMMAND 4000
#define ID_SIZE 32

typedef struct {
    int fd;
    int interrupt_fd;
    size_t begin;
    size_t end;
    unsigned char bytes[8192];
} Reader;

int tcp_connect(const char *host, const char *port);
int tcp_listen(const char *port);
int number(const char *text, uint64_t min, uint64_t max, uint64_t *value);
int net_line(Reader *reader, char *line, size_t capacity);
int net_copy(Reader *reader, FILE *dest, uint64_t size);
int net_send(int fd, const void *bytes, size_t count, int idle_ms,
             const volatile sig_atomic_t *stop);
int net_send_file(int fd, FILE *file, uint64_t size,
                  const volatile sig_atomic_t *stop);
uint64_t monotonic_ms(void);
int parse_id(const char *text, uint64_t *id);
void format_id(char id[ID_SIZE], uint64_t value);
int valid_state(const char *state);
int finished(const char *state);

#endif
