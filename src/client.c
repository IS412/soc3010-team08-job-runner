#include "net.h"

#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int request_line(int argc, char **argv, char line[LINE_SIZE])
{
    if (argc < 5)
        return 0;
    const char *verb = argv[3];
    if (strcmp(verb, "submit") == 0) {
        uint64_t timeout, priority = 0;
        if ((argc != 6 && argc != 7) ||
            !number(argv[5], 1, INT_MAX, &timeout) ||
            (argc == 7 && !number(argv[6], 0, 9, &priority)) ||
            !*argv[4] || strlen(argv[4]) > MAX_COMMAND || strchr(argv[4], '\n'))
            return 0;
        snprintf(line, LINE_SIZE, "SUBMIT %u %u %s\n",
                 (unsigned)timeout, (unsigned)priority, argv[4]);
        return 1;
    }
    if (argc != 5 || !*argv[4] || strpbrk(argv[4], "\r\n \t") ||
        strlen(argv[4]) >= ID_SIZE)
        return 0;

    if (!strcmp(verb, "status"))
        snprintf(line, LINE_SIZE, "STATUS %s\n", argv[4]);
    else if (!strcmp(verb, "cancel"))
        snprintf(line, LINE_SIZE, "CANCEL %s\n", argv[4]);
    else if (!strcmp(verb, "fetch"))
        snprintf(line, LINE_SIZE, "FETCH %s\n", argv[4]);
    else
        return 0;
    return 1;
}

static int response(Reader *reader)
{
    char line[LINE_SIZE];
    if (net_line(reader, line, sizeof line) != 1)
        return 1;
    if (strncmp(line, "DATA ", 5) == 0) {
        uint64_t size;
        return !number(line + 5, 0, UINT64_MAX, &size) ||
               net_copy(reader, stdout, size) != 0 || fflush(stdout) == EOF;
    }
    if (strncmp(line, "OK ", 3) == 0) {
        puts(line + 3);
        return 0;
    }
    if (strncmp(line, "UNKNOWN ", 8) == 0) {
        printf("%s UNKNOWN\n", line + 8);
        return 2;
    }
    if (strncmp(line, "FINISHED ", 9) == 0)
        printf("%s ALREADY FINISHED\n", line + 9);
    else if (strncmp(line, "PENDING ", 8) == 0)
        fprintf(stderr, "%s NOT FINISHED\n", line + 8);
    else
        fprintf(stderr, "client: %s\n", line);
    return 1;
}

int main(int argc, char **argv)
{
    char line[LINE_SIZE];
    if (!request_line(argc, argv, line)) {
        fputs("usage: client host port submit command timeout [priority]\n"
              "       client host port status|cancel|fetch id\n", stderr);
        return 1;
    }
    int fd = tcp_connect(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }
    Reader reader = { .fd = fd };
    int result = net_send(fd, line, strlen(line), 500, NULL) == 0 ?
                 response(&reader) : 1;
    close(fd);
    return result;
}
