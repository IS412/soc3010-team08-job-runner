#define _GNU_SOURCE
#include "journal.h"
#include "net.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/stat.h>

#define STATE_SIZE 32
#define AGING_SECONDS 5

typedef struct Connection Connection;
typedef struct Job Job;

struct Connection {
    unsigned long serial;
    int fd;
    unsigned capacity;
    unsigned busy;
    int usable;
    Connection *next;
};

struct Job {
    uint64_t sequence;
    char id[ID_SIZE];
    unsigned timeout;
    unsigned priority;
    char command[MAX_COMMAND + 1];
    char state[STATE_SIZE];
    uint64_t queued_at;
    Connection *worker;
    int cancel_pending;
    Job *next;
};

static pthread_mutex_t table_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t table_changed = PTHREAD_COND_INITIALIZER;
static Job *jobs;
static Job **tail = &jobs;
static Connection *connections;
static uint64_t last_sequence;
static unsigned long connection_serial;
static int journal_fd;
static int output_dir;
static int stopping;
static int storage_failed;
static volatile sig_atomic_t quit_signal;

static void on_term(int sig)
{
    (void)sig;
    quit_signal = 1;
}

static Job *find_job(uint64_t sequence)
{
    for (Job *job = jobs; job; job = job->next)
        if (job->sequence == sequence)
            return job;
    return NULL;
}

static void set_state(Job *job, const char *state)
{
    snprintf(job->state, sizeof job->state, "%s", state);
    if (!strcmp(state, "QUEUED"))
        job->queued_at = monotonic_ms();
}

static void insert_job(Job *job)
{
    set_state(job, "QUEUED");
    *tail = job;
    tail = &job->next;
    if (job->sequence > last_sequence)
        last_sequence = job->sequence;
}

static Job *new_job(uint64_t sequence, char *arguments)
{
    char *timeout = strsep(&arguments, " ");
    char *priority = strsep(&arguments, " ");
    uint64_t seconds, level;
    if (!number(timeout, 1, INT_MAX, &seconds) ||
        !number(priority, 0, 9, &level) ||
        !arguments || !*arguments || strlen(arguments) > MAX_COMMAND)
        return NULL;
    Job *job = calloc(1, sizeof *job);
    if (!job)
        return NULL;
    job->sequence = sequence;
    format_id(job->id, sequence);
    job->timeout = (unsigned)seconds;
    job->priority = (unsigned)level;
    memcpy(job->command, arguments, strlen(arguments) + 1);
    return job;
}

static void apply(char *record)
{
    char *type = strsep(&record, " ");
    char *id = strsep(&record, " ");
    uint64_t sequence;
    if (!id || !record || !parse_id(id, &sequence))
        return;
    if (!strcmp(type, "SUBMIT") && !find_job(sequence)) {
        Job *job = new_job(sequence, record);
        if (job)
            insert_job(job);
    } else if (!strcmp(type, "STATE") && valid_state(record)) {
        Job *job = find_job(sequence);
        if (job)
            set_state(job, record);
    }
}

static void fail_storage(void)
{
    if (!storage_failed)
        fputs("server: storage failure, stopping before acknowledging changes\n", stderr);
    storage_failed = 1;
    pthread_cond_broadcast(&table_changed);
}

static int append_record(const char *record)
{
    if (storage_failed || journal_append(journal_fd, record) < 0) {
        fail_storage();
        return -1;
    }
    return 0;
}

static int transition(Job *job, const char *state)
{
    char record[JOURNAL_LINE];
    snprintf(record, sizeof record, "STATE %s %s", job->id, state);
    if (append_record(record) < 0)
        return -1;
    set_state(job, state);
    pthread_cond_broadcast(&table_changed);
    return 0;
}

static int recover(void)
{
    int replay = journal_read_open("jobs.log");
    if (replay < 0 && errno != ENOENT)
        return -1;
    char record[JOURNAL_LINE];
    while (journal_next(replay, record, sizeof record) == 1)
        apply(record);
    journal_read_close(replay);

    journal_fd = journal_open("jobs.log");
    if (journal_fd < 0)
        return -1;
    if (mkdir("out", 0700) < 0 && errno != EEXIST)
        return -1;
    output_dir = open("out", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (output_dir < 0)
        return -1;
    int current = open(".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (current < 0)
        return -1;
    int synced = fsync(current);
    close(current);
    if (synced < 0)
        return -1;

    for (Job *job = jobs; job; job = job->next) {
        if (!strcmp(job->state, "RUNNING")) {
            if (transition(job, "QUEUED") < 0)
                return -1;
            printf("server: recovered %s RUNNING -> QUEUED\n", job->id);
        }
    }
    return 0;
}

static unsigned effective_priority(const Job *job, uint64_t now)
{
    uint64_t score = job->priority + (now - job->queued_at) / (AGING_SECONDS * 1000);
    return score > 9 ? 9 : (unsigned)score;
}

static Job *choose_job(unsigned *score)
{
    Job *best = NULL;
    uint64_t now = monotonic_ms();
    for (Job *job = jobs; job; job = job->next) {
        if (strcmp(job->state, "QUEUED"))
            continue;
        unsigned candidate = effective_priority(job, now);
        if (!best || candidate > *score ||
            (candidate == *score && job->sequence < best->sequence)) {
            best = job;
            *score = candidate;
        }
    }
    return best;
}

static Connection *free_worker(void)
{
    for (Connection *c = connections; c; c = c->next)
        if (c->usable && c->busy < c->capacity)
            return c;
    return NULL;
}

static int send_line(int fd, const char *line)
{
    return net_send(fd, line, strlen(line), 250, NULL);
}

static int send_control(Connection *worker, const char *line)
{
    if (worker->usable && send_line(worker->fd, line) == 0)
        return 0;
    worker->usable = 0;
    shutdown(worker->fd, SHUT_RDWR);
    return -1;
}

static void *dispatcher(void *unused)
{
    (void)unused;
    pthread_mutex_lock(&table_mutex);
    while (!stopping && !storage_failed) {
        Connection *worker = free_worker();
        unsigned score = 0;
        Job *job = worker ? choose_job(&score) : NULL;
        if (!job) {
            pthread_cond_wait(&table_changed, &table_mutex);
            continue;
        }
        if (transition(job, "RUNNING") < 0)
            break;
        job->worker = worker;
        worker->busy++;
        char line[LINE_SIZE];
        snprintf(line, sizeof line, "JOB %s %u %s\n",
                 job->id, job->timeout, job->command);
        if (send_control(worker, line) == 0)
            printf("server: sent %s to worker %lu (priority=%u effective=%u)\n",
                   job->id, worker->serial, job->priority, score);

        /* Let client and report threads acquire the table between dispatches. */
        pthread_mutex_unlock(&table_mutex);
        pthread_mutex_lock(&table_mutex);
    }
    pthread_mutex_unlock(&table_mutex);
    return NULL;
}

static int save_output(Job *job, const char *temp)
{
    char path[64];
    snprintf(path, sizeof path, "out/%s", job->id);
    if (rename(temp, path) < 0 || fsync(output_dir) < 0) {
        fail_storage();
        return -1;
    }
    return 0;
}

static int empty_output(Job *job)
{
    char temp[] = "out/.empty-XXXXXX";
    int fd = mkostemp(temp, O_CLOEXEC);
    if (fd < 0) {
        fail_storage();
        return -1;
    }
    int synced = fsync(fd);
    int closed = close(fd);
    if (synced < 0 || closed < 0 || save_output(job, temp) < 0) {
        unlink(temp);
        fail_storage();
        return -1;
    }
    return 0;
}

static void submit(char *args, char response[LINE_SIZE])
{
    Job *job = last_sequence < UINT64_MAX ?
               new_job(last_sequence + 1, args) : NULL;
    if (!job) {
        strcpy(response, "ERROR invalid submit\n");
        return;
    }
    char record[JOURNAL_LINE];
    snprintf(record, sizeof record, "SUBMIT %s %u %u %s",
             job->id, job->timeout, job->priority, job->command);
    if (append_record(record) < 0) {
        strcpy(response, "ERROR storage failure\n");
        free(job);
        return;
    }
    insert_job(job);
    snprintf(response, LINE_SIZE, "OK %s\n", job->id);
    printf("server: accepted %s (timeout=%u priority=%u)\n",
           job->id, job->timeout, job->priority);
    pthread_cond_broadcast(&table_changed);
}

static void cancel(Job *job, char response[LINE_SIZE])
{
    while (job->cancel_pending && !finished(job->state) &&
           !stopping && !storage_failed)
        pthread_cond_wait(&table_changed, &table_mutex);
    if (finished(job->state)) {
        snprintf(response, LINE_SIZE, "FINISHED %s\n", job->id);
        return;
    }
    if (stopping || storage_failed) {
        strcpy(response, "ERROR cancellation interrupted\n");
        return;
    }
    if (!job->worker) {
        if (empty_output(job) == 0)
            transition(job, "CANCELLED");
    } else {
        char line[64];
        job->cancel_pending = 1;
        snprintf(line, sizeof line, "STOP %s\n", job->id);
        send_control(job->worker, line);
        while (!finished(job->state) && !stopping && !storage_failed)
            pthread_cond_wait(&table_changed, &table_mutex);
    }
    if (!strcmp(job->state, "CANCELLED"))
        snprintf(response, LINE_SIZE, "OK %s CANCELLED\n", job->id);
    else
        strcpy(response, "ERROR cancellation interrupted\n");
}

static void fetch(int fd, const char *id)
{
    char path[64];
    char line[128];
    struct stat info;
    snprintf(path, sizeof path, "out/%s", id);
    FILE *file = fopen(path, "re");
    if (!file || fstat(fileno(file), &info) < 0) {
        send_line(fd, "ERROR stored output unavailable\n");
    } else {
        snprintf(line, sizeof line, "DATA %" PRIu64 "\n", (uint64_t)info.st_size);
        if (send_line(fd, line) == 0)
            net_send_file(fd, file, (uint64_t)info.st_size, NULL);
    }
    if (file)
        fclose(file);
}

static void serve_client(Connection *c, char *verb, char *argument)
{
    char response[LINE_SIZE];
    char fetch_id[ID_SIZE] = "";
    pthread_mutex_lock(&table_mutex);
    printf("server: client connected (%lu)\n", c->serial);
    if (stopping || storage_failed) {
        strcpy(response, "ERROR server stopping\n");
    } else if (!strcmp(verb, "SUBMIT")) {
        submit(argument, response);
    } else if (argument && *argument && strlen(argument) < ID_SIZE &&
               !strpbrk(argument, "\r\n \t") &&
               (!strcmp(verb, "STATUS") || !strcmp(verb, "CANCEL") ||
                !strcmp(verb, "FETCH"))) {
        uint64_t sequence;
        Job *job = parse_id(argument, &sequence) ? find_job(sequence) : NULL;
        if (!job)
            snprintf(response, sizeof response, "UNKNOWN %s\n", argument);
        else if (!strcmp(verb, "STATUS"))
            snprintf(response, sizeof response, "OK %s %s\n", job->id, job->state);
        else if (!strcmp(verb, "CANCEL"))
            cancel(job, response);
        else if (!finished(job->state))
            snprintf(response, sizeof response, "PENDING %s\n", job->id);
        else
            strcpy(fetch_id, job->id);
    } else {
        strcpy(response, "ERROR invalid request\n");
    }
    pthread_mutex_unlock(&table_mutex);
    if (*fetch_id)
        fetch(c->fd, fetch_id);
    else
        send_line(c->fd, response);
}

static int report_result(Connection *c, Reader *reader, char *record)
{
    char *verb = strsep(&record, " ");
    char *id = strsep(&record, " ");
    char *bytes = strsep(&record, " ");
    uint64_t sequence, size;
    if (strcmp(verb, "RESULT") || !id || !parse_id(id, &sequence) ||
        !number(bytes, 0, UINT64_MAX, &size) ||
        !record || !valid_state(record) || !finished(record))
        return -1;

    char temp[] = "out/.report-XXXXXX";
    int fd = mkostemp(temp, O_CLOEXEC);
    FILE *file = fd < 0 ? NULL : fdopen(fd, "wb");
    if (!file) {
        if (fd >= 0) {
            close(fd);
            unlink(temp);
        }
        pthread_mutex_lock(&table_mutex);
        fail_storage();
        pthread_mutex_unlock(&table_mutex);
        return -1;
    }
    int copied = net_copy(reader, file, size);
    int synced = copied == 0 && fflush(file) == 0 && fsync(fd) == 0;
    int closed = fclose(file);
    int result = -1;
    pthread_mutex_lock(&table_mutex);
    Job *job = find_job(sequence);
    if (copied == 0 && (!synced || closed != 0))
        fail_storage();
    if (synced && closed == 0 && !stopping && !storage_failed &&
        job && job->worker == c && save_output(job, temp) == 0) {
        const char *state = job->cancel_pending ? "CANCELLED" : record;
        if (transition(job, state) == 0) {
            printf("server: finished %s %s\n", job->id, state);
            job->worker = NULL;
            job->cancel_pending = 0;
            c->busy--;
            result = 0;
        }
    }
    pthread_mutex_unlock(&table_mutex);
    unlink(temp);
    return result;
}

static void disconnect(Connection *c)
{
    pthread_mutex_lock(&table_mutex);
    if (c->capacity) {
        printf("server: worker %lu disconnected\n", c->serial);
        for (Job *job = jobs; job; job = job->next) {
            if (job->worker != c)
                continue;
            job->worker = NULL;
            if (stopping || storage_failed)
                continue;
            if (job->cancel_pending) {
                if (empty_output(job) == 0)
                    transition(job, "CANCELLED");
                job->cancel_pending = 0;
            } else {
                transition(job, "QUEUED");
            }
        }
    }
    Connection **link = &connections;
    while (*link != c)
        link = &(*link)->next;
    *link = c->next;
    close(c->fd);
    free(c);
    pthread_cond_broadcast(&table_changed);
    pthread_mutex_unlock(&table_mutex);
}

static void *connection_thread(void *argument)
{
    Connection *c = argument;
    Reader reader = { .fd = c->fd };
    char line[LINE_SIZE];
    if (net_line(&reader, line, sizeof line) == 1) {
        char *args = line;
        char *verb = strsep(&args, " ");
        if (!strcmp(verb, "WORKER")) {
            uint64_t slots;
            if (number(args, 1, MAX_SLOTS, &slots)) {
                pthread_mutex_lock(&table_mutex);
                c->capacity = (unsigned)slots;
                c->usable = 1;
                printf("server: worker %lu registered K=%u\n", c->serial, c->capacity);
                pthread_cond_broadcast(&table_changed);
                pthread_mutex_unlock(&table_mutex);
                while (net_line(&reader, line, sizeof line) == 1)
                    if (report_result(c, &reader, line) < 0)
                        break;
            } else {
                send_line(c->fd, "ERROR invalid worker capacity\n");
            }
        } else {
            serve_client(c, verb, args);
        }
    }
    disconnect(c);
    return NULL;
}

static void accept_connection(int listener, pthread_attr_t *attributes)
{
    int fd = accept4(listener, NULL, NULL, SOCK_CLOEXEC);
    if (fd < 0)
        return;
    Connection *c = calloc(1, sizeof *c);
    if (!c) {
        close(fd);
        return;
    }
    pthread_mutex_lock(&table_mutex);
    c->fd = fd;
    c->serial = ++connection_serial;
    c->next = connections;
    connections = c;
    pthread_t thread;
    if (pthread_create(&thread, attributes, connection_thread, c) != 0) {
        connections = c->next;
        close(fd);
        free(c);
    }
    pthread_mutex_unlock(&table_mutex);
}

int main(int argc, char **argv)
{
    uint64_t port;
    if (argc != 2 || !number(argv[1], 1, 65535, &port)) {
        fputs("usage: server port\n", stderr);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    struct sigaction action = { .sa_handler = on_term };
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);
    if (recover() < 0) {
        perror("server: recover");
        return 1;
    }
    int listener = tcp_listen(argv[1]);
    if (listener < 0) {
        perror("server: listen");
        return 1;
    }
    pthread_t schedule;
    int result = pthread_create(&schedule, NULL, dispatcher, NULL);
    if (result != 0) {
        fprintf(stderr, "server: dispatcher: %s\n", strerror(result));
        return 1;
    }
    pthread_attr_t attributes;
    pthread_attr_init(&attributes);
    pthread_attr_setdetachstate(&attributes, PTHREAD_CREATE_DETACHED);
    printf("server: listening on port %s\n", argv[1]);
    struct pollfd p = { .fd = listener, .events = POLLIN };
    while (!quit_signal) {
        pthread_mutex_lock(&table_mutex);
        int failed = storage_failed;
        pthread_mutex_unlock(&table_mutex);
        if (failed)
            break;
        int ready = poll(&p, 1, 100);
        if (ready > 0 && (p.revents & POLLIN))
            accept_connection(listener, &attributes);
        else if (ready < 0 && errno != EINTR)
            break;
    }
    close(listener);
    puts("server: shutting down");
    pthread_mutex_lock(&table_mutex);
    stopping = 1;
    for (Connection *c = connections; c; c = c->next)
        shutdown(c->fd, SHUT_RDWR);
    pthread_cond_broadcast(&table_changed);
    while (connections)
        pthread_cond_wait(&table_changed, &table_mutex);
    pthread_mutex_unlock(&table_mutex);
    pthread_join(schedule, NULL);
    pthread_attr_destroy(&attributes);
    close(output_dir);
    close(journal_fd);
    while (jobs) {
        Job *next = jobs->next;
        free(jobs);
        jobs = next;
    }
    return storage_failed ? 1 : 0;
}
