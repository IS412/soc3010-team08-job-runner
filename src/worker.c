#define _GNU_SOURCE
#include "net.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

typedef struct {
    char id[ID_SIZE];
    unsigned timeout;
    char command[MAX_COMMAND + 1];
} Assignment;

typedef struct {
    Assignment job;
    int occupied;
    int cancelled;
} Slot;

enum KillReason { NO_KILL, TIMEOUT, CANCEL, SHUTDOWN, CAPTURE_ERROR };

static Slot slots[MAX_SLOTS];
static pthread_mutex_t state_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t send_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static unsigned live_threads;
static unsigned capacity;
static int stopping;
static int server_fd;

static enum KillReason requested_stop(Slot *slot)
{
    pthread_mutex_lock(&state_mutex);
    enum KillReason reason = stopping ? SHUTDOWN :
                             slot->cancelled ? CANCEL : NO_KILL;
    pthread_mutex_unlock(&state_mutex);
    return reason;
}

static void kill_group(pid_t pid)
{
    if (kill(-pid, SIGKILL) < 0 && errno == ESRCH)
        kill(pid, SIGKILL);
}

static pid_t reap(pid_t target, int *status)
{
    pid_t result;
    do {
        result = waitpid(target, status, 0);
    } while (result < 0 && errno == EINTR);
    return result;
}

/* A bounded read leaves time to check cancellation even when output floods. */
static int drain_pipe(int pipe_fd, FILE *output)
{
    char buffer[8192];
    ssize_t n = read(pipe_fd, buffer, sizeof buffer);
    if (n > 0)
        return fwrite(buffer, 1, (size_t)n, output) == (size_t)n ? 1 : -1;
    if (n == 0)
        return 0;
    return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR ? 2 : -1;
}

static int child_exited(pid_t pid)
{
    siginfo_t info = {0};
    int rc = waitid(P_PID, (id_t)pid, &info, WEXITED | WNOHANG | WNOWAIT);
    if (rc < 0)
        return errno == EINTR ? 0 : -1;
    return info.si_pid != 0;
}

static int collect_job(pid_t pid, int pipe_fd, FILE *output, Slot *slot,
                       unsigned timeout, enum KillReason *reason, int *status)
{
    uint64_t deadline = monotonic_ms() + (uint64_t)timeout * 1000;
    struct pollfd stream = { .fd = pipe_fd, .events = POLLIN };
    int capture_ok = 1;
    int exited = 0;

    while (!exited && *reason == NO_KILL) {
        *reason = requested_stop(slot);
        if (*reason != NO_KILL)
            break;
        exited = child_exited(pid);
        if (exited < 0) {
            capture_ok = 0;
            break;
        }
        if (exited)
            break;
        if (monotonic_ms() >= deadline) {
            *reason = TIMEOUT;
            break;
        }
        if (poll(&stream, 1, 25) > 0) {
            int rc = drain_pipe(pipe_fd, output);
            if (rc == 0)
                stream.fd = -1;
            else if (rc < 0) {
                *reason = CAPTURE_ERROR;
                capture_ok = 0;
            }
        }
    }

    /* The shell remains unreaped until its process group has been signaled. */
    kill_group(pid);
    if (reap(pid, status) != pid)
        capture_ok = 0;
    /* The subreaper adopts descendants orphaned by the killed shell. */
    int descendant_status;
    while (reap(-pid, &descendant_status) > 0)
        continue;
    uint64_t drain_until = monotonic_ms() + 150;
    while (capture_ok && stream.fd >= 0) {
        int rc = drain_pipe(pipe_fd, output);
        if (rc <= 0) {
            capture_ok = rc == 0;
            break;
        }
        if (rc == 2) {
            if (monotonic_ms() >= drain_until)
                break;
            poll(&stream, 1, 10);
        }
    }
    return capture_ok ? 0 : -1;
}

static void describe_result(enum KillReason reason, int status, char text[32])
{
    if (reason == TIMEOUT)
        strcpy(text, "KILLED TIMEOUT");
    else if (reason == CANCEL)
        strcpy(text, "CANCELLED");
    else if (reason == SHUTDOWN)
        strcpy(text, "KILLED SIGNAL 9");
    else if (WIFEXITED(status))
        snprintf(text, 32, "DONE %d", WEXITSTATUS(status));
    else
        snprintf(text, 32, "KILLED SIGNAL %d", WTERMSIG(status));
}

static int run_job(const Assignment *job, Slot *slot, FILE *output, char result[32])
{
    enum KillReason reason = requested_stop(slot);
    if (reason != NO_KILL) {
        describe_result(reason, 0, result);
        return 0;
    }
    int channel[2];
    if (pipe2(channel, O_CLOEXEC) < 0)
        return -1;
    if (fcntl(channel[0], F_SETFL, O_NONBLOCK) < 0) {
        close(channel[0]);
        close(channel[1]);
        return -1;
    }

    sigset_t clear;
    sigemptyset(&clear);
    pid_t pid = fork();
    if (pid == 0) {
        close(channel[0]);
        if (setpgid(0, 0) < 0 ||
            dup2(channel[1], STDOUT_FILENO) < 0 ||
            dup2(channel[1], STDERR_FILENO) < 0)
            _exit(126);
        close(channel[1]);
        sigprocmask(SIG_SETMASK, &clear, NULL);
        execl("/bin/sh", "sh", "-c", job->command, (char *)NULL);
        static const char message[] = "worker: cannot exec /bin/sh\n";
        ssize_t ignored = write(STDERR_FILENO, message, sizeof message - 1);
        (void)ignored;
        _exit(127);
    }

    close(channel[1]);
    if (pid < 0) {
        close(channel[0]);
        return -1;
    }
    /* The child also calls setpgid before exec, covering either fork order. */
    setpgid(pid, pid);
    printf("worker: started %s\n", job->id);
    int status = 0;
    int rc = collect_job(pid, channel[0], output, slot, job->timeout,
                         &reason, &status);
    close(channel[0]);
    if (rc < 0)
        return -1;
    describe_result(reason, status, result);
    printf("worker: reaped %s %s\n", job->id, result);
    return 0;
}

static FILE *spool_open(void)
{
    char path[] = "/tmp/team08-output-XXXXXX";
    int fd = mkostemp(path, O_CLOEXEC);
    if (fd < 0)
        return NULL;
    unlink(path);
    FILE *file = fdopen(fd, "w+b");
    if (!file)
        close(fd);
    return file;
}

static int report(const Assignment *job, FILE *output, const char *result)
{
    if (fflush(output) == EOF)
        return -1;
    off_t size = ftello(output);
    if (size < 0 || fseeko(output, 0, SEEK_SET) < 0)
        return -1;
    char line[128];
    snprintf(line, sizeof line, "RESULT %s %" PRIu64 " %s\n",
             job->id, (uint64_t)size, result);
    pthread_mutex_lock(&send_mutex);
    int rc = net_send(server_fd, line, strlen(line), 300, NULL);
    if (rc == 0)
        rc = net_send_file(server_fd, output, (uint64_t)size, NULL);
    if (rc < 0)
        shutdown(server_fd, SHUT_RDWR);
    pthread_mutex_unlock(&send_mutex);
    return rc;
}

static void *slot_main(void *argument)
{
    Slot *slot = argument;
    pthread_mutex_lock(&state_mutex);
    for (;;) {
        while (!slot->occupied && !stopping)
            pthread_cond_wait(&changed, &state_mutex);
        if (!slot->occupied)
            break;
        Assignment job = slot->job;
        pthread_mutex_unlock(&state_mutex);

        char result[32];
        FILE *output = spool_open();
        int ran = output ? run_job(&job, slot, output, result) : -1;

        pthread_mutex_lock(&state_mutex);
        slot->occupied = 0;
        slot->cancelled = 0;
        pthread_mutex_unlock(&state_mutex);

        if (ran < 0 || report(&job, output, result) < 0)
            shutdown(server_fd, SHUT_RDWR);
        if (output)
            fclose(output);
        pthread_mutex_lock(&state_mutex);
    }
    live_threads--;
    pthread_cond_broadcast(&changed);
    pthread_mutex_unlock(&state_mutex);
    return NULL;
}

static int handle_job(char *args)
{
    char *id = strsep(&args, " ");
    char *timeout = strsep(&args, " ");
    uint64_t sequence, seconds;
    if (!id || !parse_id(id, &sequence) ||
        !number(timeout, 1, INT_MAX, &seconds) ||
        !args || !*args || strlen(args) > MAX_COMMAND)
        return -1;
    for (unsigned i = 0; i < capacity; i++) {
        Slot *slot = &slots[i];
        if (!slot->occupied) {
            strcpy(slot->job.id, id);
            strcpy(slot->job.command, args);
            slot->job.timeout = (unsigned)seconds;
            slot->occupied = 1;
            pthread_cond_broadcast(&changed);
            return 0;
        }
    }
    return -1;
}

static int handle_control(char *line)
{
    char *args = line;
    char *verb = strsep(&args, " ");
    pthread_mutex_lock(&state_mutex);
    int rc = -1;
    if (!strcmp(verb, "JOB")) {
        rc = handle_job(args);
    } else if (!strcmp(verb, "STOP") && args) {
        uint64_t sequence;
        if (parse_id(args, &sequence)) {
            for (unsigned i = 0; i < capacity; i++)
                if (slots[i].occupied && !strcmp(args, slots[i].job.id))
                    slots[i].cancelled = 1;
            rc = 0;
        }
    }
    pthread_mutex_unlock(&state_mutex);
    return rc;
}

static void stop_workers(void)
{
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec++;
    deadline.tv_nsec += 400000000;
    if (deadline.tv_nsec >= 1000000000) {
        deadline.tv_sec++;
        deadline.tv_nsec -= 1000000000;
    }

    pthread_mutex_lock(&state_mutex);
    stopping = 1;
    pthread_cond_broadcast(&changed);
    while (live_threads) {
        if (pthread_cond_timedwait(&changed, &state_mutex, &deadline) == ETIMEDOUT) {
            shutdown(server_fd, SHUT_RDWR);
            break;
        }
    }
    pthread_mutex_unlock(&state_mutex);
}

int main(int argc, char **argv)
{
    uint64_t port, requested = 1;
    if ((argc != 3 && argc != 4) || !number(argv[2], 1, 65535, &port) ||
        (argc == 4 && !number(argv[3], 1, MAX_SLOTS, &requested))) {
        fputs("usage: worker host port [K]\n", stderr);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (prctl(PR_SET_CHILD_SUBREAPER, 1) < 0) {
        perror("worker: child subreaper");
        return 1;
    }
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGTERM);
    if (pthread_sigmask(SIG_BLOCK, &signals, NULL) != 0)
        return 1;
    int signal_fd = signalfd(-1, &signals, SFD_CLOEXEC | SFD_NONBLOCK);
    if (signal_fd < 0) {
        perror("worker: signalfd");
        return 1;
    }
    server_fd = tcp_connect(argv[1], argv[2]);
    if (server_fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        close(signal_fd);
        return 1;
    }

    capacity = (unsigned)requested;
    pthread_t threads[MAX_SLOTS];
    unsigned started = 0;
    pthread_mutex_lock(&state_mutex);
    for (; started < capacity; started++) {
        if (pthread_create(&threads[started], NULL, slot_main, &slots[started]) != 0)
            break;
        live_threads++;
    }
    pthread_mutex_unlock(&state_mutex);

    char line[LINE_SIZE];
    snprintf(line, sizeof line, "WORKER %u\n", capacity);
    int ready = started == capacity &&
                net_send(server_fd, line, strlen(line), 300, NULL) == 0;
    if (ready) {
        printf("worker: connected to %s:%s, K=%u\n", argv[1], argv[2], capacity);
        Reader reader = { .fd = server_fd, .interrupt_fd = signal_fd };
        while (net_line(&reader, line, sizeof line) == 1)
            if (handle_control(line) < 0)
                break;
    }
    puts("worker: shutting down");
    stop_workers();
    for (unsigned i = 0; i < started; i++)
        pthread_join(threads[i], NULL);
    close(server_fd);
    close(signal_fd);
    return ready ? 0 : 1;
}
