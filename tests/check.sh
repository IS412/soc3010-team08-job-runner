#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
PORT=${TEST_PORT:-5000}
RUN=$(mktemp -d)
SERVER= WORKER= SILENT=
ROW=setup
cleanup() {
    for pid in "$SILENT" "$WORKER" "$SERVER"; do
        if [[ -n $pid ]]; then
            kill -TERM "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    if [[ -n ${EVIDENCE_DIR:-} ]]; then
        mkdir -p "$EVIDENCE_DIR"
        cp "$RUN"/{server,worker,priority,recovery}.trace "$EVIDENCE_DIR/"
    fi
    rm -rf -- "$RUN"
}
on_failure() {
    printf 'FAIL %s (line %s)\n' "$ROW" "$1" >&2
    tail -n 20 "$RUN"/{server,worker}.trace >&2
}
trap 'on_failure "$LINENO"' ERR
trap cleanup EXIT
touch "$RUN"/{server,worker,priority,recovery}.trace
cd "$RUN"

C() { timeout 4 "$ROOT/client" 127.0.0.1 "$PORT" "$@"; }
pass() { printf 'PASS %s\n' "$ROW"; }
ms() { date +%s%3N; }
await() {
    local max_seconds=$1
    shift
    local stop=$(( $(ms) + max_seconds * 1000 ))
    until "$@"; do
        if (( $(ms) >= stop )); then return 1; fi
        sleep .05
    done
}
start_server() {
    local before
    before=$(grep -c 'server: listening on port' server.trace || true)
    "$ROOT/server" "$PORT" >>server.trace 2>&1 &
    SERVER=$!
    listening() { [[ $(grep -c 'server: listening on port' server.trace || true) -gt $before ]]; }
    await 2 listening
}
start_worker() {
    local slots=${1:-1} before
    before=$(grep -c 'registered K=' server.trace || true)
    "$ROOT/worker" 127.0.0.1 "$PORT" "$slots" >>worker.trace 2>&1 &
    WORKER=$!
    registered() { [[ $(grep -c 'registered K=' server.trace || true) -gt $before ]]; }
    await 2 registered
    grep -Fq "worker: connected to 127.0.0.1:$PORT, K=$slots" worker.trace
}
expect_state() { [[ $(C status "$1") == "$1 $2" ]]; }
done_jobs() {
    local id
    for id; do expect_state "$id" 'DONE 0' || return 1; done
}
job_id() { [[ $1 =~ ^T08-[1-9][0-9]*$ ]]; }
gone() { ! kill -0 "$1" 2>/dev/null; }
no_zombies() {
    [[ -z $(ps -o stat= --ppid "$1" | awk '/^Z/') ]]
}
descriptors() { ls "/proc/$1/fd" | wc -l; }

ROW='01 build and startup'
make -s -C "$ROOT"
for program in server worker client; do [[ -x "$ROOT/$program" ]]; done
start_server
start_worker
pass

ROW='02 submit, status and fetch'
id=$(C submit 'echo hello' 10)
job_id "$id"
await 2 expect_state "$id" 'DONE 0'
printf 'hello\n' >expected
C fetch "$id" | cmp - expected
pass

ROW='03 exit codes and stderr'
a=$(C submit 'exit 3' 10)
b=$(C submit 'ls /nonexistent' 10)
await 2 expect_state "$a" 'DONE 3'
await 2 expect_state "$b" 'DONE 2'
C fetch "$a" >fetched
[[ ! -s fetched ]]
C fetch "$b" >fetched
grep -Fq 'No such file' fetched
pass

ROW='04 timeout kills the process group'
id=$(C submit 'sleep 100' 2)
await 4 expect_state "$id" 'KILLED TIMEOUT'
! pgrep -xf 'sleep 100'
pass

ROW='05 running cancellation'
id=$(C submit 'sleep 30' 60)
await 2 expect_state "$id" RUNNING
sleep .15
[[ $(C cancel "$id") == "$id CANCELLED" ]]
expect_state "$id" CANCELLED
! pgrep -xf 'sleep 30'
pass

ROW='06 worker K=1'
ids=()
for i in {1..3}; do ids+=("$(C submit 'sleep 3' 10)"); done
cutoff=$(( $(ms) + 12000 ))
peak=0
while ! done_jobs "${ids[@]}"; do
    process_count=$(pgrep -xfc 'sleep 3' || true)
    (( process_count <= 1 ))
    if (( process_count > peak )); then peak=$process_count; fi
    (( $(ms) < cutoff ))
    sleep .5
done
(( peak == 1 ))
pass

ROW='07 eight simultaneous clients'
start=$(ms)
submitters=()
for i in {1..8}; do C submit 'sleep 2' 10 >"id.$i" & submitters+=("$!"); done
for pid in "${submitters[@]}"; do wait "$pid"; done
(( $(ms) - start < 2000 ))
mapfile -t ids < <(sort -u id.*)
[[ ${#ids[@]} == 8 ]]
for id in "${ids[@]}"; do job_id "$id"; done
await 25 done_jobs "${ids[@]}"
pass

ROW='08 silent client does not block another submit'
(
    exec 9<>"/dev/tcp/127.0.0.1/$PORT"
    touch silent.ready
    exec sleep 10
) &
SILENT=$!
await 2 test -e silent.ready
start=$(ms)
id=$(C submit 'echo x' 10)
(( $(ms) - start < 2000 ))
job_id "$id"
kill "$SILENT"
wait "$SILENT" 2>/dev/null || true
SILENT=
await 2 done_jobs "$id"
pass

ROW='09 unknown id and exit status'
rc=0
output=$(C status T08-99999) || rc=$?
[[ $output == 'T08-99999 UNKNOWN' && $rc == 2 ]]
pass

ROW='10 no zombie children'
no_zombies "$WORKER"
pass

ROW='11 descriptors return to baseline after 100 jobs'
sleep .1
before_server=$(descriptors "$SERVER")
before_worker=$(descriptors "$WORKER")
for i in {1..100}; do id=$(C submit 'echo hi' 10); done
await 20 done_jobs "$id"
sleep .1
after_server=$(descriptors "$SERVER")
after_worker=$(descriptors "$WORKER")
printf '     server fd %s -> %s, worker fd %s -> %s\n' \
    "$before_server" "$after_server" "$before_worker" "$after_worker"
[[ $before_server == "$after_server" && $before_worker == "$after_worker" ]]
no_zombies "$WORKER"
pass

ROW='12 SIGTERM, final status, and immediate restart'
id=$(C submit 'sleep 30' 60)
await 2 expect_state "$id" RUNNING
await 2 grep -Fq "worker: started $id" worker.trace
kill -TERM "$WORKER"
await 2 gone "$WORKER"
wait "$WORKER"
WORKER=
expect_state "$id" 'KILLED SIGNAL 9'
! pgrep -xf 'sleep 30'
kill -TERM "$SERVER"
await 2 gone "$SERVER"
wait "$SERVER"
SERVER=
start_server
pass

ROW='13 crash recovery'
kill -TERM "$SERVER"
wait "$SERVER"
SERVER=
rm jobs.log
recovery_start=$(( $(wc -l <server.trace) + 1 ))
start_server
start_worker
a=$(C submit 'echo a' 10)
await 2 done_jobs "$a"
b=$(C submit 'sleep 4' 20)
c=$(C submit 'echo c' 10)
await 2 expect_state "$b" RUNNING
expect_state "$c" QUEUED
sleep 1
kill -KILL "$SERVER"
kill -TERM "$WORKER"
wait "$SERVER" 2>/dev/null || true
wait "$WORKER"
SERVER= WORKER=
start_server
expect_state "$a" 'DONE 0'
expect_state "$b" QUEUED
expect_state "$c" QUEUED
start_worker
await 12 done_jobs "$a" "$b" "$c"
[[ $(C fetch "$a") == a && $(C fetch "$c") == c ]]
d=$(C submit 'echo d' 10)
[[ $d != "$a" && $d != "$b" && $d != "$c" ]]
await 2 done_jobs "$d"
tail -n "+$recovery_start" server.trace |
    grep -E "recovered $b|sent ($b|$c) " >recovery.trace
printf 'restored %s and %s; new id %s\n' "$a" "$c" "$d" >>recovery.trace
pass

ROW='extra: queued cancel, pending fetch, and byte-exact binary output'
blocker=$(C submit 'sleep 1' 10)
await 2 expect_state "$blocker" RUNNING
a=$(C submit 'printf never' 10)
rc=0
C fetch "$a" >fetched 2>errors || rc=$?
[[ $rc == 1 && ! -s fetched && $(cat errors) == "$a NOT FINISHED" ]]
[[ $(C cancel "$a") == "$a CANCELLED" ]]
rc=0
output=$(C cancel "$a") || rc=$?
[[ $rc == 1 && $output == "$a ALREADY FINISHED" ]]
C fetch "$a" >fetched
[[ ! -s fetched ]]
b=$(C submit "printf 'a\\000b\\377'" 10)
await 3 done_jobs "$b"
printf 'a\000b\377' >expected
C fetch "$b" | cmp - expected
pass

ROW='extra: priority ordering and aging'
trace_start=$(( $(wc -l <server.trace) + 1 ))
blocker=$(C submit 'sleep 6' 10)
await 2 expect_state "$blocker" RUNNING
old=$(C submit 'echo aged' 10 8)
fifo=$(C submit 'echo default' 10)
sleep 5.15
high=$(C submit 'echo priority-nine' 10 9)
await 4 done_jobs "$old" "$fifo" "$high"
tail -n "+$trace_start" server.trace |
    grep -E "sent ($old|$fifo|$high) " >priority.trace
mapfile -t order < <(awk '{print $3}' priority.trace)
[[ ${order[*]} == "$old $high $fifo" ]]
grep -Fq 'priority=8 effective=9' priority.trace
cat priority.trace
pass

ROW='extra: worker K=2 and multi-chunk output'
kill -TERM "$WORKER"
wait "$WORKER"
WORKER=
start_worker 2
a=$(C submit 'sleep 1' 10)
b=$(C submit 'sleep 1' 10)
await 2 expect_state "$a" RUNNING
await 2 expect_state "$b" RUNNING
await 4 done_jobs "$a" "$b"
a=$(C submit 'head -c 131072 /dev/zero' 10)
await 4 done_jobs "$a"
head -c 131072 /dev/zero >expected
C fetch "$a" | cmp - expected
pass

ROW='extra: normalizing a zero-padded timeout'
zeroes=$(printf '%04090d' 10)
id=$(C submit 'echo padded' "$zeroes")
await 2 done_jobs "$id"
[[ $(C fetch "$id") == padded ]]
pass
