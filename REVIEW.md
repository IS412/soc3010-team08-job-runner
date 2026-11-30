# Team 08 fair review

Samandar Ibroximov is the team contact. Confirm the team leader and component owners before assigning these review tasks.

| Component | Read first | Explain and rehearse |
| --- | --- | --- |
| Protocol and client | `src/client.c` (`request_line`, `response`), `src/net.c` (`net_line`, `net_copy`), and §2 of the report | Show how partial TCP reads become one line, and how EOF before a newline drops a half-submit. Explain why binary fetch uses a byte count. Run unknown ID, fetch before finish, and a result containing a NUL byte. |
| Scheduler and policy | `src/server.c` (`effective_priority`, `choose_job`, `dispatcher`), and `evidence/priority.trace` | Explain the five-second aging rule, FIFO tie-break, and worker slot accounting. Rehearse switching to FIFO by choosing the oldest queued sequence. Explain why strict priority can starve a low-priority job and point to the aging calculation. |
| Worker and limits | `src/worker.c` (`run_job`, `collect_job`, `describe_result`, `stop_workers`) | Draw the pipe ends before and after `fork`. Show `setpgid`, `kill(-pid, SIGKILL)`, and the two reaping paths. Demo `exit 3`, timeout, cancel and worker SIGTERM. Explain how `waitpid` reports a signal and how the worker remembers who requested the kill. |
| Durability and recovery | `src/server.c` (`submit`, `transition`, `apply`, `save_output`, `recover`), and `src/journal.h` | Point to the append before an ID or terminal state is visible. Explain the mutex, the replay order, the torn trailing line and why a job can run twice. Rehearse a restart with one finished job, one running job and one queued job. |
| Operations and report | `Makefile`, `README.md`, `report.pdf`, and `git log` | Build a fresh clone, show the actual demo commit, and reproduce the report trace. Explain the observed test failure and how isolating the trace fixed it. Coordinate GitHub access with the team once the recipients are confirmed. |
| Testing and load | `tests/check.sh`, `evidence/acceptance.txt` | Run all 13 checks and show the source of the eight concurrent clients, the silent socket, the zombie check, and before/after descriptor counts. This is an independent role on a six-person team. Operations owns it for teams of five or fewer. |

The leader owns a technical component in addition to coordinating the meeting, merging work and keeping the report current. Every owner should be able to make a small change to their component live.

## One-to-two-minute fair rehearsal

1. Before the call, build the agreed commit on two Ubuntu laptops or two Ubuntu VMs. On each machine, print `ip a` and `git log -1 --oneline`. Set up screen sharing for both machines and keep cameras on.
2. On machine A start `./server 5000`. On B run `./worker SERVER_IP 5000 1` in one terminal. From another B terminal run the following with A's actual IP.

   ```sh
   C() { ./client SERVER_IP 5000 "$@"; }
   a=$(C submit 'echo hello from worker B' 10)
   C status "$a"
   C fetch "$a"
   b=$(C submit 'sleep 8; echo recovered' 20)
   C status "$b"
   ```

3. While `b` is RUNNING, on A kill the server with `kill -9 <server-pid>`. On B stop the original worker with `kill -TERM <worker-pid>`. Restart A's server from the same directory, show `b` QUEUED, then restart B's worker. Show that `a` still fetches, `b` reaches DONE 0, and both IDs remain queryable.
4. Keep these code locations open for questions. The examiner can request a change or interrupt the demo.

## Check before the fair

- Confirm the team leader and owners, then update the README and PDF together.
- Run the two-machine demo. Saved acceptance evidence is from one Linux host over loopback.
- The fair booking opens December 14–18 and the online fair runs December 21–25, 2026. The course handout requires an eClass upload with a GitHub URL, a ZIP of the same commit, and the PDF. Publishing on GitHub is a separate step.
