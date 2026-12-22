# Rabbit

Run processes on remote workers and stream their output back to the runner.

```
rabbit run  ──── gRPC ────▶  rabbit worker
  (runner)   ◀── streamed output ──  (executes the command)
```

- The **worker** listens on a TCP port and executes the commands it receives.
- The **runner** (`rabbit run`) picks a worker, sends the command, and prints
  stdout and stderr as they arrive. It exits with the remote exit code.

## Build and test

```sh
make build   # produces bin/rabbit
make test
```

## Worker

```sh
rabbit worker [-u 127.0.0.1:9001] [--token SECRET] [--max-runtime 5m] [--max-jobs 10]
```

| Flag            | Default          | Description                                             |
|-----------------|------------------|---------------------------------------------------------|
| `-u, --url`     | `127.0.0.1:9001` | Address to listen on                                    |
| `--token`       | `$RABBIT_TOKEN`  | Shared secret runners must send                         |
| `--max-runtime` | `5m`             | Kill commands running longer than this (`0` = no limit) |
| `--max-jobs`    | `10`             | How many commands run at the same time (`0` = no limit) |

Commands are killed, together with their child processes, when they exceed
`--max-runtime`, when the runner disconnects, or when the worker stops.

### Concurrency

A worker runs several commands at the same time: every call is served on its
own goroutine and starts its own process, so a long command never blocks the
others. `--max-jobs` is the number of commands that can run at once (default
`10`).

- When all the slots are busy, a new call **waits** in a queue and starts as soon
  as a command ends. Nothing is refused and nothing is run twice.
- Waiting calls are not ordered by anything but arrival, and they use no CPU.
  Running commands share the CPU as the operating system schedules them.
- `--max-runtime` starts when a command gets its slot, not while it waits.
- The worker log tells how long a command ran and, if it had to queue, how long
  it waited for a slot:
  ```
  command ["sleep" "1"] is waiting for a free slot (1 running)
  command ["sleep" "1"] got a slot after waiting 402ms
  command ["sleep" "1"] exited with code 0 after 1.003s (waited 402ms for a slot)
  ```
  The "after" time is the execution only, without the wait.
- A call that is cancelled while it waits (the runner disconnects or presses
  Ctrl-C) never runs.
- While a call waits, the runner receives nothing. Its `--timeout` (the silence
  allowed between two messages) also counts that time, so with long queues raise
  it, or use `--timeout 0`.
- `--max-jobs 0` removes the limit: every command starts at once, which can
  exhaust the CPU or memory of the worker when many arrive together.
- The limit is per worker. With `parallel = N` in a job file the runs are spread
  on the workers at random, so a worker can get more than its share and queue
  the rest.

## Run a single command

```sh
rabbit run -w 10.0.0.1:9001,10.0.0.2:9001 -c 'sh -c "echo hi; ls /tmp"'
```

| Flag            | Default         | Description                                                          |
|-----------------|-----------------|----------------------------------------------------------------------|
| `-w, --workers` |                 | Comma-separated worker addresses; one is picked at random, the others are used as fallback if it is down |
| `-c, --command` |                 | Command line; single/double quotes and backslashes are supported (no shell expansion) |
| `--timeout`     | `10`            | Seconds of *silence* from the worker before giving up (`0` = wait forever) |
| `--token`       | `$RABBIT_TOKEN` | Shared secret expected by the workers; workers without one refuse it |
| `-f, --file`    |                 | TOML job file (see below)                                            |
| `--job`         |                 | With `--file`, run only the job with this name                       |

Stdout and stderr of the remote command go to the runner's stdout and stderr.
The runner exits with the remote command's exit code, or `1` for a runner or
worker error (connection failure, timeout, unauthorized, ...).

## Job files (TOML)

```sh
rabbit run -f rabbit.toml            # all jobs, in file order
rabbit run -f rabbit.toml --job backup
```

### Schema

Top level:

| Key       | Type             | Default | Description                                                            |
|-----------|------------------|---------|------------------------------------------------------------------------|
| `workers` | array of strings |         | Default workers for jobs that don't set their own                      |
| `token`   | string           |         | Shared secret. `"env:VAR"` reads it from the environment (fails if empty) |
| `timeout` | integer          | `10`    | Seconds of silence before giving up (`0` = wait forever)               |
| `[[job]]` | array of tables  |         | At least one job is required                                           |

Each `[[job]]`:

| Key                 | Type             | Default      | Description                                                                 |
|---------------------|------------------|--------------|-----------------------------------------------------------------------------|
| `name`              | string           | `#<index>`   | Used by `--job` and in the report; must be unique                           |
| `command`           | string           | **required** | The program. Without `args`, it is split like a shell line (`"ls -l 'a b'"`) |
| `args`              | array of strings |              | Arguments, passed as-is (no quoting issues). If set, `command` is only the program |
| `times`             | integer          | `1`          | How many times to run the job                                               |
| `parallel`          | integer          | `1`          | Maximum number of runs executing at the same time                           |
| `workers`           | array of strings | top-level    | Workers for this job; each run picks one at random, with fallback           |
| `stdout`            | string           | terminal     | File for the command's stdout                                               |
| `stderr`            | string           | terminal     | File for the command's stderr                                               |
| `append`            | bool             | `false`      | Append to output files instead of truncating them                           |
| `continue_on_error` | bool             | `false`      | Keep going after a failed run instead of stopping                           |

Unknown keys are rejected, so typos fail loudly.

### Output files

- `{n}` in `stdout`/`stderr` is replaced by the run index (1..`times`) and
  `{worker}` by the worker address (`:` and `/` become `_`).
  `stdout = "out/backup-{n}.log"` gives one file per run.
- Without a placeholder, all runs write to the same file. Writes are
  serialised per chunk, so parallel runs don't interleave inside a chunk.
- Missing parent directories are created.
- A file is truncated the first time it is opened (unless `append = true`).
- Using the same path for `stdout` and `stderr` merges the two streams.
- Relative paths are relative to the runner's current directory.

### Failures and exit status

- A run fails on a non-zero exit code or on a runner/worker error.
- After a failure, the remaining runs of that job and the following jobs are
  skipped, unless `continue_on_error = true`.
- The runner exits with the first non-zero remote exit code (in run order), or
  `1` for a runner/worker error.
- A summary line per run is written to stderr:
  `[backup run 2/3 @10.0.0.1:9001] exit 1 (120ms)`.

### Example

```toml
# rabbit.toml
workers = ["10.0.0.1:9001", "10.0.0.2:9001"]
token   = "env:RABBIT_TOKEN"
timeout = 30

[[job]]
name     = "backup"
command  = "tar"
args     = ["czf", "/tmp/b.tgz", "/data"]
times    = 3
parallel = 2
stdout   = "out/backup-{n}.log"
stderr   = "out/backup.err"

[[job]]
name    = "report"
command = "sh -c 'df -h; uptime'"      # split like a shell line
workers = ["10.0.0.2:9001"]            # override the default workers
stdout  = "out/report-{worker}.txt"
append  = true
continue_on_error = true
```

A commented copy is in [`rabbit.example.toml`](rabbit.example.toml).

## gRPC API

Workers serve a gRPC service defined in
[`proto/rabbit/v1/rabbit.proto`](proto/rabbit/v1/rabbit.proto), on the same
address as `--url`:

```proto
service Worker {
  rpc Exec(ExecRequest) returns (stream ExecResponse);
}

message ExecRequest {
  repeated string args = 1;      // program and arguments, no shell
}

message ExecResponse {
  oneof event {
    bytes stdout = 1;            // a chunk of stdout
    bytes stderr = 2;            // a chunk of stderr
    int32 exit_code = 3;         // last message
  }
}
```

One `Exec` call runs one command. The worker streams stdout and stderr as they
are produced, and ends the stream with a single `exit_code` message.

- `args[0]` is executed directly (no shell, so no `~`, `$VAR`, globbing, pipes
  or `&&`); the rest are its arguments, passed as-is.
- stdout and stderr are separate pipes: their messages can arrive in any
  relative order, but the order inside each stream is preserved.
- The exit code is the command's own. A command killed by a signal reports
  `128 + signal` (for example `137` for SIGKILL). A non-zero code is not an
  error: stdout and stderr are still delivered first.
- Failures outside the command are gRPC status codes:

| Code                  | Meaning                                              |
|-----------------------|------------------------------------------------------|
| `UNAUTHENTICATED`     | Wrong or missing token, or a token sent to a worker that has none |
| `INVALID_ARGUMENT`    | Empty command                                        |
| `FAILED_PRECONDITION` | The program could not be started (e.g. not found)    |
| `DEADLINE_EXCEEDED`   | The command ran longer than the worker `--max-runtime` |
| `CANCELLED`           | The caller went away, or the worker is shutting down |

- **Token:** if the worker has one, the call must carry it in the
  `x-rabbit-token` metadata key. It is compared in constant time. The opposite
  is refused too: a call with a token is rejected by a worker that has none
  (`UNAUTHENTICATED`), so you can't think you're talking to a protected worker
  when you aren't.
- **Cancellation:** when the caller cancels the call or disconnects, the worker
  kills the command and its child processes. The same happens when the worker
  stops. `--max-runtime` bounds the whole execution, so it also bounds a runner
  that stays connected but stops reading.

Any gRPC client can call it, for example with `grpcurl`:

```
$ grpcurl -plaintext -proto proto/rabbit/v1/rabbit.proto \
    -H 'x-rabbit-token: SECRET' -d '{"args": ["echo", "hi"]}' \
    127.0.0.1:9001 rabbit.v1.Worker/Exec
```

To regenerate the Go code after changing the `.proto` file, run `make proto`
(needs `protoc`, `protoc-gen-go` and `protoc-gen-go-grpc`).

## Use a worker from Go

The [`pkg/client`](pkg/client) package wraps the API:

```go
import (
	"context"
	"os"
	"time"

	"github.com/boozec/rabbit/pkg/client"
)

c, err := client.New("10.0.0.1:9001",
	client.WithToken(os.Getenv("RABBIT_TOKEN")),
	client.WithIdleTimeout(30*time.Second), // optional
)
if err != nil {
	return err
}
defer c.Close()

code, err := c.Exec(ctx, []string{"ls", "-l", "/tmp"}, os.Stdout, os.Stderr)
if err != nil {
	return err // the worker or the connection failed
}
// code is the exit code of the command, 0 means success
```

- `Exec` writes stdout and stderr to the given writers as they arrive, and
  returns the exit code. A non-zero code is not an error.
- Cancelling `ctx` kills the command on the worker.
- Errors from the worker are gRPC status errors: use `status.Code(err)`.
- `client.ErrUnavailable` means the worker could not be reached, so the command
  was **not** started and you can safely try another worker (`c.Connect(ctx)`
  checks it without running anything).
- `client.ErrIdleTimeout` means the worker was silent for longer than
  `WithIdleTimeout`, including while connecting. The command may have started,
  and it is cancelled.

## Security

- A worker runs **any command** it receives, as the user running the worker.
  It binds to `127.0.0.1` by default, and warns if you listen on another
  address without `--token`.
- The connection is plaintext gRPC and the token travels in a metadata header:
  on untrusted networks, use an SSH tunnel or a VPN. Rabbit has no TLS and no
  command allowlist.
- Prefer `token = "env:VAR"` over a literal token in the file; Rabbit warns if
  a file with a literal token is readable by others.
