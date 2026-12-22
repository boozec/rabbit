# Rabbit

Run processes on remote workers and stream their output back to the runner.

```
rabbit run  ──TCP──▶  rabbit worker
  (runner)   ◀─frames─  (executes the command)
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
rabbit worker [-u 127.0.0.1:9001] [--token SECRET] [--max-runtime 5m]
```

| Flag            | Default          | Description                                             |
|-----------------|------------------|---------------------------------------------------------|
| `-u, --url`     | `127.0.0.1:9001` | Address to listen on                                    |
| `--token`       | `$RABBIT_TOKEN`  | Shared secret runners must send                         |
| `--max-runtime` | `5m`             | Kill commands running longer than this (`0` = no limit) |

Commands are killed, together with their child processes, when they exceed
`--max-runtime`, when the runner disconnects, or when the worker stops.

## Run a single command

```sh
rabbit run -w 10.0.0.1:9001,10.0.0.2:9001 -c 'sh -c "echo hi; ls /tmp"'
```

| Flag            | Default         | Description                                                          |
|-----------------|-----------------|----------------------------------------------------------------------|
| `-w, --workers` |                 | Comma-separated worker addresses; one is picked at random, the others are used as fallback if it is down |
| `-c, --command` |                 | Command line; single/double quotes and backslashes are supported (no shell expansion) |
| `--timeout`     | `10`            | Seconds of *silence* from the worker before giving up (`0` = wait forever) |
| `--token`       | `$RABBIT_TOKEN` | Shared secret expected by the workers                                |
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

## Protocol

Rabbit uses a small binary protocol over plain TCP. **One connection runs one
command**: the runner sends a request, the worker streams the result back and
closes the connection.

```
runner                                   worker
  │── request (args, token) ───────────▶│
  │                                      │  check token, start the process
  │◀────────── stdout / stderr frames ───│  (as the process produces output)
  │◀────────── ... ──────────────────────│
  │◀────────── exit frame (or error) ────│
  │                                      │  close connection
```

### Request

```
+----------------+---------------------------+
| length (4 B)   | JSON body (length bytes)  |
| big-endian     |                           |
+----------------+---------------------------+
```

The body is `{"args": ["prog", "arg1", ...], "token": "..."}`.

- `args[0]` is the program, executed directly (no shell, so no `~`, `$VAR`,
  globbing, pipes or `&&`); the rest are its arguments, passed as-is.
- `token` is omitted when the runner has none.
- The body is at most 1 MiB, and the worker waits at most 10 seconds for it.
- The runner sends the request in a single write and nothing afterwards.

### Response

The response is a stream of frames:

```
+----------+----------------+---------------------------+
| type (1) | length (4 B)   | payload (length bytes)    |
|          | big-endian     |                           |
+----------+----------------+---------------------------+
```

| Type | Name   | Payload                      | Meaning                                  |
|------|--------|------------------------------|------------------------------------------|
| `1`  | stdout | raw bytes                    | A chunk of the command's stdout          |
| `2`  | stderr | raw bytes                    | A chunk of the command's stderr          |
| `3`  | exit   | int32 exit code, big-endian  | The command ran and finished: **last frame** |
| `4`  | error  | UTF-8 message                | The command could not run or was stopped: **last frame** |

- Frames are at most 64 KiB; the worker sends output in chunks of up to 32 KiB,
  as soon as it is produced, so nothing is buffered until the end.
- stdout and stderr are separate pipes: their frames can arrive in any relative
  order, but the order inside each stream is preserved.
- Every response ends with exactly one `exit` or one `error` frame. If the
  connection closes without one, the runner reports that the worker closed the
  connection before the command finished.
- The exit code is the command's own. A command killed by a signal reports
  `128 + signal` (for example `137` for SIGKILL). A non-zero code is *not* an
  `error` frame: stdout and stderr are still delivered first.
- `error` frames are for failures outside the command: `unauthorized` (wrong or
  missing token), `empty command`, the program could not be started (for example
  executable not found), or `command timed out after <max-runtime>`.

### Example

`rabbit run -c 'echo hi'` on the wire (hex):

```
runner → worker   00 00 00 16  7b 22 61 72 67 73 22 3a 5b 22 65 63 68 6f 22 2c 22 68 69 22 5d 7d
                  └ 22 bytes ┘  {"args":["echo","hi"]}

worker → runner   01 00 00 00 03  68 69 0a          stdout "hi\n"
                  03 00 00 00 04  00 00 00 00       exit 0
```

### Timeouts and cancellation

- **Runner:** `--timeout` (or `timeout` in the job file) is the maximum
  *silence* between two frames, and also bounds connecting and sending the
  request. A long command that keeps producing output never hits it, but a
  quiet one does: raise it, or use `0` to wait forever.
- **Worker:** `--max-runtime` bounds the whole execution. When it expires, the
  process group is killed and an `error` frame is sent.
- **Disconnects:** the runner sends nothing after the request, so if the worker
  reads anything or sees EOF, the runner has gone away. The worker then kills
  the command and its child processes. The same happens if the runner stops
  reading output for 30 seconds, or when the worker shuts down.

### Authentication

If the worker has a token, the request must carry the same value (compared in
constant time); otherwise the worker answers with an `error` frame
`unauthorized` and does not run anything. The token is sent in plaintext (see
Security below).

## Security

- A worker runs **any command** it receives, as the user running the worker.
  It binds to `127.0.0.1` by default, and warns if you listen on another
  address without `--token`.
- The token is sent in plaintext: on untrusted networks, use an SSH tunnel or
  a VPN. Rabbit has no TLS and no command allowlist.
- Prefer `token = "env:VAR"` over a literal token in the file; Rabbit warns if
  a file with a literal token is readable by others.
