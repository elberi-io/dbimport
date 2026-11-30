# ADR-0008: Run the servers in the foreground under a service manager

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

The REST server (`restServer`) and the main server (`mainServer`) put
themselves in the background: the REST server through gunicorn
(`daemon=True`) with `uvicorn.workers.UvicornWorker`, the main server
through the `daemons` package (last release 2021-05-21). uvicorn 0.54
warns that `uvicorn.workers` is deprecated. `restServer stop` and
`status` found the server with `ps ax | grep` on its command line, so
`status` reported a server started with `restart` or `noDaemon` as not
running, and the configured pidfile was not used.

Putting a process in the background with fork works only on POSIX
systems. Service managers (systemd on Linux and in WSL 2, Docker,
Kubernetes, Windows service wrappers such as WinSW) all run a program
that stays in the foreground and ends on SIGTERM, and track the process
themselves.

## Decision

We will run both servers in the foreground only and leave starting,
stopping, restarting and status to a service manager; the documentation
gives a systemd unit.

- `restServer run` runs uvicorn directly, without gunicorn: uvicorn's
  own process manager starts `restServer_workers` worker processes and
  ends them on SIGTERM, with TLS from `restServer_keyfile` and
  `restServer_certfile` and 30 seconds for open requests.
- The actions `start`, `stop`, `restart` and `status` end with an error
  that names the systemd unit. `noDaemon` stays as a deprecated alias of
  `run` until a later release.
- Logging is one `dictConfig` that uvicorn applies in every worker:
  stdout and the log files under `logdir`, reopened when logrotate moves
  them.
- The main server follows in its own change (`daemons` goes).

## Alternatives considered

- **Keep gunicorn with the `uvicorn-worker` package** - a new dependency
  and a second process manager, still only on POSIX; uvicorn already
  restarts dead workers.
- **One uvicorn process, workers and TLS in a reverse proxy** - every
  installation would need a proxy.
- **Keep the background actions, fix stop and status with the pidfile** -
  keeps the POSIX-only fork and the `daemons` package, and duplicates
  what a service manager does.

## Consequences

- Positive: one way to run the servers on every service manager; no
  gunicorn and, after the main server change, no `daemons`.
- Positive: `restServer --help` no longer needs the configuration
  database; the start check against it runs before the workers start.
- Negative: operators who used `restServer start` must install the
  systemd unit (or another service manager) when they upgrade.
- Negative: in the foreground every message goes to stdout and to the
  log file; under systemd the journal holds a second copy.
- Negative: uvicorn replaces a worker that died, not one whose event loop
  hangs in a blocking call; gunicorn replaced a worker that did not
  report for 30 seconds.
- Follow-up: the main server (`mainServer`) in the next step of #238.
