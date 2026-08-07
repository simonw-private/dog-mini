# dog-mini

`dog-mini` is a deliberately small process supervisor for Datasette Cloud. It
keeps one stable public HTTP listener while starting, replacing, or restarting
a single fixed child command behind it. Requests that arrive while no healthy
child is available wait in the supervisor instead of failing immediately.

The intended use is switching between exact runtime releases prepared on the
persistent Fly volume. `dog-mini` does not install packages or choose a
release: the separate runtime upgrader builds and smoke-tests a release, then
asks this process to switch to it.

## Running it

```sh
dog-mini [flags] -- /mnt/datasette-runtime/launcher serve
```

The child command and arguments are fixed for the lifetime of `dog-mini`. Each
child receives an ephemeral localhost `PORT`. A selected release is passed as
`DATASETTE_RUNTIME_RELEASE`; that variable is completely omitted for the
initial `current` release so the launcher can use its normal image runtime.
The child is considered ready only when `GET /-/launched` returns a 2xx status.

Flags override their corresponding environment variables:

| Flag | Environment variable | Default |
| --- | --- | --- |
| `-listen` | `DOG_MINI_LISTEN` | `:8000` |
| `-admin-socket` | `DOG_MINI_ADMIN_SOCKET` | `/mnt/datasette-runtime/dog-mini.sock` |
| `-hold-timeout` | `DOG_MINI_HOLD_TIMEOUT` | `30s` |
| `-startup-timeout` | `DOG_MINI_STARTUP_TIMEOUT` | `30s` |
| `-drain-timeout` | `DOG_MINI_DRAIN_TIMEOUT` | `30s` |
| `-stop-timeout` | `DOG_MINI_STOP_TIMEOUT` | `10s` |
| `-idle-suspend-after` | `DOG_MINI_IDLE_SUSPEND_AFTER` | `0` (disabled) |
| `-fly-api-socket` | `DOG_MINI_FLY_API_SOCKET` | `/.fly/api` |
| `-activity-lock` | `DOG_MINI_ACTIVITY_LOCK` | `/mnt/datasette-runtime/upgrade.lock` |

Durations use Go duration syntax, for example `750ms`, `30s`, or `10m`.
Idle suspend also requires Fly's `FLY_APP_NAME` and `FLY_MACHINE_ID` variables.
Logs are structured JSON on standard error.

## HTTP endpoints

The public listener reserves `GET /_dog-mini/ready`. It returns 200 while the
supervisor can accept and hold traffic during startup, a release switch,
recovery, or a Fly suspend call; it returns 503 only after terminal failure or
while stopping. All other paths are reverse-proxied to the active child.

The admin API is available only through the Unix socket. The socket replaces a
stale Unix socket at startup, refuses to overwrite a non-socket path, is set to
mode `0600`, and is removed during a clean shutdown.

```http
GET /v1/status

POST /v1/switch
Content-Type: application/json

{"release":"image"}
```

`release` must be exactly `image` or a 64-character lowercase hexadecimal
digest. The JSON object may not have additional fields or trailing data.
Switches are serialized. During a switch, new requests are held, existing
requests drain, and the old child process group is stopped before the candidate
starts. If draining times out, the switch is aborted, the old child is left
untouched, and held requests resume against it. A candidate must pass
`/-/launched`; if it does not, the previous release is restarted before held
requests are released, and the switch call returns an error.

A successful process stop means the complete process group is confirmed gone,
not merely that its leader exited. Any ambiguous stop or cleanup result is a
terminal supervisor failure: no candidate or rollback is started, traffic
remains held, and the supervisor exits non-zero so Fly can restart the Machine.
This avoids overlapping Datasette or Litestream processes on the same volume.

A switch error is JSON with `"ok":false` and a `candidate_active` boolean. It
is `true` only when the requested release is still the child tracked by the
supervisor (for example, because cleanup could not confirm that it exited).
Callers must preserve that release while it is true; an absent field or an
ambiguous transport failure should be treated conservatively too.

`GET /v1/status` reports the state, active release, child PID and port,
in-flight and held request counts, total forwarded requests, suspend count,
readiness, and the most recent error when present.

## Fly idle suspend

When `-idle-suspend-after` is non-zero, an idle supervisor asks the local Fly
API to suspend its own Machine. The request is sent through the configured Unix
socket with HTTP host `flaps`:

```text
POST /v1/apps/{FLY_APP_NAME}/machines/{FLY_MACHINE_ID}/suspend
```

The child remains alive and traffic is held while this call is in progress, so
the same process continues after the Machine wakes. Any arriving request or
unexpected child exit cancels the suspend call. Independent hold leases ensure
that suspend cleanup cannot release traffic being held for child recovery.
Before suspending, `dog-mini` takes a non-blocking exclusive `flock` on the
activity-lock path; the runtime upgrader holds the same lock for its full
transaction, preventing an upgrade from being suspended midway. A successful
or skipped attempt resets the idle interval.

Set `DOG_MINI_IDLE_SUSPEND_AFTER=0` for Machines that must always run.

## Lifecycle

If the active child exits unexpectedly, `dog-mini` immediately holds traffic,
cancels any suspend attempt, cleans up and confirms the complete old process
group is gone, then restarts the same release. An unexpected loss of either the
public or admin listener is terminal so a broken supervisor cannot remain
running.

Fly injects its own init process, which forwards signals to `dog-mini` and
reaps orphaned descendants. If the same image is run outside Fly, use an init
such as Docker's `--init` rather than running `dog-mini` as an unreaping PID 1.

On SIGINT or SIGTERM, held handlers are immediately failed with 503, the public
listener stops accepting traffic, in-flight requests drain, and the complete
child process group receives SIGTERM. SIGKILL follows after the stop timeout if
necessary.

Run the checks with:

```sh
go test ./...
go test -race ./...
go vet ./...
```
