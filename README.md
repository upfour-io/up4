# up4 CLI

`up4` connects a machine you own to your up4 account. It receives confirmed
up4 events (an incident opened, an incident resolved) over a live stream and
hands each one to a command or a local URL that you configure. up4 never
connects to your machine and never sends it commands; the CLI only listens
and hands over.

**Handlers run under your responsibility.** up4 reports that a handler ran
and how it ended. It does not judge what the handler did.

## Install from source

Requires Go 1.26 or newer. macOS and Linux are supported.

```bash
go install github.com/upfour-io/up4@latest
```

## Log in

Create an API token in up4 under *Settings → API tokens* with the scopes
`runner.stream.read`, `incident.read` and `runner.report.write`, then:

```bash
up4 login
```

The key is read without echo and saved with mode 0600 in your user config
directory (`~/.config/up4` on Linux, `~/Library/Application Support/up4` on
macOS). `up4 login --key-file <file>` reads it from a file, and `UP4_API_KEY`
overrides the saved key. `up4 logout` removes it.

`--api-url` or `UP4_API_URL` points the CLI at another up4 instance; a key
saved for one URL is never sent to another.

## Listen

```bash
up4 config init     # writes a commented example config
up4 config check    # validates it and prints every handler with its limits
up4 listen          # connects and runs handlers
```

At start `up4 listen` prints where each event goes (command or URL) and which
limits apply. Every frame is logged to stderr with a millisecond timestamp;
`--log-file <file>` adds a JSON-lines log. `--dry-run` connects and shows what
would run without running anything.

The CLI reconnects on its own with exponential backoff and jitter, and resumes
from the last event it received if the server still holds it (10 minutes by
default). On connect it receives the open incidents as a snapshot; it never
runs handlers for those. If events were lost while it was offline, it says so
in the log; no handler ran for them.

## Run it as a service

Ready-made files in [`packaging/`](packaging):

| Where | File | Notes |
|---|---|---|
| Linux server | [`systemd/up4.service`](packaging/systemd/up4.service) | System service as user `up4`; key in `/etc/up4/env`, configuration in `/etc/up4/config.yaml` |
| Linux desktop | [`systemd/up4-user.service`](packaging/systemd/up4-user.service) | Runs in your session, so `notify` handlers work; uses the key from `up4 login` |
| macOS | [`launchd/io.upfour.up4.plist`](packaging/launchd/io.upfour.up4.plist) | LaunchAgent in your login session; log in `~/Library/Logs/up4` |
| NAS, Docker | [`Dockerfile`](Dockerfile), [`docker/compose.yaml`](packaging/docker/compose.yaml) | Keep the `/var/lib/up4` volume: it holds the machine ID |

Each file explains its installation at the top. All of them restart up4
after a failure. systemd does not restart it after exit code 3 (key revoked
or missing a scope) or 4 (configuration error); launchd and Docker cannot
tell those apart and retry with a pause.

## Configuration

```yaml
runner_name: agency-nas          # defaults to the hostname
handlers:
  - name: diagnose
    type: exec
    command: ["/opt/agency/bin/record-incident", "--stdin"]
    filters:
      events: [incident.opened]
      clients: [company]         # company-level resources, or client IDs
    max_age: 60s                 # older events are logged, not run
    timeout: 30s
    cooldown: 1m                 # per client, handler and target host
    max_runs_per_hour: 60
    concurrency: 1
    allow_simulated: false       # test events only run when true
    with_context: true           # fetch the incident context first
  - name: workflow
    type: forward
    url: http://127.0.0.1:5678/webhook/up4
    secret_env: UP4_WORKFLOW_SECRET
```

- `exec` runs the argv list without a shell. The package arrives as JSON on
  stdin and in a 0600 file named by `UP4_PACKAGE_FILE`. The environment holds
  only IDs and the event type (`UP4_EVENT_ID`, `UP4_EVENT_TYPE`,
  `UP4_INCIDENT_ID`, `UP4_MONITOR_ID`, `UP4_CLIENT_ID`, `UP4_SIMULATED`,
  `UP4_RUNNER_NAME`). Handler output stays in the local log and is never sent
  to up4.
- `forward` POSTs the package to a URL on this machine or your network
  (loopback, private ranges, and overlay networks such as Tailscale), signed
  with `X-Up4-Signature: t=<unix>,v1=<hex HMAC-SHA256 over "<t>.<body>">`.
- `notify` shows a desktop notification on this machine (macOS, or a Linux
  desktop with `notify-send`). It takes no command or URL, changes nothing
  and therefore runs on every connected machine, also one that only
  observes a client.

```yaml
  - name: desk
    type: notify
    filters:
      events: [incident.opened, incident.resolved]
    allow_simulated: true
```

After each run or skip for an incident the CLI reports the outcome to the
incident timeline (`runner.report.write`). The report never contains handler
output. Events without an incident and test events stay in the local log.
When up4 cannot take a report right away, because the connection dropped or
up4 asks the CLI to slow down, the CLI sends it again later. Handlers keep
running meanwhile.

## Test the setup

```bash
up4 test <monitor-id>
```

Plays a simulated incident on this machine's open `up4 listen`: opened, and
two seconds later resolved. Nobody is alerted, nothing is stored and it costs
nothing. Handlers only run for it when they set `allow_simulated: true`.
`--type incident.resolved` sends a single event instead.

## Everyday commands

These need no `listen`; they use the key's rights.

| Command | What it does | Scope |
|---|---|---|
| `up4 status [--json]` | Monitors and scheduled jobs by state, open incidents | `monitor.read`, `heartbeat.read`, `incident.read` |
| `up4 watch [--interval 10s]` | The same view, refreshed | as `status` |
| `up4 wait <incident-id> [--until resolved\|acknowledged] [--timeout 10m]` | Waits until the incident is resolved; exit 2 on timeout | `incident.read` |
| `up4 incident ack <incident-id>` | Acknowledges an incident | `incident.write` |
| `up4 incident note <incident-id> <text> [--notify]` | Adds a note; `--notify` also sends it to the incident's alert channels | `incident.write` |
| `up4 monitor pause <monitor-id> [--for 30m \| --until <time>]` | Pauses a monitor, optionally only for a while | `monitor.write` |
| `up4 monitor resume <monitor-id>` | Resumes it | `monitor.write` |
| `up4 check <monitor-id> --now [--wait] [--timeout 60s]` | Checks a monitor now from every region; counts as one check execution per region | `monitor.write` |
| `up4 replay <event-id> [--run]` | Shows which handlers would match a recent event; runs them only with `--run` | `runner.stream.read` |
| `up4 incident insight <incident-id> --headline … --point … --basis …` | Adds an assessment to an incident, marked as written by this machine | `incident.insight.write` |
| `up4 version [--check]` | Prints the version; `--check` asks `https://upfour.io/cli/latest.json` whether a newer release exists, without a key. up4 never updates itself | |

A part of `status` the key may not read is named instead of failing the
whole view.

## Scheduled jobs

```bash
up4 run https://app.upfour.io/v1/heartbeat/<slug> -- /usr/local/bin/backup --full
```

`up4 run` starts the command without a shell, on this terminal, and reports
the result to the scheduled job: a check-in when it exits 0, a failed run
with its exit code otherwise. It leaves with the command's own exit code, so
cron and systemd see what they would see without it. The job can be named by
its check-in URL or slug (no API key needed) or by its ID (needs
`heartbeat.read`). The API key is never sent with a check-in.

`up4 heartbeat ping <job> [--fail | --exit-code N]` sends a single check-in.
For a job with a signing secret, set `UP4_HEARTBEAT_SECRET`.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | OK |
| 1 | Checked target down, or the command failed |
| 2 | Timeout |
| 3 | Authentication, missing scope or revoked key |
| 4 | Usage or configuration error |
| 5 | Server or network error after retries |

`up4 run` is the exception: it leaves with the exit code of the command it
ran.

## License

Apache License 2.0, see [LICENSE](LICENSE).
