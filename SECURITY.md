# Security

## Reporting a vulnerability

Please do not open a public issue. Use the [contact form](https://upfour.io/contact)
with the security topic, or write to hello@upfour.io with "security" in the
subject. Include what you did, what happened and what you expected; a proof
of concept helps but is not required.

We aim to acknowledge within one business day and to tell you what happens
next. Please give us a reasonable window before publishing. The full policy
is on [upfour.io/security](https://upfour.io/security) and in
[security.txt](https://upfour.io/.well-known/security.txt).

## Supported versions

Security fixes for the upfour CLI are free of charge and go into the latest
release. The CLI never updates itself: `up4 version` prints the version you
run, and `up4 version --check` tells you when a newer one is out.

## What the CLI is built to guarantee

Reports that break one of these are in scope:

- upfour never connects to the machine. The CLI opens the connection, receives
  events and hands them to the handlers configured on the machine; it runs
  no command that upfour sends.
- The API key is sent only to the API URL it was saved for, never to a
  check-in URL, a `forward` target or a handler. It is stored with mode 0600.
- Event content never becomes part of a command line or a shell script.
  `exec` handlers get the package on stdin and in a 0600 file; their
  environment holds only IDs and the event type.
- `forward` only reaches loopback, private and overlay network addresses and
  signs every request.
- Handler output stays on the machine; reports to upfour carry only the
  outcome, exit code and timings.
- Old, repeated or simulated events do not start handlers beyond the limits
  in the configuration (max age, cooldown, hourly limit, `allow_simulated`).

Handlers themselves run under the responsibility of whoever configures them.
