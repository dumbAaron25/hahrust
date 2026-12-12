# hahrust

A Rust port of the command-line Hentai@Home client, from the Java client 1.6.6 (build 181)
in [dumbAaron25/hah](https://github.com/dumbAaron25/hah). GPLv3, like the original.

## Status

| Java class | Rust module | State |
| --- | --- | --- |
| `Settings`, `InputQueryHandler(CLI)` | `settings` | ported |
| `Out`, `OutListener` | `out` | ported; also a `tracing` layer |
| `Tools` | `tools` | ported |
| everything else (server handler, cache, HTTP server, downloaders, stats) | | not yet |

The binary currently parses settings, creates its directories, starts the logs, loads or asks
for the client login, and then exits.

## Build

    cargo build --release
    ./target/release/hath --port=4444 --cache-dir=/srv/hath/cache

Settings are passed as `--name=value` (or `--flag` for `true`), with the same names as the
Java client; `-` and `_` are interchangeable.

## Conventions for porting the rest

- Settings are global: call `hath::settings::client_id()`, `server_time()`, `rpc_server_host()`
  and so on (Java getters in snake_case).
- Log with `tracing::{debug, info, warn, error}!` or `hath::out::*`; both print and log
  in the Java client's format (`2026-12-12T14:00:00Z [info] ...`).
- Fatal errors go through `hath::die_with_error`.
