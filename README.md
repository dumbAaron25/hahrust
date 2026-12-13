# hahrust

A Rust port of the Hentai@Home client, from the Java client 1.6.6 (build 181)
in [dumbAaron25/hah](https://github.com/dumbAaron25/hah). GPLv3, like the original.

## Status

| Java package / class | Rust | State |
| --- | --- | --- |
| `hath.base` `Settings`, `Out`, `Tools`, `Stats` | `settings`, `out`, `tools`, `stats` | ported |
| `hath.base` `ServerHandler`, `ServerResponse`, `CakeSphere` | `server` | ported |
| `hath.base` `CacheHandler`, `HVFile`, `CachePruner`, ... | `cache` | ported |
| `hath.base` `HTTPServer`, `HTTPSession`, `HTTPResponse`, ... | `http` | ported |
| `hath.base` `FileDownloader`, `GalleryDownloader`, ... | `download` | ported |
| `hath.base` `HentaiAtHomeClient`, `ClientAPI` | `client`, `startup` | ported |
| `hath.gui` (Swing window, tray icon) | `hath-gui` binary (`src/bin/hath-gui`) | ported, feature `gui` / `tray` |

## Build

Command-line client:

    cargo build --release
    ./target/release/hath --port=4444 --cache-dir=/srv/hath/cache

Graphical client (egui window with the stats, the bytes-sent graph, the log, and the
Program / Suspend menus; `tray` adds a system tray icon, and `--silentstart` then starts
hidden in the tray):

    cargo build --release --features gui      # or --features tray
    ./target/release/hath-gui

The `tray` feature uses the D-Bus StatusNotifierItem backend on Linux, so it needs no GTK;
on Windows and macOS it uses the native tray. Without either feature nothing GUI-related is
compiled into the command-line binary.

Settings are passed as `--name=value` (or `--flag` for `true`), with the same names as the
Java client; `-` and `_` are interchangeable.

One setting is new: `--gallery_download_threads=N` (1 to 32, default 4) sets how many files
of a gallery the gallery downloader fetches at the same time. The Java client fetches one at
a time, which is what `--gallery_download_threads=1` does. The download bandwidth limit
(unless `--disable_download_bwm`) applies to all of them together.

## Conventions for porting the rest

- Settings are global: call `hath::settings::client_id()`, `server_time()`, `rpc_server_host()`
  and so on (Java getters in snake_case).
- Log with `tracing::{debug, info, warn, error}!` or `hath::out::*`; both print and log
  in the Java client's format (`2026-12-12T14:00:00Z [info] ...`).
- Fatal errors go through `hath::die_with_error`.
