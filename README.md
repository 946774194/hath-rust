# hath-rust
[![Build](../../actions/workflows/build.yml/badge.svg)](../../actions/workflows/build.yml) [![Docker Pulls](https://img.shields.io/docker/pulls/james58899/hath-rust)](https://hub.docker.com/r/james58899/hath-rust)

The unofficial Hentai@Home client written in Rust.

## Install
Read the [Wiki](https://github.com/james58899/hath-rust/wiki/Install)

## Features
### New
Features not included in the official.
* Lower memory usage
* Parallel async cache scan
* Seamless certificate update
* Using ChaCha20 on hardware without AES acceleration
* Send filename to browser[^filename]
* Monitoring endpoints ([wiki](https://github.com/james58899/hath-rust/wiki/Monitoring))
* Strict SNI checking (Default off, may reduce quality)
* Post-quantum cryptography[^pqc]
* HTTP/3 (Experimental)
* Range request and ETag support[^range]
* Managed rclone remote cache mode (Experimental)

### Works
Features that are included in the official and are working.
* Cache and Proxy
* Gallery downloader
* Speed test
* Cache size management
* Logging
* Disk space check
* Download cache files through proxy
* Flood control

### No planned
* HTTP/2[^h2]
* Bandwidth limit

## Managed rclone remote cache (experimental)

`hath-rust` can use a managed `rclone serve http` process as the cache-file
backend. This mode is intended for cache files only and is currently designed
for Google Drive through an existing rclone config.

Example:

```sh
hath-rust \
  --remote-cache-rclone \
  --rclone-config /path/to/rclone.conf \
  --rclone-remote gdrive:hath-cache
```

Relevant flags:

* `--remote-cache-rclone` enables the managed rclone cache backend.
* `--rclone-bin` selects the rclone binary (`rclone` by default).
* `--rclone-config` is required in remote mode. The file must already exist.
* `--rclone-remote` is required in remote mode, for example
  `gdrive:hath-cache`.
* `--rclone-addr` and `--rclone-rc-addr` are optional loopback-only sockets.
  If omitted, hath-rust chooses local loopback ports.
* `--rclone-startup-timeout` controls startup readiness wait time in seconds.
* `--rclone-vfs-cache-dir` optionally points rclone at a scratch cache
  directory; hath-rust does not use this as a persistent cache store.

Remote cache behavior and limits:

* rclone config/OAuth setup is not managed by hath-rust; create and test the
  rclone config separately.
* The rclone HTTP and RC endpoints are restricted to loopback addresses.
* Cache hits are read from managed rclone HTTP and preserve hath-rust ETag,
  content-type and range response handling.
* Cache misses in remote mode are strict: hath-rust downloads the full object to
  a request-scoped temp file, verifies SHA-1, uploads it with `rclone copyto`,
  flushes rclone's VFS directory cache, verifies read-after-write visibility
  through the managed rclone HTTP server, and only then returns a successful
  response. Remote import/read/flush failures return a request failure instead
  of falling back to a persistent local cache.
* Remote imports are bounded inside hath-rust to avoid unbounded `copyto`
  subprocess growth. If the managed rclone process exits after startup,
  hath-rust fails affected cache requests; it does not perform automatic
  rclone restart in this v1 mode.
* Completed cache objects are not stored under `--cache-dir` in remote mode.
  Local temp/data/log directories are still used.
* v1 does not include an OAuth wizard, existing local cache migration,
  multinode consistency, remote quota/LRU cleanup, provider abstraction, or a
  management UI.

Developer verification:

```sh
cargo test
cargo test -- --ignored --nocapture
```

The ignored `rclone` tests are integration tests that require a local `rclone`
binary and start a loopback-only local-backend `rclone serve http` subprocess.

## Platform support
Please refer to the rust website for the platform name: https://doc.rust-lang.org/stable/rustc/platform-support.html

### Tier 1
Main supported platforms.  
Tested in real environments before release.

|          Platform         |
| ------------------------- |
| x86_64-unknown-linux-gnu  |
| x86_64-unknown-linux-musl |

### Tier 2
Secondary supported platforms.  
Due to the lack of hardware or real environment, it was not tested before release, relying on users to report bugs.

|            Platform            |
| ------------------------------ |
| aarch64-unknown-linux-gnu      |
| aarch64-unknown-linux-musl     |
| armv7-unknown-linux-gnueabihf  |
| armv7-unknown-linux-musleabihf |
| x86_64-pc-windows-msvc         |
| i686-pc-windows-msvc           |
| aarch64-pc-windows-msvc        |
| x86_64-apple-darwin            |
| aarch64-apple-darwin           |

### Tier 3
Experimental platform.  
Not guaranteed to work, may break at any time.

|         Platform        |
| ----------------------- |
| aarch64-linux-android   |
| armv7-linux-androideabi |
| i686-linux-android      |
| x86_64-linux-android    |


[^h2]: Multiplexing is useless for H@H, and a large number of connections will take up more system resources.
[^filename]: If the filename is not sent, some browsers may download using the wrong name.
[^pqc]: Support X25519MLKEM768 key agreement
[^range]: Allows the browser to resume interrupted image downloads.
