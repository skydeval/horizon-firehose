# horizon-firehose

[![CI](https://github.com/skydeval/horizon-firehose/actions/workflows/ci.yml/badge.svg)](https://github.com/skydeval/horizon-firehose/actions/workflows/ci.yml) ![Code AI Generated](https://img.shields.io/badge/Code-AI_Generated-blue?style=flat-square&logo=probot&logoColor=white) ![License](https://img.shields.io/badge/license-MIT_OR_Apache--2.0-blue?style=flat-square) ![Rust](https://img.shields.io/badge/rust-1.90+-orange?style=flat-square&logo=rust&logoColor=white)

A Rust-based ATProto firehose consumer with CBOR/CAR decoding, per-relay failover, and publishing to a Redis stream or a built-in WebSocket server.

## Features

- **Firehose to JSON.** Connects to a relay's `com.atproto.sync.subscribeRepos`, decodes CBOR/CAR frames with proto-blue, and publishes `commit`, `identity`, `account`, `handle` and `tombstone` events as JSON.
- **Two outputs.** A Redis stream (the default), or a built-in WebSocket server with client acknowledgements and a durable on-disk outbox, so Redis is optional.
- **Record-type filtering** by NSID.
- **Tracked repos.** Follow a chosen set of accounts instead of the whole network, and add or remove them at runtime through a local HTTP admin API.
- **Backfill.** When a repo is added, its existing records are published first and its live events after, with nothing lost in between. Every entry says whether it is live or backfill.
- **Self-describing deletes.** Every operation carries `collection` and `rkey` next to `path`.
- **Cursors that survive restarts.** Per-relay cursors mean "last event written", so a crash never leaves a gap. Delivery is at-least-once.
- **Relay failover** across a primary and ordered fallbacks.
- **Signature verification** (optional): commit signatures and their operations are checked, including that a commit lists exactly the change it made when it carries `prevData`, and failing events can be left out of the stream.
- **Hardened against hostile input**: frame and repo size limits, nesting and tree-depth guards, panic isolation, restricted fetch targets.
- **Structured logs and metrics**, a distroless non-root image under 50 MiB.

Tracked repos, backfill, the WebSocket output and verification are opt-in. A config written for 0.2.0 keeps working and produces the same stream, apart from three added JSON fields (`live`, `collection`, `rkey`). See the [changelog](CHANGELOG.md).

**Status**: Deployed in parallel-run alongside the existing Python firehose consumer.

## Documentation

- [Deployment](docs/deployment.md): config, running, cursors, metrics, troubleshooting
- [Design](docs/design/README.md): architecture, cursor and relay handling, event format, hardening, review history
- [Retrospective](docs/retrospective/README.md): the story of building it
- [Changelog](CHANGELOG.md)

## Running with Docker

The [Dockerfile](horizon-firehose/Dockerfile) produces a production image on `gcr.io/distroless/cc-debian12:nonroot`: no shell, no package manager, runs as non-root (UID 65532) by default. CI gates the image at ≤ 50 MiB on every push.

### Build

```sh
docker build -t horizon-firehose:local horizon-firehose
```

Everything needed to build and run it lives in [horizon-firehose/](horizon-firehose/), which is also the Docker build context. The build is two-stage. The `rust:1.95-bookworm` builder stage produces a release binary with LTO + strip (both already set in `[profile.release]`). The distroless runtime stage carries only glibc + libssl3 (needed for native-tls, the default TLS path) plus the binary.

### Run

Mount your `config.toml` into `/app/config.toml`:

```sh
docker run --rm \
    -v "$(pwd)/config.toml:/app/config.toml:ro" \
    horizon-firehose:local
```

Override individual fields with the `HORIZON_FIREHOSE_*` env-var schema (see [config.example.toml](horizon-firehose/config.example.toml) for the full list). Common overrides:

```sh
docker run --rm \
    -v "$(pwd)/config.toml:/app/config.toml:ro" \
    -e HORIZON_FIREHOSE_REDIS__URL=redis://host.docker.internal:6379 \
    -e HORIZON_FIREHOSE_LOGGING__LEVEL=debug \
    horizon-firehose:local
```

With tracked repos or the WebSocket output, also mount a writable volume for the state directory (`[state] dir`) and publish the HTTP port if something outside the container needs it; see the [deployment guide](docs/deployment.md#the-state-directory).

On startup you'll see a single `startup_metrics` JSON line listing the resolved relay, fallbacks, Redis host, which optional features are on, and whether `tls_extra_ca_file` loaded (see [hardening](docs/design/hardening.md#tls)). After that the binary idles on the firehose and emits one log line per reconnect / filter drop / XADD batch.

### Shutdown

`SIGTERM` and `SIGINT` drive the [shutdown cascade](docs/design/architecture.md#shutdown) with a 30 s total budget (relay connection → decoder → publisher → cursor flush). Docker's default `docker stop` sends SIGTERM and waits 10 s before escalating to SIGKILL — bump the grace period with `--time 35` if you want the full budget:

```sh
docker stop --time 35 <container>
```

The included [examples/docker-compose.yml](horizon-firehose/examples/docker-compose.yml) sets `stop_grace_period: 35s` for the same reason.

### Docker Compose

[examples/docker-compose.yml](horizon-firehose/examples/docker-compose.yml) wires horizon-firehose against a Redis service on a private compose network. It's reference material — copy it out of `examples/` and adapt to your infrastructure (managed Redis, secret management, log shipping, etc.).

## Working with proto-blue

This project depends on [proto-blue](https://github.com/dollspace-gay/proto-blue) (Doll's comprehensive ATProto Rust SDK), currently pinned by commit SHA because the project hasn't cut tagged releases yet.

To upgrade proto-blue:
1. Find the target commit SHA from the proto-blue repository
2. Update the `rev = "..."` value for all proto-blue dependencies in `horizon-firehose/Cargo.toml`
3. Run `cargo check` from `horizon-firehose/` to verify compatibility
4. Update `.github/expected-proto-blue-sha.txt` to the new SHA (CI's integrity check — see `.github/verify-proto-blue-sha.sh`)
5. Run the full test suite (`cargo test`) before committing the bump
6. Commit `horizon-firehose/Cargo.toml`, `horizon-firehose/Cargo.lock`, and the expected-sha file together. Note the SHA change in the commit message.

When proto-blue publishes tagged releases, this project will switch to tag-based pinning for easier tracking.

## License

MIT OR Apache-2.0
