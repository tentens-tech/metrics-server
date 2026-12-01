# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project uses [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [1.4.1] - 2026-12-01

### Added

- Fuzz tests for the socket stream, JSON events, `-extra-labels` and the remote write encoder, run in CI and with
  `make fuzz`.

### Changed

- The image runs as UID:GID `1010:1010` instead of `65532:65532`; set another one with
  `--build-arg UID=... --build-arg GID=...`. A named volume created by an older image on the socket directory stays
  owned by `65532` and the new image cannot create its socket there: recreate the volume.

## [1.4.0] - 2026-12-01

First release on GitHub.

### Added

- Push-mode: periodic push to vmagent `/api/v1/import/prometheus` with a final flush on shutdown.
- Push-mode to Prometheus and other remote write receivers (VictoriaMetrics, Mimir, Thanos Receive) with
  Prometheus remote write 1.0, and to the Pushgateway with the text format.
- `-push-format` flag (`auto`, `text`, `remote-write`). The default `auto` uses remote write when the `-vmagent-url`
  path ends with `/api/v1/write` (also `/api/v1/push`, `/api/v1/receive`, `/api/prom/push`) and the text format
  otherwise, so existing vmagent setups are unchanged. Pushgateway URLs (path with `/metrics/job/`) always get the
  text format. `-vmagent-url` keeps its name and default.
- Remote write pushes are retried on `5xx`, `429` and transport errors (3 attempts with exponential backoff within the
  push interval), send stale markers for series that disappear (e.g. after `-metric-clean-up`), carry the metric
  unit in the metadata and identify as `User-Agent: metrics-server/<version>`. Labels the remote write specification
  does not allow are dropped with a rate-limited warning; empty label values are omitted.
- `metrics_server_vmagent_push_retries_total` self-metric.
- `-uds-mode` flag to set the permission bits of the socket files (default `0777`, unchanged behaviour).
- `/health` endpoint, which returns 503 during the shutdown delay, and its alias `/readyz`.
- `/livez` liveness endpoint, which stays 200 during the shutdown delay; the Kubernetes example uses it for the
  liveness probe instead of `/health`.
- `metrics_server_events_dropped_total{reason}` self-metric counting dropped events (`registration_conflict`,
  `invalid_value`, `invalid_buckets`, `malformed`, `oversized`, `panic`).
- Multi-arch container image on `ghcr.io/tentens-tech/metrics-server`, signed with cosign, with SBOM and provenance.
- Unit tests, Docker-based end-to-end tests, CI and security scanning.

### Changed

- Go 1.26 and up-to-date dependencies.
- Module path is `github.com/tentens-tech/metrics-server`.
- Connections are served concurrently (up to 1024), so one idle client no longer blocks the others.
- HTTP server has read, write and idle timeouts.
- Inline `-extra-labels` values may contain colons: `endpoint:host:8429` now gives `endpoint="host:8429"`
  (previously `endpoint="host"`). Check your dashboards if you relied on the old truncation.
- Malformed JSON, unknown `op` values, invalid histogram buckets and negative counter increments are logged
  and dropped instead of being processed or crashing the server. The log of dropped events is rate-limited to one
  message per reason and minute.
- Shutdown drains before the final push: the sockets are closed, connected clients get up to 1s to finish, every
  received event is processed, then push-mode flushes once more (drain bounded to 5s).
- A socket that cannot be created (missing directory, no permission, a file that is not a socket) stops the start
  with exit status 1 and an error naming the socket; previously the server logged it and reported ready.
  Empty and duplicate `-uds-pool` entries are ignored.
- Payloads without a newline are capped at 64 KiB per connection.
- Push-mode counts only `2xx` answers as success and follows only method-preserving redirects (`307`, `308`): a
  `301`, `302` or `303`, which turned the POST into a GET and was counted as success, is now `error_3xx`.
- The version is set at build time (`-ldflags -X github.com/tentens-tech/metrics-server/pkg/pusher.Version=...`); the
  image, `make build` and the release binaries set it.

### Removed

- Loki, OpenSearch and raw data sinks.

### Fixed

- Data races in the shutdown and health state.
- File descriptor leak: accepted connections were never closed.
- Startup hang on a missing `-extra-labels-file-path` file and a panic on a malformed `-extra-labels` entry.
- Panics on `"labels": null` and invalid histogram bucket configurations.
- Spaces around inline `-extra-labels` keys and values are trimmed, as in `-extra-labels-file-path`.
- `metrics_server_processed_metrics_total` no longer counts dropped events or unknown `op` values; those are counted in `metrics_server_events_dropped_total`.
- Shutdown no longer removes a non-socket file at a configured socket path.
- Events with a metric name that is already registered with other label keys (or type, or help) were dropped only the
  first time; later ones updated a collector that was never exported. Every such event is now dropped, counted and
  logged.
- Events written right before `SIGTERM` could be lost in push-mode, because the final push ran before the queued
  events were processed.
- `-metric-clean-up` removed expired series only when a new event arrived; it now runs on its own timer.

[Unreleased]: https://github.com/tentens-tech/metrics-server/compare/v1.4.1...HEAD
[1.4.1]: https://github.com/tentens-tech/metrics-server/compare/v1.4.0...v1.4.1
[1.4.0]: https://github.com/tentens-tech/metrics-server/releases/tag/v1.4.0
