# Tests

```sh
make test                  # unit tests: race detector, writes coverage.out
make lint                  # golangci-lint
make e2e                   # end-to-end tests in docker (about 2 minutes)
make e2e SUITES="pull push"  # selected e2e suites
test/e2e/run.sh -l         # list the e2e suites
```

## Unit tests

`go test -race ./...` (what `make test` runs). They live next to the code in
`pkg/` and cover parsing, the metric registry, the UDS listeners, pull mode and
push mode against an `httptest` server. Needs only Go.

## End-to-end tests

[`e2e/run.sh`](e2e/run.sh) tests the real docker image the way it is deployed. Needs docker, bash and
network access to pull base images. It works on Linux and on Docker Desktop for macOS.

What it does:

1. Builds the image from [`deployment/docker/Dockerfile`](../deployment/docker/Dockerfile) (`metrics-server:e2e`) and a
   tools image ([`e2e/tools.Dockerfile`](e2e/tools.Dockerfile): `socat`, `curl` and the fake vmagent). The `prometheus`
   and `pushgateway` suites also pull `prom/prometheus` and `prom/pushgateway`, pinned by digest in `run.sh`
   (`PROM_IMG`, `PGW_IMG`; Dependabot does not update them).
2. For every case starts the server like in production (read-only root filesystem, non-root, `--cap-drop ALL`,
   `no-new-privileges`) together with a *tools* container. The tools container stands for the application: it shares the
   network namespace and the socket volume with the server, writes events with `socat` and reads `/metrics` with `curl`,
   just like a sidecar pair in a pod.
3. Asserts on the `/metrics` page, the logs, the exit code and the files in the socket volume.
4. Removes everything on exit (containers, volumes, network), also on failure or Ctrl-C.

Sockets live in **named volumes**: Unix sockets don't work in bind mounts on Docker Desktop for macOS.

### Suites

| Suite | What it checks |
| --- | --- |
| `image` | non-root uid, OCI labels, no shell, default socket in a writable volume under a read-only root filesystem |
| `pull` | counters (accumulation, label sets, help/type), gauges (overwrite, negative), several events per write, an event split across two writes of one connection, `/health`, self-metrics |
| `histograms` | linear buckets (`buckets`, `bucket_width`, `bucket_start`), default buckets, exponential buckets (`bucket_min`/`bucket_max` and `bucket_factor`), `bucket_custom`, bucket config taken from the first observation |
| `labels` | `-extra-labels` and `-extra-labels-file-path` on counters, gauges and histograms; extra labels override event labels |
| `pool` | `-uds` plus `-uds-pool` sockets, repeated and parallel clients |
| `malformed` | garbage, invalid and truncated JSON, binary data, empty and huge lines, unknown `op`: the server keeps running and processes the next valid event |
| `shutdown` | SIGTERM with `-shutdown-delay` (`/health` is 503 meanwhile), exit code 0, sockets removed; SIGINT |
| `restart` | a stale socket left by a SIGKILL does not stop the next start |
| `push` | push mode (`-remote`, `-vmagent-url`) against a fake vmagent: payload content (counter, gauge, histogram, extra labels, help/type), POST path and content type, repeated pushes, no `/metrics` in push mode, explicit `-push-format=text` and `remote-write`, an invalid `-push-format`, final flush on SIGTERM, a vmagent that rejects pushes |
| `prometheus` | push mode with remote write into a real Prometheus (`--web.enable-remote-write-receiver`), checked with PromQL over the HTTP API: counter, gauge, histogram buckets/sum/count and `histogram_quantile`, extra labels, self-metrics, later pushes update the series, a series removed by `-metric-clean-up` ends at once (stale marker), final flush on SIGTERM, `-push-format=text` rejected with 4xx without stopping the server |
| `pushgateway` | push mode with the text format into a real Pushgateway (`/metrics/job/e2e`): counter, gauge, histogram and extra labels in the job group, no failed pushes |

### Environment

| Variable | Meaning |
| --- | --- |
| `E2E_IMAGE` | image under test, default `metrics-server:e2e` (built from the working tree unless `E2E_NO_BUILD` is set) |
| `E2E_NO_BUILD=1` | skip building, use the existing `E2E_IMAGE` and tools images |
| `E2E_KEEP=1` | keep containers, volumes and the network for debugging |
| `E2E_LOGDIR` | where the server logs are saved, default `test/e2e/.logs` |

A failed check prints the regular expression that was expected and the lines the server actually exposes for that metric.

### The fake vmagent

[`e2e/fake/main.go`](e2e/fake/main.go) is a small Go program built into the tools image. It accepts
`POST /api/v1/import/prometheus` like vmagent and records the requests (method, path, content type, body; a remote
write push is recorded with its binary body): `GET /posts` returns them, `GET /count` counts them, `POST /reset` clears them, `-fail-first N` rejects the first N
pushes with 503.

### Adding a case

Add a `suite_<name>` function to `run.sh` and the name to `SUITES`. Helpers: `start <name> [-- server flags]`,
`send <socket> <json>`, `has <regex>` / `lacks <regex>` for `/metrics`, `check`, `waitcheck` (retries, the server
processes events asynchronously) and `finish`.
