# metrics-server

Sidecar that bridges PHP applications to vmagent. Accepts newline-delimited JSON metric payloads over a Unix domain socket, accumulates Prometheus counters/gauges/histograms in memory, and either exposes them via HTTP for vmagent to scrape (pull-mode) or pushes them to vmagent over HTTP on a fixed interval (push-mode).

Two production roles:

- **Pull-mode** — sidecar in long-lived PHP app pods. UDS in, `:9099/metrics` out, scraped by vmagent.
- **Push-mode** — sidecar in cron pods. UDS in, periodic HTTP POST to vmagent's `/api/v1/import/prometheus` endpoint. Push-mode is enabled when `-remote` is set to any non-empty value (the value itself is ignored — the URL is read from `-vmagent-url`).

## Run

```sh
go run main.go [flags]
```

## Flags

```
-debug                          enable debug log level
-socket <addr>                  HTTP /metrics listen addr (pull-mode only, default :9099)
-uds <path>                     primary UDS listen path (default ./metric-server.sock)
-uds-pool <p1,p2,...>           additional UDS listen paths
-extra-labels <k:v,k:v>         inline labels added to every metric
-extra-labels-file-path <path>  Java-properties-style file with extra labels
-shutdown-delay <duration>      delay before os.Exit(0) on SIGTERM (default 0s)
-metric-clean-up                enable TTL cleanup
-metric-ttl <duration>          TTL for cleanup (default 24h)
-pyroscope-url <url>            Pyroscope endpoint (optional)
-remote <any>                   push-mode toggle; any non-empty value enables push-mode
-vmagent-url <url>              vmagent push endpoint (push-mode only,
                                default http://vmagent-vmagent.monitoring.svc.cluster.local:8429/api/v1/import/prometheus)
-vmagent-push-interval <dur>    push period (default 15s)
-vmagent-push-timeout <dur>     HTTP timeout per push (default 5s)
```

## Wire format

Newline-delimited JSON over UDS. One object per metric event:

| `op`  | Semantics                       |
| ----- | ------------------------------- |
| `inc` | Counter accumulation (delta)    |
| `set` | Gauge overwrite                 |
| `obs` | Histogram observation           |

### Counter

```json
{"name":"metric_name","help":"description","labels":{"k":"v"},"op":"inc","value":1.0}
```

### Gauge

```json
{"name":"metric_name","help":"description","labels":{"k":"v"},"op":"set","value":1.0}
```

### Histogram

```json
{"name":"metric_request_duration_ms","labels":{"k":"v"},"op":"obs","value":2.0}
```

Optional bucket configuration fields on the first observation:

- `buckets` (int) — number of buckets (default 20)
- `bucket_width` (float) — linear bucket width (default 10)
- `bucket_min`, `bucket_max` — exponential range
- `bucket_factor` — exponential factor
- `bucket_custom` ([float]) — explicit bucket boundaries

## Local smoke test

Pull-mode:

```sh
go run main.go -uds ./metric-server.sock -socket :9099
# in another shell:
echo '{"name":"smoke","labels":{"a":"1"},"op":"inc","value":1}' | nc -U ./metric-server.sock -w 1
curl -s localhost:9099/metrics | grep smoke
```

Push-mode:

```sh
go run main.go -uds ./metric-server.sock -remote=enabled \
  -vmagent-url=http://localhost:8429/api/v1/import/prometheus \
  -vmagent-push-interval=2s
echo '{"name":"smoke","labels":{"a":"1"},"op":"inc","value":1}' | nc -U ./metric-server.sock -w 1
# observe POSTs at the vmagent endpoint
```

Sample payloads are in `client/metrics.json`. Reference clients in `client/main.go` (Go) and `client/client.php` (PHP).

## Restrictions

A given metric name may only be registered with one label set. Sending two payloads with the same name but different label keys logs an "already registered" error and drops the second.
