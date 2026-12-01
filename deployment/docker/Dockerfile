# metrics-server image.
#
# The builder runs on the build host and cross-compiles for the target
# platform, so a multi-arch build doesn't need emulation.
#
# Base images are pinned by digest. To update, resolve the new digests with
#   docker buildx imagetools inspect golang:1.26-bookworm
#   docker buildx imagetools inspect gcr.io/distroless/static-debian13:nonroot
FROM --platform=$BUILDPLATFORM golang:1.26-bookworm@sha256:ea47ee45f1284d60f9cc09cb2c3bb4f508c256b640bd8bb30342ff13d1adcb52 AS builder

ARG TARGETOS=linux
ARG TARGETARCH
ARG GOPROXY=https://proxy.golang.org
# Version reported in the User-Agent of remote write pushes, see the LABEL below
ARG VERSION=dev

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY main.go ./
COPY pkg ./pkg
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath \
      -ldflags="-s -w -X github.com/tentens-tech/metrics-server/pkg/pusher.Version=${VERSION}" \
      -o /out/metrics-server .

# Directory for the default Unix domain socket. distroless has no shell and
# WORKDIR would create it root-owned, so it is prepared here and copied with
# the right owner. Mount a volume on it to share the socket with the
# application container (a named volume or emptyDir inherits this ownership).
RUN mkdir -p /out/run/metrics-server

# The image runs as UID:GID 1010:1010 (override with --build-arg UID=... GID=...).
# distroless has no useradd, so the passwd and group files of the final image
# are written here: root and the app user, both without a login shell.
ARG UID=1010
ARG GID=1010
RUN mkdir -p /out/etc && \
    printf 'root:x:0:0:root:/root:/sbin/nologin\nappuser:x:%s:%s:appuser:/nonexistent:/sbin/nologin\n' "${UID}" "${GID}" > /out/etc/passwd && \
    printf 'root:x:0:\nappuser:x:%s:\n' "${GID}" > /out/etc/group

# distroless/static: no shell, no package manager, only CA certificates and
# tzdata. The binary is static (CGO_ENABLED=0), so nothing else is needed at
# runtime.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5

ARG VERSION=""
ARG UID=1010
ARG GID=1010
LABEL org.opencontainers.image.title="metrics-server" \
      org.opencontainers.image.description="Sidecar that turns newline-delimited JSON metrics from Unix domain sockets into Prometheus metrics (pull, or push to vmagent, Prometheus remote write or Pushgateway)" \
      org.opencontainers.image.source="https://github.com/tentens-tech/metrics-server" \
      org.opencontainers.image.url="https://github.com/tentens-tech/metrics-server" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"

# The binary is root-owned and read-only. The image works with a read-only root
# filesystem: the only writable path needed is the socket directory below.
COPY --from=builder --chown=0:0 --chmod=0555 /out/metrics-server /usr/local/bin/metrics-server
COPY --from=builder --chown=0:0 --chmod=0644 /out/etc/passwd /out/etc/group /etc/
COPY --from=builder --chown=${UID}:${GID} --chmod=0755 /out/run/metrics-server /run/metrics-server

# The default -uds is ./metric-server.sock, i.e. /run/metrics-server/metric-server.sock.
WORKDIR /run/metrics-server
EXPOSE 9099
# Numeric user so that Kubernetes runAsNonRoot can verify it.
USER ${UID}:${GID}
ENTRYPOINT ["/usr/local/bin/metrics-server"]
