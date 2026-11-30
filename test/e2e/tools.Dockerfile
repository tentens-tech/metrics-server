# Tools image for the e2e tests: socat to write to the Unix domain sockets,
# curl to read /metrics, and the fake vmagent (fake/main.go).
# It plays the role of the application container that shares the socket volume
# with the metrics-server sidecar.
#
# Build context: test/e2e
FROM golang:1.26-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS fake
WORKDIR /src
COPY fake/main.go .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /e2e-fake main.go

FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN apk add --no-cache socat curl
COPY --from=fake /e2e-fake /usr/local/bin/e2e-fake
