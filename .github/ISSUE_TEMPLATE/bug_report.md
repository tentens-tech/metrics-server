---
name: Bug Report
about: Create a report to help us improve metrics-server
title: '[BUG] '
labels: bug
assignees: ''
---

## Bug Description

A clear and concise description of what the bug is.

## Steps to Reproduce

1. Run metrics-server with flags '...'
2. Send this payload to the socket '...'
3. Observe '...'
4. See error

## Expected Behavior

A clear and concise description of what you expected to happen.

## Actual Behavior

A clear and concise description of what actually happened.

## Environment Information

- **metrics-server Version**: [image tag or commit]
- **Mode**: [pull-mode or push-mode]
- **Runtime**: [e.g., Kubernetes 1.31, Docker 27, bare Linux]
- **Architecture**: [e.g., amd64, arm64]

## Flags

Include the flags you run metrics-server with (sanitize sensitive data):

```text
-uds ... -socket ...
```

## Payload

The JSON lines you send to the socket, if relevant:

```json
{"name":"example","labels":{"k":"v"},"op":"inc","value":1}
```

## Logs

Include relevant logs (run with `-debug` if possible):

```text
Paste logs here
```

## Additional Context

Add any other context about the problem here, such as the client library, the number of sockets
or the Kubernetes pod spec.

## Checklist

- [ ] I have searched existing issues to ensure this is not a duplicate
- [ ] I have included all relevant flags and logs
- [ ] I have sanitized any sensitive information
