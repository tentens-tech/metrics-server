# Contributing to metrics-server

Thank you for your interest in contributing to metrics-server! This document provides guidelines and instructions for contributing.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [Making Changes](#making-changes)
- [Testing](#testing)
- [Submitting Changes](#submitting-changes)
- [Releases](#releases)
- [Style Guidelines](#style-guidelines)
- [Project Structure](#project-structure)
- [Community](#community)

## Code of Conduct

This project and everyone participating in it is governed by our [Code of Conduct](CODE_OF_CONDUCT.md). By participating, you are expected to uphold this code.

## Getting Started

### Prerequisites

- Go (the version from [go.mod](go.mod))
- Docker (for the image and the end-to-end tests)
- [golangci-lint](https://golangci-lint.run/) v2
- Linux or macOS

### Fork and Clone

```bash
# Fork the repository on GitHub, then clone your fork
git clone https://github.com/YOUR_USERNAME/metrics-server.git
cd metrics-server

# Add upstream remote
git remote add upstream https://github.com/tentens-tech/metrics-server.git
```

## Development Setup

### Install Dependencies

```bash
# Download Go modules
go mod download

# Optional: install the pre-commit hooks
pre-commit install
```

### Build the Project

```bash
# Build the Docker image
make docker-build

# Or build the binary
go build -o metrics-server .
```

### Run Locally

```bash
go run main.go -uds ./metric-server.sock -socket :9099

# in another shell
echo '{"name":"smoke","labels":{"a":"1"},"op":"inc","value":1}' | nc -U ./metric-server.sock -w 1
curl -s localhost:9099/metrics | grep smoke
```

Sample payloads are in [client/metrics.json](client/metrics.json).

## Making Changes

### Branch Naming

Use descriptive branch names:

- `feature/add-bucket-option`
- `fix/histogram-bucket-validation`
- `docs/update-wire-format`
- `refactor/cleanup-registry`

### Commit Messages

Follow the conventional commits specification:

```text
type(scope): short description

Longer description if needed.

Fixes #123
```

Types:

- `feat`: New feature
- `fix`: Bug fix
- `docs`: Documentation changes
- `refactor`: Code refactoring
- `test`: Adding or updating tests
- `chore`: Maintenance tasks

### Adding Options

When you add a flag or a field to the wire format:

1. Document it in the [README](README.md)
2. Cover it with a unit or e2e test
3. Keep it backwards compatible, or describe the migration in the pull request

## Testing

### Unit Tests

```bash
make test

# Run tests for a specific package
go test -race -v ./pkg/processor/...
```

### Fuzz Tests

Fuzz tests cover the input that clients control: the socket byte stream, the JSON events,
`-extra-labels` and the remote write encoding. CI runs each one for 30 seconds:

```bash
make fuzz                 # every fuzz test, 30s each
make fuzz FUZZTIME=5m     # longer
```

A failing input is saved under `testdata/fuzz/` of the package; commit it with the fix so it stays a regression test.

### End-to-end Tests

The e2e tests run the real image in Docker the way it runs in production (read-only root filesystem, non-root user, no capabilities):

```bash
make e2e
```

## Submitting Changes

### Before Submitting

1. Ensure all tests pass:

   ```bash
   make test
   make e2e
   ```

2. Run linting and the vulnerability check:

   ```bash
   make lint
   make vuln
   gofmt -l .
   go mod tidy
   ```

3. Check for uncommitted changes:

   ```bash
   git status
   ```

### Pull Request Process

1. Update documentation if needed
2. Add tests for new functionality
3. Ensure the CI pipeline passes (the required check is "CI Result")
4. Request review from maintainers
5. Address review feedback
6. Once approved, a maintainer will merge your PR

### Pull Request Checklist

- [ ] Tests pass locally
- [ ] Code follows style guidelines
- [ ] Documentation updated (if applicable)
- [ ] Behavior changes are described in the PR

## Releases

Releases are made by maintainers. Pushing a `vX.Y.Z` tag runs the [release workflow](.github/workflows/release.yml), which:

- runs the unit tests;
- builds linux/amd64 and linux/arm64 binaries and attaches them with `checksums.txt` to a GitHub release;
- pushes a multi-arch image to `ghcr.io/tentens-tech/metrics-server` tagged `vX.Y.Z`, `vX.Y` and `latest`
  (`latest` only for non-prerelease tags);
- attaches an SBOM and provenance attestations, and signs the image with cosign (keyless).

```bash
git tag -s vX.Y.Z -m "vX.Y.Z"
git push origin vX.Y.Z
```

Tags with a suffix, such as `v1.2.0-rc.1`, are published as prereleases.

## Style Guidelines

### Go Code

- Follow the [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments)
- Use `gofmt` for formatting
- Keep functions focused and small
- Add comments for exported functions and types
- Log with logrus, like the existing code

### Documentation

- Use clear, concise language
- Include examples where helpful
- Keep the README up to date

### GitHub Actions

- Pin every action by full commit SHA with a version comment, Dependabot keeps them updated
- Give every workflow and job the least permissions it needs

## Project Structure

```text
metrics-server/
├── main.go             # Entry point
├── client/             # Sample payloads and reference clients (Go, PHP)
├── deployment/docker/  # Dockerfile
├── pkg/
│   ├── metric/         # Wire format
│   ├── processor/      # Sockets, parsing, registry, HTTP server
│   └── pusher/         # Push-mode export: text format or remote write
└── test/e2e/           # End-to-end tests in Docker
```

## Community

### Getting Help

- Open a [GitHub Issue](https://github.com/tentens-tech/metrics-server/issues)
- Check existing issues
- Review the [documentation](README.md)

### Reporting Bugs

Use the [bug report template](.github/ISSUE_TEMPLATE/bug_report.md) and include:

- Steps to reproduce
- Expected vs actual behavior
- Environment details
- Relevant logs

Report security vulnerabilities privately, see [SECURITY.md](SECURITY.md).

### Requesting Features

Use the [feature request template](.github/ISSUE_TEMPLATE/feature_request.md) and describe:

- The problem you're trying to solve
- Your proposed solution
- Alternative approaches considered

## License

By contributing to this project, you agree that your contributions will be licensed under the Apache License 2.0.

---

Thank you for contributing!
