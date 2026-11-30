# Security Policy

## Supported Versions

Security fixes are released for the latest minor version.

| Version        | Supported          |
| -------------- | ------------------ |
| latest release | :white_check_mark: |
| older releases | :x:                |

## Reporting a Vulnerability

We take security bugs seriously. We appreciate your efforts to responsibly disclose your findings, and will make every effort to acknowledge your contributions.

### How to Report

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, report them privately through GitHub Security Advisories:
[**Report a vulnerability**](https://github.com/tentens-tech/metrics-server/security/advisories/new)
(the "Security" tab of the repository, then "Report a vulnerability").

Please include the following information in your report:

- **Type of issue** (e.g., denial of service, information disclosure, privilege escalation)
- **Full paths of source file(s)** related to the manifestation of the issue
- **Location of the affected source code** (tag/branch/commit or direct URL)
- **Any special configuration required** to reproduce the issue (flags, socket permissions)
- **Step-by-step instructions** to reproduce the issue
- **Proof-of-concept or exploit code** (if possible)
- **Impact of the issue**, including how an attacker might exploit the issue

### What to Expect

- **Acknowledgment**: We will acknowledge receipt of your vulnerability report within 48 hours.
- **Communication**: We will keep you informed about our progress throughout the process.
- **Resolution**: We aim to resolve critical issues within 90 days of the initial report.
- **Credit**: If you would like, we will credit you in any public disclosure of the vulnerability.

## Verifying Releases

Every release image is built by the [release workflow](.github/workflows/release.yml) and published to
`ghcr.io/tentens-tech/metrics-server`. Images are signed with [cosign](https://github.com/sigstore/cosign)
using keyless signing (Sigstore, GitHub OIDC identity), so there is no key to manage.

### Image signature

```sh
cosign verify ghcr.io/tentens-tech/metrics-server:v1.0.0 \
  --certificate-identity-regexp '^https://github.com/tentens-tech/metrics-server/\.github/workflows/release\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

Replace `v1.0.0` with the tag you run. For reproducible deployments, pin the image by digest
(`ghcr.io/tentens-tech/metrics-server@sha256:...`).

### Build provenance

Images and release binaries have a GitHub build provenance attestation:

```sh
gh attestation verify oci://ghcr.io/tentens-tech/metrics-server:v1.0.0 --repo tentens-tech/metrics-server
gh attestation verify metrics-server_v1.0.0_linux_amd64.tar.gz --repo tentens-tech/metrics-server
```

The images also carry the BuildKit provenance attestation (`mode=max`).

### SBOM

Images are published with an SPDX SBOM attached as an OCI attestation. Inspect it with:

```sh
docker buildx imagetools inspect ghcr.io/tentens-tech/metrics-server:v1.0.0 \
  --format '{{ json .SBOM }}'
```

### Binary checksums

Release binaries come with a `checksums.txt` file:

```sh
sha256sum --check --ignore-missing checksums.txt
```

## Security Considerations

### Sockets

- The collector sockets (`-uds`, `-uds-pool`) are created with mode `0777` by default so that clients running
  under any uid can connect. Set `-uds-mode=0660` (or stricter) and share the socket directory only with
  the application container when you can.
- Anyone who can write to a socket can create metrics and labels. Limits protect the process from abuse
  (1024 concurrent connections, 1 MiB of buffered unterminated data per connection, at most 1000 histogram buckets,
  malformed input is dropped), but they do not authenticate clients.
- A stale socket file is removed at startup only if it is a socket, so a wrong `-uds` path cannot delete other files.

### HTTP Endpoint

`/metrics` and `/health` are served on `-socket` (default `:9099`) without authentication or TLS.
They expose all metrics the application sends.

- Don't expose the port outside the pod; use Kubernetes network policies to restrict access.
- Bind it to localhost (`-socket=127.0.0.1:9099`) when only a local scraper needs it.

### Push-mode

- The vmagent URL is sent as is. Use a cluster-internal address, credentials in the URL are visible in the process list.
- Metrics may contain business data in labels: send them only to endpoints you trust.

## Security Best Practices

### For Operators

1. **Keep Updated**: Regularly update to the latest version
2. **Verify Images**: Verify the cosign signature and pin images by digest
3. **Network Policies**: Restrict access to the metrics port
4. **Least Privilege**: Run as non-root with `readOnlyRootFilesystem`, `allowPrivilegeEscalation: false` and dropped capabilities
   (the published image already runs as UID `65532`)

### For Contributors

1. **Dependency Scanning**: Dependabot and dependency review keep dependencies up to date
2. **Code Review**: All changes require code review before merging
3. **Security Testing**: Include security-focused tests for new features
4. **Static Analysis**: golangci-lint (with gosec), govulncheck, CodeQL, Trivy and zizmor run as part of CI

## Security Updates

Security updates will be released as patch versions and announced via:

- GitHub Security Advisories
- Release notes

## Attribution

We would like to thank the following individuals for responsibly disclosing security issues:

*None yet - be the first!*
