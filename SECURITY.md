# Security Policy

## Scope

Security advisories for `opendalfs` apply to the published package and its runtime dependencies (`fsspec` and `opendal`).

Dependencies declared under `[dependency-groups]` in `pyproject.toml` (development, documentation, benchmark, test, and `integration-*` groups) are used only for CI, documentation examples, and downstream interoperability testing. They are not included in distributed wheels or source distributions.

## Dependency Advisory Policy

- **Runtime dependencies**: Confirmed vulnerabilities with an available fix are prioritized for remediation.
- **Test and integration groups**: Updated when a genuine upstream fix exists. Unpatched or inaccurate upstream advisories limited to test-only dependency groups are evaluated for CI exposure and handled through alert dismissal rather than blocking releases or bumping to unpatched versions.

## Reporting a Vulnerability

Please report suspected vulnerabilities in `opendalfs` responsibly instead of opening a public issue:

- Contact the repository maintainers privately before public disclosure.
- Report vulnerabilities in upstream dependencies (`opendal`, `fsspec`, or third-party integration packages) directly to the respective upstream project.
