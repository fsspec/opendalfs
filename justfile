set positional-arguments

# List available development commands.
default:
    @just --list

# Install all locked development dependencies.
install:
    uv sync --locked --dev

# Check formatting, lint, and types.
check:
    uv run ruff format --check .
    uv run ruff check .
    uv run ty check

# Build the documentation and treat warnings as errors.
docs:
    uv run --group docs sphinx-build -W --keep-going -n -b html docs docs/_build/html

# Execute every Python example embedded in the documentation.
docs-examples:
    uv run --group docs-examples pytest -q docs/check_examples.py

# Rebuild the documentation while files change and serve it locally.
docs-serve:
    uv run --group docs sphinx-autobuild -W -n docs docs/_build/html

# Run the complete test suite against available services.
test *args:
    uv run pytest -v "$@"

# Run tests that do not require external storage services.
unit *args:
    uv run pytest -v -k "not s3 and not gcs and not azblob and not webdav and not TestOSS and not TestCOS and not TestOBS and not TestTOS" "$@"

# Run the test suite with a managed Silo S3 service.
integration *args:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose down --volumes' EXIT
    docker compose up -d --wait silo
    OPENDALFS_REQUIRE_SERVICES=s3 uv run pytest -v "$@"

# Run GCS tests with a managed fake-gcs-server emulator.
integration-gcs *args:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose down --volumes' EXIT
    docker compose up -d --wait fake-gcs
    OPENDALFS_REQUIRE_SERVICES=gcs uv run pytest -v -k "gcs" "$@"

# Run Azure Blob tests with a managed Azurite emulator.
integration-azblob *args:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose down --volumes' EXIT
    docker compose up -d --wait azurite
    OPENDALFS_REQUIRE_SERVICES=azblob uv run pytest -v -k "azblob" "$@"

# Run WebDAV tests with a managed Apache mod_dav server.
integration-webdav *args:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose down --volumes' EXIT
    docker compose up -d --wait webdav
    OPENDALFS_REQUIRE_SERVICES=webdav uv run pytest -v -k "webdav" "$@"

# Run tests with all managed storage emulators (Silo, fake-gcs-server, Azurite, WebDAV).
integration-all *args:
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'docker compose down --volumes' EXIT
    docker compose up -d --wait
    OPENDALFS_REQUIRE_SERVICES=1 uv run pytest -v "$@"

# Start the Silo S3 service used by benchmarks.
bench-up:
    docker compose up -d --wait silo

# Run the storage benchmark against Silo.
bench *args: bench-up
    uv run python bench/bench_read_write.py "$@"

# Stop the Silo S3 service used by benchmarks.
bench-down:
    docker compose down --volumes
