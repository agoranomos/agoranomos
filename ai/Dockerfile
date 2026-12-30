# The image of the container ai (ADR-0030): the MCP server of the warehouse, MCP Toolbox for
# Databases, and that of Airflow, astro-airflow-mcp. ./agoranomos up builds it, from the cache of
# Docker after the first time, like the Airflow image; it is never pulled from or pushed to a
# registry. The tools of Toolbox and the script that starts a server come from the checkout,
# read-only (compose.yaml).

# Toolbox publishes no binary for Linux on arm64, but its official image has one for amd64 and arm64
# (as of version 1.20.0, December 2026): the binary is taken from there, for the architecture of the
# build.
FROM us-central1-docker.pkg.dev/database-toolbox/toolbox/toolbox:1.20.0@sha256:f7d821a46ebe5ea5b06c03c1fbb73ea4ad74ec7e8d77d9b9fdd91a84cd752a9f AS toolbox

FROM python:3.13.18-slim-trixie@sha256:8ecf205d1da0963036b80808e1d91b2a92c6eb305ecf9e663b5b4934e33d0f1f

# astro-airflow-mcp and its dependencies, from the lock file with hashes, with no other package.
# Then pip leaves the image: the servers install nothing, and pip carries copies of packages of its
# own, such as urllib3, certifi and a part of setuptools, which no lock file of ours moves and which
# Trivy reports when they have a vulnerability.
COPY requirements.txt /tmp/agoranomos/requirements.txt
RUN pip install --no-cache-dir --no-deps --require-hashes -r /tmp/agoranomos/requirements.txt \
    && pip check \
    && pip uninstall --yes pip \
    && rm -rf /tmp/agoranomos

COPY --from=toolbox /toolbox /usr/local/bin/toolbox
