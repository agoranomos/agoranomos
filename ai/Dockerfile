# The image of the container ai (ADR-0030): the MCP server of the warehouse, MCP Toolbox for
# Databases, and that of Airflow, astro-airflow-mcp. ./agoranomos up builds it, from the cache of
# Docker after the first time, like the Airflow image; it is never pulled from or pushed to a
# registry. The tools of Toolbox and the script that starts a server come from the checkout,
# read-only (compose.yaml).

# Toolbox publishes no binary for Linux on arm64, but its official image has one for amd64 and arm64
# (as of version 1.19.0, December 2026): the binary is taken from there, for the architecture of the
# build.
FROM us-central1-docker.pkg.dev/database-toolbox/toolbox/toolbox:1.19.0@sha256:c5a44dfd8750b6a0150a23e41b25396bf4c2f49bbaa71bd1dd3bf22dcdd344c3 AS toolbox

FROM python:3.13.18-slim-trixie@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7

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
