# The Airflow image of agoranomos: the official image, with dlt and Cosmos in Airflow's own environment,
# dbt in a virtual environment of its own (ADR-0002, ADR-0005), and the plugins of airflow/plugins.
# ./agoranomos up builds it from this folder, and it is never pushed to a registry.
FROM apache/airflow:3.4.1-python3.13@sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7

# No usage telemetry from the tools that this image adds; compose.yaml sets the same variables.
ENV RUNTIME__DLTHUB_TELEMETRY=false \
    DBT_ENGINE_SEND_ANONYMOUS_USAGE_STATS=False \
    AIRFLOW__COSMOS__ENABLE_TELEMETRY=False \
    DO_NOT_TRACK=1

# Inside an Airflow task, dlt also takes its settings from Airflow Variables, which the Op role may
# create: such a Variable could send the connection of a load, with its password, to another host.
# The loads hand dlt their connection themselves and need no Variable, so dlt reads none;
# compose.yaml sets the same. hadolint takes the word SECRETS in the name for a secret: the value is
# a switch that turns a reader of secrets off.
# hadolint ignore=DL3064
ENV PROVIDERS__ENABLE_AIRFLOW_SECRETS=false

# The two caches of Cosmos stay out of Airflow Variables, which the Op role may edit. A DAG of Cosmos
# that reads its project with dbt ls would keep the output there and render the tasks of dbt and
# their arguments from it, so such a Variable could change what a dbt task runs. The transform DAG
# needs neither: Cosmos renders it from the manifest of the dbt project, which metadata-export
# writes into a volume that the Airflow services mount read-only (ADR-0027). compose.yaml sets the
# same.
ENV AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS=False \
    AIRFLOW__COSMOS__ENABLE_CACHE_DBT_YAML_SELECTORS=False

# dlt, Cosmos and Apprise go into Airflow's environment, under the constraints that the base image
# was built with, and with apache-airflow in the same command, so that pip fails instead of moving
# Airflow.
# requirements.txt also pins the dependencies of dlt that the constraints leave open, and pip, which
# they leave open too. A package pinned above the version of the constraints, for a security fix that
# they lack, needs its line taken out of them: the RUN then writes a copy of the constraints without
# it, with grep -v -e '^<name>==' "${HOME}/constraints.txt", and passes the copy to pip. No package
# is pinned so as of Airflow 3.4.1 (December 2026), so pip gets the constraints of the image as
# they are.
COPY requirements.txt /tmp/agoranomos/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
        -r /tmp/agoranomos/requirements.txt --constraint "${HOME}/constraints.txt" \
    && pip check

# dbt gets a virtual environment of its own: two pins of Airflow's constraints, pathspec and
# more-itertools, conflict with dbt. The lock file pins every package with its hashes. dbt-core 1.12
# depends on dbt-core-experimental-parser, whose build downloads a wheel from GitHub Releases and
# checks its SHA-256, so the build needs GitHub as well as PyPI.
COPY dbt-requirements.txt /tmp/agoranomos/dbt-requirements.txt
RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --require-hashes \
        -r /tmp/agoranomos/dbt-requirements.txt \
    && /opt/airflow/dbt_venv/bin/pip check

# The packages of the dbt project, elementary and dbt_utils (dbt/packages.yml, ADR-0029): dbt deps
# installs what the lock file dbt/package-lock.yml names into the packages-install-path of
# dbt_project.yml, /opt/airflow/dbt_packages, so that no task of dbt needs the network. It reads
# the hub of dbt, hub.getdbt.com, and downloads each package from GitHub. The lock pins the exact
# version of each package, those that elementary needs included, and the sha1_hash of the packages
# of packages.yml. It pins no hash of their code: dbt-core 1.12.8 checks none when it downloads a
# package. dbt deps installs from the lock only while that hash matches packages.yml, and otherwise
# resolves the packages again and writes a new lock; so the build keeps the SHA-256 of the lock and
# fails when dbt deps changed it, and a lock that no longer follows packages.yml stops the build
# (CONTRIBUTING.md says how to make it again). The files come from the build context dbt, which
# compose.yaml adds; dbt deps writes its logs and the SHA-256 next to them, so their folder belongs
# to the user of the image, and stays: its parent belongs to root. hadolint takes the context dbt
# for a stage of this file.
# hadolint ignore=DL3022
COPY --from=dbt --chown=airflow:root dbt_project.yml packages.yml package-lock.yml /tmp/agoranomos/dbt-deps/
RUN sha256sum /tmp/agoranomos/dbt-deps/package-lock.yml > /tmp/agoranomos/dbt-deps/package-lock.sha256 \
    && /opt/airflow/dbt_venv/bin/dbt deps --project-dir /tmp/agoranomos/dbt-deps \
    && sha256sum --check --strict /tmp/agoranomos/dbt-deps/package-lock.sha256

# The folders that the metadata-export service writes the export and the manifest into, as nobody
# (65534): a new named volume takes the owner of the folder that it is first mounted on, and without
# these folders Docker would give the volumes to root, and the job could not write them
# (compose.yaml). The folder of the plugins is made here too, as root, for the COPY below. These
# come last, so that the layers above stay in the cache of Docker. The image then runs as the user
# of the base, 50000 in AIRFLOW_UID, which hadolint cannot read; root is 0 in every image.
# hadolint ignore=DL3066
USER root
RUN install -d -o 65534 -g 65534 -m 0755 /opt/agoranomos/metadata /opt/agoranomos/manifest \
    && install -d -m 0755 /opt/agoranomos/plugins
# hadolint ignore=DL3066
USER ${AIRFLOW_UID}

# The plugins of agoranomos: agoranomos_alerts.py sends an alert through Apprise when a run of a DAG
# fails, and holds the code of sending of the watcher (ADR-0045); agoranomos_oom.py makes each task
# process the first that the kernel stops when its container reaches its memory limit, before the
# scheduler or the worker, and serve-logs and the health check of the scheduler the next, on a host
# whose kernel restricts ptrace with Yama (the docstring of each plugin says why). Airflow
# imports every file of its plugins folder in each of its processes, so the folder and the plugins
# belong to root, and only root may write them: the Airflow services run as 50000 in the group root,
# COPY would keep a mode of the checkout that the group may write, and the default folder,
# /opt/airflow/plugins, would be in a folder that the group may write. The folder is made above and
# not by COPY: with --chmod, COPY gives a folder that it creates the mode of the file, 0644, and the
# Airflow services could not enter /opt/agoranomos, where the DAGs and the dbt project are mounted.
COPY --chmod=0644 plugins/agoranomos_alerts.py /opt/agoranomos/plugins/agoranomos_alerts.py
COPY --chmod=0644 plugins/agoranomos_oom.py /opt/agoranomos/plugins/agoranomos_oom.py
ENV AIRFLOW__CORE__PLUGINS_FOLDER=/opt/agoranomos/plugins
