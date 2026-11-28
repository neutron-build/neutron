# The composite-stack app-glue client (card NB-1 Work 4).
#
# A digest-pinned python:3.12-slim base (the same pin discipline as
# every systems/*/image.txt; digest recorded 2026-11-27 via
# `podman inspect --format '{{index .RepoDigests 0}}'`), one pinned pip
# package set for the pgwire leg (see requirements.txt — hashes
# recorded from PyPI the day they were pinned), then app.py. Build-time
# fetch only: pip runs here, at build time, from the pinned
# requirements; at test time the container talks to the stack over the
# host network and fetches nothing.
FROM docker.io/library/python:3.12-slim@sha256:2b4f19dae3a777dfc3b76730bda1e82e1f66ab2a2686fa93ca78edbfb4f04ffe

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.txt

COPY app.py /app/app.py

# Record the exact client tool versions into the image history for
# provenance (the row's versions.txt records them at init).
RUN python3 --version && python3 -c "import psycopg; print(psycopg.__version__)"
