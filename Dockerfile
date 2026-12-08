# syntax=docker/dockerfile:1
#
# Dependencies come from a hash-pinned lock (--require-hashes, wheels only); bases are
# pinned by digest.
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS build
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
RUN python -m venv /venv
ENV PATH=/venv/bin:$PATH
COPY requirements.lock /tmp/
RUN pip install --require-hashes --only-binary=:all: -r /tmp/requirements.lock

FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
# Read-only root: no bytecode cache to write.
# PYTHONFAULTHANDLER: a native crash (e.g. in the Pulsar client library) prints every thread's Python
# stack to the container log before the process dies, so the cause is in `docker logs`.
ENV PATH=/venv/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONFAULTHANDLER=1
COPY --from=build /venv /venv
WORKDIR /app
COPY pulsarlab ./pulsarlab
# An unprivileged user, no home, no shell.
RUN useradd --uid 65532 --no-create-home --shell /usr/sbin/nologin nonroot \
    && mkdir -p /data/runs && chown 65532:65532 /data/runs  # a new named volume takes this owner
USER 65532:65532
EXPOSE 8091
ENTRYPOINT ["python", "-m", "pulsarlab"]
