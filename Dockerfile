FROM docker.io/library/python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7 AS base
FROM base AS dependencies
COPY requirements.lock /build/requirements.lock
RUN python -m pip install --disable-pip-version-check --no-cache-dir --require-hashes \
    --target /opt/dependencies -r /build/requirements.lock

FROM base
ENV PYTHONPATH=/opt/dependencies PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /opt/worker
COPY --from=dependencies /opt/dependencies /opt/dependencies
COPY auto_accept/ auto_accept/
USER 10001:10001
ENTRYPOINT ["python", "-m", "auto_accept"]
CMD ["run"]
