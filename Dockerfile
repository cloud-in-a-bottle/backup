FROM python:3.12-alpine

RUN apk add --no-cache ca-certificates
COPY --from=restic/restic:0.20.0@sha256:93999df80d4ac6cb148e82d2ef1fe6a81996f17ff535e772723538211b31555a /usr/bin/restic /usr/local/bin/restic
RUN restic version

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

COPY app.py migration.py migration_data.py operations.py configuration.py recovery.py snapshot_configuration.py restic_process.py journal.py ./
COPY templates/ templates/

EXPOSE 8080

CMD ["/app/.venv/bin/hypercorn", "-b", "0.0.0.0:8080", "app:app"]
