FROM python:3.12-slim-bookworm AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_LINK_MODE=copy

RUN python -m pip install --no-cache-dir uv==0.12.5 \
    && python -m pip uninstall --yes pip

WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --no-editable --no-python-downloads


FROM python:3.12-slim-bookworm AS runtime

LABEL org.opencontainers.image.title="Mini AI Cloud" \
      org.opencontainers.image.description="API and worker runtime for Mini AI Cloud"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH"

ARG DEBIAN_MIRROR_HOST=deb.debian.org
RUN echo "$DEBIAN_MIRROR_HOST" | grep -Eq '^[a-zA-Z0-9.-]+$' \
    && sed -i "s|http://deb.debian.org/|https://$DEBIAN_MIRROR_HOST/|g" /etc/apt/sources.list.d/debian.sources \
    && apt-get -o APT::Update::Error-Mode=any update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade --yes --no-install-recommends \
    && rm -rf /var/lib/apt/lists/* \
    && python -m pip uninstall --yes pip \
    && groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --create-home \
        --home-dir /home/app --shell /usr/sbin/nologin app

COPY --from=builder /opt/venv /opt/venv

WORKDIR /app
COPY --chown=10001:10001 . .
RUN python -m compileall -q /app

USER 10001:10001
EXPOSE 8000
STOPSIGNAL SIGTERM

CMD ["python", "-m", "api.main"]
