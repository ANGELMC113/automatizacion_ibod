# Imagen única para todos los servicios de compose.yaml.
# Las dependencias salen de uv.lock. El código, los parámetros y los datos se montan desde el servidor.

FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM python:3.12-slim

COPY --from=uv /uv /usr/local/bin/uv

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    DAGSTER_HOME=/opt/dagster_home

WORKDIR /app

# 1. Dependencias. Esta capa solo se reconstruye si cambian pyproject.toml o uv.lock
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-cache --no-install-project

# 2. Proyecto en modo editable: el paquete se importa desde /app/src,
#    así que config.py encuentra /app/config y /app/data
COPY config ./config
COPY src ./src
RUN uv sync --frozen --no-cache

# Usuario sin privilegios. Debe coincidir con el dueño de los archivos en el servidor
ARG IBOD_UID=1000
ARG IBOD_GID=1000
# La raíz de Jupyter (/app) y sus archivos quedan de root: así, subir o editar algo ahí por error falla
# en lugar de perderse al recrear el contenedor
RUN mkdir -p /opt/dagster_home /opt/dagster_jupyter /home/ibod \
    && chown -R "${IBOD_UID}:${IBOD_GID}" /app /opt/dagster_home /opt/dagster_jupyter /home/ibod \
    && chown root:root /app /app/pyproject.toml /app/uv.lock \
    && chmod 644 /app/pyproject.toml /app/uv.lock
ENV HOME=/home/ibod
USER ${IBOD_UID}:${IBOD_GID}
