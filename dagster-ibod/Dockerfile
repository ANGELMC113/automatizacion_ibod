FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DAGSTER_HOME=/opt/dagster_home

WORKDIR /app

COPY pyproject.toml ./
COPY src ./src
COPY parametros_ejecucion.toml ./

# Instala el paquete y sus dependencias declaradas en pyproject.toml
RUN pip install --upgrade pip \
    && pip install .

# Si dg dev necesita un directorio de estado persistente fuera del bind mount
RUN mkdir -p /opt/dagster_home

EXPOSE 3000

CMD ["dg", "dev", "--host", "0.0.0.0", "--port", "3000"]