# config.py

import dagster as dg
import pandas as pd

from datetime import timedelta
from ckanapi import RemoteCKAN
from dotenv import load_dotenv
from importlib.metadata import version
from os import getenv, path as ospath
from pathlib import Path

# Configuración de la automatización ___________________________________________________________________________

# Asumiendo que buscamos dagster-ibod/.env
ENV_PATH = Path(__file__).resolve().parents[2] / ".env"
load_dotenv(dotenv_path=ENV_PATH)

"""
Cada año, se debe:

1. Crear una nueva carpeta dentro de data/input (PATH_DATA_INPUT)
    con los datos de entrada para el año objetivo.

2. Poner el nombre de la carpeta en .env.

3. Poner el año objetivo en .env.

El año objetivo se utiliza de una forma diferente según el dataset.

- Para algunos datasets, cogemos todos los años hasta el año objetivo,
    a partir de un cierto año inicial (distinto en cada dataset).

- Para otros datasets, colo se cogen los datos correspondientes al año objetivo.
"""

FECHA_INICIO_ACTUALIZACION = pd.Timestamp(getenv("FECHA_INICIO_ACTUALIZACION"))
FECHA_FIN_ACTUALIZACION = pd.Timestamp(getenv("FECHA_FIN_ACTUALIZACION"))

assert FECHA_INICIO_ACTUALIZACION <= FECHA_FIN_ACTUALIZACION, (
    "La fecha inicial de descarga no puede ser posterior a la fecha final. "
    f"Inicio: {FECHA_INICIO_ACTUALIZACION} "
    f"Fin: {FECHA_FIN_ACTUALIZACION} "
)

CARPETA_INPUT_OBJETIVO = getenv("CARPETA_INPUT_OBJETIVO", "tests")


# Metadatos ____________________________________________________________________________________________________

# TODO: pensar en cómo usar las etiquetas correctamente

# ETIQUETAS_DXVXD: dict[str, str] = {
#     "proyecto": "DxVxM / DxVxD"   
# }

# Las políticas de freshness están en desarrollo. No se usan por ahora.

# FRESHNESS_ANUAL = dg.FreshnessPolicy.time_window(
#     warn_window=timedelta(days=365),
#     fail_window=timedelta(days=730),
# )


# Constantes ___________________________________________________________________________________________________

# Paths

PATH_SRC_DAGSTER = Path(ospath.dirname(ospath.abspath(__file__)))
PATH_DAGSTER = PATH_SRC_DAGSTER.parent.parent
PATH_DATA = Path(PATH_DAGSTER / "data")

# Carpetas por proyecto
"""Importante:

Para que se puedan generar archivos, un datset debe tener la etiqueta "proyecto".

En cada carpeta con archivos con assets (por ejemplo src/dagster_ibod/defs/dxvxm) debe haber un
archivo defs.yaml que asigne la etiqueta "proyecto" correcta a todos los assets."""

# dxvxd
PATH_DATA_DXVXD_INPUT = Path(PATH_DATA / "dxvxd" / "input" / CARPETA_INPUT_OBJETIVO)
PATH_DATA_DXVXD_INPUT_PEMANENTE = Path(PATH_DATA / "dxvxd" / "input" / "permanente")

# Otras

NUMERO_MAXIMO_FILAS_MUESTRA: int = 20

# User agents
"""Estos agentes permiten identificar nuestro programa en las consultas a través de internet."""

VERSION = "1.0"

CKAN_USER_AGENT = (
    f"Dagster-Automation/{VERSION} "
    f"(+https://github.com/ANGELMC113/automatizacion_ibod/tree/main/dagster-ibod; "
    f"ckanapi/{version('ckanapi')})"
)
"""Agente interno para nuestras subidas al CKAN."""

GENERIC_USER_AGENT = (
    f"IBOD-Automation/{VERSION} "
    f"(+https://iniciativabarcelonaopendata.cat/es/)")
"""Agente para acceder a páginas de terceros."""


# CKAN _________________________________________________________________________________________________________

CKAN_URL =  getenv("CKAN_URL")

CKAN = RemoteCKAN(
    CKAN_URL,
    getenv("CKAN_API_KEY"),
    user_agent=CKAN_USER_AGENT
)


# Cosas más específicas ________________________________________________________________________________________

SEED = 42
"""Semilla fija para hacer deterministas todos los algoritmos aleatorios."""

NA_SENTINELS = frozenset({
    "",
    "na",
    "n/a",
    "nan",
    "null",
    "none",
    "nd",
    "n/d",
    "-",
    "--",
    "s/d",
    "s/c",
})
"""Strings interpretados como NaNs."""

MAX_WORKERS = 4
"""Número de hilos máximos para ejecuciones en paralelo."""

UMBRAL_DIFERENCIA_ACTUALIZACION = 0.10
"""
Umbral máximo de filas perdidas o valores diferentes tras una actualización
(en un mismo intervalo de tiempo).

Ejemplo, si es 0.10:

- Si al actualizar un dataset anual, en el 2024, vemos que hay un 10% menos de filas,
saltará un error y se cancelará la actualización del histórico. Lo mismo sucede si
un 10% de valores son diferentes.
"""


# Simplificación de los datsets del IGN ------------------------------------------------------------------------

TOLERANCIAS = {
    "ccaa": 500,
    "prov": 500,
    "muni": 50
}
"""Distancia en metros que se pueden desplazar los vertices de las geometrías durante la simplificación."""

DISTANCIAS = {
    "ccaa": 500,
    "prov": 500,
    "muni": 50
}
"""Distancia en metros a lado y lado del buffer de suavizado."""

RADIO_CIUDADES_AUTONOMAS = 10
"""Radio en km del círculo que reemplaza las geometrías de las ciudades autónomas
en los datasets de CCAA y provincia."""

# Schema matching ----------------------------------------------------------------------------------------------

MIN_RATIO_SCHEMA_MATCHING = 0.65
"""Umbral mínimo de similitud de texto (entre 0.0 y 1.0) 
exigido en el schema matching para aceptar un candidato."""

N_MUESTRA_TIPOS = 10000
"""Número máximo de valores no nulos muestreados para 
inferir y validar el tipo de una columna en el schema matching."""


# Debug ________________________________________________________________________________________________________

if __name__ == "__main__":
    PATH_DATA.mkdir(exist_ok=True, parents=False)
    print("Dagster project folder:", PATH_DAGSTER)
    print("Created data folder at:", PATH_DATA)
