# config.py

import dagster as dg

from datetime import timedelta
from ckanapi import RemoteCKAN
from dotenv import load_dotenv
from importlib.metadata import version
from os import getenv, path as ospath
from pathlib import Path

# Configuración de la automatización ___________________________________________________________________________

load_dotenv("../../.env")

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

ANYO_OBJETIVO = getenv("ANYO_OBJETIVO", "2025")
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

# Columnas estándar ____________________________________________________________________________________________
"""
Nos interesa que estas columnas:
- Siempre se llamen igual
- Siempren tengan los mismos valores
"""
ANYO = "Año"
ANYO_CAT = "Any"

CCAA = "Comunidad autónoma"
CCAA_CAT = "Comunitat autònoma"

PROV = "Provincia"
PROV_CAT = "Província"

MUNI = "Municipio"
MUNI_CAT = "Municipi"

COD_CCAA = "Código de comunidad autónoma"
COD_CCAA_CAT = "Codi de comunitat autònoma"

COD_PROV = "Código de provincia"
COD_PROV_CAT = "Codi de província"

COD_MUNI = "Código de municipio"
COD_MUNI_CAT = "Codi de municipi"


# Cosas más específicas ________________________________________________________________________________________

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


# Debug ________________________________________________________________________________________________________

if __name__ == "__main__":
    PATH_DATA.mkdir(exist_ok=True, parents=False)
    print("Dagster project folder:", PATH_DAGSTER)
    print("Created data folder at:", PATH_DATA)
