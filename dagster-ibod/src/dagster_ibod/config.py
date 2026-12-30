# config.py

import dagster as dg
import pandas as pd
import tomllib

from ckanapi import RemoteCKAN
from dataclasses import dataclass
from datetime import date
from dotenv import load_dotenv
from importlib.metadata import version
from os import getenv, path as ospath
from pathlib import Path
from typing import Iterator


# Configuración de la automatización ___________________________________________________________________________

TOML_PATH = Path(__file__).resolve().parents[2] / "config" / "parametros_ejecucion.toml"

"""
Cada año, se debe:

1. Crear una nueva carpeta dentro de data/input (PATH_DATA_INPUT)
    con los datos de entrada para el año objetivo.

2. Poner el nombre de la carpeta en config/parametros_ejecucion.toml.

3. Poner las fechas de actualización en config/parametros_ejecucion.toml.
    - Una fecha por defecto para todos los datasets.
    - Posibilidad de asignar fechas en concreto a cada dataset.
"""

@dataclass(frozen=True)
class FechasDataset:
    """Fcha de inicio y fin de actualización de un dataset."""
    inicio: pd.Timestamp
    fin: pd.Timestamp

    def __iter__(self) -> Iterator[pd.Timestamp]:
        yield self.inicio
        yield self.fin

@dataclass(frozen=True)
class ParametrosToml:
    """Objeto que guarda los parámetros de config/parametros_ejecucion.toml:
    - Valores generales (carpeta de entrada y fechas por defecto)
    - Overrides de fechas por dataset."""
    carpeta_input: str
    fechas_default: FechasDataset
    fechas_por_dataset: dict[str, FechasDataset]


def _validar_coherencia_fechas(fechas: FechasDataset) -> None:
    """Comprueba que la fecha de inicio no sea posterior a la fecha de fin y que la de fin no sea futura."""
    if pd.isna(fechas.inicio) or pd.isna(fechas.fin):
        raise ValueError(f"Fechas inválidas para el dataset. Inicio: {fechas.inicio} Fin: {fechas.fin}")

    assert fechas.inicio <= fechas.fin, (
        "La fecha inicial de descarga no puede ser posterior a la fecha final. "
        f"Inicio: {fechas.inicio} "
        f"Fin: {fechas.fin} "
    )

    # Con fechas futuras, algunos datasets guardarían el año en curso como si estuviera completo
    if fechas.fin > pd.Timestamp.today():
        raise ValueError(f"La fecha final de descarga no puede ser futura. Fin: {fechas.fin.date()}")


def _a_timestamp(valor: str) -> pd.Timestamp:
    """Convierte una fecha ISO o date nativa a pd.Timestamp."""
    if isinstance(valor, date) and not isinstance(valor, pd.Timestamp):
        return pd.Timestamp(valor.isoformat())
    return pd.Timestamp(valor)


def _construir_fechas(origen: dict[str, str]) -> FechasDataset:
    """Construye y valida un FechasDataset a partir de un diccionario."""
    fechas = FechasDataset(
        inicio=_a_timestamp(origen["inicio"]),
        fin=_a_timestamp(origen["fin"]),
    )
    _validar_coherencia_fechas(fechas)
    return fechas


def _cargar_toml(ruta_toml: Path) -> ParametrosToml:
    """Carga defaults y overrides por dataset desde un archivo TOML,
    validando la coherencia de todas las fechas."""
    with ruta_toml.open("rb") as f:
        raw = tomllib.load(f)

    defaults = raw.get("defaults", {})
    fechas_default = _construir_fechas(defaults)

    datasets_raw = raw.get("datasets", {})
    fechas_por_dataset: dict[str, FechasDataset] = {}

    for nombre, overrides in datasets_raw.items():
        merged = {**defaults, **overrides}
        fechas_por_dataset[nombre] = _construir_fechas(merged)

    return ParametrosToml(
        carpeta_input=str(defaults["carpeta_input"]),
        fechas_default=fechas_default,
        fechas_por_dataset=fechas_por_dataset,
    )


PARAMETROS_TOML: ParametrosToml = _cargar_toml(TOML_PATH)
"""Fechas de actualización (inicio y fin) de cada dataset fuente."""


def fechas_actualizacion_dataset(dataset: str) -> FechasDataset:
    """Devuelve las fechas del dataset o, si no tiene override, las genéricas."""
    return PARAMETROS_TOML.fechas_por_dataset.get(dataset, PARAMETROS_TOML.fechas_default)


# Metadatos ____________________________________________________________________________________________________

# Las políticas de freshness están en desarrollo en Dagster. No se usan por ahora.

# FRESHNESS_ANUAL = dg.FreshnessPolicy.time_window(
#     warn_window=timedelta(days=365),
#     fail_window=timedelta(days=730),
# )


# Constantes ___________________________________________________________________________________________________

PROYECTOS: set = {
    "espanya",
    "catalunya",
    "lleida",
    "santa_coloma",
    "tenerife",
    "icd",
    "reus",
}
"""Posibles labels de proyecto.
Es importante que se escriban exactamente como aquí."""

PROYECTO_GENERICO = "generico"
"""Label para elementos que no se relacionan con un solo proyecto."""

# Paths

PATH_SRC_DAGSTER = Path(ospath.dirname(ospath.abspath(__file__)))
PATH_DAGSTER = PATH_SRC_DAGSTER.parent.parent
PATH_DATA = Path(PATH_DAGSTER / "data")

# Carpetas por proyecto
"""Importante:

Para que se puedan generar archivos, un datset debe tener la etiqueta "proyecto".

En cada carpeta con archivos con assets (por ejemplo src/dagster_ibod/defs/dxvxm) debe haber un
archivo defs.yaml que asigne la etiqueta "proyecto" correcta a todos los assets."""

# dxvxm
PATH_DATA_DXVXM_INPUT = Path(PATH_DATA / "dxvxm" / "input" / PARAMETROS_TOML.carpeta_input)
PATH_DATA_DXVXM_INPUT_PERMANENTE = Path(PATH_DATA / "dxvxm" / "input" / "permanente")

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

# Asumiendo que buscamos dagster-ibod/.env
ENV_PATH = Path(__file__).resolve().parents[2] / ".env"
load_dotenv(dotenv_path=ENV_PATH)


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

DEFAULT_EXECUTOR = dg.in_process_executor # Ejecución serial, sin paralelismo de assets, para ahorrar recursos.

MAX_WORKERS = 2 # Número de workers en paralelismo de Python (en un mismo asset de Dagster)
"""Número de hilos máximos para ejecuciones en paralelo."""

UMBRAL_FILAS_PERDIDAS = 0.10
"""
Proporción máxima de filas de un histórico que se pueden perder en un año al actualizarlo.
Una fila se pierde si se elimina o si cambia alguno de sus valores.

Ejemplo, si es 0.10:

- Si al actualizar el 2024 se pierde un 3% de las filas, se actualiza y se guarda un warning.
- Si se pierde un 11%, salta un error y se cancela la actualización del histórico.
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
