# columns.py
"""Definición de columnas estándar y sus especificaciones
para el schema matching."""

from dataclasses import dataclass
from typing import Any, Literal

from dagster_ibod.config import MIN_RATIO_SCHEMA_MATCHING


ColumnKind = Literal["int", "float", "str", "datetime", "bool", "any"]


@dataclass(frozen=True)
class SimpleColumnSpec:
    """Clase para describir a una columna mediante su nombre, tipo, alias y nulos."""

    name: str
    """Nombre canónico final que tendrá la columna en el dataset de salida."""

    kind: ColumnKind
    """ "int", "float", "str", "datetime", "bool", "any" """

    aliases: tuple[str, ...] = () # tuple de strs (inmutable, no como una lista)
    """Alias (se normalizarán) en orden de prioridad."""

    min_ratio: float = MIN_RATIO_SCHEMA_MATCHING
    """Umbral mínimo de similitud de texto (0.0 a 1.0) para la capa de no exactitud."""

    allow_nans: bool = True
    """Si es False, los NaN deben resolverse usando `nan_value` o fallar si `nan_value=None`."""

    nan_value: Any = None
    """Valor de sustitución para NaN cuando `allow_nans=False` (si es None, no sustituye)."""


# Columnas estándar ____________________________________________________________________________________________
"""
Nos interesa que estas columnas:
- Siempre se llamen igual.
- Que tengan los mismos tipos.
- Algunas, que tengan unos valores ya esperados.
"""
TIMESTAMP = "Descarga"

ANYO = "Año"
ANYO_CAT = "Any"

CCAA = "Comunidad autónoma"
CCAA_CAT = "Comunitat autònoma"

PROV = "Provincia"
PROV_CAT = "Província"

MUNI = "Municipio"
MUNI_CAT = "Municipi"

PJUD = "Partido judicial"
PJUD_CAT = "Partit judicial"

COD_CCAA = "Código de comunidad autónoma"
COD_CCAA_CAT = "Codi de comunitat autònoma"

COD_PROV = "Código de provincia"
COD_PROV_CAT = "Codi de província"

COD_MUNI = "Código de municipio"
COD_MUNI_CAT = "Codi de municipi"

COD_PJUD = "Código de partido judicial"
COD_PJUD_CAT = "Codi de partit judicial"


# Columnas del Portal de la Delegación del Gobierno contra la VG -----------------------------------------------

# Dataset 1

DENUNCIA = "Denuncia -2-"
FEMINICIDIOS = "Feminicidios pareja o expareja"
HUERFANOS = "Huérfanas y huérfanos menores de edad -1-"

# Dataset 2

DENUNCIAS = "Número de denuncias por violencia de género"


# Especificaciones para el schema matching _____________________________________________________________________
"""
Esto facilita los mapeos desde las columnas desargadas.
Los alias se estandarizan (no se distinguen mayúsculas ni otras cosas).

Nota: importante poner una coma si solo hay un alias para que siga siendo una tupla.
"""
COLUMNS_SPECS: dict[str, SimpleColumnSpec] = {

    # Transversales ------------------------------

    ANYO: SimpleColumnSpec(
        name=ANYO,
        kind="int",
        aliases=("año", "anyo", "anno", "ano", "year", "any")
    ),
    CCAA: SimpleColumnSpec(
        name=CCAA,
        kind="str",
        aliases=("ccaa", "comunidad autonoma", "autonomia", "comunidad o ciudad autonoma")
    ),
    PROV: SimpleColumnSpec(
        name=PROV,
        kind="str",
        aliases=("provincia", )
    ),
    PJUD: SimpleColumnSpec(
        name=PJUD,
        kind="str",
        aliases=("nom", "partido judicial", "pj", "pjud")
    ),


    # Portal Delegación VG ------------------------------

    # Dataset 1

    DENUNCIA: SimpleColumnSpec(
        name=DENUNCIA,
        kind="str",
        aliases=("denuncia -2-", "denuncia")
    ),
    FEMINICIDIOS: SimpleColumnSpec(
        name=FEMINICIDIOS,
        kind="int",
        aliases=("Feminicidios pareja o expareja", "feminicidios")
    ),
    HUERFANOS: SimpleColumnSpec(
        name=HUERFANOS,
        kind="int",
        aliases=("Huérfanas y huérfanos menores de edad -1-", "huerfanos")
    ),

    # Dataset 2

    DENUNCIAS: SimpleColumnSpec(
        name=DENUNCIAS,
        kind="int",
        aliases=(
            "Número de denuncias por violencia de género", "numero de denuncias", 
            "denuncias por vg", "denuncias")
    ),

}