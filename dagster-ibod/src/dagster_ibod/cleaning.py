# cleaning.py
"""Funciones para la limpieza de datos."""

import numpy as np
import pandas as pd

from typing import Any, cast, Iterable

from .columns import *
from .config import *
from .schema_matching import apply_schema_mapping
from .utils import *


# Limpieza _____________________________________________________________________________________________________

def _normalize_na_token(value: str) -> str:
    """Aplica el criterio estándar de normalización para valores y centinelas de NaN."""
    return normalize_text(
        value,
        strip=True,
        camel_to_snake=False,
        remove_accents=False,
        lowercase=True,
        alnum_underscores=False,
    )


def _is_scalar_na(val: object) -> bool:
    """Comprueba de forma segura si un valor escalar es nulo sin romper con contenedores."""
    if val is None:
        return True
    if isinstance(val, (list, tuple, dict, set, frozenset)):
        return False
    try:
        result = pd.isna(cast(Any, val))
    except (TypeError, ValueError):
        return False
    if isinstance(result, (bool, np.bool_)):
        return bool(result)
    return False


def _clean_na_cell(
    val: object,
    na_norm_set: frozenset[str],
    *,
    na_sentinel: object = np.nan,
) -> object:
    """Convierte un valor centinela en el centinela de nulos indicado."""
    if _is_scalar_na(val):
        return na_sentinel
    if isinstance(val, str):
        cleaned = _normalize_na_token(val)
        return na_sentinel if cleaned in na_norm_set else val
    return val


def normalize_na_values(
    df: pd.DataFrame,
    *,
    na_values: Iterable[str] = NA_SENTINELS,
) -> pd.DataFrame:
    """
    Convierte valores centinela (cadenas como 'NA', 'n/d', '-', '', etc.)
    en nulos estándar de pandas en las columnas de texto/objeto.
    """
    out = df.copy()
    na_norm_set = frozenset(_normalize_na_token(v) for v in na_values)

    object_cols = out.select_dtypes(include=["object"]).columns
    for col in object_cols:
        out[col] = out[col].map(
            lambda val: _clean_na_cell(val, na_norm_set, na_sentinel=np.nan)
        )

    string_cols = out.select_dtypes(include=["string"]).columns
    for col in string_cols:
        out[col] = out[col].map(
            lambda val: _clean_na_cell(val, na_norm_set, na_sentinel=pd.NA)
        ).astype(out[col].dtype)

    return out


def limpieza_inicial(
    df: pd.DataFrame,
    columnas_necesarias: list[SimpleColumnSpec]
) -> pd.DataFrame:
    """Limpieza inicial de un dataset descargado.
    
    Hace lo siguiente:

    1. Normalización de NaNs no estándar

    2. Schema matching:
        - Mapea las columnas de entrada con las necesarias de salida.
        - Comprueba que no faltan columnas.
        - Convierte los tipos a los tipos esperados.
    """
    # Normalizar NaNs
    df = normalize_na_values(df.copy())

    # TODO DEBUG
    print("memory_usage tras normalize_na_values:", df.memory_usage(deep=True))

    # Schema matching
    df, _ = apply_schema_mapping(df, columnas_necesarias)

    return df
