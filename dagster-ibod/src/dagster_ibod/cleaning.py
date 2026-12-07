# cleaning.py
"""Funciones para la limpieza de datos."""

import numpy as np
import pandas as pd

from typing import Iterable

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


def normalize_na_values(
    df: pd.DataFrame,
    *,
    na_values: Iterable[str] = NA_SENTINELS,
) -> pd.DataFrame:
    """
    Convierte valores centinela (cadenas como 'NA', 'n/d', '-', '', etc.)
    en `np.nan` estándar de pandas en las columnas de texto/objeto.
    """
    out = df.copy()
    na_norm_set = {_normalize_na_token(v) for v in na_values}
    object_cols = out.select_dtypes(include=["object", "string"]).columns

    for col in object_cols:
        # Conserva valores ya nulos o no-string (p. ej. objetos mixtos)
        def _clean_cell(val: object) -> object:
            if pd.isna(val):
                return np.nan
            if isinstance(val, str):
                cleaned = _normalize_na_token(val)
                return np.nan if cleaned in na_norm_set else val
            return val

        out[col] = out[col].map(_clean_cell)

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

    # Schema matching
    df, _ = apply_schema_mapping(df, columnas_necesarias)

    return df
