# utils.py
"""Funciones para los Notebooks del Idescat."""

import pandas as pd
import requests

from pyjstat import pyjstat
from typing import Optional


def tabla_idescat(
    codigo_estadistica: str,
    codigo_nodo: str,
    codigo_tabla: str,
    codigo_dataset: str,
    params: Optional[dict] = None
) -> pd.DataFrame:
    """
    Extraer la tabla a través de la api taules/v2/ del Idescat.
    """

    url = f"https://api.idescat.cat/taules/v2/{codigo_estadistica}/{codigo_nodo}/{codigo_tabla}/{codigo_dataset}/data"

    response = requests.get(url, params)

    response.raise_for_status()

    dataset = pyjstat.Dataset.read(response.text)
    return dataset.write("dataframe")