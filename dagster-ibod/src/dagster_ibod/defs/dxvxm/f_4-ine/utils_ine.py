# utils_ine.py
"""Funciones para los Notebooks del INEBase."""

import pandas as pd
import requests

from dateutil.relativedelta import relativedelta
from typing import Optional


def grupos_tabla(codigo_tabla: str, det: int = 0) -> pd.DataFrame:
    """
    Accede a la función GRUPOS_TABLA:
    
    "Obtener todos los grupos para una tabla específica. Una tabla está definida por diferentes grupos o combos
    de selección y cada uno de ellos por los valores que toman una o varias variables."

    det: indica el nivel de detalle. Valores válidos del parámetro: 0, 1 y 2.
    """
    url = f"https://servicios.ine.es/wstempus/js/ES/GRUPOS_TABLA/{codigo_tabla}?det={det}"

    response = requests.get(url)
    response.raise_for_status()

    return pd.DataFrame(response.json())


def valores_grupostabla(codigo_tabla: str, codigo_grupo: str, det: int = 0) -> pd.DataFrame:
    """
    Accede a la función VALORES_GRUPOSTABLA:
    
    "Obtener todos los valores de un grupo específico para una tabla dada. Una tabla está definida por
    diferentes grupos o combos de selección y cada uno de ellos por los valores que toman una o varias
    variables."

    det: indica el nivel de detalle. Valores válidos del parámetro: 0, 1 y 2.
    """
    url = f"https://servicios.ine.es/wstempus/js/ES/VALORES_GRUPOSTABLA/{codigo_tabla}/{codigo_grupo}?det={det}"
    
    response = requests.get(url)
    response.raise_for_status() 

    return pd.json_normalize(response.json())


def todos_valores_grupostabla(codigo_tabla: str, det: int = 0) -> list[pd.DataFrame]:
    """
    Accede a la función VALORES_GRUPOSTABLA para cada grupo de la tabla.
    Es decir, GRUPOS_TABLA -> VALORES_GRUPOSTABLA.
    
    det: indica el nivel de detalle. Valores válidos del parámetro: 0, 1 y 2.
    """
    grupos = grupos_tabla(codigo_tabla)
    codigos_grupos = list(grupos["Id"])

    return [valores_grupostabla(codigo_tabla, codigo_grupo, det) for codigo_grupo in codigos_grupos]


def datos_tabla(codigo_tabla: str, params: Optional[dict]=None, timeout=180) -> pd.DataFrame:
    """
    Accede a la función DATOS_TABLA: "Obtener datos para una tabla específica."

    Parámetros de consulta en params:
    - nult: devolver los n últimos datos o periodos.
    - det: ofrece mayor nivel de detalle de la información mostrada. Valores válidos son 0, 1 y 2.
    - tip: obtener la respuesta de las peticiones de modo más amigable (`A¿), incluir metadatos (`M¿) o ambos (`AM¿)¿.
    - tv: parámetro para filtrar, utilizado con el formato tv=id_variable:id_valor. Más información en Como filtrar datos de una tabla.
    - date:Obtener los datos entre dos fechas. El formato es date=aaaammdd:aaaammdd
    
    Otros parámetros:

    - timeout : int
        Tiempo máximo de espera de la petición.
    """
    url = (f"https://servicios.ine.es/wstempus/js/ES/DATOS_TABLA/{codigo_tabla}")
    
    response = requests.get(
        url,
        params=params,
        timeout=timeout
    )
    response.raise_for_status()

    data = response.json()

    if not data:
        return pd.DataFrame()

    if isinstance(data, dict) and "restricciones de volumen" in data.get("status", "").lower():
        raise PermissionError("La fuente no permite descargar tantos datos.")

    filas = []

    for serie in data:
        # Metadatos de la serie
        metadatos = {
            "COD": serie.get("COD"),
            "Nombre": serie.get("Nombre"),
            "Unidad": serie.get("T3_Unidad"),
            "Escala": serie.get("T3_Escala"),
        }

        # Una fila por observación
        for observacion in serie.get("Data", []):
            filas.append({
                **metadatos,
                **observacion
            })

    df = pd.DataFrame(filas)

    if "Fecha" in df.columns:
        df["Fecha"] = pd.to_datetime(df["Fecha"], utc=True).dt.tz_localize(None)

    return df


# def datos_tabla_auto(
#     codigo_tabla: str,
#     params: Optional[dict] = None,
#     interval_months: int = 12,
#     timeout: int = 180
# ) -> pd.DataFrame:
#     """
#     Obtiene los datos de una tabla del INE dividiendo automáticamente
#     el rango de fechas en intervalos para evitar restricciones de volumen.

#     Parámetros
#     ----------
#     codigo_tabla : str
#         Código de la tabla del INE.

#     params : dict, optional
#         Parámetros de consulta. Debe incluir:
#             date: "aaaammdd:aaaammdd"

#         El resto de parámetros se mantienen en todas las peticiones.

#     interval_months : int, default=12
#         Número de meses de cada intervalo.

#     timeout : int, default=180
#         Tiempo máximo de espera de cada petición.

#     Returns
#     -------
#     pd.DataFrame
#         DataFrame con todos los datos concatenados.
#     """

#     if interval_months < 1:
#         raise ValueError("interval_months debe ser mayor o igual a 1.")

#     params = params.copy() if params is not None else {}

#     if "date" not in params:
#         raise ValueError("Es necesario especificar el parámetro 'date'.")

#     # Extraer fechas inicial y final
#     fecha_inicio_str, fecha_fin_str = params["date"].split(":")

#     fecha_inicio = pd.to_datetime(fecha_inicio_str, format="%Y%m%d")
#     fecha_fin = pd.to_datetime(fecha_fin_str, format="%Y%m%d")

#     if fecha_inicio > fecha_fin:
#         raise ValueError("La fecha inicial no puede ser posterior a la final.")

#     resultados = []

#     inicio = fecha_inicio

#     while inicio <= fecha_fin:

#         # Calcular final del intervalo
#         fin = min(
#             inicio + relativedelta(months=interval_months) - pd.Timedelta(days=1),
#             fecha_fin
#         )

#         # Preparar parámetros de esta petición
#         params_intervalo = params.copy()
#         params_intervalo["date"] = (
#             f"{inicio.strftime('%Y%m%d')}:"
#             f"{fin.strftime('%Y%m%d')}"
#         )

#         print(f"Descargando {params_intervalo['date']}...")

#         df = datos_tabla(
#             codigo_tabla,
#             params=params_intervalo,
#             timeout=timeout
#         )

#         if not df.empty:
#             resultados.append(df)

#         # Siguiente intervalo
#         inicio = fin + pd.Timedelta(days=1)

#     if not resultados:
#         return pd.DataFrame()

#     return (
#         pd.concat(resultados, ignore_index=True)
#         .drop_duplicates()
#         .sort_values(
#             ["COD", "Fecha"],
#             ignore_index=True
#         )
#     )