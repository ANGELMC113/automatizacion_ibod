# utils_ine.py
"""Funciones para los Notebooks del INEBase."""

import pandas as pd
import requests

from concurrent.futures import ThreadPoolExecutor, as_completed
from dateutil.relativedelta import relativedelta
from typing import Optional

from dagster_ibod.asset_imports import *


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


def _construir_intervalos(
    date: str,
    interval_months: int,
) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """
    Construir intervalos para datos_tabla_auto, desmontado el parámetro date.
    """
    if ":" not in str(date):
        raise ValueError("El parámetro 'date' debe tener el formato 'aaaammdd:aaaammdd'.")

    fecha_inicio_str, fecha_fin_str = str(date).split(":", maxsplit=1)
    fecha_inicio = pd.to_datetime(fecha_inicio_str, format="%Y%m%d")
    fecha_fin = pd.to_datetime(fecha_fin_str, format="%Y%m%d")

    if fecha_inicio > fecha_fin:
        raise ValueError("La fecha inicial no puede ser posterior a la final.")

    intervalos: list[tuple[pd.Timestamp, pd.Timestamp]] = []
    inicio = fecha_inicio

    while inicio <= fecha_fin:
        fin = min(
            inicio + relativedelta(months=interval_months) - pd.Timedelta(days=1),
            fecha_fin,
        )
        intervalos.append((inicio, fin))
        inicio = fin + pd.Timedelta(days=1)

    return intervalos


def datos_tabla_auto(
    codigo_tabla: str,
    intervalos: Optional[list[tuple[pd.Timestamp, pd.Timestamp]]] = None,
    params: Optional[dict] = None,
    interval_months: int = 12,
    timeout: int = 180,
    max_workers: int = MAX_WORKERS,
) -> pd.DataFrame:
    """
    Obtiene los datos de una tabla del INE dividiendo automáticamente
    el rango de fechas en intervalos para evitar restricciones de volumen.

    Acepta una lista de intervalos o usa el parámetro "date" en params.

    Parámetros
    ----------
    codigo_tabla : str
        Código de la tabla del INE.

    params : dict, optional
        Parámetros de consulta. Si no se pasa "intervalos", debe incluir:
            date: "aaaammdd:aaaammdd"

        El resto de parámetros se mantienen en todas las peticiones.

    interval_months : int, default=12
        Número de meses de cada intervalo.
        Solo se utiliza si no se proporcionan intervalos.

    timeout : int, default=180
        Tiempo máximo de espera de cada petición.

    Returns
    -------
    pd.DataFrame
        DataFrame con todos los datos concatenados.
    """

    if interval_months < 1:
        raise ValueError("interval_months debe ser mayor o igual a 1.")

    if max_workers < 1:
        raise ValueError("max_workers debe ser mayor o igual a 1.")
    
    params_base = params.copy() if params is not None else {}

    # Si no se pasan intervalos, se usa "date"
    if intervalos is None:
        if "date" not in params_base or ":" not in str(params_base["date"]):
            raise ValueError("Es necesario especificar el parámetro 'date' con formato 'aaaammdd:aaaammdd'.")
        intervalos = _construir_intervalos(params_base["date"], interval_months)

    # Si se pasa una lista vacía a intervalos, devolver df vacío
    if not intervalos:
        return pd.DataFrame()
    
    def _descargar_tramo(tramo: tuple[pd.Timestamp, pd.Timestamp]) -> pd.DataFrame:
        ini, fin = tramo
        rango_str = f"{ini.strftime('%Y%m%d')}:{fin.strftime('%Y%m%d')}"
        print(f"Descargando {rango_str}...")

        params_intervalo = params_base.copy()
        params_intervalo["date"] = rango_str

        return datos_tabla(
            codigo_tabla,
            params=params_intervalo,
            timeout=timeout,
        )

    resultados: list[pd.DataFrame] = []
    workers = min(max_workers, len(intervalos))

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(_descargar_tramo, tramo): tramo
            for tramo in intervalos
        }

        for future in as_completed(futures):
            tramo = futures[future]
            # Propaga la excepción para no producir datos incompletos silenciosos
            df_tramo = future.result()
            if not df_tramo.empty:
                resultados.append(df_tramo)

    if not resultados:
        return pd.DataFrame()

    df_total = pd.concat(resultados, ignore_index=True).drop_duplicates()

    columnas_orden = [c for c in ["COD", "Fecha"] if c in df_total.columns]
    if columnas_orden:
        df_total = df_total.sort_values(columnas_orden, ignore_index=True)

    return df_total