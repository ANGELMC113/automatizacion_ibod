# input_output.py
"""Funciones para la lectura y escritura de datos."""

import dagster as dg
import duckdb
import pandas as pd

from collections.abc import Generator, Mapping
from pathlib import Path
from typing import Optional

from dagster_ibod.columns import *
from dagster_ibod.config import (
    FECHA_INICIO_ACTUALIZACION,
    FECHA_FIN_ACTUALIZACION,
    UMBRAL_DIFERENCIA_ACTUALIZACION
)
from .utils import (
    buscar_version_mas_reciente,
    enriched_output,
    get_asset_key,
    get_csv_path,
    obtener_intervalo_anual,
    timestamp_YYYYMMDD_hhmmss,
    VersionAntiguaNoEncontradaError
)

# Input / output _______________________________________________________________________________________________


# Pandas IO ----------------------------------------------------------------------------------------------------

def exportar_pandas_df(
    context: dg.AssetExecutionContext,
    df: pd.DataFrame,
    output_name: Optional[str] = None,
    fix_types: bool = True
) -> dg.Output:
    """Exportar el data_frame de acuerdo con los metadatos del asset. Devuelve un dg.Output.

    Gestiona la subida al CKAN de acuerdo con los metadatos del asset definido con context y output_name.

    Si fix_types no es False, convierte las columnas numéricas de str a float o int (conservando NaNs).
    
    El data_frame se exporta sin índice y separado por tabulador
    (en formato TSV, pero muchas veces se nombra CSV).
    """
    if fix_types:

        # Arreglar tipos
        df = df.copy() # Evitamos cambiar el df original (necesario para dg.multiasset)

        for col in df.select_dtypes(include="object").columns:
            numeric = pd.to_numeric(df[col], errors="coerce")

            if numeric.notna().equals(df[col].notna()):
                df[col] = numeric

    # Guardar a CSV
    path = get_csv_path(context, output_name)
    df.to_csv(
        path,
        index=False,
        sep="\t",
        encoding="utf-8-sig",
        decimal=',',
        float_format='%.2f',
        na_rep="",
    )
    # Nota: Flourish no lee correctamente ";". Si se usa tabulador, se debe usar la extensión .tsv.
        # Quizás esto solo le ocurre a plantillas con versiones viejas.

    return enriched_output(context, path, output_name)


def exportar_varios_pandas_df(
    context: dg.AssetExecutionContext,
    dfs: Mapping[str, pd.DataFrame]
) -> Generator[dg.Output, None, None]:
    """Exportar los diversos DataFrames de un contexto."""

    for output_name, df in dfs.items():
        yield exportar_pandas_df(
            context=context,
            df=df,
            output_name=output_name,
        )


def tsv_a_pandas_df(path: str | Path, **kwargs: Any) -> pd.DataFrame:
    """Leer TSV en formato estándar permitiendo sobrescribir o añadir opciones de read_csv."""
    # Para datasets input del flujo se puede
    # usar una lectura custom en lugar de esta.

    read_options: dict[str, Any] = {
        "sep": "\t",
        "encoding": "utf-8-sig",
        "decimal": ",",
        "na_values": "",
    }
    read_options.update(kwargs)

    return pd.read_csv(path, **read_options)


# DuckDB IO ----------------------------------------------------------------------------------------------------

# TODO
"""
DuckDB no tiene parámetros DECIMAL_SEPARATOR ni ENCODING (en la siguiente función se han puesto, pero no son
correctos, darían error a fecha de diciembre de 2026).

- Tema encoding es sencillo: DuckDB solo escribe a UTF-8.
    - Flourish no parece aceptar UTF-8 si no tiene el BOM (Byte Order Mark; EF BB BF; unos bytes extra).
    - pandas permite añadirlo con utf-8-sig.
    - Según el ChatGPT, DuckDB no añade el BOM. Habría que añadirlo a posteriori.

- Tema separador decimal:

    DuckDB no permite definir el tipo se separador decimal en COPY TO.
    Eso significa que para mantener las comas en los números, hay que convertir las columnas numéricas a str
    (y en la lectura al revés, pero sí que hay un parámetro para eso; la lectura no es un problema).

Hay 2 opciones: 

A. Convertir a un dataframe de pandas antes de exportar. Es menos eficiente pero más simple.
    Esto soluciona tanto el separador decimal como el encoding.

B. Arreglar ambas cosas:

- De alguna forma, convertir todas las columnas numéricas en str, sustituyendo el punto por una coma.
    Esto debería de transformar una query original en una query con REPLACE para esas columnas.
    Es algo complejo y no se ha desarrollado.

- Añadir los bytes del BOM de forma manual con python justo después de exportar el archivo.
"""

# Este código daría error

# def exportar_query(
#     context: dg.AssetExecutionContext,
#     query: str,
#     output_name: Optional[str] = None,
#     connection: Optional[duckdb.DuckDBPyConnection] = None,
# ) -> dg.Output:
#     """Exporta el resultado de una query DuckDB directamente a TSV."""

#     asset_key = _get_asset_key(context, output_name)
#     metadata = context.assets_def.metadata_by_key[asset_key]

#     exportar = metadata.get("exportar_csv", True)

#     if not isinstance(exportar, bool):
#         print("Valor inesperado para exportar_csv. Se exportará igualmente.")
#         exportar = True

#     if not exportar:
#         raise ValueError(
#             "No se puede generar un output sin exportar_csv."
#         )

#     path = _get_csv_path(context, output_name)

#     # Escapar la ruta para introducirla en SQL
#     path_sql = str(path.resolve()).replace("\\", "/").replace("'", "''")

#     sql = f"""
#         COPY (
#             {query}
#         )
#         TO '{path_sql}'
#         (
#             FORMAT CSV,
#             DELIMITER '\\t',
#             HEADER TRUE,
#             ENCODING 'LATIN1',
#             DECIMAL_SEPARATOR ',',
#             FORCE_QUOTE *,
#             NULL ''
#         )
#     """

#     if connection is not None:
#         connection.execute(sql)
#     else:
#         with duckdb.connect() as conn:
#             conn.execute(sql)

#     _gestionar_ckan(path, metadata)

#     return _enriched_output(
#         context,
#         path,
#         output_name,
#         csv_path=path,
#     )


# No exportar: usar el válido más reciente ---------------------------------------------------------------------

def version_antigua(
    context: dg.AssetExecutionContext,
    error: Optional[Exception] = None,
    output_name: Optional[str] = None,
) -> dg.Output:
    """
    Recupera la última versión CSV disponible de un asset.

    Devuelve un dg.Output con los metadatos habituales,
    sin volver a exportar el CSV.
    """
    asset_key = get_asset_key(context, output_name)

    # Recuperar la versión más reciente
    path = buscar_version_mas_reciente(context, output_name)

    # Guardar waning
    if error is not None:
        context.log.warning(
            f"El asset {asset_key} ha encontrado errores.\n"
            f"Se utilizará una versión antigua: {path.name}\n"
            f"Error encontrado: {error!r}"
        )

    return enriched_output(
        context,
        path,
        output_name,
        metadata_extra={
            "version_antigua": True,
        },
    )


def versiones_antiguas(
    context: dg.AssetExecutionContext,
    error: Optional[Exception]
) -> Generator[dg.Output, None, None]:
    """
    Recupera las últimas versiones CSV de varios outputs.

    Permite utilizar:
        yield from versiones_antiguas(context, [...])
    """
    output_names = sorted(context.op_execution_context.selected_output_names)

    for output_name in output_names:
        yield version_antigua(
            context,
            error=error,
            output_name=output_name,
        )


# Datasets históricos / registros ______________________________________________________________________________

def _validar_cambios_historicos(
    df_anterior_periodo: pd.DataFrame,
    df_nuevo: pd.DataFrame,
    umbral_caida_filas: float = UMBRAL_DIFERENCIA_ACTUALIZACION,
    umbral_valores_distintos: float = UMBRAL_DIFERENCIA_ACTUALIZACION,
) -> None:
    """
    Valida que los datos nuevos no reduzcan en más de un umbral el número de filas
    ni superen un umbral de valores distintos respecto al tramo histórico sustituido.
    """
    n_anterior = len(df_anterior_periodo)
    n_nuevo = len(df_nuevo)

    # 1. Comprobar reducción de filas
    if n_anterior > 0:
        reduccion_filas = (n_anterior - n_nuevo) / n_anterior
        if reduccion_filas > umbral_caida_filas:
            raise ValueError(
                f"Actualización cancelada: el número de filas se reduce un "
                f"{reduccion_filas:.1%} ({n_anterior} -> {n_nuevo}), "
                f"superando el límite permitido del {umbral_caida_filas:.0%}."
            )

    # 2. Comprobar porcentaje de valores (celdas) distintos
    columnas_comunes = [
        col for col in df_anterior_periodo.columns
        if col in df_nuevo.columns and col != TIMESTAMP
    ]
    n_comparables = min(n_anterior, n_nuevo)

    if n_comparables > 0 and columnas_comunes:
        base_ant = df_anterior_periodo.iloc[:n_comparables][columnas_comunes].reset_index(drop=True)
        base_nvo = df_nuevo.iloc[:n_comparables][columnas_comunes].reset_index(drop=True)

        # Tratar NaN/None iguales como coincidencia; cualquier otra diferencia cuenta como cambio
        distintos = (base_ant != base_nvo) & ~(base_ant.isna() & base_nvo.isna())
        total_celdas = distintos.size
        n_distintos = int(distintos.to_numpy().sum())

        proporcion_distintos = n_distintos / total_celdas
        if proporcion_distintos > umbral_valores_distintos:
            raise ValueError(
                f"Actualización cancelada: el porcentaje de valores distintos es del "
                f"{proporcion_distintos:.1%} ({n_distintos}/{total_celdas} celdas), "
                f"superando el límite permitido del {umbral_valores_distintos:.0%}."
            )

        
def actualizar_historico(
    context: dg.AssetExecutionContext,
    dataset_nuevo: Path,
    columna_temporal: str = ANYO,
    frecuencia: str = "Y",
) -> pd.DataFrame:
    """
    Actualiza un dataset histórico sustituyendo los periodos
    completos comprendidos en el intervalo de actualización (siempre que pase la validación).

    Si no se encuentra el histórico, se crea con los nuevos datos y se manda un warning.

    Añade la columna TIMESTAMP.
    """
    # Cargar datos nuevos
    df_nuevo = tsv_a_pandas_df(dataset_nuevo)

    # Añadir timestamp
    df_nuevo[TIMESTAMP] = timestamp_YYYYMMDD_hhmmss()

    # Obtener intervalo de actualización
    if frecuencia == "Y":
        periodo_inicio, periodo_fin = obtener_intervalo_anual(
            FECHA_INICIO_ACTUALIZACION,
            FECHA_FIN_ACTUALIZACION
        )

    # TODO: añadir frecuencias según sean necesarias para 
        # datasets con otro tipo de temporalidad
    else:
        raise NotImplementedError(f"Frecuencia todavía no implementada: {frecuencia}")

    hay_periodos_completos = periodo_inicio <= periodo_fin
    if not hay_periodos_completos:
        context.log.warning(
            f"El intervalo [{FECHA_INICIO_ACTUALIZACION}, {FECHA_FIN_ACTUALIZACION}] "
            "no contiene ningún año completo; no se eliminarán años del histórico."
        )

    try:
        # Recuperar histórico
        df_anterior = tsv_a_pandas_df(buscar_version_mas_reciente(context))

        if hay_periodos_completos:
            mascara_periodo = df_anterior[columna_temporal].between(periodo_inicio, periodo_fin)
            df_anterior_periodo = df_anterior[mascara_periodo]

            _validar_cambios_historicos(df_anterior_periodo, df_nuevo)

            # Eliminar del histórico periodos que se van a actualizar
            df_anterior = df_anterior[~mascara_periodo]
            # TODO: esto será más complicado si la columna de la temporalidad no son enteros

        # Incorporar nuevos datos
        df = pd.concat([df_anterior, df_nuevo], ignore_index=True)

    except VersionAntiguaNoEncontradaError:
        context.log.warning(
            "No se ha encontrado una versión histórica del dataset. "
            "Se inicializará el histórico utilizando únicamente los nuevos datos."
        )
        df = df_nuevo

    return df