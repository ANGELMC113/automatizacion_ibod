# input_output.py
"""Funciones para la lectura y escritura de datos."""

import dagster as dg
import pandas as pd

from collections.abc import Sequence, Generator, Mapping
from pathlib import Path
from typing import Optional

from dagster_ibod.columns import *
from dagster_ibod.config import FechasDataset, PATH_DATA, UMBRAL_DIFERENCIA_ACTUALIZACION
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

    # Los assets reciben paths relativos a data/. Si el path es absoluto, se usa tal cual.
    return pd.read_csv(PATH_DATA / path, **read_options)


# DuckDB IO ----------------------------------------------------------------------------------------------------

# Sección sin desarrollar
# import duckdb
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

class ValidacionHistoricoError(Exception):
    """Error acumulado cuando una actualización histórica no supera las reglas."""


def _validar_cobertura_temporal(
    df_anterior: pd.DataFrame,
    df_nuevo: pd.DataFrame,
    columna_temporal: str,
) -> set:
    """
    Comprueba que el conjunto de temporalidades del nuevo dataset
    incluye todas las del histórico filtrado. Devuelve la intersección.

    Levanta un ValueError si no se cumple.
    """
    periodos_anteriores = set(df_anterior[columna_temporal].dropna().unique())
    periodos_nuevos = set(df_nuevo[columna_temporal].dropna().unique())

    # Esto no debería suceder en ninguna ocasión, pero cubre posibles errores de diseño de código.
    faltantes = sorted(periodos_anteriores - periodos_nuevos)
    if faltantes:
        raise ValueError(f"Faltan temporalidades en el nuevo dataset respecto al histórico: {faltantes}")

    return periodos_anteriores & periodos_nuevos


def _validar_conteo_filas(
    df_anterior: pd.DataFrame,
    df_nuevo: pd.DataFrame,
    columna_temporal: str,
    periodos_comunes: set,
    umbral: float,
) -> None:
    """
    Verifica que el número de filas por periodo no caiga más allá de `umbral`
    (fracción permitida, p. ej. 0.2 -> máximo 20% de reducción).

    Levanta un ValueError si no se cumple.
    """
    conteo_ant = df_anterior.groupby(columna_temporal).size()
    conteo_nuevo = df_nuevo.groupby(columna_temporal).size()

    errores_periodo: list[str] = []
    for periodo in sorted(periodos_comunes):
        n_ant = int(conteo_ant.get(periodo, 0))
        n_nuevo = int(conteo_nuevo.get(periodo, 0))

        # Esto no debería suceder si todos los intervalos tienen al menos una fila en df_anterior
            # Evita ZeroDivisionError si se reusa esta función en otro lado
        if n_ant == 0:
            continue

        caida_relativa = (n_ant - n_nuevo) / n_ant
        if caida_relativa > umbral:
            errores_periodo.append(
                f"{periodo}: {n_ant} -> {n_nuevo} (caída {caida_relativa:.1%} > {umbral:.1%})"
            )

    if errores_periodo:
        raise ValueError(
            "Caída excesiva en el número de filas por temporalidad: "
            + "; ".join(errores_periodo)
        )


def _validar_diferencias_contenido(
    df_anterior: pd.DataFrame,
    df_nuevo: pd.DataFrame,
    columna_temporal: str,
    periodos_comunes: set,
    umbral: float,
    columnas_excluir: Sequence[str] = (TIMESTAMP,),
) -> None:
    """
    Compara fila a fila (tras ordenar de forma determinista) por cada periodo
    y comprueba que la proporción de filas diferentes no supere `umbral`.

    Levanta un ValueError si no se cumple.
    """
    cols_comparacion = [c for c in df_anterior.columns if c not in set(columnas_excluir)]

    # Asegurar mismo orden de columnas en ambos DataFrames
        # Estas columnas estarán en ambos DataFrames
    cols_ordenadas = [c for c in cols_comparacion if c in df_nuevo.columns]

    errores_periodo: list[str] = []
    for periodo in sorted(periodos_comunes):
        sub_ant = (
            df_anterior.loc[df_anterior[columna_temporal] == periodo, cols_ordenadas]
            .sort_values(by=cols_ordenadas, kind="mergesort", na_position="last")
            .reset_index(drop=True)
        )
        sub_nuevo = (
            df_nuevo.loc[df_nuevo[columna_temporal] == periodo, cols_ordenadas]
            .sort_values(by=cols_ordenadas, kind="mergesort", na_position="last")
            .reset_index(drop=True)
        )

        total_ref = max(len(sub_ant), len(sub_nuevo))

        # Esto no debería suceder si todos los intervalos tienen al menos una fila en df_anterior
            # Evita ZeroDivisionError si se reusa esta función en otro lado
        if total_ref == 0:
            continue

        # Alinear longitudes para comparar posiciones comunes y contabilizar sobrantes
        n_min = min(len(sub_ant), len(sub_nuevo))
        # fillna con marcador evita que NaN == NaN dé False en comparaciones
        marcador = "__NA_SENTINEL__"
        iguales_en_comun = (
            sub_ant.iloc[:n_min].fillna(marcador).values
            == sub_nuevo.iloc[:n_min].fillna(marcador).values
        ).all(axis=1)

        filas_distintas = int((~iguales_en_comun).sum()) + abs(len(sub_ant) - len(sub_nuevo))
        ratio_diferencia = filas_distintas / total_ref

        if ratio_diferencia > umbral:
            errores_periodo.append(
                f"{periodo}: {filas_distintas}/{total_ref} filas distintas "
                f"({ratio_diferencia:.1%} > {umbral:.1%})"
            )

    if errores_periodo:
        raise ValueError(
            "Diferencia de contenido por encima del umbral en: "
            + "; ".join(errores_periodo)
        )


def _validar_cambios_historicos(
    df_anterior_periodo: pd.DataFrame,
    df_nuevo: pd.DataFrame,
    columna_temporal: str,
    umbral_caida_filas: float = UMBRAL_DIFERENCIA_ACTUALIZACION,
    umbral_valores_distintos: float = UMBRAL_DIFERENCIA_ACTUALIZACION,
    columnas_excluir: Sequence[str] = (TIMESTAMP,),
) -> None:
    """
    Ejecuta todas las validaciones de actualización histórica y acumula
    los errores para reportarlos juntos si alguno falla.
    """
    for umbral in umbral_caida_filas, umbral_valores_distintos:
        if not 0.0 <= umbral <= 1.0:
            raise ValueError(f"Los umbrales deben estar entre 0 y 1, recibido: {umbral}")

    errores: list[str] = []
    periodos_comunes: set = set()

    # 1. Cobertura temporal
    try:
        periodos_comunes = _validar_cobertura_temporal(df_anterior_periodo, df_nuevo, columna_temporal)
    except ValueError as exc:
        errores.append(str(exc))
        # Calculamos la intersección igualmente para buscar otros errores
        periodos_comunes = set(df_anterior_periodo[columna_temporal].dropna().unique()) & set(
            df_nuevo[columna_temporal].dropna().unique()
        )

    if periodos_comunes:

        # 2. Conteo de filas por temporalidad
        try:
            _validar_conteo_filas(
                df_anterior_periodo,
                df_nuevo,
                columna_temporal,
                periodos_comunes,
                umbral_caida_filas,
            )
        except ValueError as exc:
            errores.append(str(exc))

        # 3. Diferencia de valores (orden determinista por columnas)
        try:
            _validar_diferencias_contenido(
                df_anterior_periodo,
                df_nuevo,
                columna_temporal,
                periodos_comunes,
                umbral_valores_distintos,
                columnas_excluir=columnas_excluir,
            )
        except ValueError as exc:
            errores.append(str(exc))

    if errores:
        raise ValidacionHistoricoError(
            "Falló la validación de cambios históricos:\n- " + "\n- ".join(errores)
        )

        
def actualizar_historico(
    context: dg.AssetExecutionContext,
    dataset_nuevo: Path,
    fechas_actualizacion: FechasDataset,
    columna_temporal: str = ANYO,
    frecuencia: str = "Y",
) -> pd.DataFrame:
    """
    Intenta actualizar un dataset histórico sustituyendo los periodos
    completos comprendidos en el intervalo de actualización (siempre que pase la validación).

    Añade la columna TIMESTAMP.

    - Si hay periodos completos y existe histórico, se sustituyen.
    - Si hay periodos completos y no existe histórico, se inicializa (y loggea un warning).
    - Si no hay periodos completos y existe histórico, se conserva sin modificar (y loggea un warning).
    - Si no hay periodos completos ni histórico, se lanza un error.
    """
    # Obtener intervalo de actualización ----------

    intervalo = (fechas_actualizacion.inicio, fechas_actualizacion.fin)

    if frecuencia == "Y":
        periodo_inicio, periodo_fin = obtener_intervalo_anual(*intervalo)

    # TODO: añadir frecuencias según sean necesarias para 
        # datasets con otro tipo de temporalidad
    else:
        raise NotImplementedError(f"Frecuencia todavía no implementada: {frecuencia}")

    hay_periodos_completos = periodo_inicio <= periodo_fin

    periodos_actualizados = (
        list(range(periodo_inicio, periodo_fin + 1))
        if hay_periodos_completos and frecuencia == "Y"
        else []
    )

    if not hay_periodos_completos:
        context.log.warning(
            f"El intervalo [{intervalo}] "
            "no contiene ningún año completo; no se actualiza (ni crea) el histórico."
        )

    if hay_periodos_completos:
        # Cargar datos nuevos ----------

        df_nuevo = tsv_a_pandas_df(dataset_nuevo)

        # Añadir timestamp
        df_nuevo[TIMESTAMP] = timestamp_YYYYMMDD_hhmmss()

        # Filtrar datos nuevos
        mascara_periodo = df_nuevo[columna_temporal].between(periodo_inicio, periodo_fin)
        df_nuevo_periodo = df_nuevo[mascara_periodo]

        # Loggear warning si el dataset nuevo no venía correctamente filtrado
        if (~mascara_periodo).any():
            context.log.warning(
                "El nuevo DataFrame a añadir al histórico tenía datos fuera del periodo de actualización. "
                f"Se han eliminado {int((~mascara_periodo).sum())} filas extra."
            )

    try:
        # Recuperar histórico ----------

        ruta_anterior = buscar_version_mas_reciente(context)
        df_anterior = tsv_a_pandas_df(ruta_anterior)

        if not hay_periodos_completos:
            context.add_output_metadata(
                {
                    "periodos_actualizados": periodos_actualizados,
                    "historico_recien_generado": False,
                    "version_historico_anterior": str(ruta_anterior),
                }
            )
            return df_anterior

        mascara_periodo = df_anterior[columna_temporal].between(periodo_inicio, periodo_fin)
        df_anterior_periodo = df_anterior[mascara_periodo]

        _validar_cambios_historicos(df_anterior_periodo, df_nuevo_periodo, columna_temporal) # type: ignore

        # Eliminar del histórico periodos que se van a actualizar
        df_anterior = df_anterior[~mascara_periodo]
        # TODO: esto será más complicado si la columna de la temporalidad no son enteros

        # Incorporar nuevos datos
        df = pd.concat([df_anterior, df_nuevo_periodo], ignore_index=True) # type: ignore

        context.add_output_metadata(
            {
                "periodos_actualizados": periodos_actualizados,
                "historico_recien_generado": False,
                "version_historico_anterior": str(ruta_anterior),
            }
        )

    except VersionAntiguaNoEncontradaError:
        if not hay_periodos_completos:
            raise ValueError(
                "No hay periodos completos ni versión anterior del histórico. "
                "No se puede materializar este histórico."
            )

        context.log.warning(
            "No se ha encontrado una versión histórica del dataset. "
            "Se inicializará el histórico utilizando únicamente los nuevos datos."
        )
        df = df_nuevo_periodo # type: ignore

        context.add_output_metadata(
            {
                "periodos_actualizados": periodos_actualizados,
                "historico_recien_generado": True,
                "version_historico_anterior": None,
            }
        )

    return df