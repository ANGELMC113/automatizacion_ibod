# input_output.py
"""Funciones para la lectura y escritura de datos."""

import dagster as dg
import pandas as pd

from collections.abc import Sequence, Generator, Mapping
from pathlib import Path
from typing import Optional

from dagster_ibod.columns import *
from dagster_ibod.config import FechasDataset, PATH_DATA, UMBRAL_FILAS_PERDIDAS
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


def _normalizar_columna(columna: pd.Series, numerica: bool) -> pd.Series:
    """
    Unifica el tipo de una columna para poder comparar dos versiones de un dataset
    (por ejemplo, para que 1, 1.0 y "1" sean iguales).
    Función hecha por Claude.
    """
    if numerica:
        return columna.astype("float64")

    def a_texto(valor: Any) -> str:
        if pd.isna(valor):
            return ""
        texto = str(valor).strip()
        try:
            return str(float(texto.replace(",", ".")))
        except ValueError:
            return texto

    # Se convierte cada valor único una sola vez, porque suelen repetirse mucho
    return columna.map({valor: a_texto(valor) for valor in columna.unique()}).astype(object)


def _contar_filas(df: pd.DataFrame, numericas: Mapping[str, bool]) -> tuple[pd.Series, pd.Series]:
    """
    Devuelve el hash de cada fila y cuántas veces se repite cada hash.
    No depende del orden de las filas.
    Función hecha por Claude.
    """
    normalizado = pd.DataFrame({col: _normalizar_columna(df[col], num) for col, num in numericas.items()})
    hashes = pd.util.hash_pandas_object(normalizado, index=False)
    return hashes, hashes.value_counts()


def _validar_cambios_historicos(
    df_anterior: pd.DataFrame,
    df_nuevo: pd.DataFrame,
    columna_temporal: str,
    umbral: float = UMBRAL_FILAS_PERDIDAS,
    columnas_excluir: Sequence[str] = (TIMESTAMP,),
) -> list[str]:
    """
    Compara, por cada periodo, las filas del histórico con las nuevas, sin tener en cuenta el orden.

    Una fila se considera perdida si estaba en el histórico y no está igual en los datos nuevos
    (porque se ha eliminado o porque ha cambiado algún valor). Las filas añadidas no son un problema.

    Levanta un ValidacionHistoricoError si, en algún periodo:

    - Desaparecen todos los datos, o todos los de una columna.
    - La proporción de filas perdidas supera `umbral` (p. ej. 0.1 -> máximo 10%).

    Devuelve una lista de avisos con los cambios aceptados que conviene revisar.

    Función hecha con ayuda de Claude.
    """
    errores: list[str] = []
    avisos: list[str] = []

    columnas = [c for c in df_anterior.columns if c not in columnas_excluir]
    comunes = [c for c in columnas if c in df_nuevo.columns]
    ausentes = [c for c in columnas if c not in df_nuevo.columns]
    columnas_nuevas = [c for c in df_nuevo.columns if c not in df_anterior.columns]

    if columnas_nuevas:
        avisos.append(f"Columnas nuevas, que no estaban en el histórico: {columnas_nuevas}")

    # Los tipos se deciden una vez para que sean los mismos en ambos datasets
    numericas = {
        c: all(pd.api.types.is_numeric_dtype(df[c]) for df in (df_anterior, df_nuevo))
        for c in comunes
    }

    for periodo in sorted(df_anterior[columna_temporal].dropna().unique()):
        anterior = df_anterior[df_anterior[columna_temporal] == periodo]
        nuevo = df_nuevo[df_nuevo[columna_temporal] == periodo]

        if nuevo.empty:
            errores.append(f"{periodo}: no hay datos nuevos, y en el histórico hay {len(anterior)} filas")
            continue

        columnas_perdidas = [c for c in ausentes if anterior[c].notna().any()]
        if columnas_perdidas:
            errores.append(f"{periodo}: faltan columnas que tienen datos en el histórico: {columnas_perdidas}")

        hashes, conteo_anterior = _contar_filas(anterior, numericas)
        _, conteo_nuevo = _contar_filas(nuevo, numericas)

        # Se cuentan las repeticiones para detectar también si se pierden filas duplicadas
        diferencia = conteo_anterior.sub(conteo_nuevo, fill_value=0)
        perdidas = int(diferencia.clip(lower=0).sum())
        anyadidas = int(-diferencia.clip(upper=0).sum())

        if not perdidas:
            continue

        proporcion = perdidas / len(anterior)
        resumen = (
            f"{periodo}: {perdidas} de {len(anterior)} filas del histórico ({proporcion:.1%}) "
            f"se han eliminado o han cambiado. Hay {anyadidas} filas nuevas o cambiadas. "
            f"Total de filas: {len(anterior)} -> {len(nuevo)}"
        )

        if proporcion > umbral:
            errores.append(f"{resumen}. Se supera el máximo permitido ({umbral:.0%})")
        else:
            ejemplos = anterior.loc[hashes.isin(diferencia.index[diferencia > 0]), comunes].head(3)
            avisos.append(
                f"{resumen}. Ejemplos: {[fila.dropna().to_dict() for _, fila in ejemplos.iterrows()]}"
            )

    if errores:
        raise ValidacionHistoricoError("Falló la validación de cambios históricos:\n- " + "\n- ".join(errores))

    return avisos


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

    - Si hay periodos completos y existe histórico, se sustituyen (y loggea un warning si se pierden filas).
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

        avisos = _validar_cambios_historicos(df_anterior_periodo, df_nuevo_periodo, columna_temporal) # type: ignore
        for aviso in avisos:
            context.log.warning(aviso)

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