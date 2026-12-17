# f_5: Dades Obertes Catalunya
# d_2 / h_2: Línia d'atenció contra la violència masclista 900 900 120


# Dependencias _________________________________________________________________________________________________

import calendar
import dagster as dg
import pandas as pd
import re

from dataclasses import dataclass, field
from datetime import date
from typing import Generator, Optional

from dagster_ibod.asset_imports import *
from .utils_doc import query_dades_obertes


# Descarga automática __________________________________________________________________________________________

CODIGO_DATASET = "q2sg-894k"

COLUMNAS_NECESARIAS = [
    ANYO_CAT, PROV_CAT, AMBIT_CAT, COMARCA, MUNI_CAT,
    SEXO_CAT,
    EDAD_CAT, NIVELL_FORMACIO, PERSONA_QUE_TRUCA, DETALL_PERSONA_QUE_TRUCA, RELACIO_AGRESSOR, TEMPS_RELACIO
]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_d_2_1",
        "idioma": "cat",
    },
)
def descargar_registro_tel(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga del registro de llamadas a la línea de atención contra la VM (900 900 120).
    """    
    try:
        # Descargar años en el intervalo
        query = f"""
            SELECT *
            WHERE Any BETWEEN {int(ANYO_INICIO_ACTUALIZACION)} AND {int(ANYO_FIN_ACTUALIZACION)}
            LIMIT 10000000
            """

        df = query_dades_obertes(CODIGO_DATASET, query)

    except Exception as exc:
        context.log.warning(
            f"Error inesperado filtrando por años: ({exc}); descargando sin filtrar."
        )
        # Intentar descargar primero y filtrar después
        df = query_dades_obertes(CODIGO_DATASET, "SELECT * LIMIT 10000000")

    # Limpieza de NaNs + schema matching
    df = limpieza_inicial(df, SPECS_COLUMNAS_NECESARIAS)

    # Ordenar
    df = df.sort_values(COLUMNAS_NECESARIAS)
    
    return exportar_pandas_df(context, df)


MAPA_COMARCA_SIAD_A_TERRITORIAL: dict[str, str] = {
    "Val d'Aran": "Aran",
}

@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_d_2_2",
        "idioma": "cat",
    },
)
def registro_tel_cruzado(
    context: dg.AssetExecutionContext,
    descargar_registro_tel,
    prov_ambi_coma_muni
) -> dg.Output:
    """
    Cruce del registro de llamadas con el dataset de comarcas, ámbitos y provincias.
    Añade códigos para los 3 territorios.
    Nota: se ignoran los municipios y las provincias fuera de Cataluña.
    """    
    # Cargar datos
    df = tsv_a_pandas_df(descargar_registro_tel)
    df_territorial = tsv_a_pandas_df(prov_ambi_coma_muni)

    # Normalizar COMARCA en df antes del cruce
    df[COMARCA] = df[COMARCA].replace(MAPA_COMARCA_SIAD_A_TERRITORIAL)

    # Corregir error particular en la tabla: "Ripollès" va a "Comarques Gironines"
    mask_ripolles = (df[COMARCA] == "Ripollès") & (df[AMBIT_CAT] == "Comarques Centrals")
    df.loc[mask_ripolles, AMBIT_CAT] = "Comarques Gironines"

    # Evitar duplicados en la tabla territorial al cruzar por COMARCA y AMBIT_CAT
    cols_territorial = [
        PROV_CAT, COD_PROV_CAT,
        AMBIT_CAT, COD_AMBIT_CAT,
        COMARCA, COD_COMARCA_CAT,
    ]
    df_terr_unicos = df_territorial[cols_territorial].drop_duplicates().copy()

    # Cruzar por COMARCA, AMBIT_CAT y PROV_CAT conservando los valores mapeados de df_territorial
    df = df.merge(
        df_terr_unicos,
        on=[COMARCA, AMBIT_CAT, PROV_CAT],
        how="left",
        indicator="_merge_terr",
    )

    # Dar error si algún territorio:
        # - Se queda sin mapeo
        # y no es "Fora de Catalunya" ni "Estranger" (COMARCA)
        # ni "No consta" (COMARCA)
    valores_permitidos_sin_mapeo = {"Fora de Catalunya", "Estranger", "No consta", pd.NA}

    # Dar error si algún territorio se queda sin mapeo y COMARCA no está en los valores permitidos
    sin_mapeo = df[(df["_merge_terr"] != "both") & (~df[COMARCA].isin(valores_permitidos_sin_mapeo))]
    if not sin_mapeo.empty:
        trios_sin_mapeo = (
            sin_mapeo[[COMARCA, AMBIT_CAT, PROV_CAT]].drop_duplicates().to_dict("records")
        )
        raise ValueError(
            f"Hay {len(sin_mapeo)} filas en registro_tel sin mapeo territorial "
            f"en (COMARCA, AMBIT_CAT): {trios_sin_mapeo}"
        )

    df = df.drop(columns=["_merge_terr"])

    # Reordenar columnas
    cols_iniciales = [ANYO_CAT, PROV_CAT]
    cols_finales = [COD_PROV_CAT, COD_AMBIT_CAT, COD_COMARCA_CAT]
    cols_intermedias = [c for c in df.columns if c not in (cols_iniciales + cols_finales)]
    df = df[[*cols_iniciales, *cols_intermedias, *cols_finales]]

    # Pasar códigos a enteros con NaNs
    for col in [COD_PROV_CAT, COD_COMARCA_CAT]:
        df[col] = df[col].astype("Int64")
    
    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_h_2",
        "idioma": "cat",
    },
)
def registro_tel_historico(
    context: dg.AssetExecutionContext,
    registro_tel_cruzado,
) -> dg.Output:
    """
    Actualizar dataset histórico del registro de llamadas a la línea de atención contra la VM (900 900 120).
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, registro_tel_cruzado)

    # Ordenar
    df = df.sort_values([ANYO_CAT, *COLUMNAS_NECESARIAS])

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

ANYO_INICIO = 2013

