# f_3: Estadística Judicial, Poder Judicial España
# d_4 / h_4: Medidas judiciales de protección y seguridad de las víctimas

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import duckdb
import pandas as pd

from typing import Generator, Sequence

from dagster_ibod.asset_imports import *
from .utils_cgpj import (
    get_poder_judicial_data_auto,
    procesar_dataset_cgpj,
)


# Descarga automática o manual _________________________________________________________________________________

MODO_MANUAL = False # TODO: testear modo manual

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_3_4-medidas_judiciales.csv"

ANYO_INICIO_BBDD_CGPJ_JVM = 2005
"""Antes de este año, todos los valores son 0 (a fecha de diciembre de 2026)."""

URL = (
    "https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/"
    "11.-Juzgados%20de%20Violencia%20Sobre%20La%20Mujer/-/"
    "OUJVM005.px/"
)

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_3_d_4_1",
        "idioma": "esp",
    },
)
def scraping_medidas_judiciales(
    context: dg.AssetExecutionContext,
    territorios_bbdd_cgpj_cruzado
) -> dg.Output:
    """
    Descarga por scraping del dataset de menores víctimas.
    Si falla, hay un problema imprevisto con el scraping.
    """
    # Cargar datos
    df_territorios = tsv_a_pandas_df(territorios_bbdd_cgpj_cruzado)

    if not MODO_MANUAL:
        # Descarga de todos los datos del año objetivo por partido judicial 

        selections = {
            "ctl01": list(range(
                max(
                    (ANYO_INICIO_ACTUALIZACION, ANYO_INICIO_BBDD_CGPJ_JVM)
                ), ANYO_FIN_ACTUALIZACION + 1)
            ),                                                          # ANNOS
            "ctl02": list(df_territorios[ID_PJUD_JVM].unique()),        # PJUDJVM
            "ctl03": [
                "1", "2", "3", "4", "5", "6", "7", "8", 
                "9", "10", "11", "12", "13", "14", "15", "16", "17"       
            ],                                                          # PROCEDIMIENTOS
            "ctl04": [
                "1", "2", "3", "4", "5", "6", "7", "8", "9", "10"
            ],                                                          # SITUACION
        }

        df = get_poder_judicial_data_auto(URL, selections, region_level=ID_PJUD_JVM)

    else:
        df = tsv_a_pandas_df(PATH_DATASET)
    
    return exportar_pandas_df(context, df)

# TODO: ver como hago manual vs auto


# Transformaciones _____________________________________________________________________________________________

COLUMNAS_NECESARIAS = [ORGJUD, ANYO, PROCEDIMIENTOS]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]

COLUMNAS_SALIDA = [
    CCAA, PROV, PJUD, 
    ANYO, MEDIDA_PROTECCION,
    COD_CCAA, COD_PROV, COD_PJUD
]

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_3_d_4_2",
        "idioma": "esp",
    },
)
def medidas_judiciales_cruzado(
    context: dg.AssetExecutionContext,
    scraping_medidas_judiciales,
    territorios_bbdd_cgpj_cruzado
) -> dg.Output:
    """
    Estandarización de códigos y nombres de territorios.
    """
    # Procesamiento estándar CGPJ
    df = procesar_dataset_cgpj(
        scraping_medidas_judiciales, 
        territorios_bbdd_cgpj_cruzado,
        SPECS_COLUMNAS_NECESARIAS
    )

    # Renombrar columnas
    df.rename(columns={
        PROCEDIMIENTOS: MEDIDA_PROTECCION,
        #TOTAL: TOTAL
    }, inplace=True)

    # Seleccionar columnas
    columnas_extra = [
        col for col in df.columns
        if col not in COLUMNAS_SALIDA + [TIMESTAMP, ORGJUD]
    ]

    # Calcular total
    df[TOTAL] = df[columnas_extra].sum(axis=1)
    
    df = df[[
        CCAA, PROV, PJUD, 
        ANYO, MEDIDA_PROTECCION,
        *columnas_extra, TOTAL,
        COD_CCAA, COD_PROV, COD_PJUD
    ]]

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_3_h_4",
        "idioma": "esp",
    },
)
def medidas_judiciales_historico(
    context: dg.AssetExecutionContext,
    medidas_judiciales_cruzado,
) -> dg.Output:
    """
    Actualizar dataset histórico de medidas judiciales.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, medidas_judiciales_cruzado)

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

MAPA_MEDIDAS: dict[str, dict[Idioma, str]] = {
    "Privativa de libertad": {
        "esp": "Privativas de libertad",
        "cat": "Privatives de llibertat",
    },
    "Salida del domicilio": {
        "esp": "Salida del domicilio",
        "cat": "Sortida del domicili",
    },
    "Alejamiento": {
        "esp": "Orden de alejamiento",
        "cat": "Ordre d'allunyament",
    },
    "Prohibicion de comunicacion": {
        "esp": "Prohibición de comunicación",
        "cat": "Prohibició de comunicació",
    },
    "Prohibicion volver lugar delito o residencia de la victima": {
        "esp": "Prohibición de volver al lugar del delito o residencia de la víctima",
        "cat": "Prohibició de tornar al lloc dels fets",
    },
    "Suspension tenencia, uso armas": {
        "esp": "Suspensión de tenencia y uso de armas",
        "cat": "Suspensió de tinença i ús d'armes",
    },
    "Penal. Otras": {
        "esp": "Otras medidas penales",
        "cat": "Altres mesures penals",
    },
    "Total naturaleza civil": {
        "esp": "Medidas civiles",
        "cat": "Mesures civils",
    },
}
"""Diccionario que mapea las categorías originales
a los nombres que les damos en "esp" y "cat"."""

CATEGORIAS_MEDIDAS: list[str] = list(MAPA_MEDIDAS.keys())
"""Lista de categorías originales."""

ANYO_INICIO_MEDIDAS = 2018

@dg.multi_asset(
    #group_name="medidas_cautelares_reus",
    outs={
        "esp": dg.AssetOut(
            key="medidas_cautelares_reus_esp",
            tags={
                "proyecto": "reus",
                "codigo": "v_4",
                "idioma": "esp",
            },
        ),
        "cat": dg.AssetOut(
            key="medidas_cautelares_reus_cat",
            tags={
                "proyecto": "reus",            
                "codigo": "v_4",
                "idioma": "cat",
            },
        ),
    },
)
def medidas_cautelares_reus(
    context: dg.AssetExecutionContext,
    medidas_judiciales_historico,
) -> Generator[dg.Output, None, None]:
    """
    Número de medidas cautelares concedidas en Reus anualmente.
    """
    # Cargar datos
    df = tsv_a_pandas_df(medidas_judiciales_historico)

    # Seleccionar columnas
    df = df[[PJUD, ANYO, MEDIDA_PROTECCION, TOTAL, COD_PJUD]]

    # Filtrar por PJUD
    df = df[df[COD_PJUD] == COD_REUS_PJUD]

    # Filtrar por año
    df = df[df[ANYO] >= ANYO_INICIO_MEDIDAS]

    # Unpivot sobre las categorías base (keys de MAPA_MEDIDAS)

    df_unpivot = df.melt(
        id_vars=[ANYO, TOTAL],
        value_vars=[MEDIDA_PROTECCION],
        value_name="medida",
    )
    df_unpivot = df_unpivot[df_unpivot["medida"].isin(CATEGORIAS_MEDIDAS)]

    df = (
        df_unpivot.pivot(index=ANYO, columns="medida", values=TOTAL)
        .reindex(columns=CATEGORIAS_MEDIDAS, fill_value=0)
        .fillna(0)
        .astype(int)
        .reset_index()
        .sort_values(ANYO, ignore_index=True)
    )

    yield from exportar_varios_pandas_df(
        context,
        {
            "esp": df.rename(columns={k: v["esp"] for k, v in MAPA_MEDIDAS.items()}),
            "cat": df.rename(
                columns={
                    **{k: v["cat"] for k, v in MAPA_MEDIDAS.items()},
                    **TRADUCTOR_ESP_CAT,
                }
            )
        },
    )