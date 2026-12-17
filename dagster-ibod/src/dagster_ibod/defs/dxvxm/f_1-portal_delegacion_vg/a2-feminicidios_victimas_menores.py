# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_2 / h_2: Menores víctimas mortales de violencia de género

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import pandas as pd

from typing import Generator

from dagster_ibod.asset_imports import *
from .utils_pdvg import (
    cruzar_regiones,
    leer_csv_pdvg,
    rellenar_nans
)


# Descarga manual ______________________________________________________________________________________________

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_2-feminicidios_menores_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, ANYO, VICTIMAS_MENORES]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_2_1",
        "idioma": "esp",
    },
)
def victimas_menores_clean(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de víctimas menores.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_2_2",
        "idioma": "esp",
    },
)
def victimas_menores_cruzado(
    context: dg.AssetExecutionContext,
    victimas_menores_clean,
    ccaa_prov_muni
) -> dg.Output:
    """
    Normalización del dataset de víctimas menores, cruzándolo con el del IGN.
    """
    # Cargar datos
    df = tsv_a_pandas_df(victimas_menores_clean)
    df_regional = tsv_a_pandas_df(ccaa_prov_muni)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_h_2",
        "idioma": "esp",

        "historico": "",
    },
)
def victimas_menores_historico(
    context: dg.AssetExecutionContext,
    victimas_menores_cruzado,
    ccaa_prov_muni
) -> dg.Output:
    """
    Actualizar dataset histórico de víctimas menores.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, victimas_menores_cruzado)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(ccaa_prov_muni),
        niveles_territoriales=["CCAA", "PROV"],
        indicadores=[VICTIMAS_MENORES]
    )

    # Ordenar
    df = df.sort_values([CCAA, PROV, ANYO]).reset_index(drop=True)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________


ANYO_INICIO_LINECHART = 2013

@dg.multi_asset(
    #group_name="victimas_menores_linechart",
    outs={
        "esp": dg.AssetOut(
            key="victimas_menores_linechart_esp",
            tags={
                "proyecto": "espanya",
                "codigo": "v_6_8",
                "idioma": "esp",

                "espanya": "",
            },
        ),
        "cat": dg.AssetOut(
            key="victimas_menores_linechart_cat",
            tags={
                "proyecto": "catalunya",            
                "codigo": "v_6_12",
                "idioma": "cat",

                "catalunya": "",
            },
        ),
    },
)
def victimas_menores_linechart(
    context: dg.AssetExecutionContext,
    victimas_menores_historico,
) -> Generator[dg.Output, None, None]:
    """
    Víctimas de feminicidios menores de edad anuales desde 2013 en las CCAA.
    """
    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(victimas_menores_historico),
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=False),
        columnas_valor=VICTIMAS_MENORES,
        anyo_inicio=ANYO_INICIO_LINECHART
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })