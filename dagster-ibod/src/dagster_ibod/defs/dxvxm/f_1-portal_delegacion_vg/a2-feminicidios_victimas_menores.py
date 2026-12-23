# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_2 / h_2: Menores víctimas mortales de violencia de género

# Dependencias _________________________________________________________________________________________________

import dagster as dg

from typing import Generator

from dagster_ibod.asset_imports import *
from .utils_pdvg import (
    cruzar_regiones,
    leer_csv_pdvg,
    rellenar_nans
)


# Descarga manual ______________________________________________________________________________________________

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_2-feminicidios_menores_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, ANYO, VICTIMAS_MENORES]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset
def f_1_d_2_1__victimas_menores_clean__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de víctimas menores.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS, FECHAS_ACTUALIZACION)

    return exportar_pandas_df(context, df)


@dg.asset
def f_1_d_2_2__victimas_menores_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_1_d_2_1__victimas_menores_clean__esp,
    f_11_d_1_4__ccaa_prov_muni__esp
) -> dg.Output:
    """
    Normalización del dataset de víctimas menores, cruzándolo con el del IGN.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_d_2_1__victimas_menores_clean__esp)
    df_regional = tsv_a_pandas_df(f_11_d_1_4__ccaa_prov_muni__esp)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(f_11_d_1_4__ccaa_prov_muni__esp),
        niveles_territoriales=["CCAA", "PROV"],
        indicadores=[VICTIMAS_MENORES]
    )

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_1_h_2__victimas_menores_historico__esp(
    context: dg.AssetExecutionContext,
    f_1_d_2_2__victimas_menores_cruzado__esp
) -> dg.Output:
    """
    Actualizar dataset histórico de víctimas menores.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_1_d_2_2__victimas_menores_cruzado__esp, FECHAS_ACTUALIZACION)

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________


ANYO_INICIO_LINECHART = 2013

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_6_8__victimas_menores_linechart__esp",
            tags={"espanya": ""},
        ),
        "cat": dg.AssetOut(
            key="v_6_12__victimas_menores_linechart__cat",
            tags={"catalunya": ""},
        ),
    },
)
def victimas_menores_linechart(
    context: dg.AssetExecutionContext,
    f_1_h_2__victimas_menores_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Víctimas de feminicidios menores de edad anuales desde 2013 en las CCAA.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_2__victimas_menores_historico__esp),
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=False),
        columnas_valor=VICTIMAS_MENORES,
        anyo_inicio=ANYO_INICIO_LINECHART
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })