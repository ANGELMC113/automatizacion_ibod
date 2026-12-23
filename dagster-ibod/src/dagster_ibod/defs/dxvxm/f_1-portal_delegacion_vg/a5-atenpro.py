# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_5 / h_5: Usuarias de ATENPRO

# Dependencias _________________________________________________________________________________________________

import dagster as dg

from typing import Generator

from dagster_ibod.asset_imports import *
from .utils_pdvg import (
    construir_acumulado_tasa_territorial,
    cruzar_regiones,
    leer_csv_pdvg,
    rellenar_nans
)


# Descarga manual ______________________________________________________________________________________________

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_5-atenpro_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, ANYO, USUARIAS]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset
def f_1_d_5_1__atenpro_clean__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de ATENPRO.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS, FECHAS_ACTUALIZACION)

    return exportar_pandas_df(context, df)


@dg.asset
def f_1_d_5_2__atenpro_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_1_d_5_1__atenpro_clean__esp,
    f_11_d_1_4__ccaa_prov_muni__esp
) -> dg.Output:
    """
    Normalización del dataset de ATENPRO, cruzándolo con el del IGN.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_d_5_1__atenpro_clean__esp)
    df_regional = tsv_a_pandas_df(f_11_d_1_4__ccaa_prov_muni__esp)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(f_11_d_1_4__ccaa_prov_muni__esp),
        niveles_territoriales=["CCAA", "PROV"],
        indicadores=[USUARIAS]
    )

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_1_h_5__atenpro_historico__esp(
    context: dg.AssetExecutionContext,
    f_1_d_5_2__atenpro_cruzado__esp
) -> dg.Output:
    """
    Actualizar dataset histórico de ATENPRO.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_1_d_5_2__atenpro_cruzado__esp, FECHAS_ACTUALIZACION)

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

ANYO_INICIO_MAPA = 2008

@dg.asset(tags={"espanya": ""})
def v_1_4_3__usuarias_atenpro_millon_mujeres_prov__esp(
    context: dg.AssetExecutionContext,
    f_1_h_5__atenpro_historico__esp,
    f_4_h_2__poblacion_ine_historico__esp,
    f_11_d_1_1__geometrias_ccaa__esp
) -> dg.Output:
    """
    Tasa de usuarias activas de ATENPRO por millón de mujeres por CCAA.
    """
    # Construir visualización de tasa territorial
    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=tsv_a_pandas_df(f_1_h_5__atenpro_historico__esp),
        df_poblacion=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        df_geometrias=tsv_a_pandas_df(f_11_d_1_1__geometrias_ccaa__esp),

        col_indicador=USUARIAS,

        modo_poblacion="mujeres",
        modo_territorio="CCAA",
        anyo_inicio=ANYO_INICIO_MAPA,

        nombres_columnas={
            "esp": {
                "nombre_col_total": "Total usuarias activas ({rango})",
                "nombre_col_tasa": "Usuarias activas x millón de mujeres ({rango})",
                "nombre_col_poblacion": "Número de mujeres ({anyo})",
            },
        },
    )["esp"]

    return exportar_pandas_df(context, df)


ANYO_INICIO_LINECHART = 2010

@dg.asset(tags={"espanya": ""})
def v_1_3__atenpro_esp_linechart__esp(
    context: dg.AssetExecutionContext,
    f_1_h_5__atenpro_historico__esp,
) -> dg.Output:
    """
    Usuarias de ATENPRO anuales desde 2010 en España.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_5__atenpro_historico__esp),
        grupos=[GRUPO_ESPANYA],
        columnas_valor=(USUARIAS),
        anyo_inicio=ANYO_INICIO_LINECHART
    ).rename(columns={
        GRUPO_ESPANYA.nombre: "Número de usuarias activas"
    })

    return exportar_pandas_df(context, df)


ANYO_INICIO_CANARIAS = 2010

@dg.asset(tags={"tenerife": ""})
def v_1_7__atenpro_canarias__esp(
    context: dg.AssetExecutionContext,
    f_1_h_5__atenpro_historico__esp,
) -> dg.Output:
    """
    Usuarias de ATENPRO anuales desde 2010 en Las Palmas, Santa Cruz de Tenerife, Canarias y España.
    No podemos desagregar por islas porque los datos no bajan de provincia.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_5__atenpro_historico__esp),
        grupos=GRUPOS_TENERIFE_PROVINCIAS,
        columnas_valor=(USUARIAS),
        anyo_inicio=ANYO_INICIO_CANARIAS
    )

    return exportar_pandas_df(context, df)


ANYO_INICIO_ICD = 2005

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_7__atenpro_icd__esp",
            tags={"icd": ""},
        ),
        "cat": dg.AssetOut(
            key="v_7__atenpro_icd__cat",
            tags={"icd": ""},
        ),
    },
)
def v_7__atenpro_icd(
    context: dg.AssetExecutionContext,
    f_1_h_5__atenpro_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Usuarias de ATENPRO anuales desde 2005 en Cataluña y provincias.
    """
    grupos = [
        GRUPO_CATALUNYA,
        *GRUPOS_CATALUNYA_PROVS
    ]

    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_5__atenpro_historico__esp),
        grupos=grupos,
        columnas_valor=USUARIAS,
        anyo_inicio=ANYO_INICIO_ICD
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })
