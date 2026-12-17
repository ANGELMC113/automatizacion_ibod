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

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_5-atenpro_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, ANYO, USUARIAS]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_5_1",
        "idioma": "esp",
    },
)
def atenpro_clean(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de ATENPRO.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_5_2",
        "idioma": "esp",
    },
)
def f_1_d_5_2_atenpro_cruzado(
    context: dg.AssetExecutionContext,
    atenpro_clean,
    ccaa_prov_muni
) -> dg.Output:
    """
    Normalización del dataset de ATENPRO, cruzándolo con el del IGN.
    """
    # Cargar datos
    df = tsv_a_pandas_df(atenpro_clean)
    df_regional = tsv_a_pandas_df(ccaa_prov_muni)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_h_5",
        "idioma": "esp",

        "historico": ""
    },
)
def atenpro_historico(
    context: dg.AssetExecutionContext,
    f_1_d_5_2_atenpro_cruzado,
    ccaa_prov_muni
) -> dg.Output:
    """
    Actualizar dataset histórico de ATENPRO.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_1_d_5_2_atenpro_cruzado)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(ccaa_prov_muni),
        niveles_territoriales=["CCAA", "PROV"],
        indicadores=[USUARIAS]
    )

    # Ordenar
    df = df.sort_values([CCAA, PROV, ANYO]).reset_index(drop=True)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

ANYO_INICIO_MAPA = 2008

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_1_4_3",
        "idioma": "esp",

        "espanya": "",
    },
)
def usuarias_atenpro_millon_mujeres_prov(
    context: dg.AssetExecutionContext,
    atenpro_historico,
    poblacion_ine_historico,
    geometrias_ccaa
) -> dg.Output:
    """
    Tasa de usuarias activas de ATENPRO por millón de mujeres por CCAA.
    """
    # Construir visualización de tasa territorial
    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=tsv_a_pandas_df(atenpro_historico),
        df_poblacion=tsv_a_pandas_df(poblacion_ine_historico),
        df_geometrias=tsv_a_pandas_df(geometrias_ccaa),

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

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_1_3",
        "idioma": "esp",

        "espanya": "",
    },
)
def atenpro_esp_linechart(
    context: dg.AssetExecutionContext,
    atenpro_historico,
) -> dg.Output:
    """
    Usuarias de ATENPRO anuales desde 2010 en España.
    """
    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(atenpro_historico),
        grupos=[GRUPO_ESPANYA],
        columnas_valor=(USUARIAS),
        anyo_inicio=ANYO_INICIO_LINECHART
    ).rename(columns={
        GRUPO_ESPANYA.nombre: "Número de usuarias activas"
    })

    return exportar_pandas_df(context, df)


ANYO_INICIO_CANARIAS = 2010

@dg.asset(
    tags={
        "proyecto": "tenerife",
        "codigo": "v_1_7",
        "idioma": "esp",

        "tenerife": "",
    },
)
def atenpro_canarias(
    context: dg.AssetExecutionContext,
    atenpro_historico,
) -> dg.Output:
    """
    Usuarias de ATENPRO anuales desde 2010 en Las Palmas, Santa Cruz de Tenerife, Canarias y España.
    No podemos desagregar por islas porque los datos no bajan de provincia.
    """
    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(atenpro_historico),
        grupos=GRUPOS_TENERIFE_PROVINCIAS,
        columnas_valor=(USUARIAS),
        anyo_inicio=ANYO_INICIO_CANARIAS
    )

    return exportar_pandas_df(context, df)


ANYO_INICIO_ICD = 2005

@dg.multi_asset(
    #group_name="atenpro_icd",
    outs={
        "esp": dg.AssetOut(
            key="atenpro_icd_esp",
            tags={
                "proyecto": "icd",
                "codigo": "v_7",
                "idioma": "esp",

                "icd": "",
            },
        ),
        "cat": dg.AssetOut(
            key="atenpro_icd_cat",
            tags={
                "proyecto": "icd",
                "codigo": "v_7",
                "idioma": "cat",

                "icd": "",
            },
        ),
    },
)
def atenpro_icd(
    context: dg.AssetExecutionContext,
    atenpro_historico,
) -> Generator[dg.Output, None, None]:
    """
    Usuarias de ATENPRO anuales desde 2005 en Cataluña y provincias.
    """
    grupos = [
        GRUPO_CATALUNYA,
        *GRUPOS_CATALUNYA_PROVS
    ]

    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(atenpro_historico),
        grupos=grupos,
        columnas_valor=USUARIAS,
        anyo_inicio=ANYO_INICIO_ICD
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })