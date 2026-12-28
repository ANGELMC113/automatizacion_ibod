# f_3: Estadística Judicial, Poder Judicial España
# d_4 / h_4: Medidas judiciales de protección y seguridad de las víctimas

# Dependencias _________________________________________________________________________________________________

import dagster as dg

from typing import Generator

from dagster_ibod.asset_imports import *
from .utils_cgpj import (
    get_poder_judicial_data_auto,
    procesar_dataset_cgpj,
)


# Descarga automática o manual _________________________________________________________________________________

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

MODO_MANUAL = False # TODO: testear modo manual

PATH_DATASET = PATH_DATA_DXVXM_INPUT / "f_3_4-medidas_judiciales_raw.csv"

ANYO_INICIO_BBDD_CGPJ_JVM = 2005
"""Antes de este año, todos los valores son 0 (a fecha de diciembre de 2026)."""

URL = (
    "https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/"
    "11.-Juzgados%20de%20Violencia%20Sobre%20La%20Mujer/-/"
    "OUJVM005.px/"
)

@dg.asset
def f_3_d_4_1__scraping_medidas_judiciales__esp(
    context: dg.AssetExecutionContext,
    f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp
) -> dg.Output:
    """
    Descarga por scraping del dataset de menores víctimas.
    Si falla, hay un problema imprevisto con el scraping.
    """
    # Cargar datos
    df_territorios = tsv_a_pandas_df(f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp)

    if not MODO_MANUAL:
        # Descarga de todos los datos del año objetivo por partido judicial 

        anyo_inicio_act, anyo_fin_act = obtener_intervalo_anual(*FECHAS_ACTUALIZACION)

        selections = {
            "ctl01": list(range(
                max(
                    (anyo_inicio_act, ANYO_INICIO_BBDD_CGPJ_JVM)
                ), anyo_fin_act + 1)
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

@dg.asset
def f_3_d_4_2__medidas_judiciales_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_3_d_4_1__scraping_medidas_judiciales__esp,
    f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp
) -> dg.Output:
    """
    Estandarización de códigos y nombres de territorios.
    """
    # Procesamiento estándar CGPJ
    df = procesar_dataset_cgpj(
        f_3_d_4_1__scraping_medidas_judiciales__esp, 
        f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp,
        SPECS_COLUMNAS_NECESARIAS,
        FECHAS_ACTUALIZACION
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


@dg.asset(tags={"historico": ""})
def f_3_h_4__medidas_judiciales_historico__esp(
    context: dg.AssetExecutionContext,
    f_3_d_4_2__medidas_judiciales_cruzado__esp,
) -> dg.Output:
    """
    Actualizar dataset histórico de medidas judiciales.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_3_d_4_2__medidas_judiciales_cruzado__esp, FECHAS_ACTUALIZACION)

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
    outs={
        "esp": dg.AssetOut(
            key="v_4__medidas_cautelares_reus__esp",
            tags={"reus": ""},
        ),
        "cat": dg.AssetOut(
            key="v_4__medidas_cautelares_reus__cat",
            tags={"reus": ""},
        ),
    },
)
def v_4__medidas_cautelares_reus(
    context: dg.AssetExecutionContext,
    f_3_d_4_2__medidas_judiciales_cruzado__esp,
) -> Generator[dg.Output, None, None]:
    """
    Número de medidas cautelares concedidas en Reus anualmente.
    """
    df = pivotaje_anual_territorial(
        df=tsv_a_pandas_df(f_3_d_4_2__medidas_judiciales_cruzado__esp),
        grupos=GRUPO_REUS_PJUD,
        columna_categoria=MEDIDA_PROTECCION,
        columna_valor=TOTAL,
        categorias=CATEGORIAS_MEDIDAS,
        anyo_inicio=ANYO_INICIO_MEDIDAS
    ).drop(columns=TERRITORIO)

    yield from exportar_varios_pandas_df(context, {
        "esp": df.rename(columns={k: v["esp"] for k, v in MAPA_MEDIDAS.items()}),
        "cat": df.rename(
            columns={
                **{k: v["cat"] for k, v in MAPA_MEDIDAS.items()},
                **TRADUCTOR_ESP_CAT,
            }
        )
    })