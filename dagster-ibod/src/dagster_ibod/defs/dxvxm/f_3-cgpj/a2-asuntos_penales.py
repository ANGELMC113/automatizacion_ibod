# f_3: Estadística Judicial, Poder Judicial España
# d_2 / h_2: Asuntos penales - JVM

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

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_3_2-asuntos_penales_raw.csv"

ANYO_INICIO_BBDD_CGPJ_JVM = 2005
"""Antes de este año, todos los valores son 0 (a fecha de diciembre de 2026)."""

URL = (
    "https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/"
    "11.-Juzgados%20de%20Violencia%20Sobre%20La%20Mujer/-/"
    "OUJVM001.px/"
)

@dg.asset
def f_3_d_2_1__scraping_asuntos_penales__esp(
    context: dg.AssetExecutionContext,
    f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp
) -> dg.Output:
    """
    Descarga por scraping del dataset de formas de asuntos penales.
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
                "165", "166", "167", "168",
                "170", "171", "172", "173", "174",
                "185", "186", "187", "188", "189", "190", "191"
            ],                                                          # PROCEDIMIENTOS
            "ctl04": ["2"],                                             # SITUACION
        }

        df = get_poder_judicial_data_auto(URL, selections, region_level=ID_PJUD_JVM)

    else:
        df = tsv_a_pandas_df(PATH_DATASET)
    
    return exportar_pandas_df(context, df)

# TODO: ver como hago manual vs auto


# Transformaciones _____________________________________________________________________________________________

COLUMNAS_NECESARIAS = [ORGJUD, ANYO, PROCEDIMIENTOS, INGRESADOS_DIRECTAMENTE]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]

COLUMNAS_SALIDA = [
    CCAA, PROV, PJUD, 
    ANYO, ASUNTO_PENAL, INGRESADOS_DIRECTAMENTE,
    COD_CCAA, COD_PROV, COD_PJUD
]

@dg.asset
def f_3_d_2_2__asuntos_penales_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_3_d_2_1__scraping_asuntos_penales__esp,
    f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp
) -> dg.Output:
    """
    Estandarización de códigos y nombres de territorios.
    """
    # Procesamiento estándar CGPJ
    df = procesar_dataset_cgpj(
        f_3_d_2_1__scraping_asuntos_penales__esp, 
        f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp,
        SPECS_COLUMNAS_NECESARIAS,
        FECHAS_ACTUALIZACION
    )

    # Renombrar columnas
    df.rename(columns={
        PROCEDIMIENTOS: ASUNTO_PENAL,
    }, inplace=True)

    # Seleccionar columnas
    df = df[COLUMNAS_SALIDA]

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_3_h_2__asuntos_penales_historico__esp(
    context: dg.AssetExecutionContext,
    f_3_d_2_2__asuntos_penales_cruzado__esp,
) -> dg.Output:
    """
    Actualizar dataset histórico de formas de asuntos penales.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_3_d_2_2__asuntos_penales_cruzado__esp, FECHAS_ACTUALIZACION)

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

CATEGORIAS_ORIGEN: list[list[str]] = [
    [
        "VG. Lesiones y malos tratos. Del  Art. 148 y stes. CP",
        "VG. Lesiones y malos tratos. Del Art. 153 CP",
        "VG. Lesiones y malos tratos. Del Art. 173 CP",
    ],
    [
        "VG. Quebrantamientos De Medidas",
        "VG. Quebrantamientos De Penas",
    ],
    [
        "VG. Contra la libertad e indemnidad sexuales VG",
        "VG. Contra la libertad",
    ],
    [
        "VG. Contra la integridad moral",
    ],
    [
        "VG. Contra la intimidad y el derecho a la propia imagen",
    ],
    [
        "VG. Aborto",
        "VG. Contra derechos y deberes familiares",
        "VG. Contra el honor",
        "VG. Lesiones al feto",
        "VG. Otros",
        "VG.Homicidio",
    ],
]

MAPA_CODIGOS_CATEGORIA: dict[str, str] = {
    categoria: str(idx)
    for idx, grupo in enumerate(CATEGORIAS_ORIGEN)
    for categoria in grupo
}

CATEGORIAS_DESTINO: list[dict[str, str]] = [
    {
        "esp": "Lesiones y maltratos",
        "cat": "Lesions i maltractaments",
    },
    {
        "esp": "Infracciones de penas y medidas",
        "cat": "Infraccions de penes i mesures",
    },
    {
        "esp": "Contra la libertad y/o indemnidad sexual",
        "cat": "Contra la llibertat i/o indemnitat sexual",
    },
    {
        "esp": "Contra la integridad moral",
        "cat": "Contra la integritat moral",
    },
    {
        "esp": "Contra la intimidad y el derecho a la propia imagen",
        "cat": "Contra la intimitat i el dret a la pròpia imatge",
    },
    {
        "esp": "Otros",
        "cat": "Altres",
    },
]

CODIGOS_CATEGORIAS: list[str] = [str(idx) for idx in range(len(CATEGORIAS_DESTINO))]

COLUMNAS_ESP: dict[str, str] = {
    str(idx): destino["esp"]
    for idx, destino in enumerate(CATEGORIAS_DESTINO)
}

COLUMNAS_CAT: dict[str, str] = {
    str(idx): destino["cat"]
    for idx, destino in enumerate(CATEGORIAS_DESTINO)
}

ANYO_INICIO_SANTA_COLOMA = 2018

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_2_3_2__asuntos_penales_santa_coloma__esp",
            tags={"santa_coloma": ""},
        ),
        "cat": dg.AssetOut(
            key="v_2_3_2__asuntos_penales_santa_coloma__cat",
            tags={"santa_coloma": ""},
        ),
    },
)
def v_2_3_2__asuntos_penales_santa_coloma(
    context: dg.AssetExecutionContext,
    f_3_h_2__asuntos_penales_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Evolució anual d'assumptes penals per tipologia a Catalunya,
    Baix Besòs i Santa Coloma de Gramanet des de 2018.
    """
    df = tsv_a_pandas_df(f_3_h_2__asuntos_penales_historico__esp)
    df = df[df[ASUNTO_PENAL].isin(MAPA_CODIGOS_CATEGORIA)]
    df[ASUNTO_PENAL] = df[ASUNTO_PENAL].replace(MAPA_CODIGOS_CATEGORIA)

    grupos = [
        GRUPO_CATALUNYA,
        GrupoTerritorio(
            nombre="Baix Besòs",
            nivel="PJUD",
            codigos=PARTIDOS_JUDICIALES_BAIX_BESOS,
        ),
        GRUPO_SANTA_COLOMA_PJUD,
    ]

    df_base = pivotaje_anual_territorial(
        df=df,
        grupos=grupos,
        columna_categoria=ASUNTO_PENAL,
        columna_valor=INGRESADOS_DIRECTAMENTE,
        categorias=CODIGOS_CATEGORIAS,
        anyo_inicio=ANYO_INICIO_SANTA_COLOMA,
    )

    df_esp = df_base.rename(columns=COLUMNAS_ESP)

    df_cat = df_base.rename(columns=COLUMNAS_CAT)
    df_cat[TERRITORIO] = df_cat[TERRITORIO].replace(TRADUCTOR_ESP_CAT)

    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })


ANYO_INICIO_REUS = 2020

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_2__asuntos_penales_reus__esp",
            tags={"reus": ""},
        ),
        "cat": dg.AssetOut(
            key="v_2__asuntos_penales_reus__cat",
            tags={"reus": ""},
        ),
    },
)
def v_2__asuntos_penales_reus(
    context: dg.AssetExecutionContext,
    f_3_h_2__asuntos_penales_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Evolució anual d'assumptes penals per tipologia a Catalunya,
    a la província de Tarragona i a Reus (PJUD).
    """
    df = tsv_a_pandas_df(f_3_h_2__asuntos_penales_historico__esp)
    df = df[df[ASUNTO_PENAL].isin(MAPA_CODIGOS_CATEGORIA)]
    df[ASUNTO_PENAL] = df[ASUNTO_PENAL].map(MAPA_CODIGOS_CATEGORIA)

    df_base = pivotaje_anual_territorial(
        df=df,
        grupos=GRUPOS_PROYECTO_REUS,
        columna_categoria=ASUNTO_PENAL,
        columna_valor=INGRESADOS_DIRECTAMENTE,
        categorias=CODIGOS_CATEGORIAS,
        anyo_inicio=ANYO_INICIO_REUS,
    )

    df_esp = df_base.rename(columns=COLUMNAS_ESP)

    df_cat = df_base.rename(columns=COLUMNAS_CAT)
    df_cat[TERRITORIO] = df_cat[TERRITORIO].replace(TRADUCTOR_ESP_CAT)

    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })
