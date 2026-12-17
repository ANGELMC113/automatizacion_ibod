# f_3: Estadística Judicial, Poder Judicial España
# d_1 / h_1: Forma de terminación de los procedimientos

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import pandas as pd

from typing import Generator, Sequence

from dagster_ibod.asset_imports import *
from .utils_cgpj import (
    get_poder_judicial_data_auto,
    procesar_dataset_cgpj,
)


# Descarga automática o manual _________________________________________________________________________________

MODO_MANUAL = False # TODO: testear modo manual

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_3_1-terminacion_procedimientos_raw.csv"

ANYO_INICIO_BBDD_CGPJ_JVM = 2005
"""Antes de este año, todos los valores son 0 (a fecha de diciembre de 2026)."""

URL = (
    "https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/"
    "11.-Juzgados%20de%20Violencia%20Sobre%20La%20Mujer/-/"
    "OUJVM017.px/"
)

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_3_d_1_1",
        "idioma": "esp",
    },
)
def scraping_terminacion_procedimientos(
    context: dg.AssetExecutionContext,
    territorios_bbdd_cgpj_cruzado
) -> dg.Output:
    """
    Descarga por scraping del dataset de formas de terminación de procedimientos.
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
            "ctl03": ["100", "200"],                                    # PROCEDIMIENTOS
            "ctl04": ["1", "2", "3", "4", "5", "6"],                    # SITUACION
        }

        df = get_poder_judicial_data_auto(URL, selections, region_level=ID_PJUD_JVM)

    else:
        df = tsv_a_pandas_df(PATH_DATASET)
    
    return exportar_pandas_df(context, df)

# TODO: ver como hago manual vs auto


# Transformaciones _____________________________________________________________________________________________

COLUMNAS_NECESARIAS = [ORGJUD, ANYO, PROCEDIMIENTOS, SENTENCIA_ABSOLUTORIA, SENTENCIA_CONDENATORIA]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]

COLUMNAS_SALIDA = [
    CCAA, PROV, PJUD, 
    ANYO, PROCEDIMIENTOS, SENTENCIA_ABSOLUTORIA, SENTENCIA_CONDENATORIA,
    COD_CCAA, COD_PROV, COD_PJUD
]

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_3_d_1_2",
        "idioma": "esp",
    },
)
def terminacion_procedimientos_cruzado(
    context: dg.AssetExecutionContext,
    scraping_terminacion_procedimientos,
    territorios_bbdd_cgpj_cruzado
) -> dg.Output:
    """
    Estandarización de códigos y nombres de territorios.
    """
    # Procesamiento estándar CGPJ
    df = procesar_dataset_cgpj(
        scraping_terminacion_procedimientos, 
        territorios_bbdd_cgpj_cruzado,
        SPECS_COLUMNAS_NECESARIAS
    )

    # Seleccionar columnas
    df = df[COLUMNAS_SALIDA]

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_3_h_1",
        "idioma": "esp",
    },
)
def terminacion_procedimientos_historico(
    context: dg.AssetExecutionContext,
    terminacion_procedimientos_cruzado,
) -> dg.Output:
    """
    Actualizar dataset histórico de formas de terminación de procedimientos.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, terminacion_procedimientos_cruzado)

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

ANYO_INICIO_CONDENAS = 2008

def serie_pct_condenas(df: pd.DataFrame) -> pd.Series:
    """Calcula % de condenas a partir de la operación
    `SENTENCIA_CONDENATORIA / (SENTENCIA_CONDENATORIA + SENTENCIA_ABSOLUTORIA)` 
    y lo formatea como 'XX,XX%'."""
    return formato_porcentaje_series(
         df[SENTENCIA_CONDENATORIA],
        (df[SENTENCIA_CONDENATORIA] + df[SENTENCIA_ABSOLUTORIA]),
    )

def _construir_subset_vis(
    terminacion_procedimientos_historico: Path,
    grupos: Sequence[GrupoTerritorio],
    anyo_inicio: int | None = None,
) -> pd.DataFrame:
    """
    Mini wrapper para visualizaciones anuales de terminación de procedimientos:
    carga `terminacion_procedimientos_historico`
    y construye la tabla por territorios unida por año.
    """
    return construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(terminacion_procedimientos_historico),
        grupos=grupos,
        columnas_valor=(SENTENCIA_ABSOLUTORIA, SENTENCIA_CONDENATORIA),
        fn_serie=serie_pct_condenas,
        anyo_inicio=anyo_inicio
    )

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_2_4",
        "idioma": "esp",
    },
)
def porcentaje_condenas_ccaa_esp(
    context: dg.AssetExecutionContext,
    terminacion_procedimientos_historico,
) -> dg.Output:
    """
    Porcentaje anual de condenas desde 2008 en las CCAA, excluyendo Ceuta y Melilla.
    """
    # Incluir 'España' primero y después cada CCAA excluyendo Ceuta y Melilla
    grupos = [
        GRUPO_ESPANYA,
        *grupos_ccaa(incluir_ceuta_y_melilla=False),
    ]

    df = _construir_subset_vis(
        terminacion_procedimientos_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_2_4",
        "idioma": "cat",
    },
)
def porcentaje_condenas_cat_esp(
    context: dg.AssetExecutionContext,
    terminacion_procedimientos_historico,
) -> dg.Output:
    """
    Porcentaje anual de condenas desde 2008 en Cataluña y España.
    """
    # Cataluña y España con nombres custom
    grupos = [
        GrupoTerritorio(
            nombre="% concedides a Catalunya",
            nivel="PROV",
            codigos=CODS_PROV_CATALUNYA,
        ),
        GrupoTerritorio(
            nombre="% concedides mitjana Espanya",
            nivel="CCAA",
            codigos=list(CATALOGO_CCAA.keys()),
        )
    ]

    df = _construir_subset_vis(
        terminacion_procedimientos_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    return exportar_pandas_df(context, df)


@dg.multi_asset(
    #group_name="porcentaje_condenas_lleida_1",
    outs={
        "esp": dg.AssetOut(
            key="porcentaje_condenas_lleida_1_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_3_3",
                "idioma": "esp",
            },
        ),
        "cat": dg.AssetOut(
            key="porcentaje_condenas_lleida_1_cat",
            tags={
                "proyecto": "lleida",            
                "codigo": "v_3_3",
                "idioma": "cat",
            },
        ),
    },
)
def porcentaje_condenas_lleida_1(
    context: dg.AssetExecutionContext,
    terminacion_procedimientos_historico,
) -> Generator[dg.Output, None, None]:
    """
    Porcentaje anual de condenas desde 2008 en Lleida provincia, Cataluña y España.
    """
    grupos = [
        GRUPO_LLEIDA_PROV,
        GRUPO_CATALUNYA,
        GRUPO_ESPANYA,
    ]

    df = _construir_subset_vis(
        terminacion_procedimientos_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


@dg.multi_asset(
    # group_name="porcentaje_condenas_lleida_2",
    outs={
        "esp": dg.AssetOut(
            key="porcentaje_condenas_lleida_2_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_3_2",
                "idioma": "esp",
            },
        ),
        "cat": dg.AssetOut(
            key="porcentaje_condenas_lleida_2_cat",
            tags={
                "proyecto": "lleida",
                "codigo": "v_3_2",
                "idioma": "cat",
            },
        ),
    },
)
def porcentaje_condenas_lleida_2(
    context: dg.AssetExecutionContext,
    terminacion_procedimientos_historico,
) -> Generator[dg.Output, None, None]:
    """
    Porcentaje anual de condenas desde 2008 en Lleida provincia, Cataluña y España.
    """                                             
    grupos = [
        GRUPO_LLEIDA_PROV,
        *grupos_en_subnivel(
            df=tsv_a_pandas_df(terminacion_procedimientos_historico),
            codigos_padre=COD_LLEIDA_PROV,
            nivel_padre="PROV",
            subnivel="PJUD"
        ),
    ]

    df = _construir_subset_vis(
        terminacion_procedimientos_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


ANYO_INICIO_CANARIAS = 2010

@dg.asset(
    tags={
        "proyecto": "tenerife",
        "codigo": "v_2_2",
        "idioma": "esp",
    },
)
def porcentaje_condenas_canarias(
    context: dg.AssetExecutionContext,
    terminacion_procedimientos_historico,
) -> dg.Output:
    """
    Porcentaje anual de condenas desde 2010
    en la isla de Tenerife, la isla de Gran Canaria, Canarias y España.
    """
    df = _construir_subset_vis(
        terminacion_procedimientos_historico,
        GRUPOS_TENERIFE_ISLAS,
        anyo_inicio=ANYO_INICIO_CANARIAS,
    )

    return exportar_pandas_df(context, df)