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

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

MODO_MANUAL = False # TODO: testear modo manual

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_3_1-terminacion_procedimientos_raw.csv"

ANYO_INICIO_BBDD_CGPJ_JVM = 2005
"""Antes de este año, todos los valores son 0 (a fecha de diciembre de 2026)."""

URL = (
    "https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/"
    "11.-Juzgados%20de%20Violencia%20Sobre%20La%20Mujer/-/"
    "OUJVM017.px/"
)

@dg.asset
def f_3_d_1_1__scraping_terminacion_procedimientos__esp(
    context: dg.AssetExecutionContext,
    f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp
) -> dg.Output:
    """
    Descarga por scraping del dataset de formas de terminación de procedimientos.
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

@dg.asset
def f_3_d_1_2__terminacion_procedimientos_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_3_d_1_1__scraping_terminacion_procedimientos__esp,
    f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp
) -> dg.Output:
    """
    Estandarización de códigos y nombres de territorios.
    """
    # Procesamiento estándar CGPJ
    df = procesar_dataset_cgpj(
        f_3_d_1_1__scraping_terminacion_procedimientos__esp, 
        f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp,
        SPECS_COLUMNAS_NECESARIAS,
        FECHAS_ACTUALIZACION
    )

    # Seleccionar columnas
    df = df[COLUMNAS_SALIDA]

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_3_h_1__terminacion_procedimientos_historico__esp(
    context: dg.AssetExecutionContext,
    f_3_d_1_2__terminacion_procedimientos_cruzado__esp,
) -> dg.Output:
    """
    Actualizar dataset histórico de formas de terminación de procedimientos.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_3_d_1_2__terminacion_procedimientos_cruzado__esp, FECHAS_ACTUALIZACION)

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

def _porcentaje_condenas_anuales_territorios(
    f_3_h_1__terminacion_procedimientos_historico__esp: Path,
    grupos: Sequence[GrupoTerritorio],
    anyo_inicio: int | None = None,
) -> pd.DataFrame:
    """
    Mini wrapper para visualizaciones anuales de terminación de procedimientos:
    carga `f_3_h_1__terminacion_procedimientos_historico__esp`
    y construye la tabla por territorios unida por año.
    """
    return series_anuales_territoriales(
        df=tsv_a_pandas_df(f_3_h_1__terminacion_procedimientos_historico__esp),
        grupos=grupos,
        columnas_valor=(SENTENCIA_ABSOLUTORIA, SENTENCIA_CONDENATORIA),
        funcion_serie_anual=serie_pct_condenas,
        anyo_inicio=anyo_inicio
    )

@dg.asset(tags={"espanya": ""})
def v_2_4__porcentaje_condenas_ccaa__esp(
    context: dg.AssetExecutionContext,
    f_3_h_1__terminacion_procedimientos_historico__esp,
) -> dg.Output:
    """
    Porcentaje anual de condenas desde 2008 en las CCAA, excluyendo Ceuta y Melilla.
    """
    # Incluir 'España' primero y después cada CCAA excluyendo Ceuta y Melilla
    grupos = [
        GRUPO_ESPANYA,
        *grupos_ccaa(incluir_ceuta_y_melilla=False),
    ]

    df = _porcentaje_condenas_anuales_territorios(
        f_3_h_1__terminacion_procedimientos_historico__esp,
        grupos,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_2_4__porcentaje_condenas__cat(
    context: dg.AssetExecutionContext,
    f_3_h_1__terminacion_procedimientos_historico__esp,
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

    df = _porcentaje_condenas_anuales_territorios(
        f_3_h_1__terminacion_procedimientos_historico__esp,
        grupos,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    return exportar_pandas_df(context, df)


@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_3_3__porcentaje_condenas_lleida_1__esp",
            tags={"lleida": ""},
        ),
        "cat": dg.AssetOut(
            key="v_3_3__porcentaje_condenas_lleida_1__cat",
            tags={"lleida": ""},
        ),
    },
)
def v_3_3__porcentaje_condenas_lleida_1(
    context: dg.AssetExecutionContext,
    f_3_h_1__terminacion_procedimientos_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Porcentaje anual de condenas desde 2008 en Lleida provincia, Cataluña y España.
    """
    df = _porcentaje_condenas_anuales_territorios(
        f_3_h_1__terminacion_procedimientos_historico__esp,
        GRUPOS_PROYECTO_LLEIDA,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_3_2__porcentaje_condenas_lleida_2__esp",
            tags={"lleida": ""},
        ),
        "cat": dg.AssetOut(
            key="v_3_2__porcentaje_condenas_lleida_2__cat",
            tags={"lleida": ""},
        ),
    },
)
def v_3_2__porcentaje_condenas_lleida_2(
    context: dg.AssetExecutionContext,
    f_3_h_1__terminacion_procedimientos_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Porcentaje anual de condenas desde 2008 en Lleida provincia, Cataluña y España.
    """                                             
    grupos = [
        GRUPO_LLEIDA_PROV,
        *grupos_en_subnivel(
            df=tsv_a_pandas_df(f_3_h_1__terminacion_procedimientos_historico__esp),
            codigos_padre=COD_LLEIDA_PROV,
            nivel_padre="PROV",
            subnivel="PJUD"
        ),
    ]

    df = _porcentaje_condenas_anuales_territorios(
        f_3_h_1__terminacion_procedimientos_historico__esp,
        grupos,
        anyo_inicio=ANYO_INICIO_CONDENAS,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


ANYO_INICIO_CANARIAS = 2010

@dg.asset(tags={"tenerife": ""})
def v_2_2__porcentaje_condenas_canarias__esp(
    context: dg.AssetExecutionContext,
    f_3_h_1__terminacion_procedimientos_historico__esp,
) -> dg.Output:
    """
    Porcentaje anual de condenas desde 2010
    en la isla de Tenerife, la isla de Gran Canaria, Canarias y España.
    """
    df = _porcentaje_condenas_anuales_territorios(
        f_3_h_1__terminacion_procedimientos_historico__esp,
        GRUPOS_TENERIFE_ISLAS,
        anyo_inicio=ANYO_INICIO_CANARIAS,
    )

    return exportar_pandas_df(context, df)