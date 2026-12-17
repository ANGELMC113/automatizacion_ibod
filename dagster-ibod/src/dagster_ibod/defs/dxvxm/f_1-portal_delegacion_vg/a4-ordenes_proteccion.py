# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_4 / h_4: Órdenes de protección

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import duckdb
import numpy as np
import pandas as pd

from typing import Generator, Sequence

from dagster_ibod.asset_imports import *
from .utils_pdvg import (
    cruzar_regiones,
    leer_csv_pdvg,
    rellenar_nans,
)


# Descarga manual ______________________________________________________________________________________________

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_4-ordenes_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, PJUD, ANYO, INCOADAS_RESUELTAS, ORDENES]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_4_1",
        "idioma": "esp",
    },
)
def dataset_ordenes_clean(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de órdenes de protección.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_4_2",
        "idioma": "esp",
    },
)
def dataset_ordenes_cruzado(
    context: dg.AssetExecutionContext,
    dataset_ordenes_clean,
    ccaa_prov_pjud
) -> dg.Output:
    """
    Normalización del dataset de órdenes, cruzándolo con el del IGN + Dades Obertes Catalunya.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_ordenes_clean)
    df_regional = tsv_a_pandas_df(ccaa_prov_pjud)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_h_4",
        "idioma": "esp",

        "historico": "",
    },
)
def dataset_ordenes_historico(
    context: dg.AssetExecutionContext,
    dataset_ordenes_cruzado,
    ccaa_prov_pjud
) -> dg.Output:
    """
    Actualizar dataset histórico de órdenes.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, dataset_ordenes_cruzado)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(ccaa_prov_pjud),
        niveles_territoriales=["CCAA", "PROV", "PJUD"],
        indicadores=[ORDENES],
        otras_variables=[INCOADAS_RESUELTAS]
    )

    # Ordenar
    df = df.sort_values([CCAA, PROV, PJUD, ANYO, INCOADAS_RESUELTAS]).reset_index(drop=True)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

ANYO_INICIO_ORDENES = 2008


def _preparar_metricas_resoluciones(df: pd.DataFrame) -> pd.DataFrame:
    """
    Añade columnas numéricas auxiliares '_adoptadas' y '_resueltas'.
    """
    out = df.copy()
    ordenes = pd.to_numeric(out[ORDENES], errors="coerce").fillna(0)
    es_resuelta = out[INCOADAS_RESUELTAS].astype(str).str.startswith("Resueltas.")
    es_adoptada = out[INCOADAS_RESUELTAS] == "Resueltas. Adoptadas"

    out["_adoptadas"] = np.where(es_adoptada, ordenes, 0.0)
    out["_resueltas"] = np.where(es_resuelta, ordenes, 0.0)
    return out


def serie_pct_adoptadas_sobre_resueltas(df: pd.DataFrame) -> pd.Series:
    """Calcula % de '_adoptadas' sobre '_resueltas' y lo formatea como 'XX,XX%'."""
    return formato_porcentaje_series(
        df["_adoptadas"],
        df["_resueltas"],
    )


def _construir_tabla_ordenes_anual(
    dataset_ordenes_historico: Path,
    grupos: Sequence[GrupoTerritorio],
    anyo_inicio: int | None = None,
) -> pd.DataFrame:
    """
    Mini wrapper para visualizaciones anuales de órdenes de protección:
    carga `dataset_ordenes_historico`, calcula las métricas auxiliares de
    resoluciones y construye la tabla por territorios unida por año.
    """
    df_prep = _preparar_metricas_resoluciones(tsv_a_pandas_df(dataset_ordenes_historico))
    return construir_tabla_por_territorios(
        df_historico=df_prep,
        grupos=grupos,
        columnas_valor=("_adoptadas", "_resueltas"),
        fn_serie=serie_pct_adoptadas_sobre_resueltas,
        anyo_inicio=anyo_inicio
    )

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_2_3",
        "idioma": "esp",

        "espanya": "",
    },
)
def ordenes_adoptadas_ccaa(
    context: dg.AssetExecutionContext,
    dataset_ordenes_historico,
) -> dg.Output:
    """
    Porcentaje anual de órdenes 'Resueltas. Adoptadas' sobre el total de resueltas
    por CCAA desde 2008, excluyendo Ceuta y Melilla.
    """
    # Incluir 'España' primero y después cada CCAA excluyendo Ceuta y Melilla
    grupos = [
        GRUPO_ESPANYA,
        *grupos_ccaa(incluir_ceuta_y_melilla=False),
    ]

    df = _construir_tabla_ordenes_anual(
        dataset_ordenes_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_ORDENES,
    )

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_2_3",
        "idioma": "cat",

        "catalunya": "",
    },
)
def ordres_concedides_cat_esp(
    context: dg.AssetExecutionContext,
    dataset_ordenes_historico,
) -> dg.Output:
    """
    Evolució anual del percentatge d'ordres 'Resueltas. Adoptadas' sobre el total
    de resoltes a Catalunya (per COD_PROV) i al conjunt d'Espanya des de 2008.
    """
    # Definir grups territorials i construir la taula anual amb el wrapper d'ordres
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

    df = _construir_tabla_ordenes_anual(
        dataset_ordenes_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_ORDENES,
    ).rename(columns=TRADUCTOR_ESP_CAT)

    return exportar_pandas_df(context, df)


ANYO_INICIO_CANARIAS = 2010

@dg.asset(
    tags={
        "proyecto": "tenerife",
        "codigo": "v_2_1",
        "idioma": "esp",

        "tenerife": "",
    },
)
def ordenes_canarias(
    context: dg.AssetExecutionContext,
    dataset_ordenes_historico,
) -> dg.Output:
    """
    Evolución anual del % de órdenes 'Resueltas. Adoptadas' sobre resueltas
    en Isla de Tenerife, Isla de Gran Canaria, Canarias y España desde 2010.
    """
    # Construir tabla anual con el wrapper específico de órdenes
    df = _construir_tabla_ordenes_anual(
        dataset_ordenes_historico,
        GRUPOS_TENERIFE_ISLAS,
        anyo_inicio=ANYO_INICIO_CANARIAS,
    )

    return exportar_pandas_df(context, df)


ANYO_INICIO_LLEIDA = 2009

@dg.multi_asset(
    #group_name="ordenes_concedidas_lleida_1",
    outs={
        "esp": dg.AssetOut(
            key="ordenes_concedidas_lleida_1_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_3_1",
                "idioma": "esp",

                "lleida": "",
            },
        ),
        "cat": dg.AssetOut(
            key="ordenes_concedidas_lleida_1_cat",
            tags={
                "proyecto": "lleida",            
                "codigo": "v_3_1",
                "idioma": "cat",

                "lleida": "",
            },
        ),
    },
)
def ordenes_concedidas_lleida_1(
    context: dg.AssetExecutionContext,
    dataset_ordenes_historico,
) -> Generator[dg.Output, None, None]:
    """
    Evolución anual del porcentaje de órdenes 'Resueltas. Adoptadas' sobre resueltas
    en Lleida provincia, Cataluña y España.
    """
    grupos = [
        GRUPO_LLEIDA_PROV,
        GRUPO_CATALUNYA,
        GRUPO_ESPANYA,
    ]

    df = _construir_tabla_ordenes_anual(
        dataset_ordenes_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_LLEIDA,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


@dg.multi_asset(
    # group_name="ordenes_concedidas_lleida_2",
    outs={
        "esp": dg.AssetOut(
            key="ordenes_concedidas_lleida_2_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_3_2",
                "idioma": "esp",

                "lleida": "",
            },
        ),
        "cat": dg.AssetOut(
            key="ordenes_concedidas_lleida_2_cat",
            tags={
                "proyecto": "lleida",
                "codigo": "v_3_2",
                "idioma": "cat",

                "lleida": "",
            },
        ),
    },
)
def ordenes_concedidas_lleida_2(
    context: dg.AssetExecutionContext,
    dataset_ordenes_historico,
) -> Generator[dg.Output, None, None]:
    """
    Evolución anual del porcentaje de órdenes 'Resueltas. Adoptadas' sobre resueltas
    en la provincia de Lleida y sus partidos judiciales.
    """
    grupos = [
        GRUPO_LLEIDA_PROV,
        *grupos_en_subnivel(
            df=tsv_a_pandas_df(dataset_ordenes_historico),
            codigos_padre=COD_LLEIDA_PROV,
            nivel_padre="PROV",
            subnivel="PJUD"
        ),
    ]

    df = _construir_tabla_ordenes_anual(
        dataset_ordenes_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_LLEIDA,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


ANYO_INICIO_REUS = 2009

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="ordenes_concedidas_reus_esp",
            tags={
                "proyecto": "reus",
                "codigo": "v_3",
                "idioma": "esp",

                "reus": "",
            },
        ),
        "cat": dg.AssetOut(
            key="ordenes_concedidas_reus_cat",
            tags={
                "proyecto": "reus",
                "codigo": "v_3",
                "idioma": "cat",

                "reus": "",
            },
        ),
    },
)
def ordenes_concedidas_reus(
    context: dg.AssetExecutionContext,
    dataset_ordenes_historico,
) -> Generator[dg.Output, None, None]:
    """
    Evolución anual del porcentaje de órdenes 'Resueltas. Adoptadas' sobre resueltas
    en Reus (Partido Judicial), Tarragona provincia, Cataluña y España.
    """
    grupos = [
       *GRUPOS_PROYECTO_REUS,
       GRUPO_ESPANYA
    ]

    df = _construir_tabla_ordenes_anual(
        dataset_ordenes_historico,
        grupos,
        anyo_inicio=ANYO_INICIO_REUS,
    )

    yield from exportar_varios_pandas_df(
        context,
        {
            "esp": df,
            "cat": df.rename(
                columns={
                    "Reus (partido judicial)": "Reus (partit judicial)",
                    "Provincia de Tarragona": "Província de Tarragona",
                    **TRADUCTOR_ESP_CAT,
                }
            )
        },
    )


ANYO_INICIO_ORDENES_BAIX_BESOS = 2018

MAPA_RESOLUCIONES: dict[str, dict[str, str]] = {
    "Resueltas. Adoptadas": {
        "esp": "Adoptadas",
        "cat": "Adoptades",
    },
    "Resueltas. Denegadas": {
        "esp": "Denegadas",
        "cat": "Denegades",
    },
    "Resueltas. Inadmitidas": {
        "esp": "Inadmitidas",
        "cat": "Inadmeses",
    },
}

CATEGORIAS_RESOLUCIONES: list[str] = list(MAPA_RESOLUCIONES.keys())

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="resolucions_ordres_catalunya_baix_besos_esp",
            tags={
                "proyecto": "santa_coloma",
                "codigo": "v_2_3_1",
                "idioma": "esp",

                "santa_coloma": "",
            },
        ),
        "cat": dg.AssetOut(
            key="resolucions_ordres_catalunya_baix_besos_cat",
            tags={
                "proyecto": "santa_coloma",
                "codigo": "v_2_3_1",
                "idioma": "cat",

                "santa_coloma": "",
            },
        ),
    },
)
def resolucions_ordres_catalunya_baix_besos(
    context: dg.AssetExecutionContext,
    dataset_ordenes_historico,
) -> Generator[dg.Output, None, None]:
    """
    Evolució anual d'ordres adoptades, denegades i inadmeses per a Catalunya,
    Baix Besòs i Santa Coloma de Gramanet des de 2018.
    """
    df = tsv_a_pandas_df(dataset_ordenes_historico)

    # Filtrado previo de categorías antes de construir la tabla por territorios
    df_filtrado = df[df[INCOADAS_RESUELTAS].isin(CATEGORIAS_RESOLUCIONES)]

    grupos = [
        GRUPO_CATALUNYA,
        GrupoTerritorio(
            nombre="Baix Besòs",
            nivel="PJUD",
            codigos=PARTIDOS_JUDICIALES_BAIX_BESOS,
        ),
        GRUPO_SANTA_COLOMA_PJUD
    ]

    df_esp = construir_tabla_categorias_por_territorios(
        df_historico=df_filtrado,
        grupos=grupos,
        columna_categoria=INCOADAS_RESUELTAS,
        columna_valor=ORDENES,
        categorias=CATEGORIAS_RESOLUCIONES,
        anyo_inicio=ANYO_INICIO_ORDENES_BAIX_BESOS,
    ).rename(columns={k: v["esp"] for k, v in MAPA_RESOLUCIONES.items()})

    df_cat = df_esp.copy()

    # Renombrar elementos en TERRITORIO
    df_cat[TERRITORIO] = df_cat[TERRITORIO].replace(TRADUCTOR_ESP_CAT)

    # Traducir
    df_cat.rename(columns={v["esp"]: v["cat"] for v in MAPA_RESOLUCIONES.values()}, inplace=True)
    
    yield from exportar_varios_pandas_df(
        context,
        {
            "esp": df_esp,
            "cat": df_cat,
        },
    )