# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_4 / h_4: Órdenes de protección

# Dependencias _________________________________________________________________________________________________

import dagster as dg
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

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_4-ordenes_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, PJUD, ANYO, INCOADAS_RESUELTAS, ORDENES]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset
def f_1_d_4_1__ordenes_clean__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de órdenes de protección.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS, FECHAS_ACTUALIZACION)

    return exportar_pandas_df(context, df)


@dg.asset
def f_1_d_4_2__ordenes_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_1_d_4_1__ordenes_clean__esp,
    f_5_d_7_2__ccaa_prov_pjud__esp
) -> dg.Output:
    """
    Normalización del dataset de órdenes, cruzándolo con el del IGN + Dades Obertes Catalunya.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_d_4_1__ordenes_clean__esp)
    df_regional = tsv_a_pandas_df(f_5_d_7_2__ccaa_prov_pjud__esp)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(f_5_d_7_2__ccaa_prov_pjud__esp),
        niveles_territoriales=["CCAA", "PROV", "PJUD"],
        indicadores=[ORDENES],
        otras_variables=[INCOADAS_RESUELTAS]
    )

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_1_h_4__ordenes_historico__esp(
    context: dg.AssetExecutionContext,
    f_1_d_4_2__ordenes_cruzado__esp
) -> dg.Output:
    """
    Actualizar dataset histórico de órdenes.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_1_d_4_2__ordenes_cruzado__esp, FECHAS_ACTUALIZACION)

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)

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
    ordenes_historico: Path,
    grupos: Sequence[GrupoTerritorio],
    anyo_inicio: int | None = None,
) -> pd.DataFrame:
    """
    Mini wrapper para visualizaciones anuales de órdenes de protección:
    carga `ordenes_historico`, calcula las métricas auxiliares de
    resoluciones y construye la tabla por territorios unida por año.
    """
    df_prep = _preparar_metricas_resoluciones(tsv_a_pandas_df(ordenes_historico))
    return series_anuales_territoriales(
        df=df_prep,
        grupos=grupos,
        columnas_valor=("_adoptadas", "_resueltas"),
        funcion_serie_anual=serie_pct_adoptadas_sobre_resueltas,
        anyo_inicio=anyo_inicio
    )

@dg.asset(tags={"espanya": ""})
def v_2_3__ordenes_adoptadas_ccaa__esp(
    context: dg.AssetExecutionContext,
    f_1_h_4__ordenes_historico__esp,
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
        f_1_h_4__ordenes_historico__esp,
        grupos,
        anyo_inicio=ANYO_INICIO_ORDENES,
    )

    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_2_3__ordres_concedides_cat_esp__cat(
    context: dg.AssetExecutionContext,
    f_1_h_4__ordenes_historico__esp,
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
        f_1_h_4__ordenes_historico__esp,
        grupos,
        anyo_inicio=ANYO_INICIO_ORDENES,
    ).rename(columns=TRADUCTOR_ESP_CAT)

    return exportar_pandas_df(context, df)


ANYO_INICIO_CANARIAS = 2010

@dg.asset(tags={"tenerife": ""})
def v_2_1__ordenes_canarias__esp(
    context: dg.AssetExecutionContext,
    f_1_h_4__ordenes_historico__esp,
) -> dg.Output:
    """
    Evolución anual del % de órdenes 'Resueltas. Adoptadas' sobre resueltas
    en Isla de Tenerife, Isla de Gran Canaria, Canarias y España desde 2010.
    """
    # Construir tabla anual con el wrapper específico de órdenes
    df = _construir_tabla_ordenes_anual(
        f_1_h_4__ordenes_historico__esp,
        GRUPOS_TENERIFE_ISLAS,
        anyo_inicio=ANYO_INICIO_CANARIAS,
    )

    return exportar_pandas_df(context, df)


ANYO_INICIO_LLEIDA = 2009

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_3_1__ordenes_concedidas_lleida_1__esp",
            tags={"lleida": ""},
        ),
        "cat": dg.AssetOut(
            key="v_3_1__ordenes_concedidas_lleida_1__cat",
            tags={"lleida": ""},
        ),
    },
)
def v_3_1__ordenes_concedidas_lleida_1(
    context: dg.AssetExecutionContext,
    f_1_h_4__ordenes_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Evolución anual del porcentaje de órdenes 'Resueltas. Adoptadas' sobre resueltas
    en Lleida provincia, Cataluña y España.
    """
    df = _construir_tabla_ordenes_anual(
        f_1_h_4__ordenes_historico__esp,
        GRUPOS_PROYECTO_LLEIDA,
        anyo_inicio=ANYO_INICIO_LLEIDA,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_3_2__ordenes_concedidas_lleida_2__esp",
            tags={"lleida": ""},
        ),
        "cat": dg.AssetOut(
            key="v_3_2__ordenes_concedidas_lleida_2__cat",
            tags={"lleida": ""},
        ),
    },
)
def v_3_2__ordenes_concedidas_lleida_2(
    context: dg.AssetExecutionContext,
    f_1_h_4__ordenes_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Evolución anual del porcentaje de órdenes 'Resueltas. Adoptadas' sobre resueltas
    en la provincia de Lleida y sus partidos judiciales.
    """
    grupos = [
        GRUPO_LLEIDA_PROV,
        *grupos_en_subnivel(
            df=tsv_a_pandas_df(f_1_h_4__ordenes_historico__esp),
            codigos_padre=COD_LLEIDA_PROV,
            nivel_padre="PROV",
            subnivel="PJUD"
        ),
    ]

    df = _construir_tabla_ordenes_anual(
        f_1_h_4__ordenes_historico__esp,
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
            key="v_3__ordenes_concedidas_reus__esp",
            tags={"reus": ""},
        ),
        "cat": dg.AssetOut(
            key="v_3__ordenes_concedidas_reus__cat",
            tags={"reus": ""},
        ),
    },
)
def v_3__ordenes_concedidas_reus(
    context: dg.AssetExecutionContext,
    f_1_h_4__ordenes_historico__esp,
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
        f_1_h_4__ordenes_historico__esp,
        grupos,
        anyo_inicio=ANYO_INICIO_REUS,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(
            columns={
                "Reus (partido judicial)": "Reus (partit judicial)",
                "Provincia de Tarragona": "Província de Tarragona",
                **TRADUCTOR_ESP_CAT,
            }
        )
    })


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
            key="v_2_3_1__resolucions_ordres_catalunya_baix_besos__esp",
            tags={"santa_coloma": ""},
        ),
        "cat": dg.AssetOut(
            key="v_2_3_1__resolucions_ordres_catalunya_baix_besos__cat",
            tags={"santa_coloma": ""},
        ),
    },
)
def v_2_3_1__resolucions_ordres_catalunya_baix_besos(
    context: dg.AssetExecutionContext,
    f_1_h_4__ordenes_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Evolució anual d'ordres adoptades, denegades i inadmeses per a Catalunya,
    Baix Besòs i Santa Coloma de Gramanet des de 2018.
    """
    grupos = [
        GRUPO_CATALUNYA,
        GrupoTerritorio(
            nombre="Baix Besòs",
            nivel="PJUD",
            codigos=PARTIDOS_JUDICIALES_BAIX_BESOS,
        ),
        GRUPO_SANTA_COLOMA_PJUD
    ]

    df_esp = pivotaje_anual_territorial(
        df=tsv_a_pandas_df(f_1_h_4__ordenes_historico__esp),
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
    
    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })