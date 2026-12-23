# f_3: Estadística Judicial, Poder Judicial España
# d_3 / h_3: Órdenes de protección: relación de víctima y denunciado

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import pandas as pd

from typing import Generator

from dagster_ibod.asset_imports import *
from .utils_cgpj import (
    get_poder_judicial_data_auto,
    procesar_dataset_cgpj,
)


# Descarga automática o manual _________________________________________________________________________________

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

MODO_MANUAL = False # TODO: testear modo manual

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_3_3-menores_victimas_raw.csv"

ANYO_INICIO_BBDD_CGPJ_JVM = 2005
"""Antes de este año, todos los valores son 0 (a fecha de diciembre de 2026)."""

URL = (
    "https://www6.poderjudicial.es/PXWeb-2025-v1/pxweb/es/"
    "11.-Juzgados%20de%20Violencia%20Sobre%20La%20Mujer/-/"
    "OUJVM003.px/"
)

@dg.asset
def f_3_d_3_1__scraping_ord_prot_rel_victima_denunciado__esp(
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
            "ctl03": ["1", "2", "3", "4", "5", "6", "7", "8", "9"],     # PROCEDIMIENTOS
            "ctl04": ["Total"],                                         # SITUACION
        }

        df = get_poder_judicial_data_auto(URL, selections, region_level=ID_PJUD_JVM)

    else:
        df = tsv_a_pandas_df(PATH_DATASET)
    
    return exportar_pandas_df(context, df)

# TODO: ver como hago manual vs auto


# Transformaciones _____________________________________________________________________________________________

COLUMNAS_NECESARIAS = [ORGJUD, ANYO, PROCEDIMIENTOS, TOTAL]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]

COLUMNAS_SALIDA = [
    CCAA, PROV, PJUD, 
    ANYO, RELACION_VIC_DEN, ORDENES,
    COD_CCAA, COD_PROV, COD_PJUD
]

@dg.asset
def f_3_d_3_2__ord_prot_rel_victima_denunciado_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_3_d_3_1__scraping_ord_prot_rel_victima_denunciado__esp,
    f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp
) -> dg.Output:
    """
    Estandarización de códigos y nombres de territorios.
    """
    # Procesamiento estándar CGPJ
    df = procesar_dataset_cgpj(
        f_3_d_3_1__scraping_ord_prot_rel_victima_denunciado__esp, 
        f_3_d_0_2__territorios_bbdd_cgpj_cruzado__esp,
        SPECS_COLUMNAS_NECESARIAS,
        FECHAS_ACTUALIZACION
    )

    # Renombrar columnas
    df.rename(columns={
        PROCEDIMIENTOS: RELACION_VIC_DEN,
        TOTAL: ORDENES
    }, inplace=True)

    # Seleccionar columnas
    df = df[COLUMNAS_SALIDA]

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_3_h_3__ord_prot_rel_victima_denunciado_historico__esp(
    context: dg.AssetExecutionContext,
    f_3_d_3_2__ord_prot_rel_victima_denunciado_cruzado__esp,
) -> dg.Output:
    """
    Actualizar dataset histórico de órdenes de protección según relación víctima-denunciado.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(
        context, f_3_d_3_2__ord_prot_rel_victima_denunciado_cruzado__esp, FECHAS_ACTUALIZACION
    )

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

ANYO_INICIO_MENORES = 2020

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_6_1__menores_victimas_vdg_ccaa__esp",
            tags={"espanya": ""},
        ),
        "cat": dg.AssetOut(
            key="v_6_1__menores_victimas_vdg_ccaa__cat",
            tags={"catalunya": ""},
        ),
    },
)
def v_6_1__menores_victimas_vdg_ccaa(
    context: dg.AssetExecutionContext,
    f_3_h_3__ord_prot_rel_victima_denunciado_historico__esp
) -> Generator[dg.Output, None, None]:
    """
    Menores víctimas de VDG por CCAA y año.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_3_h_3__ord_prot_rel_victima_denunciado_historico__esp)

    # Filtrar categoría
    df = df[df[RELACION_VIC_DEN].str.contains("menor", case=False, na=False)]

    df = series_anuales_territoriales(
        df=df,
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=False),
        columnas_valor=ORDENES,
        anyo_inicio=ANYO_INICIO_MENORES
    )

    df_esp = df.copy()

    df_esp["Media España"] = df_esp.drop(columns=[ANYO]).mean(axis=1)

    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


MAPA_RELACION_VIC_DEN_MENORES: dict[str, dict[Idioma, str]] = {
    "Menor. Padre/hijo": {
        "esp": "Padre/hijo/a",
        "cat": "Pare/fill/a",
    },
    "Menor. Hijo solo de la victima": {
        "esp": "Hijo/a \nsolo de la víctima (madre)",
        "cat": "Fill/a només de la víctima",
    },
    "Menor. Bajo tutela, guarda o custodia del agresor y de la victima": {
        "esp": "Bajo tutela, \nguarda o custodia del agresor y de la víctima",
        "cat": "Sota tutela, guarda o custòdia de l'agressor i de la víctima",
    },
    "Menor. Bajo tutela, guarda o custodia solo de la victima": {
        "esp": "Bajo tutela, \nguarda o custodia solo de la víctima (madre)",
        "cat": "Sota tutela, guarda o custòdia només de la víctima",
    },
}

CCAA_PENINSULA_ISLAS = [cod for cod in CATALOGO_CCAA if int(cod) not in (18, 19)]


def _construir_tablas_menores_relacion(
    df_historico: pd.DataFrame,
    anyo_inicio: int | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Función hecha completamente con IA."""
    df = df_historico[
        df_historico[RELACION_VIC_DEN].isin(MAPA_RELACION_VIC_DEN_MENORES.keys())
    ].copy()

    df[ORDENES] = pd.to_numeric(df[ORDENES], errors="coerce").fillna(0)
    df[COD_CCAA] = pd.to_numeric(df[COD_CCAA], errors="coerce")

    if anyo_inicio is not None:
        anyos = pd.to_numeric(df[ANYO], errors="coerce")
        df = df[anyos >= int(anyo_inicio)]

    df = df[df[COD_CCAA].isin(CCAA_PENINSULA_ISLAS)]

    # Agregación única por categoría y código de CCAA
    agg = (
        df.groupby([RELACION_VIC_DEN, COD_CCAA], as_index=False)[ORDENES]
        .sum()
    )
    pivote = agg.pivot(
        index=RELACION_VIC_DEN,
        columns=COD_CCAA,
        values=ORDENES,
    ).fillna(0)

    # Reordenar filas según el diccionario
    filas_validas = [
        k for k in MAPA_RELACION_VIC_DEN_MENORES if k in pivote.index
    ]
    pivote = pivote.reindex(filas_validas)

    # Total nacional sobre las CCAA seleccionadas
    cols_ccaa = [cod for cod in CCAA_PENINSULA_ISLAS if cod in pivote.columns]
    total_nacional = pivote[cols_ccaa].sum(axis=1)

    # --- DataFrame ESP ---
    df_esp = pivote[cols_ccaa].rename(columns=MAPA_CCAA_ESP)
    df_esp.insert(0, "España", total_nacional)
    df_esp.index = df_esp.index.map(
        lambda k: MAPA_RELACION_VIC_DEN_MENORES[k]["esp"]
    )
    df_esp = df_esp.reset_index().rename(columns={RELACION_VIC_DEN: CCAA})

    # --- DataFrame CAT ---
    df_cat = pivote[cols_ccaa].rename(columns=MAPA_CCAA_CAT)
    df_cat.insert(0, "Espanya", total_nacional)
    df_cat.index = df_cat.index.map(
        lambda k: MAPA_RELACION_VIC_DEN_MENORES[k]["cat"]
    )
    df_cat = df_cat.reset_index().rename(columns={RELACION_VIC_DEN: CCAA_CAT})
    df_cat = df_cat.rename(columns=TRADUCTOR_ESP_CAT)

    # Poner "Catalunya" como primera columna territorial, antes de "Espanya"
    cols_cat = list(df_cat.columns)
    if "Catalunya" in cols_cat and "Espanya" in cols_cat:
        cols_cat.remove("Catalunya")
        cols_cat.insert(cols_cat.index("Espanya"), "Catalunya")
        df_cat = df_cat[cols_cat]
        
    return df_esp, df_cat

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_6_2__menores_victimas_relacion_denunciado__esp",
            tags={"espanya": ""},
        ),
        "cat": dg.AssetOut(
            key="v_6_2__menores_victimas_relacion_denunciado__cat",
            tags={"catalunya": ""},
        ),
    },
)
def v_6_2__menores_victimas_relacion_denunciado(
    context: dg.AssetExecutionContext,
    f_3_h_3__ord_prot_rel_victima_denunciado_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Órdenes de protección de menores víctimas según relación con el denunciado por CCAA.
    Completamente hecha con IA.
    """
    df = tsv_a_pandas_df(f_3_h_3__ord_prot_rel_victima_denunciado_historico__esp)
    df_esp, df_cat = _construir_tablas_menores_relacion(
        df_historico=df,
        anyo_inicio=ANYO_INICIO_MENORES,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })