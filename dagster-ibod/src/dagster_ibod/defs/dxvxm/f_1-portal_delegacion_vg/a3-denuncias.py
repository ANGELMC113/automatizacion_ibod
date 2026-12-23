# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_3 / h_3: Denuncias por violencia en la pareja o expareja

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import numpy as np
import pandas as pd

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

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_3-denuncias_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, PJUD, ANYO, DENUNCIAS]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset
def f_1_d_3_1__denuncias_clean__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de denuncias.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS, FECHAS_ACTUALIZACION)

    return exportar_pandas_df(context, df)


@dg.asset
def f_1_d_3_2__denuncias_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_1_d_3_1__denuncias_clean__esp,
    f_5_d_7_2__ccaa_prov_pjud__esp
) -> dg.Output:
    """
    Normalización del dataset de denuncias, cruzándolo con el del IGN + Dades Obertes Catalunya.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_d_3_1__denuncias_clean__esp)
    df_regional = tsv_a_pandas_df(f_5_d_7_2__ccaa_prov_pjud__esp)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(f_5_d_7_2__ccaa_prov_pjud__esp),
        niveles_territoriales=["CCAA", "PROV", "PJUD"],
        indicadores=[DENUNCIAS]
    )

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)
    
    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_1_h_3__denuncias_historico__esp(
    context: dg.AssetExecutionContext,
    f_1_d_3_2__denuncias_cruzado__esp
) -> dg.Output:
    """
    Actualizar dataset histórico de denuncias.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_1_d_3_2__denuncias_cruzado__esp, FECHAS_ACTUALIZACION)

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS).reset_index(drop=True)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_1_2__evolucion_denuncias__esp",
            tags={"espanya": ""},
        ),
        "cat": dg.AssetOut(
            key="v_1_2__evolucion_denuncias__cat",
            tags={"catalunya": ""},
        ),
    },
)
def v_1_2__evolucion_denuncias(
    context: dg.AssetExecutionContext,
    f_1_h_3__denuncias_historico__esp
) -> Generator[dg.Output, None, None]:
    """
    Denuncias por año y CCAA + traducción al Catalán.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_3__denuncias_historico__esp),
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=True),
        columnas_valor=DENUNCIAS,
    )

    df.insert(1, "Media España", df.drop(columns=[ANYO]).mean(axis=1))

    # Traducir cabeceras a catalán usando el catálogo
    traductor_columnas = {
        **TRADUCTOR_ESP_CAT,
        "Media España": "Mitjana Espanya",
    }

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=traductor_columnas),
    })


ANYO_INICIO_DENUNCIAS = 2009

def _construir_comparativa_ccaa(
    df: pd.DataFrame,
    anyo_inicio: int,
) -> pd.DataFrame:
    """Hecha por IA generativa."""
    anyo_fin = int(df[ANYO].max())

    # 1. Agregar indicador por CCAA y año
    agregado = (
        df.groupby([CCAA, ANYO], as_index=False)[DENUNCIAS]
        .sum()
    )

    # 2. Pivotar para tener año inicial y año final como columnas
    pivot = agregado.pivot(
        index=CCAA,
        columns=ANYO,
        values=DENUNCIAS,
    ).fillna(0)

    col_ini = str(anyo_inicio)
    col_fin = str(anyo_fin)

    tabla = pd.DataFrame({
        CCAA: pivot.index,
        col_ini: pivot[anyo_inicio].astype(int).to_numpy(),
        col_fin: pivot[anyo_fin].astype(int).to_numpy(),
    })

    # 3. Añadir fila total 'España' al final
    fila_espanya = pd.DataFrame({
        CCAA: ["España"],
        col_ini: [int(tabla[col_ini].sum())],
        col_fin: [int(tabla[col_fin].sum())],
    })
    tabla = pd.concat([tabla, fila_espanya], ignore_index=True)

    # 4. Calcular diferencia, porcentaje de cambio y etiqueta de tendencia
    col_diff = f"De {anyo_inicio} a {anyo_fin}"
    tabla[col_diff] = tabla[col_fin] - tabla[col_ini]
    pct = np.where(
        tabla[col_ini] != 0,
        (tabla[col_diff] / tabla[col_ini]) * 100,
        np.nan,
    )
    tabla["change"] = pd.Series(pct, index=tabla.index).map(
        lambda x: f"{x:.2f}".replace(".", ",") + "%" if pd.notna(x) else np.nan
    )
    tabla["Color cambio"] = np.select(
        [tabla[col_diff] > 0, tabla[col_diff] < 0],
        ["Sube", "Baja"],
        default="Igual",
    )

    # 5. Orden de columnas igual al de la tabla de referencia
    return tabla[[CCAA, col_ini, col_fin, "Color cambio", col_diff, "change"]]


@dg.asset(
    tags={
        "espanya": "",
        "catalunya": "",
    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_3_2_1-esp, dxvxm-catalunya-v_3_2_1-cat",
    }
)
def v_3_2_1__comparativa_denuncias_ccaa__esp(
    context: dg.AssetExecutionContext,
    f_1_h_3__denuncias_historico__esp,
) -> dg.Output:
    """
    Comparativa de denuncias por CCAA entre 2008 y el último año disponible.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_h_3__denuncias_historico__esp)

    # Formatear
    resultado = _construir_comparativa_ccaa(df, anyo_inicio=ANYO_INICIO_DENUNCIAS)

    return exportar_pandas_df(context, resultado)


@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_1_1__evolucion_denuncias_lleida_cat_esp__esp",
            tags={"lleida": ""},
        ),
        "cat": dg.AssetOut(
            key="v_1_1__evolucion_denuncias_lleida_cat_esp__cat",
            tags={"lleida": ""},
        ),
    },
)
def v_1_1__evolucion_denuncias_lleida_cat_esp(
    context: dg.AssetExecutionContext,
    f_1_h_3__denuncias_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Evolución anual de denuncias en Lleida, Cataluña y España.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_3__denuncias_historico__esp),
        grupos=GRUPOS_PROYECTO_LLEIDA,
        columnas_valor=DENUNCIAS,
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })


@dg.asset(tags={"espanya": ""})
def v_1_4_2__denuncias_total_y_por_millon_mujeres_ccaa__esp(
    context: dg.AssetExecutionContext,
    f_1_h_3__denuncias_historico__esp,
    f_11_d_1_1__geometrias_ccaa__esp,
    f_4_h_2__poblacion_ine_historico__esp,
) -> dg.Output:
    """
    Total de denuncias presentadas y tasa por millón de mujeres por CCAA.
    """
    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=tsv_a_pandas_df(f_1_h_3__denuncias_historico__esp),
        df_poblacion=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        df_geometrias=tsv_a_pandas_df(f_11_d_1_1__geometrias_ccaa__esp),

        col_indicador=DENUNCIAS,

        modo_poblacion="mujeres",
        modo_territorio="CCAA",
        anyo_inicio=ANYO_INICIO_DENUNCIAS,

        nombres_columnas={
            "esp": {
                "nombre_col_total": "Total de denuncias presentadas ({rango})",
                "nombre_col_tasa": "Denuncias por millón de {modo_poblacion} ({rango})",
                "nombre_col_poblacion": "Número de {modo_poblacion} ({anyo})",
            },
        },
    )["esp"]
    return exportar_pandas_df(context, df)


ANYO_INICIO_V_DENUNCIAS_ISLAS = 2010

@dg.asset(tags={"tenerife": ""})
def v_1_3__evolucion_denuncias_islas_canarias__esp(
    context: dg.AssetExecutionContext,
    f_1_h_3__denuncias_historico__esp,
) -> dg.Output:
    """
    Evolución anual de denuncias en Gran Canaria, Tenerife, Canarias y España desde 2010.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_3__denuncias_historico__esp),
        grupos=GRUPOS_TENERIFE_ISLAS,
        columnas_valor=DENUNCIAS,
        anyo_inicio=ANYO_INICIO_V_DENUNCIAS_ISLAS
    )

    return exportar_pandas_df(context, df)
