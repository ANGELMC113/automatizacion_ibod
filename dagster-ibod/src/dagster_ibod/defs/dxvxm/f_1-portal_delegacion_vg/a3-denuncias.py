# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_3 / h_3: Denuncias por violencia en la pareja o expareja

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import duckdb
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

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_3-denuncias_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, PJUD, ANYO, DENUNCIAS]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_3_1",
        "idioma": "esp",
    },
)
def dataset_denuncias_clean(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de denuncias.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_3_2",
        "idioma": "esp",
    },
)
def dataset_denuncias_cruzado(
    context: dg.AssetExecutionContext,
    dataset_denuncias_clean,
    ccaa_prov_pjud
) -> dg.Output:
    """
    Normalización del dataset de denuncias, cruzándolo con el del IGN + Dades Obertes Catalunya.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_denuncias_clean)
    df_regional = tsv_a_pandas_df(ccaa_prov_pjud)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_h_3",
        "idioma": "esp",

        "historico": "",
    },
)
def dataset_denuncias_historico(
    context: dg.AssetExecutionContext,
    dataset_denuncias_cruzado,
    ccaa_prov_pjud
) -> dg.Output:
    """
    Actualizar dataset histórico de denuncias.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, dataset_denuncias_cruzado)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        tsv_a_pandas_df(ccaa_prov_pjud),
        niveles_territoriales=["CCAA", "PROV", "PJUD"],
        indicadores=[DENUNCIAS]
    )

    # Ordenar filas
    df = df.sort_values([CCAA, PROV, PJUD, ANYO]).reset_index(drop=True)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

def _pivotar_denuncias_esp(df: pd.DataFrame) -> pd.DataFrame:
    # 1. Sumar denuncias por Año y Comunidad autónoma
    agregado = (
        df.groupby([ANYO, CCAA], as_index=False)[DENUNCIAS]
        .sum()
    )

    # 2. Pivotar: filas = Año, columnas = CCAA
    pivot = agregado.pivot(index=ANYO, columns=CCAA, values=DENUNCIAS)

    # 3. Calcular la media anual entre las CCAA presentes en cada año
    pivot.insert(0, "Media España", pivot.mean(axis=1))

    # 4. Dejar 'Año' como columna normal y limpiar nombre del eje de columnas
    resultado = pivot.reset_index()
    resultado.columns.name = None
    return resultado


@dg.multi_asset(
    #group_name="evolucion_denuncias",
    outs={
        "esp": dg.AssetOut(
            key="evolucion_denuncias_esp",
            tags={
                "proyecto": "espanya",
                "codigo": "v_1_2",
                "idioma": "esp",

                "espanya": "",
            },
        ),
        "cat": dg.AssetOut(
            key="evolucion_denuncias_cat",
            tags={
                "proyecto": "catalunya",            
                "codigo": "v_1_2",
                "idioma": "cat",

                "catalunya": "",
            },
        ),
    },
)
def evolucion_denuncias(
    context: dg.AssetExecutionContext,
    dataset_denuncias_historico
) -> Generator[dg.Output, None, None]:
    """
    Denuncias por año y CCAA + traducción al Catalán.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_denuncias_historico)

    # Construir tabla en español
    df = _pivotar_denuncias_esp(df)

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
        "proyecto": "generico",
        "codigo": "v_3_2_1",
        "idioma": "esp",

        "espanya": "",
        "catalunya": "",
    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_3_2_1-esp, dxvxm-catalunya-v_3_2_1-cat",
    }
)
def comparativa_denuncias_ccaa(
    context: dg.AssetExecutionContext,
    dataset_denuncias_historico,
) -> dg.Output:
    """
    Comparativa de denuncias por CCAA entre 2008 y el último año disponible.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_denuncias_historico)

    # Formatear
    resultado = _construir_comparativa_ccaa(df, anyo_inicio=ANYO_INICIO_DENUNCIAS)

    return exportar_pandas_df(context, resultado)


@dg.multi_asset(
    #group_name="evolucion_denuncias_lleida_cat_esp",
    outs={
        "esp": dg.AssetOut(
            key="evolucion_denuncias_lleida_cat_esp_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_1_1",
                "idioma": "esp",
            },
        ),
        "cat": dg.AssetOut(
            key="evolucion_denuncias_lleida_cat_esp_cat",
            tags={
                "proyecto": "lleida",
                "codigo": "v_1_1",
                "idioma": "cat",
            },
        ),
    },
)
def evolucion_denuncias_lleida_cat_esp(
    context: dg.AssetExecutionContext,
    dataset_denuncias_historico,
) -> Generator[dg.Output, None, None]:
    """
    Evolución anual de denuncias en Lleida, Cataluña y España.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_denuncias_historico)

    # 1. Total España por año
    serie_espanya = df.groupby(ANYO)[DENUNCIAS].sum()

    # 2. Filtrar Cataluña por código y luego provincia Lleida
    df_cat = df[df[COD_CCAA].astype("Int64") == COD_CATALUNYA]
    serie_catalunya = df_cat.groupby(ANYO)[DENUNCIAS].sum()

    df_lleida = df_cat[df_cat[PROV] == "Lleida"]
    serie_lleida = df_lleida.groupby(ANYO)[DENUNCIAS].sum()

    # 3. Combinar en una tabla alineada por año
    tabla = pd.DataFrame({
        "Provincia de Lleida": serie_lleida,
        CATALOGO_CCAA[COD_CATALUNYA]["esp"]: serie_catalunya,
        "España": serie_espanya,
    }).fillna(0).astype(int)

    tabla.index.name = ANYO

    tabla = tabla.reset_index().sort_values(ANYO).reset_index(drop=True)

    df_cat_out = tabla.rename(columns={
        **TRADUCTOR_ESP_CAT,
        "Provincia de Lleida": "Província de Lleida"
    })

    yield from exportar_varios_pandas_df(context, {
        "esp": tabla,
        "cat": df_cat_out,
    })


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_1_4_2",
        "idioma": "esp",

        "espanya": "",
    },
)
def denuncias_total_y_por_millon_mujeres_ccaa_esp(
    context: dg.AssetExecutionContext,
    dataset_denuncias_historico,
    geometrias_ccaa,
    poblacion_ine_historico,
) -> dg.Output:
    """
    Total de denuncias presentadas y tasa por millón de mujeres por CCAA.
    """
    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=tsv_a_pandas_df(dataset_denuncias_historico),
        df_poblacion=tsv_a_pandas_df(poblacion_ine_historico),
        df_geometrias=tsv_a_pandas_df(geometrias_ccaa),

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

@dg.asset(
    tags={
        "proyecto": "tenerife",
        "codigo": "v_1_3",
        "idioma": "esp",

        "tenerife": "",
    },
)
def evolucion_denuncias_islas_canarias_esp(
    context: dg.AssetExecutionContext,
    dataset_denuncias_historico,
) -> dg.Output:
    """
    Evolución anual de denuncias en Gran Canaria, Tenerife, Canarias y España desde 2010.
    """
    df = tsv_a_pandas_df(dataset_denuncias_historico)
    df_filtrado = df[df[ANYO] >= ANYO_INICIO_V_DENUNCIAS_ISLAS]

    anyos = sorted(df_filtrado[ANYO].dropna().unique())
    idx_anyos = pd.Index(anyos, name=ANYO)

    serie_gran_canaria = (
        df_filtrado[df_filtrado[COD_PJUD].isin(PARTIDOS_JUDICIALES_GRAN_CANARIA)]
        .groupby(ANYO)[DENUNCIAS]
        .sum()
        .reindex(idx_anyos, fill_value=0)
    )
    serie_tenerife = (
        df_filtrado[df_filtrado[COD_PJUD].isin(PARTIDOS_JUDICIALES_TENERIFE)]
        .groupby(ANYO)[DENUNCIAS]
        .sum()
        .reindex(idx_anyos, fill_value=0)
    )

    pjuds_gc_encontrados = set(
        df_filtrado[df_filtrado[COD_PJUD].isin(PARTIDOS_JUDICIALES_GRAN_CANARIA)][COD_PJUD].dropna().unique()
    )
    faltan_gc = sorted(set(PARTIDOS_JUDICIALES_GRAN_CANARIA) - pjuds_gc_encontrados)
    assert not faltan_gc, (
        f"Correspondencia errónea de PJUD para Gran Canaria. Faltan: {faltan_gc}"
    )
    pjuds_tf_encontrados = set(
        df_filtrado[df_filtrado[COD_PJUD].isin(PARTIDOS_JUDICIALES_TENERIFE)][COD_PJUD].dropna().unique()
    )
    faltan_tf = sorted(set(PARTIDOS_JUDICIALES_TENERIFE) - pjuds_tf_encontrados)
    assert not faltan_tf, (
        f"Correspondencia errónea de PJUD para la isla de Tenerife. Faltan: {faltan_tf}"
    )

    serie_canarias = (
        df_filtrado[df_filtrado[COD_CCAA].astype("Int64") == COD_CANARIAS]
        .groupby(ANYO)[DENUNCIAS]
        .sum()
        .reindex(idx_anyos, fill_value=0)
    )
    serie_espanya = (
        df_filtrado.groupby(ANYO)[DENUNCIAS]
        .sum()
        .reindex(idx_anyos, fill_value=0)
    )

    resultado = pd.DataFrame(
        {
            "Isla de Gran Canaria": serie_gran_canaria,
            "Isla de Tenerife": serie_tenerife,
            "Canarias": serie_canarias,
            "España": serie_espanya,
        },
        index=idx_anyos,
    ).fillna(0).astype(int).reset_index()

    return exportar_pandas_df(context, resultado)