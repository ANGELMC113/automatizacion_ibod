# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_1 / h_1: Feminicidios y huérfanos menores en la pareja o expareja

DATASET_CKAN = "feminicidios-y-huerfanos-menores-en-la-pareja-o-expareja"
# https://data.opendatawomen.org/dataset/feminicidios-y-huerfanos-menores-en-la-pareja-o-expareja


# Dependencias _________________________________________________________________________________________________

import dagster as dg
import duckdb
import pandas as pd

from typing import Generator

from dagster_ibod.asset_imports import *
from .utils_pdvg import (
    construir_acumulado_tasa_territorial,
    cruzar_regiones,
    filtrar_poblacion_territorios,
    leer_csv_pdvg,
    rellenar_nans,
)


# Descarga manual ______________________________________________________________________________________________

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_1-feminicidios_raw.csv"

dataset_feminicidios_raw = dg.AssetSpec(
    "dataset_feminicidios_raw",
    description=PATH_DATASET.stem
)
# Esto es un dataset externo. Dagster no lo puede materializar.
    # Es nuestra responsabilidad actualizarlo
    # y luego actualizar el dataset que depende de este
    # (ya que Dagster no detecta cambios que hagamos en el archivo).


# Transformaciones _____________________________________________________________________________________________

COLUMNAS_NECESARIAS = [CCAA, PROV, ANYO, DENUNCIA, FEMINICIDIOS, HUERFANOS]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset(
    deps=[dataset_feminicidios_raw],
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_1_1",
        "idioma": "esp",
    },
)
def dataset_feminicidios_clean(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de feminicidios.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_d_1_2",
        "idioma": "esp",
    },
)
def dataset_feminicidios_cruzado(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_clean,
    ccaa_prov_pjud
) -> dg.Output:
    """
    Normalización del dataset de feminicidios, cruzándolo con el del IGN.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_feminicidios_clean)
    df_regional = tsv_a_pandas_df(ccaa_prov_pjud)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_1_h_1",
        "idioma": "esp",

        "historico": "",

        "espanya": "",
    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_1_1-esp, dxvxm-espanya-v_6_3_1-esp",
        # "dataset_ckan": DATASET_CKAN,
        # "nombre_ckan": "Feminicidios y huérfanos",
        # "descripcion_ckan": "Feminicidios y huérfanos por provincia, año y presencia de denuncia previa."
    }
)
def dataset_feminicidios_historico(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_cruzado,
    ccaa_prov_muni
) -> dg.Output:
    """
    Actualizar dataset histórico de feminicidios y huérfanos.
    """
    indicadores = [FEMINICIDIOS, HUERFANOS]

    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, dataset_feminicidios_cruzado)

    # Sustituir NaNs por ceros
    df = rellenar_nans(
        df,
        df_territorial=tsv_a_pandas_df(ccaa_prov_muni),
        niveles_territoriales=["CCAA", "PROV"],
        indicadores=indicadores,
        otras_variables=[DENUNCIA],
    )

    # Regla de validez de DENUNCIA según el año:
    # - Hasta 2005 (inclusive): solo "No consta"
    # - A partir de 2006: nunca "No consta"
    es_no_consta = df[DENUNCIA].eq("No consta")
    es_hasta_2005 = df[ANYO] <= 2005
    es_valida = (es_hasta_2005 & es_no_consta) | (~es_hasta_2005 & ~es_no_consta)

    filas_invalidas = df[~es_valida]
    tiene_valores_no_cero = filas_invalidas[indicadores].fillna(0).ne(0)

    if not filas_invalidas.empty and tiene_valores_no_cero.any().any():
        n_afectadas = int(tiene_valores_no_cero.any(axis=1).sum())
        raise ValueError(
            f"Se encontraron {n_afectadas} filas con DENUNCIA inválida para su año "
            f"y valores no nulos o cero en {indicadores}."
        )

    df = df[es_valida]

    # Ordenar
    df = df.sort_values([CCAA, PROV, ANYO, DENUNCIA])

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

# Feminicidios -------------------------------------------------------------------------------------------------

ANYO_INICIO_CAT = 2008
"""Año de inicio recurrente para las visualizaciones del proyecto de Cataluña."""

@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_1_1",
        "idioma": "cat",

        "catalunya": "",
    },
)
def dataset_feminicidios_anuales_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico
) -> dg.Output:
    """
    Feminicidios en Cat por año.
    """
    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(dataset_feminicidios_historico),
        grupos=GRUPO_CATALUNYA,
        columnas_valor=FEMINICIDIOS,
        anyo_inicio=ANYO_INICIO_CAT
    )

    # Renombrar columna
    df.rename(columns={
        GRUPO_CATALUNYA.nombre: f"{ANYO_INICIO_CAT}-{df[ANYO].max()}"
    }, inplace=True)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_2_1_1",
        "idioma": "esp",

        "espanya": "",
    },
)
def dataset_feminicidios_pie_chart(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico
) -> dg.Output:
    """
    Acumulado de feminicidios con vs sin denuncia previa.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_feminicidios_historico)
    anyo_max = df[ANYO].max()

    # Seleccionar columnas
    df = df[[ANYO, DENUNCIA, FEMINICIDIOS]]

    # Filtrar filas
    df = df[df[ANYO] >= ANYO_INICIO_CAT]

    # Seleccionar columnas
    df = df[[DENUNCIA, FEMINICIDIOS]]

    # Agrupar por denuncia
    df = df.groupby(DENUNCIA).sum().reset_index()

    # Renombrar columna
    df.rename(columns={
        FEMINICIDIOS: f"{ANYO_INICIO_CAT}-{anyo_max}"
    }, inplace=True)

    # Renombrar "filas"
    df[DENUNCIA] = df[DENUNCIA].replace({
        "No": "No había denuncia",
        "Sí": "Había denuncia"
    })

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_2_1_1",
        "idioma": "cat",

        "catalunya": "",
    },
)
def dataset_feminicidios_pie_chart_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico
) -> dg.Output:
    """
    Acumulado de feminicidios con vs sin denuncia previa (CAT).
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_feminicidios_historico)
    anyo_max = df[ANYO].max()

    # Seleccionar columnas
    df = df[[ANYO, CCAA, COD_CCAA, DENUNCIA, FEMINICIDIOS]]
    
    # Filtrar filas
    df = df[
        (df[ANYO] >= ANYO_INICIO_CAT) &
        (df[COD_CCAA].astype("Int64") == COD_CATALUNYA)
    ]

    # Seleccionar columnas
    df = df[[DENUNCIA, FEMINICIDIOS]]

    # Agrupar por denuncia
    df = df.groupby(DENUNCIA).sum().reset_index()

    # Renombrar columna
    df.rename(columns={
        FEMINICIDIOS: f"{ANYO_INICIO_CAT}-{anyo_max}"
    }, inplace=True)

    # Renombrar "filas"
    df[DENUNCIA] = df[DENUNCIA].replace({
        "No": "No hi havia denúncia",
        "Sí": "Hi havia denúncia"
    })

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_2_1_2",
        "idioma": "esp",

        "espanya": "",
    },
)
def dataset_feminicidios_denuncias_vs_total(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico
) -> dg.Output:
    """
    Feminicidios totales vs con denuncia prev. por año.
    """
    # Cargar datos
    dataset_feminicidios = tsv_a_pandas_df(dataset_feminicidios_historico)

    # Seleccionar columnas
    df_select = dataset_feminicidios[[ANYO, DENUNCIA, FEMINICIDIOS]]

    # Filtrar filas
    df_combo = df_select[df_select[ANYO] >= ANYO_INICIO_CAT]

    # Agrupar por año y denuncia
    df_combo = df_combo.groupby([ANYO, DENUNCIA]).sum().reset_index()

    # Por un lado, buscar los totales
    df_totales = df_combo.drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Total víctimas"}).fillna(0).astype(int)

    # Por otro, buscar los casos con denuncia
    df_denuncia = df_combo[df_combo[DENUNCIA] == "Sí"] \
        .drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Había denuncia"}).fillna(0).astype(int)

    # Hacer el join con los años
    df_combo = df_totales.merge(df_denuncia, on=ANYO, how="left")

    # Generar la serie completa de años
    anyos = range(ANYO_INICIO_CAT, int(df_select[ANYO].max()) + 1)

    # Reindexar para incluir todos los años
    df_combo = (
        df_combo
        .set_index(ANYO)
        .reindex(anyos, fill_value=0)
        .rename_axis(ANYO)
        .reset_index()
    )

    # Asegurar que los valores sean enteros
    df_combo = df_combo.fillna(0).astype(int)

    return exportar_pandas_df(context, df_combo)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_2_1_2",
        "idioma": "cat",

        "catalunya": "",
    },
)
def dataset_feminicidios_denuncias_vs_total_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico
) -> dg.Output:
    """
    Feminicidios totales vs con denuncia prev. por año (CAT).
    """
    # Cargar datos
    dataset_feminicidios = tsv_a_pandas_df(dataset_feminicidios_historico)

    # Seleccionar columnas
    df_select = dataset_feminicidios[[ANYO, CCAA, COD_CCAA, DENUNCIA, FEMINICIDIOS]]

    # Filtrar filas
    df_cat = df_select[
        (df_select[ANYO] >= ANYO_INICIO_CAT) &
        (df_select[COD_CCAA].astype("Int64") == COD_CATALUNYA)
    ]

    # Agrupar por año y denuncia
    df_combo = df_cat.groupby([ANYO, DENUNCIA]).sum().reset_index().drop(columns=[CCAA, COD_CCAA])

    # Por un lado, buscar los totales
    df_totales = df_combo.drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Total víctimes"}).fillna(0).astype(int)

    # Por otro, buscar los casos con denuncia
    df_denuncia = df_combo[df_combo[DENUNCIA] == "Sí"] \
        .drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Hi havia denúncia"}).fillna(0).astype(int)

    # Hacer el join con los años
    df_combo = df_totales.merge(df_denuncia, on=ANYO, how="left")

    # Generar la serie completa de años
    anyos = range(ANYO_INICIO_CAT, int(df_select[ANYO].max()) + 1)

    # Reindexar para incluir todos los años
    df_combo = (
        df_combo
        .set_index(ANYO)
        .reindex(anyos, fill_value=0)
        .rename_axis(ANYO)
        .reset_index()
    )

    # Asegurar que los valores sean enteros
    df_combo = df_combo.fillna(0).astype(int)

    return exportar_pandas_df(context, df_combo)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_1_4_1",
        "idioma": "esp",

        "espanya": "",
    },
)
def dataset_victimas_vg_por_millon_mujeres(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    geometrias_ccaa,
    poblacion_ine_historico
) -> dg.Output:
    """
    Víctimas mortales por VdG por millón de mujeres.
    """
    # Cargar datos
    dataset_feminicidios = tsv_a_pandas_df(dataset_feminicidios_historico)
    geometrias_ccaa = tsv_a_pandas_df(geometrias_ccaa)
    df_poblacion = tsv_a_pandas_df(poblacion_ine_historico)

    # Seleccionar columnas

    # Filtrar población ------------------------------
    
    # Buscar año común más reciente
    context.log.info(
        f"Año más reciente - Población: {df_poblacion[ANYO].max()}, "
        f"Feminicidios: {dataset_feminicidios[ANYO].max()}"
    )

    anyos_comunes = set(df_poblacion[ANYO].dropna().unique()) & set(
        dataset_feminicidios[ANYO].dropna().unique()
    )

    if not anyos_comunes:
        raise ValueError("No hay ningún año en común entre el histórico de población y el de feminicidios.")

    ultimo_anyo = max(anyos_comunes)
    nombre_columna_mujeres = f"Mujeres en {ultimo_anyo}"

    # Seleccionar y renombrar columnas
    df_poblacion = df_poblacion[[ANYO, "Valor", "Edades", "Sexo", CCAA, COD_CCAA]] \
        .rename(columns={"Valor": nombre_columna_mujeres})

    # Filtrar filas
    df_poblacion = df_poblacion[
        (df_poblacion[ANYO] == ultimo_anyo) 
        & (df_poblacion["Edades"] == "Todas las edades")
        & (df_poblacion["Sexo"] == "Mujeres")
    ].drop(columns=[ANYO, "Edades", "Sexo"])

    # Agrupar por CCAA
    df_poblacion = df_poblacion.groupby([CCAA, COD_CCAA]).sum().reset_index()

    # Filtrar feminicidios ------------------------------

    # Seleccionar columnas
    df = dataset_feminicidios[[ANYO, CCAA, COD_CCAA, FEMINICIDIOS]]

    # Filtrar filas
    df = df[
        df[ANYO] >= ANYO_INICIO_CAT
    ].drop(columns=ANYO)

    # Agrupar por año y CCAA
    df = df.groupby([CCAA, COD_CCAA]).sum().reset_index()
    
    # Juntar información ------------------------------

    df = df.merge(
        df_poblacion,
        how="left",
        on=COD_CCAA
    ).merge(
        geometrias_ccaa,
        how="left",
        on=COD_CCAA
    ).drop(columns=[COD_CCAA, "nationalcode"]) \
     .rename(columns={FEMINICIDIOS: "Total de víctimas mortales"})

    df = df.copy()
    df["Tasa por millón de mujeres"] = df["Total de víctimas mortales"] / df[nombre_columna_mujeres] * 1e6
    df = df[[
        "geometry",
        CCAA,
        "Total de víctimas mortales",
        "Tasa por millón de mujeres",
        nombre_columna_mujeres
    ]]

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_1_5_1",
        "idioma": "cat",

        "catalunya": ""
    },
)
def v_1_5_1_victimes_vg_per_100k_dones_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    geometrias_prov,
    poblacion_ine_historico,
) -> dg.Output:
    """
    Víctimes mortals per VdG per 100.000 dones per província a Catalunya.
    """
    # Cargar datos
    dataset_feminicidios = tsv_a_pandas_df(dataset_feminicidios_historico)
    df_geometrias = tsv_a_pandas_df(geometrias_prov)
    df_poblacion = tsv_a_pandas_df(poblacion_ine_historico)

    # Buscar año común más reciente
    max_anyo_poblacion = df_poblacion[ANYO].max()
    max_anyo_feminicidios = dataset_feminicidios[ANYO].max()
    context.log.info(
        f"Any més recent - Població: {max_anyo_poblacion}, "
        f"Feminicidis: {max_anyo_feminicidios}"
    )

    anyos_comunes = set(df_poblacion[ANYO].dropna().unique()) & set(
        dataset_feminicidios[ANYO].dropna().unique()
    )
    if not anyos_comunes:
        raise ValueError("No hi ha cap any en comú entre l'històric de població i el de feminicidis.")

    ultimo_anyo = int(max(anyos_comunes))
    col_poblacion = f"Població dones {ultimo_anyo}"
    col_victimes = f"Total de víctimes mortals ({ANYO_INICIO_CAT}-{ultimo_anyo})"
    col_tasa = "Taxa per 100.000 dones"

    # Filtrar población de mujeres del último año común en Cataluña
    df_pob_cat = df_poblacion[
        (df_poblacion[ANYO] == ultimo_anyo)
        & (df_poblacion["Edades"] == "Todas las edades")
        & (df_poblacion["Sexo"] == "Mujeres")
        & (df_poblacion[COD_CCAA].astype("Int64") == COD_CATALUNYA)
    ].copy()

    df_pob_prov = (
        df_pob_cat.groupby([COD_PROV, PROV], as_index=False)[["Valor"]]
        .sum()
        .rename(columns={"Valor": col_poblacion})
    )

    # Filtrar y sumar feminicidios en Cataluña desde ANYO_INICIO_CAT hasta ultimo_anyo
    df_fem_cat = dataset_feminicidios[
        (dataset_feminicidios[ANYO] >= ANYO_INICIO_CAT)
        & (dataset_feminicidios[ANYO] <= ultimo_anyo)
        & (dataset_feminicidios[COD_CCAA].astype("Int64") == COD_CATALUNYA)
    ].copy()

    df_fem_prov = (
        df_fem_cat.groupby([COD_PROV, PROV], as_index=False)[[FEMINICIDIOS]]
        .sum()
        .rename(columns={FEMINICIDIOS: col_victimes})
    )

    # Partir de las 4 provincias de Cataluña para no perder ninguna con 0 casos
    base_prov = df_pob_prov[[COD_PROV]].drop_duplicates().copy()

    df = (
        base_prov.merge(
            df_fem_prov[[COD_PROV, col_victimes]],
            on=COD_PROV,
            how="left",
        )
        .merge(
            df_pob_prov[[COD_PROV, col_poblacion]],
            on=COD_PROV,
            how="left",
        )
        .merge(
            df_geometrias,
            on=COD_PROV,
            how="left",
        )
    )

    df[col_victimes] = df[col_victimes].fillna(0).astype(int)
    df[col_poblacion] = df[col_poblacion].astype(int)
    df[col_tasa] = (df[col_victimes] / df[col_poblacion]) * 1e5

    df = df.rename(columns={PROV: PROV_CAT})[
        [
            "geometry",
            PROV_CAT,
            col_tasa,
            col_victimes,
            col_poblacion,
        ]
    ].sort_values(PROV_CAT, ignore_index=True)

    return exportar_pandas_df(context, df)


ANYO_INICIO_V_1_1_TENERIFE = 2010

@dg.asset(
    tags={
        "proyecto": "tenerife",
        "codigo": "v_1_1",
        "idioma": "esp",

        "tenerife": ""
    },
)
def evolucion_feminicidios_tenerife(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
) -> dg.Output:
    """
    Evolución anual de feminicidios en Las Palmas, Santa Cruz de Tenerife, Canarias y España.
    """
    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(dataset_feminicidios_historico),
        grupos=GRUPOS_TENERIFE_PROVINCIAS,
        columnas_valor=FEMINICIDIOS,
        anyo_inicio=ANYO_INICIO_V_1_1_TENERIFE
    )

    return exportar_pandas_df(context, df)


# Huérfanos ----------------------------------------------------------------------------------------------------

ANYO_INICIO_HUERFANOS = 2013
"""Año de inicio recurrente para el indicador de huérfanos."""

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_6_3_2",
        "idioma": "esp",

        "espanya": "",
    },
)
def dataset_huerfanos_line_chart(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico
) -> dg.Output:
    """
    Huérfanos por CCAA y año.
    """
    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(dataset_feminicidios_historico),
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=True),
        columnas_valor=HUERFANOS,
        anyo_inicio=ANYO_INICIO_HUERFANOS
    )

    df["Media España"] = df.drop(columns=[ANYO]).mean(axis=1)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_6_3",
        "idioma": "cat",
    },
)
def dataset_huerfanos_line_chart_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico
) -> dg.Output:
    """
    Huérfanos por año en Cat, Esp y media Esp.
    """
    grupos = [
        *grupos_ccaa(incluir_ceuta_y_melilla=True),
        GRUPO_ESPANYA,
    ]

    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(dataset_feminicidios_historico),
        grupos=grupos,
        columnas_valor=HUERFANOS,
        anyo_inicio=ANYO_INICIO_HUERFANOS
    )

    df["Mitjana Espanya"] = df.drop(columns=[ANYO, "España"]).mean(axis=1)

    df = df[[GRUPO_CATALUNYA.nombre, GRUPO_ESPANYA.nombre, "Mitjana Espanya"]].rename(
        columns=TRADUCTOR_ESP_CAT
    )

    return exportar_pandas_df(context, df)


@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="tasa_huerfanos_denuncia_vs_total_esp",
            tags={
                "proyecto": "espanya",
                "codigo": "v_6_5_1",
                "idioma": "esp",

                "espanya": "",
            },
            metadata={
                "Nota": "Usar geometrías CCAA en Regions geometry"
            },
        ),
        "cat": dg.AssetOut(
            key="tasa_huerfanos_denuncia_vs_total_cat",
            tags={
                "proyecto": "catalunya",
                "codigo": "v_6_6_1",
                "idioma": "cat",

                "catalunya": "",
            },
            metadata={
                "Nota": "Usar geometrías CCAA en Regions geometry"
            },
        ),
    },
)
def tasa_huerfanos_denuncia_vs_total(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
) -> Generator[dg.Output, None, None]:
    """
    % menores huérfanos con denuncia previa por CCAA (ES y CA).
    """
    df = tsv_a_pandas_df(dataset_feminicidios_historico)

    indicador = HUERFANOS
    denuncia = DENUNCIA

    df = df[df[ANYO] >= ANYO_INICIO_HUERFANOS].copy()
    df[indicador] = df[indicador].fillna(0).astype(int)

    intervalo = f"{ANYO_INICIO_HUERFANOS}-{df[ANYO].max()}"

    col_total_esp = f"Total menores huérfanos ({intervalo})"
    col_denuncia_esp = f"Menores huerfános con denuncia previa ({intervalo})"
    col_pct_esp = "% menores huérfanos con denuncia previa"

    col_total_cat = f"Total menors orfes ({intervalo})"
    col_denuncia_cat = f"Menors orfes amb denúncia prèvia ({intervalo})"
    col_pct_cat = "% menors orfes amb denúncia prèvia"

    total_por_ccaa = (
        df
        .groupby(CCAA)[indicador]
        .sum()
        .rename(col_total_esp)
    )

    denuncia_por_ccaa = (
        df[df[denuncia] == "Sí"]
        .groupby(CCAA)[indicador]
        .sum()
        .rename(col_denuncia_esp)
    )

    df_esp = (
        total_por_ccaa
        .to_frame()
        .join(denuncia_por_ccaa, how="left")
        .fillna({col_denuncia_esp: 0})
        .astype({col_total_esp: int, col_denuncia_esp: int})
        .reset_index()
    )

    df_esp[col_pct_esp] = df_esp.apply(
        lambda row: (
            f"{(row[col_denuncia_esp] / row[col_total_esp]) * 100:.2f}".replace(".", ",") + "%"
            if row[col_total_esp] > 0
            else "0,00%"
        ),
        axis=1,
    )

    df_cat = df_esp.rename(columns={
        CCAA: CCAA_CAT,
        col_total_esp: col_total_cat,
        col_denuncia_esp: col_denuncia_cat,
        col_pct_esp: col_pct_cat,
    })

    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "v_6_5_2__v_6_6_2",
        "idioma": "esp",

        "espanya": "",
        "catalunya": "",
    },
    metadata={
        "visualizaciones": "dxvxm-espanya-v_6_5_2-esp, dxvxm-catalunya-v_6_6_2-cat",
    }
)
def tasa_huerfanos_denuncia_por_anyo_ccaa(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
) -> dg.Output:
    """
    % menores huérfanos con denuncia previa por año y CCAA.
    """
    df = tsv_a_pandas_df(dataset_feminicidios_historico)

    indicador = HUERFANOS
    denuncia = DENUNCIA

    df = df[df[ANYO] >= ANYO_INICIO_HUERFANOS].copy()
    df[indicador] = df[indicador].fillna(0).astype(int)

    total_por_anyo_ccaa = (
        df
        .groupby([CCAA, ANYO])[indicador]
        .sum()
        .rename("total")
    )

    denuncia_por_anyo_ccaa = (
        df[df[denuncia] == "Sí"]
        .groupby([CCAA, ANYO])[indicador]
        .sum()
        .rename("denuncia")
    )

    resumen = (
        total_por_anyo_ccaa
        .to_frame()
        .join(denuncia_por_anyo_ccaa, how="left")
        .fillna({"denuncia": 0})
        .astype({"total": int, "denuncia": int})
        .reset_index()
    )

    # Porcentaje por CCAA y año; NaN cuando no hay menores huérfanos en ese año/CCAA
    resumen["pct"] = (
        (resumen["denuncia"] / resumen["total"].replace(0, float("nan"))) * 100
    ).round(1)

    pivote = (
        resumen
        .pivot(index=CCAA, columns=ANYO, values="pct")
        .rename_axis(None, axis=1)
        .reset_index()
        .rename(columns={CCAA: "CCAA"})
    )

    anyo_cols = [col for col in pivote.columns if col != "CCAA"]
    pivote[anyo_cols] = pivote[anyo_cols].apply(
        lambda col: col.map(
            lambda v: "" if pd.isna(v) else f"{v:g}".replace(".", ",")
        )
    )

    return exportar_pandas_df(context, pivote)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_6_7",
        "idioma": "cat",

        "catalunya": "",
    },
)
def tasa_huerf_x_denuncia_previa_total_prov_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    geometrias_prov,
) -> dg.Output:
    """
    % huérfanos con denuncia previa vs total en Cat., por provincia.
    """
    indicador = HUERFANOS
    denuncia = DENUNCIA

    col_total = "Menors orfes"
    col_denuncia = "Menors orfes amb denúncia prèvia"
    col_pct = "% menors orfes amb denúncia prèvia"

    df = tsv_a_pandas_df(dataset_feminicidios_historico)
    df = df[
        (df[PROV].isin(PROVINCIES_CAT)) & (df[ANYO] >= ANYO_INICIO_HUERFANOS)
    ].copy()
    df[indicador] = df[indicador].fillna(0).astype(int)

    total_prov = (
        df.groupby(PROV)[indicador]
        .sum()
        .rename(col_total)
    )

    denuncia_prov = (
        df[df[denuncia] == "Sí"]
        .groupby(PROV)[indicador]
        .sum()
        .rename(col_denuncia)
    )

    resumen_prov = (
        pd.DataFrame({PROV: PROVINCIES_CAT})
        .merge(total_prov, on=PROV, how="left")
        .merge(denuncia_prov, on=PROV, how="left")
        .fillna({col_total: 0, col_denuncia: 0})
        .astype({col_total: int, col_denuncia: int})
    )

    pct = (
        resumen_prov[col_denuncia]
        / resumen_prov[col_total].replace(0, float("nan"))
        * 100
    ).round(2)

    resumen_prov[col_pct] = pct.map(
        lambda v: "" if pd.isna(v) else f"{str(round(float(v), 2)).replace('.', ',')}%"
    )

    df_geom = tsv_a_pandas_df(geometrias_prov)
    df_geom_cat = df_geom[df_geom[PROV].isin(PROVINCIES_CAT)][["geometry", PROV]].copy()

    df_final = df_geom_cat.merge(resumen_prov, on=PROV, how="left")[
        ["geometry", PROV, col_pct, col_total, col_denuncia]
    ]
    df_final[col_total] = df_final[col_total].astype(int)
    df_final[col_denuncia] = df_final[col_denuncia].astype(int)

    return exportar_pandas_df(context, df_final)


# Mapas coropléticos de tasas (6.6, 6.7, 6.8, 6.10, 1.2, 6.11) -------------------------------------------------

ANYO_INICIO_V_1_2_TENERIFE = 2015

@dg.asset(
    tags={
        "proyecto": "tenerife",
        "codigo": "v_1_2",
        "idioma": "esp",

        "tenerife": "",
    },
)
def tasa_feminicidios_millon_mujeres_prov(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    poblacion_ine_historico,
    geometrias_prov
) -> dg.Output:
    """
    Tasa de feminicidios por millón de mujeres por PROV.
    """
    # Construir visualización de tasa territorial
    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=tsv_a_pandas_df(dataset_feminicidios_historico),
        df_poblacion=tsv_a_pandas_df(poblacion_ine_historico),
        df_geometrias=tsv_a_pandas_df(geometrias_prov),

        col_indicador=FEMINICIDIOS,

        modo_poblacion="mujeres",
        modo_territorio="PROV",
        anyo_inicio=ANYO_INICIO_V_1_2_TENERIFE,

        nombres_columnas={
            "esp": {
                "nombre_col_total": "Víctimas ({rango})",
                "nombre_col_tasa": "Víctimas x millón de mujeres ({rango})",
                "nombre_col_poblacion": "Número de mujeres ({anyo})",
            },
        },
    )["esp"]

    return exportar_pandas_df(context, df)


@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="huerfanas_por_millon_mujeres_ccaa_esp",
            tags={
                "proyecto": "espanya", 
                "codigo": "v_6_6_1", 
                "idioma": "esp"
            },
        ),
        "cat": dg.AssetOut(
            key="huerfanas_por_millon_mujeres_ccaa_cat",
            tags={
                "proyecto": "catalunya", 
                "codigo": "v_6_8_1", 
                "idioma": "cat"
            },
        ),
    }
)
def huerfanas_por_millon_mujeres_ccaa(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    geometrias_ccaa,
    poblacion_ine_historico,
) -> Generator[dg.Output, None, None]:
    dfs = construir_acumulado_tasa_territorial(
        context=context,
        df_indicador=tsv_a_pandas_df(dataset_feminicidios_historico),
        df_poblacion=tsv_a_pandas_df(poblacion_ine_historico),
        df_geometrias=tsv_a_pandas_df(geometrias_ccaa),
        col_indicador=HUERFANOS,
        modo_poblacion="mujeres",
        modo_territorio="CCAA",
        anyo_inicio=ANYO_INICIO_HUERFANOS,
        nombres_columnas={
            "esp": {
                "nombre_col_total": "Menores huérfanas ({rango})",
                "nombre_col_tasa": "Menores X Millón de mujeres ({rango})",
                "nombre_col_poblacion": "Población Mujeres {anyo}",
            },
            "cat": {
                "nombre_col_total": "Menors orfes ({rango})",
                "nombre_col_tasa": "Menors X Milió de dones ({rango})",
                "nombre_col_poblacion": "Número de dones {anyo}",
            },
        },
    )
    yield from exportar_varios_pandas_df(context, dfs)


@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="huerfanas_por_millon_menores_ccaa_esp",
            tags={
                "proyecto": "espanya", 
                "codigo": "v_6_7_1", 
                "idioma": "esp",

                "espanya": "",
            },
        ),
        "cat": dg.AssetOut(
            key="huerfanas_por_millon_menores_ccaa_cat",
            tags={
                "proyecto": "catalunya", 
                "codigo": "v_6_10_1", 
                "idioma": "cat",

                "catalunya": "",
            },
        ),
    }
)
def huerfanas_por_millon_menores_ccaa(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    geometrias_ccaa,
    poblacion_ine_historico,
) -> Generator[dg.Output, None, None]:
    dfs = construir_acumulado_tasa_territorial(
        context=context,
        df_indicador=tsv_a_pandas_df(dataset_feminicidios_historico),
        df_poblacion=tsv_a_pandas_df(poblacion_ine_historico),
        df_geometrias=tsv_a_pandas_df(geometrias_ccaa),
        col_indicador=HUERFANOS,
        modo_poblacion="menores",
        modo_territorio="CCAA",
        anyo_inicio=ANYO_INICIO_HUERFANOS,
        nombres_columnas={
            "esp": {
                "nombre_col_total": "Menores huérfanas ({rango})",
                "nombre_col_tasa": "Huérfanas X Millón de menores ({rango})",
                "nombre_col_poblacion": "Numero de menores ({anyo})",
            },
            "cat": {
                "nombre_col_total": "Menors orfes ({rango})",
                "nombre_col_tasa": "Orfes X Milió de menors ({rango})",
                "nombre_col_poblacion": "Número de menors {anyo}",
            },
        },
    )
    yield from exportar_varios_pandas_df(context, dfs)


def _construir_tasa_anual_ccaa(
    context: dg.AssetExecutionContext,
    df_fem: pd.DataFrame,
    df_pob: pd.DataFrame,
    modo: ModoPoblacion,
    col_territorio: str,
) -> pd.DataFrame:
    """
    Construye tabla ancha por CCAA (filas) y años ANYO_INICIO_HUERFANOS..ultimo_anyo
    (columnas) con la tasa anual por millón.
    """
    ultimo_anyo = valor_maximo_interseccion(context, [df_pob, df_fem], ANYO)
    anyos = list(range(ANYO_INICIO_HUERFANOS, ultimo_anyo + 1))

    fem = df_fem.copy()
    fem[ANYO] = pd.to_numeric(fem[ANYO], errors="coerce").astype("Int64")
    fem[HUERFANOS] = pd.to_numeric(fem[HUERFANOS], errors="coerce").fillna(0)

    fem_filt = fem[fem[ANYO].isin(anyos)].copy()
    fem_filt[ANYO] = fem_filt[ANYO].astype(int)

    huerf_anual = fem_filt.groupby([CCAA, COD_CCAA, ANYO], as_index=False)[HUERFANOS].sum()
    pob_anual = filtrar_poblacion_territorios(df_pob, modo_poblacion=modo, col_territorio=CCAA, col_codigo=COD_CCAA, anyos=anyos).drop(
        columns=[CCAA]
    )

    merged = huerf_anual.merge(pob_anual, on=[COD_CCAA, ANYO], how="left")
    merged["tasa"] = (
        merged[HUERFANOS] / merged["Valor"].replace(0, float("nan"))
    ) * 1e6

    pivote = (
        merged.pivot(index=[COD_CCAA, CCAA], columns=ANYO, values="tasa")
        .reindex(columns=anyos)
        .reset_index()
        .drop(columns=[COD_CCAA])
        .rename(columns={CCAA: col_territorio})
    )
    pivote.columns = [
        col_territorio if i == 0 else int(c) for i, c in enumerate(pivote.columns)
    ]
    return pivote.sort_values(col_territorio, ignore_index=True)


@dg.asset(
    tags={
        "proyecto": "generico", 
        "codigo": "v_6_6_2", 
        "idioma": "esp",

    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_6_6_2-esp, dxvxm-catalunya-v_6_8_2-cat",
        # dxvxm-catalunya-v_6_8_2-cat no debería de existir porque es la misma pero se usa otro código
            # Deberían ser ambas dxvxm-generico-v_6_6_2 (con -esp y -cat)
    }
)
def evolucion_huerfanas_millon_mujeres_ccaa_esp(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    poblacion_ine_historico,
) -> dg.Output:
    df = _construir_tasa_anual_ccaa(
        context=context,
        df_fem=tsv_a_pandas_df(dataset_feminicidios_historico),
        df_pob=tsv_a_pandas_df(poblacion_ine_historico),
        modo="mujeres",
        col_territorio=CCAA,
    )
    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya", 
        "codigo": "v_6_7_2", 
        "idioma": "esp",

        "espanya": "",
        "catalunya": "",
    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_6_7_2-esp, dxvxm-catalunya-v_6_10_2-cat",
    }
)
def evolucion_huerfanas_millon_menores_ccaa_esp(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    poblacion_ine_historico,
) -> dg.Output:
    df = _construir_tasa_anual_ccaa(
        context=context,
        df_fem=tsv_a_pandas_df(dataset_feminicidios_historico),
        df_pob=tsv_a_pandas_df(poblacion_ine_historico),
        modo="menores",
        col_territorio=CCAA,
    )
    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_6_11_prov",
        "idioma": "cat",

        "catalunya": "",
    },
)
def orfes_per_milio_menors_provincies_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    poblacion_ine_historico,
    geometrias_prov,
) -> dg.Output:
    """
    Taxa acumulada de menors orfes per milió de menors per província a Catalunya.
    """
    df_fem = tsv_a_pandas_df(dataset_feminicidios_historico)
    df_pob = tsv_a_pandas_df(poblacion_ine_historico)
    df_geom = tsv_a_pandas_df(geometrias_prov)

    df_fem_cat = df_fem[df_fem[COD_PROV].isin(CODS_PROV_CATALUNYA)]
    df_pob_cat = df_pob[df_pob[COD_PROV].isin(CODS_PROV_CATALUNYA)]
    df_geom_cat = df_geom[df_geom[COD_PROV].isin(CODS_PROV_CATALUNYA)]

    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=df_fem_cat,
        df_poblacion=df_pob_cat,
        df_geometrias=df_geom_cat,

        col_indicador=HUERFANOS,

        modo_poblacion="menores",
        modo_territorio="PROV",

        anyo_inicio=ANYO_INICIO_HUERFANOS,

        nombres_columnas={
            "cat": {
                "nombre_col_total": "Menors orfes ({rango})",
                "nombre_col_tasa": "Orfes X Milió de menors ({rango})",
                "nombre_col_poblacion": "Número de menors {anyo}",
            },
        },
    )["cat"]

    return exportar_pandas_df(context, df)

# Ambos indicadores --------------------------------------------------------------------------------------------

@dg.multi_asset(
    #group_name="tasa_huerf_x_feminicidio_ccaa",
    outs={
        "esp": dg.AssetOut(
            key="tasa_huerf_x_feminicidio_ccaa_esp",
            tags={
                "proyecto": "espanya",
                "codigo": "v_6_4_1",
                "idioma": "esp",

                "espanya": "",
            },
        ),
        "cat": dg.AssetOut(
            key="tasa_huerf_x_feminicidio_ccaa_cat",
            tags={
                "proyecto": "catalunya",            
                "codigo": "v_6_4_1",
                "idioma": "cat",

                "catalunya": "",
            },
        ),
    },
)
def tasa_huerf_x_feminicidio_ccaa(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    geometrias_ccaa
) -> Generator[dg.Output, None, None]:
    """
    Feminicidios y huéfanos acumulados y tasa, por CCAA.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_feminicidios_historico)
    geometrias_ccaa = tsv_a_pandas_df(geometrias_ccaa)

    assert ANYO in df.columns, f"{df.columns}" # TODO

    # Nombres de columnas
    intervalo = f"{ANYO_INICIO_HUERFANOS}-{df[ANYO].max()}"

    indicador_feminicidios_esp = f"Mujeres asesinadas {intervalo}"
    indicador_huerfanos_esp = f"Huérfanas por violencia machista {intervalo}"

    indicador_feminicidios_cat = f"Dones assesinades {intervalo}"
    indicador_huerfanos_cat = f"Orfes per violència masclista {intervalo}"

    # Seleccionar y renombrar columnas
    df = df[[
        CCAA, COD_CCAA, ANYO, 
        FEMINICIDIOS, HUERFANOS
    ]].rename(columns={
        FEMINICIDIOS: indicador_feminicidios_esp,
        HUERFANOS: indicador_huerfanos_esp
    })

    # Filtrar filas y seleccionar columnas
    df = df[df[ANYO] >= ANYO_INICIO_HUERFANOS] \
        .drop(columns=ANYO)

    # Agrupar por CCAA
    df = df.groupby([CCAA, COD_CCAA]).sum().reset_index()

    # Calcular tasa
    df["Huérfanas X Mujeres asesinadas"] = (
        df[indicador_huerfanos_esp] 
        / df[indicador_feminicidios_esp].replace(0, float("nan"))
    )

    # Añadir geometría
    df = df.merge(geometrias_ccaa[[COD_CCAA, "geometry"]])

    # Seleccionar y reordenar columnas
    df_esp = df[[
        "geometry",
        CCAA,
        indicador_feminicidios_esp,
        indicador_huerfanos_esp,
        "Huérfanas X Mujeres asesinadas"
    ]]

    df_cat = df_esp.rename(columns={
        CCAA: CCAA_CAT,
        indicador_feminicidios_esp: indicador_feminicidios_cat,
        indicador_huerfanos_esp: indicador_huerfanos_cat,
        "Huérfanas X Mujeres asesinadas": "Orfes X dones assesinades"
    })

    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "v_6_4_2",
        "idioma": "esp",

        "espanya": "",
        "catalunya": "",
    },
)
def tasa_huerf_x_feminicidio_ccaa_anyo(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
) -> dg.Output:
    """
    Feminicidios, huérfanos y tasa, por año y CCAA.
    """
    # Cargar datos
    df = tsv_a_pandas_df(dataset_feminicidios_historico)

    anyo_max = df[ANYO].max()

    # Seleccionar y renombrar columnas
    df = df[[
        CCAA,
        ANYO,
        FEMINICIDIOS,
        HUERFANOS
    ]].rename(columns={
        FEMINICIDIOS: "mujeres_asesinadas",
        HUERFANOS: "huerfanos"
    })

    # Filtrar años
    df = df[df[ANYO] >= ANYO_INICIO_HUERFANOS]

    # Agrupar por CCAA y año
    df = df.groupby([CCAA, ANYO], as_index=False)[["mujeres_asesinadas", "huerfanos"]].sum()

    # Calcular tasa evitando divisiones por cero
    df["tasa"] = (
        df["huerfanos"] 
        / df["mujeres_asesinadas"].replace(0, float("nan"))
    )

    # Si hay 0 huérfanos, asumimos que hay 0 feminicidios, y ponemos una tasa de 0
    df.loc[df["huerfanos"] == 0, "tasa"] = 0

    # Pivotar: una fila por CCAA y una columna por año
    df = df.pivot(
        index=CCAA,
        columns=ANYO,
        values="tasa"
    ).reset_index()

    # Garantizar todas las columnas de años (2013-...)
    anyos = list(range(ANYO_INICIO_HUERFANOS, anyo_max))

    df = df.reindex(columns=[CCAA] + anyos)
    
    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_6_5",
        "idioma": "cat",

        "catalunya": "",
    },
)
def tasa_huerf_x_feminicidio_prov_cat(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
    geometrias_prov,
) -> dg.Output:
    """
    Feminicidios, huérfanos y tasa en Cat., por provincia.
    """
    # Determine max year directly from the CSV file via DuckDB
    anyo_max = duckdb.sql(
        f"""
        SELECT MAX(TRY_CAST("{ANYO}" AS INTEGER))
        FROM read_csv_auto($csv_path)
        """,
        params={"csv_path": str(dataset_feminicidios_historico)},
    ).fetchone()[0]

    intervalo = f"{ANYO_INICIO_HUERFANOS}-{anyo_max}"
    col_feminicidios = f"Dones assesinades {intervalo}"
    col_huerfanos = f"Orfes per violència masclista {intervalo}"
    col_tasa = "Orfes X dones assesinades"

    # Query CSV and provincial geometries directly in DuckDB, then materialize as DataFrame
    df_out = duckdb.sql(
        f"""
        WITH agg AS (
            SELECT
                CAST("{PROV}" AS VARCHAR) AS provincia,
                SUM(COALESCE(TRY_CAST("{FEMINICIDIOS}" AS DOUBLE), 0)) AS dones_assesinades,
                SUM(COALESCE(TRY_CAST("{HUERFANOS}" AS DOUBLE), 0)) AS orfes
            FROM read_csv_auto($csv_path)
            WHERE TRY_CAST("{ANYO}" AS INTEGER) >= {int(ANYO_INICIO_HUERFANOS)}
              AND CAST("{PROV}" AS VARCHAR) IN ('Barcelona', 'Girona', 'Lleida', 'Tarragona')
            GROUP BY 1
        ),
        geom AS (
            SELECT *
            FROM read_csv_auto($geom_path)
        )
        SELECT
            g.geometry,
            p.provincia,
            CASE
                WHEN COALESCE(a.dones_assesinades, 0) = 0 THEN NULL
                ELSE COALESCE(a.orfes, 0) / a.dones_assesinades
            END AS "{col_tasa}",
            CAST(COALESCE(a.dones_assesinades, 0) AS BIGINT) AS "{col_feminicidios}",
            CAST(COALESCE(a.orfes, 0) AS BIGINT) AS "{col_huerfanos}"
        FROM UNNEST($provincies_cat) AS p(provincia)
        LEFT JOIN geom AS g
            ON CAST(g.provincia AS VARCHAR) = p.provincia
        LEFT JOIN agg AS a
            ON a.provincia = p.provincia
        ORDER BY p.provincia
        """,
        params={
            "csv_path": str(dataset_feminicidios_historico),
            "geom_path": str(geometrias_prov),
            "provincies_cat": PROVINCIES_CAT,
        },
    ).df()

    return exportar_pandas_df(context, df_out)
    

# Lleida -------------------------------------------------------------------------------------------------------

ANYO_INICIO_LLEIDA = 2003

@dg.multi_asset(
    #group_name="feminicidios_lleida",
    outs={
        "esp": dg.AssetOut(
            key="feminicidios_lleida_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_1_2",
                "idioma": "esp",

                "lleida": "",
            },
        ),
        "cat": dg.AssetOut(
            key="feminicidios_lleida_cat",
            tags={
                "proyecto": "lleida",            
                "codigo": "v_1_2",
                "idioma": "cat",

                "lleida": "",
            },
        ),
    },
)
def feminicidios_lleida(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_historico,
) -> Generator[dg.Output, None, None]:
    """
    Feminicidios en Lleida vs Cat vs Esp por año.
    """
    grupos = [
        GRUPO_LLEIDA_PROV,
        GRUPO_CATALUNYA,
        GRUPO_ESPANYA,
    ]

    df = construir_tabla_por_territorios(
        df_historico=tsv_a_pandas_df(dataset_feminicidios_historico),
        grupos=grupos,
        columnas_valor=FEMINICIDIOS,
        anyo_inicio=ANYO_INICIO_LLEIDA
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })