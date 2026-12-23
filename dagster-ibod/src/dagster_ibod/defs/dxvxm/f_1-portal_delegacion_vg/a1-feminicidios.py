# f_1: Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género
# d_1 / h_1: Feminicidios y huérfanos menores en la pareja o expareja

DATASET_CKAN = "feminicidios-y-huerfanos-menores-en-la-pareja-o-expareja"
# https://data.opendatawomen.org/dataset/feminicidios-y-huerfanos-menores-en-la-pareja-o-expareja


# Dependencias _________________________________________________________________________________________________

import dagster as dg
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

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_1_1-feminicidios_raw.csv"

COLUMNAS_NECESARIAS = [CCAA, PROV, ANYO, DENUNCIA, FEMINICIDIOS, HUERFANOS]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]


@dg.asset
def f_1_d_1_1__feminicidios_clean__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de feminicidios.
    Si falla, hay un problema imprevisto con el nuevo dataset.
    """    
    # Proceso de carga y limpieza común para el portal
    df = leer_csv_pdvg(PATH_DATASET, SPECS_COLUMNAS_NECESARIAS, FECHAS_ACTUALIZACION)

    return exportar_pandas_df(context, df)


@dg.asset
def f_1_d_1_2__feminicidios_cruzado__esp(
    context: dg.AssetExecutionContext,
    f_1_d_1_1__feminicidios_clean__esp,
    f_5_d_7_2__ccaa_prov_pjud__esp
) -> dg.Output:
    """
    Normalización del dataset de feminicidios, cruzándolo con el del IGN.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_d_1_1__feminicidios_clean__esp)
    df_regional = tsv_a_pandas_df(f_5_d_7_2__ccaa_prov_pjud__esp)

    # Cruzar regiones
    df = cruzar_regiones(context, df, df_regional)

    # Sustituir NaNs por ceros ----------

    indicadores = [FEMINICIDIOS, HUERFANOS]

    df = rellenar_nans(
        df,
        df_territorial=tsv_a_pandas_df(f_5_d_7_2__ccaa_prov_pjud__esp),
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

    # Ordenar filas ----------
    df = df.sort_values(COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={"historico": ""},
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_1_1-esp, dxvxm-espanya-v_6_3_1-esp",
        # "dataset_ckan": DATASET_CKAN,
        # "nombre_ckan": "Feminicidios y huérfanos",
        # "descripcion_ckan": "Feminicidios y huérfanos por provincia, año y presencia de denuncia previa."
    }
)
def f_1_h_1__feminicidios_historico__esp(
    context: dg.AssetExecutionContext,
    f_1_d_1_2__feminicidios_cruzado__esp
) -> dg.Output:
    """
    Actualizar dataset histórico de feminicidios y huérfanos.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, f_1_d_1_2__feminicidios_cruzado__esp, FECHAS_ACTUALIZACION)

    # Ordenar filas
    df = df.sort_values(COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

# Feminicidios -------------------------------------------------------------------------------------------------

ANYO_INICIO_CAT = 2008
"""Año de inicio recurrente para las visualizaciones del proyecto de Cataluña."""

@dg.asset(tags={"catalunya": ""})
def v_1_1__feminicidios_anuales_catalunya__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Feminicidios anuales en Cataluña.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        grupos=GRUPO_CATALUNYA,
        columnas_valor=FEMINICIDIOS,
        anyo_inicio=ANYO_INICIO_CAT
    )

    # Renombrar columna
    df.rename(columns={
        GRUPO_CATALUNYA.nombre: f"{ANYO_INICIO_CAT}-{df[ANYO].max()}"
    }, inplace=True)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"espanya": ""})
def v_2_1_1__feminicidios_pie_chart__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Acumulado de feminicidios en España con vs sin denuncia previa.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)
    anyo_max = df[ANYO].max()

    # Seleccionar columnas
    df = df[[ANYO, DENUNCIA, FEMINICIDIOS]]

    # Filtrar filas
    df = df[df[ANYO] >= ANYO_INICIO_CAT].drop(columns=ANYO)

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


@dg.asset(tags={"catalunya": ""})
def v_2_1_1__feminicidios_pie_chart_catalunya__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Acumulado de feminicidios en Cataluña con vs sin denuncia previa.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)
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


@dg.asset(tags={"espanya": ""})
def v_2_1_2__feminicidios_denuncias_vs_total__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Feminicidios totales vs con denuncia prev. por año.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)

    # Seleccionar columnas
    df = df[[ANYO, DENUNCIA, FEMINICIDIOS]]

    # Filtrar filas
    df = df[df[ANYO] >= ANYO_INICIO_CAT]

    # Agrupar por año y denuncia
    df = df.groupby([ANYO, DENUNCIA]).sum().reset_index()

    # Por un lado, buscar los totales
    df_totales = df.drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Total víctimas"}).fillna(0).astype(int)

    # Por otro, buscar los casos con denuncia
    df_denuncia = df[df[DENUNCIA] == "Sí"] \
        .drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Había denuncia"}).fillna(0).astype(int)

    # Hacer el join con los años
    df = df_totales.merge(df_denuncia, on=ANYO, how="left")

    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_2_1_2__feminicidios_denuncias_vs_total_catalunya__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Feminicidios en Cataluña totales vs con denuncia prev. por año.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)

    # Seleccionar columnas
    df = df[[ANYO, CCAA, COD_CCAA, DENUNCIA, FEMINICIDIOS]]

    # Filtrar filas
    df = df[
        (df[ANYO] >= ANYO_INICIO_CAT) &
        (df[COD_CCAA].astype("Int64") == COD_CATALUNYA)
    ]

    # Agrupar por año y denuncia
    df = df.groupby([ANYO, DENUNCIA]).sum().reset_index().drop(columns=[CCAA, COD_CCAA])

    # Por un lado, buscar los totales
    df_totales = df.drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Total víctimes"}).fillna(0).astype(int)

    # Por otro, buscar los casos con denuncia
    df_denuncia = df[df[DENUNCIA] == "Sí"] \
        .drop(columns=DENUNCIA).groupby([ANYO]).sum().reset_index() \
        .rename(columns={FEMINICIDIOS: "Hi havia denúncia"}).fillna(0).astype(int)

    # Hacer el join con los años
    df = df_totales.merge(df_denuncia, on=ANYO, how="left")

    return exportar_pandas_df(context, df.rename(columns=TRADUCTOR_ESP_CAT))


@dg.asset(tags={"espanya": ""})
def v_1_4_1__victimas_vg_por_millon_mujeres__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_11_d_1_1__geometrias_ccaa__esp,
    f_4_h_2__poblacion_ine_historico__esp
) -> dg.Output:
    """
    Víctimas mortales por VdG por millón de mujeres.
    """
    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        df_poblacion=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        df_geometrias=tsv_a_pandas_df(f_11_d_1_1__geometrias_ccaa__esp),

        col_indicador=FEMINICIDIOS,

        modo_poblacion="mujeres",
        modo_territorio="CCAA",
        anyo_inicio=ANYO_INICIO_CAT,

        nombres_columnas={
            "esp": {
                "nombre_col_total": "Total de víctimas mortales ({rango})",
                "nombre_col_tasa": "Tasa por millón de mujeres ({rango})",
                "nombre_col_poblacion": "Número de mujeres ({anyo})",
            },
        },
    )["esp"]

    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_1_5_1__victimes_vg_per_100k_dones__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_11_d_1_2__geometrias_prov__esp,
    f_4_h_2__poblacion_ine_historico__esp,
) -> dg.Output:
    """
    Víctimes mortals per VdG per 100.000 dones per província a Catalunya.
    """
    # Cargar datos
    dataset_feminicidios = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)
    df_poblacion = tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp)
    df_geometrias = tsv_a_pandas_df(f_11_d_1_2__geometrias_prov__esp)

    # Filtrar provincias
    dataset_feminicidios = dataset_feminicidios[dataset_feminicidios[COD_CCAA] == COD_CATALUNYA]
    df_poblacion = df_poblacion[df_poblacion[COD_CCAA] == COD_CATALUNYA]
    df_geometrias = df_geometrias[df_geometrias[COD_PROV].isin(CODS_PROV_CATALUNYA)] # No tiene COD_CCAA

    col_tasa = "Taxa per 100.000 dones"

    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=dataset_feminicidios,
        df_poblacion=df_poblacion,
        df_geometrias=df_geometrias,

        col_indicador=FEMINICIDIOS,

        modo_poblacion="mujeres",
        modo_territorio="PROV",
        anyo_inicio=ANYO_INICIO_CAT,

        nombres_columnas={
            "cat": {
                "nombre_col_total": "Total de víctimas mortales ({rango})",
                "nombre_col_tasa": col_tasa,
                "nombre_col_poblacion": "Nombre de dones ({anyo})",
            },
        },
    )["cat"]

    # Pasar de tasa por millón a tasa por 100.000
    df[col_tasa] = df[col_tasa] / 10

    return exportar_pandas_df(context, df)


ANYO_INICIO_V_1_1_TENERIFE = 2010

@dg.asset(tags={"tenerife": ""})
def v_1_1__evolucion_feminicidios_tenerife__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Evolución anual de feminicidios en Las Palmas, Santa Cruz de Tenerife, Canarias y España.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        grupos=GRUPOS_TENERIFE_PROVINCIAS,
        columnas_valor=FEMINICIDIOS,
        anyo_inicio=ANYO_INICIO_V_1_1_TENERIFE
    )

    return exportar_pandas_df(context, df)


# Huérfanos ----------------------------------------------------------------------------------------------------

ANYO_INICIO_HUERFANOS = 2013
"""Año de inicio recurrente para el indicador de huérfanos."""

@dg.asset(tags={"espanya": ""})
def v_6_3_2__huerfanos_x_ccaa_x_anyo__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Huérfanos por CCAA y año.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=True),
        columnas_valor=HUERFANOS,
        anyo_inicio=ANYO_INICIO_HUERFANOS
    )

    df["Media España"] = df.drop(columns=[ANYO]).mean(axis=1)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_6_3__huerfanos_line_chart__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp
) -> dg.Output:
    """
    Huérfanos por año en Cat, Esp y media Esp.
    """
    grupos = [
        *grupos_ccaa(incluir_ceuta_y_melilla=True),
        GRUPO_ESPANYA,
    ]

    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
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
            key="v_6_5_1__tasa_huerfanos_denuncia_vs_total__esp",
            tags={"espanya": ""},
            metadata={"Nota": "Usar geometrías CCAA en Regions geometry"},
        ),
        "cat": dg.AssetOut(
            key="v_6_6_1__tasa_huerfanos_denuncia_vs_total__cat",
            tags={"catalunya": ""},
            metadata={"Nota": "Usar geometrías CCAA en Regions geometry"},
        ),
    },
)
def tasa_huerfanos_denuncia_vs_total(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    % menores huérfanos con denuncia previa por CCAA (ES y CA).
    """
    # Cargar df principal
    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)

    # Nombres de columnas
    intervalo = f"{ANYO_INICIO_HUERFANOS}-{df[ANYO].max()}"

    col_total_esp = f"Total menores huérfanos ({intervalo})"
    col_denuncia_esp = f"Menores huerfános con denuncia previa ({intervalo})"
    col_pct_esp = "% menores huérfanos con denuncia previa"

    col_total_cat = f"Total menors orfes ({intervalo})"
    col_denuncia_cat = f"Menors orfes amb denúncia prèvia ({intervalo})"
    col_pct_cat = "% menors orfes amb denúncia prèvia"
    
    # Agregar por CCAA: total de huérfanos y huérfanos con denuncia previa
    df = (
        df.assign(_huerf_denuncia=df[HUERFANOS].where(df[DENUNCIA] == "Sí", 0))
        .groupby([CCAA, ANYO], as_index=False)
        .agg(
            **{
                col_total_esp: (HUERFANOS, "sum"),
                col_denuncia_esp: ("_huerf_denuncia", "sum"),
            }
        )
    )

    df = tasa_categorica(
        df=df,
        columna_principal=CCAA,
        columnas_valor=(col_total_esp, col_denuncia_esp),
        anyo_inicio=ANYO_INICIO_HUERFANOS,
        funcion_serie=lambda df: formato_porcentaje_series(df[col_denuncia_esp], df[col_total_esp]),
    )

    # Renombrar / traducir

    df = df[[CCAA, col_total_esp, col_denuncia_esp, CALCULO]].rename(columns={
        CALCULO: col_pct_esp
    })

    df_cat = df.rename(columns={
        **TRADUCTOR_ESP_CAT,
        col_total_esp: col_total_cat,
        col_denuncia_esp: col_denuncia_cat,
        col_pct_esp: col_pct_cat,
    })

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df_cat,
    })


@dg.asset(
    tags={
        "espanya": "",
        "catalunya": "",
    },
    metadata={
        "visualizaciones": "dxvxm-espanya-v_6_5_2-esp, dxvxm-catalunya-v_6_6_2-cat",
    }
)
def v_6_5_2__v_6_6_2__tasa_huerfanos_denuncia_por_anyo_ccaa__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
) -> dg.Output:
    """
    % menores huérfanos con denuncia previa por año y CCAA.
    """
    def funcion_tasa_denuncia_previa(df: pd.DataFrame) -> pd.Series:
        """Devuelve el porcentaje anual de casos con denuncia previa sobre el total."""
        anyo = df.index.get_level_values(ANYO)
        es_denuncia = df.index.get_level_values(DENUNCIA) == "Sí"

        valores = df[HUERFANOS].fillna(0)
        total = valores.groupby(anyo).sum()
        con_denuncia = valores.where(es_denuncia, 0).groupby(anyo).sum()

        pct = con_denuncia.div(total.replace(0, float("nan"))).mul(100)
        return pct.round(2)

    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=True),
        columnas_valor=HUERFANOS,
        columnas_categorias=DENUNCIA,
        funcion_serie_anual=funcion_tasa_denuncia_previa,
        anyo_inicio=ANYO_INICIO_HUERFANOS
    )

    # Trasponer
    df = (
        df.set_index(df.columns[0])     # 1. La 1.ª columna pasa a índice
        .T                              # 2. Se traspone
        .reset_index(names="campo")     # 3. Los antiguos nombres vuelven como 1.ª columna
    )

    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_6_7__tasa_huerf_x_denuncia_previa_total_prov__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_11_d_1_2__geometrias_prov__esp,
) -> dg.Output:
    """
    % huérfanos con denuncia previa vs total en Cat., por provincia.
    """
    col_total = "Menors orfes"
    col_denuncia = "Menors orfes amb denúncia prèvia"
    col_pct = "% menors orfes amb denúncia prèvia"

    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)
    geometrias_prov = tsv_a_pandas_df(f_11_d_1_2__geometrias_prov__esp)

    # Filtrar provincias
    df = df[df[PROV].isin(PROVINCIES_CAT)]
    geom_cat = geometrias_prov[geometrias_prov[PROV].isin(PROVINCIES_CAT)]

    # Agregar por provincia: total de huérfanos y huérfanos con denuncia previa
    df = (
        df.assign(_huerf_denuncia=df[HUERFANOS].where(df[DENUNCIA] == "Sí", 0))
        .groupby([PROV, COD_PROV, ANYO], as_index=False)
        .agg(
            **{
                col_total: (HUERFANOS, "sum"),
                col_denuncia: ("_huerf_denuncia", "sum"),
            }
        )
    )

    df = tasa_categorica(
        df=df,
        columna_principal=PROV,
        columnas_valor=(col_total, col_denuncia),
        anyo_inicio=ANYO_INICIO_HUERFANOS,
        df_geometrias=geom_cat,
        funcion_serie=lambda df: formato_porcentaje_series(df[col_denuncia], df[col_total]),
    )

    # Renombrar / traducir
    df = df[[GEOMETRY, PROV, CALCULO, col_total, col_denuncia]].rename(columns={
        **TRADUCTOR_ESP_CAT,
        CALCULO: col_pct
    })

    return exportar_pandas_df(context, df)


ANYO_INICIO_V_1_2_TENERIFE = 2015

@dg.asset(tags={"tenerife": ""})
def v_1_2__tasa_feminicidios_millon_mujeres_prov__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_4_h_2__poblacion_ine_historico__esp,
    f_11_d_1_2__geometrias_prov__esp
) -> dg.Output:
    """
    Tasa de feminicidios por millón de mujeres por PROV.
    """
    # Construir visualización de tasa territorial
    df = construir_acumulado_tasa_territorial(
        context=context,

        df_indicador=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        df_poblacion=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        df_geometrias=tsv_a_pandas_df(f_11_d_1_2__geometrias_prov__esp),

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
            key="v_6_6_1__huerfanas_por_millon_mujeres_ccaa__esp",
            tags={"espanya": ""},
        ),
        "cat": dg.AssetOut(
            key="v_6_8_1__huerfanas_por_millon_mujeres_ccaa__cat",
            tags={"catalunya": ""},
        ),
    }
)
def huerfanas_por_millon_mujeres_ccaa(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_11_d_1_1__geometrias_ccaa__esp,
    f_4_h_2__poblacion_ine_historico__esp,
) -> Generator[dg.Output, None, None]:
    dfs = construir_acumulado_tasa_territorial(
        context=context,
        df_indicador=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        df_poblacion=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        df_geometrias=tsv_a_pandas_df(f_11_d_1_1__geometrias_ccaa__esp),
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
            key="v_6_7_1__huerfanas_por_millon_menores_ccaa__esp",
            tags={"espanya": ""},
        ),
        "cat": dg.AssetOut(
            key="v_6_10_1__huerfanas_por_millon_menores_ccaa__cat",
            tags={"catalunya": ""},
        ),
    }
)
def huerfanas_por_millon_menores_ccaa(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_11_d_1_1__geometrias_ccaa__esp,
    f_4_h_2__poblacion_ine_historico__esp,
) -> Generator[dg.Output, None, None]:
    dfs = construir_acumulado_tasa_territorial(
        context=context,
        df_indicador=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        df_poblacion=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        df_geometrias=tsv_a_pandas_df(f_11_d_1_1__geometrias_ccaa__esp),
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
    pob_anual = filtrar_poblacion_territorios(
        df_pob,
        modo_poblacion=modo,
        col_territorio=CCAA,
        col_codigo=COD_CCAA,
        anyos=anyos
    ).drop(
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
        "espanya": "",
        "catalunya": "",
    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_6_6_2-esp, dxvxm-catalunya-v_6_8_2-cat",
    }
)
def v_6_6_2_v_6_8_2__evolucion_huerfanas_millon_mujeres_ccaa__esp(   # __esp ?
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_4_h_2__poblacion_ine_historico__esp,
) -> dg.Output:
    df = _construir_tasa_anual_ccaa(
        context=context,
        df_fem=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        df_pob=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        modo="mujeres",
        col_territorio=CCAA,
    )
    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "espanya": "",
        "catalunya": "",
    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_6_7_2-esp, dxvxm-catalunya-v_6_10_2-cat",
    }
)
def v_6_7_2_v_6_10_2__evolucion_huerfanas_millon_menores_ccaa__esp(   # __esp ?
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_4_h_2__poblacion_ine_historico__esp,
) -> dg.Output:
    df = _construir_tasa_anual_ccaa(
        context=context,
        df_fem=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        df_pob=tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp),
        modo="menores",
        col_territorio=CCAA,
    )
    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_6_11__orfes_per_milio_menors_provincies__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_4_h_2__poblacion_ine_historico__esp,
    f_11_d_1_2__geometrias_prov__esp,
) -> dg.Output:
    """
    Taxa acumulada de menors orfes per milió de menors per província a Catalunya.
    """
    df_fem = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)
    df_pob = tsv_a_pandas_df(f_4_h_2__poblacion_ine_historico__esp)
    df_geom = tsv_a_pandas_df(f_11_d_1_2__geometrias_prov__esp)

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
    outs={
        "esp": dg.AssetOut(
            key="v_6_4_1__tasa_huerf_x_feminicidio_ccaa__esp",
            tags={"espanya": ""},
        ),
        "cat": dg.AssetOut(
            key="v_6_4_1__tasa_huerf_x_feminicidio_ccaa__cat",
            tags={"catalunya": ""},
        ),
    },
)
def v_6_4_1__tasa_huerf_x_feminicidio_ccaa(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_11_d_1_1__geometrias_ccaa__esp
) -> Generator[dg.Output, None, None]:
    """
    Feminicidios y huéfanos acumulados y tasa, por CCAA.
    """
    # # Cargar datos
    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)
    geometrias_ccaa = tsv_a_pandas_df(f_11_d_1_1__geometrias_ccaa__esp)

    intervalo = f"{ANYO_INICIO_HUERFANOS}-{df[ANYO].max()}"

    df = tasa_categorica(
        df=df,
        columna_principal=CCAA,
        columnas_valor=[FEMINICIDIOS, HUERFANOS],
        anyo_inicio=ANYO_INICIO_HUERFANOS,
        df_geometrias=geometrias_ccaa,
        funcion_serie=lambda df: df[HUERFANOS] / df[FEMINICIDIOS].replace(0, float("nan")),
    )

    df = df[[GEOMETRY, CCAA, FEMINICIDIOS, HUERFANOS, CALCULO]]

    # Renombrar / traducir

    df_esp = df.rename(
        columns={
            FEMINICIDIOS: f"Mujeres asesinadas {intervalo}",
            HUERFANOS: f"Huérfanas por violencia machista {intervalo}",
            CALCULO: "Huérfanas X Mujeres asesinadas",
        }
    )

    df_cat = df.rename(
        columns={
            CCAA: CCAA_CAT,
            FEMINICIDIOS: f"Dones assesinades {intervalo}",
            HUERFANOS: f"Orfes per violència masclista {intervalo}",
            CALCULO: "Orfes X dones assesinades",
        }
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df_esp,
        "cat": df_cat,
    })


@dg.asset(
    tags={
        "espanya": "",
        "catalunya": "",
    },
)
def v_6_4_2__tasa_huerf_x_feminicidio_ccaa_anyo__esp(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
) -> dg.Output:
    """
    Feminicidios, huérfanos y tasa, por año y CCAA.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        grupos=grupos_ccaa(incluir_ceuta_y_melilla=True),
        columnas_valor=(FEMINICIDIOS, HUERFANOS),
        funcion_serie_anual=lambda df: df[HUERFANOS] / df[FEMINICIDIOS].replace(0, float("nan")),
        anyo_inicio=ANYO_INICIO_HUERFANOS
    )

    # Cuando cualquier indicador es 0, usamos tasa de 0
    df.fillna(0, inplace=True)

    # Trasponer
    df = (
        df.set_index(df.columns[0])     # 1. La 1.ª columna pasa a índice
        .T                              # 2. Se traspone
        .reset_index(names="campo")     # 3. Los antiguos nombres vuelven como 1.ª columna
    )

    return exportar_pandas_df(context, df)


@dg.asset(tags={"catalunya": ""})
def v_6_5__tasa_huerf_x_feminicidio_prov__cat(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
    f_11_d_1_2__geometrias_prov__esp,
) -> dg.Output:
    """
    Feminicidios, huérfanos y tasa en Cat., por provincia.
    """
    # Cargar datos
    df = tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp)
    geometrias_prov = tsv_a_pandas_df(f_11_d_1_2__geometrias_prov__esp)

    intervalo = f"{ANYO_INICIO_HUERFANOS}-{df[ANYO].max()}"

    # Filtrar por provincias
    df = df[df[PROV].isin(PROVINCIES_CAT)]

    df = tasa_categorica(
        df=df,
        columna_principal=PROV,
        columnas_valor=[FEMINICIDIOS, HUERFANOS],
        anyo_inicio=ANYO_INICIO_HUERFANOS,
        df_geometrias=geometrias_prov,
        funcion_serie=lambda g: g[HUERFANOS] / g[FEMINICIDIOS].replace(0, float("nan")),
    )

    # Renombrar / traducir
    df = df[[GEOMETRY, PROV, CALCULO, FEMINICIDIOS, HUERFANOS]].rename(
        columns={
            PROV: PROV_CAT,
            CALCULO: "Orfes X dones assesinades",
            FEMINICIDIOS: f"Dones assesinades {intervalo}",
            HUERFANOS: f"Orfes per violència masclista {intervalo}",
        }
    )

    return exportar_pandas_df(context, df)
    

# Lleida -------------------------------------------------------------------------------------------------------

ANYO_INICIO_LLEIDA = 2003

@dg.multi_asset(
    outs={
        "esp": dg.AssetOut(
            key="v_1_2__feminicidios_lleida__esp",
            tags={"lleida": ""},
        ),
        "cat": dg.AssetOut(
            key="v_1_2__feminicidios_lleida__cat",
            tags={"lleida": ""},
        ),
    },
)
def v_1_2__feminicidios_lleida(
    context: dg.AssetExecutionContext,
    f_1_h_1__feminicidios_historico__esp,
) -> Generator[dg.Output, None, None]:
    """
    Feminicidios en Lleida vs Cat vs Esp por año.
    """
    df = series_anuales_territoriales(
        df=tsv_a_pandas_df(f_1_h_1__feminicidios_historico__esp),
        grupos=GRUPOS_PROYECTO_LLEIDA,
        columnas_valor=FEMINICIDIOS,
        anyo_inicio=ANYO_INICIO_LLEIDA
    )

    yield from exportar_varios_pandas_df(context, {
        "esp": df,
        "cat": df.rename(columns=TRADUCTOR_ESP_CAT),
    })