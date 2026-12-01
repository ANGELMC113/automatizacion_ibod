# Dataset fuente: Feminicidios y huérfanos menores en la pareja o expareja

DATASET_CKAN = "feminicidios-y-huerfanos-menores-en-la-pareja-o-expareja"
# https://data.opendatawomen.org/dataset/feminicidios-y-huerfanos-menores-en-la-pareja-o-expareja


# Dependencias _________________________________________________________________________________________________

import dagster as dg
import pandas as pd

from typing import Generator

from ....config import *
from ....utils import *


# Descarga manual ______________________________________________________________________________________________

PATH_DATASET_1 = PATH_DATA_DXVXD_INPUT / "f_1_1-feminicidios_raw.csv"

dataset_feminicidios_raw = dg.AssetSpec(
    "dataset_feminicidios_raw",
    description=PATH_DATASET_1.stem
)
# Esto es un dataset externo. Dagster no lo puede materializar.
    # Es nuestra responsabilidad actualizarlo
    # y luego actualizar el dataset que depende de este
    # (ya que Dagster no detecta cambios que hagamos en el archivo).


# Transformaciones _____________________________________________________________________________________________

# Limpieza -----------------------------------------------------------------------------------------------------

@dg.asset(
    deps=[dataset_feminicidios_raw],
    tags={
        "proyecto": "espanya",
        "codigo": "f_1_1_d_1",
        "idioma": "esp",
    },
    metadata={
        "exportar_csv": False
    }
)
def dataset_feminicidios_clean(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza del dataset de feminicidios.
    Si falla, hay un problema con el nuevo dataset.
    """
    # Cargar datos
    df = pd.read_csv(PATH_DATASET_1)

    # Comprobar presencia de columnas necesarias
    columnas_necesarias = [
        "Comunidad autónoma (As)",
        "Provincia (As)",
        "Año",
        "Denuncia -2-",
        "Feminicidios pareja o expareja",
        "Huérfanas y huérfanos menores de edad -1-",
    ]
    comprobar_esquema(df, columnas=columnas_necesarias)

    # Coger solo columnas necesarias
    df = df[columnas_necesarias]

    # Cambiar el nombre de las columnas estándar
    df = df.rename(columns={
        "Comunidad autónoma (As)": CCAA,
        "Provincia (As)": PROV,
        "Año": ANYO
    })

    # Comprobar que todos los números son enteros
    columnas_numericas = df.select_dtypes(include='number').columns
    assert (df[columnas_numericas] % 1 == 0).all().all(), (
        "Error de formato. Un valor que debía ser un entero no se ha podido convertir a entero. "
        "Todos los valores numéricos de este dataset deben ser enteros."
    )

    # Pasar los valores de las columnas numéricas a enteros
    columnas_numericas = df.select_dtypes(include='number').columns
    df[columnas_numericas] = df[columnas_numericas].astype(int)

    # Limitar el año al año objetivo
    df = df[df[ANYO] <= int(ANYO_OBJETIVO)]

    return exportar(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_1_1_d_2",
        "idioma": "esp",
    },
    metadata={ # Hay que especificar las visualizaciones si son mas de una
        "visualizaciones": "dxvxm-espanya-v_1_1-esp, dxvxm-espanya-v_6_3_1-esp",
        # "dataset_ckan": DATASET_CKAN,
        # "nombre_ckan": "Feminicidios y huérfanos",
        # "descripcion_ckan": "Feminicidios y huérfanos por provincia, año y presencia de denuncia previa."
    }
)
def dataset_feminicidios(
    context: dg.AssetExecutionContext,
    dataset_feminicidios_clean,
    ccaa_prov_muni
) -> dg.Output:
    """
    Normalización del dataset de feminicidios, cruzándolo con el del IGN.
    """
    def buscar_correspondencia(valor, valores_ign):
        """El mapeo es sencillo:
        el dataset del IGN "contiene" los valores del dataset del PDVG antes de la barra."""

        if pd.isna(valor):
            return None

        # Tomar únicamente la parte anterior a la barra
        valor_base = valor.split("/")[0].strip()

        coincidencias = [v for v in valores_ign if valor_base in v]

        if len(coincidencias) == 0:
            raise ValueError(f"No se ha encontrado mapeo para '{valor}': {coincidencias}")

        if len(coincidencias) > 1:
            raise ValueError(f"Correspondencia ambigua para '{valor}': {coincidencias}")

        return coincidencias[0]

    # 1. Crear mapas
    map_ccaa = {
        valor: buscar_correspondencia(
            valor,
            ccaa_prov_muni[CCAA].dropna().unique()
        )
        for valor in dataset_feminicidios_clean[CCAA].dropna().unique()
    }
    map_prov = {
        valor: buscar_correspondencia(
            valor,
            ccaa_prov_muni[PROV].dropna().unique()
        )
        for valor in dataset_feminicidios_clean[PROV].dropna().unique()
    }

    # 2. Sustituir por los nombres COMPLETOS del IGN
    dataset_feminicidios_clean[CCAA] = dataset_feminicidios_clean[CCAA].map(map_ccaa)
    dataset_feminicidios_clean[PROV] = dataset_feminicidios_clean[PROV].map(map_prov)

    # 3. Recuperar códigos de forma independiente
    ref_ccaa = ccaa_prov_muni[[CCAA, COD_CCAA]].drop_duplicates()
    ref_prov = ccaa_prov_muni[[PROV, COD_PROV]].drop_duplicates()

    df_standard = dataset_feminicidios_clean.merge(
        ref_ccaa,
        on=CCAA,
        how="left",
        validate="many_to_one"
    ).merge(
        ref_prov,
        on=PROV,
        how="left",
        validate="many_to_one"
    )

    return exportar(context, df_standard)


# Feminicidios -------------------------------------------------------------------------------------------------

ANYO_INICIO_CAT = 2008
"""Año de inicio recurrente para las visualizaciones del proyecto de Cataluña."""

@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_1_1",
        "idioma": "cat",
    },
)
def dataset_feminicidios_anuales_cat(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
    """
    Feminicidios en Cat por año.
    """
    # Filtrar filas
    df = dataset_feminicidios[dataset_feminicidios[ANYO] >= ANYO_INICIO_CAT]

    # Seleccionar columnas
    df = df[[ANYO, CCAA, "Feminicidios pareja o expareja"]]

    # Filtrar filas
    df = df[df[CCAA] == "Cataluña/Catalunya"]

    # Agrupar por CCAA
    df = df.groupby([ANYO, CCAA]).sum().reset_index().drop(columns=[CCAA])

    # Renombrar columna
    df.rename(columns={
        "Feminicidios pareja o expareja": f"2008-{ANYO_OBJETIVO}"
    }, inplace=True)

    return exportar(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_2_1_1",
        "idioma": "esp",
    },
)
def dataset_feminicidios_pie_chart(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
    """
    Acumulado de feminicidios con vs sin denuncia previa.
    """
    # Seleccionar columnas
    df = dataset_feminicidios[[ANYO, "Denuncia -2-", "Feminicidios pareja o expareja"]]

    # Filtrar filas
    df = df[df[ANYO] >= ANYO_INICIO_CAT]

    # Seleccionar columnas
    df = df[["Denuncia -2-", "Feminicidios pareja o expareja"]]

    # Agrupar por denuncia
    df = df.groupby("Denuncia -2-").sum().reset_index()

    # Renombrar columna
    df.rename(columns={
        "Feminicidios pareja o expareja": f"2008-{ANYO_OBJETIVO}"
    }, inplace=True)

    # Renombrar "filas"
    df["Denuncia -2-"] = df["Denuncia -2-"].replace({
        "No": "No había denuncia",
        "Sí": "Había denuncia"
    })

    return exportar(context, df)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_2_1_1",
        "idioma": "cat",
    },
)
def dataset_feminicidios_pie_chart_cat(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
    """
    Acumulado de feminicidios con vs sin denuncia previa (CAT).
    """
    # Seleccionar columnas
    df = dataset_feminicidios[[ANYO, CCAA, "Denuncia -2-", "Feminicidios pareja o expareja"]]
    
    # Filtrar filas
    df = df[
        (df[ANYO] >= ANYO_INICIO_CAT) &
        (df[CCAA] == "Cataluña/Catalunya")
    ]

    # Seleccionar columnas
    df = df[["Denuncia -2-", "Feminicidios pareja o expareja"]]

    # Agrupar por denuncia
    df = df.groupby("Denuncia -2-").sum().reset_index()

    # Renombrar columna
    df.rename(columns={
        "Feminicidios pareja o expareja": f"2008-{ANYO_OBJETIVO}"
    }, inplace=True)

    # Renombrar "filas"
    df["Denuncia -2-"] = df["Denuncia -2-"].replace({
        "No": "No hi havia denúncia",
        "Sí": "Hi havia denúncia"
    })

    return exportar(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_2_1_2",
        "idioma": "esp",
    },
)
def dataset_feminicidios_denuncias_vs_total(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
    """
    Feminicidios totales vs con denuncia prev. por año.
    """
    # Seleccionar columnas
    df_select = dataset_feminicidios[[ANYO, "Denuncia -2-", "Feminicidios pareja o expareja"]]

    # Filtrar filas
    df_combo = df_select[df_select[ANYO] >= ANYO_INICIO_CAT]

    # Agrupar por año y denuncia
    df_combo = df_combo.groupby([ANYO, "Denuncia -2-"]).sum().reset_index()

    # Por un lado, buscar los totales
    df_totales = df_combo.drop(columns="Denuncia -2-").groupby([ANYO]).sum().reset_index() \
        .rename(columns={"Feminicidios pareja o expareja": "Total víctimas"}).fillna(0).astype(int)

    # Por otro, buscar los casos con denuncia
    df_denuncia = df_combo[df_combo["Denuncia -2-"] == "Sí"] \
        .drop(columns="Denuncia -2-").groupby([ANYO]).sum().reset_index() \
        .rename(columns={"Feminicidios pareja o expareja": "Había denuncia"}).fillna(0).astype(int)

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

    return exportar(context, df_combo)


@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_2_1_2",
        "idioma": "cat",
    },
)
def dataset_feminicidios_denuncias_vs_total_cat(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
    """
    Feminicidios totales vs con denuncia prev. por año (CAT).
    """
    # Seleccionar columnas
    df_select = dataset_feminicidios[[ANYO, CCAA, "Denuncia -2-", "Feminicidios pareja o expareja"]]

    # Filtrar filas
    df_cat = df_select[
        (df_select[ANYO] >= ANYO_INICIO_CAT) &
        (df_select[CCAA] == "Cataluña/Catalunya")
    ]

    # Agrupar por año y denuncia
    df_combo = df_cat.groupby([ANYO, "Denuncia -2-"]).sum().reset_index().drop(columns=[CCAA])

    # Por un lado, buscar los totales
    df_totales = df_combo.drop(columns="Denuncia -2-").groupby([ANYO]).sum().reset_index() \
        .rename(columns={"Feminicidios pareja o expareja": "Total víctimes"}).fillna(0).astype(int)

    # Por otro, buscar los casos con denuncia
    df_denuncia = df_combo[df_combo["Denuncia -2-"] == "Sí"] \
        .drop(columns="Denuncia -2-").groupby([ANYO]).sum().reset_index() \
        .rename(columns={"Feminicidios pareja o expareja": "Hi havia denúncia"}).fillna(0).astype(int)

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

    return exportar(context, df_combo)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_1_4_1",
        "idioma": "esp",
    },
)
def dataset_victimas_vg_por_millon_mujeres(
    context: dg.AssetExecutionContext,
    dataset_feminicidios,
    geometrias_ccaa,
    poblacion_provincias_ine
) -> dg.Output:
    """
    Víctimas mortales por VdG por millón de mujeres.
    """
    # Seleccionar columnas

    # Filtrar población ------------------------------

    ultimo_anyo = poblacion_provincias_ine[ANYO].max()
    nombre_columna_mujeres = f"Mujeres en {ultimo_anyo}"

    # Seleccionar y renombrar columnas
    df_poblacion = poblacion_provincias_ine[[ANYO, "Valor", "Edades", "Sexo", CCAA, COD_CCAA]] \
        .rename(columns={"Valor": nombre_columna_mujeres})
    del poblacion_provincias_ine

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
    df = dataset_feminicidios[[ANYO, CCAA, COD_CCAA, "Feminicidios pareja o expareja"]]

    # Filtrar filas
    df = df[
        df[ANYO] >= 2008
    ].drop(columns=ANYO)

    # Agrupar por año y CCAA
    df = df.groupby([CCAA, COD_CCAA]).sum().reset_index()

    context.log.warning(f"{df.dtypes}, {geometrias_ccaa.dtypes}")
    
    # Juntar información ------------------------------

    df = df.merge(df_poblacion).merge(geometrias_ccaa) \
        .drop(columns=[COD_CCAA, "nationalcode"]) \
        .rename(columns={"Feminicidios pareja o expareja": "Total de víctimas mortales"})

    df = df.copy()
    df["Tasa por millón de mujeres"] = df["Total de víctimas mortales"] / df[nombre_columna_mujeres] * 1e6
    df = df[[
        "geometry",
        CCAA,
        "Total de víctimas mortales",
        "Tasa por millón de mujeres",
        nombre_columna_mujeres
    ]]

    return exportar(context, df)


# Huérfanos ----------------------------------------------------------------------------------------------------

ANYO_INICIO_HUERFANOS = 2013
"""Año de inicio recurrente para el indicador de huérfanos."""

@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_6_3_2",
        "idioma": "esp",
    },
)
def dataset_huerfanos_line_chart(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
    """
    Huérfanos por CCAA y año.
    """
    # Seleccionar columnas
    df_huerfanos_anyo_ccaa = dataset_feminicidios[[ANYO, CCAA, "Huérfanas y huérfanos menores de edad -1-"]]

    # Filtrar filas
    df_huerfanos_anyo_ccaa = df_huerfanos_anyo_ccaa[df_huerfanos_anyo_ccaa[ANYO] >= ANYO_INICIO_HUERFANOS]

    # Agrupar por año y CCAA
    df_huerfanos_anyo_ccaa = df_huerfanos_anyo_ccaa.groupby([ANYO, CCAA]).sum().reset_index()

    # Pivotar  año, CCAA y el indicador
    df_huerfanos_anyo_ccaa_wide = df_huerfanos_anyo_ccaa.pivot(
        index=ANYO,
        columns=CCAA,
        values="Huérfanas y huérfanos menores de edad -1-"
    ).reset_index().rename_axis(None, axis=1).fillna(0)

    # Pasar todas las columnas a enteros
    df_huerfanos_anyo_ccaa_wide = df_huerfanos_anyo_ccaa_wide.astype({
        col: int
        for col in df_huerfanos_anyo_ccaa_wide.columns
    })

    # Añadir la media de todas las columnas excepto año
    df_huerfanos_anyo_ccaa_wide["Media España"] = df_huerfanos_anyo_ccaa_wide.drop(columns=[ANYO]).mean(axis=1)

    return exportar(context, df_huerfanos_anyo_ccaa_wide)


# Ambos indicadores --------------------------------------------------------------------------------------------

# @dg.asset(
#     tags={
#         "proyecto": "espanya",
#         "codigo": "f_1_d_2",
#         "idioma": "esp",
#     },
# )
# def ...(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
#     """
#     Huérfanos por CCAA y año.
#     """

#     return exportar(context, df)


# @dg.asset(
#     tags={
#         "proyecto": "espanya",
#         "codigo": "v_6_4_2",
#         "idioma": "esp",
#     },
# )
# def ...(context: dg.AssetExecutionContext, dataset_feminicidios) -> dg.Output:
#     """
#     
#     """

#     return exportar(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "v_6_4_1",
        "idioma": "esp",
    },
)
def tasa_huerf_x_feminicidio_ccaa(
    context: dg.AssetExecutionContext,
    dataset_feminicidios,
    geometrias_ccaa
) -> dg.Output:
    """
    Feminicidios y huéfanos acumulados y tasa, por CCAA.
    """
    # Seleccionar y renombrar columnas
    df = dataset_feminicidios[[
        CCAA, COD_CCAA, ANYO, 
        "Feminicidios pareja o expareja", "Huérfanas y huérfanos menores de edad -1-"
    ]].rename(columns={
        "Feminicidios pareja o expareja": "Mujeres asesinadas (2013-2025)",
        "Huérfanas y huérfanos menores de edad -1-": "Huérfanas por violencia machista (2013-2025)"
    })
    del dataset_feminicidios

    # Filtrar filas y seleccionar columnas
    df = df[df[ANYO] >= ANYO_INICIO_HUERFANOS] \
        .drop(columns=ANYO)

    # Agrupar por CCAA
    df = df.groupby([CCAA, COD_CCAA]).sum().reset_index()

    # Calcular tasa
    df["Huérfanas X Mujeres asesinadas"] = (
        df["Huérfanas por violencia machista (2013-2025)"] / df["Mujeres asesinadas (2013-2025)"]
    )

    # Añadir geometría
    df = df.merge(geometrias_ccaa[[COD_CCAA, "geometry"]])

    # Seleccionar y reordenar columnas
    df = df[[
        "geometry",
        CCAA,
        "Mujeres asesinadas (2013-2025)",
        "Huérfanas por violencia machista (2013-2025)",
        "Huérfanas X Mujeres asesinadas"
    ]]

    return exportar(context, df)


# Lleida -------------------------------------------------------------------------------------------------------

@dg.multi_asset(
    #group_name="feminicidios_lleida",
    outs={
        "esp": dg.AssetOut(
            key="feminicidios_lleida_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_1_2",
                "idioma": "esp",
            },
        ),
        "cat": dg.AssetOut(
            key="feminicidios_lleida_cat",
            tags={
                "proyecto": "lleida",            
                "codigo": "v_1_2",
                "idioma": "cat",
            },
        ),
    },
)
def feminicidios_lleida_vs_cat_es(
    context: dg.AssetExecutionContext,
    dataset_feminicidios,
) -> Generator[dg.Output, None, None]:
    """
    Feminicidios en Lleida vs Cat vs Esp por año.
    """
    indicador = "Feminicidios pareja o expareja"

    # Seleccionar columnas
    df = dataset_feminicidios[[CCAA, PROV, ANYO, indicador]]

    # 3 selecciones + filtros + agrupaciones:

        # 1. Agrupar por año para tener el total de España
    df_es = df[[ANYO, indicador]] \
        .groupby(ANYO).sum().reset_index() \
        .rename(columns={indicador: "España"})

        # 2. Filtrar CCAA y agrupar por año para tener el total de la CCAA
    df_cat = df[[ANYO, CCAA, indicador]] \
        [df[CCAA] == "Cataluña/Catalunya"].drop(columns=[CCAA]) \
        .groupby(ANYO).sum().reset_index() \
        .rename(columns={indicador: "Cataluña/Catalunya"})

        # 3. Filtrar por provincia y agrupar por año para tener el total de la provincia
    df_lleida = df[[ANYO, PROV, indicador]] \
        [df[PROV] == "Lleida"].drop(columns=[PROV]) \
        .groupby(ANYO).sum().reset_index() \
        .rename(columns={indicador: "Provincia de Lleida"})

    # Juntar los tres datasets a partir del año, llenando los NaNs con ceros
    df_final = (
        df_lleida
        .merge(df_cat, on=ANYO, how="outer")
        .merge(df_es, on=ANYO, how="outer")
        .fillna(0)
    )

    # Pasar todas las columnas a enteros
    df_final = df_final.astype({
        col: int
        for col in df_final.columns
    })

    # Ordenar por año
    df_lleida = df_final.sort_values(ANYO)

    # Traducir
    df_lleida_cat = df_lleida.rename(columns={
        'Provincia de Lleida': 'Província de Lleida',
        'Cataluña/Catalunya' : 'Catalunya',
        'España' : 'Espanya'
    })  

    yield from exportar_varios(context, {
        "esp": df_lleida,
        "cat": df_lleida_cat,
    })
