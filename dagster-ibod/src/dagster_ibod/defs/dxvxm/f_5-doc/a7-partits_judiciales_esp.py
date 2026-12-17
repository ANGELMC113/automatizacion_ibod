# f_5: Dades Obertes Catalunya
# d_7: Partits judicials d’Espanya


# Dependencias _________________________________________________________________________________________________

import dagster as dg

from dagster_ibod.asset_imports import *
from .utils_doc import query_dades_obertes


# Descarga automática __________________________________________________________________________________________

CODIGO_DATASET = "qiqs-a8qp"

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    SimpleColumnSpec(
        name=COD_PJUD,
        kind="str",
        aliases=("Codi",)
    ),
    COLUMNS_SPECS[PJUD]
]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_d_7_1",
        "idioma": "esp",
    },
)
def descargar_partidos_judiciales(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga del dataset de partidos judiciales de España.
    """    
    df = query_dades_obertes(CODIGO_DATASET, "SELECT `Codi`, `Nom` ORDER BY `Codi`")

    # Limpieza de NaNs + schema matching
    df = limpieza_inicial(df, SPECS_COLUMNAS_NECESARIAS)

    return exportar_pandas_df(context, df)


# Transformaciones _____________________________________________________________________________________________

CODIGO_PROVINCIA_CEUTA = 51
CODIGO_PROVINCIA_MEILLA = 52

@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_d_7_2",
        "idioma": "esp",
    },
)
def ccaa_prov_pjud(
    context: dg.AssetExecutionContext,
    descargar_partidos_judiciales,
    ccaa_prov_muni
) -> dg.Output:
    """
    Cruzar partidos judiciales con provincias y CCAA.
    Mapeo manual de Ceuta y Melilla a 51 y 52 (a nivel judicial, pertenecen a Andalucía).
    """    
    # Cargar datos
    df = tsv_a_pandas_df(descargar_partidos_judiciales, dtype=str)

    # Extraer código de provincia
    df[COD_PROV] = df[COD_PJUD].astype(str).str[:2].astype(int)

    # Mapeo manual (harcodeado) de las provincias de Ceuta y Melilla
    try:
        pjud_norm = df[PJUD].str.strip().str.casefold()
        df.loc[pjud_norm == "ceuta", COD_PROV] = CODIGO_PROVINCIA_CEUTA
        df.loc[pjud_norm == "melilla", COD_PROV] = CODIGO_PROVINCIA_MEILLA
    except Exception as e:
        context.log.warning(
            f"Error al aplicar el mapeo manual de Ceuta y Melilla: {e}",
            exc_info=e,
        )

    # Cargar datos de provincias y CCAA
    df_ign = tsv_a_pandas_df(ccaa_prov_muni)[[CCAA, COD_CCAA, PROV, COD_PROV]].drop_duplicates()

    # Asegurar mismo tipo en la clave de cruce
    df_ign[COD_PROV] = df_ign[COD_PROV].astype(int)
    df[COD_PROV] = df[COD_PROV].astype(int)

    # Cruzar con partidos judiciales y ordenar columnas
    df = (
        df.merge(df_ign, on=COD_PROV, how="inner")[    # Cogemos intersección de provincias para eliminar las "falsas" provincias
            [CCAA, COD_CCAA, PROV, COD_PROV, PJUD, COD_PJUD]
        ]
        .drop_duplicates()
        .sort_values([COD_PROV, COD_PJUD])
        .reset_index(drop=True)
    )

    # Ordenar valores
    df.sort_values([COD_CCAA, COD_PROV, COD_PJUD], inplace=True)

    return exportar_pandas_df(context, df)