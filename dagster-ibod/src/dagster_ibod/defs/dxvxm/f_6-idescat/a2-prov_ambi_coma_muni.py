# f_6: Idescat
# d_2: Taula de correspondències municipis, comarques, àmbits territorials i províncies

# Dependencias _________________________________________________________________________________________________

import dagster as dg

from dagster_ibod.asset_imports import *


# Descarga manual ______________________________________________________________________________________________

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_6_2-prov_ambi_coma_muni_raw.csv"

COLUMNAS_NECESARIAS = [
    PROV_CAT, COD_PROV_CAT,
    AMBIT_CAT, COD_AMBIT_CAT,
    COMARCA, COD_COMARCA_CAT,
    MUNI_CAT, COD_MUNI_CAT
]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]

@dg.asset
def f_6_d_2_1__prov_ambi_coma_muni__cat(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza de la tabla de correspondencias territoriales.
    Si falla, devuelve una versión antigua.
    """
    try:
        # Cargar datos
        df = pd.read_csv(PATH_DATASET, sep=";", encoding="utf-8", skiprows=3)

        # Eliminar columnas sobrantes generadas por ';' final si están vacías
        unnamed_empty_cols = [
            col for col in df.columns
            if str(col).startswith("Unnamed:") and df[col].isna().all()
        ]
        if unnamed_empty_cols:
            df = df.drop(columns=unnamed_empty_cols)

        # Limpieza de NaNs + schema matching
        df = limpieza_inicial(df, SPECS_COLUMNAS_NECESARIAS)

        # Ordenar valores según códigos
        df.sort_values([COD_PROV_CAT, COD_AMBIT_CAT, COD_COMARCA_CAT, COD_MUNI_CAT], inplace=True)

        return exportar_pandas_df(context, df)
    
    except Exception as error:
            return version_antigua(context, error)