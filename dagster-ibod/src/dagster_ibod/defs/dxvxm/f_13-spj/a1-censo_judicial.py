# f_13: Servicio Público de Justicia - Zona de descargas
# d_1: Censo Judicial


# Dependencias _________________________________________________________________________________________________

import dagster as dg

from dagster_ibod.asset_imports import *


# Descarga manual ______________________________________________________________________________________________

PATH_DATASET = PATH_DATA_DXVXD_INPUT / "f_13_1-censo_judicial.xlsx"

COLUMNAS_NECESARIAS = [COD_CCAA, COD_PROV, COD_PJUD, COD_MUNI]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS
]

@dg.asset
def f_13_d_1_1__ccaa_prov_pjud_muni_raw__cat(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lectura y limpieza de la tabla de correspondencias territoriales.
    Si falla, devuelve una versión antigua.
    """
    try:
        # Cargar datos
        df = pd.read_excel(PATH_DATASET, header=0)

        # Limpieza de NaNs + schema matching
        df = limpieza_inicial(df, SPECS_COLUMNAS_NECESARIAS)

        # Filtrar columnas
        df = df[COLUMNAS_NECESARIAS]

        # Ordenar valores según códigos
        df.sort_values(COLUMNAS_NECESARIAS, inplace=True)

        return exportar_pandas_df(context, df)

    except Exception as error:
            return version_antigua(context, error)


@dg.asset
def f_13_d_1_2__ccaa_prov_pjud_muni__cat(
    context: dg.AssetExecutionContext,
    f_13_d_1_1__ccaa_prov_pjud_muni_raw__cat,
    f_11_d_1_4__ccaa_prov_muni__esp,
    f_5_d_7_2__ccaa_prov_pjud__esp,
) -> dg.Output:
    """
    Cruce con los nombres estándar del IGN y Dades Obertes Catalunya.
    Se hace este paso porque el Excel no tiene nombres en el formato que buscamos.
    Si falla, devuelve una versión antigua.
    """
    try:
        # Cargar datos
        df_spj = tsv_a_pandas_df(f_13_d_1_1__ccaa_prov_pjud_muni_raw__cat)
        df_muni = tsv_a_pandas_df(f_11_d_1_4__ccaa_prov_muni__esp)
        df_pjud = tsv_a_pandas_df(f_5_d_7_2__ccaa_prov_pjud__esp)

        # Seleccionar las columnas necesarias
        df_muni = df_muni[[COD_CCAA, COD_PROV, COD_MUNI, CCAA, PROV, MUNI]]
        df_pjud = df_pjud[[COD_PJUD, PJUD]]

        # Construir COD_PJUD compuesto (COD_PROV + COD_PJUD a 2 dígitos) en df_spj como entero
        df_spj = df_spj.copy()
        df_spj[COD_PJUD] = (
            df_spj[COD_PROV].astype(str).str.strip()
            + df_spj[COD_PJUD].astype(str).str.strip().str.zfill(2)
        ).astype(int)

        # Corregir códigos de partido judicial de Ceuta y Meilla
            # Deben ser 1112, 2908, no 5112, 5208.
        df_spj[COD_PJUD] = df_spj[COD_PJUD].replace({5112: 1112, 5208: 2908})

        # Cruzar los datos
        df = (
            df_spj
            .merge(df_muni, on=[COD_CCAA, COD_PROV, COD_MUNI], how="left")
            .merge(df_pjud, on=COD_PJUD, how="left")
        )

        # Mirar si hay algún NaN
        if df.isna().any().any():
            col = df.columns[df.isna().any()][0]
            idx = df.index[df[col].isna()][0]
            raise ValueError(f"NaN encontrado en columna '{col}', fila {idx}.")

        # Seleccionar y ordenar las columnas
        df = df[
            [CCAA, PROV, PJUD, MUNI, COD_CCAA, COD_PROV, COD_PJUD, COD_MUNI]
        ].sort_values(
            by=[COD_CCAA, COD_PROV, COD_PJUD, COD_MUNI]
        ).reset_index(drop=True)

        return exportar_pandas_df(context, df)

    except Exception as error:
        return version_antigua(context, error)