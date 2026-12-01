# Población residente por fecha, sexo y edad

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import re

from concurrent.futures import ThreadPoolExecutor, as_completed

from ....config import *
from ....utils import *
from .utils_ine import *


# Descarga automática __________________________________________________________________________________________

CODIGO_TABLA = "56945"
MAX_WORKERS = 4

SEXOS = ["Hombres", "Mujeres"]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_4_d_1_4",
        "idioma": "esp",
    },
    metadata={
        "exportar_csv": False
    }
)
def codigos_provincias_ine(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de los códigos y nombres de provincia del INE.
    Si falla, devuelve una versión antigua.
    """
    CODIGO_GRUPO = "113389"

    try:
        # Extraer códigos de provincia
        df = valores_grupostabla(CODIGO_TABLA, CODIGO_GRUPO)[["Nombre", "Codigo"]] \
            .rename(columns={"Codigo": COD_PROV})

        return exportar(context, df)

    except Exception as error:
        return version_antigua(context, error)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_4_d_1_1",
        "idioma": "esp",
    },
    metadata={
        "exportar_csv": False
    }
)
def poblacion_totales_provincias(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de la población por provincia y sexo,
    sin desagregar por edad.
    """
    anyo_inicio = str(int(ANYO_OBJETIVO) - 1)

    param_fecha = f"{anyo_inicio}1201:{ANYO_OBJETIVO}0201"
    """Buscamos la población a 1 de enero para el año objetivo.
    Margen de 1 mes a cada lado."""

    # Descargar población por provincia y sexo
    params = {
        "tip": "A",
        "date": param_fecha,
        
        "tv": "356:15668",      # Todas las edades
    }

    df = datos_tabla(CODIGO_TABLA, params)

    # Comprobar que se ha descargado solo el año objetivo
    years = set(df["Anyo"].unique())
    assert len(years) == 1 and str(years.pop()) == ANYO_OBJETIVO

    # Comprobar que todos los datos son definitivos
    assert (df["T3_TipoDato"] != "Definitivo").sum() == 0

    # Comprobar que el periodo es "1 de enero de"
    assert (df["T3_Periodo"] != "1 de enero de").sum() == 0

    # Seleccionar y renombrar columnas
    df = df[[
        "Nombre", "Anyo", "Valor"
    ]].rename(columns={"Anyo": ANYO})
        
    return exportar(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_4_d_1_2",
        "idioma": "esp",
    },
    metadata={
        "exportar_csv": False
    }
)
def poblacion_menores_provincias(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de la población por provincia y sexo,
    edades de 0 a 17 años.
    """
    anyo_inicio = str(int(ANYO_OBJETIVO) - 1)

    param_fecha = f"{anyo_inicio}1201:{ANYO_OBJETIVO}0201"
    """Buscamos la población a 1 de enero para el año objetivo.
    Margen de 1 mes a cada lado."""

    CODIGO_GRUPO = "113388"

    df_edades = valores_grupostabla(CODIGO_TABLA, CODIGO_GRUPO, det=1)

    # IDs de las edades de 0 a 17 años
    edades = df_edades[
        df_edades["Nombre"].isin(
            [f"{i} años" if i != 1 else "1 año" for i in range(18)]
        )
    ][["Id", "Nombre", "Variable.Id"]].copy()

    def descargar_edad(edad):
        print(f"Descargando {edad['Nombre']}...")

        df = datos_tabla(
            CODIGO_TABLA,
            params={
                "tip": "A",
                "date": param_fecha,

                "tv": f"{edad['Variable.Id']}:{edad['Id']}"
            },
        )

        df["Edades"] = edad["Nombre"]
        return df

    resultados = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(descargar_edad, edad): edad["Nombre"]
            for _, edad in edades.iterrows()
        }

        for future in as_completed(futures):
            edad_nombre = futures[future]

            try:
                resultados.append(future.result())
            except Exception as e:
                print(f"Error descargando {edad_nombre}: {e}")

    df = pd.concat(resultados, ignore_index=True)

    # Seleccionar y renombrar columnas
    df = df[[
        "Nombre", "Anyo", "Valor", "Edades"
    ]].rename(columns={"Anyo": ANYO})

    return exportar(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_4_d_1_3",
        "idioma": "esp",
    },
)
def poblacion_provincias_ine(
    context: dg.AssetExecutionContext,
    poblacion_totales_provincias,
    poblacion_menores_provincias,
    codigos_provincias_ine,
    ccaa_prov_muni
) -> dg.Output:
    """
    Población por provincia, sexo y 2 grupos de edad.
    """
    # Concatenar verticalmente para tener un solo DataFrame

    poblacion_totales_provincias["Edades"] = "Todas las edades"

    df = pd.concat([poblacion_totales_provincias, poblacion_menores_provincias])

    # Pasar a enteros
    df["Valor"] = df["Valor"].astype(int)
        # No permite NaNs

    # Sustituir columna "Nombre" por "Provincia" y "Sexo"

    # 1. Provincia

    # Diccionario provincia -> nombre
    provincias = codigos_provincias_ine["Nombre"].tolist()

    # Ordenar por longitud descendente para evitar coincidencias parciales
    provincias = sorted(provincias, key=len, reverse=True)

    # Extraer provincia del nombre de la serie
    patron = r"\b(" + "|".join(map(re.escape, provincias)) + r")\b"

    df["Provincia"] = (
        df["Nombre"]
        .str.extract(patron, expand=False)
    )

    patron_sexo = r"\b(" + "|".join(SEXOS) + r")\b"

    df["Sexo"] = (
        df["Nombre"]
        .str.extract(patron_sexo, expand=False)
        .fillna("Total")
    )

    df.drop(columns="Nombre", inplace=True)

    # Incorporar código de provincia ------------------------------
    df = df.merge(
        codigos_provincias_ine[["Nombre", COD_PROV]],
        left_on=PROV,
        right_on="Nombre",
        how="left"
    ).drop(columns=["Provincia", "Nombre"])

    df[COD_PROV] = df[COD_PROV].astype(int)

    # Comprobar que todas las filas tienen código
    assert not df[COD_PROV].isna().any(), f"Hay valores NaN en la columna {COD_PROV}"

    # Suma de los menores ------------------------------

    # 1. Mantener todas las edades
    df_total = df[df["Edades"] == "Todas las edades"].copy()

    # 2. Agrupar y sumar menores
    df_menores = (
        df[df["Edades"] != "Todas las edades"]
        .groupby(
            [ANYO, "Sexo", COD_PROV],
            as_index=False
        )["Valor"]
        .sum()
    )

    df_menores["Edades"] = "Menores"

    # 3. Concatenar
    df = pd.concat(
        [df_total, df_menores],
        ignore_index=True
    )

    # Comprobar categorías
    expected_categories = {
        "Edades": {"Todas las edades", "Menores"},
        "Sexo": {"Total", "Hombres", "Mujeres"}
    }
    for col, expected in expected_categories.items():
        assert set(df[col].unique()) == expected, (
            f"Unexpected categories in {col}: {df[col].unique()}"
        )

    # Estandarizar CCAA ------------------------------

    # Obtener la correspondencia única entre provincias y CCAA desde el IGN
    ccaa_prov_muni = ccaa_prov_muni[[CCAA, COD_CCAA, PROV, COD_PROV]].drop_duplicates()

    # Unir con el dataframe de población
    df = df.merge(
        ccaa_prov_muni,
        on=COD_PROV,
        how='left'
    )

    # Reordenar las columnas
    df = df[
        [ANYO, 'Valor', 'Edades', 'Sexo',
        COD_CCAA, CCAA,
        COD_PROV, PROV]
    ]

    df[COD_CCAA] = df[COD_CCAA].fillna(0).astype(int)
    df.fillna("TOTAL", inplace=True)
    df.sort_values(by=[ANYO, COD_CCAA, COD_PROV, "Edades", "Sexo"], inplace=True)

    return exportar(context, df)