# f_4: INEBase
# d_2 / h_2: Población residente por fecha, sexo y edad

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import re

from concurrent.futures import ThreadPoolExecutor, as_completed

from dagster_ibod.asset_imports import *
from .utils_ine import *


# Descarga automática __________________________________________________________________________________________

CODIGO_TABLA = "56945"

SEXOS = ["Hombres", "Mujeres"]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_4_d_1_4",
        "idioma": "esp",
    },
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

        return exportar_pandas_df(context, df)

    except Exception as error:
        return version_antigua(context, error)


def _construir_intervalos_poblacion(
    fecha_inicio,
    fecha_fin,
) -> Optional[list[tuple[pd.Timestamp, pd.Timestamp]]]:
    """
    Construye una lista de intervalos (inicio, fin) de ±1 mes alrededor del
    1 de enero para cada año completo contenido en [fecha_inicio, fecha_fin].

    Devuelve None si no hay años completos en el intervalo.
    """
    ts_inicio = pd.Timestamp(fecha_inicio)
    ts_fin = pd.Timestamp(fecha_fin)

    anyo_inicio, anyo_fin = obtener_intervalo_anual(ts_inicio, ts_fin)

    if anyo_inicio > anyo_fin:
        return None

    intervalos: list[tuple[pd.Timestamp, pd.Timestamp]] = []
    for anyo in range(anyo_inicio, anyo_fin + 1):
        # 1 de enero de 'anyo' menos 1 mes -> 1 de diciembre de 'anyo - 1'
        inicio = pd.Timestamp(anyo, 1, 1) - pd.DateOffset(months=1)
        # 1 de enero de 'anyo' más 1 mes -> 1 de febrero de 'anyo'
        fin = pd.Timestamp(anyo, 1, 1) + pd.DateOffset(months=1)
        intervalos.append((inicio, fin))

    return intervalos

INTERVALOS_POBLACION = _construir_intervalos_poblacion(FECHA_INICIO_ACTUALIZACION, FECHA_FIN_ACTUALIZACION)


inicio_esperado, fin_esperado = obtener_intervalo_anual(
    FECHA_INICIO_ACTUALIZACION,
    FECHA_FIN_ACTUALIZACION,
)


def _comprobar_poblacion(df: pd.DataFrame) -> None:
    """
    Comprobar que el dataset de población es correcto.
    """
    # Comprobar que se ha descargado los años objetivo
    anyos_esperados = {str(a) for a in range(inicio_esperado, fin_esperado + 1)}
    anyos_obtenidos = {str(a) for a in df["Anyo"].dropna().unique()}
    assert anyos_obtenidos == anyos_esperados, (
        f"Se esperaban los años {sorted(anyos_esperados)}, "
        f"pero se han obtenido {sorted(anyos_obtenidos)}."
    )

    # Comprobar que todos los datos son definitivos
    assert (df["T3_TipoDato"] != "Definitivo").sum() == 0

    # Comprobar que el periodo es "1 de enero de"
    assert (df["T3_Periodo"] != "1 de enero de").sum() == 0


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_4_d_1_1",
        "idioma": "esp",
    },
)
def poblacion_totales_provincias(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de la población por provincia y sexo,
    sin desagregar por edad.
    """
    if INTERVALOS_POBLACION is None:
        context.log.warning("El intervalo no contiene ningún año completo; se omite la descarga de población.")
        df_vacio = pd.DataFrame(columns=["Nombre", ANYO, "Valor"])
        return exportar_pandas_df(context, df_vacio)

    # Descargar población por provincia y sexo
    params = {
        "tip": "A",
        "tv": "356:15668",  # Todas las edades
    }

    df = datos_tabla_auto(CODIGO_TABLA, intervalos=INTERVALOS_POBLACION, params=params)

    _comprobar_poblacion(df)

    # Seleccionar y renombrar columnas
    df = df[["Nombre", "Anyo", "Valor"]].rename(columns={"Anyo": ANYO})
        
    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_4_d_1_2",
        "idioma": "esp",
    },
)
def poblacion_menores_provincias(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de la población por provincia y sexo,
    edades de 0 a 17 años.
    """
    if INTERVALOS_POBLACION is None:
        context.log.warning("El intervalo no contiene ningún año completo; se omite la descarga de población.")
        df_vacio = pd.DataFrame(columns=["Nombre", ANYO, "Valor", "Edades"])
        return exportar_pandas_df(context, df_vacio)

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

        df = datos_tabla_auto(
            CODIGO_TABLA,
            intervalos=INTERVALOS_POBLACION,
            params={
                "tip": "A",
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
            resultados.append(future.result())
            
    df = pd.concat(resultados, ignore_index=True)

    _comprobar_poblacion(df)

    # Seleccionar y renombrar columnas
    df = df[["Nombre", "Anyo", "Valor", "Edades"]].rename(columns={"Anyo": ANYO})

    return exportar_pandas_df(context, df)


COLUMNAS_SALIDA = [
    CCAA,
    PROV,
    ANYO,
    "Edades",
    "Sexo",
    "Valor",
    COD_CCAA,
    COD_PROV,
]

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
    # Cargar datos
    poblacion_totales_provincias = tsv_a_pandas_df(poblacion_totales_provincias)
    poblacion_menores_provincias = tsv_a_pandas_df(poblacion_menores_provincias)
    codigos_provincias_ine = tsv_a_pandas_df(codigos_provincias_ine)
    ccaa_prov_muni = tsv_a_pandas_df(ccaa_prov_muni)

    # Gestionar qué hacer si no hay filas
    totales_vacio = poblacion_totales_provincias.empty
    menores_vacio = poblacion_menores_provincias.empty

    # Si solo hay población de una edad, lanzar error
    if totales_vacio != menores_vacio:
        raise ValueError(
            "Inconsistencia en los datos de población: uno de los datasets "
            "(totales o menores) está vacío y el otro no."
        )

    # Si ambos datasets de población están vacíos, devolver un DataFrame vacío
    if totales_vacio and menores_vacio:
        context.log.warning(
            "Los datasets de población están vacíos; se exporta un DataFrame vacío con el esquema final."
        )
        df_vacio = pd.DataFrame(columns=COLUMNAS_SALIDA)
        return exportar_pandas_df(context, df_vacio)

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
    df = df[COLUMNAS_SALIDA]

    df[COD_CCAA] = df[COD_CCAA].fillna(0).astype(int)
    df.fillna("TOTAL", inplace=True)
    df.sort_values(by=[ANYO, COD_CCAA, COD_PROV, "Edades", "Sexo"], inplace=True)

    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "espanya",
        "codigo": "f_4_h_2",
        "idioma": "esp",
    },
)
def poblacion_ine_historico(
    context: dg.AssetExecutionContext,
    poblacion_provincias_ine,
) -> dg.Output:
    """
    Actualizar dataset histórico de población del INE.
    """
   # Añadir nuevos datos al histrórico
    df = actualizar_historico(
        context,
        poblacion_provincias_ine,
        columna_temporal=ANYO,
        frecuencia="Y"
    )

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA).reset_index(drop=True)

    return exportar_pandas_df(context, df)