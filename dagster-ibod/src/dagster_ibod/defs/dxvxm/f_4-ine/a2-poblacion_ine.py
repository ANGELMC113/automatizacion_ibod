# f_4: INEBase
# d_2 / h_2: Población residente por fecha, sexo y edad

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import re

from concurrent.futures import ThreadPoolExecutor, as_completed

from dagster_ibod.asset_imports import *
from .utils_ine import *


# Descarga automática __________________________________________________________________________________________

FECHAS_ACTUALIZACION: FechasDataset = fechas_actualizacion_dataset(Path(__file__).stem)

CODIGO_TABLA = "56945"

SEXOS = ["Hombres", "Mujeres"]


@dg.asset
def f_4_d_1_4__codigos_provincias_ine__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de los códigos y nombres de provincia del INE.
    Si falla, devuelve una versión antigua.
    """
    CODIGO_GRUPO = "113389"

    columnas_necesarias = [NOMBRE, COD_PROV]

    specs_columnas_necesarias: list[SimpleColumnSpec] = [
        COLUMNS_SPECS[columna] for columna in columnas_necesarias
    ]

    try:
        # Extraer códigos de provincia
        df = valores_grupostabla(CODIGO_TABLA, CODIGO_GRUPO)

        # Limpieza de NaNs + schema matching
        df = limpieza_inicial(df, specs_columnas_necesarias)

        df = df[columnas_necesarias].rename(columns={NOMBRE: PROV})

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

INTERVALOS_POBLACION = _construir_intervalos_poblacion(*FECHAS_ACTUALIZACION)


def _comprobar_poblacion(df: pd.DataFrame) -> None:
    """
    Comprobar que el dataset de población es correcto.
    Se debe aplicar **tras el schema matching**.
    """
    anyo_inicio_act, anyo_fin_act = obtener_intervalo_anual(*FECHAS_ACTUALIZACION)

    # Comprobar que se ha descargado los años objetivo
    anyos_esperados = {str(a) for a in range(anyo_inicio_act, anyo_fin_act + 1)}
    anyos_obtenidos = {str(a) for a in df[ANYO].dropna().unique()}
    assert anyos_obtenidos == anyos_esperados, (
        f"Se esperaban los años {sorted(anyos_esperados)}, "
        f"pero se han obtenido {sorted(anyos_obtenidos)}."
    )

    # Comprobar que todos los datos son definitivos
    assert (df["T3_TipoDato"] != "Definitivo").sum() == 0

    # Comprobar que el periodo es "1 de enero de"
    assert (df["T3_Periodo"] != "1 de enero de").sum() == 0


@dg.asset
def f_4_d_1_1__poblacion_totales_provincias__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de la población por provincia y sexo,
    sin desagregar por edad.
    """
    columnas_necesarias = [NOMBRE, ANYO, VALOR]
    
    specs_columnas_necesarias: list[SimpleColumnSpec] = [
        COLUMNS_SPECS[columna] for columna in columnas_necesarias
    ]
    
    if INTERVALOS_POBLACION is None:
        context.log.warning("El intervalo no contiene ningún año completo; se omite la descarga de población.")
        df_vacio = pd.DataFrame(columns=[NOMBRE, ANYO, VALOR])
        return exportar_pandas_df(context, df_vacio)

    # Descargar población por provincia y sexo
    params = {
        "tip": "A",
        "tv": "356:15668",  # Todas las edades
    }

    df = datos_tabla_auto(CODIGO_TABLA, intervalos=INTERVALOS_POBLACION, params=params)

    # Limpieza de NaNs + schema matching
    df = limpieza_inicial(df, specs_columnas_necesarias)
    
    _comprobar_poblacion(df)

    # Seleccionar columnas
    df = df[columnas_necesarias]
        
    return exportar_pandas_df(context, df)


@dg.asset
def f_4_d_1_2__poblacion_menores_provincias__esp(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de la población por provincia y sexo,
    edades de 0 a 17 años.
    """
    columnas_necesarias = [NOMBRE, ANYO, VALOR, EDAD]
    
    specs_columnas_necesarias: list[SimpleColumnSpec] = [
        COLUMNS_SPECS[columna] for columna in columnas_necesarias
    ]

    if INTERVALOS_POBLACION is None:
        context.log.warning("El intervalo no contiene ningún año completo; se omite la descarga de población.")
        df_vacio = pd.DataFrame(columns=[NOMBRE, ANYO, VALOR, EDAD])
        return exportar_pandas_df(context, df_vacio)

    CODIGO_GRUPO = "113388"

    # Subset: df_edades ----------

    columnas_necesarias_df_edades = [ID, NOMBRE, VARIABLE_ID]
    
    specs_columnas_necesarias_df_edades: list[SimpleColumnSpec] = [
        COLUMNS_SPECS[columna] for columna in columnas_necesarias_df_edades
    ]

    df_edades = valores_grupostabla(CODIGO_TABLA, CODIGO_GRUPO, det=1)

    # Limpieza de NaNs + schema matching
    df_edades = limpieza_inicial(df_edades, specs_columnas_necesarias_df_edades)

    # IDs de las edades de 0 a 17 años
    edades = df_edades[
        df_edades[NOMBRE].isin(
            [f"{i} años" if i != 1 else "1 año" for i in range(18)]
        )
    ][columnas_necesarias_df_edades].copy()

    # ----------

    def descargar_edad(edad):
        print(f"Descargando {edad[NOMBRE]}...")

        df = datos_tabla_auto(
            CODIGO_TABLA,
            intervalos=INTERVALOS_POBLACION,
            params={
                "tip": "A",
                "tv": f"{edad[VARIABLE_ID]}:{edad[ID]}"
            },
        )

        df[EDAD] = edad[NOMBRE]
        return df

    resultados = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {
            executor.submit(descargar_edad, edad): edad[NOMBRE]
            for _, edad in edades.iterrows()
        }

        for future in as_completed(futures):
            resultados.append(future.result())
            
    df = pd.concat(resultados, ignore_index=True)

    # Limpieza de NaNs + schema matching
    df = limpieza_inicial(df, specs_columnas_necesarias)

    _comprobar_poblacion(df)

    # Seleccionar y renombrar columnas
    df = df[columnas_necesarias]

    return exportar_pandas_df(context, df)


COLUMNAS_SALIDA = [
    CCAA,
    PROV,
    ANYO,
    EDAD,
    SEXO,
    VALOR,
    COD_CCAA,
    COD_PROV,
]

@dg.asset
def f_4_d_1_3__poblacion_provincias_ine__esp(
    context: dg.AssetExecutionContext,
    f_4_d_1_1__poblacion_totales_provincias__esp,
    f_4_d_1_2__poblacion_menores_provincias__esp,
    f_4_d_1_4__codigos_provincias_ine__esp,
    f_11_d_1_4__ccaa_prov_muni__esp
) -> dg.Output:
    """
    Población por provincia, sexo y 2 grupos de edad.
    """
    # Cargar datos
    poblacion_totales_provincias = tsv_a_pandas_df(f_4_d_1_1__poblacion_totales_provincias__esp)
    poblacion_menores_provincias = tsv_a_pandas_df(f_4_d_1_2__poblacion_menores_provincias__esp)
    df_cods = tsv_a_pandas_df(f_4_d_1_4__codigos_provincias_ine__esp)
    ccaa_prov_muni = tsv_a_pandas_df(f_11_d_1_4__ccaa_prov_muni__esp)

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
    poblacion_totales_provincias[EDAD] = "Todas las edades"
    df = pd.concat([poblacion_totales_provincias, poblacion_menores_provincias])

    # Pasar a enteros
    df[VALOR] = df[VALOR].astype(int)
        # No permite NaNs

    # Sustituir columna "Nombre" por "Provincia" y "Sexo"

    # 1. Provincia

    # Diccionario provincia -> nombre
    provincias = df_cods[PROV].tolist()

    # Ordenar por longitud descendente para evitar coincidencias parciales
    provincias = sorted(provincias, key=len, reverse=True)

    # Extraer provincia del nombre de la serie
    patron = r"\b(" + "|".join(map(re.escape, provincias)) + r")\b"

    df[PROV] = (
        df[NOMBRE]
        .str.extract(patron, expand=False)
    )

    patron_sexo = r"\b(" + "|".join(SEXOS) + r")\b"

    df[SEXO] = (
        df[NOMBRE]
        .str.extract(patron_sexo, expand=False)
        .fillna("Total")
    )

    df.drop(columns=NOMBRE, inplace=True)

    # Incorporar código de provincia ------------------------------
    df = df.merge(
        df_cods[[PROV, COD_PROV]],
        on=PROV,
        how="left"
    ).drop(columns=PROV)

    df[COD_PROV] = df[COD_PROV].astype(int)

    # Comprobar que todas las filas tienen código
    assert not df[COD_PROV].isna().any(), f"Hay valores NaN en la columna {COD_PROV}"

    # Suma de los menores ------------------------------

    # 1. Mantener todas las edades
    df_total = df[df[EDAD] == "Todas las edades"].copy()

    # 2. Agrupar y sumar menores
    df_menores = (
        df[df[EDAD] != "Todas las edades"]
        .groupby(
            [ANYO, SEXO, COD_PROV],
            as_index=False
        )[VALOR]
        .sum()
    )

    df_menores[EDAD] = "Menores"

    # 3. Concatenar
    df = pd.concat(
        [df_total, df_menores],
        ignore_index=True
    )

    # Comprobar categorías
    expected_categories = {
        EDAD: {"Todas las edades", "Menores"},
        SEXO: {"Total", "Hombres", "Mujeres"}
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
    df.sort_values(by=[ANYO, COD_CCAA, COD_PROV, EDAD, SEXO], inplace=True)

    return exportar_pandas_df(context, df)


@dg.asset(tags={"historico": ""})
def f_4_h_2__poblacion_ine_historico__esp(
    context: dg.AssetExecutionContext,
    f_4_d_1_3__poblacion_provincias_ine__esp,
) -> dg.Output:
    """
    Actualizar dataset histórico de población del INE.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(
        context,
        f_4_d_1_3__poblacion_provincias_ine__esp,
        FECHAS_ACTUALIZACION,
    )

    # Ordenar
    df = df.sort_values(COLUMNAS_SALIDA)

    return exportar_pandas_df(context, df)