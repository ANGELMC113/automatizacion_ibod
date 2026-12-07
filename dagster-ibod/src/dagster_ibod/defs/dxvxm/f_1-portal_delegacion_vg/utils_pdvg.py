# utils_pdvg.py
"""Funciones para los Notebooks del Portal Estadístico
de la Delegación del Gobierno contra la Violencia de Género."""

import pandas as pd
import re

from typing import Iterable

from dagster_ibod.asset_imports import *


def _extraer_anyos_como_enteros(df: pd.DataFrame) -> pd.DataFrame:
    """
    Busca una columna cuyos valores tengan el patrón 'Año YYYY' o 'año YYYY'
    y convierte esa misma columna a entero. Si no encuentra ninguna, no hace nada.
    """
    patron = re.compile(r"^\s*[Aa][ñn]o\s+(\d{4})\s*$")

    for col in df.columns:
        serie = df[col]

        # Solo nos interesan columnas de texto (object o string)
        if not (pd.api.types.is_object_dtype(serie) or pd.api.types.is_string_dtype(serie)):
            continue

        # Solo nos interesan columnas con contenido
        no_nulos = serie.dropna().astype(str)
        if no_nulos.empty:
            continue

        # Comprueba si al menos un valor sigue el formato 'Año YYYY' / 'año YYYY'
        if no_nulos.str.match(patron).any():
            extraido = serie.astype(str).str.extract(patron, expand=False)
            df[col] = pd.to_numeric(extraido, errors="coerce").astype("Int64")
            break

    return df


def leer_csv_pdvg(path: Path, columnas_necesarias: list[SimpleColumnSpec]) -> pd.DataFrame:
    """
    Aplicar proceso estándar de lectura y limpieza inicial para datasets
    del Portal Estadístico de la Delegación del Gobierno contra la Violencia de Género.

    Proceso:
    - Leer el CSV
    - Estandarizar NaNs (en principio, no cambia nada para datasets de esta fuente)
    - Limitar intervalo temporal (para temporalidad anual).
    """
    # Cargar datos
    df = pd.read_csv(path, sep=",", encoding="utf-8")

    # Estandarizar ANYO a enteros
    df = _extraer_anyos_como_enteros(df)

    # Limpieza de NaNs + schema matching
    df = limpieza_inicial(df, columnas_necesarias)

    # Limitar años al intervalo objetivo
    df = df[df[ANYO].between(*obtener_intervalo_anual(FECHA_INICIO_ACTUALIZACION, FECHA_FIN_ACTUALIZACION))]

    return df


MAPEO_MANUAL = {
    "PALMA DE MALLORCA": "Palma",
    "CANGAS DE MORRAZO": "Cangas",
}

def _buscar_correspondencia(
    context: dg.AssetExecutionContext,
    valor_a_mapear: Any,
    candidatos: Iterable[Any]
) -> Any:
    """
    Devuelve el candidato correspondiente al valor a mapear. Devuelve error si hay múltiples candidatos válidos.
    
    El mapeo es sencillo:
    el dataset del IGN "contiene" los valores del dataset del PDVG antes de la barra."""

    if pd.isna(valor_a_mapear):
        return None

    lista_candidatos = set(candidatos)
    if not lista_candidatos:
        raise ValueError(f"No se han proporcionado candidatos para mapear '{valor_a_mapear}'.")

    # Capa 1. Mapeos manuales (que la capa 3 no asigna correctamente)
    clave_raw = str(valor_a_mapear).strip()
    if clave_raw in MAPEO_MANUAL:
        destino = MAPEO_MANUAL[clave_raw]
        if destino in lista_candidatos:
            context.log.warning(f"Mapeo manual aplicado: '{valor_a_mapear}' -> '{destino}'")
            return destino
        raise ValueError(
            f"El mapeo manual '{clave_raw}' -> '{destino}' no está entre los candidatos: {lista_candidatos}."
        )
        

    # Capa 2. Buscar la parte antes de la "/"

    # Tomar únicamente la parte anterior a la barra
    valor_base = normalize_key(valor_a_mapear.split("/")[0].strip())

    # Buscar elementos candidatos que contengan esa parte
    coincidencias = [v for v in candidatos if valor_base in normalize_key(v)]

    if len(coincidencias) == 1:
        return coincidencias[0]
    
    # Capa 3. Asignar candidato con mayor score

    pool = coincidencias if coincidencias else lista_candidatos
    elegido = max(
        pool,
        key=lambda c: text_similarity(valor_base, str(c)),
    )

    context.log.warning(
        f"Mapeo para '{valor_a_mapear}' -> '{elegido}' | "
        f"coincidencias={coincidencias} | candidatos={lista_candidatos}"
    )

    return elegido

    # if len(coincidencias) == 0:
    #     raise ValueError(
    #         f"No se ha encontrado mapeo para '{valor_a_mapear}'."
    #         f"Candidatos: {candidatos}."
    #     )

    # if len(coincidencias) > 1:
    #     raise ValueError(
    #         f"Correspondencia ambigua para '{valor_a_mapear}'."
    #         f"Coincidencias: {coincidencias}."
    #         f"Candidatos: {candidatos}."
    #     )


def _cruzar_nivel_regional(
    df: pd.DataFrame,
    df_regional: pd.DataFrame,
    columna_nivel: str,
    columna_codigo: str,
    mapeo: dict[str, str]
) -> pd.DataFrame:
    """
    Cruza una columna regional entre df y df_regional:
    
    - Sustitye los valores de df[columna_nivel] por los de df_regional[columna_nivel] de acuerdo con el mapeo.
    - Añade df_regional[columna_codigo] detrás de df.
    """
    # Sustituir por los nombres
    df[columna_nivel] = df[columna_nivel].map(mapeo)

    # 3. Recuperar códigos de forma independiente
    ref = df_regional[[columna_nivel, columna_codigo]].drop_duplicates()

    df = df.merge(
        ref,
        on=columna_nivel,
        how="left",
        validate="many_to_one"
    )

    return df


def cruzar_regiones(
    context: dg.AssetExecutionContext,
    df: pd.DataFrame, 
    ccaa_prov_pjud: pd.DataFrame
) -> pd.DataFrame:
    """
    Cruza las variables regionales. Es decir:

    1. Sustituye las columnas CCAA y PROV por las del IGN.
    2. Sustituye la columna PJUD por la de Dades Obertes Catalunya.
    3. Añade los códigos de las regiones cruzadas.

    Solo cruza la columna PJUD si la contiene.

    - El cruce se hace mediante _buscar_correspondencia.

    Si algún partido judicial está relacionado con más de una provincia,
    o si alguna provincia está relacionada con más de una CCAA,
    tendrá efectos inesperados, pudiendo dar error.
    """
    # Para cada nivel:
        # 1. Definir mapa
        # 2. Aplicar mapa

    mapeo_ccaa = {
        ccaa: _buscar_correspondencia(
            context,
            ccaa,
            ccaa_prov_pjud[CCAA].dropna().unique()
        )
        for ccaa in df[CCAA].dropna().unique()
    }
    df = _cruzar_nivel_regional(df, ccaa_prov_pjud, CCAA, COD_CCAA, mapeo_ccaa)

    if PROV in df.columns:
        pares_prov_ccaa = df[[PROV, CCAA]].dropna().drop_duplicates()
        mapeo_prov = {
            prov: _buscar_correspondencia(
                context,
                prov,
                ccaa_prov_pjud[ccaa_prov_pjud[CCAA] == ccaa][PROV].dropna().unique()
            )
            for prov, ccaa in zip(pares_prov_ccaa[PROV], pares_prov_ccaa[CCAA])
        }
        df = _cruzar_nivel_regional(df, ccaa_prov_pjud, PROV, COD_PROV, mapeo_prov)

        if PJUD in df.columns:
            pares_pjud_prov = df[[PJUD, PROV]].dropna().drop_duplicates()
            mapeo_pjud = {
                pjud: _buscar_correspondencia(
                    context,
                    pjud,
                    ccaa_prov_pjud[ccaa_prov_pjud[PROV] == prov][PJUD].dropna().unique()
                )
                for pjud, prov in zip(pares_pjud_prov[PJUD], pares_pjud_prov[PROV])
            }
            df = _cruzar_nivel_regional(df, ccaa_prov_pjud, PJUD, COD_PJUD, mapeo_pjud)

            return df.sort_values(by=[COD_CCAA, COD_PROV, COD_PJUD])

        return df.sort_values(by=[COD_CCAA, COD_PROV])

    return df.sort_values(by=[COD_CCAA])


# def rellenar_nans(
#     df: pd.DataFrame,
#     variables_territoriales: list[str],
#     otras_variables: list[str],
#     columnas_indicadores: list[str],
#     columna_temporal: str = ANYO,
# ) -> pd.DataFrame:
#     """
#     Rellenar los NaNs con ceros.
#     """
#     # 1. Obtener conjunto completo de territorios
#     columnas_region = [
#         CCAA,
#         PROV,
#         COD_CCAA,
#         COD_PROV
#     ]

#     regiones = df[columnas_region].drop_duplicates()

#     # 2. Obtener conjunto completo de años
#     anyos = pd.DataFrame({
#         ANYO: range(
#             int(df[ANYO].min()),
#             int(df[ANYO].max()) + 1
#         )
#     })

#     # 3. Obtener categorías de denuncia
#     categorias_denuncia = (df[[DENUNCIA]].drop_duplicates())

#     # 4. Generar cobertura completa
#     cobertura = (
#         regiones
#         .merge(anyos, how="cross")
#         .merge(categorias_denuncia, how="cross")
#     )

#     # 5. Agregar indicadores por territorio, año y denuncia
#     columnas_indicadores = [
#         FEMINICIDIOS,
#         HUERFANOS
#     ]

#     df = df.groupby(
#         columnas_region + [ANYO, DENUNCIA],
#         as_index=False,
#         dropna=False
#     )[columnas_indicadores].sum()

#     # 6. Completar cobertura
#     df = cobertura.merge(
#         df,
#         on=columnas_region + [ANYO, DENUNCIA],
#         how="left",
#         validate="one_to_one"
#     )

#     # 7. Convertir ausencias de registros en ceros
#     df[columnas_indicadores] = (df[columnas_indicadores].fillna(0).astype(int))


def rellenar_nans(
    df: pd.DataFrame,
    variables_territoriales: list[str],
    indicadores: list[str],
    otras_variables: list[str] = [],
    columna_temporal: str = ANYO,
) -> pd.DataFrame:
    """
    Completa la cobertura temporal y de categorías y rellena ausencias con 0.
    """
    # 1. Combinaciones territoriales existentes (respeta jerarquía PJUD / PROV / CCAA)
    territorios = df[variables_territoriales].drop_duplicates()

    # 2. Años presentes en los datos (sin rellenar años sin ningún registro)
    anyos = df[[columna_temporal]].drop_duplicates()

    # 3. Cobertura base: territorios x años x resto de variables
    cobertura = territorios.merge(anyos, how="cross")
    for col in otras_variables:
        valores_col = df[[col]].drop_duplicates()
        cobertura = cobertura.merge(valores_col, how="cross")

    # 4. Agregar indicadores por todas las dimensiones
    claves_agrupacion = variables_territoriales + [columna_temporal] + otras_variables
    agregado = (
        df.groupby(claves_agrupacion, as_index=False, dropna=False)[indicadores]
        .sum()
    )

    # 5. Unir cobertura completa y convertir ausencias en 0
    resultado = cobertura.merge(
        agregado,
        on=claves_agrupacion,
        how="left",
        validate="one_to_one",
    )
    resultado[indicadores] = resultado[indicadores].fillna(0).astype(int)

    cols_a_conservar = [c for c in df.columns if c not in resultado.columns or c in claves_agrupacion]
    resultado = resultado.merge(
        df[cols_a_conservar].drop_duplicates(subset=claves_agrupacion),
        on=claves_agrupacion,
        how="left",
        validate="one_to_one",
    )

    # Rellenar códigos territoriales desde filas del mismo territorio
    columnas_codigo = [c for c in [COD_CCAA, COD_PROV, COD_MUNI, COD_PJUD] if c in df.columns]
    for col in columnas_codigo:
        resultado[col] = (
            resultado.groupby(variables_territoriales, dropna=False)[col]
            .transform("first")
            .astype("Int64")
        )

    nulos_codigos = resultado[columnas_codigo].isna().sum()
    if nulos_codigos.any():
        detalle = nulos_codigos[nulos_codigos > 0].to_dict()
        raise ValueError(f"Hay valores nulos en las columnas de código tras el cruce: {detalle}")

    resultado[columnas_codigo] = resultado[columnas_codigo].astype(int)

    # Rellenar timestamp desde filas del mismo año
    if TIMESTAMP in resultado.columns:
        resultado[TIMESTAMP] = (
            resultado.groupby(columna_temporal, dropna=False)[TIMESTAMP]
            .transform("first")
        )

    return resultado