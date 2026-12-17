# utils_pdvg.py
"""Funciones para los assets del Portal Estadístico
de la Delegación del Gobierno contra la Violencia de Género."""

import pandas as pd
import re

from typing import Iterable, Optional

from dagster_ibod.asset_imports import *


MAPEO_MANUAL = {
    "PALMA DE MALLORCA": "Palma",
    "CANGAS DE MORRAZO": "Cangas",
}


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


def rellenar_nans(
    df: pd.DataFrame,
    df_territorial: pd.DataFrame,
    niveles_territoriales: list[ModoTerritorio],
    indicadores: list[str],
    otras_variables: list[str] = [],
    columna_temporal: str = ANYO,
) -> pd.DataFrame:
    """
    Completa la cobertura temporal y de categorías y rellena ausencias con 0.
    """
    # 1. Combinaciones territoriales desde df_territorial (respeta jerarquía PJUD / PROV / CCAA)
    # (incluye territorios sin datos en df)
    cols_terr = [COL_TERRITORIO_POR_NIVEL[nivel] for nivel in niveles_territoriales]
    cols_cod = [COL_CODIGO_TERRITORIO_POR_NIVEL[nivel] for nivel in niveles_territoriales]

    cols_terr_presentes = [c for c in cols_terr if c in df_territorial.columns]
    cols_cod_presentes = [c for c in cols_cod if c in df_territorial.columns]
    cols_base_territorio = list(dict.fromkeys(cols_terr_presentes + cols_cod_presentes))

    territorios = (
        df_territorial[cols_base_territorio]
        .drop_duplicates(subset=cols_terr_presentes)
        .copy()
    )

    # 2. Años presentes en los datos (sin rellenar años sin ningún registro)
    anyos = df[[columna_temporal]].drop_duplicates()

    # 3. Cobertura base: territorios x años x resto de variables
    cobertura = territorios.merge(anyos, how="cross")
    for col in otras_variables:
        valores_col = df[[col]].drop_duplicates()
        cobertura = cobertura.merge(valores_col, how="cross")

    # 4. Agregar indicadores por todas las dimensiones
    claves_agrupacion = cols_terr_presentes + [columna_temporal] + otras_variables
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

    cols_a_conservar = [
        c
        for c in df.columns
        if (c not in resultado.columns or c in claves_agrupacion)
        and c not in cols_cod_presentes
    ]
    resultado = resultado.merge(
        df[cols_a_conservar].drop_duplicates(subset=claves_agrupacion),
        on=claves_agrupacion,
        how="left",
        validate="one_to_one",
    )

    # 6. Consolidar códigos territoriales usando las columnas reales en cols_terr_presentes
    # (los códigos de territorios sin datos en df ya vienen de df_territorial)
    cols_codigo_resultado = [
        c
        for c in dict.fromkeys(
            cols_cod_presentes + [COD_CCAA, COD_PROV, COD_MUNI, COD_PJUD]
        )
        if c in resultado.columns
    ]
    for col in cols_codigo_resultado:
        resultado[col] = (
            resultado.groupby(cols_terr_presentes, dropna=False)[col]
            .transform("first")
            .astype("Int64")
        )

    # Comprobar que ningún territorio se haya quedado sin código tras el cruce
    if cols_codigo_resultado:
        nulos_codigos = resultado[cols_codigo_resultado].isna().sum()
        if nulos_codigos.any():
            detalle = nulos_codigos[nulos_codigos > 0].to_dict()
            raise ValueError(f"Hay valores nulos en las columnas de código tras el cruce: {detalle}")
        resultado[cols_codigo_resultado] = resultado[cols_codigo_resultado].astype(int)

    # Rellenar timestamp desde filas del mismo año
    if TIMESTAMP in resultado.columns:
        resultado[TIMESTAMP] = (
            resultado.groupby(columna_temporal, dropna=False)[TIMESTAMP]
            .transform("first")
        )

    return resultado


def filtrar_poblacion_territorios(
    df_poblacion: pd.DataFrame,
    modo_poblacion: ModoPoblacion,
    col_territorio: str,
    col_codigo: str,
    anyos: list[int] | int,
) -> pd.DataFrame:
    """
    Devuelve población agregada por CCAA y COD_CCAA para uno o varios años.
    """
    lista_anyos = [int(anyos)] if isinstance(anyos, int) else [int(a) for a in anyos]

    if modo_poblacion == "mujeres":
        mask_grupo = (df_poblacion["Edades"] == "Todas las edades") & (
            df_poblacion["Sexo"] == "Mujeres"
        )
    elif modo_poblacion == "menores":
        mask_grupo = (df_poblacion["Edades"] == "Menores") & (
            df_poblacion["Sexo"] == "Total"
        )
    else:
        raise NotImplementedError(f"Modo de población no implementado: {modo_poblacion}")

    df = df_poblacion.copy()
    df[ANYO] = pd.to_numeric(df[ANYO], errors="coerce").astype("Int64")
    df["Valor"] = pd.to_numeric(df["Valor"], errors="coerce")

    df = df[mask_grupo & df[ANYO].isin(lista_anyos)].copy()
    df[ANYO] = df[ANYO].astype(int)

    return df.groupby([col_territorio, col_codigo, ANYO], as_index=False)[["Valor"]].sum()


def construir_acumulado_tasa_territorial(
    context: dg.AssetExecutionContext,

    df_indicador: pd.DataFrame,
    df_poblacion: pd.DataFrame,
    df_geometrias: pd.DataFrame,

    col_indicador: str,

    modo_poblacion: ModoPoblacion,
    modo_territorio: ModoTerritorio,
    anyo_inicio: Optional[int] = None,

    nombres_columnas: dict[str, dict[str, str]] = {
        "esp": {
            "nombre_col_total": "Total acumulado ({rango})",
            "nombre_col_tasa": "Tasa por millón de habitantes ){rango})",
            "nombre_col_poblacion": "Número de {modo_poblacion} ({anyo})"
        },
    }
) -> dict[str, pd.DataFrame]:
    """
    Construye una tabla por territorio con:
    - Geometría
    - Acumulado del indicador entre anyo_inicio y el último año común
    - Tasa por millón de habitantes en el último año común
    - Número de habitantes (del modo seleccionado)
    
   El último año común disponible es entre df_indicador y df_poblacion.

    Da nombres enriquecidos a las columnas en base al diccionario nombres_columnas,
        que tiene 2 capas: idioma y columna.

    - Se espera que nombres_columnas tenga, en la 2a capa, los elementos:
        - "nombre_col_total": columna del total acumulado del indicador
        - "nombre_col_tasa": columna de la tasa indicador / población
        - "nombre_col_poblacion": columna de población en el último año

    - Se enriquece dando valores a:
        - {rango} y {anyo} - ejemplo: "2015-2020", "2020".
        - {modo_poblacion} - ejemplo: "mujeres"

    - Ejemplo de nombres_columnas:
    
        {
            "esp": {
                nombre_col_total: "Denuncias totales {rango}",
                nombre_col_tasa: "Denuncias por mil mujeres {rango}",
                nombre_col_poblacion: "Número de mujeres {anyo}"
            },
            "cat": {
                nombre_col_total: "Denúncies totals {rango}",
                nombre_col_tasa: "Denúncies per mil dones {rango}",
                nombre_col_poblacion: "Nombre de dones {anyo}"
            },
        }

    -> Devuelve:

        {
            "esp": df_esp,
            "cat": df_cat
        }
    
    - modo_población puede ser "mujeres" o "menores"
    - modo_territorio puede ser "CCAA" o "PROV"
    """
    if modo_territorio not in ("CCAA", "PROV"):
        raise NotImplementedError(f"Modo de territorio no implementado: {modo_territorio}")
    else:
        col_terr = COL_TERRITORIO_POR_NIVEL[modo_territorio]
        col_cod = COL_CODIGO_TERRITORIO_POR_NIVEL[modo_territorio]
    
    # Calcular último año disponible
    ultimo_anyo = valor_maximo_interseccion(context, [df_poblacion, df_indicador], ANYO)

    # Pasar años e indicador a números
    df_ind = df_indicador.copy()
    df_ind[ANYO] = pd.to_numeric(df_ind[ANYO], errors="coerce").astype("Int64")
    df_ind[col_indicador] = pd.to_numeric(df_ind[col_indicador], errors="coerce").fillna(0)

    mask_anyos = df_ind[ANYO] <= ultimo_anyo
    if anyo_inicio is not None:
        mask_anyos &= df_ind[ANYO] >= int(anyo_inicio)

    # Buscar "rango"
    df_filtrado = df_ind[mask_anyos]
    anyo_ini_efectivo = (
        int(anyo_inicio)
        if anyo_inicio is not None
        else int(df_filtrado[ANYO].min())
    )
    rango = f"{anyo_ini_efectivo}-{ultimo_anyo}"

    acum_terr = (
        df_ind[mask_anyos]
        .groupby([col_terr, col_cod], as_index=False)[col_indicador]
        .sum()
    )

    pob_ultimo = filtrar_poblacion_territorios(
        df_poblacion,
        modo_poblacion=modo_poblacion,
        col_territorio=col_terr,
        col_codigo=col_cod,
        anyos=ultimo_anyo
    ).drop(columns=[ANYO, col_terr])

    df_base = (
        acum_terr.merge(pob_ultimo, on=col_cod, how="left")
        .merge(df_geometrias[[col_cod, "geometry"]], on=col_cod, how="left")
    )

    # Ordenar df_base por código territorial antes de construir los DataFrames por idioma
        # Asegurar tipo entero antes de fusionar y ordenar
    df_base[col_cod] = pd.to_numeric(df_base[col_cod], errors="raise").astype(int)
    df_base = df_base.sort_values(by=col_cod, ignore_index=True)


    total_serie = df_base[col_indicador].fillna(0).astype(int)
    pob_serie = pd.to_numeric(df_base["Valor"], errors="coerce")
    tasa_serie = (total_serie / pob_serie.replace(0, float("nan"))) * 1e6

    # Traducción de modos
    modo_pob_por_idioma = {
        "esp": {
            "mujeres": "mujeres",
            "menores": "menores",
        },
        "cat": {
            "mujeres": "dones",
            "menores": "menors",
        },
    }
    col_terr_por_idioma = {
        "esp": {
            "CCAA": CCAA,
            "PROV": PROV,
        },
        "cat": {
            "CCAA": CCAA_CAT,
            "PROV": PROV_CAT,
        },
    }

    resultados: dict[str, pd.DataFrame] = {}

    for idioma, plantillas in nombres_columnas.items():
        etiqueta_modo = modo_pob_por_idioma.get(idioma, {}).get(
            str(modo_poblacion), str(modo_poblacion)
        )
        col_terr_idioma = col_terr_por_idioma.get(idioma, {}).get(
            modo_territorio, col_terr
        )

        ctx_formato = {
            "rango": rango,
            "anyo": ultimo_anyo,
            "modo_poblacion": etiqueta_modo,
        }

        col_total = plantillas["nombre_col_total"].format(**ctx_formato)
        col_tasa = plantillas["nombre_col_tasa"].format(**ctx_formato)
        col_pob = plantillas["nombre_col_poblacion"].format(**ctx_formato)

        resultados[idioma] = pd.DataFrame({
            "geometry": df_base["geometry"],
            col_terr_idioma: df_base[col_terr],
            col_tasa: tasa_serie,
            col_total: total_serie,
            col_pob: pob_serie,
        })

    return resultados
