# f_5: Dades Obertes Catalunya
# d_1 / h_1: Atencions dels Serveis i oficines d'informació i atenció a les dones
    # i Oficines de l’Institut Català de les Dones


# Dependencias _________________________________________________________________________________________________

import calendar
import dagster as dg
import pandas as pd
import re

from dataclasses import dataclass, field
from datetime import date
from typing import Generator, Optional

from dagster_ibod.asset_imports import *
from .utils_doc import query_dades_obertes


# Auxiliar _____________________________________________________________________________________________________

_YEAR_RE = re.compile(r"^(?P<year>\d{4})$")
_SEM_RE = re.compile(
    r"^(?P<year>\d{4})_(?:(?P<s_num>S[12])|(?P<n_sem>[12]S))$",
    re.IGNORECASE,
)
_LEADING_YEAR_RE = re.compile(r"^\s*(\d{4})(?:_(?:S[12]|[12]S))?\s*$", re.IGNORECASE)


def _extract_year(value: str) -> int | None:
    """Extract integer year from 'YYYY' or 'YYYY_S1'/'YYYY_1S'/'YYYY_S2'/'YYYY_2S'."""
    match = _LEADING_YEAR_RE.match(value)
    if not match:
        return None
    return int(match.group(1))


def _period_to_date_bounds(period: str) -> tuple[date, date] | None:
    """Return (start_date, end_date) for 'YYYY' or semester strings like '2025_S1'/'2025_1S'."""
    value = period.strip()

    if m := _YEAR_RE.match(value):
        year = int(m.group("year"))
        return date(year, 1, 1), date(year, 12, 31)

    if m := _SEM_RE.match(value):
        year = int(m.group("year"))
        token = (m.group("s_num") or m.group("n_sem")).upper()
        if token in ("S1", "1S"):
            return date(year, 1, 1), date(year, 6, 30)
        last_day = calendar.monthrange(year, 12)[1]
        return date(year, 7, 1), date(year, 12, last_day)

    return None


def _filter_periods_in_range(
    periods: list[str],
    start_date: pd.Timestamp,
    end_date: pd.Timestamp,
) -> list[str]:
    """Keep periods whose full [start, end] span lies within [start_date, end_date]."""
    selected: list[str] = []
    for raw in periods:
        if not raw:
            continue
        bounds = _period_to_date_bounds(str(raw))
        if bounds is None:
            continue
        p_start, p_end = bounds
        if p_start >= start_date.date() and p_end <= end_date.date():
            selected.append(str(raw))
    return selected


def _escape_soql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def load_filtered_dataset(
    codigo_dataset: str,
    start_date: pd.Timestamp = FECHA_INICIO_ACTUALIZACION,
    end_date: pd.Timestamp = FECHA_FIN_ACTUALIZACION
) -> Optional[str]:
    """
    Intenta generar la condición que permite descargar solo los años en el intervalo de interés.
    """
    distinct_df = query_dades_obertes(codigo_dataset, "SELECT DISTINCT Any")
    if distinct_df.empty or "Any" not in distinct_df.columns:
        raise ValueError("'SELECT DISTINCT Any' ha dado un dataframe sin la columna 'Any'.")

    candidate_values = distinct_df["Any"].dropna().astype(str).unique().tolist()
    matching_values = _filter_periods_in_range(candidate_values, start_date, end_date)

    if not matching_values:
        return None

    in_clause = ", ".join(_escape_soql_literal(v) for v in matching_values)
    condition = f"Any IN ({in_clause})"
    return condition


# Descarga automática __________________________________________________________________________________________

CODIGO_DATASET = "imk8-b6zj"

COLUMNAS_NECESARIAS = [
    AMBIT_CAT, COMARCA,
    SIAD, SEXO_CAT, ATENCIO, DETECCIO_VM,
    EDAD_CAT, NIVELL_FORMACIO, SITUACIO_ECONOMICA, TIPUS_FAMILIA, 
    ESTAT_CIVIL, SITUACIO_LABORAL, LLOC_NAIXEMENT,
    SERVEI
]

SPECS_COLUMNAS_NECESARIAS: list[SimpleColumnSpec] = [
    SimpleColumnSpec(
        name=ANYO_CAT,
        kind="str",
        aliases=("Any", "any")
    )
] + [COLUMNS_SPECS[columna] for columna in COLUMNAS_NECESARIAS]


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_d_1_1",
        "idioma": "cat",
    },
)
def descargar_registro_siad(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga del registro de los SIAD.
    """    
    # Búsqueda de intervalos temporales
    try:
        condicion = load_filtered_dataset(CODIGO_DATASET)
        if condicion is not None:
            df = query_dades_obertes(CODIGO_DATASET, f"SELECT * WHERE {condicion} LIMIT 10000000")
        else:
            df = pd.DataFrame()
    except Exception as exc:
        context.log.warning(
            f"No se ha podido construir el filtro a partir de 'Any' ({exc}); descargando sin filtrar."
        )
        # Intentar descargar primero y filtrar después
        df = query_dades_obertes(CODIGO_DATASET, "SELECT * LIMIT 10000000")

    # Limpieza de NaNs + schema matching
    df = limpieza_inicial(df, SPECS_COLUMNAS_NECESARIAS)

    # Mapear 'YYYY', 'YYYY_S1'/'YYYY_1S', y 'YYYY_S2'/'YYYY_2S' al año entero base
    years = df[ANYO_CAT].map(_extract_year)
    df = df.loc[years.notna()].copy()
    df[ANYO_CAT] = years.loc[years.notna()].astype("int64")

    # Alternativamente, nos podríamos quedar solo con los años enteros.
    # Coger años enteros ----------

    # Convertir a numérico; los valores no válidos pasan a NaN
    # df[ANYO_CAT] = pd.to_numeric(df[ANYO_CAT], errors="coerce")

    # # Borrar filas con NaN en año
    # df = df.dropna(subset=[ANYO_CAT])

    # # Pasar a int64
    # df[ANYO_CAT] = df[ANYO_CAT].astype("int64")
    # ----------

    # Ordenar
    df = df.sort_values([ANYO_CAT, *COLUMNAS_NECESARIAS])
    
    return exportar_pandas_df(context, df)


MAPA_COMARCA_SIAD_A_TERRITORIAL: dict[str, str] = {
    "Conselh Generau d'Aran": "Aran",
}

@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_d_1_2",
        "idioma": "cat",
    },
)
def registro_siad_cruzado(
    context: dg.AssetExecutionContext,
    descargar_registro_siad,
    prov_ambi_coma_muni
) -> dg.Output:
    """
    Cruce del registro de los SIAD con el dataset de comarcas, ámbitos y provincias.
    Añade códigos para los 3 territorios y añade las provincias.
    """    
    # Cargar datos
    df = tsv_a_pandas_df(descargar_registro_siad)
    df_territorial = tsv_a_pandas_df(prov_ambi_coma_muni)

    # Normalizar COMARCA en df antes del cruce
    df[COMARCA] = df[COMARCA].replace(MAPA_COMARCA_SIAD_A_TERRITORIAL)

    # Evitar duplicados en la tabla territorial al cruzar por COMARCA y AMBIT_CAT
    cols_territorial = [
        PROV_CAT, COD_PROV_CAT,
        AMBIT_CAT, COD_AMBIT_CAT,
        COMARCA, COD_COMARCA_CAT,
    ]
    df_terr_unicos = df_territorial[cols_territorial].drop_duplicates().copy()

    # Cruzar por COMARCA y AMBIT_CAT conservando los valores mapeados de df_territorial
    df = df.merge(
        df_terr_unicos,
        on=[COMARCA, AMBIT_CAT],
        how="left",
        indicator="_merge_terr",
    )

    # Dar error si algún territorio se queda sin mapeo
    sin_mapeo = df[df["_merge_terr"] != "both"]
    if not sin_mapeo.empty:
        parejas_sin_mapeo = (sin_mapeo[[COMARCA, AMBIT_CAT]].drop_duplicates().to_dict("records"))
        raise ValueError(
            f"Hay {len(sin_mapeo)} filas en registro_siad sin mapeo territorial "
            f"en (COMARCA, AMBIT_CAT): {parejas_sin_mapeo}"
        )

    df = df.drop(columns=["_merge_terr"])

    # Reordenar columnas
    cols_iniciales = [ANYO_CAT, PROV_CAT]
    cols_finales = [COD_PROV_CAT, COD_AMBIT_CAT, COD_COMARCA_CAT]
    cols_intermedias = [c for c in df.columns if c not in (cols_iniciales + cols_finales)]
    df = df[[*cols_iniciales, *cols_intermedias, *cols_finales]]
    
    return exportar_pandas_df(context, df)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_5_h_1",
        "idioma": "cat",
    },
)
def registro_siad_historico(
    context: dg.AssetExecutionContext,
    registro_siad_cruzado,
) -> dg.Output:
    """
    Actualizar dataset histórico del registro de los SIAD.
    """
    # Añadir nuevos datos al histrórico
    df = actualizar_historico(context, registro_siad_cruzado)

    # Ordenar
    df = df.sort_values([ANYO_CAT, *COLUMNAS_NECESARIAS])

    return exportar_pandas_df(context, df)


# Visualizaciones ______________________________________________________________________________________________

ANYO_INICIO_V_1_4 = 2010

@dg.asset(
    tags={
        "proyecto": "catalunya",
        "codigo": "v_1_4",
        "idioma": "cat",
    },
)
def siad_atencions_anuals(
    context: dg.AssetExecutionContext,
    registro_siad_historico,
) -> dg.Output:
    """Dones ateses (primera atenció) anuals a Catalunya des del 2010."""

    nom_indicador = "Dones ateses per VdG"

    # Cargar datos y seleccionar columnas
    df = tsv_a_pandas_df(registro_siad_historico)[[ANYO_CAT, SEXO_CAT, ATENCIO, DETECCIO_VM]]

    # Filtrar
    df = df[
          (df[ANYO_CAT] >= ANYO_INICIO_V_1_4)
        & (df[SEXO_CAT] == "Dones")
        & (df[ATENCIO] == "Primera atenció")
        & (df[DETECCIO_VM] == "Sí")
    ]

    # Agrupar por año
    df = df.groupby(ANYO_CAT).count().reset_index().rename(columns={
        SEXO_CAT: nom_indicador
    })[[ANYO_CAT, nom_indicador]]

    # Dar formato acorrecto a las columnas numéricas
    df[nom_indicador] = pd.to_numeric(
        df[nom_indicador], errors="coerce"
    ).astype("Int64") # Conservamos espacios asignados como NaN para los valores sin definir

    # Lista de años desde 2010 al último año con datos
    all_years = pd.DataFrame({ANYO_CAT: range(ANYO_INICIO_V_1_4, max(df[ANYO_CAT]) + 1)})

    # Fusionar los datos dejando los espacios vacíos de los indefinidos
    df = all_years.merge(df, on=ANYO_CAT, how="left")

    return exportar_pandas_df(context, df)


ANYO_INICIO_LLEIDA = 2019


@dg.multi_asset(
    #group_name="siad_atencions_anuals_aj_lleida",
    outs={
        "esp": dg.AssetOut(
            key="siad_atencions_anuals_aj_lleida_esp",
            tags={
                "proyecto": "lleida",
                "codigo": "v_2_3",
                "idioma": "esp",
            },
        ),
        "cat": dg.AssetOut(
            key="siad_atencions_anuals_aj_lleida_cat",
            tags={
                "proyecto": "lleida",            
                "codigo": "v_2_3",
                "idioma": "cat",
            },
        ),
    },
)
def siad_atencions_anuals_aj_lleida(
    context: dg.AssetExecutionContext,
    registro_siad_historico,
) -> Generator[dg.Output, None, None]:
    """Atencions anuals (primera o altres atencions) a l'Ajuntament de Lleida."""

    nom_indicador = "Atencions a dones"

    # Cargar datos y seleccionar columnas
    df = tsv_a_pandas_df(registro_siad_historico)[[ANYO_CAT, SIAD, SEXO_CAT, ATENCIO]]

    # Filtrar
    df = df[
          (df[ANYO_CAT] >= ANYO_INICIO_LLEIDA)
        & (df[SIAD] == "Ajuntament de Lleida")
        & (df[SEXO_CAT] == "Dones")
    ]

    # Agrupar por año
    df = df.groupby(ANYO_CAT).count().reset_index().rename(columns={
        SEXO_CAT: nom_indicador
    })[[ANYO_CAT, nom_indicador]]

    # Dar formato acorrecto a las columnas numéricas
    df[nom_indicador] = pd.to_numeric(
        df[nom_indicador], errors="coerce"
    ).astype("Int64") # Conservamos espacios asignados como NaN para los valores sin definir

    yield from exportar_varios_pandas_df(context, {
        "esp": df.rename(columns={**TRADUCTOR_CAT_ESP, nom_indicador: "Atenciones a mujeres"}),
        "cat": df,
    })


# Categorías ---------------------------------------------------------------------------------------------------


def _construir_tabla_categorica(
    df: pd.DataFrame,
    col_categoria: str,
    anyo_inicio: int,
    categorias: Optional[list[str]] = None,
    mapeo_categorias: Optional[dict[str, str]] = None      
) -> pd.DataFrame:
    """Construye la tabla anual desde anyo_inicio desglosando df[col_categoria] en columnas,
    previa aplicación de mapeo_categorias.
    No rellena los NaNs con ceros, pero el Flourish los interpreta como tal."""

    # Mapeo si es necesario
    if mapeo_categorias is not None:
        # Mapear variantes antes de agrupar
        df[col_categoria] = df[col_categoria].replace(mapeo_categorias)

    # Conteo por año y categoría
    df_grouped = (
        df.groupby([ANYO_CAT, col_categoria], dropna=False)
        .size()
        .unstack(fill_value=pd.NA)
    )

    # Asegurar el orden exacto de columnas y todos los años desde anyo_inicio
    all_years = range(anyo_inicio, int(df[ANYO_CAT].max()) + 1)
    df_grouped = df_grouped.reindex(index=all_years)

    # Forzar categorías se se han especificado
        # Habrán estas y solo estas
        # Si se crean columnas, se rellenan con NaNs
    if categorias is not None:
        df_grouped = df_grouped.reindex(columns=categorias)

    # Tipar columnas numéricas como Int64 para conservar los NaN como celdas vacías
    for col in df_grouped.columns:
        df_grouped[col] = pd.to_numeric(df_grouped[col], errors="coerce").astype("Int64")

    df_grouped = df_grouped.reset_index().rename(columns={"index": ANYO_CAT})
    df_grouped.columns.name = None
    return df_grouped


def _construir_tabla_categorica_lleida(
    registro_siad_historico: Path,
    col_categoria: str,
    categorias: Optional[list[str]] = None,
    mapeo_categorias: Optional[dict[str, str]] = None
) -> pd.DataFrame:
    """Filtra el dataset y construye la tabla categórica."""

    # Leer datos
    df = tsv_a_pandas_df(registro_siad_historico)[[ANYO_CAT, SIAD, SEXO_CAT, DETECCIO_VM, col_categoria]]

    # Filtro
    df = df[
          (df[ANYO_CAT] >= ANYO_INICIO_LLEIDA)
        & (df[SIAD] == "Ajuntament de Lleida")
        & (df[SEXO_CAT] == "Dones")
        & (df[DETECCIO_VM] == "Sí")
    ]

    return _construir_tabla_categorica(
        df,
        col_categoria,
        ANYO_INICIO_LLEIDA,
        categorias,
        mapeo_categorias
    )
    


CATEGORIAS_EDAD_LLEIDA_CAT = [
    "Menors de 18 anys",
    "De 19 a 29 anys",
    "De 30 a 45 anys",
    "De 46 a 65 anys",
    "Més de 65 anys",
    "No consta",
]

MAPEO_EDAD_LLEIDA_CAT = {
    "Fins a 12 anys": "Menors de 18 anys",
    "De 13 a 18 anys": "Menors de 18 anys",
}

TRADUCTOR_EDAD_CAT_ESP = {
    "Fins a 12 anys": "Hasta 12 años",
    "De 13 a 18 anys": "De 13 a 18 años",
    "Menors de 18 anys": "Menores de 18 años",
    "De 19 a 29 anys": "De 19 a 29 años",
    "De 30 a 45 anys": "De 30 a 45 años",
    "De 46 a 65 anys": "De 46 a 65 años",
    "Més de 65 anys": "Más de 65 años",
    "No consta": "No consta",
}


CATEGORIAS_NIVELL_FORMACIO = [
    "Sense estudis",
    "Estudis primaris",
    "Estudis secundaris",
    "Estudis superiors",
    "No consta",
]

TRADUCTOR_NIVELL_FORMACIO_ESP = {
    "Sense estudis": "Sin estudios",
    "Estudis primaris": "Estudios primarios",
    "Estudis secundaris": "Estudios secundarios",
    "Estudis superiors": "Estudios superiores",
    "No consta": "No consta",
}


CATEGORIAS_SITUACIO_ECONOMICA = [
    "No consta",
    "Ajuts socials",
    "Dependent",
    "Independent",
]

TRADUCTOR_SITUACIO_ECONOMICA_ESP = {
    "No consta": "No consta",
    "Ajuts socials": "Ayudas sociales",
    "Dependent": "Dependiente",
    "Independent": "Independiente",
}


CATEGORIAS_TIPUS_FAMILIA = [
    "Monomarental",
    "Parella amb fills/es",
    "Família extensa",
    "Parella sense fills/es",
    "Unipersonal",
    "Persones sense parentiu",
    "Altres",
    "No consta"
]

MAPEO_TIPUS_FAMILIA_CAT = {
    "Monoparental": "Monomarental",
    "Parella amb fills": "Parella amb fills/es",
    "Parella sense fills": "Parella sense fills/es"
}

TRADUCTOR_TIPUS_FAMILIA_ESP = {
    "Monomarental": "Monomarental",
    "Parella amb fills/es": "Pareja con hijos/as",
    "Família extensa": "Familia extensa",
    "Parella sense fills/es": "Pareja sin hijos/as",
    "Unipersonal": "Unipersonal",
    "Persones sense parentiu": "Personas sin parentesco",
    "Altres": "Otras",
    "No consta": "No consta",

}


CATEGORIAS_ESTAT_CIVIL = [
    "Soltera",
    "Casada",
    "Parella de fet",
    "Separada de fet",
    "Divorciada",
    "Vídua",
    "No consta",
]

TRADUCTOR_ESTAT_CIVIL_ESP = {
    "Soltera": "Soltera",
    "Casada": "Casada",
    "Parella de fet": "Pareja de hecho",
    "Separada de fet": "Separada de hecho",
    "Divorciada": "Divorciada",
    "Vídua": "Viuda",
    "No consta": "No consta",
}


CATEGORIAS_SITUACIO_LABORAL = [
    "Estudiant",
    "Feina a jornada completa amb contracte",
    "Feina a jornada completa sense contracte",
    "Feina a temps parcial amb contracte",
    "Feina a temps parcial sense contracte",
    "Aturada amb prestació",
    "Aturada sense prestació",
    "Autònoma",
    "Baixa laboral",
    "Jubilada o pensionista",
    "Altres",
    "No consta",
]

TRADUCTOR_SITUACIO_LABORAL_ESP = {
    "Estudiant": "Estudiante",
    "Feina a jornada completa amb contracte": "Trabajo a jornada completa con contrato",
    "Feina a jornada completa sense contracte": "Trabajo a jornada completa sin contrato",
    "Feina a temps parcial amb contracte": "Trabajo a tiempo parcial con contrato",
    "Feina a temps parcial sense contracte": "Trabajo a tiempo parcial sin contrato",
    "Aturada amb prestació": "Parada con prestación",
    "Aturada sense prestació": "Parada sin prestación",
    "Autònoma": "Autónoma",
    "Baixa laboral": "Baja laboral",
    "Jubilada o pensionista": "Jubilada o pensionista",
    "Altres": "Otras",
    "No consta": "No consta",
}


CATEGORIAS_LLOC_NAIXEMENT = [
    "Espanya",
    "Estranger",
]

TRADUCTOR_LLOC_NAIXEMENT_ESP = {
    "Espanya": "España",
    "Estranger": "Extranjero",
}

@dataclass(frozen=True)
class ConfigCategoria:
    nombre_base: str
    codigo: str
    col_categoria: str
    categorias: list[str]
    traductor_esp: dict[str, str]
    mapeo_categorias: dict[str, str] = field(default_factory=dict)


CONFIGS_CATEGORICAS_LLEIDA = [
    ConfigCategoria(
        nombre_base="edat",
        codigo="v_2_4_1",
        col_categoria=EDAD_CAT,
        categorias=CATEGORIAS_EDAD_LLEIDA_CAT,
        traductor_esp=TRADUCTOR_EDAD_CAT_ESP,
        mapeo_categorias=MAPEO_EDAD_LLEIDA_CAT,
    ),
    ConfigCategoria(
        nombre_base="nivell_formacio",
        codigo="v_2_4_2",
        col_categoria=NIVELL_FORMACIO,
        categorias=CATEGORIAS_NIVELL_FORMACIO,
        traductor_esp=TRADUCTOR_NIVELL_FORMACIO_ESP,
    ),
    ConfigCategoria(
        nombre_base="situacio_economica",
        codigo="v_2_4_3",
        col_categoria=SITUACIO_ECONOMICA,
        categorias=CATEGORIAS_SITUACIO_ECONOMICA,
        traductor_esp=TRADUCTOR_SITUACIO_ECONOMICA_ESP,
    ),
    ConfigCategoria(
        nombre_base="tipus_familia",
        codigo="v_2_4_4",
        col_categoria=TIPUS_FAMILIA,
        categorias=CATEGORIAS_TIPUS_FAMILIA,
        traductor_esp=TRADUCTOR_TIPUS_FAMILIA_ESP,
        mapeo_categorias=MAPEO_TIPUS_FAMILIA_CAT,
    ),
    ConfigCategoria(
        nombre_base="estat_civil",
        codigo="v_2_4_5",
        col_categoria=ESTAT_CIVIL,
        categorias=CATEGORIAS_ESTAT_CIVIL,
        traductor_esp=TRADUCTOR_ESTAT_CIVIL_ESP,
    ),
    ConfigCategoria(
        nombre_base="situacio_laboral",
        codigo="v_2_4_6",
        col_categoria=SITUACIO_LABORAL,
        categorias=CATEGORIAS_SITUACIO_LABORAL,
        traductor_esp=TRADUCTOR_SITUACIO_LABORAL_ESP,
    ),
    ConfigCategoria(
        nombre_base="lloc_naixement",
        codigo="v_2_4_7",
        col_categoria=LLOC_NAIXEMENT,
        categorias=CATEGORIAS_LLOC_NAIXEMENT,
        traductor_esp=TRADUCTOR_LLOC_NAIXEMENT_ESP,
    ),
]


def _crear_multi_asset_categorias_siad_lleida(cfg: ConfigCategoria) -> dg.AssetsDefinition:
    @dg.multi_asset(
        name=f"siad_atencions_{cfg.nombre_base}_aj_lleida",
        description=f"Atencions anuals per {cfg.col_categoria} a l'Ajuntament de Lleida",
        outs={
            "esp": dg.AssetOut(
                key=f"siad_atencions_{cfg.nombre_base}_aj_lleida_esp",
                tags={
                    "proyecto": "lleida",
                    "codigo": cfg.codigo,
                    "idioma": "esp"
                },
            ),
            "cat": dg.AssetOut(
                key=f"siad_atencions_{cfg.nombre_base}_aj_lleida_cat",
                tags={
                    "proyecto": "lleida",
                    "codigo": cfg.codigo,
                    "idioma": "cat"
                },
            ),
        },
    )
    def _asset_categorias_siad_territorio(
        context: dg.AssetExecutionContext,
        registro_siad_historico,
    ) -> Generator[dg.Output, None, None]:
        
        df_cat = _construir_tabla_categorica_lleida(
            registro_siad_historico=registro_siad_historico,
            col_categoria=cfg.col_categoria,
            categorias=cfg.categorias,
            mapeo_categorias=cfg.mapeo_categorias or None,
        )

        df_esp = df_cat.rename(columns={**TRADUCTOR_CAT_ESP, **cfg.traductor_esp})

        yield from exportar_varios_pandas_df(
            context, 
            {
                "esp": df_esp,
                "cat": df_cat
            }
        )

    return _asset_categorias_siad_territorio


assets_categoricos_lleida: list[dg.AssetsDefinition] = [
    _crear_multi_asset_categorias_siad_lleida(cfg) for cfg in CONFIGS_CATEGORICAS_LLEIDA
]


ANYO_INICIO_ICD = 2020

def _construir_tabla_categorica_icd(
    registro_siad_historico: Path,
    col_categoria: str,
    categorias: Optional[list[str]] = None,
    mapeo_categorias: Optional[dict[str, str]] = None
) -> pd.DataFrame:
    """Filtra el dataset y construye la tabla categórica."""

    # Leer datos
    df = tsv_a_pandas_df(registro_siad_historico)[[ANYO_CAT, SEXO_CAT, ATENCIO, col_categoria]]

    # Filtro
    df = df[
          (df[ANYO_CAT] >= ANYO_INICIO_ICD)
        & (df[SEXO_CAT] == "Dones")
        #& (df[ATENCIO] == "Primera atenció")
    ]

    return _construir_tabla_categorica(
        df,
        col_categoria,
        ANYO_INICIO_ICD,
        categorias,
        mapeo_categorias
    )


CATEGORIAS_EDAD_CAT = [
    "Fins a 12 anys",
    "De 13 a 18 anys",
    "De 19 a 29 anys",
    "De 30 a 45 anys",
    "De 46 a 65 anys",
    "Més de 65 anys",
    "No consta",
]


CATEGORIAS_SERVEI_ICD = [
    "Primera acollida",
    "Servei d'assessorament jurídic",
    "Servei d'assessorament psicològic",
    "Servei d'informació i assessorament general",
    "No consta",
]

MAPEO_SERVEI = {
    "Servei dinformació i assessorament general": "Servei d'informació i assessorament general",
}

TRADUCTOR_SERVEI_ICD_ESP = {
    "Primera acollida": "Primera acogida",
    "Servei d'assessorament jurídic": "Servicio de asesoramiento jurídico",
    "Servei d'assessorament psicològic": "Servicio de asesoramiento psicológico",
    "Servei d'informació i assessorament general": "Servicio de información y asesoramiento general",
    "No consta": "No consta"
}


CATEGORIAS_SITUACIO_LABORAL_ICD = [
    "A l'atur",
    "Treballa",
    "Treball domèstic no remunerat",
    "Pensionista",
    "Està de baixa",
    "Estudiant",
    "Treballa de forma no remunerada",
    "Altres",
    "No consta",
]

MAPEO_SITUACIO_LABORAL_ICD: dict[str, str] = {
    "Feina a jornada completa amb contracte": "Treballa",
    "Feina a jornada completa sense contracte": "Treballa",
    "Feina a temps parcial amb contracte": "Treballa",
    "Feina a temps parcial sense contracte": "Treballa",
    "Autònoma": "Treballa",
    "Aturada amb prestació": "A l'atur",
    "Aturada sense prestació": "A l'atur",
    "Baixa laboral": "Està de baixa",
    "Jubilada o pensionista": "Pensionista",
}

TRADUCTOR_SITUACIO_LABORAL_ICD_ESP = {
    "A l'atur": "En paro",
    "Treballa": "Trabaja",
    "Treball domèstic no remunerat": "Trabajo doméstico no remunerado",
    "Pensionista": "Pensionista",
    "Està de baixa": "Está de baja",
    "Estudiant": "Estudiante",
    "Treballa de forma no remunerada": "Trabaja de forma no remunerada",
    "Altres": "Otras",
    "No consta": "No consta",
}


CONFIGS_CATEGORICAS_ICD = [
    ConfigCategoria(
        nombre_base="servei",
        codigo="v_5_1",
        col_categoria=SERVEI,
        categorias=CATEGORIAS_SERVEI_ICD,
        traductor_esp=TRADUCTOR_SERVEI_ICD_ESP,
        mapeo_categorias=MAPEO_SERVEI
    ),
    ConfigCategoria(
        nombre_base="edat",
        codigo="v_5_2",
        col_categoria=EDAD_CAT,
        categorias=CATEGORIAS_EDAD_CAT,
        traductor_esp=TRADUCTOR_EDAD_CAT_ESP,
    ),
    ConfigCategoria(
        nombre_base="nivell_formacio",
        codigo="v_5_3",
        col_categoria=NIVELL_FORMACIO,
        categorias=CATEGORIAS_NIVELL_FORMACIO,
        traductor_esp=TRADUCTOR_NIVELL_FORMACIO_ESP,
    ),
    ConfigCategoria(
        nombre_base="situacio_laboral",
        codigo="v_5_4",
        col_categoria=SITUACIO_LABORAL,
        categorias=CATEGORIAS_SITUACIO_LABORAL_ICD,
        traductor_esp=TRADUCTOR_SITUACIO_LABORAL_ICD_ESP,
        mapeo_categorias=MAPEO_SITUACIO_LABORAL_ICD
    ),
]

def _crear_multi_asset_categorias_siad_icd(cfg: ConfigCategoria) -> dg.AssetsDefinition:
    @dg.multi_asset(
        name=f"siad_atencions_{cfg.nombre_base}",
        description=f"Atencions anuals per {cfg.col_categoria}.",
        outs={
            "esp": dg.AssetOut(
                key=f"siad_atencions_{cfg.nombre_base}_esp",
                tags={
                    "proyecto": "icd",
                    "codigo": cfg.codigo,
                    "idioma": "esp"
                },
            ),
            "cat": dg.AssetOut(
                key=f"siad_atencions_{cfg.nombre_base}_cat",
                tags={
                    "proyecto": "icd",
                    "codigo": cfg.codigo,
                    "idioma": "cat"
                },
            ),
        },
    )
    def _asset_categorias_siad_territorio(
        context: dg.AssetExecutionContext,
        registro_siad_historico,
    ) -> Generator[dg.Output, None, None]:
        
        df_cat = _construir_tabla_categorica_icd(
            registro_siad_historico=registro_siad_historico,
            col_categoria=cfg.col_categoria,
            categorias=cfg.categorias,
            mapeo_categorias=cfg.mapeo_categorias or None,
        )

        df_esp = df_cat.rename(columns={**TRADUCTOR_CAT_ESP, **cfg.traductor_esp})

        yield from exportar_varios_pandas_df(
            context, 
            {
                "esp": df_esp,
                "cat": df_cat
            }
        )

    return _asset_categorias_siad_territorio


assets_categoricos_lleida: list[dg.AssetsDefinition] = [
    _crear_multi_asset_categorias_siad_icd(cfg) for cfg in CONFIGS_CATEGORICAS_ICD
]