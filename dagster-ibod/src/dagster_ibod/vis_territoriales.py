# vis_territoriales.py
"""Funciones para acelerar el cálculo de visualizaciones recurrentes y territoriales."""

import pandas as pd

from typing import Callable, Literal, Optional

from dagster_ibod.catalogo_territorial import *
from dagster_ibod.columns import *


# Literales y constantes _______________________________________________________________________________________

ModoPoblacion = Literal["mujeres", "menores"]

# Callable simple: recibe el DataFrame agregado por ANYO de un territorio
# y devuelve la pd.Series ya calculada y formateada.
TransformSerieFn = Callable[[pd.DataFrame], pd.Series]

COL_TERRITORIO_POR_NIVEL: dict[ModoTerritorio, str] = {
    "CCAA": CCAA,
    "PROV": PROV,
    "PJUD": PJUD,
}

COL_CODIGO_TERRITORIO_POR_NIVEL: dict[ModoTerritorio, str] = {
    "CCAA": COD_CCAA,
    "PROV": COD_PROV,
    "PJUD": COD_PJUD,
}


# Auxiliar _____________________________________________________________________________________________________

def grupos_en_subnivel(
    df: pd.DataFrame,
    codigos_padre: int | Sequence[int],
    nivel_padre: ModoTerritorio,
    subnivel: ModoTerritorio,
) -> list[GrupoTerritorio]:
    """
    Construye un `GrupoTerritorio` por cada entidad de `subnivel` presente en `df`
    dentro del ámbito definido por `codigos_padre` en `nivel_padre`.
    """
    # Asegurar que operamos con un iterable
    cods_filtro = (
        [int(codigos_padre)]
        if isinstance(codigos_padre, int)
        else [int(c) for c in codigos_padre]
    )

    col_cod_padre = COL_CODIGO_TERRITORIO_POR_NIVEL[nivel_padre]
    col_cod_hijo = COL_CODIGO_TERRITORIO_POR_NIVEL[subnivel]
    col_nom_hijo = COL_TERRITORIO_POR_NIVEL[subnivel]

    serie_padre = pd.to_numeric(df[col_cod_padre], errors="coerce").astype("Int64")
    df_filtrado = df[serie_padre.isin(cods_filtro)]

    pares = (
        df_filtrado[[col_cod_hijo, col_nom_hijo]]
        .dropna()
        .drop_duplicates()
    )

    grupos: list[GrupoTerritorio] = []
    for cod_hijo, nombre_hijo in pares.itertuples(index=False):
        cod_int = int(pd.to_numeric(cod_hijo))
        grupos.append(
            GrupoTerritorio(
                nombre=str(nombre_hijo),
                nivel=subnivel,
                codigos=cod_int,
            )
        )

    return sorted(grupos, key=lambda g: g.nombre)


def agregar_por_grupos_territoriales(
    df: pd.DataFrame,
    grupos: Sequence[GrupoTerritorio],
    columnas_valor: Sequence[str],
    anyo_inicio: int | None = None,
    filtros_fila: dict[str, Sequence[object]] | None = None,
    columnas_categorias: Sequence[str] = ()
) -> dict[str, pd.DataFrame]:
    """
    1. Limita desde `anyo_inicio` (si se indica) y aplica filtros opcionales por columna.
    2. Para cada `GrupoTerritorio`, filtra por su nivel (`CCAA`, `PROV`, `PJUD`) y códigos,
       y agrega por `ANYO` sumando `columnas_valor`.
    Devuelve un dict `{nombre_grupo: df_agregado_por_anyo}`.
    """
    df_work = df.copy()
    df_work[ANYO] = pd.to_numeric(df_work[ANYO], errors="coerce").astype("Int64")

    if anyo_inicio is not None:
        df_work = df_work[df_work[ANYO] >= int(anyo_inicio)]

    if filtros_fila:
        for col, permitidos in filtros_fila.items():
            df_work = df_work[df_work[col].isin(permitidos)]

    for col in columnas_valor:
        df_work[col] = pd.to_numeric(df_work[col], errors="coerce").fillna(0)

    cols_agrupar = [ANYO] + list(columnas_categorias)

    series_por_grupo: dict[str, pd.DataFrame] = {}
    for grupo in grupos:
        col_cod = COL_CODIGO_TERRITORIO_POR_NIVEL[grupo.nivel]
        cod_serie = pd.to_numeric(df_work[col_cod], errors="coerce").astype("Int64")
        
        codigos_grupo = (
            [grupo.codigos]
            if isinstance(grupo.codigos, int)
            else [int(c) for c in grupo.codigos]
        )
        df_grupo = df_work[cod_serie.isin(codigos_grupo)]

        agregado = (
            df_grupo.groupby(cols_agrupar, as_index=True)[list(columnas_valor)]
            .sum()
            .sort_index()
        )
        series_por_grupo[grupo.nombre] = agregado

    return series_por_grupo


def _serie_suma_columnas(columnas_valor: Sequence[str]) -> TransformSerieFn:
    """
    Función por defecto: suma los valores de las columnas_valor.
    """
    cols = list(columnas_valor)

    def _fn(df_grupo: pd.DataFrame) -> pd.Series:
        if not cols:
            return pd.Series(0, index=df_grupo.index, dtype="float64")
        # numeric_only=False o sumar columnas seleccionadas directamente
        return df_grupo[cols].sum(axis=1)

    return _fn


# Bar charts de cálculos territoriales _________________________________________________________________________
"""Visualización territorial:

El subconjunto de los datos consiste en el proceso siguiente:

1. Escoger una secuencia de territorios (pueden ser diferentes niveles de la jerarquía).

2. Escoger un cálculo que mapee, año a año, varios valores de columnas determinadas en uno solo,
    aplicable por tanto a varias columnas dando una sola columna como resultado
    (ejemplo: órdenes de protección por habitante, año a año)

3. Para cada territorio, agrupar primero y hacer el cálculo después, año a año.

4. El resultado es una tabla en la que:
    - Cada columna se corresponde con un territorio
    - Cada fila se corresponde con un año
    - Cada valor es ese cálculo para ese año en ese territorio

A nivel gráfico, consiste en un bar chart agrupado o grid de bar charts, en el que:
    - El eje X corresponde al tiempo.
    - El eje Y corresponde al valor.
    - El territorio se corresponde con cada barra en un grupo
        o con uno de los charts que compone el grid.

    - Nota: se podrían emplear otros formatos gráficos sin cambiar el subconjunto.
"""
def construir_tabla_por_territorios(
    df_historico: pd.DataFrame,
    grupos: Sequence[GrupoTerritorio] | GrupoTerritorio,
    columnas_valor: Sequence[str] | str,
    fn_serie: Optional[TransformSerieFn] = None,
    anyo_inicio: int | None = None,
) -> pd.DataFrame:
    """
    Agrega cada `GrupoTerritorio` por ANYO, aplica `fn_serie` a cada DataFrame
    territorial para obtener su serie y las une por ANYO.

    Si no se pasa `fn_serie`, se usa la suma de las columnas_valor.
    """
    if isinstance(columnas_valor, str):
        columnas_valor = [columnas_valor]
    if isinstance(grupos, GrupoTerritorio):
        grupos = [grupos]

    aplicar_serie: TransformSerieFn = (_serie_suma_columnas(columnas_valor) if fn_serie is None else fn_serie)

    agregados = agregar_por_grupos_territoriales(
        df=df_historico,
        grupos=grupos,
        columnas_valor=columnas_valor,
        anyo_inicio=anyo_inicio,
    )

    tabla: pd.DataFrame | None = None
    for grupo in grupos:
        serie = aplicar_serie(agregados[grupo.nombre]).rename(grupo.nombre)
        df_col = serie.to_frame()
        tabla = (
            df_col
            if tabla is None
            else tabla.merge(df_col, left_index=True, right_index=True, how="outer")
        )

    if tabla is None:
        return pd.DataFrame(columns=[ANYO])

    return tabla.sort_index().reset_index()


# Bar charts de unpivot de categoría ___________________________________________________________________________
"""Visualización territorial:

El subconjunto de los datos consiste en el proceso siguiente:

1. Escoger una secuencia de territorios (pueden ser diferentes niveles de la jerarquía).

2. Escoger un cálculo que mapee, año a año, una pareja de columnas categórica + numérica,
    que haga el unpivot devolviendo tantas columnas como categorías.

3. Para cada territorio, agrupar primero, hacer el unpivot después.

4. El resultado es una tabla en la que:
    - Hay una columna para los años, una para los territorios y el resto son una por categoría.
    - Cada fila se corresponde con un año y territorio.
    - Cada valor es el valor numérico inicial para esa categoría, año y territorio.
"""

def construir_tabla_categorias_por_territorios(
    df_historico: pd.DataFrame,
    grupos: Sequence[GrupoTerritorio],
    columna_categoria: str,
    columna_valor: str,
    categorias: Sequence[str] | None = None,
    anyo_inicio: int | None = None,
    filtros_fila: dict[str, Sequence[object]] | None = None,
) -> pd.DataFrame:
    """
    Agrega `columna_valor` por `ANYO` y `columna_categoria` para cada `GrupoTerritorio`
    usando `agregar_por_grupos_territoriales`, pivota las categorías a columnas y
    concatena verticalmente todos los territorios.
    """
    agregados = agregar_por_grupos_territoriales(
        df=df_historico,
        grupos=grupos,
        columnas_valor=[columna_valor],
        anyo_inicio=anyo_inicio,
        filtros_fila=filtros_fila,
        columnas_categorias=[columna_categoria],
    )

    if categorias is not None:
        lista_categorias = list(categorias)
    else:
        cats_vistas: list[str] = []
        for df_agr in agregados.values():
            if not df_agr.empty:
                vals_cat = df_agr.index.get_level_values(columna_categoria)
                for cat in vals_cat.dropna().drop_duplicates():
                    if cat not in lista_categorias if False else cat not in cats_vistas:
                        cats_vistas.append(cat)
        lista_categorias = cats_vistas

    tablas_territorios: list[pd.DataFrame] = []

    for grupo in grupos:
        df_agr = agregados.get(grupo.nombre)

        if df_agr is None or df_agr.empty:
            df_piv = pd.DataFrame(columns=[ANYO, *lista_categorias])
        else:
            df_plano = df_agr.reset_index()
            df_piv = (
                df_plano.pivot(
                    index=ANYO,
                    columns=columna_categoria,
                    values=columna_valor,
                )
                .reindex(columns=lista_categorias, fill_value=0)
                .fillna(0)
                .astype(int)
                .reset_index()
                .sort_values(ANYO, ignore_index=True)
            )

        df_piv.insert(1, TERRITORIO, grupo.nombre)
        tablas_territorios.append(df_piv)

    if not tablas_territorios:
        return pd.DataFrame(columns=[ANYO, TERRITORIO, *lista_categorias])

    return pd.concat(tablas_territorios, ignore_index=True)
