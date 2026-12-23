# vis_recurrentes.py
"""Funciones para acelerar el cálculo de visualizaciones recurrentes y territoriales."""

import pandas as pd

from typing import Callable, Literal, Optional

from dagster_ibod.catalogo_territorial import *
from dagster_ibod.columns import *


# Literales y constantes _______________________________________________________________________________________

ModoPoblacion = Literal["mujeres", "menores"]

FuncionSerie = Callable[[pd.DataFrame], pd.Series]
"""Función que convierte un pd.DataFrame en una pd.Series."""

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

COD_POR_COL_TERRITORIAL: dict[str, str] = {
    CCAA: COD_CCAA,
    CCAA_CAT: COD_CCAA,
    PROV: COD_PROV,
    PROV_CAT: COD_PROV,
    MUNI: COD_MUNI,
    MUNI_CAT: COD_MUNI,
}
"""Mapea columnas de nombres de territorios a columnas de códigos de territorios."""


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


def _serie_suma_columnas(columnas_valor: Sequence[str]) -> FuncionSerie:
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


# Subset recurrente 1: Series Anuales Territoriales ____________________________________________________________

def series_anuales_territoriales(
    df: pd.DataFrame,
    grupos: Sequence[GrupoTerritorio] | GrupoTerritorio,
    columnas_valor: Sequence[str] | str,
    columnas_categorias: Optional[Sequence[str] | str] = None,
    funcion_serie_anual: Optional[FuncionSerie] = None,
    anyo_inicio: int | None = None,
) -> pd.DataFrame:
    """
    Para cada `GrupoTerritorio`:
    
    1. Agrega (sumando) `columnas_valor` por `ANYO` y `columnas_categorias`. 
    
    2. Aplica `funcion_serie_anual`, que da como resultado una serie anual para ese territorio.

    Luego, une las series anuales en un DataFrame.

    - Si no se pasa `funcion_serie_anual`, se usa la suma de las `columnas_valor` como función.

    - Si se pasa `anyo_inicio`, se filtran los datos para empezar a contar a partir de ese `ANYO`.
    """
    if isinstance(columnas_valor, str):
        columnas_valor = [columnas_valor]
    if isinstance(columnas_categorias, str):
        columnas_categorias = [columnas_categorias]
    if isinstance(grupos, GrupoTerritorio):
        grupos = [grupos]

    aplicar_serie: FuncionSerie = (
        _serie_suma_columnas(columnas_valor) if funcion_serie_anual is None
        else funcion_serie_anual
    )

    kwargs = {
        "df": df,
        "grupos": grupos,
        "columnas_valor": columnas_valor,
        "anyo_inicio": anyo_inicio,
    }
    if columnas_categorias is not None:
        kwargs["columnas_categorias"] = columnas_categorias

    agregados = agregar_por_grupos_territoriales(**kwargs)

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


# Subset recurrente 2: Pivotaje Anual Territorial ______________________________________________________________

def pivotaje_anual_territorial(
    df: pd.DataFrame,
    grupos: Sequence[GrupoTerritorio] | GrupoTerritorio,
    columna_categoria: str,
    columna_valor: str,
    categorias: Sequence[str] | None = None,
    anyo_inicio: int | None = None,
    filtros_fila: dict[str, Sequence[object]] | None = None,
) -> pd.DataFrame:
    """
    Para cada `GrupoTerritorio`:
        
    1. Agrega (sumando) `columna_valor` por `ANYO` y `columna_categoria`. 
    
    2. Pivota las columnas a categorías usando los valores de `columna_valor`,
        lo que da como resultado un dataset para ese territorio.

    Luego, concatena verticalmente los territorios en un DataFrame.

    - Si se pasa `anyo_inicio`, se filtran los datos para empezar a contar a partir de ese `ANYO`.

    - Si se pasan `categorias`, solamente coge estas categorías (eliminando el resto).

    - Si se pasan `filtros_fila`, se emplean para eliminar algunas filas.
    """
    if isinstance(grupos, GrupoTerritorio):
        grupos = [grupos]

    agregados = agregar_por_grupos_territoriales(
        df=df,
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


# Subset recurrente 3: Tasa Territorial ________________________________________________________________________

def _evaluar_funcion(
    agregado: pd.DataFrame,
    funcion_serie: FuncionSerie,
) -> pd.Series:
    """Comprueba que funcion_serie(agregado) devuelve una pd.Series con la longitud correcta de filas.
    Devuelve la serie resultante."""
    resultado = funcion_serie(agregado)

    if not isinstance(resultado, pd.Series):
        raise TypeError(
            f"funcion_serie debe devolver pd.Series, pero se ha recibido {type(resultado).__name__}."
        )

    if len(resultado) != len(agregado) or not resultado.index.equals(agregado.index):
        raise ValueError(
            "El índice o la longitud de la Serie devuelta por funcion_serie "
            "no coincide con el DataFrame agregado."
        )

    return resultado


def tasa_categorica(
    df: pd.DataFrame,
    columna_principal: str,
    columnas_valor: Sequence[str] | str,
    anyo_inicio: Optional[int] = None,
    anyo_fin: Optional[int] = None,
    funcion_serie: Optional[FuncionSerie] = None,
    df_geometrias: Optional[pd.DataFrame] = None,
) -> pd.DataFrame:
    """
    Para cierta variable categórica `columna_principal`:

    1. Si se pasan `anyo_inicio` y/o `anyo_fin`, filtra los valores de `ANYO` al intervalo deseado.
    
    2. Agrega (sumando) `columnas_valor` por categoría de `columna_principal`.
    
    3. Aplica `funcion_serie`, que da como resultado un valor por categoría.

    4. Si se pasa `df_geometrias` y `columna_principal` es un código territorial (COD_CCAA, COD_PROV, COD_MUNI),
        añade la columna `GEOMETRY` con las geometrías de los territorios.

    - Si no se pasa `funcion_serie`, se usa la suma de las `columnas_valor` como función.
    """
    if isinstance(columnas_valor, str):
        columnas_valor = [columnas_valor]

    aplicar_serie: FuncionSerie = (
        _serie_suma_columnas(columnas_valor) if funcion_serie is None
        else funcion_serie
    )

    # 1. Filtrar valores de ANYO
    mascara = pd.Series(True, index=df.index)
    if anyo_inicio is not None:
        mascara &= df[ANYO] >= int(anyo_inicio)
    if anyo_fin is not None:
        mascara &= df[ANYO] <= int(anyo_fin)
    df_work = df[mascara].copy()

    # Asegurar que las columnas_valor son numéricas para la suma
    for col in columnas_valor:
        df_work[col] = pd.to_numeric(df_work[col], errors="coerce").fillna(0)

    # Resolver código territorial antes de agrupar si se van a añadir geometrías
    col_cod: str | None = None
    if df_geometrias is not None:
        if columna_principal not in COD_POR_COL_TERRITORIAL:
            raise ValueError(
                f"Se ha pasado df_geometrias, pero columna_principal={columna_principal!r} "
                f"no es territorial. Esperadas: {tuple(COD_POR_COL_TERRITORIAL)}"
            )
        col_cod = COD_POR_COL_TERRITORIAL[columna_principal]
        for nombre, tabla in (("df", df_work), ("df_geometrias", df_geometrias)):
            if col_cod not in tabla.columns:
                raise ValueError(
                    f"Falta la columna de código {col_cod!r} en {nombre} para unir geometrías."
                )

    # 2. Agrupar
    # Si encontramos col_cod, agregamos por col_terr y col_cod
    claves_grupo = [columna_principal] + ([col_cod] if col_cod is not None else [])
    agregado = (
        df_work.groupby(claves_grupo, as_index=True, dropna=False)[list(columnas_valor)]
        .sum()
        .sort_index()
    )
    # Si está en modo_territorial, 

    # 3. Aplicar función
    serie_calculo = _evaluar_funcion(agregado, aplicar_serie)
    resultado = agregado.reset_index()
    resultado[CALCULO] = serie_calculo.to_numpy()

    # 4. Añadir geometrías por código
    if df_geometrias is not None and col_cod is not None:
        geom = df_geometrias[[col_cod, GEOMETRY]].drop_duplicates(subset=[col_cod])
        resultado = resultado.merge(geom, on=col_cod, how="left")

    return resultado