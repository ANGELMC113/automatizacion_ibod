# schema_matching.py
"""Clases y funciones relacionadas con el schema matching: mapeo de columnas."""

# Propuesta hecha por Gemini y ajustada

from __future__ import annotations

from dataclasses import dataclass, field
import random
import pandas as pd

from dagster_ibod.columns import *
from dagster_ibod.config import SEED
from dagster_ibod.utils import normalize_key, SchemaMappingError, text_similarity


@dataclass
class MappingResult:
    """Resultado de un schema matching."""

    input_to_target: dict[str, str]
    """Mapea {columna_entrada: columna_salida} para renombrar con df.rename()."""

    target_to_input: dict[str, str]
    """Mapea {columna_salida: columna_entrada} para saber de dónde salió cada campo."""

    passthrough_columns: list[str]
    """Columnas de entrada sobrantes que no se mapearon y se arrastran al concat."""

    audit_log: list[dict[str, object]] = field(default_factory=list)
    """Lista de registros de auditoría; cada registro es un dict."""
        # Estos diccionarios tienen valores de tipos variados y claves str.

    converted_series: dict[str, pd.Series] = field(default_factory=dict)
    """Mapea {columna_salida: serie_convertida} con las series ya transformadas al tipo objetivo.""" 


def _convert_series(
    series: pd.Series,
    target: SimpleColumnSpec,
) -> pd.Series | None:
    """
    Intenta convertir una Series al tipo `target_kind`.

    Devuelve la Series convertida o `None` si no se puede.

    Si no se permiten NaNs, devuelve `None` tanto si los había originalmente como tras la conversión.

    Casos particulares que gestiona:

    """
    target_kind = target.kind
    allow_nans = target.allow_nans

    # Comprobar NaNs al principio
    if not allow_nans and series.isna().any():
        return None

    if target_kind == "any":
        return series
    else:
        # Mapear kind y allow_nans a tipo
        dtype_map: dict[str, Any] = {
            "int": "Int64" if allow_nans else "int64",
            "float": "float64",
            "str": "string",
            "datetime": "datetime64[ns]",
            "bool": "boolean" if allow_nans else "bool",
        }
        target_dtype = dtype_map.get(target_kind)
        if target_dtype is None:
            raise NotImplementedError(
                "target_kind incorrecto pasado a convert_series_kind. "
                f"Pasado: {target_kind}. "
                f"Implementados: {ColumnKind}."
            )

        # Caso "int"
        if target_kind == "int":
            try:
                if pd.api.types.is_float_dtype(series):
                    s_num = series
                else:
                    s_num = pd.to_numeric(series, errors="raise")

                valid = s_num.notna()
                if valid.any() and not ((s_num[valid] % 1) == 0).all():
                    return None

                s = s_num.astype(target_dtype)
            except (ValueError, TypeError):
                return None

        # Otros casos
        else:
            try:
                s = series.astype(target_dtype)
            except (ValueError, TypeError):
                return None

    # Comprobar NaNs al final
    if not allow_nans and s.isna().any():
        return None

    return s


def resolve_simple_mapping(
    df: pd.DataFrame,
    specs: list[SimpleColumnSpec],
    *,
    seed: int = SEED,
) -> MappingResult:
    """
    Resuelve el mapeo de columnas de `df` hacia las especificaciones de salida
    en dos capas: primero alias deterministas en orden y después similitud de texto.

    Reglas principales:
    - En la capa determinista se evalúan los alias de cada `SimpleColumnSpec` en
      orden y se toma la primera columna de entrada libre y compatible en tipo.
    - En la capa de matching se calcula la máxima similitud textual contra el
      nombre canónico y sus alias (siempre que encaje el tipo y supere `min_ratio`),
      se ordenan todos los candidatos de mayor a menor puntuación usando `seed`
      para romper empates de forma reproducible y se asignan evitando reutilizar
      columnas de entrada o destinos ya cubiertos.
    - Al finalizar exige que todas las columnas en `specs` queden asignadas; si
      falta alguna, lanza `SchemaMappingError`. Las columnas de entrada que no se
      usen quedan listadas en `passthrough_columns`.

    Args:
        df: DataFrame de entrada cuyo esquema se quiere mapear.
        specs: Lista ordenada de especificaciones de columnas de salida requeridas.
        seed: Semilla para el generador pseudoaleatorio usado en empates de la capa 2.

    Returns:
        Un `MappingResult` con los diccionarios de renombrado, las columnas
        sobrantes (`passthrough_columns`) y el registro de auditoría (`audit_log`).

    Raises:
        SchemaMappingError: Si alguna columna de salida en `specs` no obtiene una
            columna de entrada válida.
    """
    # Generador local con semilla fija para que cualquier desempate sea reproducible
    rng = random.Random(seed)
    source_cols = list(df.columns)

    # Índice de nombres normalizados -> columna original (conserva la primera si hay colisión)
    norm_to_source: dict[str, str] = {}
    for col in source_cols:
        norm_to_source.setdefault(normalize_key(col), col)

    # Conjuntos/mapas para impedir que una misma columna de entrada o salida se asigne dos veces
    used_sources: set[str] = set()
    target_to_source: dict[str, str] = {}
    converted_by_target: dict[str, pd.Series] = {}
    audit_log: list[dict[str, object]] = []

    # 1. Capa determinista: recorre specs y alias en orden, tomando la 1a coincidencia válida
    unresolved: list[SimpleColumnSpec] = []
    for spec in specs:
        matched_src: str | None = None
        matched_alias: str | None = None

        for alias in spec.aliases:
            src = norm_to_source.get(normalize_key(alias))
            if src is not None and src not in used_sources:
                converted = _convert_series(df[src], spec)
                if converted is not None:
                    matched_src = src
                    matched_alias = alias
                    converted_by_target[spec.name] = converted
                    break  # Detiene en el primer alias válido según prioridad declarada

        if matched_src is not None:
            used_sources.add(matched_src)
            target_to_source[spec.name] = matched_src
            audit_log.append({
                "layer": "deterministic",
                "target": spec.name,
                "source": matched_src,
                "alias": matched_alias,
                "score": 1.0,
            })
        else:
            # Pasa a la capa 2 si ningún alias determinista encajó
            unresolved.append(spec)

    # 2. Capa de texto parecido + compatibilidad de tipo para especificaciones pendientes
    valid_conversions: dict[tuple[str, str], pd.Series] = {}
    candidates: list[tuple[float, float, str, str]] = []
    for spec in unresolved:
        # Compara contra el nombre destino y todos sus alias conocidos
        target_pool = [spec.name, *spec.aliases]
        for src in source_cols:
            if src in used_sources:
                continue
            converted = _convert_series(df[src], spec)
            if converted is None:
                continue
            best_score = max(text_similarity(src, t) for t in target_pool)
            if best_score >= spec.min_ratio:
                valid_conversions[(spec.name, src)] = converted
                # Pequeño ajuste (< 1e-6) con `seed` para ordenar empates exactos de forma determinista
                tie_breaker = rng.uniform(0.0, 1e-6)
                candidates.append(
                    (best_score + tie_breaker, round(best_score, 6), spec.name, src)
                )

    # Prioriza primero las parejas con mayor puntuación global
    candidates.sort(key=lambda item: item[0], reverse=True)

    # Asigna de forma codiciosa respetando unicidad de origen y de destino
        # No tiene por qué encontrar el óptimo global.
    for _, raw_score, name, src in candidates:
        if name in target_to_source or src in used_sources:
            continue
        target_to_source[name] = src
        used_sources.add(src)
        converted_by_target[name] = valid_conversions[(name, src)]
        audit_log.append({
            "layer": "text_match",
            "target": name,
            "source": src,
            "score": raw_score,
        })

    # Valida que todas las columnas obligatorias de salida hayan quedado cubiertas
    missing = [s.name for s in specs if s.name not in target_to_source]
    if missing:
        raise SchemaMappingError(f"Faltan columnas obligatorias en entrada: {missing}")

    # Construye el diccionario inverso para df.rename() y recoge las columnas no mapeadas
    input_to_target = {src: tgt for tgt, src in target_to_source.items()}
    passthrough_columns = [col for col in source_cols if col not in used_sources]

    return MappingResult(
        input_to_target=input_to_target,
        target_to_input=target_to_source,
        passthrough_columns=passthrough_columns,
        audit_log=audit_log,
        converted_series=converted_by_target,
    )


def append_to_history(
    history_df: pd.DataFrame,
    incoming_df: pd.DataFrame,
    specs: list[SimpleColumnSpec],
    *,
    seed: int = SEED,
) -> tuple[pd.DataFrame, MappingResult]:
    mapping = resolve_simple_mapping(incoming_df, specs, seed=seed)
    renamed = incoming_df.rename(columns=mapping.input_to_target)
    merged = pd.concat([history_df, renamed], ignore_index=True, sort=False)
    return merged, mapping


def apply_schema_mapping(
    df: pd.DataFrame,
    specs: list[SimpleColumnSpec],
    *,
    seed: int = SEED,
) -> tuple[pd.DataFrame, MappingResult]:
    """
    Aplica schema matching, filtra a las columnas objetivo en orden de `specs`
    y renombra las columnas de entrada a `name`.
    """
    mapping = resolve_simple_mapping(df, specs, seed=seed)

    # Mantiene el orden exacto definido en `specs` y toma la columna origen de cada target
    out = pd.DataFrame(
        {
            spec.name: mapping.converted_series[spec.name]
            for spec in specs
        },
        index=df.index,
    )
    return out, mapping
