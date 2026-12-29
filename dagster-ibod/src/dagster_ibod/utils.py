# utils.py
"""Funciones transversales."""

# Para ejecutar este archivo, hay que usar:
    # python -m dagster_ibod.src.dagster_ibod.utils

import dagster as dg
import hashlib
import numpy as np
import pandas as pd
import re
import unicodedata

from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Optional

from dagster_ibod.catalogo_territorial import *
from dagster_ibod.columns import *
from dagster_ibod.config import (
    CKAN, 
    CKAN_URL,
    NUMERO_MAXIMO_FILAS_MUESTRA, 
    PATH_DATA,
    PROYECTOS,
    PROYECTO_GENERICO,
)

# Formato ______________________________________________________________________________________________________

"""
Todo dataset del Dagster tiene que poder identificarse unívocamente con su key.
    Por defecto, esa key es el nombre de la función, puesto en el código.

Todo dataset a exportar en CSV tiene que tener un path:
- Único
- Fácilmente identificable
- Con un timestamp

________________________________________________________________________________________________________________

Se define la siguiente convención:

- Todo dataset debe tener:
    - 3 keys de metadatos obligatorias, que se asignan en el @dg.asset:
        - proyecto (usualmente "generico", "espanya", "caatlunya", "santa_coloma_g", "lleida"...)
        - codigo: corto, no único en general (pero si en conjunto con el ámbito y el proyecto)
        - idioma (usualmente "esp" o "cat")

    - Un nombre único, asignado en el código, con este formato: {codigo}__{nombre}__{idioma}
        - El código es obligatorio (no salta error si no se pone)
        - El idioma es opcional

    - Un ámbito, asignado en defs.yaml dentro de cada ámbito.

- Además, cualquier dataset puede tener más metadatos. Se recomienda poner:
    - "visualizaciones", en caso de que el dataset se pueda subir a Flourish para múltiples visualizaciones.

Más abajo se determina el formato que pueden tener los metadatos y las posibles claves y valores.

De esta forma, un dataset se almacena en:
- Una carpeta de output por ámbito:
    dagster-ibod/data/ambito/output/
- Una subcarpeta por dataset y un archivo por versión:
    identificador/identificador-timestamp.tsv

Siendo el identificador ambito-proyecto-codigo-nombre-idioma
"""
# Errores custom _______________________________________________________________________________________________

class VersionAntiguaNoEncontradaError(FileNotFoundError):
    """No existe ninguna versión CSV anterior para el asset."""

class SchemaMappingError(ValueError):
    """Se lanza cuando no se puede resolver el esquema de salida exigido."""


# Funciones auxiliares _________________________________________________________________________________________

def timestamp_YYYYMMDD_hhmmss() -> str:
    """
    Genera un timestamp en formato YYYYMMDD_hhmmss.
    Ejemplo: "20231027_143055"
    """
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def dataframe_hash(df: pd.DataFrame) -> str:
    """
    Genera un hash para un DataFrame.
    """
    # Include column names, index and values
    hashed = pd.util.hash_pandas_object(
        df,
        index=True
    ).values.tobytes() # type: ignore

    # Include column metadata
    metadata = str((list(df.columns), list(df.dtypes)))

    return hashlib.sha256(metadata.encode() + hashed).hexdigest()


def file_hash(path: Path) -> str:
    """
    Genera el hash sha256 del archivo.
    Se puede usar como versión, aunque haya riesgo de colisión
    (2 archivos diferentes pueden llegar a tener el mismo hash).
    """
    # Lo importante de este hash es que si se da el mismo archivo, se de el mismo hash, para
            # no marcar como desincronizados assets que en realidad no han cambiado.
        # Se asume el riesgo de que se marquen como no sincronizados y en realidad haya habido un cambio.

    # Detalle positivo: si un usuario cambia algo en los datos, el hash cambia.
        # TODO: ver cómo aprovechar esto

    sha256 = hashlib.sha256()

    # Cálculo por chunks de 1 MB
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def get_asset_key(
    context: dg.AssetExecutionContext,
    output_name: Optional[str] = None,
) -> dg.AssetKey:
    """Identifica el asset correspondiente.
    Funciona tanto con @dg.asset como con @dg.multi_asset.
    """
    return (
        context.asset_key_for_output(output_name)
        if output_name is not None
        else context.asset_key
    )


# Traducción ___________________________________________________________________________________________________

Idioma = Literal["esp", "cat"]

TRADUCTOR_ESP_CAT: dict[str, str] = {
    **{datos["esp"]: datos["cat"] for datos in CATALOGO_CCAA.values()},

    "España": "Espanya",
    "Cataluña": "Catalunya",        # Ya está en el catálogo, pero por si acaso
    "Provincia de Lleida": "Província de Lleida",

    # Columnas estándar
    ANYO: ANYO_CAT,
    TERRITORIO: TERRITORIO_CAT,

    CCAA: CCAA_CAT,
    PROV: PROV_CAT,
    MUNI: MUNI_CAT,
    PJUD: PJUD_CAT,

    COD_CCAA: COD_CCAA_CAT,
    COD_PROV: COD_PROV_CAT,
    COD_MUNI: COD_MUNI_CAT,
    COD_PJUD: COD_PJUD_CAT,
}
# Nota: a veces se traducen elementos, y también usan igualmente los nombres de las columnas. Es intencional.

TRADUCTOR_CAT_ESP: dict[str, str] = {v: k for k, v in TRADUCTOR_ESP_CAT.items()} # | {"Extra cat": "Extra esp",}


# CKAN _________________________________________________________________________________________________________

def _gestionar_ckan(
    context: dg.AssetExecutionContext,
    path: Path,
    output_name: Optional[str] = None,
) -> None:
    """Gestiona la subida al CKAN de acuerdo con los metadatos del asset
    definido mediante context y output_name.
    
    Metadatos que se utilizan:
    - dataset_ckan
    - nombre_ckan
    - descripcion_ckan
    - copia_seguridad_ckan
    
    - Si dataset_ckan no se especifica, no se publica nada.
    - Si dataset_ckan se especifica, pero el nombre o a la descripción no, salta un error.
    - Si se dan dataset_ckan y nombre_ckan, se sube al CKAN. Si se da uno pero no el otro, salta un error.
    - Si copia_seguridad_ckan = False, no se hace la copia de seguridad del resource.

    - Todos los metadatos son opcionales, pero dataset_ckan y nombre_ckan son un "todo o nada".

    La publicación en el CKAN consiste en 2 pasos:
    
        1. Reemplazar el resource con el mismo nombre por los nuevos datos.
    
        2. Crear una copia de esta exportación con este timestamp (solo si copia_seguridad_ckan es True)
    """
    # TODO: asegurar que cuando descripcion_ckan es None, no causa problemas en la subida

    asset_key = get_asset_key(context, output_name)

    # Obtener metadatos definidos en AssetOut o en el asset
    metadata = context.assets_def.metadata_by_key[asset_key]
    
    dataset_ckan = metadata.get("dataset_ckan")
    nombre_ckan = metadata.get("nombre_ckan")
    descripcion_ckan = metadata.get("descripcion_ckan")
    copia_seguridad_ckan = metadata.get("copia_seguridad_ckan", True)

    if nombre_ckan is None and dataset_ckan is None:
        return

    if (nombre_ckan is None) != (dataset_ckan is None):
        print(
            "Entre nombre_ckan y dataset_ckan, solo se ha proporcionado una de las dos. "
            "Ignorando (no se sube al CKAN)"
        )
        return

    if not isinstance(copia_seguridad_ckan, bool):
        print("Valor inesperado para el metadato copia_seguridad_ckan. Ignorando (se hace copia de seguridad).")
        copia_seguridad_ckan = True

    # 1. Reemplazo inplace (o creación si no existe)

    # Obtener el dataset y sus recursos
    dataset = CKAN.action.package_show(id=dataset_ckan)

    # Buscar el recurso existente por nombre
    recurso = next(
        (
            r for r in dataset["resources"]
            if r["name"] == nombre_ckan
        ),
        None,
    )

    with path.open("rb") as f:
        if recurso:
            # Actualizar recurso existente (inplace)
            CKAN.action.resource_patch(
                id=recurso["id"],
                name=nombre_ckan,
                upload=f,
                description=descripcion_ckan,
                last_modified=datetime.now(timezone.utc).isoformat(),
            )
        else:
            # Crear recurso si todavía no existe
            CKAN.action.resource_create(
                package_id=dataset_ckan,
                name=nombre_ckan,
                upload=f,
                description=descripcion_ckan,
            )

    
    if copia_seguridad_ckan:

        # 2. Crear copia de seguridad
        with path.open("rb") as f:
            CKAN.action.resource_create(
                package_id=dataset_ckan,
                name=f"{nombre_ckan} - {timestamp_YYYYMMDD_hhmmss()}",
                upload=f,
                description=descripcion_ckan,
            )


# Contrato con el Dagster ______________________________________________________________________________________

def _verify_exported_file(path: Path) -> dict[str, int]:
    """Verify that an exported dataset file exists, is non-empty, and can be read as TSV.

    Intended to run before CKAN upload/management and output metadata generation so
    corrupted or missing exports fail early.

    Args:
        path: Filesystem path to the exported dataset file.

    Returns:
        A dictionary with basic file metrics: ``size_bytes`` (total file size)
        and ``preview_cols`` (column count from the first 5 rows).

    Raises:
        TypeError: If ``path`` is not a ``Path`` instance.
        FileNotFoundError: If ``path`` does not exist or is not a regular file.
        ValueError: If the file is empty, unreadable as UTF-8-BOM TSV, or has no columns.

    Función creada por IA generativa.
    """
    if not isinstance(path, Path):
        raise TypeError(f"Se esperaba como output un Path, pero se ha recibido {type(path).__name__}")
    if not path.exists() or not path.is_file():
        raise FileNotFoundError(f"El archivo que se debía exportar no existe: {path}")

    size_bytes = path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"El archivo exportado está vacío (0 bytes): {path}")

    # Quick readability + format sanity check (matches your TSV/UTF-8-BOM export)
    try:
        preview = pd.read_csv(path, sep="\t", encoding="utf-8-sig", nrows=5)
    except Exception as exc:
        raise ValueError(f"El archivo exportado no se puede leer como TSV: {path}") from exc

    if len(preview.columns) == 0:
        raise ValueError(f"El archivo exportado no tiene columnas: {path}")

    return {"size_bytes": size_bytes, "preview_cols": len(preview.columns)}


def _get_sample_and_n_filas(path: Path) -> tuple[str, int]:
    """Obtiene una muestra del dataset en Markdown y su número de filas."""
    # Es ineficiente, pero garantiza tener el número exacto de filas.
        # Si no se lee el dataset entero, los enters pueden hacer que el número de filas sea incorrecto.
    df = pd.read_csv(path, sep="\t", encoding="utf-8-sig")

    if GEOMETRY in df.columns:
        df[GEOMETRY] = "<geometría>"

    muestra = df.head(NUMERO_MAXIMO_FILAS_MUESTRA).to_markdown(index=False)

    return muestra, len(df)


def enriched_output(
    context: dg.AssetExecutionContext,
    path: Path,
    output_name: Optional[str] = None,
    metadata_extra: Optional[Mapping] = None,
    **kwargs
) -> dg.Output:
    """Gestiona el output y llama a _gestionar_ckan (donde se decide si subir o no el dataset).    

    Devuelve un dg.Output con:
    - El path (relativo a data/) apuntando al dataset guardado o al válido más reciente
    - Su hash como data_version
    - Los tags como metadata
    - Una muestra del dataset en metadata
    """
    file_stats = _verify_exported_file(path)

    _gestionar_ckan(context, path, output_name)

    asset_key = get_asset_key(context, output_name)

    # Obtener tags y metadatos definidos en AssetOut o en el asset
    tags = context.assets_def.tags_by_key[asset_key]
    code_metadata = context.assets_def.metadata_by_key[asset_key]

    # Añadir metadatos
    muestra, n_filas = _get_sample_and_n_filas(path)
    
    metadata = {
        **code_metadata,
        "muestra": dg.MetadataValue.md(muestra),
        "n_filas": str(n_filas),
        "tamanyo_bytes": file_stats["size_bytes"],
        "tags": dg.MetadataValue.json(tags),
        "ruta": str(path)
    }

    # Añadir URL
    dataset_ckan = code_metadata.get("dataset_ckan")
    if dataset_ckan is not None:
        metadata["url_ckan"] = dg.MetadataValue.url(f"{CKAN_URL}/dataset/{dataset_ckan}")

    # Añadir otros metadatos
    if metadata_extra:
        metadata.update(metadata_extra)

    output_kwargs = {
        "value": path.relative_to(PATH_DATA).as_posix(), # Relativo a data/: sirve en cualquier ordenador
        "data_version": dg.DataVersion(file_hash(path)),
        "metadata": metadata,
        **kwargs,
    }

    if output_name is not None:
        output_kwargs["output_name"] = output_name

    return dg.Output(**output_kwargs)


# Paths y versiones ____________________________________________________________________________________________

def _get_csv_folder(
    context: dg.AssetExecutionContext,
    output_name: Optional[str] = None,
) -> Path:
    """
    Devuelve la carpeta CSV correspondiente al asset.
    No crea la carpeta.
    """
    asset_key = get_asset_key(context, output_name)

    # Obtener tags definidos en AssetOut o en el asset
    tags = context.assets_def.tags_by_key[asset_key]

    ambito = tags.get("ambito")         # Definida en defs.yaml dentro de cada ambito
    
    if not isinstance(ambito, str):
        raise ValueError(
            f"Tag de ámbito no asignada para el asset {asset_key}. "
            'La tag "ambito" es obligatoria. Se debe definir a partir de un archivo defs.yaml.'
        )

    # Generar nombre del dataset a partir del AssetKey
    nombre = "-".join(asset_key.path)
        # Esto permite que una key sea una lista en lugar de un str

    # Analizar labels de proyecto
    labels = {tag for tag in tags.keys() if tags[tag] == ""}
    proyectos_encontrados = [label for label in labels if label in PROYECTOS]
    proyecto = proyectos_encontrados[0] if len(proyectos_encontrados) == 1 else PROYECTO_GENERICO

    # Construir identificador
    identificador = f"{ambito}-{proyecto}-{nombre}"
        # TODO: decidir cómo organizar las salidas
    folder = PATH_DATA / ambito / "output" / identificador

    return folder


def get_csv_path(
    context: dg.AssetExecutionContext,
    output_name: Optional[str] = None,
) -> Path:
    """Genera un path CSV a partir del código y nombre del asset.

    Funciona tanto con @dg.asset como con @dg.multi_asset.

    Es necesario que el asset tenga las tags "codigo" y "proyecto".

    Si la carpeta no existe, la crea.
    
    Args:
        context: Contexto de ejecución del asset.
        output_name: Nombre del output en caso de utilizar multi_asset.
    """ 

    folder = _get_csv_folder(context, output_name)

    folder.mkdir(exist_ok=True, parents=True)

    # Generar nombre de archivo
    filename = (
        f"{folder.name}-"
        f"{timestamp_YYYYMMDD_hhmmss()}.tsv"
    )

    return folder / filename


def buscar_version_mas_reciente(
    context: dg.AssetExecutionContext,
    output_name: Optional[str] = None,
) -> Path:
    """
    Encuentra la versión TSV más reciente del asset definido por context y output_name.
    """
    asset_key = get_asset_key(context, output_name)
    folder = _get_csv_folder(context, output_name)

    # Buscar versiones anteriores
    archivos = sorted(folder.glob("*.tsv"), reverse=True)

    if not archivos:
        raise VersionAntiguaNoEncontradaError(
            f"No se encontró ninguna versión anterior "
            f"para el asset {asset_key}."
        )

    return archivos[0]


# Checks _______________________________________________________________________________________________________

def comprobar_esquema(
    df: pd.DataFrame,
    columnas: Optional[list] = None,
    filas: Optional[list] = None,
    modo_columnas: str = "contiene",
    modo_filas: str = "contiene"
) -> None:
    """
    Comprueba que un DataFrame contiene las filas y columnas indicadas.

    Args:
        df: DataFrame a comprobar.
        filas: índices esperados (None para no comprobar).
        columnas: columnas esperadas (None para no comprobar).
        modo_filas: modo de comprobación de filas
        modo_columnas: modo de comprobación de columnas

        Ambos modos pueden ser:
            - "contiene": permite columnas/filas adicionales.
            - "coincide": exige las mismas columnas/filas, sin importar el orden.
            - "estricto": exige las mismas columnas/filas y en el mismo orden.

    Raises:
        ValueError: si el DataFrame no cumple alguna condición
                    o si se indica un modo no válido.
        SyntaxError: si no se pasan filas ni columnas, 
                    pero se piden modos "coincide" o "estricto" en ambas dimensiones.
    """

    modos_validos = {"contiene", "coincide", "estricto"}

    # Comprobar modos
    msg2 = 'El modo puede ser "contiene", "coincide" o "estricto".'
    if modo_filas not in modos_validos:
        raise SyntaxError(f'Modo de filas no válido: {modo_filas}. {msg2}')

    if modo_columnas not in modos_validos:
        raise SyntaxError(f'Modo de columnas no válido: {modo_columnas}. {msg2}')

    # Caso sin sentido
    if all((modo_columnas != "contiene", columnas is None, modo_filas != "contiene", filas is None)):
        raise SyntaxError('No tiene sentido pedir que un DataFrame esté vacío.')

    # Comprobar columnas
    if columnas is not None or modo_columnas != "contiene":
        esperadas = pd.Index(columnas if columnas is not None else [])

        if modo_columnas == "estricto":
            if not df.columns.equals(esperadas):
                raise ValueError("Las columnas no coinciden exactamente o no están ordenadas.")

        elif modo_columnas == "coincide":
            if len(df.columns) != len(esperadas) or not esperadas.isin(df.columns).all():
                raise ValueError("Las columnas no coinciden exactamente.")

        elif modo_columnas == "contiene":
            if not esperadas.isin(df.columns).all():
                raise ValueError(
                    "No se ha encontrado alguna de las columnas necesarias en el DataFrame. "
                    "Es necesario renombrar manualmente las columnas para asegurar que estén estas:\n"
                        f"{columnas}"
                )
            
    # Comprobar filas
    if filas is not None or modo_filas != "contiene":
        esperadas = pd.Index(filas if filas is not None else [])

        if modo_filas == "estricto":
            if not df.index.equals(esperadas):
                raise ValueError("Las filas no coinciden exactamente o no están ordenadas.")

        elif modo_filas == "coincide":
            if len(df.index) != len(esperadas) or not esperadas.isin(df.index).all():
                raise ValueError("Las filas no coinciden exactamente.")

        elif modo_filas == "contiene":
            if not esperadas.isin(df.index).all():
                raise ValueError("Faltan filas en el DataFrame.")


# Intervalos temporales ________________________________________________________________________________________

def obtener_intervalo_anual(fecha_inicio, fecha_fin) -> tuple[int, int]:
    """
    Devuelve los años completos contenidos en un intervalo de fechas.
    """
    anyo_inicio = fecha_inicio.year
    anyo_fin = fecha_fin.year

    if fecha_inicio > fecha_fin:
        raise ValueError("La fecha inicial es posterior a la fecha final.")

    if fecha_inicio != pd.Timestamp(anyo_inicio, 1, 1):
        anyo_inicio += 1

    if fecha_fin != pd.Timestamp(anyo_fin, 12, 31):
        anyo_fin -= 1

    return anyo_inicio, anyo_fin


# Comparación de texto _________________________________________________________________________________________

def text_similarity(a: str, b: str) -> float:
    """Calcula la similitud textual (0.0 a 1.0) entre dos nombres tras normalizarlos."""
    na, nb = normalize_key(a), normalize_key(b)
    # Atajo para evitar cómputo extra si ya son idénticos tras normalizar
    if na == nb:
        return 1.0
    # Ratio de similitud de secuencias basado en SequenceMatcher
    return SequenceMatcher(None, na, nb).ratio()


# Normalización de columnas ____________________________________________________________________________________

def normalize_text(
    text: str,
    *,
    strip: bool = True,
    camel_to_snake: bool = False,
    remove_accents: bool = False,
    lowercase: bool = True,
    alnum_underscores: bool = False,
) -> str:
    """
    Normaliza una cadena aplicando cada paso activado en orden:
    1. `strip`: recorta espacios en blanco de los extremos.
    2. `camel_to_snake`: separa transiciones camelCase / PascalCase con '_'.
    3. `remove_accents`: elimina tildes y diacríticos mediante NFKD.
    4. `lowercase`: convierte el texto a minúsculas.
    5. `alnum_underscores`: sustituye caracteres no alfanuméricos por '_' y recorta '_' extremos.

    Args:
        text: Cadena o valor de entrada a normalizar.
        un booleano para cada paso

    Returns:
        Cadena de texto normalizada.
    """
    value = str(text)

    if strip:
        value = value.strip()

    if camel_to_snake:
        value = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", value)

    if remove_accents:
        value = unicodedata.normalize("NFKD", value)
        value = "".join(ch for ch in value if not unicodedata.combining(ch))

    if lowercase:
        value = value.lower()

    if alnum_underscores:
        value = re.sub(r"[^a-z0-9]+", "_", value).strip("_")

    return value


def normalize_key(text: str) -> str:
    """Normalización estándar para comparar nombres de columnas y alias."""
    return normalize_text(
        text,
        strip=True,
        camel_to_snake=True,
        remove_accents=True,
        lowercase=True,        
        alnum_underscores=True,
    )


# Otras cosas de datos _________________________________________________________________________________________

def valor_maximo_interseccion(
    context: dg.AssetExecutionContext,
    dfs: Sequence[pd.DataFrame],
    columna: str,
    *,
    nombres: Sequence[str] | None = None,
) -> int:
    """
    Devuelve el valor entero más alto presente en la intersección de `columna` entre todos los DataFrames.
    
    Los nombres sirven para identificar los DataFrames.
    """
    if not dfs:
        raise ValueError(f"Se requiere al menos un DataFrame para calcular la intersección en '{columna}'.")

    if nombres is not None and len(nombres) != len(dfs):
        raise ValueError("`nombres` debe tener la misma longitud que `dfs`.")

    # Etiquetas para identificar a los dfs
    etiquetas = list(nombres) if nombres is not None else [f"df_{i}" for i in range(len(dfs))]

    conjuntos_valores: list[set[int]] = []
    for df in dfs:
        if columna not in df.columns:
            raise KeyError(f"La columna '{columna}' no existe en uno de los DataFrames.")
        valores = set(pd.to_numeric(df[columna], errors="coerce").dropna().astype(int))
        conjuntos_valores.append(valores)

    valores_comunes = set.intersection(*conjuntos_valores)
    if not valores_comunes:
        raise ValueError(f"No hay ningún valor en común en '{columna}' entre los DataFrames proporcionados.")

    maximo_comun = int(max(valores_comunes))
    resumen_maximos = ", ".join(
        f"{etiqueta} max: {max(valores) if valores else 'vacío'}"
        for etiqueta, valores in zip(etiquetas, conjuntos_valores)
    )
    context.log.info(f"Valor común más alto en '{columna}': {maximo_comun} ({resumen_maximos})")
    return maximo_comun


def formato_porcentaje_series(
    numerador: pd.Series,
    denominador: pd.Series,
) -> pd.Series:
    """
    Calcula (numerador / denominador) * 100 a partir de dos Series
    y devuelve una nueva Serie formateada como 'XX,XX%' (o '' si no aplica).
    """
    num = pd.to_numeric(numerador, errors="coerce")
    den = pd.to_numeric(denominador, errors="coerce").replace(0, np.nan)
    pct = (num / den) * 100

    return pct.map(lambda v: "" if pd.isna(v) else f"{v:.2f}".replace(".", ",") + "%")