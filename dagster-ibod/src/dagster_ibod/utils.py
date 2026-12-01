# utils.py
"""Funciones transversales."""

# Para ejecutar este archivo, hay que usar:
    # python -m dagster_ibod.src.dagster_ibod.utils

import dagster as dg
import hashlib
import pandas as pd

from collections.abc import Generator, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .config import *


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

    - Un nombre único, asignado en el código.
        Por ahora, es "invisible", pero se puede añadir al nombre del archivo.

    - Un ámbito, asignado en defs.yaml dentro de cada ámbito.

- Además, cualquier dataset puede tener más metadatos. Se recomienda poner:
    - "visualizaciones", en caso de que el dataset se pueda subir a Flourish para múltiples visualizaciones.

Más abajo se determina el formato que pueden tener los metadatos y las posibles claves y valores.

De esta forma, un dataset se almacena en:
- Una carpeta de output por ámbito:
    dagster-ibod/data/ambito/output/
- Una subcarpeta por dataset y un archivo por versión:
    identificador/identificador-timestamp.tsv

Siendo el identificador ambito-proyecto-codigo-idioma

Se recomienda mirar el archivo assets_feminicidios para ver cómo se definen los assets y los metadatos.

"""
# Errores custom _______________________________________________________________________________________________

class VersionAntiguaNoEncontradaError(FileNotFoundError):
    """No existe ninguna versión CSV anterior para el asset."""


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
    Se puede usar como versión, pero hay riesgo de colisión
    (2 DataFrames diferentes pueden llegar a tener el mismo hash).
    """
    # Lo importante de este hash es que si se da el mismo DataFrame, se de el mismo hash, para
        # no marcar como desincronizados DataFrames que en realidad no han cambiado.
    # Se asume el riesgo de que se marquen como no sincronizados y en realidad haya habido un cambio.

    # Include column names, index and values
    hashed = pd.util.hash_pandas_object(
        df,
        index=True
    ).values.tobytes()

    # Include column metadata
    metadata = str((list(df.columns), list(df.dtypes)))

    return hashlib.sha256(metadata.encode() + hashed).hexdigest()


def _get_asset_key(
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


def _enriched_output(
    context: dg.AssetExecutionContext,
    df: pd.DataFrame, 
    output_name: Optional[str] = None,
    csv_path: Optional[Path] = None,
    metadata_extra: Optional[Mapping] = None,
    **kwargs
) -> dg.Output:
    """Devuelve un dg.Output con:
    - El DataFrame proporcionado
    - Su hash como data_version
    - Los tags como metadata
    - Una muestra del DataFrame en metadata
    """

    asset_key = _get_asset_key(context, output_name)

    # Obtener tags definidos en AssetOut o en el asset
    tags = context.assets_def.tags_by_key[asset_key]

    code_metadata = context.assets_def.metadata_by_key[asset_key]

    # Añadir metadatos
    metadata = {
        **code_metadata,
        "muestra": dg.MetadataValue.md(df.head(NUMERO_MAXIMO_FILAS_MUESTRA).to_markdown()),
        "tags": dg.MetadataValue.json(tags),
    }

    # Añadir path
    if csv_path is not None:
        metadata["ruta_csv"] = str(csv_path)

    # Añadir URL
    dataset_ckan = code_metadata.get("dataset_ckan")
    if dataset_ckan is not None:
        metadata["url_ckan"] = dg.MetadataValue.url(f"{CKAN_URL}/dataset/{dataset_ckan}")

    # Añadir otros metadatos
    if metadata_extra:
        metadata.update(metadata_extra)

    output_kwargs = {
        "value": df,
        "data_version": dg.DataVersion(dataframe_hash(df)),
        "metadata": metadata,
        **kwargs,
    }

    if output_name is not None:
        output_kwargs["output_name"] = output_name

    return dg.Output(**output_kwargs)


# Generación y subida de archivos ______________________________________________________________________________

def _get_csv_folder(
    context: dg.AssetExecutionContext,
    output_name: Optional[str] = None,
) -> Path:
    """
    Devuelve la carpeta CSV correspondiente al asset.
    No crea la carpeta.
    """
    asset_key = _get_asset_key(context, output_name)

    # Obtener tags definidos en AssetOut o en el asset
    tags = context.assets_def.tags_by_key[asset_key]

    ambito = tags.get("ambito")         # Definida en defs.yaml dentro de cada ambito
    proyecto = tags.get("proyecto")     # Definida en el asset
    codigo = tags.get("codigo")         # Definida en el asset
    idioma = tags.get("idioma")         # Definida en el asset
    
    if not isinstance(ambito, str):
        raise ValueError(
            f"Tag de ámbito no asignada para el asset {asset_key}. "
            'La tag "ambito" es obligatoria. Se debe definir a partir de un archivo defs.yaml.'
        )
    if not isinstance(proyecto, str):
        raise ValueError(
            f"Tag de proyecto inexistente para el asset {asset_key}. "
            'La tag "proyecto" es obligatoria. Se debe definir en el archivo .py.'
        )
    if not isinstance(codigo, str):
        raise ValueError(
            f"Tag de código inexistente para el asset {asset_key}. "
            'La tag "codigo" es obligatoria. Se debe definir en el archivo .py.'
        )
    if not isinstance(idioma, str):
        raise ValueError(
            f"Tag de idioma inexistente para el asset {asset_key}. "
            'La tag "idioma" es obligatoria. Se debe definir en el archivo .py.'
        )

    # Generar nombre del dataset a partir del AssetKey
    nombre = "-".join(asset_key.path)
        # Esto permite que una key sea una lista en lugar de un str

    # Construir identificador
    identificador = f"{ambito}-{proyecto}-{codigo}-{idioma}"
        # TODO: decidir si añadimos "nombre" (el nombre de la función en Python)
        # TODO: decidir cómo organizar las salidas
    folder = PATH_DATA / ambito / "output" / identificador

    return folder


def _get_csv_path(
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


def exportar(
    context: dg.AssetExecutionContext,
    df: pd.DataFrame,
    output_name: Optional[str] = None,
    fix_types: bool = True
) -> dg.Output:
    """Exportar el data_frame de acuerdo con los metadatos del asset. Devuelve un dg.Output.

    Si fix_types no es False, convierte las columnas numéricas de str a float o int (conservando NaNs).

    Metadatos opcionales que se utilizan:
    - exportar_csv
    - nombre_ckan
    - descripcion_ckan
    - copia_seguridad_ckan
    
    - Si exportar_csv = False, no se exporta. Se ignoran el resto de metadatos.
    - Si se dan dataset_ckan y nombre_ckan, se sube al CKAN. Si se da uno pero no el otro, salta un error.
    - Si copia_seguridad_ckan = False, no se hace la copia de seguridad del resource.
    
    - Todos los metadatos son opcionales, pero nombre y descripción son un "todo o nada".
    
    El data_frame se exporta sin índice y separado por tabulador
    (en formato TSV, pero muchas veces se nombra CSV).

    La publicación en el CKAN consiste en 2 pasos:

    1. Reemplazar el resource con el mismo nombre por los nuevos datos.

    2. Crear una copia de esta exportación con este timestamp (solo si copia_seguridad_ckan es True)
    """

    asset_key = _get_asset_key(context, output_name)

    # Obtener metadatos definidos en AssetOut o en el asset
    metadata = context.assets_def.metadata_by_key[asset_key]

    exportar_csv = metadata.get("exportar_csv", True)
    copia_seguridad_ckan = metadata.get("copia_seguridad_ckan", True)

    dataset_ckan = metadata.get("dataset_ckan")
    nombre_ckan = metadata.get("nombre_ckan")
    descripcion_ckan = metadata.get("descripcion_ckan")

    if not isinstance(exportar_csv, bool):
        print("Valor inesperado para el metadato exportar_csv. Ignorando (se exporta a CSV).")
        exportar_csv = True

    # if not isinstance(copia_seguridad_ckan, bool):
    #     print("Valor inesperado para el metadato copia_seguridad_ckan. Ignorando (se hace copia de seguridad).")
    #     copia_seguridad_ckan = True

    # if (nombre_ckan is None) != (dataset_ckan is None):
    #     print("Entre nombre_ckan y dataset_ckan, solo se ha proporcionado una de las dos. Ignorando (no se sube al CKAN)")

    # Arreglar tipos
    if fix_types:
        df = df.copy() # Evitamos cambiar el df original (necesario para dg.multiasset)

        for col in df.select_dtypes(include="object").columns:
            numeric = pd.to_numeric(df[col], errors="coerce")

            if numeric.notna().equals(df[col].notna()):
                df[col] = numeric

    if exportar_csv:
        # Guardar a CSV
        path = _get_csv_path(context, output_name)
        df.to_csv(
            path,
            index=False,
            sep="\t",
            encoding="latin1",
            decimal=',',
            float_format='%.2f'
        )
            # Nota: Flourish no lee correctamente ";". Si se usa tabulador, se debe usar la extensión .tsv.
                # Quizás esto solo le ocurre a plantillas con versiones viejas.

        # if nombre_ckan is not None and dataset_ckan is not None:

        #     # Subir al CKAN

        #     # 1. Reemplazo inplace (o creación si no existe)

        #     # Obtener el dataset y sus recursos
        #     dataset = CKAN.action.package_show(id=dataset_ckan)

        #     # Buscar el recurso existente por nombre
        #     recurso = next(
        #         (
        #             r for r in dataset["resources"]
        #             if r["name"] == nombre_ckan
        #         ),
        #         None
        #     )

        #     if recurso:
        #         # Actualizar recurso existente (inplace)
        #         with open(path, "rb") as f:
        #             CKAN.action.resource_patch(
        #                 id=recurso["id"],
        #                 name=nombre_ckan,
        #                 upload=f,
        #                 description=descripcion_ckan,
        #                 last_modified=datetime.now(timezone.utc).isoformat(),
        #             )

        #     else:
        #         # Crear recurso si todavía no existe
        #         with open(path, "rb") as f:
        #             CKAN.action.resource_create(
        #                 package_id=dataset_ckan,
        #                 name=nombre_ckan,
        #                 upload=f,
        #                 description=descripcion_ckan,
        #             )

        #     if copia_seguridad_ckan:

        #         # 2. Copia de seguridad
        #         CKAN.action.resource_create(
        #             package_id=dataset_ckan,
        #             name=f"{nombre_ckan} - {timestamp_YYYYMMDD_hhmmss()}",
        #             upload=open(path, 'rb'),
        #             description=descripcion_ckan,
        #         )

    return _enriched_output(context, df, output_name, csv_path=path if exportar_csv else None)


def exportar_varios(
    context: dg.AssetExecutionContext,
    dfs: Mapping[str, pd.DataFrame]
) -> Generator[dg.Output, None, None]:
    """Exportar los diversos DataFrames de un contexto."""

    for output_name, df in dfs.items():
        yield exportar(
            context=context,
            df=df,
            output_name=output_name,
        )


def version_antigua(
    context: dg.AssetExecutionContext,
    error: Optional[Exception] = None,
    output_name: Optional[str] = None,
) -> dg.Output:
    """
    Recupera la última versión CSV disponible de un asset.

    Devuelve un dg.Output con los metadatos habituales,
    sin volver a exportar el CSV.
    """

    asset_key = _get_asset_key(context, output_name)
    folder = _get_csv_folder(context, output_name)

    # Buscar versiones anteriores
    archivos = sorted(folder.glob("*.tsv"), reverse=True)

    if not archivos:
        raise VersionAntiguaNoEncontradaError(
            f"No se encontró ninguna versión anterior "
            f"para el asset {asset_key}."
        )

    # Recuperar la versión más reciente
    path = archivos[0]

    # Guardar waning
    if error is not None:
        context.log.warning(
            f"El asset {asset_key} ha encontrado errores.\n"
            f"Se utilizará una versión antigua: {path.name}\n"
            f"Error encontrado: {error!r}"
        )
    
    df = pd.read_csv(path, sep="\t", encoding="latin1", decimal=',')

    return _enriched_output(
        context,
        df,
        output_name,
        path,
        metadata_extra={
            "version_antigua": True,
        },
    )


def versiones_antiguas(
    context: dg.AssetExecutionContext,
    error: Optional[Exception]
) -> Generator[dg.Output, None, None]:
    """
    Recupera las últimas versiones CSV de varios outputs.

    Permite utilizar:
        yield from versiones_antiguas(context, [...])
    """
    output_names = sorted(context.op_execution_context.selected_output_names)

    for output_name in output_names:
        yield version_antigua(
            context,
            error=error,
            output_name=output_name,
        )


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
    if modo_filas not in modos_validos:
        raise SyntaxError(f'Modo de filas no válido: {modo_filas}. El modo puede ser "contiene", "coincide" o "estricto".')

    if modo_columnas not in modos_validos:
        raise SyntaxError(f'Modo de columnas no válido: {modo_columnas}. El modo puede ser "contiene", "coincide" o "estricto".')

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
