# Dataset fuente: AU Administrative unit
# f_11
# d_1

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import geopandas as gpd
import json
import pandas as pd
import requests

from urllib.parse import urljoin

from dagster_ibod.asset_imports import *


# Auxiliar _____________________________________________________________________________________________________

def descargar_datos_ign(nivel: str):
    """Nivel: "estado", "ccaa", "prov" o "muni"."""

    url_nivel_base = "https://inspire.ec.europa.eu/codelist/AdministrativeHierarchyLevel/"

    urls_por_nivel = {
        "estado": f"{url_nivel_base}1stOrder",
        "ccaa": f"{url_nivel_base}2ndOrder",
        "prov": f"{url_nivel_base}3rdOrder",
        "muni": f"{url_nivel_base}4thOrder"
    }

    url_nivel = urls_por_nivel[nivel]

    # Descargar nivel seleccionado CCAA
    features = []
    url = BASE_URL
    params = {
        "f": "json",
        "limit": 1000,
        "filter": f"nationallevel = '{url_nivel}'",
        "filter-lang": "cql-text"
    }

    while url:
        r = requests.get(url, params=params, timeout=180)
        r.raise_for_status()

        data = r.json()
        features.extend(data.get("features", []))

        next_links = [
            link["href"]
            for link in data.get("links", [])
            if link.get("rel") == "next"
        ]

        url = urljoin(url, next_links[0]) if next_links else None
        params = None

    print("Número de elementos descargados:", len(features))

    gdf = gpd.GeoDataFrame.from_features(
        features,
        crs="EPSG:4326"
    )

    return gdf


def procesar_gdf(
    gdf: gpd.GeoDataFrame,
    tolerancia: int,
    distancia: int,
    radio_ciudades_autonomas: int = 0
    ) -> gpd.GeoDataFrame:
    """
    Devuelve el GeoDataFrame procesado:

    1. Selecciona, renombra y estandariza las columnas básicas.
    2. Sustituye Ceuta y Melilla por círculos (si el radio es diferente de 0).
    3. Reduce el nivel de detalle de las geometrías.
    4. Suaviza las líneas.
    """

    # 1. --------------------

    # Selección y renombramiento de columnas
    gdf = gdf[["nameunit", "nationalcode", "geometry", "nationallevelname"]].copy()

    nivel = gdf["nationallevelname"].iloc[0]

    gdf = gdf.rename(columns={
        "nameunit": nivel
    }).drop(columns="nationallevelname")

     # Comprobar que contiene al menos una de las columnas estándar
            # (Se han definido las columnas estándar precisamente con estos nombres)
    assert any(col in {CCAA, PROV, MUNI} for col in gdf.columns), \
        "No columns found in the set"

    crs_original = gdf.crs
    crs_metrico = "EPSG:25830"

    # Proyectar temporalmente
    gdf = gdf.to_crs(crs_metrico)

    # 2. --------------------
    if radio_ciudades_autonomas > 0:
        # Sustituir Ceuta y Melilla por círculos

        mascara = gdf[nivel].isin([
            "Ciudad Autónoma de Ceuta", "Ciudad Autónoma de Melilla",
            "Ceuta", "Melilla"
        ])

        gdf.loc[mascara, "geometry"] = (
            gdf.loc[mascara, "geometry"]
            .centroid
            .buffer(radio_ciudades_autonomas * 1000)
        )

    # 3. --------------------
    # Simplificar geometrías

    gdf["geometry"] = (
        gdf.geometry.simplify(
            tolerance=tolerancia,
            preserve_topology=True
        )
    )

    gdf["geometry"] = (
        gdf.geometry.make_valid()
    )

    # 4. --------------------
    # Suavizar líneas

    gdf["geometry"] = (
        gdf.geometry
        .buffer(-distancia)
        .buffer(distancia)
    )

    # Volver al CRS original
    gdf = gdf.to_crs(crs_original)

    return gdf


# Descarga automática __________________________________________________________________________________________

# Modelados como 3 datasets independientes para que si falla uno se pueda comentar y seguir usando el resto

BASE_URL = "https://api-features.ign.es/collections/administrativeunit/items"
"""API del IGN"""


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_11_d_1_1",
        "idioma": "esp",
    }
)
def geometrias_ccaa(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de las geometrías de CCAA.
    Si falla, devuelve una versión antigua.
    """
    try:
        nivel = "ccaa"

        # Descargar y procesar datos
        gdf = procesar_gdf(
            descargar_datos_ign(nivel),
            TOLERANCIAS[nivel],
            DISTANCIAS[nivel],
            RADIO_CIUDADES_AUTONOMAS
        )

        gdf.insert(
            1, COD_CCAA,
            gdf['nationalcode'].astype(str).str[2:4]
        )

        # Convert GeoDataFrame to regular DataFrame
        df = pd.DataFrame(gdf.drop(columns="geometry"))

        # Add GeoJSON geometry as a string column
        df["geometry"] = gdf.geometry.apply(
            lambda geom: json.dumps(geom.__geo_interface__)
        )
        
        return exportar_pandas_df(context, df)

    except Exception as error:
        return version_antigua(context, error)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_11_d_1_2",
        "idioma": "esp",
    }
)
def geometrias_prov(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de las geometrías de provincias.
    Si falla, devuelve una versión antigua.
    """
    try:
        nivel = "prov"

        # Descargar y procesar datos
        gdf = procesar_gdf(
            descargar_datos_ign(nivel),
            TOLERANCIAS[nivel],
            DISTANCIAS[nivel],
            RADIO_CIUDADES_AUTONOMAS
        )

        gdf.insert(
            1, COD_PROV,
            gdf['nationalcode'].astype(str).str[4:6]
        )

        # Convert GeoDataFrame to regular DataFrame
        df = pd.DataFrame(gdf.drop(columns="geometry"))

        # Add GeoJSON geometry as a string column
        df["geometry"] = gdf.geometry.apply(
            lambda geom: json.dumps(geom.__geo_interface__)
        )
        
        return exportar_pandas_df(context, df)

    except Exception as error:
        return version_antigua(context, error)


@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_11_d_1_3",
        "idioma": "esp",
    }
)
def geometrias_muni(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Descarga de las geometrías de municipios.
    Si falla, devuelve una versión antigua.
    """
    try:
        nivel = "muni"

        # Descargar y procesar datos
        gdf = procesar_gdf(
            descargar_datos_ign(nivel),
            TOLERANCIAS[nivel],
            DISTANCIAS[nivel],
            0 # No cambiar ciudades autónomas por círculos
        )

        gdf.insert(
            1, COD_MUNI,
            gdf['nationalcode'].astype(str).str[6:]
        )

        # Convert GeoDataFrame to regular DataFrame
        df = pd.DataFrame(gdf.drop(columns="geometry"))

        # Add GeoJSON geometry as a string column
        df["geometry"] = gdf.geometry.apply(
            lambda geom: json.dumps(geom.__geo_interface__)
        )
    
        return exportar_pandas_df(context, df)
    
    except Exception as error:
        return version_antigua(context, error)


# Transformaciones _____________________________________________________________________________________________

@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_11_d_1_4",
        "idioma": "esp",
    }
)
def ccaa_prov_muni(
    context: dg.AssetExecutionContext,
    geometrias_ccaa,
    geometrias_prov,
    geometrias_muni,
) -> dg.Output:
    """
    Dataset puente de CCAA, prov y muni.
    Si falla, devuelve una versión antigua.
    Utiliza para la columna CCAA el catálogo definido en catalogo_territorial.py
    """
    try:
        # Cargar datos
        geometrias_ccaa = tsv_a_pandas_df(geometrias_ccaa)
        geometrias_prov = tsv_a_pandas_df(geometrias_prov)
        geometrias_muni = tsv_a_pandas_df(geometrias_muni)

        # Crear DataFrame de municipios con códigos auxiliares

        df_muni = geometrias_muni.drop(columns="geometry").copy()
        del geometrias_muni

        df_muni["nationalcode"] = df_muni["nationalcode"].astype(str)
        df_muni[COD_CCAA] = df_muni["nationalcode"].str[2:4].astype(int)
        df_muni[COD_PROV] = df_muni["nationalcode"].str[4:6].astype(int)

        # Cambiar tipos corrtamente

        df_prov = geometrias_prov.drop(columns=["nationalcode", "geometry"])
        del geometrias_prov
        df_prov[COD_PROV] = df_prov[COD_PROV].astype(int)

        df_ccaa = geometrias_ccaa.drop(columns=["nationalcode", "geometry"])
        del geometrias_ccaa
        df_ccaa[COD_CCAA] = df_ccaa[COD_CCAA].astype(int)
    
        # Unir municipios con provincias y CCAA
        df_completo = (
            df_muni
            .merge(df_prov, on=COD_PROV, how="left")
            .merge(df_ccaa, on=COD_CCAA,how="left")
            .drop(columns=["nationalcode"])
        )[[CCAA, COD_CCAA, PROV, COD_PROV, MUNI, COD_MUNI]]

        # Sustituir nombre de CCAA por el del catálogo en español,
            # manteniendo el original si no existe
        ccaa_ign = df_completo[CCAA]
        df_completo[CCAA] = df_completo[COD_CCAA].map(MAPA_CCAA_ESP).fillna(ccaa_ign)

        return exportar_pandas_df(context, df_completo)

    except Exception as error:
        return version_antigua(context, error)