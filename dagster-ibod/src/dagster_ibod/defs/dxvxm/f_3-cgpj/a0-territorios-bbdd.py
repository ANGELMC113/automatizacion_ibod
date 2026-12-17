# f_3: Estadística Judicial, Poder Judicial España
# d_0: Desagregaciones territoriales de la BBDD del CGPJ

# Dependencias _________________________________________________________________________________________________

import dagster as dg
import duckdb
import pandas as pd
import re

from bs4 import BeautifulSoup
from typing import Generator, Sequence

from dagster_ibod.asset_imports import *


# Descarga manual ______________________________________________________________________________________________

PATH_INPUT_HTML = PATH_DATA_DXVXD_INPUT_PEMANENTE / "bbdd_cgpj"

def load_html_file(path: Path, encoding: str = "utf-8") -> str:
    """Lee un archivo HTML y lo devuelve como string."""
    if not path.is_file():
        raise FileNotFoundError(f"HTML file not found: {path}")
    return path.read_text(encoding=encoding)

def parse_select_options(html: str) -> dict[str, str]:
    """Parsea los IDs y nombres de los territorios de la BBDD del CGPJ."""
    soup = BeautifulSoup(html, "html.parser")
    return {
        option["value"]: re.sub(r"\s+'", "'", option.get_text(strip=True))
        for option in soup.find_all("option")
        if option.has_attr("value")
    }

@dg.asset(
    tags={
        "proyecto": "generico",
        "codigo": "f_3_d_0_1",
        "idioma": "esp",
    },
)
def territorios_bbdd_cgpj(context: dg.AssetExecutionContext) -> dg.Output:
    """
    Lee los HTML con los territorios y códigos de la BBDD del CGPJ.
    Solo se deben actualizar los HTML si hay errores más tarde.
    """
    try:
        ccaa_jvm = parse_select_options(load_html_file(PATH_INPUT_HTML / "ccaa.html"))
        prov_jvm = parse_select_options(load_html_file(PATH_INPUT_HTML / "prov.html"))
        pjud_jvm = parse_select_options(load_html_file(PATH_INPUT_HTML / "pjud.html"))

        # Crear DataFrame a partir de los partidos judiciales
        df_agr_cgpj = pd.DataFrame({ID_PJUD_JVM: list(pjud_jvm),})

        # Añadir códigos internos de la BBDD CGPJ de provincia y CCAA ------------------------------------------

        # Códigos cortos a partir del partido judicial
        df_agr_cgpj[ID_PROV_JVM] = df_agr_cgpj[ID_PJUD_JVM].str[:4]
        df_agr_cgpj[ID_CCAA_JVM] = df_agr_cgpj[ID_PJUD_JVM].str[:2]

        # Códigos largos a partir de la unión
        df_agr_cgpj[ID_PROV_JVM] = df_agr_cgpj[ID_PROV_JVM].map({
            code[:4]: code
            for code in prov_jvm
        })
        df_agr_cgpj[ID_CCAA_JVM] = df_agr_cgpj[ID_CCAA_JVM].map({
            code[:2]: code
            for code in ccaa_jvm
        })

        # Añadir nombres completos de la BBDD CGPJ -------------------------------------------------------------
        df_agr_cgpj[PJUD_JVM] = df_agr_cgpj[ID_PJUD_JVM].map(pjud_jvm)
        df_agr_cgpj[PROV_JVM] = df_agr_cgpj[ID_PROV_JVM].map(prov_jvm)
        df_agr_cgpj[CCAA_JVM] = df_agr_cgpj[ID_CCAA_JVM].map(ccaa_jvm)

        return exportar_pandas_df(context, df_agr_cgpj)

    except Exception as error:
        return version_antigua(context, error)


# Transformaciones _____________________________________________________________________________________________

@dg.asset(
tags={
    "proyecto": "generico",
    "codigo": "f_3_d_0_2",
    "idioma": "esp",
},
)
def territorios_bbdd_cgpj_cruzado(
    context: dg.AssetExecutionContext,
    territorios_bbdd_cgpj,
    ccaa_prov_pjud
) -> dg.Output:
    """
    Añade nombres estándar a los territorios del CGPJ.
    """
    try:
        # Cargar datos
        df_agr_cgpj = tsv_a_pandas_df(territorios_bbdd_cgpj)
        ccaa_prov_pjud = tsv_a_pandas_df(ccaa_prov_pjud)

        # Calcular códigos estándar

        df_agr_cgpj[COD_CCAA] = pd.to_numeric(
            df_agr_cgpj[ID_CCAA_JVM].astype(str).str.slice(0, 2),
            errors="coerce",
        ).astype("Int64")

        df_agr_cgpj[COD_PROV] = pd.to_numeric(
            df_agr_cgpj[ID_PROV_JVM].astype(str).str.slice(2, 4),
            errors="coerce",
        ).astype("Int64")

        pjud_seq = pd.to_numeric(
            df_agr_cgpj[ID_PJUD_JVM].astype(str).str.slice(4, 6),
            errors="coerce",
        ).astype("Int64")

        df_agr_cgpj[COD_PJUD] = (df_agr_cgpj[COD_PROV] * 100 + pjud_seq).astype("Int64")

        # Poner Ceuta y Melilla en sus propias regiones
        df_agr_cgpj.loc[df_agr_cgpj[COD_PJUD] == 1112, [COD_CCAA, COD_PROV]] = [18, 51]
        df_agr_cgpj.loc[df_agr_cgpj[COD_PJUD] == 2908, [COD_CCAA, COD_PROV]] = [19, 52]

        # Añadir nombres estándar
        
        territorios = ccaa_prov_pjud[[COD_CCAA, CCAA, COD_PROV, PROV, COD_PJUD, PJUD]]

        for col in [COD_CCAA, COD_PROV, COD_PJUD]:
            territorios[col] = pd.to_numeric(
                territorios[col], errors="coerce"
            ).astype("Int64")

        territorios = territorios.drop_duplicates(
            subset=[COD_CCAA, COD_PROV, COD_PJUD]
        )

        df_agr_cgpj = df_agr_cgpj.merge(
            territorios,
            on=[COD_CCAA, COD_PROV, COD_PJUD],
            how="left",
        )

        # Validar que todos los registros hayan obtenido nombres estándar
        sin_mapeo = df_agr_cgpj[
            df_agr_cgpj[[CCAA, PROV, PJUD]].isna().any(axis=1)
        ]
        if not sin_mapeo.empty:
            muestra_ids = sin_mapeo[
                [ID_PJUD_JVM, ID_PROV_JVM, ID_CCAA_JVM, COD_PJUD, COD_PROV, COD_CCAA]
            ].drop_duplicates().head(10).to_dict(orient="records")
            raise ValueError(
                f"Hay {len(sin_mapeo)} filas en df_agr_cgpj sin mapeo en ccaa_prov_pjud. "
                f"Muestra sin mapear: {muestra_ids}"
            )

        return exportar_pandas_df(context, df_agr_cgpj)

    except Exception as error:
        return version_antigua(context, error)