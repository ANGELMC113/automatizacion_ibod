# utils_pdvg.py
"""Funciones para los assets de Estadística Judicial, Poder Judicial España."""

import pandas as pd
import requests

from bs4 import BeautifulSoup
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import BytesIO
from urllib.parse import urljoin

from dagster_ibod.asset_imports import *


def _serialize_form(form) -> list:
    """Devuelve el payload correspondiente."""

    payload = []

    for element in form.find_all(["input", "select", "textarea"]):

        name = element.get("name")

        if not name or element.has_attr("disabled"):
            continue

        if element.name == "input":

            kind = element.get("type", "text").lower()

            if kind in ("submit", "button", "reset", "image"):
                continue

            if kind in ("checkbox", "radio"):
                if not element.has_attr("checked"):
                    continue

            payload.append((
                name,
                element.get("value", "") or ""
            ))

        elif element.name == "select":

            options = element.find_all("option")

            selected = [
                option for option in options
                if option.has_attr("selected")
            ]

            if not selected and not element.has_attr("multiple"):
                selected = options[:1]

            for option in selected:
                if not option.has_attr("disabled"):
                    payload.append((
                        name,
                        option.get("value", "")
                    ))

        elif element.name == "textarea":
            payload.append((name, element.get_text()))

    return payload


def _get_download_option(form, label_text: str) -> tuple[str, str]:
    """Find a radio button by its associated label."""

    for label in form.find_all("label"):
        if label.get_text(" ", strip=True) == label_text:
            input_id = label.get("for")

            radio = form.find(
                "input",
                {"id": input_id, "type": "radio"}
            )

            if radio is not None:
                return radio["name"], radio["value"]

    raise RuntimeError(
        f"Could not find download option: {label_text}"
    )


def get_poder_judicial_data(
    url: str,
    selections: dict[str, list[str]],
    region_level=ID_CCAA_JVM,
) -> pd.DataFrame:
    """
    Scrape a PXWeb table using an aggregated regional classification.

    Parameters
    ----------

    url: str
        URL to the table.

    selections: dict[str, list[str]]
        Dictionary with variables keys and selection values.
    
    region_level : str
        Aggregation level: ID_PJUD_JVM, ID_PROV_JVM, or ID_CCAA_JVM.
    """

    base = "https://www6.poderjudicial.es"

    grouping_name = (
        "ctl00$ContentPlaceHolderMain$VariableSelector1$"
        "VariableSelector1$VariableSelectorValueSelectRepeater$"
        "ctl02$VariableValueSelect$VariableValueSelect$GroupingDropDown"
    )

    prefix = (
        "ctl00$ContentPlaceHolderMain$VariableSelector1$"
        "VariableSelector1$VariableSelectorValueSelectRepeater$"
    )

    session = requests.Session()

    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/158.0.0.0 Safari/537.36"
        ),
        "Accept-Language": "en-US,en;q=0.5",
    })

    # --------------------------------------------------
    # 1. Retrieve selector page
    # --------------------------------------------------

    response = session.get(url)
    response.raise_for_status()

    soup = BeautifulSoup(response.text, "lxml")
    form = soup.find("form")

    if form is None:
        raise RuntimeError("Could not find the PXWeb form.")

    payload = _serialize_form(form)

    # --------------------------------------------------
    # 2. Change regional aggregation level
    # --------------------------------------------------

    allowed_levels = {
        ID_PJUD_JVM,
        ID_PROV_JVM,
        ID_CCAA_JVM,
    }

    if region_level not in allowed_levels:
        raise ValueError(
            f"Invalid region_level: {region_level}. "
            f"Choose one of {sorted(allowed_levels)}."
        )

    grouping_values = {
        ID_PJUD_JVM: "gr__PJUDJVM.agg",
        ID_PROV_JVM: "gr__PROVJVM.agg",
        ID_CCAA_JVM: "gr__CCAAJVM.agg",
    }

    grouping_value = grouping_values[region_level]

    # Verify that the requested aggregation exists
    grouping_select = form.find(
        "select",
        {"name": grouping_name}
    )

    if grouping_select is None:
        raise RuntimeError("Could not find GroupingDropDown.")

    available_levels = {
        option.get("value")
        for option in grouping_select.find_all("option")
    }
    if grouping_value not in available_levels:
        raise ValueError(f"Aggregation {grouping_value} is not available.")

    # Replace the current grouping selection
    payload = [
        (key, value)
        for key, value in payload
        if key != grouping_name
    ]

    payload.append((grouping_name, grouping_value))

    # Trigger the ASP.NET postback
    payload = [
        (key, value)
        for key, value in payload
        if key != "__EVENTTARGET"
    ]

    payload.append((
        "__EVENTTARGET",
        grouping_name.replace("$", "$")
    ))

    payload.append(("__EVENTARGUMENT", ""))

    grouping_response = session.post(
        url,
        data=payload,
        headers={
            "Origin": base,
            "Referer": url,
        },
    )

    grouping_response.raise_for_status()

    # --------------------------------------------------
    # 3. Refresh form state after aggregation postback
    # --------------------------------------------------

    soup = BeautifulSoup(grouping_response.text, "lxml")
    form = soup.find("form")

    if form is None:
        raise RuntimeError("Could not find PXWeb form after changing aggregation.")

    payload = _serialize_form(form)

    # Confirm that the selected grouping was applied
    grouping_select = form.find(
        "select",
        {"name": grouping_name}
    )

    if (
        grouping_select is None
        or not any(
            option.get("value") == grouping_value
            and option.has_attr("selected")
            for option in grouping_select.find_all("option")
        )
    ):
        raise RuntimeError("The requested regional aggregation was not applied.")

    # --------------------------------------------------
    # 4. Apply variable selections
    # --------------------------------------------------

    for control, values in selections.items():

        field_name = (
            prefix + control +
            "$VariableValueSelect$VariableValueSelect$ValuesListBox"
        )

        if isinstance(values, (str, int)):
            values = [values]

        payload = [
            (key, value)
            for key, value in payload
            if key != field_name
        ]

        for value in values:
            payload.append((field_name, str(value)))

    # --------------------------------------------------
    # 5. Extract Continue button
    # --------------------------------------------------

    button = form.find(
        "input",
        {"type": "submit", "value": "Continuar"}
    )

    if button is None:
        raise RuntimeError("Could not find Continue button.")

    payload.append((button["name"], button["value"]))

    # --------------------------------------------------
    # 6. Submit selections
    # --------------------------------------------------

    post = session.post(
        url,
        data=payload,
        headers={
            "Origin": base,
            "Referer": url,
        },
        allow_redirects=False,
    )

    if post.status_code not in (301, 302, 303, 307, 308):
        raise RuntimeError(
            f"Se esperaba una redirección, pero se ha recibido HTTP {post.status_code}. "
            "Es posible que los valores de selección de variables hayan cambiado. Se debe revisar con DevTools."
        )

    # --------------------------------------------------
    # 7. Retrieve results page
    # --------------------------------------------------

    table_url = urljoin(url, post.headers["Location"])

    result = session.get(
        table_url,
        headers={"Referer": url},
    )

    result.raise_for_status()

    # --------------------------------------------------
    # 8. Download tab-delimited CSV without headings
    # --------------------------------------------------

    soup = BeautifulSoup(result.text, "lxml")
    form = soup.find("form")

    if form is None:
        raise RuntimeError("Could not find download form.")

    payload = _serialize_form(form)

    save_as_name, download_value = _get_download_option(
        form,
        "Delimitado por tabuladores sin encabezamiento"
    )

    save_button = form.find(
        "input",
        {
            "type": "submit",
            "value": "Guardar"
        }
    )

    if save_button is None:
        raise RuntimeError("Could not find Save button.")

    payload = [
        (key, value)
        for key, value in payload
        if key not in (save_as_name, save_button["name"])
    ]

    payload.append((save_as_name, download_value))
    payload.append((save_button["name"], save_button["value"]))

    download = session.post(
        table_url,
        data=payload,
        headers={
            "Origin": base,
            "Referer": table_url,
        },
    )

    download.raise_for_status()

    # --------------------------------------------------
    # 9. Read CSV
    # --------------------------------------------------

    df = pd.read_csv(
        BytesIO(download.content),
        encoding="latin1",
        sep="\t",
    )

    return df


def get_poder_judicial_data_auto(
    url: str,
    selections: dict,
    region_level: str,
) -> pd.DataFrame:
    """
    Wrapper de get_poder_judicial_data que divide la consulta por años 
    y los descarga en paralelo para evitar timeouts o límites del servidor.
    """
    anyos = selections.get("ctl01")
    if anyos is None:
        raise ValueError("El diccionario 'selections' debe contener una lista no vacía en 'ctl01'.")

    def _fetch_single_year(anyo: int) -> pd.DataFrame:
        # Copia superficial para no mutar el diccionario original entre hilos
        year_selections = selections.copy()
        year_selections["ctl01"] = [anyo]
        return get_poder_judicial_data(url, year_selections, region_level=region_level)

    dfs_by_year: dict[int, pd.DataFrame] = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Mapeamos cada futuro a su año para facilitar la depuración si alguno falla
        future_to_year = {
            executor.submit(_fetch_single_year, anyo): anyo 
            for anyo in anyos
        }
        
        for future in as_completed(future_to_year):
            anyo = future_to_year[future]
            try:
                df_anyo = future.result()
                if df_anyo is not None and not df_anyo.empty:
                    dfs_by_year[anyo] = df_anyo
            except Exception as exc:
                raise RuntimeError(f"Error descargando datos para el año {anyo}") from exc

    # Recorremos en el orden original de ctl01 (tras aplicar filtros)
    dfs = [dfs_by_year[anyo] for anyo in anyos if anyo in dfs_by_year]

    if not dfs:
        return pd.DataFrame()

    return pd.concat(dfs, axis=0, ignore_index=True)


def anyadir_pjud(df: pd.DataFrame, df_territorios: pd.DataFrame) -> pd.DataFrame:
    """
    Añade las columnas df_territorios[PJUD] y df_territorios[COD_PJUD]
    a partir de df[ORGJUD].

    Deveulve df con las 2 nuevas columnas.

    Levanta error si algún territorio se queda sin mapeo.
    """
    sub_pjud = df_territorios[[PJUD_JVM, PJUD, COD_PJUD]].dropna().copy()
    sub_pjud[PJUD_JVM] = sub_pjud[PJUD_JVM].astype(str).str.strip()
    sub_pjud[COD_PJUD] = pd.to_numeric(sub_pjud[COD_PJUD], errors="coerce").astype("Int64")

    pares_por_pjud = sub_pjud.groupby(PJUD_JVM)[[PJUD, COD_PJUD]].nunique()
    ambiguos = pares_por_pjud[
        (pares_por_pjud[PJUD] > 1) | (pares_por_pjud[COD_PJUD] > 1)
    ].index.tolist()
    if ambiguos:
        raise ValueError(
            f"Hay valores ambiguos en {PJUD_JVM} dentro de df_territorios: {ambiguos[:10]}"
        )

    unicos_pjud = sub_pjud.drop_duplicates(subset=[PJUD_JVM]).set_index(PJUD_JVM)
    mapa_pjud = unicos_pjud[PJUD].to_dict()
    mapa_cod_pjud = unicos_pjud[COD_PJUD].to_dict()

    orgjud_limpio = df[ORGJUD].astype(str).str.strip()
    df[PJUD] = orgjud_limpio.map(mapa_pjud)
    df[COD_PJUD] = pd.Series(orgjud_limpio.map(mapa_cod_pjud), index=df.index).astype("Int64")

    # Asegurar que todos los elementos tienen mapeo
    sin_mapeo = df[df[[PJUD, COD_PJUD]].isna().any(axis=1)]
    if not sin_mapeo.empty:
        valores_sin_mapeo = sin_mapeo[ORGJUD].dropna().unique().tolist()[:10]
        raise ValueError(
            f"Hay {len(sin_mapeo)} filas sin mapeo a {PJUD} / {COD_PJUD}. "
            f"Ejemplos en ORGJUD: {valores_sin_mapeo}"
        )

    return df


def procesar_dataset_cgpj(
    path_df_principal: Path,
    territorios_bbdd_cgpj_cruzado: Path,
    specs_columnas_necesarias: list[SimpleColumnSpec],
    fechas_actualizacion: FechasDataset
) -> pd.DataFrame:
    """
    Procesamiento estándar para los datasets del CGPJ:

    1. Limpiar NaNs
    2. Limitar años
    3. Añadir los 3 territorios y códigos estándar
    """
    # Cargar datos
    df = tsv_a_pandas_df(path_df_principal)
    df_territorios = tsv_a_pandas_df(territorios_bbdd_cgpj_cruzado)
    
    # Limpieza de NaNs + schema matching
    df = limpieza_inicial(df, specs_columnas_necesarias)

    # Limitar años al intervalo objetivo
    df = df[df[ANYO].between(*obtener_intervalo_anual(fechas_actualizacion.inicio, fechas_actualizacion.fin))]

    # Estandarizar ORGJUD -> PJUD + COD_PJUD
    df = anyadir_pjud(df, df_territorios)

    # Añadir CCAA, PROV, COD_CCAA, COD_PROV
    df = df.merge(
        df_territorios[[COD_PJUD, CCAA, PROV, COD_CCAA, COD_PROV]].drop_duplicates(),
        how="left",
        on=COD_PJUD,
        validate="many_to_one"
    )

    # Comprobar que todos los PJUD se han mapeado
        # Teniendo en cuenta que se añaden desde el mismo dataset que se ha usado para COD_PJUD,
        # es posible que este código sea redundante.
    if df[COD_PROV].isna().any():
        codigos_sin_mapear = df.loc[df[COD_PROV].isna(), COD_PJUD].unique()
        raise ValueError(f"Códigos COD_PJUD sin mapear: {codigos_sin_mapear.tolist()}")

    return df