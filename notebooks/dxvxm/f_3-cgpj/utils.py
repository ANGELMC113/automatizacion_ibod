# utils.py
"""Funciones para los Notebooks del CGPJ."""

import pandas as pd
import requests

from bs4 import BeautifulSoup
from io import BytesIO
from urllib.parse import urljoin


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
    region_level="CCAAJVM",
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
        Aggregation level: 'PJUDJVM', 'PROVJVM', or 'CCAAJVM'.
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
        "PJUDJVM",
        "PROVJVM",
        "CCAAJVM",
    }

    if region_level not in allowed_levels:
        raise ValueError(
            f"Invalid region_level: {region_level}. "
            f"Choose one of {sorted(allowed_levels)}."
        )

    grouping_value = f"gr__{region_level}.agg"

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
        raise RuntimeError(f"Se esperaba una redirección, pero se ha recibido HTTP {post.status_code}. Es posible que los valores de selección de variables hayan cambiado. Se debe revisar con DevTools.")

    # # --------------------------------------------------
    # # 7. Retrieve result table
    # # --------------------------------------------------

    # table_url = urljoin(url, post.headers["Location"])

    # result = session.get(
    #     table_url,
    #     headers={"Referer": url},
    # )

    # result.raise_for_status()

    # # --------------------------------------------------
    # # 8. Parse hierarchical PXWeb table
    # # --------------------------------------------------

    # soup = BeautifulSoup(result.text, "lxml")

    # table = soup.find("table")
    # if table is None:
    #     raise RuntimeError("No HTML table found.")

    # thead = table.find("thead")
    # if thead is None:
    #     raise RuntimeError("No table header found.")

    # column_headers = [
    #     th.get_text(" ", strip=True)
    #     for th in thead.find_all("th")
    # ]

    # body = table.find("tbody")
    # if body is None:
    #     raise RuntimeError("No table body found.")

    # hierarchy = []
    # records = []

    # for tr in body.find_all("tr", recursive=False):

    #     row_headers = tr.find_all("th", recursive=False)
    #     cells = tr.find_all("td", recursive=False)

    #     for th in row_headers:

    #         level_class = next(
    #             (
    #                 cls for cls in th.get("class", [])
    #                 if cls.startswith("layout1-table-stub")
    #                 and cls.replace("layout1-table-stub", "").isdigit()
    #             ),
    #             None
    #         )

    #         if level_class is None:
    #             continue

    #         level = -1 + int(
    #             level_class.replace("layout1-table-stub", "")
    #         )

    #         while len(hierarchy) <= level:
    #             hierarchy.append(None)

    #         hierarchy[level] = th.get_text(" ", strip=True)
    #         hierarchy[level + 1:] = []

    #     # Associate numerical values with column headers
    #     for column_header, td in zip(column_headers, cells):

    #         if "table-data-filled" not in td.get("class", []):
    #             continue

    #         records.append(
    #             hierarchy.copy() + [
    #                 column_header,
    #                 td.get_text(" ", strip=True)
    #             ]
    #         )

    # # Determine the actual number of hierarchical dimensions
    # n_hierarchy = max(
    #     (len(record) - 2 for record in records),
    #     default=0
    # )

    # columns = [
    #     f"variable_{i + 1}"
    #     for i in range(n_hierarchy + 1)
    # ] + ["valor"]

    # df = pd.DataFrame(records, columns=columns)

    # return df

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