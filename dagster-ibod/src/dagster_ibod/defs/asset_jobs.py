# asset_jobs.py
"""Asset jobs para actualizar directamente un proyecto u otro."""

import dagster as dg

PROYECTOS = [
    "generico",
    "espanya",
    "catalunya",
    "lleida",
    "santa_coloma",
    "tenerife",
    "icd",
    "reus",
]

ASSET_JOBS_DXVXM = [
    dg.define_asset_job(
        name=f"asset_job_proyecto_{proyecto}",
        selection=(
            dg.AssetSelection.tag(key=proyecto, value="")   # Todos los assets de este proyecto
            .required_multi_asset_neighbors()               # Sus posibles otros assets en multi_asset
            .upstream()                                     # Sus dependencias anteriores
        )
    )
    for proyecto in PROYECTOS
]

    # TODO: ver como lo hago para que los genericos no sean diferentes