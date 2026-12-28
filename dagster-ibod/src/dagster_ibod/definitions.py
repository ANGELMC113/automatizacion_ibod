# definitions.py

import dagster as dg

from pathlib import Path

from dagster_ibod.config import DEFAULT_EXECUTOR, PROYECTOS


ASSET_JOBS_DXVXM = [
    dg.define_asset_job(
        name=f"asset_job_proyecto_{proyecto}",
        selection=(
            dg.AssetSelection.tag(key=proyecto, value="")   # Todos los assets de este proyecto
            .required_multi_asset_neighbors()               # Sus posibles otros assets en multi_asset
            .upstream()                                     # Sus dependencias anteriores
        ),
    )
    for proyecto in PROYECTOS
]
"""Asset jobs para actualizar directamente un proyecto u otro.

Cuando se actualiza un proyecto, se actualizan sus dependencias y otros assets generados en multi_assets
ejecutados.

Es por eso que se pueden actualizar datasets de otros proyectos."""


@dg.definitions
def defs():
    base_defs = dg.load_from_defs_folder(path_within_project=Path(__file__).parent)
    return dg.Definitions.merge(
        base_defs,
        dg.Definitions(jobs=ASSET_JOBS_DXVXM, executor=DEFAULT_EXECUTOR)
    )
