# definitions.py

from pathlib import Path

from dagster import Definitions, definitions, load_from_defs_folder

from .defs.asset_jobs import ASSET_JOBS_DXVXM


@definitions
def defs():
    base_defs = load_from_defs_folder(path_within_project=Path(__file__).parent)
    return Definitions.merge(base_defs, Definitions(jobs=ASSET_JOBS_DXVXM))
