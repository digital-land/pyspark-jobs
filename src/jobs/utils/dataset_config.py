"""Per-dataset processing settings from config's pipeline/dataset-config.csv.

The collection data bucket holds a copy of the config repo under config/, so the
file is read from config/pipeline/dataset-config.csv under the collection data path.

A blank value means the default behaviour. Until config has a setting's column,
callers pass the value from their old hard-coded list as the fallback.
"""

import csv
import logging

from cloudpathlib import AnyPath

logger = logging.getLogger(__name__)

DATASET_CONFIG_PATH = ("config", "pipeline", "dataset-config.csv")


def read_dataset_config(collection_data_path):
    """Return config's dataset-config.csv as {dataset: row}, or {} if it isn't there."""
    path = AnyPath(collection_data_path).joinpath(*DATASET_CONFIG_PATH)
    if not path.exists():
        logger.warning(f"read_dataset_config: {path} not found, using fallbacks")
        return {}
    rows = csv.DictReader(path.read_text().splitlines())
    return {row["dataset"]: row for row in rows}


def dataset_setting(dataset_config, dataset, column, fallback):
    """Return dataset's value in column, or fallback if config doesn't have it yet.

    The fallback is used when the dataset has no row or the file has no such column.
    """
    row = dataset_config.get(dataset)
    if row is None or column not in row:
        return fallback
    return row[column] or ""
