import pytest

from jobs.pipeline.base import PipelineConfig
from jobs.pipeline.entity import EntityPipeline
from jobs.utils.dataset_config import dataset_setting, read_dataset_config


def _write_config(base, text):
    path = base / "config" / "pipeline" / "dataset-config.csv"
    path.parent.mkdir(parents=True)
    path.write_text(text)


def _pipeline(base, dataset):
    return EntityPipeline(
        PipelineConfig(
            spark=None,
            dataset=dataset,
            env="development",
            collection_data_path=str(base),
            parquet_datasets_path="",
        )
    )


CONFIG = (
    "dataset,environment,facts,subdivide-geometry\r\n"
    "title-boundary,production,false,\r\n"
    "flood-risk-zone,production,,true\r\n"
    "conservation-area,production,,\r\n"
)


def test_read_dataset_config_keys_rows_by_dataset(tmp_path):
    _write_config(tmp_path, CONFIG)
    config = read_dataset_config(str(tmp_path))
    assert config["title-boundary"]["facts"] == "false"
    assert config["flood-risk-zone"]["subdivide-geometry"] == "true"


def test_read_dataset_config_without_file_is_empty(tmp_path):
    assert read_dataset_config(str(tmp_path)) == {}


@pytest.mark.parametrize(
    "config, expected",
    [
        ({"a": {"dataset": "a", "facts": "false"}}, "false"),
        ({"a": {"dataset": "a", "facts": ""}}, ""),
        ({"a": {"dataset": "a"}}, "fallback"),
        ({}, "fallback"),
    ],
)
def test_dataset_setting(config, expected):
    assert dataset_setting(config, "a", "facts", "fallback") == expected


@pytest.mark.parametrize(
    "dataset, publishes, subdivides",
    [
        ("title-boundary", False, False),
        ("flood-risk-zone", True, True),
        ("conservation-area", True, False),
        ("not-in-config", True, False),
    ],
)
def test_entity_pipeline_reads_settings_from_config(
    tmp_path, dataset, publishes, subdivides
):
    _write_config(tmp_path, CONFIG)
    pipeline = _pipeline(tmp_path, dataset)
    assert pipeline._publishes_entity_provenance() is publishes
    assert pipeline._subdivides_geometry() is subdivides


def test_config_overrides_old_lists(tmp_path):
    _write_config(
        tmp_path,
        "dataset,environment,facts,subdivide-geometry\n"
        "title-boundary,production,,\n"
        "flood-risk-zone,production,,\n",
    )
    assert _pipeline(tmp_path, "title-boundary")._publishes_entity_provenance()
    assert not _pipeline(tmp_path, "flood-risk-zone")._subdivides_geometry()


@pytest.mark.parametrize(
    "config_text",
    [
        None,  # no config file
        "dataset,environment\ntitle-boundary,production\nflood-risk-zone,production\n",
    ],
)
def test_falls_back_to_old_lists_until_config_has_columns(tmp_path, config_text):
    if config_text is not None:
        _write_config(tmp_path, config_text)
    assert not _pipeline(tmp_path, "title-boundary")._publishes_entity_provenance()
    assert _pipeline(tmp_path, "flood-risk-zone")._subdivides_geometry()
    assert _pipeline(tmp_path, "conservation-area")._publishes_entity_provenance()
    assert not _pipeline(tmp_path, "conservation-area")._subdivides_geometry()
