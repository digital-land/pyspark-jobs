"""Integration tests for EntityPipeline recording what it assembled a dataset from.

Uses a real Spark session and the local filesystem; Postgres and the download
files are mocked, as in test_entity.py.
"""

import hashlib
import os
import shutil
from pathlib import Path

import pytest

from jobs.pipeline.base import PipelineConfig
from jobs.pipeline.entity import EntityPipeline

from ._test_helpers import write_csv, write_parquet

DATASET = "test-dataset"

TRANSFORMED_COLUMNS = [
    "entity",
    "field",
    "value",
    "entry-date",
    "entry-number",
    "priority",
    "end-date",
    "start-date",
    "fact",
    "reference-entity",
    "resource",
]


def _transformed_row(entity, field, value, resource):
    return {
        "entity": entity,
        "field": field,
        "value": value,
        "entry-date": "2024-01-15",
        "entry-number": "1",
        "priority": "1",
        "end-date": "",
        "start-date": "",
        "fact": f"fact-{entity}-{field}",
        "reference-entity": "",
        "resource": resource,
    }


TRANSFORMED_ROWS = [
    _transformed_row("1001", "reference", "REF-001", "res-001"),
    _transformed_row("1001", "organisation", "local-authority:ABC", "res-001"),
    _transformed_row("1002", "reference", "REF-002", "res-002"),
    _transformed_row("1002", "organisation", "local-authority:DEF", "res-002"),
]

RESOURCE_ROWS = [
    {
        "resource": "res-001",
        "datasets": DATASET,
        "start-date": "2024-01-01",
        "end-date": "",
    },
    {
        "resource": "res-002",
        "datasets": f"other-dataset;{DATASET}",
        "start-date": "2024-02-01",
        "end-date": "2024-06-01",
    },
    {
        "resource": "res-gone",
        "datasets": DATASET,
        "start-date": "2023-01-01",
        "end-date": "",
    },
    {
        "resource": "res-not-transformed",
        "datasets": DATASET,
        "start-date": "2023-01-01",
        "end-date": "",
    },
    {
        "resource": "res-other",
        "datasets": "other-dataset",
        "start-date": "2023-01-01",
        "end-date": "",
    },
]

ORGANISATION_ROWS = [
    {"organisation": "local-authority:ABC", "entity": "100"},
    {"organisation": "local-authority:DEF", "entity": "101"},
]

# the layout before transform-version and output-hash were added
OLD_LOG_COLUMNS = [
    "dataset",
    "resource",
    "entity-count",
    "entry-count",
    "line-count",
    "mime-type",
    "internal-path",
    "internal-mime-type",
    "code-version",
    "config-hash",
    "specification-hash",
]

LOG_COLUMNS = OLD_LOG_COLUMNS + [
    "transform-version",
    "organisation-hash",
    "output-hash",
    "output-changed",
    "transform-keys-changed",
]


def _write_transformed(spark, transformed_dir, resources, transformed_rows):
    """Write each resource's rows to {resource}.parquet, as transform does."""
    shutil.rmtree(transformed_dir, ignore_errors=True)
    os.makedirs(transformed_dir)
    for resource in resources:
        part_dir = f"{transformed_dir}-parts"
        rows = [row for row in transformed_rows if row["resource"] == resource]
        write_parquet(spark, part_dir, TRANSFORMED_COLUMNS, rows)
        part = next(Path(part_dir).glob("part-*.parquet"))
        shutil.move(part, os.path.join(transformed_dir, f"{resource}.parquet"))


def _run_pipeline(
    spark,
    tmp_path,
    mocker,
    organisation_rows=ORGANISATION_ROWS,
    transformed=("res-001", "res-002"),
    version="assemble-version",
    transformed_rows=TRANSFORMED_ROWS,
    output_hash="out-1",
):
    base = str(tmp_path)
    collection_dir = os.path.join(base, f"{DATASET}-collection")
    log_dir = os.path.join(collection_dir, "var", "dataset-resource", DATASET)

    _write_transformed(
        spark,
        os.path.join(collection_dir, "transformed", DATASET),
        transformed,
        transformed_rows,
    )
    write_csv(
        os.path.join(base, "organisation-collection", "dataset", "organisation.csv"),
        ["organisation", "entity"],
        organisation_rows,
    )
    write_csv(
        os.path.join(collection_dir, "collection", "resource.csv"),
        ["resource", "datasets", "start-date", "end-date"],
        RESOURCE_ROWS,
    )
    write_csv(
        os.path.join(base, "config", "collection", DATASET, "old-resource.csv"),
        ["old-resource", "status", "resource", "notes"],
        [{"old-resource": "res-gone", "status": "410", "resource": "", "notes": ""}],
    )
    write_csv(
        os.path.join(log_dir, "res-001.csv"),
        LOG_COLUMNS,
        [
            {
                "dataset": DATASET,
                "resource": "res-001",
                "transform-version": "tv-1",
                "output-hash": output_hash,
            }
        ],
    )
    write_csv(
        os.path.join(log_dir, "res-002.csv"),
        OLD_LOG_COLUMNS,
        [{"dataset": DATASET, "resource": "res-002", "specification-hash": "spec"}],
    )

    mocker.patch(
        "jobs.transform.entity_transformer.get_dataset_typology",
        return_value="geography",
    )
    consumer_df = mocker.MagicMock()
    consumer_df.columns = []
    consumer_df.count.return_value = 0
    consumer_df.toLocalIterator.return_value = iter([])
    consumer_df.repartition.return_value.toLocalIterator.return_value = iter([])
    mocker.patch("jobs.pipeline.entity.flatten_json_column", return_value=consumer_df)
    mocker.patch("jobs.pipeline.entity.ensure_schema_fields", return_value=consumer_df)
    mocker.patch("jobs.pipeline.entity.write_dataframe_to_postgres_jdbc")
    mocker.patch("jobs.pipeline.entity.EntityPipeline._write_single_parquet")
    mocker.patch("jobs.pipeline.entity.EntityPipeline._write_entity_provenance")
    mocker.patch("jobs.pipeline.entity.assemble_version", return_value=version)

    parquet_base = os.path.join(base, "parquet-output")
    config = PipelineConfig(
        spark=spark,
        dataset=DATASET,
        env="local",
        collection_data_path=f"{base}/",
        parquet_datasets_path=f"{parquet_base}/",
        database_url="postgresql://user:pass@localhost:5432/testdb",
    )
    EntityPipeline(config).run(collection=DATASET)
    return parquet_base


def test_records_each_resource_listed_for_the_dataset_with_its_log(
    spark, tmp_path, mocker
):
    """A gone resource, a resource of another dataset and a resource with no
    transformed file are not recorded, and a log in the layout before output-hash
    leaves it null."""
    parquet_base = _run_pipeline(spark, tmp_path, mocker)

    df = spark.read.format("delta").load(
        os.path.join(parquet_base, "assembled_resource")
    )
    rows = {row["resource"]: row.asDict() for row in df.drop("assembled_at").collect()}

    assert rows == {
        "res-001": {
            "dataset": DATASET,
            "resource": "res-001",
            "output_hash": "out-1",
            "transform_version": "tv-1",
            "start_date": "2024-01-01",
            "end_date": None,
        },
        "res-002": {
            "dataset": DATASET,
            "resource": "res-002",
            "output_hash": None,
            "transform_version": None,
            "start_date": "2024-02-01",
            "end_date": "2024-06-01",
        },
    }


def test_records_the_versions_the_dataset_was_assembled_with(spark, tmp_path, mocker):
    parquet_base = _run_pipeline(spark, tmp_path, mocker)

    df = spark.read.format("delta").load(
        os.path.join(parquet_base, "assembled_dataset")
    )
    rows = [row.asDict() for row in df.drop("assembled_at").collect()]

    organisation_hash = hashlib.sha1(
        b"local-authority:ABC,100\nlocal-authority:DEF,101\n"
    ).hexdigest()
    assert rows == [
        {
            "dataset": DATASET,
            "assemble_version": "assemble-version",
            "typology": "geography",
            "organisation_hash": organisation_hash,
        }
    ]


def test_assembling_again_replaces_the_rows_for_the_dataset(spark, tmp_path, mocker):
    _run_pipeline(spark, tmp_path, mocker)
    # the pipeline caches what it reads; on EMR each run is a new Spark session
    spark.catalog.clearCache()
    parquet_base = _run_pipeline(
        spark, tmp_path, mocker, organisation_rows=ORGANISATION_ROWS[:1]
    )

    resource_df = spark.read.format("delta").load(
        os.path.join(parquet_base, "assembled_resource")
    )
    dataset_df = spark.read.format("delta").load(
        os.path.join(parquet_base, "assembled_dataset")
    )

    assert resource_df.count() == 2
    assert [row["organisation_hash"] for row in dataset_df.collect()] == [
        hashlib.sha1(b"local-authority:ABC,100\n").hexdigest()
    ]


def _read_report(spark, parquet_base):
    return [
        row.asDict()
        for row in spark.read.format("delta")
        .load(os.path.join(parquet_base, "_incremental", "assemble_report"))
        .orderBy("assembled_at")
        .collect()
    ]


def test_each_run_adds_a_row_to_the_report_comparing_it_with_the_last(
    spark, tmp_path, mocker
):
    _run_pipeline(spark, tmp_path, mocker)
    spark.catalog.clearCache()
    # res-002 has no output hash to compare, and res-001 fails to transform
    parquet_base = _run_pipeline(
        spark, tmp_path, mocker, transformed=["res-002"], version="new-version"
    )

    first, second = _read_report(spark, parquet_base)

    assert first["dataset"] == second["dataset"] == DATASET
    assert first["new_resources"] == 2
    assert first["previous_assembled_at"] is None
    assert first["full_rebuild_reason"] == "not recorded before"

    assert second["previous_assembled_at"] == first["assembled_at"]
    assert second["new_resources"] == 0
    assert second["removed_resources"] == 1
    assert second["changed_resources"] == 1
    assert second["full_rebuild_reason"] == "assemble version"
    assert (first["entities"], second["entities"]) == (2, 1)
    # res-001's entity is gone, and only its rows in the last run show it
    assert second["changed_entities"] == 1
    assert second["affected_entities"] == 2
    assert second["missed_entities"] == 0


RENAMED_ROWS = [
    {**row, "value": "REF-NEW"} if row["value"] == "REF-001" else row
    for row in TRANSFORMED_ROWS
]


def test_a_changed_entity_is_not_missed_when_its_resource_changed(
    spark, tmp_path, mocker, caplog
):
    _run_pipeline(spark, tmp_path, mocker)
    spark.catalog.clearCache()
    parquet_base = _run_pipeline(
        spark, tmp_path, mocker, transformed_rows=RENAMED_ROWS, output_hash="out-2"
    )

    report = _read_report(spark, parquet_base)[-1]
    assert report["full_rebuild_reason"] is None
    assert report["changed_entities"] == 1
    assert report["missed_entities"] == 0
    assert "would have missed" not in caplog.text


@pytest.mark.parametrize(
    "version, logs_error", [("assemble-version", True), ("new-version", False)]
)
def test_logs_an_error_for_a_change_its_resources_do_not_show(
    spark, tmp_path, mocker, caplog, version, logs_error
):
    """Not when the dataset needed a full rebuild anyway."""
    _run_pipeline(spark, tmp_path, mocker)
    spark.catalog.clearCache()
    parquet_base = _run_pipeline(
        spark, tmp_path, mocker, transformed_rows=RENAMED_ROWS, version=version
    )

    assert _read_report(spark, parquet_base)[-1]["missed_entities"] == 1
    assert ("would have missed, such as [1001]" in caplog.text) == logs_error


def test_adds_new_columns_to_a_report_written_without_them(spark, tmp_path, mocker):
    parquet_base = _run_pipeline(spark, tmp_path, mocker)
    report_path = os.path.join(parquet_base, "_incremental", "assemble_report")
    old_df = spark.read.format("delta").load(report_path).drop("missed_entities")
    old_df.localCheckpoint().write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(report_path)
    spark.catalog.clearCache()

    _run_pipeline(spark, tmp_path, mocker)

    first, second = _read_report(spark, parquet_base)
    assert first["missed_entities"] is None
    assert second["missed_entities"] == 0


@pytest.mark.parametrize(
    "broken", ["transform_assemble_report", "EntityPipeline._read_table_versions"]
)
def test_a_failed_report_still_records_what_was_assembled(
    spark, tmp_path, mocker, broken
):
    if broken == "transform_assemble_report":
        mocker.patch(f"jobs.pipeline.entity.{broken}", side_effect=ValueError)
    else:
        mocker.patch(f"jobs.pipeline.entity.{broken}", return_value=None)
    parquet_base = _run_pipeline(spark, tmp_path, mocker)

    for table, count in [("assembled_resource", 2), ("assembled_dataset", 1)]:
        df = spark.read.format("delta").load(os.path.join(parquet_base, table))
        assert df.count() == count
