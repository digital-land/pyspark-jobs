"""Integration tests for EntityPipeline recording what it assembled a dataset from.

Uses a real Spark session and the local filesystem; Postgres and the download
files are mocked, as in test_entity.py.
"""

import hashlib
import os
import shutil
from pathlib import Path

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
                "output-hash": "out-1",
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


def _read_table(spark, parquet_base, *name):
    df = spark.read.format("delta").load(os.path.join(parquet_base, *name))
    return [row.asDict() for row in df.orderBy("assembled_at").collect()]


def test_records_what_the_dataset_was_assembled_from(spark, tmp_path, mocker):
    """A gone resource, a resource of another dataset and a resource with no
    transformed file are not recorded, and a log in the layout before output-hash
    leaves it null."""
    parquet_base = _run_pipeline(spark, tmp_path, mocker)

    resources = _read_table(spark, parquet_base, "assembled_resource")
    (dataset,) = _read_table(spark, parquet_base, "assembled_dataset")
    assembled_at = dataset["assembled_at"]

    assert {row["resource"]: row for row in resources} == {
        "res-001": {
            "dataset": DATASET,
            "resource": "res-001",
            "output_hash": "out-1",
            "transform_version": "tv-1",
            "start_date": "2024-01-01",
            "end_date": None,
            "assembled_at": assembled_at,
        },
        "res-002": {
            "dataset": DATASET,
            "resource": "res-002",
            "output_hash": None,
            "transform_version": None,
            "start_date": "2024-02-01",
            "end_date": "2024-06-01",
            "assembled_at": assembled_at,
        },
    }
    assert dataset == {
        "dataset": DATASET,
        "assemble_version": "assemble-version",
        "typology": "geography",
        "organisation_hash": hashlib.sha1(
            b"local-authority:ABC,100\nlocal-authority:DEF,101\n"
        ).hexdigest(),
        "assembled_at": assembled_at,
    }


def test_a_second_run_is_compared_with_the_first_and_replaces_its_record(
    spark, tmp_path, mocker
):
    _run_pipeline(spark, tmp_path, mocker)
    # the pipeline caches what it reads; on EMR each run is a new Spark session
    spark.catalog.clearCache()
    # res-001 fails to transform, and res-002 has no output hash to compare
    parquet_base = _run_pipeline(
        spark,
        tmp_path,
        mocker,
        organisation_rows=ORGANISATION_ROWS[:1],
        transformed=["res-002"],
        version="new-version",
    )

    resources = _read_table(spark, parquet_base, "assembled_resource")
    (dataset,) = _read_table(spark, parquet_base, "assembled_dataset")
    first, second = _read_table(spark, parquet_base, "_incremental", "assemble_report")

    assert [row["resource"] for row in resources] == ["res-002"]
    assert dataset["assemble_version"] == "new-version"

    assert first == {
        "dataset": DATASET,
        "assembled_at": first["assembled_at"],
        "previous_assembled_at": None,
        "new_resources": 2,
        "removed_resources": 0,
        "changed_resources": 0,
        "dates_changed_resources": 0,
        "unchanged_resources": 0,
        "full_rebuild_reason": "not recorded before",
        "entities": 2,
        "affected_entities": 2,
        "changed_entities": 2,
        "missed_entities": 0,
    }
    # 1001 has gone, which only the first run's facts show, and 1002's organisation has
    assert second == {
        "dataset": DATASET,
        "assembled_at": dataset["assembled_at"],
        "previous_assembled_at": first["assembled_at"],
        "new_resources": 0,
        "removed_resources": 1,
        "changed_resources": 1,
        "dates_changed_resources": 0,
        "unchanged_resources": 0,
        "full_rebuild_reason": "assemble version, organisations",
        "entities": 1,
        "affected_entities": 2,
        "changed_entities": 2,
        "missed_entities": 0,
    }


def test_logs_an_error_for_a_change_that_its_resources_do_not_show(
    spark, tmp_path, mocker, caplog
):
    """Unless the dataset needed a full rebuild anyway."""
    renamed_rows = [
        {**row, "value": "REF-NEW"} if row["value"] == "REF-001" else row
        for row in TRANSFORMED_ROWS
    ]
    error = "would have missed, such as [1001]"

    _run_pipeline(spark, tmp_path, mocker)
    spark.catalog.clearCache()
    parquet_base = _run_pipeline(spark, tmp_path, mocker, transformed_rows=renamed_rows)
    assert error in caplog.text

    caplog.clear()
    spark.catalog.clearCache()
    _run_pipeline(spark, tmp_path, mocker, version="new-version")
    assert error not in caplog.text

    report = _read_table(spark, parquet_base, "_incremental", "assemble_report")
    assert [row["missed_entities"] for row in report] == [0, 1, 1]


def test_a_failed_report_still_records_what_was_assembled(spark, tmp_path, mocker):
    mocker.patch(
        "jobs.pipeline.entity.transform_assemble_report", side_effect=ValueError
    )
    parquet_base = _run_pipeline(spark, tmp_path, mocker)

    assert len(_read_table(spark, parquet_base, "assembled_resource")) == 2
    assert len(_read_table(spark, parquet_base, "assembled_dataset")) == 1
