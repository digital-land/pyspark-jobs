"""Integration tests for EntityPipeline publishing entity provenance documents.

Uses a real Spark session and the local filesystem; Postgres and the download
files are mocked, as in test_entity.py.
"""

import json
import os

import pytest

from jobs.pipeline.base import PipelineConfig
from jobs.pipeline.entity import EntityPipeline

from ._test_helpers import write_csv, write_parquet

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


def _transformed_row(field, value, fact):
    return {
        "entity": "1001",
        "field": field,
        "value": value,
        "entry-date": "2024-01-15",
        "entry-number": "1",
        "priority": "1",
        "end-date": "",
        "start-date": "",
        "fact": fact,
        "reference-entity": "",
        "resource": "res-001",
    }


TRANSFORMED_ROWS = [
    _transformed_row("name", "Test Property A", "fact-001"),
    _transformed_row("reference", "REF-001", "fact-002"),
    _transformed_row("prefix", "test", "fact-003"),
    _transformed_row("organisation", "local-authority:ABC", "fact-004"),
]


def _run_pipeline(spark, tmp_path, mocker, env, dataset="test-dataset"):
    """Run EntityPipeline for one small dataset and return the local base folder."""
    collection = dataset
    base = str(tmp_path)
    collection_dir = os.path.join(base, f"{collection}-collection")

    write_parquet(
        spark,
        os.path.join(collection_dir, "transformed", dataset),
        TRANSFORMED_COLUMNS,
        TRANSFORMED_ROWS,
    )
    write_csv(
        os.path.join(base, "organisation-collection", "dataset", "organisation.csv"),
        ["organisation", "entity"],
        [{"organisation": "local-authority:ABC", "entity": "100"}],
    )
    write_csv(
        os.path.join(collection_dir, "collection", "resource.csv"),
        ["resource", "datasets", "endpoints", "start-date", "end-date"],
        [
            {
                "resource": "res-001",
                "datasets": dataset,
                "endpoints": "ep-001",
                "start-date": "2024-01-01",
                "end-date": "",
            }
        ],
    )
    write_csv(
        os.path.join(collection_dir, "collection", "endpoint.csv"),
        ["endpoint", "endpoint-url", "start-date", "end-date"],
        [
            {
                "endpoint": "ep-001",
                "endpoint-url": "https://example.com/data.csv",
                "start-date": "",
                "end-date": "",
            }
        ],
    )
    write_csv(
        os.path.join(collection_dir, "collection", "source.csv"),
        [
            "source",
            "endpoint",
            "organisation",
            "licence",
            "attribution",
            "documentation-url",
            "pipelines",
        ],
        [
            {
                "source": "src-001",
                "endpoint": "ep-001",
                "organisation": "local-authority:ABC",
                "licence": "ogl3",
                "attribution": "",
                "documentation-url": "https://example.com/about",
                "pipelines": dataset,
            }
        ],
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

    config = PipelineConfig(
        spark=spark,
        dataset=dataset,
        env=env,
        collection_data_path=f"{base}/",
        parquet_datasets_path=os.path.join(base, "parquet-output/"),
        database_url="postgresql://user:pass@localhost:5432/testdb",
    )
    EntityPipeline(config).run(collection=collection)
    return tmp_path


def test_development_publishes_a_document_per_entity(spark, tmp_path, mocker):
    """In development each entity gets a document built from the dataset and its CSVs."""
    base = _run_pipeline(spark, tmp_path, mocker, env="development")

    document = json.loads((base / "entity-provenance" / "1001.json").read_text())
    assert document["entity"] == 1001
    assert document["dataset"] == "test-dataset"
    assert document["endpoints"][0]["endpoint-url"] == "https://example.com/data.csv"
    assert document["endpoints"][0]["sources"][0]["organisation"] == (
        "local-authority:ABC"
    )


def test_production_does_not_publish(spark, tmp_path, mocker):
    """Production does not publish documents yet."""
    base = _run_pipeline(spark, tmp_path, mocker, env="production")

    assert not (base / "entity-provenance").exists()


def test_title_boundary_is_not_published(spark, tmp_path, mocker):
    """title-boundary is left out, even where documents are published."""
    base = _run_pipeline(
        spark, tmp_path, mocker, env="development", dataset="title-boundary"
    )

    assert not (base / "entity-provenance").exists()


def test_missing_source_csv_fails_the_pipeline(spark, tmp_path, mocker):
    """If the documents cannot be built, the pipeline fails rather than skipping them."""
    original_write_csv = write_csv

    def write_csv_except_source(path, fieldnames, rows):
        if not path.endswith("source.csv"):
            original_write_csv(path, fieldnames, rows)

    mocker.patch(f"{__name__}.write_csv", side_effect=write_csv_except_source)

    with pytest.raises(Exception, match="source.csv"):
        _run_pipeline(spark, tmp_path, mocker, env="development")
