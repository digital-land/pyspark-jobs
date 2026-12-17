"""
Integration tests for ConfigTablesPipeline.

Uses a real Spark session and local filesystem for reads/writes.
"""

import os
import pytest

from delta.tables import DeltaTable

from cloudpathlib import AnyPath

from jobs.utils.s3_utils import list_delta_table_paths

from jobs.pipeline.base import PipelineConfig
from jobs.pipeline.config_tables import SPECIFICATION_TABLES, ConfigTablesPipeline

from ._test_helpers import write_csv

SPEC_COLUMNS = ["name", "description"]
LOOKUP_COLUMNS = ["prefix", "resource", "organisation", "reference", "entity"]


def make_config(spark, base):
    return PipelineConfig(
        spark=spark,
        dataset="config_tables",
        env="",
        collection_data_path=f"{base}/",
        parquet_datasets_path=os.path.join(base, "parquet-output/"),
    )


def spec_csv_path(base, name):
    return os.path.join(base, "specification", f"{name}.csv")


def pipeline_csv_path(base, collection, name):
    return os.path.join(base, "config", "pipeline", collection, f"{name}.csv")


def write_spec(base, name, rows, columns=SPEC_COLUMNS):
    write_csv(spec_csv_path(base, name), columns, rows)


def write_lookup(base, collection, rows, columns=LOOKUP_COLUMNS):
    write_csv(pipeline_csv_path(base, collection, "lookup"), columns, rows)


def write_required_inputs(base):
    """Every spec table, organisation.csv and an empty config/pipeline folder.

    Missing spec or organisation files fail the run on purpose, so every test
    needs these before it can test anything else.
    """
    for name in SPECIFICATION_TABLES:
        write_spec(base, name, [{"name": "x"}])
    write_csv(
        os.path.join(base, "organisation-collection", "dataset", "organisation.csv"),
        ["organisation", "name"],
        [{"organisation": "local-authority:ABC", "name": "ABC"}],
    )
    os.makedirs(os.path.join(base, "config", "pipeline"), exist_ok=True)


def run_pipeline(spark, base):
    ConfigTablesPipeline(make_config(spark, base)).run()


def table_path(base, table):
    return os.path.join(base, "parquet-output", table)


def read_table(spark, base, table):
    return spark.read.format("delta").load(table_path(base, table))


def rows_per_collection(df):
    return {
        r["collection"]: r["count"] for r in df.groupBy("collection").count().collect()
    }


@pytest.fixture
def few_spec_tables(monkeypatch):
    """Run the pipeline over two spec tables, not 28, to keep each test fast."""
    monkeypatch.setattr(
        "jobs.pipeline.config_tables.SPECIFICATION_TABLES", ["dataset", "field"]
    )


class TestConfigTablesPipeline:
    def test_writes_every_spec_table_and_organisation(self, spark, tmp_path):
        """Each spec CSV becomes spec_<name> in snake_case, plus organisation."""
        base = str(tmp_path)
        write_required_inputs(base)

        run_pipeline(spark, base)

        found = {
            os.path.basename(p)
            for p in list_delta_table_paths(AnyPath(base) / "parquet-output")
        }
        expected = {f"spec_{n.replace('-', '_')}" for n in SPECIFICATION_TABLES}
        assert found == expected | {"organisation"}
        assert read_table(spark, base, "organisation").count() == 1

    def test_reads_spec_csv_as_snake_case_strings(
        self, spark, tmp_path, few_spec_tables
    ):
        """Headers become snake_case, every column is a string, and a quoted
        multi-line value stays one row, unchanged."""
        base = str(tmp_path)
        write_required_inputs(base)
        description = 'First line\nSecond "quoted" line'
        write_spec(
            base,
            "dataset",
            [
                {
                    "dataset": "conservation-area",
                    "entity-minimum": "44000000",
                    "description": description,
                }
            ],
            columns=["dataset", "entity-minimum", "description"],
        )

        run_pipeline(spark, base)

        result = read_table(spark, base, "spec_dataset")
        assert dict(result.dtypes) == {
            "dataset": "string",
            "entity_minimum": "string",
            "description": "string",
        }
        rows = result.collect()
        assert len(rows) == 1
        assert rows[0]["description"] == description

    def test_unions_pipeline_config_and_skips_empty_files(
        self, spark, tmp_path, few_spec_tables
    ):
        """Each collection's rows are kept and tagged, columns matched by name;
        empty files are skipped and a table with no files is not written."""
        base = str(tmp_path)
        write_required_inputs(base)
        write_lookup(base, "col-a", [{"entity": "1"}, {"entity": "2"}])
        write_lookup(
            base,
            "col-b",
            [{"entity": "3", "end-date": "2026-01-01"}],
            columns=LOOKUP_COLUMNS + ["end-date"],
        )
        empty = pipeline_csv_path(base, "col-c", "lookup")
        os.makedirs(os.path.dirname(empty), exist_ok=True)
        open(empty, "w").close()  # a 0-byte file

        run_pipeline(spark, base)

        result = read_table(spark, base, "pipeline_lookup")
        assert rows_per_collection(result) == {"col-a": 2, "col-b": 1}
        col_a_end_dates = {
            r["end_date"] for r in result.filter("collection = 'col-a'").collect()
        }
        assert col_a_end_dates == {None}
        assert not DeltaTable.isDeltaTable(spark, table_path(base, "pipeline_skip"))

    def test_new_spec_column_does_not_fail_and_overwrites(
        self, spark, tmp_path, few_spec_tables
    ):
        """A column added to a spec CSV is picked up, and rows are replaced, not appended."""
        base = str(tmp_path)
        write_required_inputs(base)
        run_pipeline(spark, base)

        write_spec(
            base,
            "dataset",
            [
                {"name": "a", "typology": "geography"},
                {"name": "b", "typology": "category"},
            ],
            columns=SPEC_COLUMNS + ["typology"],
        )
        run_pipeline(spark, base)

        result = read_table(spark, base, "spec_dataset")
        assert "typology" in result.columns
        assert result.count() == 2
