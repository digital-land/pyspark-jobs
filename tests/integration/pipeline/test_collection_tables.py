"""
Integration tests for CollectionTablesPipeline and ConvertedResourcePipeline.

Uses a real Spark session and local filesystem for reads/writes.
"""

import os

from jobs.pipeline.base import PipelineConfig
from jobs.pipeline.collection_tables import CollectionTablesPipeline
from jobs.pipeline.converted_resource import ConvertedResourcePipeline

from ._test_helpers import write_csv

SOURCE_COLUMNS = [
    "source",
    "attribution",
    "documentation-url",
    "endpoint",
    "licence",
    "organisation",
    "pipelines",
    "entry-date",
    "start-date",
    "end-date",
]

LOG_COLUMNS = [
    "bytes",
    "content-type",
    "elapsed",
    "endpoint",
    "resource",
    "status",
    "exception",
    "entry-date",
    "start-date",
    "end-date",
]


def log_csv_path(base, collection):
    return os.path.join(base, f"{collection}-collection", "collection", "log.csv")


def write_log(base, collection, rows, columns=LOG_COLUMNS):
    write_csv(log_csv_path(base, collection), columns, rows)


def log_row(endpoint, **values):
    return {"endpoint": endpoint, "status": "200", "entry-date": "2026-12-01", **values}


def make_config(spark, base, dataset="collection_tables"):
    return PipelineConfig(
        spark=spark,
        dataset=dataset,
        env="local",
        collection_data_path=f"{base}/",
        parquet_datasets_path=os.path.join(base, "parquet-output/"),
    )


def source_csv_path(base, collection):
    return os.path.join(base, f"{collection}-collection", "collection", "source.csv")


def write_source(base, collection, sources):
    """Write a source.csv for one collection, with one row per source."""
    write_csv(
        source_csv_path(base, collection),
        SOURCE_COLUMNS,
        [{"source": s} for s in sources],
    )


def read_table(spark, base, table):
    return spark.read.format("delta").load(os.path.join(base, "parquet-output", table))


def rows_per_collection(df):
    return {
        r["collection"]: r["count"] for r in df.groupBy("collection").count().collect()
    }


class TestCollectionTablesPipeline:
    def test_run_one_reads_csv_and_sets_collection(self, spark, tmp_path):
        """The collection's source.csv is written to the source table with its collection."""
        base = str(tmp_path)
        write_source(base, "col-a", ["s1", "s2"])

        CollectionTablesPipeline(make_config(spark, base)).run(collection="col-a")

        result = read_table(spark, base, "source")
        assert rows_per_collection(result) == {"col-a": 2}

    def test_run_one_keeps_previous_partition_when_file_missing(self, spark, tmp_path):
        """When a collection's file is missing, its previous partition stays."""
        base = str(tmp_path)
        write_source(base, "col-a", ["s1"])
        pipeline = CollectionTablesPipeline(make_config(spark, base))
        pipeline.run(collection="col-a")

        os.remove(source_csv_path(base, "col-a"))
        pipeline.run(collection="col-a")

        result = read_table(spark, base, "source")
        assert rows_per_collection(result) == {"col-a": 1}

    def test_run_one_replaces_only_its_own_collection(self, spark, tmp_path):
        """A second run for one collection leaves the other collection's partition."""
        base = str(tmp_path)
        pipeline = CollectionTablesPipeline(make_config(spark, base))
        write_source(base, "col-a", ["s1", "s2"])
        write_source(base, "col-b", ["s3"])
        pipeline.run(collection="col-a")
        pipeline.run(collection="col-b")

        write_source(base, "col-a", ["s4"])
        pipeline.run(collection="col-a")

        result = read_table(spark, base, "source")
        assert rows_per_collection(result) == {"col-a": 1, "col-b": 1}

    def test_run_one_reads_old_resource_from_config_folder(self, spark, tmp_path):
        """old-resource.csv is read from config/collection/{collection}/."""
        base = str(tmp_path)
        write_csv(
            os.path.join(base, "config", "collection", "col-a", "old-resource.csv"),
            ["old-resource", "status", "resource", "notes"],
            [{"old-resource": "r-old", "status": "301", "resource": "r-new"}],
        )

        CollectionTablesPipeline(make_config(spark, base)).run(collection="col-a")

        row = read_table(spark, base, "old_resource").collect()[0]
        assert row["old_resource"] == "r-old"
        assert row["collection"] == "col-a"

    def test_backfill_reads_every_collection(self, spark, tmp_path):
        """Without a collection, every collection is read and converted_resource is created empty."""
        base = str(tmp_path)
        write_source(base, "col-a", ["s1", "s2"])
        write_source(base, "col-b", ["s3"])

        CollectionTablesPipeline(make_config(spark, base)).run()

        result = read_table(spark, base, "source")
        assert rows_per_collection(result) == {"col-a": 2, "col-b": 1}
        assert read_table(spark, base, "converted_resource").count() == 0

    def test_backfill_log_fills_missing_columns_with_nulls(self, spark, tmp_path):
        """An older log.csv without some columns is loaded, not skipped; the missing columns are null."""
        base = str(tmp_path)
        write_log(base, "col-a", [log_row("e1", **{"content-type": "text/csv"})])
        older_columns = [
            c
            for c in LOG_COLUMNS
            if c not in ("content-type", "start-date", "end-date")
        ]
        write_log(base, "col-b", [log_row("e2"), log_row("e3")], columns=older_columns)

        CollectionTablesPipeline(make_config(spark, base)).run()

        result = read_table(spark, base, "log")
        assert rows_per_collection(result) == {"col-a": 1, "col-b": 2}
        col_b = result.filter("collection = 'col-b'").collect()
        assert {r["endpoint"] for r in col_b} == {"e2", "e3"}
        assert all(r["content_type"] is None for r in col_b)
        assert all(r["start_date"] is None and r["end_date"] is None for r in col_b)

    def test_backfill_log_skips_file_with_no_log_columns(self, spark, tmp_path):
        """A log.csv with none of the log columns is still skipped, and other collections still load."""
        base = str(tmp_path)
        write_log(base, "col-a", [log_row("e1")])
        write_csv(
            log_csv_path(base, "col-b"), ["foo", "bar"], [{"foo": "1", "bar": "2"}]
        )

        CollectionTablesPipeline(make_config(spark, base)).run()

        assert rows_per_collection(read_table(spark, base, "log")) == {"col-a": 1}

    def test_backfill_other_tables_still_skip_files_missing_columns(
        self, spark, tmp_path
    ):
        """Filling missing columns applies to log only: a source.csv missing columns is still skipped."""
        base = str(tmp_path)
        write_source(base, "col-a", ["s1"])
        write_csv(
            source_csv_path(base, "col-b"),
            ["source", "endpoint"],
            [{"source": "s2", "endpoint": "e2"}],
        )

        CollectionTablesPipeline(make_config(spark, base)).run()

        assert rows_per_collection(read_table(spark, base, "source")) == {"col-a": 1}

    def test_backfill_log_keeps_quoted_line_breaks_in_one_row(self, spark, tmp_path):
        """An exception containing a line break and quotes is read as one row, not split into two."""
        base = str(tmp_path)
        exception = 'Traceback:\n  ValueError: "bad" value'
        write_log(
            base,
            "col-a",
            [log_row("e1", status="", exception=exception), log_row("e2")],
        )

        CollectionTablesPipeline(make_config(spark, base)).run()

        result = read_table(spark, base, "log")
        assert rows_per_collection(result) == {"col-a": 2}
        row = result.filter("endpoint = 'e1'").collect()[0]
        assert row["exception"] == exception

    def test_run_one_log_keeps_quoted_line_breaks_in_one_row(self, spark, tmp_path):
        """The single-collection path parses log.csv the same way as the backfill."""
        base = str(tmp_path)
        exception = 'line one\nline "two"'
        write_log(base, "col-a", [log_row("e1", exception=exception)])

        CollectionTablesPipeline(make_config(spark, base)).run(collection="col-a")

        row = read_table(spark, base, "log").collect()[0]
        assert row["exception"] == exception


class TestConvertedResourcePipeline:
    def test_reads_every_csv_in_dataset_folder(self, spark, tmp_path):
        """Every CSV in var/converted-resource/{dataset}/ is written with its dataset."""
        base = str(tmp_path)
        folder = os.path.join(
            base, "col-a-collection", "var", "converted-resource", "my-dataset"
        )
        columns = ["resource", "elapsed", "status", "exception"]
        write_csv(os.path.join(folder, "r1.csv"), columns, [{"resource": "r1"}])
        write_csv(os.path.join(folder, "r2.csv"), columns, [{"resource": "r2"}])

        config = make_config(spark, base, dataset="my-dataset")
        ConvertedResourcePipeline(config).run(collection="col-a")

        result = read_table(spark, base, "converted_resource").collect()
        assert {r["resource"] for r in result} == {"r1", "r2"}
        assert {r["dataset"] for r in result} == {"my-dataset"}
