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
