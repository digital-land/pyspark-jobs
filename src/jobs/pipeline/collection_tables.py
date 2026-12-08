"""CollectionTablesPipeline: collection CSVs to Delta tables, partitioned by collection."""

import logging
from functools import reduce

from cloudpathlib import AnyPath
from delta.tables import DeltaTable
from pyspark.sql.functions import lit

from jobs.config.schema import get_schema
from jobs.pipeline.base import BasePipeline
from jobs.read import read_csvs_by_name
from jobs.utils.collection_paths import collection_files, collection_names
from jobs.utils.df_utils import normalise_column_names
from jobs.utils.s3_writer_utils import write_delta

logger = logging.getLogger(__name__)

# Delta table name -> CSV file name in {collection}-collection/collection/
COLLECTION_FILES = {
    "source": "source.csv",
    "endpoint": "endpoint.csv",
    "log": "log.csv",
    "resource": "resource.csv",
}

# old-resource.csv lives somewhere else: config/collection/{collection}/
OLD_RESOURCE_TABLE = "old_resource"

ALL_TABLES = list(COLLECTION_FILES) + [OLD_RESOURCE_TABLE]


def _file_path(base, collection, table):
    """Where a table's CSV is for one collection (collection = bare name, e.g. 'brownfield-land')."""
    if table == OLD_RESOURCE_TABLE:
        return base / "config" / "collection" / collection / "old-resource.csv"
    return base / f"{collection}-collection" / "collection" / COLLECTION_FILES[table]


def _columns(schema):
    """Columns to read from the CSV: every schema field except 'collection', which we add."""
    return [f.field for f in schema.fields if f.field != "collection"]


class CollectionTablesPipeline(BasePipeline):
    """
    Writes source, endpoint, log, resource and old_resource to Delta.

    With a collection: replaces only that collection's partition in each table.
    Without one (backfill): reads every collection and overwrites each whole table.
    """

    def execute(self, collection=None):
        if collection:
            self._run_one(collection)
        else:
            self._backfill()

    def _output_path(self, table):
        return str(AnyPath(self.config.parquet_datasets_path) / table)

    # ---------- one collection ----------

    def _run_one(self, collection):
        spark = self.config.spark
        base = AnyPath(self.config.collection_data_path)

        for table in ALL_TABLES:
            schema = get_schema(table)
            path = _file_path(base, collection, table)

            if not path.exists():
                logger.warning(
                    f"CollectionTablesPipeline: {path} missing - "
                    f"keeping previous '{collection}' partition of {table}"
                )
                continue

            df = (
                spark.read.option("header", "true")
                .option("multiLine", "true")
                .option("escape", '"')
                .csv(str(path))
            )
            df = normalise_column_names(df)
            df = df.withColumn("collection", lit(collection))

            write_delta(
                df,
                self._output_path(table),
                collection,
                partition_by=schema.partition_by,
                partition_column="collection",
                schema=schema,
            )
            logger.info(f"CollectionTablesPipeline: wrote {table} for {collection}")

    # ---------- backfill (all collections) ----------

    def _backfill(self):
        spark = self.config.spark
        base = AnyPath(self.config.collection_data_path)
        folders = collection_names(base)  # ["brownfield-land-collection", ...]

        for table in ALL_TABLES:
            schema = get_schema(table)
            columns = _columns(schema)
            frames = []

            for folder in folders:
                collection = folder.removesuffix("-collection")
                files = self._files_for(base, folder, collection, table)
                if not files:
                    logger.warning(
                        f"CollectionTablesPipeline: no {table} file for {collection}"
                    )
                    continue
                try:
                    df = read_csvs_by_name(
                        spark, files, columns, allow_missing_columns=(table == "log")
                    )
                except ValueError:
                    logger.warning(
                        f"CollectionTablesPipeline: {table} for {collection} "
                        f"is missing columns - skipped"
                    )
                    continue
                frames.append(df.withColumn("collection", lit(collection)))

            if not frames:
                logger.warning(
                    f"CollectionTablesPipeline: no data for {table} - not written"
                )
                continue

            all_rows = reduce(lambda a, b: a.unionByName(b), frames)
            write_delta(
                all_rows,
                self._output_path(table),
                None,  # None = overwrite the whole table
                partition_by=schema.partition_by,
                partition_column="collection",
                schema=schema,
            )
            logger.info(f"CollectionTablesPipeline: backfilled {table}")

        self._create_empty_converted_resource()

    def _files_for(self, base, folder, collection, table):
        """The CSV for one table in one collection, as a list of 0 or 1 paths."""
        if table == OLD_RESOURCE_TABLE:
            path = _file_path(base, collection, table)
            return [str(path)] if path.exists() else []
        return collection_files(base, [folder], COLLECTION_FILES[table])

    def _create_empty_converted_resource(self):
        """Create converted_resource if it does not exist. Never overwrite it."""
        spark = self.config.spark
        schema = get_schema("converted_resource")
        path = self._output_path("converted_resource")

        if DeltaTable.isDeltaTable(spark, path):
            logger.info("CollectionTablesPipeline: converted_resource already exists")
            return

        ddl = ", ".join(f"{f.field} {f.to_spark_type()}" for f in schema.fields)
        ddl += ", processed_timestamp timestamp"
        empty = spark.createDataFrame([], ddl)

        write_delta(empty, path, None, partition_by=schema.partition_by)
        logger.info("CollectionTablesPipeline: created empty converted_resource")
