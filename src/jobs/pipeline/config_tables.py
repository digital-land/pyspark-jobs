"""ConfigTablesPipeline: specification, organisation and pipeline config CSVs to unpartitioned Delta tables."""

import logging
from functools import reduce

from cloudpathlib import AnyPath
from pyspark.sql.functions import lit

from jobs.pipeline.base import BasePipeline
from jobs.utils.df_utils import normalise_column_names

logger = logging.getLogger(__name__)

# Tables tagged "specification" in digital-land-builder bin/load.py
SPECIFICATION_TABLES = [
    "award",
    "collection",
    "theme",
    "typology",
    "dataset",
    "dataset-field",
    "field",
    "fund",
    "datatype",
    "prefix",
    "severity",
    "issue-type",
    "attribution",
    "licence",
    "cohort",
    "include-exclude",
    "role",
    "role-organisation",
    "role-organisation-rule",
    "project",
    "project-organisation",
    "project-status",
    "provision",
    "provision-rule",
    "provision-reason",
    "quality",
    "specification",
    "specification-status",
]

# Files concatenated by digital-land-builder bin/concat.sh
PIPELINE_TABLES = [
    "column",
    "combine",
    "concat",
    "convert",
    "default",
    "default-value",
    "patch",
    "skip",
    "transform",
    "filter",
    "lookup",
]


def _read_csv(spark, path):
    """Read one CSV with every column as a string, columns in snake_case."""
    return normalise_column_names(
        spark.read.option("header", "true")
        .option("multiLine", "true")
        .option("escape", '"')
        .csv(str(path))
    )


class ConfigTablesPipeline(BasePipeline):
    """Writes the specification, organisation and pipeline config tables to Delta."""

    def execute(self):
        spark = self.config.spark
        base = AnyPath(self.config.collection_data_path)

        for name in SPECIFICATION_TABLES:
            df = _read_csv(spark, base / "specification" / f"{name}.csv")
            self._write(df, f"spec_{name.replace('-', '_')}")

        org_path = base / "organisation-collection" / "dataset" / "organisation.csv"
        self._write(_read_csv(spark, org_path), "organisation")

        self._write_pipeline_tables(spark, base)

    def _write(self, df, table):
        path = str(AnyPath(self.config.parquet_datasets_path) / table)
        df.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(path)
        logger.info(f"ConfigTablesPipeline: wrote {table}")

    def _write_pipeline_tables(self, spark, base):
        collection_dirs = [
            d for d in (base / "config" / "pipeline").iterdir() if d.is_dir()
        ]  # list once, reuse for all 11 tables

        for name in PIPELINE_TABLES:
            frames = []
            for d in collection_dirs:
                path = d / f"{name}.csv"
                if not path.exists() or path.stat().st_size == 0:
                    continue  # same as concat.sh's `find -size +0`
                frames.append(
                    _read_csv(spark, path).withColumn("collection", lit(d.name))
                )

            if not frames:
                logger.warning(
                    f"ConfigTablesPipeline: no {name}.csv files - not written"
                )
                continue

            df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)
            self._write(df, f"pipeline_{name.replace('-', '_')}")
