"""ConvertedResourcePipeline: converted-resource log data."""

import logging

from cloudpathlib import AnyPath

from jobs.pipeline.base import BasePipeline
from jobs.transform.converted_resource_transformer import (
    transform_converted_resource,
)
from jobs.utils.df_utils import normalise_column_names, show_df
from jobs.utils.s3_writer_utils import write_delta

logger = logging.getLogger(__name__)


class ConvertedResourcePipeline(BasePipeline):
    """
    Pipeline for converted resource log data.

    Reads converted-resource CSVs from the var directory and writes to a Delta table.
    """

    def execute(self, collection):
        spark = self.config.spark
        dataset = self.config.dataset
        env = self.config.env
        collection_data_path = self.config.collection_data_path

        base = AnyPath(collection_data_path)
        converted_resource_dir = (
            base / f"{collection}-collection" / "var" / "converted-resource" / dataset
        )

        if not converted_resource_dir.exists():
            logger.warning(
                f"ConvertedResourcePipeline: {converted_resource_dir} missing, skipping"
            )
            return

        converted_resource_path = str(converted_resource_dir) + "/*.csv"

        logger.info(
            f"ConvertedResourcePipeline: Reading data from {converted_resource_path}"
        )
        df = spark.read.option("header", "true").csv(converted_resource_path)
        df.cache()
        show_df(df, 5, env)

        df = normalise_column_names(df)
        df = transform_converted_resource(df, dataset)
        logger.info("ConvertedResourcePipeline: Transform complete")

        parquet_base = AnyPath(self.config.parquet_datasets_path)
        output_path = str(parquet_base / "converted_resource")
        write_delta(df, output_path, dataset, partition_by=["dataset"])
        logger.info("ConvertedResourcePipeline: Wrote converted_resource Delta table")
