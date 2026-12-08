"""Converted resource transformer."""

import logging
from datetime import datetime

from pyspark.sql.functions import lit
from pyspark.sql.types import TimestampType

from jobs.config.schema import get_schema

logger = logging.getLogger(__name__)


def transform_converted_resource(df, dataset):
    logger.info(
        "transform_converted_resource: Transforming data for converted_resource table"
    )

    df = df.withColumn("dataset", lit(dataset))
    df = get_schema("converted_resource").enforce(df)

    df = df.withColumn(
        "processed_timestamp",
        lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")).cast(TimestampType()),
    )

    logger.info(f"transform_converted_resource: Complete, columns: {df.columns}")
    return df
