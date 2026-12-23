"""ReportingTablesPipeline: reporting and performance tables from Delta."""

import logging

from cloudpathlib import AnyPath

from jobs.config.schema import get_schema
from jobs.pipeline.base import BasePipeline

logger = logging.getLogger(__name__)

# Delta table name -> the table name the SQL uses (its SQLite name)
INPUT_TABLES = {
    "orders": "orders",
    "spec_widget_type": "widget_type",
}


class ReportingTablesPipeline(BasePipeline):
    """Writes the reporting and performance tables to Delta."""

    def execute(self):
        spark = self.config.spark
        for delta_name, view_name in INPUT_TABLES.items():
            self._read(delta_name).createOrReplaceTempView(view_name)
        

    def _path(self, table):
        return str(AnyPath(self.config.parquet_datasets_path) / table)

    def _read(self, table):
        return self.config.spark.read.format("delta").load(self._path(table))