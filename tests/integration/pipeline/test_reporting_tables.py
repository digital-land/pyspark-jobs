"""Integration tests for ReportingTablesPipeline."""

import os

from jobs.pipeline.base import PipelineConfig
from jobs.pipeline.reporting_tables import SOURCE_PIPELINE_SQL, ReportingTablesPipeline


def test_source_pipeline_splits_on_semicolon(spark):
    spark.createDataFrame(
        [{"source": "s1", "pipelines": "a;b;"}]
    ).createOrReplaceTempView("source")

    result = spark.sql(SOURCE_PIPELINE_SQL).collect()

    assert sorted(r.pipeline for r in result) == ["a", "b"]


def test_writes_reporting_tables(spark, tmp_path):
    output = os.path.join(str(tmp_path), "parquet-output")
    inputs = {
        "log": [
            {
                "bytes": "",
                "content_type": "",
                "elapsed": "",
                "end_date": "",
                "endpoint": "e1",
                "entry_date": "2026-12-01T10:00:00Z",
                "resource": "r1",
                "start_date": "",
                "status": "200",
                "exception": "",
            }
        ],
        "source": [
            {
                "source": "s1",
                "endpoint": "e1",
                "organisation": "local-authority:ABC",
                "collection": "conservation-area",
                "pipelines": "conservation-area",
                "licence": "ogl3",
                "documentation_url": "",
            }
        ],
        "endpoint": [
            {
                "endpoint": "e1",
                "endpoint_url": "https://example.com",
                "entry_date": "2026-11-01",
                "end_date": "",
            }
        ],
        "resource": [{"resource": "r1", "start_date": "2026-12-01", "end_date": ""}],
        "organisation": [
            {
                "organisation": "local-authority:ABC",
                "name": "ABC",
                "dataset": "local-authority",
            }
        ],
        "spec_provision": [
            {
                "organisation": "local-authority:ABC",
                "cohort": "",
                "dataset": "conservation-area",
                "provision_reason": "statutory",
                "end_date": "",
            }
        ],
        "spec_issue_type": [
            {
                "issue_type": "invalid-date",
                "severity": "error",
                "responsibility": "external",
            }
        ],
        "issue": [
            {
                "issue_type": "invalid-date",
                "dataset": "conservation-area",
                "resource": "r1",
                "field": "start-date",
            }
        ],
        "column_field": [
            {
                "resource": "r1",
                "dataset": "conservation-area",
                "field": "reference",
                "column": "reference",
            }
        ],
    }
    for table, rows in inputs.items():
        spark.createDataFrame(rows).write.format("delta").save(
            os.path.join(output, table)
        )

    ReportingTablesPipeline(
        PipelineConfig(
            spark=spark,
            dataset="reporting_tables",
            env="local",
            collection_data_path=f"{tmp_path}/",
            parquet_datasets_path=f"{output}/",
        )
    ).run()

    summary = (
        spark.read.format("delta")
        .load(os.path.join(output, "performance_provision_summary"))
        .collect()
    )
    assert len(summary) == 1
    assert summary[0].active_endpoint_count == 1
    assert summary[0].count_issue_error_external == 1
