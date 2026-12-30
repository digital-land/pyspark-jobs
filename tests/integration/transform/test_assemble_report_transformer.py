"""Integration tests for transform_assemble_report."""

from datetime import datetime

import pytest

from jobs.config.schema import get_schema
from jobs.transform.assemble_report_transformer import transform_assemble_report

LAST_NIGHT = datetime(2026, 1, 1)
TONIGHT = datetime(2026, 1, 2)


def _resources(spark, rows):
    return spark.createDataFrame(
        [("ds", *row) for row in rows],
        "dataset string, resource string, output_hash string, "
        "start_date string, end_date string",
    )


def _dataset(spark, assembled_at, version="v1", typology="geography"):
    return spark.createDataFrame(
        [("ds", version, typology, assembled_at)],
        "dataset string, assemble_version string, typology string, "
        "assembled_at timestamp",
    )


def _report(spark, tonight, last_night, dataset_df=None, previous_dataset_df=None):
    df = transform_assemble_report(
        _resources(spark, tonight),
        dataset_df or _dataset(spark, TONIGHT),
        _resources(spark, last_night),
        previous_dataset_df or _dataset(spark, LAST_NIGHT),
    )
    assert {f.field for f in get_schema("_incremental/assemble_report").fields} == set(
        df.columns
    )
    (row,) = df.collect()
    return row.asDict()


SAME = ("res", "hash", "2024-01-01", None)


@pytest.mark.parametrize(
    "tonight, last_night, group",
    [
        ([SAME], [], "new"),
        ([], [SAME], "removed"),
        ([SAME], [SAME], "unchanged"),
        ([("res", "other", "2024-01-01", None)], [SAME], "changed"),
        ([("res", "other", "2024-01-02", None)], [SAME], "changed"),
        ([("res", None, "2024-01-01", None)], [SAME], "changed"),
        ([SAME], [("res", None, "2024-01-01", None)], "changed"),
        (
            [("res", None, "2024-01-01", None)],
            [("res", None, "2024-01-01", None)],
            "changed",
        ),
        ([("res", "hash", "2024-01-02", None)], [SAME], "dates_changed"),
        ([("res", "hash", "2024-01-01", "2024-06-01")], [SAME], "dates_changed"),
    ],
)
def test_counts_a_resource_in_one_group(spark, tonight, last_night, group):
    report = _report(spark, tonight, last_night)

    counts = {k: v for k, v in report.items() if k.endswith("_resources") and v}
    assert counts == {f"{group}_resources": 1}


def test_no_resources_on_either_side_still_gives_a_row(spark):
    report = _report(spark, [], [])

    assert report["dataset"] == "ds"
    assert report["unchanged_resources"] == 0


@pytest.mark.parametrize(
    "version, typology, reason",
    [
        ("v1", "geography", None),
        ("v2", "geography", "assemble version"),
        ("v1", "category", "typology"),
        ("v1", None, "typology"),
        ("v2", "category", "assemble version, typology"),
    ],
)
def test_gives_the_reason_for_a_full_rebuild(spark, version, typology, reason):
    report = _report(
        spark, [SAME], [SAME], dataset_df=_dataset(spark, TONIGHT, version, typology)
    )

    assert report["full_rebuild_reason"] == reason
    assert report["assembled_at"] == TONIGHT
    assert report["previous_assembled_at"] == LAST_NIGHT


def test_a_dataset_with_no_record_would_need_a_full_rebuild(spark):
    report = _report(
        spark,
        [SAME],
        [],
        previous_dataset_df=_dataset(spark, LAST_NIGHT).limit(0),
    )

    assert report["full_rebuild_reason"] == "not recorded before"
    assert report["previous_assembled_at"] is None
