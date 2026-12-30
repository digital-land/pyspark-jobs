"""Integration tests for the assemble report transformer."""

from datetime import datetime

import pytest

from jobs.config.schema import get_schema
from jobs.transform.assemble_report_transformer import (
    find_affected_entities,
    find_changed_entities,
    group_resources,
    transform_assemble_report,
)

LAST_NIGHT = datetime(2026, 1, 1)
TONIGHT = datetime(2026, 1, 2)


def _resources(spark, rows):
    return spark.createDataFrame(
        [("ds", *row) for row in rows],
        "dataset string, resource string, output_hash string, "
        "start_date string, end_date string",
    )


def _dataset(
    spark, assembled_at, version="v1", typology="geography", organisations="o1"
):
    return spark.createDataFrame(
        [("ds", version, typology, organisations, assembled_at)],
        "dataset string, assemble_version string, typology string, "
        "organisation_hash string, assembled_at timestamp",
    )


def _report(spark, tonight, last_night, dataset_df=None, previous_dataset_df=None):
    df = transform_assemble_report(
        dataset_df or _dataset(spark, TONIGHT),
        previous_dataset_df or _dataset(spark, LAST_NIGHT),
        group_resources(_resources(spark, tonight), _resources(spark, last_night)),
        entities=40,
        affected_entities=30,
        changed_entities=20,
        missed_entities=10,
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
    "version, typology, organisations, reason",
    [
        ("v1", "geography", "o1", None),
        ("v2", "geography", "o1", "assemble version"),
        ("v1", "category", "o1", "typology"),
        ("v1", None, "o1", "typology"),
        ("v1", "geography", "o2", "organisations"),
        ("v2", "category", "o2", "assemble version, typology, organisations"),
    ],
)
def test_gives_the_reason_for_a_full_rebuild(
    spark, version, typology, organisations, reason
):
    report = _report(
        spark,
        [SAME],
        [SAME],
        dataset_df=_dataset(spark, TONIGHT, version, typology, organisations),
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


def _facts(spark, rows):
    return spark.createDataFrame(rows, "resource string, entity bigint")


def _entities(df):
    return sorted(row["entity"] for row in df.collect())


def test_affected_entities_are_those_of_resources_that_are_not_unchanged(spark):
    groups_df = spark.createDataFrame(
        [
            ("res-new", "new"),
            ("res-removed", "removed"),
            ("res-changed", "changed"),
            ("res-dates", "dates_changed"),
            ("res-same", "unchanged"),
        ],
        "resource string, group string",
    )
    tonight = [
        ("res-new", 1),
        ("res-changed", 2),
        ("res-changed", 2),
        ("res-changed", None),
        ("res-dates", 3),
        ("res-same", 4),
    ]
    last_night = [
        ("res-removed", 5),
        ("res-changed", 6),
        ("res-dates", 3),
        ("res-same", 4),
    ]

    affected_df = find_affected_entities(
        groups_df, _facts(spark, tonight), _facts(spark, last_night)
    )

    assert _entities(affected_df) == [1, 2, 3, 5, 6]


def test_a_redirected_resource_affects_the_entities_of_its_replacement(spark):
    groups_df = spark.createDataFrame(
        [("res-old", "changed"), ("res-same", "unchanged")],
        "resource string, group string",
    )
    old_resources_df = spark.createDataFrame(
        [
            ("res-old", "301", "res-replacement"),
            ("res-same", "301", "res-same-replacement"),
            ("res-old", "410", "res-gone"),
        ],
        "old_resource string, status string, resource string",
    )
    facts = [("res-replacement", 1), ("res-same-replacement", 2), ("res-gone", 3)]

    affected_df = find_affected_entities(
        groups_df, _facts(spark, facts), _facts(spark, []), old_resources_df
    )

    assert _entities(affected_df) == [1]


def _entity_rows(spark, rows):
    return spark.createDataFrame(
        rows,
        "entity bigint, name string, start_date string, end_date string, "
        "processed_timestamp string",
    )


def test_changed_entities_are_added_removed_or_have_a_different_value(spark):
    last_night = [
        (1, "a", None, None, "last night"),
        (2, "a", None, None, "last night"),
        (3, "a", None, None, "last night"),
        (4, "a", "2024-01-01", None, "last night"),
        (5, "a", None, None, "last night"),
    ]
    tonight = [
        (1, "a", None, None, "tonight"),
        (2, "b", None, None, "tonight"),
        (3, None, None, None, "tonight"),
        (4, "a", None, "2024-01-01", "tonight"),
        (6, "a", None, None, "tonight"),
    ]

    changed_df = find_changed_entities(
        _entity_rows(spark, tonight), _entity_rows(spark, last_night)
    )

    assert _entities(changed_df) == [2, 3, 4, 5, 6]
