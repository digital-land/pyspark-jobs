"""Integration tests for transform_entity_provenance."""

import json

import pytest

from jobs.transform.entity_provenance_transformer import transform_entity_provenance

DATASET = "ds-a"

RESOURCE_COLUMNS = ["resource", "endpoints", "start_date", "end_date"]
ENDPOINT_COLUMNS = ["endpoint", "endpoint_url", "start_date", "end_date"]
SOURCE_COLUMNS = [
    "endpoint",
    "organisation",
    "licence",
    "attribution",
    "documentation_url",
    "pipelines",
]

# (fact, entity, field, value, [(resource, entry_date), ...])
FACTS = [
    ("name-old", 1, "name", "Old Name", [("res-old", "2024-01-01")]),
    ("name-new", 1, "name", "New Name", [("res-new", "2024-06-01")]),
    (
        "geom-old",
        1,
        "geometry",
        "POLYGON ((0 0, 1 0, 1 1, 0 0))",
        [("res-old", "2024-01-01")],
    ),
    (
        "geom-new",
        1,
        "geometry",
        "POLYGON ((0 0, 2 0, 2 2, 0 0))",
        [("res-new", "2024-06-01")],
    ),
    # filled in by the pipeline: the value is the start date of the resource stating it
    ("entry-filled-old", 1, "entry-date", "2024-01-01", [("res-old", "2024-01-01")]),
    ("entry-filled-new", 1, "entry-date", "2024-06-01", [("res-new", "2024-06-01")]),
    # supplied by the publisher: the value is not the resource's start date
    (
        "entry-publisher",
        1,
        "entry-date",
        "2023-03-03",
        [("res-old", "2024-01-01"), ("res-new", "2024-06-01")],
    ),
    (
        "ref-1",
        1,
        "reference",
        "R1",
        [("res-old", "2024-01-01"), ("res-new", "2024-06-01")],
    ),
    ("ref-2", 2, "reference", "R2", [("res-new", "2024-06-01")]),
]


def _fact_df(spark):
    rows = [
        (DATASET, "", entity, statements[-1][1], fact, field, 1, None, "", value)
        for fact, entity, field, value, statements in FACTS
    ]
    return spark.createDataFrame(
        rows,
        "dataset string, end_date string, entity bigint, entry_date string, fact string, "
        "field string, priority int, reference_entity bigint, start_date string, value string",
    )


def _fact_resource_df(spark):
    rows = [
        (DATASET, "", entity, entry_date, "1", fact, field, 1, resource, "")
        for fact, entity, field, _, statements in FACTS
        for resource, entry_date in statements
    ]
    return spark.createDataFrame(
        rows,
        "dataset string, end_date string, entity bigint, entry_date string, entry_number string, "
        "fact string, field string, priority int, resource string, start_date string",
    )


def _resource_df(spark):
    return spark.createDataFrame(
        [
            ("res-old", "ep-1", "2024-01-01", "2024-06-01"),
            ("res-new", "ep-1", "2024-06-01", ""),
        ],
        RESOURCE_COLUMNS,
    )


def _endpoint_df(spark):
    return spark.createDataFrame(
        [
            ("ep-1", "https://example.com/data.csv", "", ""),
            # a repeated row must not repeat the endpoint in the document
            ("ep-1", "https://example.com/data.csv", "", ""),
        ],
        ENDPOINT_COLUMNS,
    )


def _source_df(spark):
    return spark.createDataFrame(
        [
            (
                "ep-1",
                "org-a",
                "ogl3",
                "org-a-attribution",
                "https://example.com/about",
                DATASET,
            ),
            # the same source row added again (for example after being ended) appears once
            (
                "ep-1",
                "org-a",
                "ogl3",
                "org-a-attribution",
                "https://example.com/about",
                DATASET,
            ),
            # a row for a different dataset from the same endpoint is not listed
            (
                "ep-1",
                "org-a",
                "ogl3",
                "org-a-attribution",
                "https://example.com/other",
                "ds-b",
            ),
        ],
        SOURCE_COLUMNS,
    )


@pytest.fixture(scope="module")
def documents(spark):
    df = transform_entity_provenance(
        _fact_df(spark),
        _fact_resource_df(spark),
        _resource_df(spark),
        _endpoint_df(spark),
        _source_df(spark),
        DATASET,
    )
    return {row["entity"]: json.loads(row["document"]) for row in df.collect()}


def _facts(document):
    return {fact["fact"]: fact for fact in document["facts"]}


def test_one_document_per_entity(documents):
    """Every entity gets exactly one document, carrying its entity number and dataset."""
    assert sorted(documents) == [1, 2]
    assert documents[1]["entity"] == 1
    assert documents[1]["dataset"] == DATASET


def test_current_marks_the_facts_on_the_entity(documents):
    """The newer name is on the entity, so it is current and the older one is not."""
    facts = _facts(documents[1])

    assert facts["name-new"]["current"] is True
    assert facts["name-old"]["current"] is False


def test_old_geometry_shapes_are_left_out(documents):
    """A superseded geometry fact keeps its place but not its value; the current shape is kept."""
    facts = _facts(documents[1])

    assert facts["geom-old"]["value"] is None
    assert facts["geom-new"]["value"] == "POLYGON ((0 0, 2 0, 2 2, 0 0))"


def test_filled_in_entry_dates_are_left_out(documents):
    """entry-date facts filled in from the resource start date go, with their statements."""
    facts = _facts(documents[1])
    stated = {statement["fact"] for statement in documents[1]["statements"]}

    assert "entry-filled-old" not in facts
    assert "entry-filled-new" not in facts
    assert "entry-filled-old" not in stated
    assert "entry-filled-new" not in stated


def test_publisher_entry_dates_are_kept(documents):
    """An entry-date the publisher supplied is kept, with a statement for each resource."""
    facts = _facts(documents[1])
    statements = [
        s for s in documents[1]["statements"] if s["fact"] == "entry-publisher"
    ]

    assert facts["entry-publisher"]["value"] == "2023-03-03"
    assert {s["resource"] for s in statements} == {"res-old", "res-new"}


def test_statements_record_each_resource(documents):
    """A fact stated by two resources has two statements, in a fixed order."""
    statements = [s for s in documents[1]["statements"] if s["fact"] == "ref-1"]

    assert [s["resource"] for s in statements] == ["res-old", "res-new"]
    assert statements[0]["entry-number"] == 1
    assert statements[0]["start-date"] is None


def test_resources_list_their_endpoints_and_dates(documents):
    """Resources come from resource.csv, with blank dates as null."""
    resources = {r["resource"]: r for r in documents[1]["resources"]}

    assert resources["res-old"] == {
        "resource": "res-old",
        "endpoints": ["ep-1"],
        "start-date": "2024-01-01",
        "end-date": "2024-06-01",
    }
    assert resources["res-new"]["end-date"] is None


def test_endpoints_list_only_this_datasets_sources(documents):
    """The endpoint appears once, with only the source row that provides this dataset."""
    endpoints = documents[1]["endpoints"]

    assert endpoints == [
        {
            "endpoint": "ep-1",
            "endpoint-url": "https://example.com/data.csv",
            "start-date": None,
            "end-date": None,
            "sources": [
                {
                    "organisation": "org-a",
                    "licence": "ogl3",
                    "attribution": "org-a-attribution",
                    "documentation-url": "https://example.com/about",
                }
            ],
        }
    ]


def test_missing_values_are_written_as_null(documents):
    """Keys are always present, so readers do not have to guess whether a value is missing."""
    fact = _facts(documents[1])["ref-1"]

    assert fact == {
        "fact": "ref-1",
        "field": "reference",
        "value": "R1",
        "reference-entity": None,
        "start-date": None,
        "end-date": None,
        "entry-date": "2024-06-01",
        "priority": 1,
        "current": True,
    }


def test_entity_with_one_resource_only_lists_that_resource(documents):
    """Entity 2 is only stated by the newer resource, so only that resource is listed."""
    assert [r["resource"] for r in documents[2]["resources"]] == ["res-new"]
