"""Entity provenance documents: one JSON document per entity.

Each document records where an entity's data came from:

- facts: every fact for the entity, with `current` true for the facts that are on the entity
- statements: every resource stating each fact (the fact_resource rows)
- resources: the resources behind those statements, from resource.csv
- endpoints: the endpoints those resources were collected from, from endpoint.csv,
  each with the sources (source.csv) that provide this dataset from it

Two kinds of fact are left out to keep documents small:

- old geometry shapes: superseded geometry facts stay, with their statements, but
  `value` is null. The current shape is on the entity.
- filled-in entry dates: when a record has no entry-date the pipeline fills it with
  the resource's start date, so every new resource creates a new entry-date fact for
  every entity. A fact counts as filled-in when its value equals the start date of
  every resource stating it. Its statements are left out too.
"""

import logging

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from jobs.transform.entity_transformer import winning_statements

logger = logging.getLogger(__name__)

GEOMETRY_FIELD = "geometry"
ENTRY_DATE_FIELD = "entry-date"


def _blank_to_null(column: Column) -> Column:
    """CSV inputs use '' for missing values; documents use null."""
    return F.when(F.trim(column) == "", F.lit(None)).otherwise(column)


def _sorted_structs(sort_columns, fields) -> Column:
    """collect_list of structs in a fixed order, keeping only `fields`.

    `fields` is a list of (key, column) pairs giving the document keys in output
    order. The sort columns are packed in front so array_sort orders by them, then
    dropped, so the same input always gives the same document.
    """
    sort_keys = [column.alias(f"_sort{i}") for i, column in enumerate(sort_columns)]
    payload = [column.alias(key) for key, column in fields]
    collected = F.array_sort(F.collect_list(F.struct(*sort_keys, *payload)))
    return F.transform(
        collected, lambda item: F.struct(*[item[key].alias(key) for key, _ in fields])
    )


def _filled_in_entry_date_facts(fact_df, fact_resource_df, resource_df) -> DataFrame:
    """entry-date facts whose value is the start date of every resource stating them."""
    entry_date_facts = fact_df.filter(F.col("field") == ENTRY_DATE_FIELD).select(
        "fact", "value"
    )
    resource_starts = resource_df.select(
        "resource", F.col("start_date").alias("resource_start_date")
    )
    matches = F.coalesce(
        F.col("value") == F.col("resource_start_date"), F.lit(False)
    ).cast("int")
    return (
        fact_resource_df.select("fact", "resource")
        .join(entry_date_facts, "fact")
        .join(resource_starts, "resource", "left")
        .groupBy("fact")
        .agg(F.min(matches).alias("all_match"))
        .filter(F.col("all_match") == 1)
        .select("fact")
    )


def _facts_by_entity(fact_df, current_facts, left_out) -> DataFrame:
    facts = (
        fact_df.join(left_out, "fact", "left_anti")
        .join(current_facts, "fact", "left")
        .withColumn("current", F.coalesce(F.col("current"), F.lit(False)))
        .withColumn(
            "value",
            F.when(
                (F.col("field") == GEOMETRY_FIELD) & ~F.col("current"), F.lit(None)
            ).otherwise(F.col("value")),
        )
    )
    return facts.groupBy("entity").agg(
        _sorted_structs(
            [F.col("field"), F.col("fact")],
            [
                ("fact", F.col("fact")),
                ("field", F.col("field")),
                ("value", F.col("value")),
                ("reference-entity", F.col("reference_entity").cast("long")),
                ("start-date", _blank_to_null(F.col("start_date"))),
                ("end-date", _blank_to_null(F.col("end_date"))),
                ("entry-date", _blank_to_null(F.col("entry_date"))),
                ("priority", F.col("priority").cast("int")),
                ("current", F.col("current")),
            ],
        ).alias("facts")
    )


def _statements_by_entity(statements) -> DataFrame:
    return statements.groupBy("entity").agg(
        _sorted_structs(
            [F.col("fact"), F.col("entry_date"), F.col("resource")],
            [
                ("fact", F.col("fact")),
                ("resource", F.col("resource")),
                ("entry-date", _blank_to_null(F.col("entry_date"))),
                ("entry-number", F.col("entry_number").cast("int")),
                ("priority", F.col("priority").cast("int")),
                ("start-date", _blank_to_null(F.col("start_date"))),
                ("end-date", _blank_to_null(F.col("end_date"))),
            ],
        ).alias("statements")
    )


def _entity_resources(statements, resource_df) -> DataFrame:
    """One row per (entity, resource), with the resource's endpoints and dates."""
    endpoints = F.array_sort(
        F.filter(
            F.split(F.coalesce(F.col("endpoints"), F.lit("")), ";"),
            lambda endpoint: endpoint != "",
        )
    )
    resources = resource_df.dropDuplicates(["resource"]).select(
        "resource",
        endpoints.alias("endpoint_list"),
        _blank_to_null(F.col("start_date")).alias("resource_start_date"),
        _blank_to_null(F.col("end_date")).alias("resource_end_date"),
    )
    return (
        statements.select("entity", "resource")
        .distinct()
        .join(resources, "resource", "left")
    )


def _resources_by_entity(entity_resources) -> DataFrame:
    return entity_resources.groupBy("entity").agg(
        _sorted_structs(
            [F.col("resource_start_date"), F.col("resource")],
            [
                ("resource", F.col("resource")),
                ("endpoints", F.coalesce(F.col("endpoint_list"), F.array())),
                ("start-date", F.col("resource_start_date")),
                ("end-date", F.col("resource_end_date")),
            ],
        ).alias("resources")
    )


def _endpoints_by_entity(
    entity_resources, endpoint_df, source_df, dataset
) -> DataFrame:
    entity_endpoints = (
        entity_resources.select(
            "entity", F.explode_outer("endpoint_list").alias("endpoint")
        )
        .filter(F.col("endpoint").isNotNull())
        .distinct()
    )

    # endpoint.csv should hold one row per endpoint; dropDuplicates guarantees no fan-out
    endpoints = endpoint_df.dropDuplicates(["endpoint"]).select(
        "endpoint",
        _blank_to_null(F.col("endpoint_url")).alias("endpoint_url"),
        _blank_to_null(F.col("start_date")).alias("endpoint_start_date"),
        _blank_to_null(F.col("end_date")).alias("endpoint_end_date"),
    )

    # an endpoint can have one source row per dataset (pipelines), so keep only
    # the rows that provide this dataset
    pipelines = F.split(F.coalesce(F.col("pipelines"), F.lit("")), ";")
    sources = (
        source_df.filter(F.array_contains(pipelines, dataset))
        .select(
            "endpoint",
            _blank_to_null(F.col("organisation")).alias("organisation"),
            _blank_to_null(F.col("licence")).alias("licence"),
            _blank_to_null(F.col("attribution")).alias("attribution"),
            _blank_to_null(F.col("documentation_url")).alias("documentation_url"),
        )
        .distinct()
        .groupBy("endpoint")
        .agg(
            _sorted_structs(
                [F.col("organisation"), F.col("documentation_url")],
                [
                    ("organisation", F.col("organisation")),
                    ("licence", F.col("licence")),
                    ("attribution", F.col("attribution")),
                    ("documentation-url", F.col("documentation_url")),
                ],
            ).alias("sources")
        )
    )

    detailed = entity_endpoints.join(endpoints, "endpoint", "left").join(
        sources, "endpoint", "left"
    )
    sources_type = sources.schema["sources"].dataType
    return detailed.groupBy("entity").agg(
        _sorted_structs(
            [F.col("endpoint")],
            [
                ("endpoint", F.col("endpoint")),
                ("endpoint-url", F.col("endpoint_url")),
                ("start-date", F.col("endpoint_start_date")),
                ("end-date", F.col("endpoint_end_date")),
                (
                    "sources",
                    F.coalesce(F.col("sources"), F.array().cast(sources_type)),
                ),
            ],
        ).alias("endpoints")
    )


def transform_entity_provenance(
    fact_df, fact_resource_df, resource_df, endpoint_df, source_df, dataset
) -> DataFrame:
    """Build one provenance document per entity.

    Args:
        fact_df: the dataset's facts (transform_fact output)
        fact_resource_df: the dataset's statements (transform_fact_resource output),
            with entity and field populated
        resource_df: resource.csv, columns normalised to underscores
        endpoint_df: endpoint.csv, columns normalised to underscores
        source_df: source.csv, columns normalised to underscores
        dataset: the dataset being built

    Returns:
        DataFrame with columns entity (long) and document (JSON string)
    """
    logger.info(f"transform_entity_provenance: building documents for {dataset}")

    current_facts = (
        winning_statements(fact_resource_df, resource_df)
        .select("fact")
        .distinct()
        .withColumn("current", F.lit(True))
    )
    left_out = _filled_in_entry_date_facts(fact_df, fact_resource_df, resource_df)

    statements = fact_resource_df.join(left_out, "fact", "left_anti")
    entity_resources = _entity_resources(statements, resource_df)

    facts = _facts_by_entity(fact_df, current_facts, left_out)
    statements_by_entity = _statements_by_entity(statements)
    resources = _resources_by_entity(entity_resources)
    endpoints = _endpoints_by_entity(entity_resources, endpoint_df, source_df, dataset)

    endpoints_type = endpoints.schema["endpoints"].dataType
    documents = (
        facts.join(statements_by_entity, "entity", "left")
        .join(resources, "entity", "left")
        .join(endpoints, "entity", "left")
        .select(
            F.col("entity").cast("long").alias("entity"),
            F.to_json(
                F.struct(
                    F.col("entity").cast("long").alias("entity"),
                    F.lit(dataset).alias("dataset"),
                    F.col("facts"),
                    F.col("statements"),
                    F.col("resources"),
                    F.coalesce(
                        F.col("endpoints"), F.array().cast(endpoints_type)
                    ).alias("endpoints"),
                ),
                {"ignoreNullFields": "false"},
            ).alias("document"),
        )
    )

    logger.info("transform_entity_provenance: complete")
    return documents
