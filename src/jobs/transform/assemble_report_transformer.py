"""Compare an assemble run with the dataset's last one for the assemble report.

The report shows what an incremental run would have found to do, and whether it
would have missed an entity that changed.
"""

from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    count_if,
    lit,
    when,
    xxhash64,
)


def group_resources(resource_df, previous_resource_df):
    """Sort a dataset's resources into new, removed, changed, dates_changed (the
    same output, but a different start or end date) and unchanged.

    A resource with no output hash on either side counts as changed, as there is
    nothing to show that it is the same.

    Args:
        resource_df: The dataset's assembled_resource rows for this run
        previous_resource_df: The dataset's assembled_resource rows from its last
                              run, empty if it has not been recorded before

    Returns:
        DataFrame with resource and group
    """
    joined_df = resource_df.alias("current").join(
        previous_resource_df.alias("previous"), on="resource", how="full_outer"
    )
    same_output = coalesce(
        col("current.output_hash") == col("previous.output_hash"), lit(False)
    )
    same_dates = col("current.start_date").eqNullSafe(col("previous.start_date")) & col(
        "current.end_date"
    ).eqNullSafe(col("previous.end_date"))

    return joined_df.select(
        "resource",
        when(col("previous.dataset").isNull(), "new")
        .when(col("current.dataset").isNull(), "removed")
        .when(~same_output, "changed")
        .when(~same_dates, "dates_changed")
        .otherwise("unchanged")
        .alias("group"),
    )


def find_affected_entities(
    groups_df, fact_resource_df, previous_fact_resource_df, old_resources_df=None
):
    """Find the entities an incremental run would have rebuilt: those with a fact,
    in this run or the last, from a resource that is not unchanged.

    Args:
        groups_df: DataFrame from group_resources
        fact_resource_df: The dataset's fact_resource rows for this run
        previous_fact_resource_df: The dataset's fact_resource rows from its last run
        old_resources_df: DataFrame from read_old_resources, or None when the
                          collection has no old-resource.csv

    Returns:
        DataFrame with one row per entity
    """
    resources = groups_df.filter(col("group") != "unchanged").select("resource")
    if old_resources_df is not None:
        # The facts of a 301 resource carry its replacement's hash
        replacements = (
            old_resources_df.filter(col("status") == "301")
            .select("old_resource", col("resource").alias("replacement"))
            .join(resources, on=col("old_resource") == col("resource"))
            .select("replacement")
        )
        resources = resources.union(replacements)

    return (
        fact_resource_df.select("resource", "entity")
        .union(previous_fact_resource_df.select("resource", "entity"))
        .join(resources, on="resource", how="left_semi")
        .filter(col("entity").isNotNull())
        .select("entity")
        .distinct()
    )


def find_changed_entities(entity_df, previous_entity_df):
    """Find the entities that were added, removed, or have a different value in any
    column other than processed_timestamp.

    Args:
        entity_df: The dataset's entity rows for this run
        previous_entity_df: The dataset's entity rows from its last run

    Returns:
        DataFrame with one row per entity
    """
    columns = [
        c
        for c in entity_df.columns
        if c in previous_entity_df.columns and c != "processed_timestamp"
    ]

    def row_hashes(df, name):
        # xxhash64 skips nulls, so a value that moves between columns needs isNull
        return df.select(
            "entity",
            xxhash64(*columns, *[col(c).isNull() for c in columns]).alias(name),
        )

    return (
        row_hashes(entity_df, "current")
        .join(row_hashes(previous_entity_df, "previous"), on="entity", how="full_outer")
        .filter(~col("current").eqNullSafe(col("previous")))
        .select("entity")
    )


def transform_assemble_report(
    dataset_df,
    previous_dataset_df,
    groups_df,
    entities,
    affected_entities,
    changed_entities,
    missed_entities,
):
    """Build the dataset's row of the assemble report.

    full_rebuild_reason is why an incremental run would have rebuilt the whole
    dataset, null if it would not. missed_entities only shows a fault in how
    affected entities are found when it is null.

    Args:
        dataset_df: The dataset's assembled_dataset row for this run
        previous_dataset_df: The dataset's assembled_dataset row from its last
                             run, empty if it has not been recorded before
        groups_df: DataFrame from group_resources
        entities: Number of entities in the dataset
        affected_entities: Number of entities from find_affected_entities
        changed_entities: Number of entities from find_changed_entities
        missed_entities: Number of changed entities that are not affected ones

    Returns:
        DataFrame with one row
    """

    def differs(column):
        return ~col(f"current.{column}").eqNullSafe(col(f"previous.{column}"))

    reasons = concat_ws(
        ", ",
        when(differs("assemble_version"), "assemble version"),
        when(differs("typology"), "typology"),
        when(differs("organisation_hash"), "organisations"),
    )
    versions_df = (
        dataset_df.alias("current")
        .join(previous_dataset_df.alias("previous"), on="dataset", how="left")
        .select(
            "dataset",
            col("current.assembled_at").alias("assembled_at"),
            col("previous.assembled_at").alias("previous_assembled_at"),
            when(col("previous.assembled_at").isNull(), "not recorded before")
            .when(reasons != "", reasons)
            .alias("full_rebuild_reason"),
        )
    )
    counts_df = groups_df.agg(
        *[
            count_if(col("group") == name).alias(f"{name}_resources")
            for name in ["new", "removed", "changed", "dates_changed", "unchanged"]
        ]
    )
    return versions_df.crossJoin(counts_df).select(
        "*",
        lit(entities).alias("entities"),
        lit(affected_entities).alias("affected_entities"),
        lit(changed_entities).alias("changed_entities"),
        lit(missed_entities).alias("missed_entities"),
    )
