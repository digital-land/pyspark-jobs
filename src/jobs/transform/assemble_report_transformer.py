"""Transform the record of an assemble run into a row of the assemble report."""

from pyspark.sql.functions import coalesce, col, concat_ws, count_if, lit, when


def transform_assemble_report(
    resource_df, dataset_df, previous_resource_df, previous_dataset_df
):
    """Report what an incremental run would have found to do for one dataset.

    Compares the resources and versions a dataset is being assembled from with
    the ones it was last assembled from, and counts the resources that are new,
    removed, changed, only changed in their dates, or unchanged. Also gives the
    reason the dataset would have needed a full rebuild, null if it would not.

    A resource with no output hash on either side counts as changed, as there is
    nothing to show that it is the same.

    Args:
        resource_df: The dataset's assembled_resource rows for this run
        dataset_df: The dataset's assembled_dataset row for this run
        previous_resource_df: The dataset's assembled_resource rows from its last
                              run, empty if it has not been recorded before
        previous_dataset_df: The dataset's assembled_dataset row from its last
                             run, empty if it has not been recorded before

    Returns:
        DataFrame with one row
    """
    return _count_resources(resource_df, previous_resource_df).crossJoin(
        _compare_versions(dataset_df, previous_dataset_df)
    )


def _count_resources(resource_df, previous_resource_df):
    joined_df = resource_df.alias("current").join(
        previous_resource_df.alias("previous"), on="resource", how="full_outer"
    )
    same_output = coalesce(
        col("current.output_hash") == col("previous.output_hash"), lit(False)
    )
    same_dates = col("current.start_date").eqNullSafe(col("previous.start_date")) & col(
        "current.end_date"
    ).eqNullSafe(col("previous.end_date"))

    group = (
        when(col("previous.dataset").isNull(), "new")
        .when(col("current.dataset").isNull(), "removed")
        .when(~same_output, "changed")
        .when(~same_dates, "dates_changed")
        .otherwise("unchanged")
    )
    return joined_df.select(group.alias("group")).agg(
        *[
            count_if(col("group") == name).alias(f"{name}_resources")
            for name in ["new", "removed", "changed", "dates_changed", "unchanged"]
        ]
    )


def _compare_versions(dataset_df, previous_dataset_df):
    def differs(column):
        return ~col(f"current.{column}").eqNullSafe(col(f"previous.{column}"))

    joined_df = dataset_df.alias("current").join(
        previous_dataset_df.alias("previous"), on="dataset", how="left"
    )
    reasons = concat_ws(
        ", ",
        when(differs("assemble_version"), "assemble version"),
        when(differs("typology"), "typology"),
    )
    return joined_df.select(
        "dataset",
        col("current.assembled_at").alias("assembled_at"),
        col("previous.assembled_at").alias("previous_assembled_at"),
        when(col("previous.assembled_at").isNull(), "not recorded before")
        .when(reasons != "", reasons)
        .alias("full_rebuild_reason"),
    )
