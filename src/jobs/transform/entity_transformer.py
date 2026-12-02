import logging
from datetime import datetime

from pyspark.sql.functions import (
    asc,
    col,
    desc,
    first,
    lit,
)
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import (
    row_number,
    struct,
    to_date,
    to_json,
    when,
)
from pyspark.sql.types import TimestampType
from pyspark.sql.window import Window

from jobs.config.schema import get_schema
from jobs.utils.df_utils import show_df
from jobs.utils.geometry_utils import calculate_centroid
from jobs.utils.s3_dataset_typology import get_dataset_typology

logger = logging.getLogger(__name__)

_STANDARD_COLUMNS = {
    "dataset",
    "end_date",
    "entity",
    "entry_date",
    "geometry",
    "json",
    "name",
    "organisation_entity",
    "point",
    "prefix",
    "quality",
    "reference",
    "start_date",
    "typology",
}


def _join_resource_dates(df, resource_df):
    """Attach the resource's own start/end dates for use as ranking criteria.

    Mirrors the LEFT JOIN in dataset_parquet.py's load_entities_range. A null
    end-date means the resource is live (not yet superseded) and must sort
    first, so it is coalesced to a sentinel that outranks every real date.

    A resource absent from resource.csv misses the join and also lands on the
    sentinel, so it sorts as live. That is duckdb's behaviour too; it is
    arguably the wrong default but is reproduced here deliberately rather than
    quietly diverging.
    """
    resource_dates = resource_df.select(
        col("resource"),
        col("start_date").alias("resource_start_date"),
        col("end_date").alias("resource_end_date_raw"),
    )

    return (
        df.join(resource_dates, on="resource", how="left")
        .withColumn(
            "resource_end_date",
            when(
                col("resource_end_date_raw").isNull()
                | (col("resource_end_date_raw") == ""),
                lit("2999-12-31"),
            ).otherwise(col("resource_end_date_raw")),
        )
        .drop("resource_end_date_raw")
    )


def _assert_entity_populated(df):
    """Fail loudly if fact_resource has not been backfilled with entity.

    entity and field were added to fact_resource by config#2913 and are
    populated per dataset by write_delta's replaceWhere on that dataset's
    next run. Until that has happened they are NULL for every row, and
    partitionBy("entity", "field") would collapse the whole dataset into a
    single group and silently emit a garbage entity table.

    Checking for one non-null entity short-circuits immediately in the
    healthy case; only an unbackfilled dataset pays for a full scan, and
    that scan ends in an exception rather than a bad publish.
    """
    if not df.select("entity").filter(col("entity").isNotNull()).limit(1).take(1):
        raise ValueError(
            "transform_entity: no fact_resource row has an entity. This dataset's "
            "fact_resource predates entity/field being added (config#2913). Run the "
            "dataset once to backfill before rebuilding entity from the fact tables."
        )


def _join_fact_values(df, fact_df):
    """Attach each winning fact's value.

    fact_hash is derived from (entity, field, value), so a hash uniquely
    determines its value, and transform_fact keeps exactly one row per hash.
    The join can therefore neither fan out nor change which row won.

    Only fact and value are selected: fact_resource and fact share eight
    column names (dataset, end_date, entity, entry_date, fact, field,
    priority, start_date), and pulling any of them in would silently shadow
    the ranking columns.
    """
    return df.join(fact_df.select(col("fact"), col("value")), on="fact", how="left")


def _deduplicate_eav(df):
    """Pick one winning row per (entity, field).

    Ordering is copied from dataset_parquet.py:610 (digital-land-python), which
    is the canonical implementation every duckdb-built dataset uses. Priority
    ranks FIRST so that an authoritative source beats a merely more recent one.

    The trailing resource and fact are ASC and give the window a total order, so
    the result is deterministic rather than dependent on Spark's partitioning.
    """
    ordering_cols = [
        desc("priority"),
        desc("entry_date"),
        desc("resource_end_date"),
        desc("resource_start_date"),
        desc("entry_number"),
        asc("resource"),
        asc("fact"),
    ]

    w = Window.partitionBy("entity", "field").orderBy(*ordering_cols)

    return (
        df.withColumn("row_num", row_number().over(w))
        .filter(col("row_num") == 1)
        .drop("row_num")
    )


def winning_statements(fact_resource_df, resource_df):
    """The statement that wins for each (entity, field), ranked exactly as transform_entity ranks them.

    Other outputs that need to know which facts are on the entity (such as the
    entity provenance documents) use this, so they always agree with entity.
    """
    return _deduplicate_eav(_join_resource_dates(fact_resource_df, resource_df))


def _pivot_to_entity(df, env):
    agg_dict = {"value": first("value")}
    if "priority" in df.columns:
        agg_dict["priority"] = spark_max("priority")

    pivot_df = df.groupBy("entity").pivot("field").agg(agg_dict["value"])

    if "priority" in df.columns:
        priority_df = df.groupBy("entity").agg(spark_max("priority").alias("priority"))
        pivot_df = pivot_df.join(priority_df, "entity", "left")

    show_df(pivot_df, 5, env)
    return pivot_df


def _add_quality_column(pivot_df):
    if "priority" not in pivot_df.columns:
        return pivot_df.withColumn("quality", lit(None).cast("string"))

    return pivot_df.withColumn(
        "quality",
        when(col("priority") == 1, lit("some"))
        .when(col("priority") == 2, lit("authoritative"))
        .otherwise(lit(None).cast("string")),
    ).drop("priority")


def _add_typology(df, dataset, env):
    typology_value = get_dataset_typology(dataset)
    logger.info(f"_add_typology: Fetched typology value: {typology_value}")
    df = df.withColumn("typology", lit(typology_value))
    show_df(df, 5, env)
    return df


def _normalise_column_names(df):
    for column in df.columns:
        if "-" in column:
            df = df.withColumnRenamed(column, column.replace("-", "_"))
    return df


def _set_dataset(df, dataset):
    df = df.withColumn("dataset", lit(dataset))
    if "geojson" in df.columns:
        df = df.drop("geojson")
    return df


def _join_organisation(df, organisation_df):
    return (
        df.join(
            organisation_df, df.organisation == organisation_df.organisation, "left"
        )
        .select(df["*"], organisation_df["entity"].alias("organisation_entity"))
        .drop("organisation")
    )


def _build_json_column(df):
    if "geometry" not in df.columns:
        df = df.withColumn("geometry", lit(None).cast("string"))
    if "end_date" not in df.columns:
        df = df.withColumn("end_date", lit(None).cast("date"))
    if "start_date" not in df.columns:
        df = df.withColumn("start_date", lit(None).cast("date"))
    if "name" not in df.columns:
        df = df.withColumn("name", lit(None).cast("string"))
    if "point" not in df.columns:
        df = df.withColumn("point", lit(None).cast("string"))

    diff_columns = [c for c in df.columns if c not in _STANDARD_COLUMNS]
    if diff_columns:
        # json keys use the spec's kebab-case field names, as the DLP pipeline does
        df = df.withColumn(
            "json",
            to_json(struct(*[col(c).alias(c.replace("_", "-")) for c in diff_columns])),
        )
        # to_json leaves out null fields, so an entity with none of its extra fields set gives {}
        df = df.withColumn(
            "json", when(col("json") == "{}", None).otherwise(col("json"))
        )
    else:
        df = df.withColumn("json", lit(None).cast("string"))
    return df


def _normalise_dates(df):
    for date_col in ["end_date", "entry_date", "start_date"]:
        if date_col in df.columns:
            df = df.withColumn(
                date_col,
                when(col(date_col) == "", None)
                .when(col(date_col).isNull(), None)
                .otherwise(to_date(col(date_col), "yyyy-MM-dd")),
            )
    return df


def _normalise_geometry(df):
    for geom_col in ["geometry", "point"]:
        if geom_col in df.columns:
            df = df.withColumn(
                geom_col,
                when(col(geom_col) == "", None)
                .when(col(geom_col).isNull(), None)
                .when(col(geom_col).startswith("POINT"), col(geom_col))
                .when(col(geom_col).startswith("POLYGON"), col(geom_col))
                .when(col(geom_col).startswith("MULTIPOLYGON"), col(geom_col))
                .otherwise(None),
            )
    return df


def _normalise_name(df):
    if "name" in df.columns:
        df = df.withColumn("name", when(col("name") == "", None).otherwise(col("name")))
    return df


def _final_projection(df):
    return get_schema("entity").enforce(df).dropDuplicates(["entity"])


def transform_entity(
    fact_resource_df, fact_df, dataset, organisation_df, resource_df, env=None
):
    """Build the entity table from fact_resource + fact + resource.

    Ranking runs on fact_resource, which carries every ordering column but no
    values, and fact is joined once at the end to supply the winning values.
    """
    logger.info("transform_entity: Transforming data for Entity table")
    show_df(fact_resource_df, 20, env)

    logger.info("transform_entity: Step 0 — check fact_resource has entity populated")
    _assert_entity_populated(fact_resource_df)

    logger.info("transform_entity: Step 1 — join resource dates")
    df = _join_resource_dates(fact_resource_df, resource_df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 2 — deduplicate EAV records")
    df = _deduplicate_eav(df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 3 — join winning facts to their values")
    df = _join_fact_values(df, fact_df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 4 — pivot to wide format")
    df = _pivot_to_entity(df, env)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 5 — add quality column")
    df = _add_quality_column(df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 6 — add typology")
    df = _add_typology(df, dataset, env)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 7 — normalise column names")
    df = _normalise_column_names(df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 8 — set dataset column")
    df = _set_dataset(df, dataset)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 9 — join organisation")
    df = _join_organisation(df, organisation_df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 10 — build JSON column")
    df = _build_json_column(df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 11 — normalise dates")
    df = _normalise_dates(df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 12 — normalise geometry")
    df = _normalise_geometry(df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 13 — normalise name")
    df = _normalise_name(df)
    show_df(df, 5, env)

    logger.info("transform_entity: Step 14 — final projection")
    df = _final_projection(df)
    show_df(df, 5, env)

    df = df.withColumn(
        "processed_timestamp",
        lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")).cast(TimestampType()),
    )

    df = calculate_centroid(df)
    logger.info("transform_entity: Complete")
    return df
