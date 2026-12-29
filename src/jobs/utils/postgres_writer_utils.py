import hashlib
import logging
import time
from datetime import datetime

import pg8000
from pyspark.sql.functions import col, explode, expr, lit, to_json
from pyspark.sql.types import DateType, IntegerType, LongType

from jobs.utils.db_url import parse_database_url
from jobs.utils.df_utils import show_df

logger = logging.getLogger(__name__)

# Datasets that require geometry to be subdivided and written to entity_subdivided.
# Used until config's dataset-config.csv has a subdivide-geometry column; set it there.
SUBDIVIDED_DATASETS = [
    "flood-risk-zone",
]


# The atomic commit rewrites a whole dataset in the live entity table in one transaction.
# title-boundary's INSERT (22.8M rows) took 94 minutes in August 2026 and over 2 hours in
# October 2026, so allow 6 hours. The connection's own timeout must outlast the statement
# timeout, so Postgres cancels the statement cleanly rather than the client giving up
# while the statement is still running on the server.
ATOMIC_COMMIT_STATEMENT_TIMEOUT_SECONDS = 6 * 60 * 60  # 6 hours
ATOMIC_COMMIT_CONNECTION_TIMEOUT_SECONDS = (
    ATOMIC_COMMIT_STATEMENT_TIMEOUT_SECONDS + 10 * 60
)  # 6 hours + 10 mins

# SQLSTATE query_canceled, raised when statement_timeout cancels a statement
QUERY_CANCELED = "57014"


# The geometry repairs the old Postgres loader (digital-land-postgres task/pgload/load.py) makes
# after loading a dataset, with the same SQL and in the same order: make invalid geometry valid,
# keeping only the polygons where that gives a geometry collection, then null any geometry that
# is still invalid. Each is limited to the entities found invalid in Spark, so the dataset's rows
# in the live table don't all have to be checked.
GEOMETRY_REPAIRS = [
    (
        "make valid",
        """
        UPDATE entity SET geometry = ST_MakeValid(geometry)
        WHERE geometry IS NOT NULL
            AND ST_GeometryType(ST_MakeValid(geometry)) = 'ST_MultiPolygon'
            AND dataset = %s
            AND ((ST_IsSimple(geometry) AND NOT ST_IsValid(geometry)) OR NOT ST_IsSimple(geometry))
            AND entity = ANY(%s);
        """,
    ),
    (
        "make valid and extract polygons",
        """
        UPDATE entity SET geometry = ST_CollectionExtract(ST_MakeValid(geometry))
        WHERE geometry IS NOT NULL
            AND ST_GeometryType(ST_MakeValid(geometry)) = 'ST_GeometryCollection'
            AND dataset = %s
            AND ((ST_IsSimple(geometry) AND NOT ST_IsValid(geometry)) OR NOT ST_IsSimple(geometry))
            AND entity = ANY(%s);
        """,
    ),
    (
        "null geometry still invalid",
        """
        UPDATE entity SET geometry = NULL, geojson = NULL
        WHERE dataset = %s
            AND geometry IS NOT NULL
            AND NOT ST_IsValid(geometry)
            AND entity = ANY(%s);
        """,
    ),
]


def _is_statement_timeout(error):
    """Whether a pg8000 error is a statement cancelled by statement_timeout.

    pg8000 puts the server's error fields in the exception's first argument, keyed by
    their protocol codes, with C holding the SQLSTATE.
    """
    fields = error.args[0] if error.args else None
    return isinstance(fields, dict) and fields.get("C") == QUERY_CANCELED


def _ensure_required_columns(df, required_cols, defaults=None, logger=None):
    """
    Ensures all required columns exist in df. Adds missing columns as NULL (or default values).
    Also normalises types for existing columns to expected types where applicable.

    Args:
        df: Spark DataFrame
        required_cols: list[str] of column names expected downstream
        defaults: dict[str, any] optional default values per missing column
        logger: optional logger
    Returns:
        DataFrame with all required columns present and types normalised
    """
    defaults = defaults or {}
    existing = set(df.columns)
    missing = [c for c in required_cols if c not in existing]
    extra = [c for c in df.columns if c not in set(required_cols)]

    if logger:
        if missing:
            logger.warning(
                f"PG writer: Missing columns will be set to NULL/defaults: {missing}"
            )
        if extra:
            logger.info(
                f"PG writer: Extra columns present (ignored by select): {extra}"
            )

    # Add missing columns with appropriate types
    for c in missing:
        default_val = defaults.get(c, None)
        if c in ["entity", "organisation_entity"]:
            df = df.withColumn(c, lit(default_val).cast("bigint"))
        elif c in [
            "json",
            "geojson",
            "geometry",
            "point",
            "quality",
            "name",
            "prefix",
            "reference",
            "typology",
            "dataset",
        ]:
            df = df.withColumn(c, lit(default_val).cast("string"))
        elif c in ["entry_date", "start_date", "end_date"]:
            df = df.withColumn(c, lit(default_val).cast("date"))
        else:
            df = df.withColumn(c, lit(default_val).cast("string"))

    # Normalise types for existing columns (not only missing ones)
    from pyspark.sql.types import DateType, LongType

    if "entity" in existing:
        df = df.withColumn("entity", col("entity").cast(LongType()))
    if "organisation_entity" in existing:
        df = df.withColumn(
            "organisation_entity", col("organisation_entity").cast(LongType())
        )

    for c in ["entry_date", "start_date", "end_date"]:
        if c in existing:
            df = df.withColumn(c, col(c).cast(DateType()))

    # If json/geojson are structs/arrays/maps, serialise to JSON strings for JDBC
    from pyspark.sql.types import ArrayType, MapType, StructType

    for c in ["json", "geojson"]:
        if c in existing and isinstance(
            df.schema[c].dataType, (StructType, ArrayType, MapType)
        ):
            df = df.withColumn(c, to_json(col(c)))

    # Ensure text-like fields are strings
    for c in ["name", "dataset", "prefix", "reference", "typology", "quality"]:
        if c in existing:
            df = df.withColumn(c, col(c).cast("string"))

    return df


def _invalid_geometry_entities(df):
    """Return the entities whose geometry is invalid, so only those are repaired in Postgres.

    Uses Sedona, whose validity check (JTS) found exactly the same invalid geometries as
    PostGIS (GEOS) across title-boundary, conservation-area, listed-building-outline and
    central-activities-zone.
    """
    rows = (
        df.where("geometry IS NOT NULL AND geometry <> ''")
        .where("NOT ST_IsValid(ST_GeomFromWKT(geometry))")
        .select("entity")
        .collect()
    )
    return [int(row.entity) for row in rows]


def write_dataframe_to_postgres_jdbc(df, table_name, data_set, database_url):
    """
    Write DataFrame to PostgreSQL using staging table and atomic transaction with retry logic.
    JDBC write and transaction block are retried on transient failures.

    Args:
        df: Spark DataFrame to write
        table_name: Target table name
        data_set: Dataset identifier
        database_url: PostgreSQL connection URL (postgresql://user:pass@host:port/dbname)
    """
    logger.info("write_dataframe_to_postgres_jdbc: Show df:")
    show_df(df, 5, "local")

    conn_params = parse_database_url(database_url)
    row_count = df.count()
    logger.info(
        f"write_dataframe_to_postgres_jdbc: Writing {row_count:,} rows for {data_set}"
    )

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dataset_hash = hashlib.md5(data_set.encode()).hexdigest()[:8]
    staging_table = f"entity_staging_{dataset_hash}_{timestamp}"

    # Step 1: Create staging table with explicit types
    try:
        conn_params["timeout"] = 1800  # 30 minutes
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(
            f"""
        CREATE TABLE {staging_table} (
            entity BIGINT,
            name TEXT,
            entry_date DATE,
            start_date DATE,
            end_date DATE,
            dataset TEXT,
            json JSONB,
            organisation_entity BIGINT,
            prefix TEXT,
            reference TEXT,
            typology TEXT,
            geojson JSONB,
            geometry GEOMETRY(MULTIPOLYGON, 4326),
            point GEOMETRY(POINT, 4326),
            quality TEXT
        );
        """
        )
        conn.commit()
        cur.close()
        conn.close()
        logger.info(f"write_dataframe_to_postgres_jdbc: Created {staging_table}")
    except Exception as e:
        logger.error(f"Failed to create staging table: {e}")
        raise

    # Step 2: Prepare DataFrame (enforce required cols and normalise)
    required_cols = [
        "entity",
        "name",
        "entry_date",
        "start_date",
        "end_date",
        "dataset",
        "json",
        "organisation_entity",
        "prefix",
        "reference",
        "typology",
        "geojson",
        "geometry",
        "point",
        "quality",
    ]

    df_typed = _ensure_required_columns(df, required_cols, defaults=None, logger=logger)
    df_typed = (
        df_typed.select(*required_cols)
        .withColumn("entity", col("entity").cast(LongType()))
        .withColumn("organisation_entity", col("organisation_entity").cast(LongType()))
    )

    # Step 3: JDBC write with retry
    url = f"jdbc:postgresql://{conn_params['host']}:{conn_params['port']}/{conn_params['database']}"
    num_partitions = max(1, min(20, row_count // 50000))

    max_attempts = 3
    attempt = 0
    while attempt < max_attempts:
        try:
            df_typed.repartition(num_partitions).write.jdbc(
                url=url,
                table=staging_table,
                mode="append",
                properties={
                    "user": conn_params["user"],
                    "password": conn_params["password"],
                    "driver": "org.postgresql.Driver",
                    "stringtype": "unspecified",
                    "batchsize": "5000",
                    "reWriteBatchedInserts": "true",
                    "numPartitions": str(num_partitions),
                },
            )
            logger.info(
                f"write_dataframe_to_postgres_jdbc: JDBC write successful on attempt {attempt + 1}"
            )
            break
        except Exception as e:
            attempt += 1
            logger.warning(f"JDBC write failed (attempt {attempt}): {e}")
            if attempt < max_attempts:
                sleep_time = 5 * attempt
                logger.info(f"Retrying JDBC write in {sleep_time}s...")
                time.sleep(sleep_time)
            else:
                logger.error("Max retries reached for JDBC write. Failing job.")
                raise

    invalid_entities = _invalid_geometry_entities(df_typed)
    logger.info(
        f"write_dataframe_to_postgres_jdbc: {len(invalid_entities):,} entities have invalid geometry, "
        "to be repaired after the insert"
    )

    # Step 4: Atomic transaction with explicit column list and casts
    attempt = 0
    while attempt < max_attempts:
        try:
            conn_params["timeout"] = ATOMIC_COMMIT_CONNECTION_TIMEOUT_SECONDS
            conn = pg8000.connect(**conn_params)
            cur = conn.cursor()
            cur.execute(
                f"SET statement_timeout = '{ATOMIC_COMMIT_STATEMENT_TIMEOUT_SECONDS * 1000}';"
            )
            cur.execute("BEGIN;")

            # Delete existing dataset rows. Logged before/after (with timing)
            # because this and the insert below are the only two statements
            # that can run long enough to hit statement_timeout, and a
            # cancelled statement's error alone doesn't say which one was
            # in flight -- these lines are what let a future timeout tell us
            # that directly instead of leaving it to guesswork.
            delete_start = time.monotonic()
            logger.info(f"Atomic commit: starting DELETE for dataset={data_set}")
            cur.execute("DELETE FROM entity WHERE dataset = %s;", (data_set,))
            deleted = cur.rowcount
            logger.info(
                f"Atomic commit: DELETE removed {deleted:,} rows in "
                f"{time.monotonic() - delete_start:.1f}s, starting INSERT"
            )

            # Insert using explicit column mapping to avoid positional mismatches
            insert_start = time.monotonic()
            cur.execute(
                f"""
            INSERT INTO entity (
                entity, name, entry_date, start_date, end_date,
                dataset, json, organisation_entity, prefix, reference,
                typology, geojson, geometry, point, quality
            )
            SELECT
                entity,
                name,
                entry_date::date,
                start_date::date,
                end_date::date,
                dataset::text,
                json::jsonb,
                organisation_entity::bigint,
                prefix::text,
                reference::text,
                typology::text,
                geojson::jsonb,
                geometry,
                point,
                quality::text
            FROM {staging_table};
            """
            )
            inserted = cur.rowcount
            logger.info(
                f"Atomic commit: INSERT wrote {inserted:,} rows in "
                f"{time.monotonic() - insert_start:.1f}s"
            )

            # Repair invalid geometry the way the old Postgres loader did after a load
            if invalid_entities:
                for label, repair_sql in GEOMETRY_REPAIRS:
                    cur.execute(repair_sql, (data_set, invalid_entities))
                    logger.info(
                        f"Atomic commit: geometry repair '{label}' updated {cur.rowcount:,} rows"
                    )

            # Drop staging and commit
            cur.execute(f"DROP TABLE {staging_table};")
            cur.execute("COMMIT;")
            logger.info(
                f"Atomic commit successful on attempt {attempt + 1} - Deleted {deleted:,}, Inserted {inserted:,} rows"
            )
            break
        except Exception as e:
            try:
                cur.execute("ROLLBACK;")
            except Exception:
                pass
            attempt += 1
            logger.warning(f"Atomic commit failed (attempt {attempt}): {e}")

            # Retrying a timeout would only time out again, holding the live table
            # for another full timeout each time
            if _is_statement_timeout(e):
                logger.error(
                    "Atomic commit hit the statement timeout, not retrying. Failing job."
                )
                raise

            if attempt < max_attempts:
                sleep_time = 5 * attempt
                logger.info(f"Retrying atomic commit in {sleep_time}s...")
                time.sleep(sleep_time)
            else:
                logger.error("Max retries reached for atomic commit. Failing job.")
                raise
        finally:
            try:
                cur.close()
                conn.close()
            except Exception:
                pass

    # Step 5: Safety cleanup - drop staging if it still exists
    try:
        logger.info(
            "write_dataframe_to_postgres_jdbc: Finally drop staging table if it still exists"
        )
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {staging_table};")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"Cleanup drop staging table failed or not needed: {e}")


def write_entity_subdivided_to_postgres(entity_df, dataset, database_url):
    """
    Subdivide complex geometries in Spark and write to entity_subdivided table
    using a staging table and atomic swap, mirroring the entity write pattern.

    Args:
        entity_df: Spark DataFrame with entity data (must have entity, dataset, geometry columns)
        dataset: Dataset identifier
        database_url: PostgreSQL connection URL
    """
    from sedona.spark import SedonaContext

    SedonaContext.create(entity_df.sparkSession)

    logger.info(
        f"write_entity_subdivided_to_postgres: Subdividing geometries for {dataset}"
    )

    # Build subdivided DataFrame: one row per subdivided geometry fragment.
    # ST_SubDivide(geom, 256) matches the PostGIS default max_vertices of 256.
    # ST_AsText produces WKT; stringtype=unspecified in JDBC causes PostgreSQL
    # to implicitly cast it back to geometry on insert.
    subdivided_df = (
        entity_df.filter(col("geometry").isNotNull())
        .select(
            col("entity"),
            col("dataset"),
            expr("ST_MakeValid(ST_GeomFromWKT(geometry))").alias("geom"),
        )
        .filter(expr("ST_IsValid(geom)"))
        .withColumn("geom_parts", expr("ST_SubDivide(geom, 256)"))
        .select("entity", "dataset", explode("geom_parts").alias("geom_part"))
        .withColumn("geometry_subdivided", expr("ST_AsText(ST_Multi(geom_part))"))
        .select("entity", "dataset", "geometry_subdivided")
    )

    conn_params = parse_database_url(database_url)
    row_count = subdivided_df.count()
    logger.info(
        f"write_entity_subdivided_to_postgres: {row_count:,} subdivided rows for {dataset}"
    )

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    dataset_hash = hashlib.md5(dataset.encode()).hexdigest()[:8]
    staging_table = f"entity_subdivided_staging_{dataset_hash}_{timestamp}"

    # Step 1: Create staging table
    try:
        conn_params["timeout"] = 1800
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(
            f"""
            CREATE TABLE {staging_table} (
                entity BIGINT,
                dataset TEXT,
                geometry_subdivided GEOMETRY(MULTIPOLYGON, 4326)
            );
            """
        )
        conn.commit()
        cur.close()
        conn.close()
        logger.info(
            f"write_entity_subdivided_to_postgres: Created staging table {staging_table}"
        )
    except Exception as e:
        logger.error(f"Failed to create entity_subdivided staging table: {e}")
        raise

    # Step 2: JDBC bulk write to staging
    url = f"jdbc:postgresql://{conn_params['host']}:{conn_params['port']}/{conn_params['database']}"
    num_partitions = max(1, min(20, row_count // 50000))

    max_attempts = 3
    attempt = 0
    while attempt < max_attempts:
        try:
            subdivided_df.repartition(num_partitions).write.jdbc(
                url=url,
                table=staging_table,
                mode="append",
                properties={
                    "user": conn_params["user"],
                    "password": conn_params["password"],
                    "driver": "org.postgresql.Driver",
                    "stringtype": "unspecified",
                    "batchsize": "5000",
                    "reWriteBatchedInserts": "true",
                    "numPartitions": str(num_partitions),
                },
            )
            logger.info(
                f"write_entity_subdivided_to_postgres: JDBC write successful on attempt {attempt + 1}"
            )
            break
        except Exception as e:
            attempt += 1
            logger.warning(
                f"Entity subdivided JDBC write failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                sleep_time = 5 * attempt
                logger.info(f"Retrying JDBC write in {sleep_time}s...")
                time.sleep(sleep_time)
            else:
                logger.error("Max retries reached for entity_subdivided JDBC write.")
                raise

    # Step 3: Atomic swap
    attempt = 0
    while attempt < max_attempts:
        try:
            conn_params["timeout"] = 1800
            conn = pg8000.connect(**conn_params)
            cur = conn.cursor()
            cur.execute("SET statement_timeout = '1800000';")
            cur.execute("BEGIN;")

            cur.execute("DELETE FROM entity_subdivided WHERE dataset = %s;", (dataset,))
            deleted = cur.rowcount

            cur.execute(
                f"""
                INSERT INTO entity_subdivided (entity, dataset, geometry_subdivided)
                SELECT entity, dataset::text, geometry_subdivided
                FROM {staging_table};
                """
            )
            inserted = cur.rowcount

            cur.execute(f"DROP TABLE {staging_table};")
            cur.execute("COMMIT;")
            logger.info(
                f"write_entity_subdivided_to_postgres: Atomic commit successful on attempt {attempt + 1}"
                f" - Deleted {deleted:,}, Inserted {inserted:,} rows"
            )
            break
        except Exception as e:
            try:
                cur.execute("ROLLBACK;")
            except Exception:
                pass
            attempt += 1
            logger.warning(
                f"Entity subdivided atomic commit failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                sleep_time = 5 * attempt
                logger.info(f"Retrying atomic commit in {sleep_time}s...")
                time.sleep(sleep_time)
            else:
                logger.error("Max retries reached for entity_subdivided atomic commit.")
                raise
        finally:
            try:
                cur.close()
                conn.close()
            except Exception:
                pass

    # Step 4: Safety cleanup
    try:
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {staging_table};")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(
            f"Cleanup drop entity_subdivided staging table failed or not needed: {e}"
        )


def _count_db_rows(conn, table: str) -> int:
    """Return the current row count for a table using an existing connection."""
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {table};")
    count = cur.fetchone()[0]
    cur.close()
    return count


def write_old_entity_to_postgres(df, database_url):
    """
    Write the old_entity DataFrame to PostgreSQL using a staging table and full table swap.

    Because all collections are processed at once, the entire old_entity table is replaced
    atomically: TRUNCATE + INSERT from staging, so there is never a partial state.

    Args:
        df: Spark DataFrame with old_entity columns.
        database_url: PostgreSQL connection URL (postgresql://user:pass@host:port/dbname)
    """
    conn_params = parse_database_url(database_url)
    row_count = df.count()
    logger.info(f"write_old_entity_to_postgres: Writing {row_count:,} rows")

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    hash_suffix = hashlib.md5(timestamp.encode()).hexdigest()[:8]
    staging_table = f"old_entity_staging_{hash_suffix}_{timestamp}"

    # collection is stored in parquet but not in the Postgres table
    required_cols = [
        "old_entity",
        "status",
        "entity",
        "notes",
        "end_date",
        "entry_date",
        "start_date",
        "dataset",
    ]

    # Step 1: Create staging table
    try:
        conn_params["timeout"] = 1800
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(
            f"""
            CREATE TABLE {staging_table} (
                old_entity BIGINT,
                status INT,
                entity BIGINT,
                notes TEXT,
                end_date DATE,
                entry_date DATE,
                start_date DATE,
                dataset TEXT
            );
            """
        )
        conn.commit()
        cur.close()
        conn.close()
        logger.info(f"write_old_entity_to_postgres: Created {staging_table}")
    except Exception as e:
        logger.error(
            f"write_old_entity_to_postgres: Failed to create staging table: {e}"
        )
        raise

    # Step 2: Prepare DataFrame
    df_typed = (
        df.select(*required_cols)
        .withColumn("old_entity", col("old_entity").cast(LongType()))
        .withColumn("status", col("status").cast(IntegerType()))
        .withColumn("entity", col("entity").cast(LongType()))
        .withColumn("end_date", col("end_date").cast(DateType()))
        .withColumn("entry_date", col("entry_date").cast(DateType()))
        .withColumn("start_date", col("start_date").cast(DateType()))
    )

    if logger.isEnabledFor(logging.DEBUG):
        conn = pg8000.connect(**conn_params)
        db_count_before = _count_db_rows(conn, "old_entity")
        conn.close()
        logger.debug(
            f"write_old_entity_to_postgres: DataFrame rows to write: {row_count:,}"
        )
        logger.debug(
            f"write_old_entity_to_postgres: DB rows before load: {db_count_before:,}"
        )

    # Step 3: JDBC write to staging with retry
    url = f"jdbc:postgresql://{conn_params['host']}:{conn_params['port']}/{conn_params['database']}"
    num_partitions = max(1, min(10, row_count // 50000))

    max_attempts = 3
    attempt = 0
    while attempt < max_attempts:
        try:
            df_typed.repartition(num_partitions).write.jdbc(
                url=url,
                table=staging_table,
                mode="append",
                properties={
                    "user": conn_params["user"],
                    "password": conn_params["password"],
                    "driver": "org.postgresql.Driver",
                    "stringtype": "unspecified",
                    "batchsize": "5000",
                    "reWriteBatchedInserts": "true",
                },
            )
            logger.info(
                f"write_old_entity_to_postgres: JDBC write successful on attempt {attempt + 1}"
            )
            break
        except Exception as e:
            attempt += 1
            logger.warning(
                f"write_old_entity_to_postgres: JDBC write failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                time.sleep(5 * attempt)
            else:
                raise

    # Step 4: Atomic swap — TRUNCATE old_entity, INSERT from staging
    attempt = 0
    while attempt < max_attempts:
        try:
            conn_params["timeout"] = 1800
            conn = pg8000.connect(**conn_params)
            cur = conn.cursor()
            cur.execute("SET statement_timeout = '1800000';")
            cur.execute("BEGIN;")
            cur.execute("TRUNCATE TABLE old_entity;")
            cur.execute(
                f"""
                INSERT INTO old_entity (
                    old_entity, status, entity, notes,
                    end_date, entry_date, start_date, dataset
                )
                SELECT
                    old_entity, status, entity, notes,
                    end_date, entry_date, start_date, dataset
                FROM {staging_table};
                """
            )
            inserted = cur.rowcount
            cur.execute(f"DROP TABLE {staging_table};")
            cur.execute("COMMIT;")
            logger.info(f"write_old_entity_to_postgres: Inserted {inserted:,} rows")
            if logger.isEnabledFor(logging.DEBUG):
                db_count_after = _count_db_rows(conn, "old_entity")
                logger.debug(
                    f"write_old_entity_to_postgres: DB rows after load: {db_count_after:,}"
                )
            break
        except Exception as e:
            try:
                cur.execute("ROLLBACK;")
            except Exception:
                pass
            attempt += 1
            logger.warning(
                f"write_old_entity_to_postgres: Atomic commit failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                time.sleep(5 * attempt)
            else:
                raise
        finally:
            try:
                cur.close()
                conn.close()
            except Exception:
                pass

    # Step 5: Safety cleanup
    try:
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {staging_table};")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"write_old_entity_to_postgres: Cleanup failed: {e}")


def write_dataset_old_entity_to_postgres(df, dataset, database_url):
    """
    Replace one dataset's rows in the old_entity table in a single transaction.

    A dataset has at most a few thousand old entities, so the rows are inserted directly
    rather than through a staging table.

    Args:
        df: Spark DataFrame with old_entity columns, all for the given dataset.
        dataset: The dataset whose rows are replaced.
        database_url: PostgreSQL connection URL (postgresql://user:pass@host:port/dbname)
    """
    rows = [
        tuple(row)
        for row in df.select(
            "old_entity",
            "status",
            "entity",
            "notes",
            "end_date",
            "entry_date",
            "start_date",
            "dataset",
        ).collect()
    ]
    logger.info(
        f"write_dataset_old_entity_to_postgres: Writing {len(rows):,} rows for {dataset}"
    )

    conn = pg8000.connect(**parse_database_url(database_url))
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM old_entity WHERE dataset = %s;", (dataset,))
        deleted = cur.rowcount
        if rows:
            cur.executemany(
                """
                INSERT INTO old_entity (
                    old_entity, status, entity, notes,
                    end_date, entry_date, start_date, dataset
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
                """,
                rows,
            )
        conn.commit()
        cur.close()
        logger.info(
            f"write_dataset_old_entity_to_postgres: Replaced {deleted:,} rows with {len(rows):,} for {dataset}"
        )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def write_task_to_postgres(df, database_url):
    """
    Write the task DataFrame to PostgreSQL using a staging table and full table swap.

    The entire task table is replaced atomically: TRUNCATE + INSERT from staging,
    so there is never a partial state.

    Args:
        df: Spark DataFrame with task columns.
        database_url: PostgreSQL connection URL (postgresql://user:pass@host:port/dbname)
    """
    conn_params = parse_database_url(database_url)

    df = df.withColumn("entry_date", col("entry_date").cast(DateType()))
    row_count = df.count()
    logger.info(f"write_task_to_postgres: Writing {row_count:,} rows")

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    hash_suffix = hashlib.md5(timestamp.encode()).hexdigest()[:8]
    staging_table = f"task_staging_{hash_suffix}_{timestamp}"

    # Step 1: Create staging table
    try:
        conn_params["timeout"] = 1800
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(
            f"""
            CREATE TABLE {staging_table} (
                dataset TEXT,
                organisation TEXT,
                endpoint TEXT,
                resource TEXT,
                details TEXT,
                severity TEXT,
                responsibility TEXT,
                task_source TEXT,
                entry_date DATE,
                reference TEXT,
                quality_dimension TEXT
            );
            """
        )
        conn.commit()
        cur.close()
        conn.close()
        logger.info(f"write_task_to_postgres: Created staging table {staging_table}")
    except Exception as e:
        logger.error(f"write_task_to_postgres: Failed to create staging table: {e}")
        raise

    # Step 2: JDBC write to staging with retry
    url = f"jdbc:postgresql://{conn_params['host']}:{conn_params['port']}/{conn_params['database']}"
    num_partitions = max(1, min(10, row_count // 50000))

    max_attempts = 3
    attempt = 0
    while attempt < max_attempts:
        try:
            df.repartition(num_partitions).write.jdbc(
                url=url,
                table=staging_table,
                mode="append",
                properties={
                    "user": conn_params["user"],
                    "password": conn_params["password"],
                    "driver": "org.postgresql.Driver",
                    "stringtype": "unspecified",
                    "batchsize": "5000",
                    "reWriteBatchedInserts": "true",
                },
            )
            logger.info(
                f"write_task_to_postgres: JDBC write successful on attempt {attempt + 1}"
            )
            break
        except Exception as e:
            attempt += 1
            logger.warning(
                f"write_task_to_postgres: JDBC write failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                time.sleep(5 * attempt)
            else:
                raise

    # Step 3: Atomic swap — TRUNCATE task, INSERT from staging
    attempt = 0
    while attempt < max_attempts:
        try:
            conn_params["timeout"] = 1800
            conn = pg8000.connect(**conn_params)
            cur = conn.cursor()
            cur.execute("SET statement_timeout = '1800000';")
            cur.execute("BEGIN;")
            cur.execute("TRUNCATE TABLE task;")
            cur.execute(
                f"""
                INSERT INTO task (
                    dataset, organisation, endpoint, resource, details,
                    severity, responsibility, task_source, entry_date, reference,
                    quality_dimension
                )
                SELECT
                    dataset, organisation, endpoint, resource, details::jsonb,
                    severity, responsibility, task_source, entry_date, reference,
                    quality_dimension
                FROM {staging_table};
                """
            )
            inserted = cur.rowcount
            cur.execute(f"DROP TABLE {staging_table};")
            cur.execute("COMMIT;")
            logger.info(f"write_task_to_postgres: Inserted {inserted:,} rows")
            if logger.isEnabledFor(logging.DEBUG):
                db_count_after = _count_db_rows(conn, "task")
                logger.debug(
                    f"write_task_to_postgres: DB rows after load: {db_count_after:,}"
                )
            break
        except Exception as e:
            try:
                cur.execute("ROLLBACK;")
            except Exception:
                pass
            attempt += 1
            logger.warning(
                f"write_task_to_postgres: Atomic commit failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                time.sleep(5 * attempt)
            else:
                raise
        finally:
            try:
                cur.close()
                conn.close()
            except Exception:
                pass

    # Step 4: Safety cleanup
    try:
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {staging_table};")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"write_task_to_postgres: Cleanup failed: {e}")


def write_table_to_postgres(df, table_name, column_types, database_url):
    """Write a DataFrame to a Postgres table via a staging table + atomic swap.

    Generic form of write_task_to_postgres: the whole table is replaced
    atomically (TRUNCATE + INSERT from staging), so there is never a partial
    state. The staging DDL and the INSERT column list are built from
    column_types, so one function serves several tables. The target table must
    already exist (created by an Alembic migration); this only fills it.

    Args:
        df: Spark DataFrame whose columns cover every name in column_types.
        table_name: Target table to replace.
        column_types: ordered list of (column_name, postgres_type) tuples,
            matching the target table's columns.
        database_url: postgresql://user:pass@host:port/dbname
    """
    conn_params = parse_database_url(database_url)
    columns = [name for name, _ in column_types]

    # JDBC append is positional, so align the DataFrame to the staging DDL order
    df = df.select(*columns)
    row_count = df.count()
    logger.info(f"write_table_to_postgres: Writing {row_count:,} rows to {table_name}")

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    hash_suffix = hashlib.md5(f"{table_name}_{timestamp}".encode()).hexdigest()[:8]
    staging_table = f"{table_name}_staging_{hash_suffix}_{timestamp}"

    # Step 1: create staging table with the same columns/types as the target
    ddl_cols = ", ".join(f"{name} {sql_type}" for name, sql_type in column_types)
    try:
        conn_params["timeout"] = 1800
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(f"CREATE TABLE {staging_table} ({ddl_cols});")
        conn.commit()
        cur.close()
        conn.close()
        logger.info(f"write_table_to_postgres: Created staging table {staging_table}")
    except Exception as e:
        logger.error(f"write_table_to_postgres: Failed to create staging table: {e}")
        raise

    # Step 2: JDBC write to staging, with retry
    url = f"jdbc:postgresql://{conn_params['host']}:{conn_params['port']}/{conn_params['database']}"
    num_partitions = max(1, min(10, row_count // 50000))
    max_attempts = 3
    attempt = 0
    while attempt < max_attempts:
        try:
            df.repartition(num_partitions).write.jdbc(
                url=url,
                table=staging_table,
                mode="append",
                properties={
                    "user": conn_params["user"],
                    "password": conn_params["password"],
                    "driver": "org.postgresql.Driver",
                    "stringtype": "unspecified",
                    "batchsize": "5000",
                    "reWriteBatchedInserts": "true",
                },
            )
            logger.info(
                f"write_table_to_postgres: JDBC write successful on attempt {attempt + 1}"
            )
            break
        except Exception as e:
            attempt += 1
            logger.warning(
                f"write_table_to_postgres: JDBC write failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                time.sleep(5 * attempt)
            else:
                raise

    # Step 3: atomic swap — TRUNCATE target, INSERT from staging
    col_list = ", ".join(columns)
    attempt = 0
    while attempt < max_attempts:
        try:
            conn_params["timeout"] = 1800
            conn = pg8000.connect(**conn_params)
            cur = conn.cursor()
            cur.execute("SET statement_timeout = '1800000';")
            cur.execute("BEGIN;")
            cur.execute(f"TRUNCATE TABLE {table_name};")
            cur.execute(
                f"INSERT INTO {table_name} ({col_list}) "
                f"SELECT {col_list} FROM {staging_table};"
            )
            inserted = cur.rowcount
            cur.execute(f"DROP TABLE {staging_table};")
            cur.execute("COMMIT;")
            logger.info(
                f"write_table_to_postgres: Inserted {inserted:,} rows into {table_name}"
            )
            break
        except Exception as e:
            try:
                cur.execute("ROLLBACK;")
            except Exception:
                pass
            attempt += 1
            logger.warning(
                f"write_table_to_postgres: Atomic commit failed (attempt {attempt}): {e}"
            )
            if attempt < max_attempts:
                time.sleep(5 * attempt)
            else:
                raise
        finally:
            try:
                cur.close()
                conn.close()
            except Exception:
                pass

    # Step 4: safety cleanup
    try:
        conn = pg8000.connect(**conn_params)
        cur = conn.cursor()
        cur.execute(f"DROP TABLE IF EXISTS {staging_table};")
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"write_table_to_postgres: Cleanup failed: {e}")
