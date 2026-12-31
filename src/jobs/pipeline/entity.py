"""EntityPipeline: entity, fact, and fact_resource data."""

import hashlib
import json
import logging
from datetime import date, datetime, timezone
from pathlib import PurePosixPath

import boto3
from cloudpathlib import AnyPath, S3Path
from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql.functions import array_contains, col, lit, split

from jobs.config.metadata import load_metadata
from jobs.config.schema import get_schema
from jobs.pipeline.base import BasePipeline
from jobs.read import (
    read_dataset_resource_logs,
    read_old_resources,
    read_resources,
)
from jobs.transform.assemble_report_transformer import (
    find_affected_entities,
    find_changed_entities,
    group_resources,
    transform_assemble_report,
)
from jobs.transform.entity_provenance_transformer import transform_entity_provenance
from jobs.transform.entity_transformer import transform_entity
from jobs.transform.fact_resource_transformer import transform_fact_resource
from jobs.transform.fact_transformer import transform_fact
from jobs.transform.filter import filter_dataset_resources, filter_old_resources
from jobs.utils.assemble_version import assemble_version
from jobs.utils.dataset_config import dataset_setting, read_dataset_config
from jobs.utils.df_utils import count_df, normalise_column_names, show_df
from jobs.utils.entity_provenance_writer import (
    write_entity_provenance_local,
    write_entity_provenance_s3,
)
from jobs.utils.flatten_csv import flatten_json_column
from jobs.utils.postgres_writer_utils import (
    SUBDIVIDED_DATASETS,
    write_dataframe_to_postgres_jdbc,
    write_entity_subdivided_to_postgres,
)
from jobs.utils.s3_writer_utils import (
    as_download_values,
    cleanup_temp_path,
    copy_s3_object,
    download_object_args,
    ensure_schema_fields,
    resolve_geometry,
    s3_rename_and_move,
    write_delta,
    write_geojson_entities_s3,
    write_json_entities_s3,
)

logger = logging.getLogger(__name__)


# Used until config's dataset-config.csv has a facts column.
# title-boundary has 22.8M entities; documents for it are a separate decision
ENTITY_PROVENANCE_EXCLUDED_DATASETS = ("title-boundary",)


# Delta tables the assemble report compares before and after a run
REPORT_TABLES = ["assembled_resource", "assembled_dataset", "fact_resource", "entity"]


class EntityPipeline(BasePipeline):
    """
    Pipeline for entity, fact, and fact_resource data.

    Takes transformed data and produces fact, fact_resource, and entity data.

    Inputs:
    - Transformed data from bronze layer
    - Organisation dataset (read from gold layer)

    Outputs:
    - fact_resource data to parquet datasets
    - fact data to parquet datasets
    - entity data to parquet datasets
    - entity data to Postgres
    - individual dataset data to S3 (CSV, JSON, GeoJSON consumer formats)
    - one provenance document per entity to S3 (entity-provenance/{entity}.json)
    - the resources and versions the dataset was assembled from, to the
      assembled_resource and assembled_dataset parquet datasets
    - what an incremental run would have found to do, to the
      _incremental/assemble_report parquet dataset
    """

    def _dataset_setting(self, column, fallback):
        """This dataset's value of column in config's dataset-config.csv.

        Read once per pipeline. fallback is used until config has the column.
        """
        if not hasattr(self, "_dataset_config"):
            self._dataset_config = read_dataset_config(self.config.collection_data_path)
        return dataset_setting(
            self._dataset_config, self.config.dataset, column, fallback
        )

    def _publishes_entity_provenance(self):
        """False where config's facts is "false"; blank means published."""
        dataset = self.config.dataset
        fallback = "false" if dataset in ENTITY_PROVENANCE_EXCLUDED_DATASETS else ""
        return self._dataset_setting("facts", fallback) != "false"

    def _subdivides_geometry(self):
        """True where config's subdivide-geometry is "true"; blank means not."""
        dataset = self.config.dataset
        fallback = "true" if dataset in SUBDIVIDED_DATASETS else ""
        return self._dataset_setting("subdivide-geometry", fallback) == "true"

    def execute(self, collection):
        spark = self.config.spark
        dataset = self.config.dataset
        env = self.config.env
        collection_data_path = self.config.collection_data_path
        parquet_path = self.config.parquet_datasets_path

        # -- Extract ----------------------------------------------------------
        base = AnyPath(collection_data_path)
        organisation_path = str(
            base / "organisation-collection" / "dataset" / "organisation.csv"
        )
        transformed_path = (
            str(base / f"{collection}-collection" / "transformed" / dataset)
            + "/*.parquet"
        )
        resource_path = str(
            base / f"{collection}-collection" / "collection" / "resource.csv"
        )

        logger.info(
            f"EntityPipeline: Reading organisation data from {organisation_path}"
        )
        organisation_df = spark.read.option("header", "true").csv(organisation_path)
        organisation_df.cache()

        logger.info(f"EntityPipeline: Reading transformed data from {transformed_path}")
        transformed_df = spark.read.parquet(transformed_path)
        # Before cache(), after which inputFiles() is empty
        transformed_files = transformed_df.inputFiles()
        transformed_df.cache()

        logger.info(f"EntityPipeline: Reading resource data from {resource_path}")
        resource_df = read_resources(spark, resource_path)
        resource_df.cache()

        transformed_df.printSchema()
        show_df(transformed_df, 5, env)

        if transformed_df.rdd.isEmpty():
            raise ValueError("EntityPipeline: Transformed DataFrame is empty")

        # -- Filter old resources ---------------------------------------------
        old_resource_path = (
            base / "config" / "collection" / f"{collection}" / "old-resource.csv"
        )
        old_resources_df = None
        try:
            if old_resource_path.exists():
                old_resources_df = read_old_resources(spark, str(old_resource_path))
                transformed_df = filter_old_resources(transformed_df, old_resources_df)
            else:
                logger.info(
                    f"EntityPipeline: No old-resource.csv found at {old_resource_path}, skipping filter"
                )
        except Exception as e:
            logger.warning(
                f"EntityPipeline: Could not read old-resource.csv, skipping filter: {e}"
            )

        # Validate schema against schemas.json
        json_data = load_metadata("schemas.json")
        fields = json_data.get("transformed", [])
        logger.info(f"EntityPipeline: Transformed fields from schema: {fields}")

        transformed_df = normalise_column_names(transformed_df)
        logger.info(f"EntityPipeline: Columns after renaming: {transformed_df.columns}")

        if set(fields) == set(transformed_df.columns):
            logger.info("EntityPipeline: All expected fields present")
        else:
            logger.warning("EntityPipeline: Some fields missing from transformed data")

        # -- Filter rows with no resource --------------------------------------
        has_resource = col("resource").isNotNull() & (col("resource") != "")
        dropped_count = transformed_df.filter(~has_resource).count()
        if dropped_count:
            logger.warning(
                f"EntityPipeline: Dropping {dropped_count} row(s) with no resource"
            )
        transformed_df = transformed_df.filter(has_resource)

        # -- Filter resources not listed for this dataset ---------------------
        transformed_df = filter_dataset_resources(
            transformed_df, resource_df, dataset, old_resources_df
        )

        # -- Transform --------------------------------------------------------
        fact_resource_df = transform_fact_resource(transformed_df, dataset)
        logger.info("EntityPipeline: fact_resource transform completed")
        show_df(fact_resource_df, 5, env)
        count = count_df(fact_resource_df, env)
        if count is not None:
            logger.info(f"EntityPipeline: fact_resource contains {count} records")

        fact_df = transform_fact(transformed_df, dataset)
        logger.info("EntityPipeline: fact transform completed")
        show_df(fact_df, 5, env)
        fact_count = count_df(fact_df, env)
        if fact_count is not None:
            logger.info(f"EntityPipeline: fact contains {fact_count} records")

        entity_df = transform_entity(
            fact_resource_df, fact_df, dataset, organisation_df, resource_df, env
        )
        logger.info("EntityPipeline: entity transform completed")

        # Built once and reused by every write below; recomputing it per write filled
        # title-boundary's executor disks. DISK_ONLY to keep executor memory free.
        entity_df = entity_df.persist(StorageLevel.DISK_ONLY)

        # -- Load: parquet ----------------------------------------------------
        # Before the first write, so the report can read what this run replaces
        previous_versions = self._read_table_versions()
        parquet_base = AnyPath(parquet_path)
        for table_name, df in [
            ("fact_resource", fact_resource_df),
            ("fact", fact_df),
            ("entity", entity_df),
        ]:
            output_path = str(parquet_base / table_name)
            write_delta(df, output_path, dataset, partition_by=["dataset"])
            logger.info(f"EntityPipeline: Wrote {table_name} Delta table")

        # -- Load: consumer formats (CSV/JSON/GeoJSON) ------------------------
        self._write_consumer_formats(entity_df)

        # -- Load: Postgres ---------------------------------------------------
        self._write_postgres(entity_df)
        typology = entity_df.select("typology").first()
        entity_df.unpersist()

        # -- Load: entity provenance documents --------------------------------
        # After the Delta, consumer-format and Postgres writes, so a failure here
        # still leaves the dataset published. A failure fails the job, so the
        # pipelines job.py runs after this one (old_entity, issue,
        # dataset_resource, column_field) do not run for the dataset.
        self._write_entity_provenance(
            collection, fact_df, fact_resource_df, resource_df
        )

        # -- Load: what was assembled -----------------------------------------
        # After everything above, so a dataset is only recorded as assembled once
        # it has been published.
        self._write_assembled(
            collection,
            resource_df,
            old_resources_df,
            organisation_df,
            typology["typology"] if typology else None,
            transformed_files,
        )
        self._write_assemble_report(previous_versions, old_resources_df)

    def _write_assembled(
        self,
        collection,
        resource_df,
        old_resources_df,
        organisation_df,
        typology,
        transformed_files,
    ):
        """Record what this run assembled the dataset from.

        assembled_resource has a row for each resource listed for the dataset in
        resource.csv, apart from gone (410) resources and ones with no transformed
        file, with the output hash and transform version from its dataset-resource
        log. assembled_dataset has one row for the dataset: the assemble version,
        the typology and a hash of the organisation to entity mapping.
        """
        spark = self.config.spark
        dataset = self.config.dataset
        parquet_base = AnyPath(self.config.parquet_datasets_path)
        assembled_at = datetime.now(timezone.utc)

        resources = resource_df.filter(
            array_contains(split(col("datasets"), ";"), dataset)
        ).select("resource", "start_date", "end_date")
        if old_resources_df is not None:
            resources = filter_old_resources(resources, old_resources_df)
        # By file name, as a 301 resource's file holds its replacement's hash
        transformed = spark.createDataFrame(
            [(PurePosixPath(file).stem,) for file in transformed_files],
            schema="resource string",
        )
        resources = resources.join(transformed, on="resource", how="left_semi")

        log_path = (
            AnyPath(self.config.collection_data_path)
            / f"{collection}-collection"
            / "var"
            / "dataset-resource"
            / dataset
        )
        logs = read_dataset_resource_logs(
            spark, str(log_path) + "/*.csv", ["output-hash", "transform-version"]
        ).select("resource", "output_hash", "transform_version")

        assembled_resource_df = (
            resources.join(logs, on="resource", how="left")
            .withColumn("dataset", lit(dataset))
            .withColumn("assembled_at", lit(assembled_at))
        )
        organisation_entities = sorted(
            f"{row['organisation']},{row['entity']}\n"
            for row in organisation_df.select("organisation", "entity").collect()
        )
        organisation_hash = hashlib.sha1(
            "".join(organisation_entities).encode()
        ).hexdigest()

        assembled_dataset_df = spark.createDataFrame(
            [
                (
                    dataset,
                    assemble_version(spark.version),
                    typology,
                    organisation_hash,
                    assembled_at,
                )
            ],
            schema="dataset string, assemble_version string, typology string, "
            "organisation_hash string, assembled_at timestamp",
        )
        write_delta(
            assembled_resource_df,
            str(parquet_base / "assembled_resource"),
            dataset,
            partition_by=["dataset"],
            schema=get_schema("assembled_resource"),
        )
        logger.info("EntityPipeline: Wrote assembled_resource Delta table")

        write_delta(
            assembled_dataset_df,
            str(parquet_base / "assembled_dataset"),
            dataset,
            partition_by=["dataset"],
            schema=get_schema("assembled_dataset"),
        )
        logger.info("EntityPipeline: Wrote assembled_dataset Delta table")

    def _read_table_versions(self):
        """The current version of each Delta table the assemble report compares, None
        for a table that does not exist. None if they could not be read."""
        spark = self.config.spark
        parquet_base = AnyPath(self.config.parquet_datasets_path)
        try:
            versions = {}
            for name in REPORT_TABLES:
                path = str(parquet_base / name)
                versions[name] = (
                    DeltaTable.forPath(spark, path).history(1).first()["version"]
                    if DeltaTable.isDeltaTable(spark, path)
                    else None
                )
            return versions
        except Exception:
            logger.exception("EntityPipeline: Could not read Delta table versions")
            return None

    def _write_assemble_report(self, previous_versions, old_resources_df):
        """Add a row to _incremental/assemble_report comparing this run with the
        dataset's last one, and log an error if an entity changed that the changes
        to its resources do not account for.

        Nothing reads the report to build a dataset, so a failure is logged and
        does not fail the job.
        """
        if previous_versions is None:
            return

        spark = self.config.spark
        dataset = self.config.dataset
        parquet_base = AnyPath(self.config.parquet_datasets_path)

        def read(name):
            return (
                spark.read.format("delta")
                .load(str(parquet_base / name))
                .filter(col("dataset") == dataset)
            )

        def read_previous(name):
            version = previous_versions[name]
            if version is None:
                return read(name).limit(0)
            return (
                spark.read.format("delta")
                .option("versionAsOf", version)
                .load(str(parquet_base / name))
                .filter(col("dataset") == dataset)
            )

        try:
            groups_df = group_resources(
                read("assembled_resource"), read_previous("assembled_resource")
            ).cache()
            affected_df = find_affected_entities(
                groups_df,
                read("fact_resource"),
                read_previous("fact_resource"),
                old_resources_df,
            ).cache()
            changed_df = find_changed_entities(
                read("entity"), read_previous("entity")
            ).cache()
            missed_df = changed_df.join(affected_df, on="entity", how="left_anti")

            report_df = transform_assemble_report(
                read("assembled_dataset"),
                read_previous("assembled_dataset"),
                groups_df,
                entities=read("entity").count(),
                affected_entities=affected_df.count(),
                changed_entities=changed_df.count(),
                missed_entities=missed_df.count(),
            )
            name = "_incremental/assemble_report"
            report_df = get_schema(name).enforce(report_df)
            report_df.coalesce(1).write.format("delta").mode("append").option(
                "mergeSchema", "true"
            ).save(str(parquet_base / name))
            logger.info(f"EntityPipeline: Added {dataset} to {name}")

            report = report_df.first()
            if report["missed_entities"] and report["full_rebuild_reason"] is None:
                examples = [row["entity"] for row in missed_df.limit(10).collect()]
                logger.error(
                    f"EntityPipeline: {report['missed_entities']} {dataset} entities "
                    f"changed that an incremental run would have missed, "
                    f"such as {examples}"
                )

            for df in [groups_df, affected_df, changed_df]:
                df.unpersist()
        except Exception:
            logger.exception(
                f"EntityPipeline: Could not add {dataset} to the assemble report"
            )

    def _write_entity_provenance(
        self, collection, fact_df, fact_resource_df, resource_df
    ):
        """Publish one provenance document per entity to entity-provenance/{entity}.json.

        Not for datasets whose facts is "false" in config's dataset-config.csv.
        """
        dataset = self.config.dataset
        env = self.config.env

        if not self._publishes_entity_provenance():
            logger.info(
                f"EntityPipeline: entity provenance is not published for {dataset}, skipping"
            )
            return

        spark = self.config.spark
        base = AnyPath(self.config.collection_data_path)
        collection_dir = base / f"{collection}-collection" / "collection"

        def read_collection_csv(name):
            path = str(collection_dir / name)
            logger.info(f"EntityPipeline: Reading {name} from {path}")
            return normalise_column_names(spark.read.option("header", "true").csv(path))

        documents_df = transform_entity_provenance(
            fact_df,
            fact_resource_df,
            resource_df,
            read_collection_csv("endpoint.csv"),
            read_collection_csv("source.csv"),
            dataset,
        )

        if isinstance(base, S3Path):
            written = write_entity_provenance_s3(documents_df, f"{env}-collection-data")
        else:
            written = write_entity_provenance_local(documents_df, str(base))
        logger.info(
            f"EntityPipeline: Wrote {written} entity provenance documents for {dataset}"
        )

    def _write_consumer_formats(self, entity_df):
        """Write CSV, parquet, JSON, GeoJSON consumer formats for entity data."""
        dataset = self.config.dataset
        env = self.config.env
        collection_data_path = self.config.collection_data_path

        base = AnyPath(collection_data_path)
        _is_s3 = isinstance(base, S3Path)
        temp_output_path = str(base / "dataset" / "temp" / dataset)

        # processed_timestamp is pipeline bookkeeping, not part of the dataset
        temp_df = flatten_json_column(entity_df.drop("processed_timestamp"))

        # For CSVs and JSONs in the consumer layer '-' should be used
        for column in temp_df.columns:
            if "_" in column:
                temp_df = temp_df.withColumnRenamed(column, column.replace("_", "-"))

        # Align fields with spec
        temp_df = ensure_schema_fields(temp_df, dataset, base / "specification")

        # Every file lists entities in entity order, with values as text
        temp_df = as_download_values(temp_df)
        entity_order = col("entity").cast("long")
        sorted_df = temp_df.orderBy(entity_order)

        if _is_s3:
            cleanup_temp_path(env, dataset)

        sorted_df.coalesce(1).write.mode("overwrite").options(
            header="true",
            escape='"',
            emptyValue="",
            ignoreLeadingWhiteSpace="false",
            ignoreTrailingWhiteSpace="false",
        ).csv(temp_output_path)

        self._write_single_parquet(
            sorted_df.withColumn("entity", entity_order), base / "dataset", dataset
        )

        # GeoJSON holds only geography entities with a geometry or point to draw
        geojson_df = temp_df.filter(
            (col("typology") == "geography")
            & ((col("geometry") != "") | (col("point") != ""))
        )
        has_features = not geojson_df.isEmpty()

        if _is_s3:
            s3_rename_and_move(dataset, "csv", f"{env}-collection-data")
            s3_client = boto3.client("s3")
            self._write_json_s3(s3_client, temp_df, dataset, env, entity_order)
            if has_features:
                self._write_geojson_s3(
                    s3_client, geojson_df, dataset, env, entity_order
                )
        else:
            self._write_json_local(temp_df.orderBy(entity_order), dataset, base)
            if has_features:
                self._write_geojson_local(
                    geojson_df.orderBy(entity_order), dataset, base
                )

    def _write_single_parquet(self, df, output_path, name):
        """Write df as a single parquet file at output_path/name.parquet.

        Spark writes a directory of part-files, so we coalesce(1) into a temp
        dir, then move the one part-file to the target name. Uses AnyPath
        throughout so it works uniformly for local and S3 output_paths; on S3
        the move is a server-side copy, so the file never passes through the
        driver.
        """
        tmp_dir = AnyPath(output_path) / f"_tmp_{name}_parquet"
        df.coalesce(1).write.mode("overwrite").parquet(str(tmp_dir))
        part = next(p for p in tmp_dir.glob("part-*.parquet"))
        target = AnyPath(output_path) / f"{name}.parquet"
        if isinstance(target, S3Path):
            copy_s3_object(
                boto3.client("s3"),
                target.bucket,
                part.key,
                target.key,
                download_object_args("parquet"),
            )
        else:
            target.write_bytes(part.read_bytes())
        for p in tmp_dir.glob("*"):
            p.unlink()
        tmp_dir.rmdir()
        logger.info(f"EntityPipeline: Wrote {target}")

    def _write_json_s3(self, s3_client, temp_df, dataset, env, order_by=None):
        """Write entity JSON to S3.

        Delegates to write_json_entities_s3, which uploads each partition's
        rows directly from the executor that holds them rather than routing
        every row through the driver -- see that function's docstring for
        why this avoids both the EntityTooLarge failure (a single put_object
        holding the whole document exceeds S3's 5GB limit once the dataset
        is big enough) and the driver bottleneck of a sequential row loop.
        """
        target_key = f"dataset/{dataset}.json"
        write_json_entities_s3(
            temp_df,
            s3_client,
            f"{env}-collection-data",
            target_key,
            order_by=order_by,
        )

    def _write_geojson_s3(self, s3_client, temp_df, dataset, env, order_by=None):
        """Write entity GeoJSON to S3.

        Delegates to write_geojson_entities_s3, which uploads each
        partition's rows directly from the executor that holds them --
        including the WKT-to-GeoJSON geometry conversion, previously the
        most expensive per-row work in this pipeline -- instead of a
        sequential toLocalIterator() loop on the driver. See that
        function's docstring and write_json_entities_s3's for why.
        """
        target_key = f"dataset/{dataset}.geojson"
        write_geojson_entities_s3(
            temp_df,
            s3_client,
            f"{env}-collection-data",
            target_key,
            dataset,
            order_by=order_by,
        )

    def _write_json_local(self, temp_df, dataset, base):
        """Write entity JSON to local filesystem."""
        json_buffer = '{"entities":['
        first = True
        for row in temp_df.toLocalIterator():
            if not first:
                json_buffer += ","
            first = False
            row_dict = {k: v for k, v in row.asDict().items() if v is not None}
            for key, value in row_dict.items():
                if isinstance(value, (date, datetime)):
                    row_dict[key] = value.isoformat() if value else ""
            json_buffer += json.dumps(row_dict)
        json_buffer += "]}"

        output_file = base / "dataset" / f"{dataset}.json"
        output_file.parent.mkdir(parents=True, exist_ok=True)
        with open(str(output_file), "w") as f:
            f.write(json_buffer)
        logger.info(f"EntityPipeline: JSON file written to {output_file}")

    def _write_geojson_local(self, temp_df, dataset, base):
        """Write entity GeoJSON to local filesystem."""
        header = '{"type":"FeatureCollection","name":"' + dataset + '","features":['
        buffer = header
        first_row = True
        for row in temp_df.toLocalIterator():
            row_dict = {k: v for k, v in row.asDict().items() if v is not None}
            geometry_wkt = row_dict.pop("geometry", None)
            point_wkt = row_dict.pop("point", None)

            for key, value in row_dict.items():
                if isinstance(value, (date, datetime)):
                    row_dict[key] = value.isoformat() if value else ""

            geojson_geom = resolve_geometry(geometry_wkt, point_wkt)
            feature = {
                "type": "Feature",
                "properties": row_dict,
                "geometry": geojson_geom,
            }

            if not first_row:
                buffer += ","
            first_row = False
            buffer += json.dumps(feature)

        buffer += "]}"

        output_file = base / "dataset" / f"{dataset}.geojson"
        output_file.parent.mkdir(parents=True, exist_ok=True)
        with open(str(output_file), "w") as f:
            f.write(buffer)
        logger.info(f"EntityPipeline: GeoJSON file written to {output_file}")

    def _write_postgres(self, entity_df):
        """Write entity data to Postgres via JDBC."""
        dataset = self.config.dataset
        env = self.config.env

        if entity_df is not None and not entity_df.rdd.isEmpty():
            show_df(entity_df, 5, env)
            entity_pg_df = entity_df.drop("processed_timestamp")
            logger.info("EntityPipeline: Writing entity data to Postgres")
            show_df(entity_pg_df, 5, env)
            write_dataframe_to_postgres_jdbc(
                entity_pg_df, "entity", dataset, self.config.database_url
            )

            if self._subdivides_geometry():
                logger.info(
                    f"EntityPipeline: {dataset} requires subdivided geometries, writing to entity_subdivided"
                )
                write_entity_subdivided_to_postgres(
                    entity_pg_df, dataset, self.config.database_url
                )
        else:
            logger.info("EntityPipeline: entity_df is empty, skipping Postgres write")
