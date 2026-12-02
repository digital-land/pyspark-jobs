"""Writes entity provenance documents (config#3238).

Each document is published as {base}/entity-provenance/{entity}.json:
write_entity_provenance_s3 for the collection-data bucket, which the files CDN
serves, and write_entity_provenance_local for local runs and tests.
"""

import logging
from pathlib import Path

logger = logging.getLogger(__name__)

ENTITY_PROVENANCE_PREFIX = "entity-provenance"

# Uploads in flight per Spark partition. Each document is a separate small
# put_object, so throughput comes from running several at once.
UPLOAD_THREADS = 16

# The documents change at most once a night, so CloudFront can serve them for an
# hour before checking S3 again.
CACHE_CONTROL = "public, max-age=3600"


def write_entity_provenance_s3(documents_df, bucket, threads=UPLOAD_THREADS) -> int:
    """Upload each document to s3://{bucket}/entity-provenance/{entity}.json.

    Each executor uploads the rows it holds, so documents never pass through the
    driver. A failed upload raises, which fails the Spark task and, once Spark's
    task retries are used up, the job.

    Returns:
        The number of documents written
    """
    prefix = ENTITY_PROVENANCE_PREFIX
    cache_control = CACHE_CONTROL

    def _upload_partition(rows):
        # Nested (not module-level) on purpose, like the closures in
        # s3_writer_utils: Spark ships it to executor Python workers, which don't
        # reliably have the `jobs` package on PYTHONPATH. A nested function is
        # pickled by value, so it must only use the standard library and boto3.
        from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

        import boto3
        from botocore.config import Config

        s3 = boto3.client(
            "s3",
            config=Config(
                retries={"max_attempts": 10, "mode": "adaptive"},
                max_pool_connections=threads,
            ),
        )

        def put(entity, document):
            s3.put_object(
                Bucket=bucket,
                Key=f"{prefix}/{entity}.json",
                Body=document.encode("utf-8"),
                ContentType="application/json",
                CacheControl=cache_control,
            )

        written = 0
        with ThreadPoolExecutor(max_workers=threads) as pool:
            # keep a bounded number of uploads queued, so a large partition's
            # documents are not all held in memory at once
            in_flight = set()
            for row in rows:
                if len(in_flight) >= threads * 4:
                    done, in_flight = wait(in_flight, return_when=FIRST_COMPLETED)
                    for future in done:
                        future.result()
                        written += 1
                in_flight.add(pool.submit(put, row["entity"], row["document"]))
            for future in in_flight:
                future.result()
                written += 1
        yield written

    written = sum(
        documents_df.select("entity", "document")
        .rdd.mapPartitions(_upload_partition)
        .collect()
    )
    logger.info(
        f"write_entity_provenance_s3: wrote {written} documents to s3://{bucket}/{prefix}/"
    )
    return written


def write_entity_provenance_local(documents_df, output_dir) -> int:
    """Write each document to {output_dir}/entity-provenance/{entity}.json.

    Rows are pulled to the driver one partition at a time, so this is for local
    runs and tests, not for production-sized datasets.

    Returns:
        The number of documents written
    """
    folder = Path(output_dir) / ENTITY_PROVENANCE_PREFIX
    folder.mkdir(parents=True, exist_ok=True)

    written = 0
    for row in documents_df.select("entity", "document").toLocalIterator():
        (folder / f"{row['entity']}.json").write_text(row["document"])
        written += 1

    logger.info(f"write_entity_provenance_local: wrote {written} documents to {folder}")
    return written
