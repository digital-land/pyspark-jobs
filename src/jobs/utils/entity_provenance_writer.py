"""Writes entity provenance documents (config#3238).

Each document is published as {base}/entity-provenance/{entity}.json. This module
writes to a local folder, for development and tests; writing to S3 comes later.
"""

import logging
from pathlib import Path

logger = logging.getLogger(__name__)

ENTITY_PROVENANCE_PREFIX = "entity-provenance"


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
