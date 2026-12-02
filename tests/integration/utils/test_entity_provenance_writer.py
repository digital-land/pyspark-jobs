"""Integration tests for write_entity_provenance_local."""

import json

from jobs.utils.entity_provenance_writer import write_entity_provenance_local


def test_writes_one_file_per_entity(spark, tmp_path):
    """Each document lands at entity-provenance/{entity}.json with its JSON unchanged."""
    df = spark.createDataFrame(
        [(1, '{"entity": 1}'), (22, '{"entity": 22}')],
        "entity bigint, document string",
    )

    written = write_entity_provenance_local(df, tmp_path)

    folder = tmp_path / "entity-provenance"
    assert written == 2
    assert sorted(p.name for p in folder.iterdir()) == ["1.json", "22.json"]
    assert json.loads((folder / "22.json").read_text()) == {"entity": 22}
