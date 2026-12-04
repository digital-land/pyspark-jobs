"""Integration tests for the entity provenance writers."""

import json
import subprocess
import sys

import pyspark.cloudpickle as cloudpickle
from pyspark.rdd import RDD

from jobs.utils.entity_provenance_writer import (
    write_entity_provenance_local,
    write_entity_provenance_s3,
)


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


# -- S3 writer -----------------------------------------------------------------
#
# The upload runs inside Spark executor workers, where a mocked boto3 cannot be
# observed, and on EMR those workers cannot import `jobs`. So these tests capture
# the real upload function write_entity_provenance_s3 hands to Spark, pickle it as
# Spark would, and run it in a subprocess where `jobs` cannot be imported and
# boto3 is a fake that prints each put_object call.


def _capture_upload_function(monkeypatch, spark, **kwargs):
    """Return the function write_entity_provenance_s3 passes to mapPartitions,
    without running the Spark job (so nothing reaches S3)."""
    captured = {}

    class _NotRun:
        def collect(self):
            return [0]

    def spying(self, f, preservesPartitioning=False):
        captured["fn"] = f
        return _NotRun()

    monkeypatch.setattr(RDD, "mapPartitions", spying)
    df = spark.createDataFrame([(1, "{}")], "entity bigint, document string")
    write_entity_provenance_s3(df, "test-bucket", **kwargs)
    return captured["fn"]


def _run_upload(fn, rows, fail_entity=None):
    """Run the upload function over `rows` in a subprocess without `jobs`.

    Returns (uploads, yielded, error): the put_object calls made, the counts the
    function yielded, and the error it raised, if any.
    """
    script = f"""
import builtins, json, sys
_real_import = builtins.__import__
def _blocking_import(name, *a, **kw):
    if name == "jobs" or name.startswith("jobs."):
        raise ModuleNotFoundError(f"No module named '{{name}}'")
    return _real_import(name, *a, **kw)
builtins.__import__ = _blocking_import

class _Config:
    def __init__(self, **kwargs):
        pass

class _Client:
    def __init__(self, service, config=None):
        pass
    def put_object(self, **kwargs):
        if kwargs["Key"] == "entity-provenance/{fail_entity}.json":
            raise RuntimeError("upload failed")
        kwargs["Body"] = kwargs["Body"].decode("utf-8")
        print("PUT:" + json.dumps(kwargs), flush=True)

class _Boto3:
    client = _Client

class _BotocoreConfig:
    Config = _Config

sys.modules["boto3"] = _Boto3()
sys.modules["botocore.config"] = _BotocoreConfig()

import pyspark.cloudpickle as cloudpickle
fn = cloudpickle.loads(bytes.fromhex("{cloudpickle.dumps(fn).hex()}"))
rows = json.loads({json.dumps(json.dumps(rows))})
try:
    print("YIELDED:" + json.dumps(list(fn(iter(rows)))))
except Exception as e:
    print("ERROR:" + str(e))
"""
    proc = subprocess.run(
        [sys.executable, "-c", script], cwd="/tmp", capture_output=True, text=True
    )
    assert proc.returncode == 0, proc.stderr
    lines = proc.stdout.splitlines()
    uploads = [json.loads(line[4:]) for line in lines if line.startswith("PUT:")]
    yielded = [json.loads(line[8:]) for line in lines if line.startswith("YIELDED:")]
    errors = [line[6:] for line in lines if line.startswith("ERROR:")]
    return uploads, (yielded[0] if yielded else None), (errors[0] if errors else None)


def test_s3_upload_writes_each_document_with_its_headers(monkeypatch, spark):
    """Each document is uploaded to entity-provenance/{entity}.json as cacheable JSON."""
    fn = _capture_upload_function(monkeypatch, spark)

    uploads, yielded, error = _run_upload(
        fn,
        [
            {"entity": 1, "document": '{"entity": 1}'},
            {"entity": 22, "document": '{"entity": 22}'},
        ],
    )

    assert error is None
    assert yielded == [2]
    assert sorted(uploads, key=lambda u: u["Key"]) == [
        {
            "Bucket": "test-bucket",
            "Key": "entity-provenance/1.json",
            "Body": '{"entity": 1}',
            "ContentType": "application/json",
            "CacheControl": "public, max-age=3600",
        },
        {
            "Bucket": "test-bucket",
            "Key": "entity-provenance/22.json",
            "Body": '{"entity": 22}',
            "ContentType": "application/json",
            "CacheControl": "public, max-age=3600",
        },
    ]


def test_s3_upload_writes_every_document_in_a_large_partition(monkeypatch, spark):
    """More documents than the number of uploads kept in flight are all written."""
    fn = _capture_upload_function(monkeypatch, spark, threads=2)
    rows = [{"entity": n, "document": "{}"} for n in range(50)]

    uploads, yielded, error = _run_upload(fn, rows)

    assert error is None
    assert yielded == [50]
    assert len({u["Key"] for u in uploads}) == 50


def test_s3_upload_failure_is_raised(monkeypatch, spark):
    """A failed upload raises, so the Spark task (and then the job) fails."""
    fn = _capture_upload_function(monkeypatch, spark)

    _, yielded, error = _run_upload(
        fn,
        [{"entity": 1, "document": "{}"}, {"entity": 2, "document": "{}"}],
        fail_entity=2,
    )

    assert yielded is None
    assert error == "upload failed"
