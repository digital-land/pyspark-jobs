"""Version of the code that assembles a dataset.

Recorded in the assembled_dataset table, so a later run can tell whether the
assembly code has changed since a dataset was last assembled.
"""

import hashlib
import importlib.metadata
import importlib.resources
import platform
import re

# Installed distributions that cannot change assembled output: S3 transfer,
# install tooling and test mocks. The jobs package is covered by its source hash.
EXCLUDED_DISTRIBUTIONS = frozenset(
    {
        "awscli",
        "boto3",
        "botocore",
        "moto",
        "pip",
        "pyspark-jobs",
        "s3transfer",
        "setuptools",
        "wheel",
    }
)


def assemble_version(spark_version):
    """Hash of everything that runs the assembly: the jobs package source,
    Python, Spark and the installed distributions."""
    hash = hashlib.sha1()
    for part in [
        package_source_hash(importlib.resources.files("jobs")),
        f"python=={platform.python_version()}",
        f"spark=={spark_version}",
        *distribution_versions(),
    ]:
        hash.update(part.encode() + b"\n")
    return hash.digest().hex()


def package_source_hash(package_root):
    """Hash every file in the package apart from compiled bytecode.

    package_root is a Traversable rather than a Path because on EMR the jobs
    package is imported from the wheel passed with --py-files, a zip file.
    """
    hash = hashlib.sha1()
    for name, file in sorted(_package_files(package_root, "")):
        hash.update(name.encode() + b"\n")
        hash.update(file.read_bytes())
    return hash.digest().hex()


def _package_files(directory, prefix):
    for child in directory.iterdir():
        name = f"{prefix}{child.name}"
        if child.is_dir():
            if child.name != "__pycache__":
                yield from _package_files(child, f"{name}/")
        elif not child.name.endswith(".pyc"):
            yield name, child


def distribution_versions():
    """Sorted name==version of each installed distribution, apart from
    EXCLUDED_DISTRIBUTIONS."""
    versions = set()
    for distribution in importlib.metadata.distributions():
        name = re.sub(r"[-_.]+", "-", distribution.metadata["Name"] or "").lower()
        if name and name not in EXCLUDED_DISTRIBUTIONS:
            versions.add(f"{name}=={distribution.version}")
    return sorted(versions)
