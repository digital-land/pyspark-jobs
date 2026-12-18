"""Unit tests for jobs.utils.assemble_version."""

import zipfile

from jobs.utils.assemble_version import assemble_version, package_source_hash


def _write_package(root, files):
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    return root


def test_package_source_hash_changes_with_a_source_file(tmp_path):
    before = package_source_hash(
        _write_package(tmp_path / "a", {"pkg/job.py": b"x = 1\n"})
    )
    after = package_source_hash(
        _write_package(tmp_path / "b", {"pkg/job.py": b"x = 2\n"})
    )

    assert before != after


def test_package_source_hash_ignores_compiled_bytecode(tmp_path):
    source = {"pkg/job.py": b"x = 1\n"}
    without = package_source_hash(_write_package(tmp_path / "a", source))
    with_bytecode = package_source_hash(
        _write_package(
            tmp_path / "b",
            {
                **source,
                "pkg/__pycache__/job.cpython-311.pyc": b"compiled",
                "pkg/other.pyc": b"compiled",
            },
        )
    )

    assert without == with_bytecode


def test_package_source_hash_is_the_same_from_a_zip(tmp_path):
    """On EMR the jobs package is imported from a wheel, which is a zip file."""
    files = {"pkg/job.py": b"x = 1\n", "pkg/config/schemas.json": b"{}"}
    directory = _write_package(tmp_path / "dir", files)
    with zipfile.ZipFile(tmp_path / "pkg.zip", "w") as zf:
        for name, content in files.items():
            zf.writestr(name, content)

    assert package_source_hash(zipfile.Path(tmp_path / "pkg.zip")) == (
        package_source_hash(directory)
    )


def test_assemble_version_changes_with_spark_version():
    assert assemble_version("3.5.0") != assemble_version("3.5.1")
