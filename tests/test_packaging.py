"""Check the dependencies consumers receive from a normal installation."""

from importlib.metadata import metadata, requires
import inspect
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
import pytest


def test_pandas_is_optional_html_extra_only():
    dependencies = [Requirement(value) for value in requires("datacache")]
    base_pandas = [
        item for item in dependencies
        if item.name == "pandas" and item.marker is None
    ]
    assert base_pandas == []
    html_pandas = [
        item for item in dependencies
        if item.name == "pandas"
        and item.marker is not None
        and item.marker.evaluate({"extra": "html"})
    ]
    assert len(html_pandas) == 1
    dependency = html_pandas[0]
    assert "2.3.3" not in dependency.specifier
    for version in ("3.0.0", "3.1.0", "3.99.0"):
        assert version in dependency.specifier
    assert "4.0.0" not in dependency.specifier


def test_tqdm_is_an_unconditional_runtime_dependency():
    dependencies = [Requirement(value) for value in requires("datacache")]
    tqdm_dependencies = [item for item in dependencies if item.name == "tqdm"]
    assert len(tqdm_dependencies) == 1
    dependency = tqdm_dependencies[0]
    assert dependency.marker is None
    assert "4.64.0" in dependency.specifier
    assert "4.63.0" not in dependency.specifier


def test_empty_progress_extra_is_removed():
    assert "progress" not in metadata("datacache").get_all("Provides-Extra", [])


def test_python_support_metadata_has_no_future_upper_bound():
    info = metadata('datacache')
    supported = SpecifierSet(info['Requires-Python'])
    assert '3.10' not in supported
    assert 'Programming Language :: Python :: 3.10' not in info.get_all('Classifier')
    for version in ('3.11', '3.12', '3.13', '3.14'):
        assert version in supported
        assert 'Programming Language :: Python :: ' + version in info.get_all('Classifier')
    assert '4.0' in supported


def test_sdist_includes_test_package_and_helpers_for_pytest(tmp_path):
    """Regression test for #164: sdist must include tests/__init__.py for pytest collection."""
    repo_root = Path(__file__).resolve().parent.parent
    if not (repo_root / "pyproject.toml").is_file() or not (repo_root / "MANIFEST.in").is_file():
        pytest.skip("source tree metadata not present in this installation")
    pytest.importorskip("setuptools.build_meta")

    src_copy = tmp_path / "src"
    src_copy.mkdir()
    for name in ("pyproject.toml", "MANIFEST.in", "README.md", "CHANGELOG.md", "LICENSE"):
        if (repo_root / name).is_file():
            shutil.copy2(repo_root / name, src_copy / name)
    for name in ("datacache", "tests", "docs", "examples"):
        if (repo_root / name).is_dir():
            shutil.copytree(
                repo_root / name,
                src_copy / name,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
            )

    out_dir = tmp_path / "dist"
    out_dir.mkdir()
    # Build sdist from the clean copy so no egg-info dirties the repository tree.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import os, sys, setuptools.build_meta as bm; "
                "os.chdir(sys.argv[1]); "
                "print(bm.build_sdist(sys.argv[2]))"
            ),
            str(src_copy),
            str(out_dir),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    tarball_name = result.stdout.strip().splitlines()[-1]
    tarball_path = out_dir / tarball_name
    assert tarball_path.is_file()

    with tarfile.open(tarball_path, "r:gz") as archive:
        members = archive.getnames()
        assert any(name.endswith("/tests/__init__.py") for name in members)
        extract_dir = tmp_path / "unpacked"
        extract_dir.mkdir()
        extract_kwargs = (
            {"filter": "data"}
            if "filter" in inspect.signature(tarfile.TarFile.extractall).parameters
            else {}
        )
        archive.extractall(extract_dir, **extract_kwargs)

    sdist_roots = [p for p in extract_dir.iterdir() if p.is_dir()]
    assert len(sdist_roots) == 1
    collect = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "tests"],
        cwd=str(sdist_roots[0]),
        capture_output=True,
        text=True,
    )
    assert collect.returncode == 0, collect.stdout + collect.stderr
