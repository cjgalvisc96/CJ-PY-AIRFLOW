"""Architecture boundary tests: run the import-linter contracts declared in pyproject.toml.

Layers (cli -> independent pipelines -> common kernel), framework-free business rules, and
Weaviate confined to the vector-store adapter.
"""

import subprocess
import sys

import pytest


def test_import_linter_contracts_pass():
    result = subprocess.run(
        [sys.executable, "-m", "importlinter.cli", "lint"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        pytest.fail("import-linter contracts failed:\n" + result.stdout + "\n" + result.stderr)
