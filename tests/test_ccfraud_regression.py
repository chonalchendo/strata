"""Regression tests for the ccfraud example project.

Verifies that Phase 8 changes don't break the existing ccfraud pipeline.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

CCFRAUD_DIR = Path(__file__).parent.parent / "examples" / "ccfraud" / "feature-store"


def _env_with_pythonpath(project_dir: Path) -> dict[str, str]:
    """Build env dict with PYTHONPATH set to the project's src/ directory."""
    env = os.environ.copy()
    src_path = str(project_dir / "src")
    env["PYTHONPATH"] = f"{src_path}{os.pathsep}{env.get('PYTHONPATH', '')}"
    return env


@pytest.fixture(scope="module")
def project_dir(tmp_path_factory):
    """Copy ccfraud feature-store to tmp_path."""
    tmp = tmp_path_factory.mktemp("ccfraud")
    dest = tmp / "feature-store"
    shutil.copytree(CCFRAUD_DIR, dest)
    return dest


def _strata(project_dir: Path, *args: str) -> subprocess.CompletedProcess:
    """Run a strata CLI command against the project."""
    return subprocess.run(
        [sys.executable, "-m", "strata", *args],
        cwd=project_dir,
        capture_output=True,
        text=True,
        timeout=120,
        env=_env_with_pythonpath(project_dir),
    )


@pytest.mark.integration
class TestCcfraudRegression:
    """Verify ccfraud example still works after Phase 8 changes."""

    def test_validate(self, project_dir):
        """strata validate passes."""
        result = _strata(project_dir, "validate")
        assert result.returncode == 0, f"Validate failed:\n{result.stderr}"

    def test_up(self, project_dir):
        """strata up --yes syncs definitions."""
        result = _strata(project_dir, "up", "--yes")
        assert result.returncode == 0, f"Up failed:\n{result.stderr}"

    def test_build(self, project_dir):
        """strata build materializes feature tables."""
        result = _strata(project_dir, "build")
        assert result.returncode == 0, f"Build failed:\n{result.stderr}"

    def test_publish(self, project_dir):
        """strata publish syncs online features."""
        result = _strata(project_dir, "publish")
        assert result.returncode == 0, f"Publish failed:\n{result.stderr}"
