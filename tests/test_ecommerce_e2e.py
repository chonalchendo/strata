"""End-to-end integration tests for the e-commerce example project.

Runs the full pipeline against a temporary copy of the example project
using the local DuckDB backend (dev environment).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ECOMMERCE_DIR = Path(__file__).parent.parent / "examples" / "ecommerce"


def _env_with_pythonpath(strata_dir: Path) -> dict[str, str]:
    """Build env dict with PYTHONPATH set to the strata/ directory.

    This ensures the correct 'features' package is found even when multiple
    workspace members install conflicting packages with the same name.
    """
    env = os.environ.copy()
    strata_path = str(strata_dir)
    env["PYTHONPATH"] = f"{strata_path}{os.pathsep}{env.get('PYTHONPATH', '')}"
    return env


_LOCAL_STRATA_YAML = """\
name: ecommerce-recommendations
default_env: dev

schedules:
  - hourly
  - daily

paths:
  include:
    - features/

environments:
  dev:
    registry:
      kind: sqlite
      path: .strata/dev/registry.db
    backend:
      kind: duckdb
      path: .strata/dev/lakehouse
      catalog: ecommerce
      extensions: [parquet, json]
      format: delta
    online_store:
      kind: sqlite
      path: .strata/dev/online.db
"""

_LOCAL_SOURCE_TEMPLATE = '''\
"""Patched source for local DuckDB E2E testing."""

import features.entities as entities
import strata as st

{name}_source = st.BatchSource(
    name="{label}",
    description="{description}",
    config=st.LocalSourceConfig(path="../data/{csv_file}", format="csv"),
    timestamp_field="{ts_field}",
)

{schema_code}

{name}_st = st.SourceTable(
    name="{table_name}",
    description="{description}",
    source={name}_source,
    entity=entities.{entity},
    timestamp_field="{ts_field}",
    schema={schema_class},
)
'''


def _patch_sources_for_local(dest: Path) -> None:
    """Overwrite source files to use LocalSourceConfig for E2E tests.

    The production example uses DatabricksSourceConfig pointing to Unity
    Catalog tables. For local testing, we swap in LocalSourceConfig with
    CSV paths so the DuckDB backend can run without Databricks.
    """
    sources_dir = dest / "strata" / "features" / "sources"

    # Events
    (sources_dir / "events.py").write_text(_LOCAL_SOURCE_TEMPLATE.format(
        name="events",
        label="Browsing and purchase events",
        description="User browsing, cart, purchase, and return events",
        csv_file="events.csv",
        ts_field="event_ts",
        table_name="events",
        entity="session",
        schema_class="EventsSchema",
        schema_code=(
            'class EventsSchema(st.Schema):\n'
            '    event_id = st.Field(description="Event identifier", dtype="string", not_null=True)\n'
            '    user_id = st.Field(description="User who triggered the event", dtype="string", not_null=True)\n'
            '    product_id = st.Field(description="Product involved", dtype="string", not_null=True)\n'
            '    session_id = st.Field(description="Browsing session", dtype="string", not_null=True)\n'
            '    event_type = st.Field(description="Type of event", dtype="string", allowed_values=["view", "add_to_cart", "purchase", "return"])\n'
            '    event_ts = st.Field(description="Event timestamp", dtype="datetime")\n'
            '    amount = st.Field(description="Transaction amount", dtype="float64", ge=0)\n'
            '    device = st.Field(description="Device type", dtype="string", allowed_values=["mobile", "desktop", "tablet"])\n'
            '    page_dwell_seconds = st.Field(description="Time spent on page", dtype="int64", ge=0)\n'
        ),
    ))

    # Users
    (sources_dir / "users.py").write_text(_LOCAL_SOURCE_TEMPLATE.format(
        name="users",
        label="User demographics",
        description="User signup and demographic data",
        csv_file="users.csv",
        ts_field="signup_date",
        table_name="users",
        entity="user",
        schema_class="UsersSchema",
        schema_code=(
            'class UsersSchema(st.Schema):\n'
            '    user_id = st.Field(description="User identifier", dtype="string", not_null=True)\n'
            '    signup_date = st.Field(description="Account creation date", dtype="datetime")\n'
            '    country = st.Field(description="User country", dtype="string", allowed_values=["US", "UK", "DE", "FR", "JP"])\n'
            '    age_group = st.Field(description="Age group bucket", dtype="string", allowed_values=["18-24", "25-34", "35-44", "45-54", "55+"])\n'
            '    account_type = st.Field(description="Account tier", dtype="string", allowed_values=["free", "premium"])\n'
        ),
    ))

    # Products
    (sources_dir / "products.py").write_text(_LOCAL_SOURCE_TEMPLATE.format(
        name="products",
        label="Product catalog",
        description="Product catalog with categories and pricing",
        csv_file="products.csv",
        ts_field="created_at",
        table_name="products",
        entity="product",
        schema_class="ProductsSchema",
        schema_code=(
            'class ProductsSchema(st.Schema):\n'
            '    product_id = st.Field(description="Product identifier", dtype="string", not_null=True)\n'
            '    category = st.Field(description="Product category", dtype="string", allowed_values=["electronics", "clothing", "books", "home", "food"])\n'
            '    price = st.Field(description="Product price", dtype="float64", ge=0)\n'
            '    brand = st.Field(description="Product brand", dtype="string")\n'
            '    created_at = st.Field(description="Product creation date", dtype="datetime")\n'
        ),
    ))


@pytest.fixture(scope="module")
def project_dir(tmp_path_factory):
    """Copy e-commerce example to tmp_path, patch for local DuckDB, and generate data.

    The production example uses DatabricksSourceConfig and a Databricks backend.
    For E2E tests we overwrite strata.yaml with local DuckDB config and swap
    source files to use LocalSourceConfig with CSV paths.
    """
    tmp = tmp_path_factory.mktemp("ecommerce")
    dest = tmp / "ecommerce"
    shutil.copytree(ECOMMERCE_DIR, dest)

    # Patch config and sources for local testing
    (dest / "strata" / "strata.yaml").write_text(_LOCAL_STRATA_YAML)
    _patch_sources_for_local(dest)

    # Generate data
    result = subprocess.run(
        [sys.executable, "data/generate_data.py"],
        cwd=dest,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, f"Data generation failed:\n{result.stderr}"
    return dest


def _strata(project_dir: Path, *args: str) -> subprocess.CompletedProcess:
    """Run a strata CLI command against the project's strata/ directory."""
    strata_dir = project_dir / "strata"
    return subprocess.run(
        [sys.executable, "-m", "strata", *args],
        cwd=strata_dir,
        capture_output=True,
        text=True,
        timeout=120,
        env=_env_with_pythonpath(strata_dir),
    )


@pytest.mark.integration
class TestEcommerceDataGeneration:
    """Verify data generator produces expected CSV files."""

    def test_users_csv_exists(self, project_dir):
        csv = project_dir / "data" / "users.csv"
        assert csv.exists()
        lines = csv.read_text().strip().splitlines()
        assert len(lines) > 100  # header + ~200 rows

    def test_products_csv_exists(self, project_dir):
        csv = project_dir / "data" / "products.csv"
        assert csv.exists()
        lines = csv.read_text().strip().splitlines()
        assert len(lines) > 30  # header + ~50 rows

    def test_events_csv_exists(self, project_dir):
        csv = project_dir / "data" / "events.csv"
        assert csv.exists()
        lines = csv.read_text().strip().splitlines()
        assert len(lines) > 1000  # header + ~5000 rows


@pytest.mark.integration
class TestEcommercePipeline:
    """Run the full Strata pipeline against the e-commerce example."""

    def test_validate(self, project_dir):
        """strata validate passes for all definitions."""
        result = _strata(project_dir, "validate")
        assert result.returncode == 0, f"Validate failed:\n{result.stderr}"

    def test_up(self, project_dir):
        """strata up --yes syncs definitions to registry."""
        result = _strata(project_dir, "up", "--yes")
        assert result.returncode == 0, f"Up failed:\n{result.stderr}"

    def test_build(self, project_dir):
        """strata build materializes all feature tables."""
        result = _strata(project_dir, "build")
        assert result.returncode == 0, f"Build failed:\n{result.stderr}"

    def test_publish(self, project_dir):
        """strata publish syncs online features."""
        result = _strata(project_dir, "publish")
        assert result.returncode == 0, f"Publish failed:\n{result.stderr}"


@pytest.mark.integration
class TestEcommerceSDK:
    """Verify SDK access after pipeline run."""

    def test_read_features(self, project_dir):
        """read_features returns training data with expected columns."""
        import strata as st

        # Ensure this project's strata/ is first on sys.path for 'features' resolution
        strata_path = str(project_dir / "strata")
        if strata_path not in sys.path:
            sys.path.insert(0, strata_path)
        try:
            project = st.connect(
                config_path=project_dir / "strata" / "strata.yaml"
            )
            ds = project.get_dataset("recommendations")
            features = ds.read_features(start="2020-01-01", end="2030-12-31")
            assert features.num_rows > 0
            assert features.num_columns > 0
        finally:
            if strata_path in sys.path:
                sys.path.remove(strata_path)
