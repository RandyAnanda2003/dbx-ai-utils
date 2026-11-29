import os
import secrets
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient
from pyspark.sql import SparkSession

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"
ENV_VARS = ("DBX_AI_UTILS_IT_PROFILE", "DBX_AI_UTILS_IT_CATALOG", "DBX_AI_UTILS_IT_SCHEMA")


@dataclass(frozen=True, slots=True)
class FixtureDirs:
    invoice_only: str
    mixed: str
    bad_only: str
    empty: str
    scratch: str


def _require_env() -> dict[str, str]:
    missing = [name for name in ENV_VARS if not os.environ.get(name)]
    if missing:
        pytest.skip(f"integration env not configured, missing: {', '.join(missing)}")
    return {name: os.environ[name] for name in ENV_VARS}


@pytest.fixture(scope="session")
def it_env() -> dict[str, str]:
    env = _require_env()
    # The library creates its own WorkspaceClient(); point it at the same profile.
    os.environ.setdefault("DATABRICKS_CONFIG_PROFILE", env["DBX_AI_UTILS_IT_PROFILE"])
    return env


@pytest.fixture(scope="session")
def workspace(it_env: dict[str, str]) -> WorkspaceClient:
    return WorkspaceClient(profile=it_env["DBX_AI_UTILS_IT_PROFILE"])


@pytest.fixture(scope="session")
def spark(it_env: dict[str, str]) -> SparkSession:
    return (
        DatabricksSession.builder.profile(it_env["DBX_AI_UTILS_IT_PROFILE"])
        .serverless()
        .getOrCreate()
    )


@pytest.fixture(scope="session")
def it_schema(spark: SparkSession, it_env: dict[str, str]) -> str:
    schema = f"{it_env['DBX_AI_UTILS_IT_CATALOG']}.{it_env['DBX_AI_UTILS_IT_SCHEMA']}"
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.fixtures")
    return schema


@pytest.fixture(scope="session")
def fixtures_volume(it_schema: str) -> str:
    catalog, schema = it_schema.split(".")
    return f"/Volumes/{catalog}/{schema}/fixtures"


def _upload(workspace: WorkspaceClient, local_name: str, remote_path: str) -> None:
    with (FIXTURES_DIR / local_name).open("rb") as handle:
        workspace.files.upload(remote_path, handle, overwrite=True)


@pytest.fixture(scope="session")
def fixture_dirs(workspace: WorkspaceClient, fixtures_volume: str) -> FixtureDirs:
    dirs = FixtureDirs(
        invoice_only=f"{fixtures_volume}/invoice_only",
        mixed=f"{fixtures_volume}/mixed",
        bad_only=f"{fixtures_volume}/bad_only",
        empty=f"{fixtures_volume}/empty",
        scratch=f"{fixtures_volume}/scratch",
    )
    _upload(workspace, "sample_invoice.pdf", f"{dirs.invoice_only}/sample_invoice.pdf")
    _upload(workspace, "sample_invoice.pdf", f"{dirs.mixed}/sample_invoice.pdf")
    _upload(workspace, "not_a_document.pdf", f"{dirs.mixed}/not_a_document.pdf")
    _upload(workspace, "not_a_document.pdf", f"{dirs.bad_only}/not_a_document.pdf")
    workspace.files.create_directory(dirs.empty)
    return dirs


@pytest.fixture
def scratch_dir(workspace: WorkspaceClient, fixture_dirs: FixtureDirs) -> str:
    """A fresh, empty Volume directory for one test's JSON output."""
    path = f"{fixture_dirs.scratch}/{secrets.token_hex(3)}"
    workspace.files.create_directory(path)
    return path


@pytest.fixture(scope="session")
def unique_table(spark: SparkSession, it_schema: str) -> Iterator[Callable[[str], str]]:
    created: list[str] = []

    def make(prefix: str) -> str:
        name = f"{it_schema}.{prefix}_{secrets.token_hex(3)}"
        created.append(name)
        return name

    yield make
    for name in created:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
