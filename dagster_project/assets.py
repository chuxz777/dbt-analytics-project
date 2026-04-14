from dagster import asset, AssetExecutionContext, MetadataValue
import pandas as pd
import duckdb
import subprocess
import sys
from pathlib import Path

DBT_PROJECT_DIR = Path(__file__).parent.parent / "dbt_project"


def run_dbt_command(command: list[str], context: AssetExecutionContext = None) -> tuple[int, str, str]:
    """Run a dbt command and return exit code, stdout, stderr."""
    # Use sys.executable to ensure we use the same Python (venv) that's running Dagster
    full_cmd = [sys.executable, "-m", "dbt.cli.main"] + command + ["--profiles-dir", str(DBT_PROJECT_DIR)]
    result = subprocess.run(
        full_cmd,
        cwd=str(DBT_PROJECT_DIR),
        capture_output=True,
        text=True
    )
    if context:
        context.log.info(f"Running: {' '.join(full_cmd)}")
        context.log.info(result.stdout)
        if result.stderr:
            context.log.warning(result.stderr)
    return result.returncode, result.stdout, result.stderr


@asset(compute_kind="python")
def raw_customers(context: AssetExecutionContext) -> None:
    """Load raw customer data into DuckDB."""
    data = {
        "id": [1, 2, 3, 4, 5],
        "first_name": ["Alice", "Bob", "Charlie", "David", "Eve"],
        "last_name": ["Smith", "Jones", "Brown", "Wilson", "Davis"],
        "email": [
            "alice@example.com",
            "bob@example.com",
            "charlie@example.com",
            "david@example.com",
            "eve@example.com",
        ],
        "created_at": [
            "2024-01-15",
            "2024-02-20",
            "2024-03-10",
            "2024-04-05",
            "2024-05-12",
        ],
        "status": ["active", "active", "inactive", "active", "active"],
        "updated_at": [
            "2024-01-15",
            "2024-02-20",
            "2024-03-10",
            "2024-04-05",
            "2024-05-12",
        ],
    }
    df = pd.DataFrame(data)

    conn = duckdb.connect(str(DBT_PROJECT_DIR / "analytics.duckdb"))
    conn.execute("CREATE SCHEMA IF NOT EXISTS main")
    conn.execute("CREATE OR REPLACE TABLE main.customers AS SELECT * FROM df")
    conn.close()

    context.add_output_metadata({
        "num_rows": len(df),
        "columns": list(df.columns),
        "preview": MetadataValue.md(df.head().to_markdown()),
    })


@asset(compute_kind="python", deps=[raw_customers])
def raw_orders(context: AssetExecutionContext) -> None:
    """Load raw order data into DuckDB."""
    data = {
        "id": [101, 102, 103, 104, 105, 106, 107],
        "customer_id": [1, 1, 2, 3, 4, 4, 5],
        "order_date": [
            "2024-02-01",
            "2024-03-15",
            "2024-03-20",
            "2024-04-01",
            "2024-04-10",
            "2024-05-01",
            "2024-06-01",
        ],
        "status": ["DELIVERED", "DELIVERED", "SHIPPED", "PROCESSING", "PENDING", "DELIVERED", "PENDING"],
        "amount": [15000, 25000, 50000, 12000, 8000, 30000, 45000],
        "currency": ["USD", "USD", "USD", "USD", "USD", "USD", "USD"],
    }
    df = pd.DataFrame(data)

    conn = duckdb.connect(str(DBT_PROJECT_DIR / "analytics.duckdb"))
    conn.execute("CREATE OR REPLACE TABLE main.orders AS SELECT * FROM df")
    conn.close()

    context.add_output_metadata({
        "num_rows": len(df),
        "columns": list(df.columns),
        "preview": MetadataValue.md(df.head().to_markdown()),
    })


@asset(compute_kind="python", deps=[raw_customers])
def raw_products(context: AssetExecutionContext) -> None:
    """Load raw product data into DuckDB."""
    data = {
        "id": [1, 2, 3, 4, 5],
        "name": ["Laptop", "Mouse", "Keyboard", "Monitor", "Webcam"],
        "category": ["Electronics", "Accessories", "Accessories", "Electronics", "Electronics"],
        "price": [120000, 2500, 8000, 35000, 6000],
        "created_at": [
            "2024-01-01",
            "2024-01-01",
            "2024-01-01",
            "2024-01-15",
            "2024-02-01",
        ],
    }
    df = pd.DataFrame(data)

    conn = duckdb.connect(str(DBT_PROJECT_DIR / "analytics.duckdb"))
    conn.execute("CREATE OR REPLACE TABLE main.products AS SELECT * FROM df")
    conn.close()

    context.add_output_metadata({
        "num_rows": len(df),
        "columns": list(df.columns),
        "preview": MetadataValue.md(df.head().to_markdown()),
    })


@asset(compute_kind="dbt", deps=[raw_customers, raw_orders, raw_products])
def dbt_seeds(context: AssetExecutionContext) -> None:
    """Run dbt seeds to load CSV files."""
    exit_code, stdout, stderr = run_dbt_command(["seed"], context)
    if exit_code != 0:
        raise RuntimeError(f"dbt seed failed: {stderr}")
    context.add_output_metadata({"dbt_output": stdout})


@asset(compute_kind="dbt", deps=[dbt_seeds])
def dbt_snapshots(context: AssetExecutionContext) -> None:
    """Run dbt snapshots for SCD tracking."""
    exit_code, stdout, stderr = run_dbt_command(["snapshot"], context)
    if exit_code != 0:
        raise RuntimeError(f"dbt snapshot failed: {stderr}")
    context.add_output_metadata({"dbt_output": stdout})


@asset(compute_kind="dbt", deps=[dbt_snapshots])
def dbt_models(context: AssetExecutionContext) -> None:
    """Run dbt models (staging, intermediate, marts)."""
    exit_code, stdout, stderr = run_dbt_command(["run"], context)
    if exit_code != 0:
        raise RuntimeError(f"dbt run failed: {stderr}")
    context.add_output_metadata({"dbt_output": stdout})


@asset(compute_kind="dbt", deps=[dbt_models])
def dbt_tests(context: AssetExecutionContext) -> None:
    """Run dbt tests."""
    exit_code, stdout, stderr = run_dbt_command(["test"], context)
    if exit_code != 0:
        raise RuntimeError(f"dbt test failed: {stderr}")
    context.add_output_metadata({"dbt_output": stdout})
