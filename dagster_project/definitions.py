from dagster import Definitions, define_asset_job, ScheduleDefinition, AssetSelection, asset, AssetExecutionContext, MetadataValue
from dagster_project.assets import (
    raw_customers,
    raw_orders,
    raw_products,
    dbt_seeds,
    dbt_snapshots,
    dbt_models,
    dbt_tests,
)
from pathlib import Path
import shutil
import datetime

DBT_PROJECT_DIR = Path(__file__).parent.parent / "dbt_project"

# Define jobs
raw_data_job = define_asset_job(
    name="raw_data_load",
    selection=AssetSelection.assets(raw_customers, raw_orders, raw_products),
)

# Standalone dbt snapshot job
snapshot_only_job = define_asset_job(
    name="dbt_snapshot_only",
    selection=AssetSelection.assets(dbt_snapshots),
    description="Run only dbt snapshots for SCD Type 2 tracking",
)

dbt_build_job = define_asset_job(
    name="dbt_build",
    selection=AssetSelection.assets(dbt_seeds, dbt_snapshots, dbt_models, dbt_tests),
)

full_pipeline_job = define_asset_job(
    name="full_pipeline",
    selection=AssetSelection.all(),
)


# Asset for creating database backups (DuckDB file snapshots)
@asset(
    name="duckdb_backup",
    compute_kind="backup",
    description="Creates a timestamped backup of the DuckDB database file",
    deps=[dbt_tests],  # Run after all dbt operations
)
def duckdb_backup(context: AssetExecutionContext) -> None:
    """Create a timestamped backup of the DuckDB database."""
    db_file = DBT_PROJECT_DIR / "analytics.duckdb"
    backup_dir = DBT_PROJECT_DIR / "backups"
    backup_dir.mkdir(exist_ok=True)

    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    backup_file = backup_dir / f"analytics_backup_{timestamp}.duckdb"

    if db_file.exists():
        shutil.copy2(db_file, backup_file)
        context.log.info(f"Database backup created: {backup_file}")
        context.add_output_metadata({
            "backup_file": str(backup_file),
            "backup_size_mb": round(backup_file.stat().st_size / (1024 * 1024), 2),
            "timestamp": timestamp,
        })
    else:
        context.log.warning(f"Database file not found: {db_file}")


# Job for database backup only
backup_job = define_asset_job(
    name="database_backup",
    selection=AssetSelection.assets(duckdb_backup),
    description="Create a timestamped backup of the DuckDB database file",
)

# Job that runs snapshots + backup
snapshot_and_backup_job = define_asset_job(
    name="snapshot_and_backup",
    selection=AssetSelection.assets(dbt_snapshots, duckdb_backup),
    description="Run dbt snapshots then backup the database",
)

# Define schedules
daily_schedule = ScheduleDefinition(
    job=full_pipeline_job,
    cron_schedule="0 6 * * *",
    execution_timezone="America/New_York",
)

# Hourly snapshot schedule
hourly_snapshot_schedule = ScheduleDefinition(
    job=snapshot_only_job,
    cron_schedule="0 * * * *",  # Every hour
    execution_timezone="America/New_York",
)

# Daily backup schedule (after pipeline runs)
daily_backup_schedule = ScheduleDefinition(
    job=backup_job,
    cron_schedule="30 6 * * *",  # 6:30 AM daily (after pipeline)
    execution_timezone="America/New_York",
)

# Create definitions
defs = Definitions(
    assets=[raw_customers, raw_orders, raw_products, dbt_seeds, dbt_snapshots, dbt_models, dbt_tests, duckdb_backup],
    jobs=[raw_data_job, snapshot_only_job, dbt_build_job, full_pipeline_job, backup_job, snapshot_and_backup_job],
    schedules=[daily_schedule, hourly_snapshot_schedule, daily_backup_schedule],
)
