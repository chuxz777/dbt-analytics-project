# Dagster + dbt Project

A complete data pipeline project using Dagster for orchestration and dbt for transformations.

## Prerequisites

- **Python 3.12 or 3.13** (Python 3.14 is not yet fully supported by dbt)
- pip

## Project Structure

```
├── dbt_project/              # dbt project files
│   ├── models/               # dbt models
│   │   ├── staging/          # Staging models
│   │   ├── intermediate/       # Intermediate models
│   │   ├── marts/            # Data marts
│   │   └── exposures.yml       # Exposures
│   ├── seeds/                # CSV seed files
│   ├── snapshots/            # Snapshot definitions
│   ├── analyses/             # Ad-hoc analyses
│   ├── macros/               # Custom macros
│   ├── tests/                # Custom tests
│   ├── dbt_project.yml       # dbt project config
│   └── profiles.yml          # dbt profiles
├── dagster_project/          # Dagster code
│   ├── __init__.py
│   ├── assets.py             # Asset definitions
│   └── definitions.py        # Dagster definitions
├── requirements.txt
└── pyproject.toml
```

## dbt Features Implemented

### 1. Models (Layered Architecture)
| Layer | Models | Materialization |
|-------|--------|-----------------|
| **Staging** | `stg_customers`, `stg_orders` | View |
| **Intermediate** | `int_orders__customer_totals` | Ephemeral |
| **Marts** | `dim_customers`, `fct_orders` | Table |

### 2. Seeds
Reference data loaded from CSV:
- `seed_customer_types`: Customer type classifications
- `seed_order_status`: Order status codes  
- `seed_regions`: Geographic regions

### 3. Snapshots (SCD Type 2)
Track historical changes:
- `snap_customers`: Customer data history with `dbt_valid_from` / `dbt_valid_to`
- `snap_orders`: Order history tracking

### 4. Tests
**Generic Tests:**
- `unique`: Column contains unique values
- `not_null`: Column has no NULL values
- `relationships`: Foreign key relationships

**Custom Generic Tests:**
- `positive_value`: Numeric column \> 0
- `not_empty_string`: String column not empty
- `date_in_range`: Date within specified range

### 5. Sources
Raw table definitions:
- `raw.customers`, `raw.orders`, `raw.products`

### 6. Exposures
Downstream dependencies:
- `customer_analytics_dashboard`: Dashboard exposure
- `monthly_report`: Analysis exposure

### 7. Macros
- `cents_to_dollars()`: Convert cent amounts to dollars
- `format_date()`: Standardize date formatting

### 8. Analyses
Ad-hoc SQL queries:
- `customer_churn_analysis.sql`: Identify at-risk customers
- `revenue_by_month.sql`: Monthly revenue trends

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                      Dagster Orchestration                                │
│  ┌─────────────┐ ┌───────────┐ ┌───────────┐ ┌──────────┐ ┌──────────┐ │
│  │ raw_customers│→│dbt_seeds  │→│dbt_snapshots│→│dbt_models│→│dbt_tests │ │
│  │ raw_orders   │ └───────────┘ └───────────┘ └──────────┘ └────┬─────┘ │
│  │ raw_products │                                                │       │
│  └─────────────┘                                                │       │
│  ┌─────────────┐                                                │       │
│  │duckdb_backup│←───────────────────────────────────────────────┘       │
│  │  (asset)    │   Creates timestamped backups                         │
│  └─────────────┘                                                        │
└──────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                         DuckDB Database                                   │
│  ┌─────────┐  ┌──────────┐  ┌───────────┐  ┌────────────────┐           │
│  │ Sources │  │ Staging  │  │Intermediate│  │      Marts      │           │
│  │ (raw)   │→ │  Views   │→ │   Models   │→ │   (Tables)      │           │
│  └─────────┘  └──────────┘  └───────────┘  └────────────────┘           │
│  ┌─────────┐  ┌──────────┐  ┌───────────┐                              │
│  │  Seeds  │  │Snapshots │  │  Backups  │  Timestamped .duckdb files  │
│  └─────────┘  └──────────┘  └───────────┘                              │
└──────────────────────────────────────────────────────────────────────────┘
```

## Setup

1. Create a Python 3.12 or 3.13 virtual environment:
   ```bash
   # Using pyenv
   pyenv install 3.12.0
   pyenv local 3.12.0
   python -m venv venv
   
   # Or with conda
   conda create -n dagster-dbt python=3.12
   conda activate dagster-dbt
   ```

2. Activate virtual environment:
   ```bash
   source venv/Scripts/activate  # Windows
   source venv/bin/activate      # Mac/Linux
   ```

3. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

4. Initialize dbt:
   ```bash
   cd dbt_project
   dbt deps
   dbt seed
   dbt build
   ```

## Running the Pipeline

### Option 1: Via Dagster UI (Recommended)

1. **Start Dagster:**
```bash
venv\\Scripts\\python.exe -m dagster dev -m dagster_project.definitions
```

2. **Open the UI:**
Navigate to http://127.0.0.1:3000

3. **Materialize assets:**
- Click "Materialize All" to run the full pipeline
- Or select individual assets (raw_customers → dbt_seeds → dbt_snapshots → dbt_models → dbt_tests)

### Option 2: Via dbt CLI

```bash
cd dbt_project

# Full build (seeds → snapshots → models → tests)
../venv\\Scripts\\python.exe -m dbt.cli.main build

# Individual commands
../venv\\Scripts\\python.exe -m dbt.cli.main seed          # Load seeds
../venv\\Scripts\\python.exe -m dbt.cli.main snapshot      # Run snapshots  
../venv\\Scripts\\python.exe -m dbt.cli.main run           # Run models
../venv\\Scripts\\python.exe -m dbt.cli.main test          # Run tests
```

## dbt Commands Reference

### Core Commands

```bash
# Run everything in DAG order (seeds → snapshots → models → tests)
../venv\\Scripts\\python.exe -m dbt.cli.main build

# Run with selectors
../venv\\Scripts\\python.exe -m dbt.cli.main run --select marts                    # Run only marts models
../venv\\Scripts\\python.exe -m dbt.cli.main run --select staging                  # Run only staging models
../venv\\Scripts\\python.exe -m dbt.cli.main test --select stg_customers           # Test specific model
../venv\\Scripts\\python.exe -m dbt.cli.main build --select +dim_customers          # Run model and dependencies
```

### Development Commands

```bash
# Debug configuration
../venv\\Scripts\\python.exe -m dbt.cli.main debug

# Compile SQL without executing
../venv\\Scripts\\python.exe -m dbt.cli.main compile --select stg_customers

# Preview data
../venv\\Scripts\\python.exe -m dbt.cli.main show --select stg_customers --limit 10

# List all resources
../venv\\Scripts\\python.exe -m dbt.cli.main list

# Parse project (performance check)
../venv\\Scripts\\python.exe -m dbt.cli.main parse
```

### Documentation Commands

```bash
# Generate documentation
../venv\\Scripts\\python.exe -m dbt.cli.main docs generate

# Serve documentation locally
../venv\\Scripts\\python.exe -m dbt.cli.main docs serve --port 8080
```

### Utility Commands

```bash
# Clean target directory
../venv\\Scripts\\python.exe -m dbt.cli.main clean

# Check source freshness
../venv\\Scripts\\python.exe -m dbt.cli.main source freshness

# Retry failed models from last run
../venv\\Scripts\\python.exe -m dbt.cli.main retry

# Create clone of models (requires state)
../venv\\Scripts\\python.exe -m dbt.cli.main clone --select dim_customers --state target/
```

### Advanced Selectors

```bash
# Tag-based selection
../venv\\Scripts\\python.exe -m dbt.cli.main run --select tag:finance

# Path-based selection
../venv\\Scripts\\python.exe -m dbt.cli.main run --select models/marts/

# Exclude models
../venv\\Scripts\\python.exe -m dbt.cli.main run --exclude models/staging/

# Run with variables
../venv\\Scripts\\python.exe -m dbt.cli.main run --vars '{"start_date": "2024-01-01"}'
```

## Available Jobs

### Data Jobs
| Job | Description | Assets Included |
|-----|-------------|-----------------|
| `raw_data_load` | Load raw data into DuckDB | raw_customers, raw_orders, raw_products |
| `dbt_build` | Full dbt build | dbt_seeds, dbt_snapshots, dbt_models, dbt_tests |
| `full_pipeline` | Complete pipeline | All assets |
| `dbt_snapshot_only` | Run only SCD snapshots | dbt_snapshots only |
| `database_backup` | Backup DuckDB database | duckdb_backup only |
| `snapshot_and_backup` | Snapshots + backup | dbt_snapshots → duckdb_backup |

### Running Jobs

```bash
# Start Dagster
venv\\Scripts\\python.exe -m dagster dev -m dagster_project.definitions

# Then in the UI (http://127.0.0.1:3000):
# 1. Go to "Jobs" tab
# 2. Select a job
# 3. Click "Launch Run"
```

## Schedules

| Schedule | Job | Frequency | Description |
|----------|-----|-----------|-------------|
| `daily_schedule` | `full_pipeline` | 6:00 AM daily | Full pipeline run |
| `hourly_snapshot_schedule` | `dbt_snapshot_only` | Every hour | Track data changes |
| `daily_backup_schedule` | `database_backup` | 6:30 AM daily | Database backup |

### Schedule Configuration

Schedules are defined in `dagster_project/definitions.py`:

```python
# Daily full pipeline at 6 AM
daily_schedule = ScheduleDefinition(
    job=full_pipeline_job,
    cron_schedule="0 6 * * *",
    execution_timezone="America/New_York",
)

# Hourly snapshots
daily_snapshot_schedule = ScheduleDefinition(
    job=snapshot_only_job,
    cron_schedule="0 * * * *",  # Every hour
    execution_timezone="America/New_York",
)

# Daily backup at 6:30 AM (after pipeline)
daily_backup_schedule = ScheduleDefinition(
    job=backup_job,
    cron_schedule="30 6 * * *",
    execution_timezone="America/New_York",
)
```

## Jupyter Notebook: Data Exploration

A comprehensive Jupyter notebook is included for exploratory data analysis:

```bash
# Navigate to notebooks directory
cd notebooks

# Start Jupyter
../venv/Scripts/python.exe -m jupyter notebook

# Or use JupyterLab
../venv/Scripts/python.exe -m jupyter lab
```

### Notebook Features

The `exploratory_data_analysis.ipynb` notebook provides:

1. **Database Overview**: Schema and table listings
2. **Raw Data Analysis**: 
   - Customers (status distribution, signup timeline)
   - Orders (status, amount distributions, per-customer analysis)
   - Products (categories, pricing)
3. **Seed Tables**: Reference data review
4. **Staging Models**: Transformed data validation
5. **Mart Tables**: Business metrics visualization
6. **Intermediate Models**: Aggregated analytics
7. **Snapshots**: SCD Type 2 tracking analysis
8. **Cross-Table Analysis**: Joined data insights
9. **Summary Statistics**: Row counts across all tables

### Sample Visualizations

- Customer status pie charts
- Order status distributions
- Revenue by customer bar charts
- Product category comparisons
- Data completeness heatmaps

## Data Lineage

```
raw.customers ──┬──→ stg_customers ──┬──→ dim_customers ──┐
                │                      │                    ├──→ exposures
raw.orders ─────┴──→ stg_orders ──────┼──→ fct_orders ─────┘
                                      │
                                      └──→ int_orders__customer_totals

seeds/ ───────────────────────────────┘
```

## Model Configuration

### Materialization Strategy

| Layer | Materialization | Schema | Purpose |
|-------|-----------------|--------|---------|
| Staging | view | staging | Clean and standardize raw data |
| Intermediate | ephemeral | intermediate | Business logic and aggregations |
| Marts | table | marts | Final tables for analytics |
| Seeds | seed | seeds | Reference data from CSV |
| Snapshots | snapshot | snapshots | Historical data tracking |

### Config in `dbt_project.yml`

```yaml
models:
  analytics:
    staging:
      +materialized: view
      +schema: staging
    intermediate:
      +materialized: ephemeral
      +schema: intermediate
    marts:
      +materialized: table
      +schema: marts
```

## Database

This project uses DuckDB (embedded analytical database) for simplicity.

- **Database file**: `dbt_project/analytics.duckdb`
- **Adapter**: dbt-duckdb
- **Benefits**: Zero setup, fast analytical queries, portable

## Troubleshooting

### Python Version Issues

**Problem**: `TypeError: 'member_descriptor' object is not subscriptable`

**Solution**: Python 3.14 is not supported by dbt. Use Python 3.12 or 3.13:

```bash
# Install Python 3.12 via winget
winget install Python.Python.3.12

# Recreate virtual environment
rm -rf venv
C:/Users/rojum/.local/bin/python3.12.exe -m venv venv
venv\\Scripts\\activate
pip install -r requirements.txt
```

### Port Conflicts

**Problem**: Dagster fails to start because port 3000 is in use

**Solution**: Use a different port:
```bash
venv\\Scripts\\python.exe -m dagster dev --port 3001
```

### Resetting the Environment

```bash
# Clean dbt artifacts
cd dbt_project
..\\venv\\Scripts\\python.exe -m dbt.cli.main clean

# Remove DuckDB database
rm analytics.duckdb

# Recreate and run pipeline
..\\venv\\Scripts\\python.exe -m dbt.cli.main build
```

## Key Learnings

1. **dbt + Dagster Integration**: Dagster orchestrates dbt runs using subprocess calls with `sys.executable` to ensure the virtual environment's Python is used
2. **Layered Architecture**: Clear separation between staging (views), intermediate (ephemeral), and mart (tables) models
3. **Testing Strategy**: Comprehensive test coverage with built-in generic tests and custom generic tests
4. **Documentation**: Auto-generated docs provide full visibility into the pipeline with lineage and metadata
5. **SCD Snapshots**: Track data changes over time for audit and historical analysis using Type 2 slowly changing dimensions

## Resources

- [dbt Documentation](https://docs.getdbt.com/)
- [Dagster Documentation](https://docs.dagster.io/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [dbt Best Practices](https://docs.getdbt.com/best-practices)
