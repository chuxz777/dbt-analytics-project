# dbt + Dagster Analytics Project

A complete data analytics project using dbt (Data Build Tool) for data transformations and Dagster for orchestration. Built with DuckDB as the data warehouse.

## Project Overview

This project demonstrates a modern data stack with:
- **dbt Core** for SQL transformations, testing, and documentation
- **Dagster** for pipeline orchestration and observability
- **DuckDB** as an embedded analytical database
- **Python** for data generation and pipeline orchestration

## Architecture

Architecture diagram showing Dagster orchestrating raw data → dbt seeds → snapshots → models → tests.

## Project Structure

```
dbt-002/
├── dagster_project/           # Dagster orchestration code
│   ├── assets.py             # Dagster assets (dbt integration)
│   └── definitions.py        # Dagster definitions
├── dbt_project/              # dbt project
│   ├── analyses/             # Ad-hoc SQL analyses
│   ├── macros/               # Reusable SQL macros
│   ├── models/               # dbt models (staging, intermediate, marts)
│   ├── seeds/                # CSV seed files
│   ├── snapshots/            # SCD Type 2 snapshots
│   ├── tests/                # Custom data tests
│   ├── dbt_project.yml       # dbt project configuration
│   └── profiles.yml          # Database connection profiles
├── requirements.txt          # Python dependencies
└── README.md                 # This file
```

## Features

### dbt Features Implemented

#### 1. Models (Layered Architecture)
- **Staging Models** (`stg_customers`, `stg_orders`): Raw data cleaning and standardization
- **Intermediate Models** (`int_orders__customer_totals`): Business logic and aggregations
- **Mart Models** (`dim_customers`, `fct_orders`): Final dimensional and fact tables

#### 2. Seeds
- Reference data loaded from CSV files:
  - `seed_customer_types`: Customer type classifications
  - `seed_order_status`: Order status codes
  - `seed_regions`: Geographic regions

#### 3. Snapshots (SCD Type 2)
- `snap_customers`: Track customer data changes over time
- `snap_orders`: Track order history changes

#### 4. Tests
- **Generic Tests**: `unique`, `not_null`, `relationships`
- **Custom Generic Tests**: `positive_value`, `not_empty_string`, `date_in_range`
- **Schema Tests**: Column-level constraints defined in YAML

#### 5. Sources
- Raw table definitions with freshness monitoring support
- Sources: `raw.customers`, `raw.orders`, `raw.products`

#### 6. Exposures
- `customer_analytics_dashboard`: Dashboard exposure
- `monthly_report`: Analysis exposure

#### 7. Macros
- `cents_to_dollars()`: Convert cent amounts to dollars
- `format_date()`: Standardize date formatting

#### 8. Analyses
- `customer_churn_analysis.sql`: Identify at-risk customers
- `revenue_by_month.sql`: Monthly revenue trends

#### 9. Documentation
- Auto-generated docs with `dbt docs generate`
- Interactive DAG visualization
- Model lineage and dependencies

### Dagster Features Implemented

#### Asset Pipeline
1. **Python Assets** (Data Generation)
   - `raw_customers`: Generate customer sample data
   - `raw_orders`: Generate order sample data
   - `raw_products`: Generate product sample data

2. **dbt Assets** (Orchestration)
   - `dbt_seeds`: Load seed files
   - `dbt_snapshots`: Execute SCD snapshots
   - `dbt_models`: Run model transformations
   - `dbt_tests`: Execute data tests

#### Observability
- Asset metadata and previews
- Structured logging
- Execution history
- Asset lineage visualization

## Quick Start

### Prerequisites
- Python 3.12+ (Python 3.14 not supported)
- Git

### Installation

1. **Clone the repository:**
```bash
git clone <repository-url>
cd dbt-002
```

2. **Create virtual environment:**
```bash
python -m venv venv
venv\Scripts\activate  # Windows
```

3. **Install dependencies:**
```bash
pip install -r requirements.txt
```

### Running the Pipeline

#### Option 1: Via Dagster (Recommended)

1. **Start Dagster:**
```bash
venv\Scripts\python.exe -m dagster dev -m dagster_project.definitions
```

2. **Open the UI:**
Navigate to http://127.0.0.1:3000

3. **Materialize assets:**
Click "Materialize All" to run the full pipeline

#### Option 2: Via dbt CLI

```bash
cd dbt_project
..\venv\Scripts\python.exe -m dbt.cli.main build
```

## dbt Commands Reference

### Core Commands

```bash
# Run everything in DAG order
../venv\Scripts\python.exe -m dbt.cli.main build

# Run specific resource types
../venv\Scripts\python.exe -m dbt.cli.main seed
../venv\Scripts\python.exe -m dbt.cli.main snapshot
../venv\Scripts\python.exe -m dbt.cli.main run
../venv\Scripts\python.exe -m dbt.cli.main test

# Run with selectors
../venv\Scripts\python.exe -m dbt.cli.main run --select marts
../venv\Scripts\python.exe -m dbt.cli.main test --select stg_customers
```

### Development Commands

```bash
# Debug configuration
../venv\Scripts\python.exe -m dbt.cli.main debug

# Compile SQL without executing
../venv\Scripts\python.exe -m dbt.cli.main compile --select stg_customers

# Preview data
../venv\Scripts\python.exe -m dbt.cli.main show --select stg_customers --limit 10

# List all resources
../venv\Scripts\python.exe -m dbt.cli.main list
```

### Documentation Commands

```bash
# Generate and serve documentation
../venv\Scripts\python.exe -m dbt.cli.main docs generate
../venv\Scripts\python.exe -m dbt.cli.main docs serve --port 8080
```

## Model Configuration

### Materializations

| Layer | Materialization | Schema |
|-------|----------------|--------|
| Staging | view | staging |
| Intermediate | ephemeral | intermediate |
| Marts | table | marts |
| Seeds | seed | seeds |
| Snapshots | snapshot | snapshots |

## Data Lineage

```
raw.customers &#x250C;&#x2500;&#x2500;&#x2192; stg_customers &#x250C;&#x2500;&#x2500;&#x2192; dim_customers &#x250C;
raw.orders &#x2514;&#x2500;&#x2500;&#x2192; stg_orders &#x251C;&#x2500;&#x2500;&#x2192; fct_orders &#x251C;&#x2500;&#x2500;&#x2192; exposures
                &#x2514;&#x2500;&#x2500;&#x2192; int_orders__customer_totals
```

## Testing Strategy

### Generic Tests (Built-in)
- `unique`: Column contains unique values
- `not_null`: Column has no NULL values
- `relationships`: Foreign key relationships

### Custom Generic Tests
- `positive_value`: Numeric column > 0
- `not_empty_string`: String column not empty
- `date_in_range`: Date within specified range

## Snapshots (SCD Type 2)

Snapshots track historical changes:
- `dbt_scd_id`: Unique identifier for each version
- `dbt_valid_from`: Start of validity period
- `dbt_valid_to`: End of validity period (NULL = current)

## Troubleshooting

### Python Version
- Required: Python 3.11 or 3.12
- Not supported: Python 3.14 (causes mashumaro errors)

### Resetting the Environment

```bash
# Clean dbt artifacts
cd dbt_project
..\venv\Scripts\python.exe -m dbt.cli.main clean

# Remove DuckDB database
rm analytics.duckdb

# Recreate seeds and run pipeline
..\venv\Scripts\python.exe -m dbt.cli.main build
```

## Key Learnings

1. **dbt + Dagster Integration**: Dagster orchestrates dbt runs using subprocess calls with proper virtual environment handling
2. **Layered Architecture**: Clear separation between staging, intermediate, and mart models
3. **Testing**: Comprehensive test coverage with both generic and custom tests
4. **Documentation**: Auto-generated docs provide visibility into the entire pipeline
5. **SCD Snapshots**: Track data changes over time for audit and historical analysis

## Resources

- [dbt Documentation](https://docs.getdbt.com/)
- [Dagster Documentation](https://docs.dagster.io/)
- [DuckDB Documentation](https://duckdb.org/docs/)
