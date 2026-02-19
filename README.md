# my_dab_example — Databricks Asset Bundle

A full-project example of a [Databricks Asset Bundle (DAB)](https://docs.databricks.com/en/dev-tools/bundles/index.html) that demonstrates:

- **Autoloader** ingesting raw CSV files from S3 into a Delta bronze table
- A **Delta Live Tables (DLT) medallion pipeline** — bronze → silver → gold — with built-in data quality constraints
- A **multi-task orchestration job** that chains DLT, a notebook, and a DQ validation step
- A **serverless SQL warehouse** for reporting
- **Three deployment targets** — `dev`, `staging`, and `prod` — all driven from a single `databricks.yml`
- A **GitHub Actions CI/CD pipeline** that runs tests, validates the bundle, and deploys automatically

---

## Table of Contents

1. [Architecture](#architecture)
2. [Project Layout](#project-layout)
3. [How the Bundle Wires Together](#how-the-bundle-wires-together)
4. [Local Development Setup](#local-development-setup)
5. [Running Tests](#running-tests)
6. [Deploying](#deploying)
   - [First-time prerequisites](#first-time-prerequisites)
   - [Deploy to dev](#deploy-to-dev)
   - [Deploy to staging / prod](#deploy-to-staging--prod)
   - [Trigger a job run manually](#trigger-a-job-run-manually)
7. [CI/CD Pipeline](#cicd-pipeline)
8. [Configuration Reference](#configuration-reference)

---

## Architecture

```
S3 (raw CSVs)
     │
     ▼
┌─────────────────────────────────────────────────────────┐
│  ingestion_job  (daily 02:00 UTC)                       │
│  python_wheel_task → ingest entry point                 │
│  Autoloader (cloudFiles) ──► bronze_events (Delta)      │
└─────────────────────────────────────────────────────────┘
     │
     ▼
┌─────────────────────────────────────────────────────────┐
│  etl_job  (daily 02:30 UTC)                             │
│                                                         │
│  Task 1: run_dlt_pipeline                               │
│    DLT Medallion Pipeline (Photon, Unity Catalog)       │
│    bronze_events ──► silver_events ──► gold_*           │
│                                                         │
│  Task 2: gold_report_notebook  (depends on Task 1)      │
│    Notebook queries gold tables, asserts data freshness │
│                                                         │
│  Task 3: data_quality_check  (depends on Task 2)        │
│    python_wheel_task → validate entry point             │
│    Asserts non-negative revenue, non-empty tables       │
└─────────────────────────────────────────────────────────┘
     │
     ▼
Unity Catalog: <catalog>.<schema>.{bronze,silver,gold_daily_summary,gold_user_metrics}
```

### DLT Medallion Layers

| Layer | Table | What happens |
|---|---|---|
| Bronze | `bronze_events` | Raw CSV ingested via cloudFiles; schema inferred and evolved automatically; malformed columns captured in `_rescued_data` |
| Silver | `silver_events` | Types cast; email PII replaced with SHA-256 hash; duplicate events dropped; rows violating DQ constraints dropped or flagged |
| Gold | `gold_daily_summary` | Daily event counts, revenue, and unique user counts per event type |
| Gold | `gold_user_metrics` | Lifetime revenue, event count, and activity days per user |

---

## Project Layout

```
databricks-test/
├── databricks.yml                 # Bundle root: targets, variables, artifact build
├── pyproject.toml                 # Python package definition (hatchling, src layout)
│
├── resources/                     # Databricks resource definitions (included by databricks.yml)
│   ├── jobs/
│   │   ├── ingestion_job.yml      # Autoloader ingest job (python_wheel_task)
│   │   └── etl_job.yml            # 3-task ETL job (DLT → notebook → DQ check)
│   ├── pipelines/
│   │   └── dlt_pipeline.yml       # DLT medallion pipeline resource
│   └── sql/
│       └── warehouses.yml         # Serverless SQL warehouse
│
├── pipelines/
│   └── dlt_pipeline.py            # DLT source code: @dlt.table bronze/silver/gold
│
├── notebooks/
│   └── gold_report.py             # Gold-layer reporting notebook
│
├── src/my_package/                # Python wheel (deployed to clusters via libraries:)
│   ├── main.py                    # CLI entry points: ingest(), validate()
│   ├── ingestion/autoloader.py    # Standalone cloudFiles Autoloader logic
│   ├── transformations/transforms.py  # Pure PySpark transforms + DQ validation
│   └── utils/config.py            # JobConfig dataclass
│
├── tests/
│   ├── conftest.py                # Local SparkSession fixture
│   └── unit/
│       ├── test_autoloader.py     # Config property tests (no Spark needed)
│       └── test_transforms.py     # PySpark transform tests
│
└── .github/workflows/deploy.yml   # CI/CD: test → validate → staging → prod
```

---

## How the Bundle Wires Together

### Variables and targets (`databricks.yml`)

All environment-specific values — catalog, schema, S3 bucket, instance profile, node type — are declared as **bundle variables** with safe defaults. Each target overrides only what differs:

```yaml
# databricks.yml
variables:
  catalog:
    default: main
  s3_bucket:
    default: my-raw-data-bucket

targets:
  dev:
    mode: development       # auto-pauses schedules; sets DLT dev mode
    default: true
    variables:
      catalog: dev_catalog
      s3_bucket: my-raw-data-bucket-dev

  prod:
    mode: production
    run_as:
      service_principal_name: prod-service-principal
    variables:
      catalog: prod_catalog
      node_type_id: m5d.2xlarge
```

`mode: development` does two things automatically — no per-resource overrides needed:
- Pauses all job schedules (so dev jobs never run unexpectedly)
- Runs DLT pipelines in development mode (cheaper, faster iteration)

### Cross-resource references

`etl_job.yml` references the DLT pipeline by its bundle ID. The CLI resolves this to the real pipeline ID at deploy time — no hardcoded IDs anywhere:

```yaml
# resources/jobs/etl_job.yml
- task_key: run_dlt_pipeline
  pipeline_task:
    pipeline_id: ${resources.pipelines.dlt_medallion_pipeline.id}
```

### Wheel build and deployment

`databricks.yml` declares the Python package as a bundle artifact. The CLI builds the wheel automatically before uploading:

```yaml
# databricks.yml
artifacts:
  my_package:
    type: whl
    path: .
    build: python -m build
```

Job tasks reference the built wheel via a glob path. The CLI uploads it to DBFS/Volumes and rewrites the path at deploy time:

```yaml
# resources/jobs/ingestion_job.yml
libraries:
  - whl: ./dist/*.whl
```

### Entry points

`pyproject.toml` defines two CLI entry points that match the `entry_point` field in the job YAMLs exactly:

```toml
[project.scripts]
ingest   = "my_package.main:ingest"
validate = "my_package.main:validate"
```

Databricks calls `ingest --source_path ... --catalog ... --schema ... --checkpoint_base ...` on the cluster. The arguments come from `named_parameters` in the job YAML.

---

## Local Development Setup

**Prerequisites:** Python 3.10+, Java 17+ (for PySpark tests), [Databricks CLI v0.200+](https://docs.databricks.com/en/dev-tools/cli/install.html)

```bash
# 1. Clone the repo
git clone <your-repo-url>
cd databricks-test

# 2. Install the package in editable mode with dev dependencies
pip install -e ".[dev]"

# 3. Authenticate the Databricks CLI
databricks configure        # prompts for host + PAT
# or export environment variables:
export DATABRICKS_HOST=https://<your-workspace>.azuredatabricks.net
export DATABRICKS_TOKEN=<your-pat>

# 4. Validate the bundle resolves correctly
databricks bundle validate --target dev
```

### Environment variables for local testing

When running ingestion or validation code locally (outside Databricks), set these to override the defaults in `JobConfig.from_env()`:

```bash
export SOURCE_PATH=/tmp/raw/events/
export CATALOG=dev_catalog
export SCHEMA=dev_schema
export CHECKPOINT_BASE=/tmp/checkpoints/
```

---

## Running Tests

```bash
# Run all unit tests
pytest tests/unit/

# Run with coverage report
pytest tests/unit/ --cov=src/my_package --cov-report=term-missing

# Run only the config tests (no Java/Spark needed)
pytest tests/unit/test_autoloader.py -v
```

The test suite has two tiers:

| Test class | Requires Java/Spark | What it tests |
|---|---|---|
| `TestJobConfig` | No | `JobConfig` property derivation, `from_env()` |
| `TestCreateRawStream` | Yes (skipped if absent) | Autoloader reader construction |
| `TestCastAndClean` | Yes (skipped if absent) | Type casting, PII masking, column drops |
| `TestDeduplicateEvents` | Yes (skipped if absent) | Window dedup keeping latest ingestion |
| `TestBuildDailySummary` | Yes (skipped if absent) | Gold aggregation correctness |

Spark tests are skipped automatically (not failed) when Java is not installed, so `pytest` always exits 0 in a pure-Python environment.

---

## Deploying

### First-time prerequisites

1. **Databricks CLI installed and authenticated** (see above).
2. **Unity Catalog enabled** in your workspace with a catalog and schema pre-created for each target (the bundle does not create catalogs — only tables within them).
3. **IAM instance profile** attached to the workspace, with read access to the S3 bucket.
4. **Service principals** created for staging and prod targets (`staging-service-principal`, `prod-service-principal`). Update `databricks.yml` with the actual names.
5. **S3 buckets** created for each target (raw data + checkpoints).

### Deploy to dev

```bash
# Validates YAML, builds the wheel, uploads artifacts, creates/updates all resources
databricks bundle deploy --target dev

# Verify what was deployed
databricks bundle summary --target dev
```

This creates (prefixed with `dev-` to avoid collision with other targets):
- `dev-ingestion-job`
- `dev-etl-job`
- `dev-dlt-medallion-pipeline`
- `dev-reporting-warehouse`

Schedules are **auto-paused** in dev mode — jobs will not run on their cron schedule until you manually trigger them.

### Deploy to staging / prod

```bash
# Staging (runs as the staging service principal)
databricks bundle deploy --target staging

# Production (runs as the prod service principal; grants CAN_MANAGE to data-engineers group)
databricks bundle deploy --target prod
```

### Trigger a job run manually

```bash
# Run the ingestion job on demand in dev
databricks bundle run ingestion_job --target dev

# Run the full ETL job (DLT → notebook → DQ check)
databricks bundle run etl_job --target dev

# Watch the run output in your terminal
databricks bundle run etl_job --target dev --no-wait=false
```

### Tear down a target

```bash
# Destroys all resources created by the bundle in dev (irreversible)
databricks bundle destroy --target dev
```

---

## CI/CD Pipeline

`.github/workflows/deploy.yml` defines a four-stage pipeline:

```
PR / push to main
        │
        ▼
  ┌─────────────┐
  │ unit-tests  │  pip install -e ".[dev]" + pytest tests/unit/
  └──────┬──────┘
         │ on success
         ▼
  ┌──────────────────┐
  │ bundle-validate  │  databricks bundle validate --target dev
  └──────┬───────────┘
         │ on push to main only
         ▼
  ┌────────────────┐
  │ deploy-staging │  databricks bundle deploy --target staging
  └──────┬─────────┘
         │ on version tag (v*.*.*) only
         ▼
  ┌─────────────┐
  │ deploy-prod │  databricks bundle deploy --target prod
  └─────────────┘
```

### GitHub Secrets required

Add these secrets in **Settings → Secrets and variables → Actions**:

| Secret | Used by |
|---|---|
| `DATABRICKS_HOST_DEV` | bundle-validate |
| `DATABRICKS_TOKEN_DEV` | bundle-validate |
| `DATABRICKS_HOST_STAGING` | deploy-staging |
| `DATABRICKS_TOKEN_STAGING` | deploy-staging |
| `DATABRICKS_HOST_PROD` | deploy-prod |
| `DATABRICKS_TOKEN_PROD` | deploy-prod |

### Release workflow

```bash
# Deploy to staging automatically on every merge to main.
# Deploy to prod by pushing a version tag:
git tag v1.2.0
git push origin v1.2.0
```

---

## Configuration Reference

All variables are declared in `databricks.yml` and overridden per target. You can also override any variable at the CLI without editing files:

```bash
databricks bundle deploy --target dev \
  --var catalog=my_test_catalog \
  --var s3_bucket=my-test-bucket
```

| Variable | Default | Description |
|---|---|---|
| `catalog` | `main` | Unity Catalog name |
| `schema` | `my_schema` | Schema (database) name |
| `s3_bucket` | `my-raw-data-bucket` | S3 bucket for raw CSV files and checkpoints |
| `instance_profile_arn` | `arn:aws:iam::123456789012:...` | IAM instance profile for S3 access |
| `spark_version` | `15.4.x-scala2.12` | Databricks Runtime version |
| `node_type_id` | `m5d.large` | EC2 instance type for job clusters |

### Table naming

Tables are published to Unity Catalog using the pattern `<catalog>.<schema>.<table>`:

| Table | Full name (dev) |
|---|---|
| Bronze | `dev_catalog.dev_schema.bronze_events` |
| Silver | `dev_catalog.dev_schema.silver_events` |
| Gold daily | `dev_catalog.dev_schema.gold_daily_summary` |
| Gold users | `dev_catalog.dev_schema.gold_user_metrics` |
