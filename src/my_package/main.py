"""Entry points for the Databricks Asset Bundle wheel tasks.

Each function maps to an `entry_point` in the job YAML resources:
  - `ingest`   -> ingestion_job.yml  (python_wheel_task)
  - `validate` -> etl_job.yml        (data_quality_check task)
"""

from __future__ import annotations

import argparse
import sys


def ingest() -> None:
    """CLI entry point: run the standalone Autoloader ingestion job.

    Named parameters are injected by Databricks via the job task definition.
    Falls back to argparse defaults for local testing.

    Usage (by Databricks runtime):
        ingest --source_path s3://... --catalog ... --schema ... --checkpoint_base ...
    """
    parser = argparse.ArgumentParser(description="Autoloader CSV ingestion job.")
    parser.add_argument("--source_path", required=True, help="S3 path to raw CSV files.")
    parser.add_argument("--catalog", required=True, help="Unity Catalog name.")
    parser.add_argument("--schema", required=True, help="Schema (database) name.")
    parser.add_argument(
        "--checkpoint_base",
        required=True,
        help="Base S3 path for Autoloader checkpoints and schema inference.",
    )
    args = parser.parse_args()

    from my_package.ingestion.autoloader import run_autoloader_ingest
    from my_package.utils.config import JobConfig

    config = JobConfig(
        source_path=args.source_path,
        catalog=args.catalog,
        schema=args.schema,
        checkpoint_base=args.checkpoint_base,
    )
    run_autoloader_ingest(config)


def validate() -> None:
    """CLI entry point: run data quality checks against gold tables.

    Usage (by Databricks runtime):
        validate --catalog ... --schema ...
    """
    parser = argparse.ArgumentParser(description="Gold-layer data quality validation.")
    parser.add_argument("--catalog", required=True, help="Unity Catalog name.")
    parser.add_argument("--schema", required=True, help="Schema (database) name.")
    args = parser.parse_args()

    from my_package.transformations.transforms import run_dq_validation

    run_dq_validation(catalog=args.catalog, schema=args.schema)


if __name__ == "__main__":
    # Allow running as `python -m my_package.main ingest ...` for local testing.
    commands = {"ingest": ingest, "validate": validate}
    if len(sys.argv) < 2 or sys.argv[1] not in commands:
        print(f"Usage: python -m my_package.main [{' | '.join(commands)}] [args...]")
        sys.exit(1)

    command = sys.argv.pop(1)
    commands[command]()
