
import sqlite3
from datetime import datetime
from pathlib import Path

from .metadata_reader import get_active_pipelines
from .extractors import extract_csv
from .validators import validate_records
from .loaders import load_records, load_incremental_records


BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "ingestion.db"


def current_timestamp():
    return datetime.now().isoformat(timespec="seconds")


def start_audit(pipeline_id):
    """Create an audit entry when a pipeline starts."""

    connection = sqlite3.connect(DB_PATH)

    try:
        cursor = connection.cursor()

        cursor.execute("""
                       INSERT INTO ingestion_audit
                           (pipeline_id, start_time, records_processed, status)
                       VALUES (?, ?, ?, ?)
                       """, (
                           pipeline_id,
                           current_timestamp(),
                           0,
                           "RUNNING"
                       ))

        execution_id = cursor.lastrowid
        connection.commit()

        return execution_id

    finally:
        connection.close()


def finish_audit(
        execution_id,
        records_processed,
        status,
        error_message=None
):
    """Update audit entry after pipeline execution."""

    connection = sqlite3.connect(DB_PATH)

    try:
        cursor = connection.cursor()

        cursor.execute("""
                       UPDATE ingestion_audit
                       SET end_time = ?,
                           records_processed = ?,
                           status = ?,
                           error_message = ?
                       WHERE execution_id = ?
                       """, (
                           current_timestamp(),
                           records_processed,
                           status,
                           error_message,
                           execution_id
                       ))

        connection.commit()

    finally:
        connection.close()


def run_pipeline(pipeline):
    """Execute one ingestion pipeline."""

    pipeline_id = pipeline["pipeline_id"]
    pipeline_name = pipeline["pipeline_name"]

    print("\n" + "=" * 50)
    print(f"Starting pipeline: {pipeline_name}")
    print("=" * 50)

    execution_id = start_audit(pipeline_id)

    try:

        # Step 1: Extract
        source_type = pipeline["source_type"].upper()

        if source_type != "CSV":
            raise ValueError(
                f"Unsupported source type: {source_type}"
            )

        records = extract_csv(pipeline["source_path"])

        print(f"Extracted records: {len(records)}")

        # Step 2: Validate
        validated_records = validate_records(
            records,
            pipeline_id
        )

        print("Validation successful!")

        # Step 3: Load
        load_type = pipeline["load_type"].upper()

        if load_type == "FULL":

            load_records(
                validated_records,
                pipeline_id,
                pipeline["target_table"]
            )

            processed_count = len(validated_records)

        elif load_type == "INCREMENTAL":

            processed_count = load_incremental_records(
                validated_records,
                pipeline_id,
                pipeline["target_table"],
                pipeline["primary_key_column"],
                pipeline["watermark_column"]
            )

        else:
            raise ValueError(
                f"Unsupported load type: {load_type}"
            )

        # Step 4: Mark audit as successful
        finish_audit(
            execution_id,
            processed_count,
            "SUCCESS"
        )

        print(f"Pipeline {pipeline_name} completed successfully!")

        return True

    except Exception as error:

        # Mark audit as failed
        finish_audit(
            execution_id,
            0,
            "FAILED",
            str(error)
        )

        print(f"Pipeline {pipeline_name} failed!")
        print(f"Reason: {error}")

        return False


def run_all_pipelines():
    """Execute all active ingestion pipelines."""

    pipelines = get_active_pipelines()

    if not pipelines:
        print("No active pipelines found.")
        return

    print(f"Found {len(pipelines)} active pipelines.")

    successful = 0
    failed = 0

    for pipeline in pipelines:

        result = run_pipeline(pipeline)

        if result:
            successful += 1
        else:
            failed += 1

    print("\n" + "=" * 50)
    print("INGESTION EXECUTION SUMMARY")
    print("=" * 50)

    print(f"Total pipelines: {len(pipelines)}")
    print(f"Successful: {successful}")
    print(f"Failed: {failed}")
