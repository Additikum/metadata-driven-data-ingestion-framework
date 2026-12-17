
import sqlite3
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "ingestion.db"


def get_column_mappings(pipeline_id):
    """Read column mappings for a pipeline from metadata."""

    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row

    try:
        cursor = connection.cursor()

        cursor.execute("""
                       SELECT source_column, target_column, data_type
                       FROM column_mapping
                       WHERE pipeline_id = ?
                       ORDER BY mapping_id
                       """, (pipeline_id,))

        mappings = [dict(row) for row in cursor.fetchall()]

        if not mappings:
            raise ValueError(
                f"No column mappings found for pipeline {pipeline_id}"
            )

        return mappings

    finally:
        connection.close()


def validate_records(records, pipeline_id):
    """Validate CSV records using metadata-driven column mappings."""

    if not records:
        raise ValueError("Source file contains no records.")

    mappings = get_column_mappings(pipeline_id)

    errors = []

    # Check whether expected columns exist.
    expected_columns = {
        mapping["source_column"] for mapping in mappings
    }

    actual_columns = set(records[0].keys())

    missing_columns = expected_columns - actual_columns

    if missing_columns:
        raise ValueError(
            f"Missing columns: {sorted(missing_columns)}"
        )

    # Validate every record.
    for row_number, record in enumerate(records, start=2):

        for mapping in mappings:
            column = mapping["source_column"]
            data_type = mapping["data_type"].upper()

            value = record.get(column)

            if value is None or str(value).strip() == "":
                errors.append(
                    f"Row {row_number}: {column} cannot be empty"
                )
                continue

            try:
                if data_type == "INTEGER":
                    int(value)

                elif data_type == "REAL":
                    float(value)

                elif data_type == "TEXT":
                    str(value)

                else:
                    errors.append(
                        f"Unsupported data type: {data_type}"
                    )

            except ValueError:
                errors.append(
                    f"Row {row_number}: {column} "
                    f"must be {data_type}, got '{value}'"
                )

    if errors:
        raise ValueError(
            "Data validation failed:\n" + "\n".join(errors)
        )

    return records
