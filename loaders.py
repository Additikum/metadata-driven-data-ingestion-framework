
import sqlite3
import re
from pathlib import Path
from datetime import datetime


BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "ingestion.db"

ALLOWED_TYPES = {"INTEGER", "REAL", "TEXT"}


def validate_identifier(name):
    """Prevent unsafe SQL table or column names."""

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"Invalid SQL identifier: {name}")

    return name


def get_column_mappings(cursor, pipeline_id):
    """Read column mappings from metadata."""

    cursor.execute("""
                   SELECT source_column, target_column, data_type
                   FROM column_mapping
                   WHERE pipeline_id = ?
                   ORDER BY mapping_id
                   """, (pipeline_id,))

    mappings = cursor.fetchall()

    if not mappings:
        raise ValueError(
            f"No column mappings found for pipeline {pipeline_id}"
        )

    for source, target, data_type in mappings:
        validate_identifier(source)
        validate_identifier(target)

        if data_type.upper() not in ALLOWED_TYPES:
            raise ValueError(
                f"Unsupported data type: {data_type}"
            )

    return mappings


def convert_value(value, data_type):
    """Convert incoming CSV values to the mapped database type."""

    data_type = data_type.upper()

    if value is None or str(value).strip() == "":
        raise ValueError("Cannot load an empty value")

    if data_type == "INTEGER":
        return int(value)

    if data_type == "REAL":
        return float(value)

    return str(value)


def create_target_table(cursor, target_table, mappings):
    """Create a staging table if it does not already exist."""

    validate_identifier(target_table)

    column_definitions = []

    for source, target, data_type in mappings:
        column_definitions.append(
            f'"{target}" {data_type.upper()}'
        )

    create_sql = f"""
        CREATE TABLE IF NOT EXISTS "{target_table}" (
            {", ".join(column_definitions)}
        )
    """

    cursor.execute(create_sql)


def load_records(records, pipeline_id, target_table):
    """Perform a FULL load by replacing all target records."""

    connection = sqlite3.connect(DB_PATH)

    try:
        cursor = connection.cursor()

        mappings = get_column_mappings(cursor, pipeline_id)

        create_target_table(
            cursor,
            target_table,
            mappings
        )

        target_columns = [
            target for source, target, data_type in mappings
        ]

        quoted_columns = ", ".join(
            f'"{column}"' for column in target_columns
        )

        placeholders = ", ".join(
            "?" for column in target_columns
        )

        insert_sql = f"""
            INSERT INTO "{target_table}"
            ({quoted_columns})
            VALUES ({placeholders})
        """

        prepared_records = []

        for record in records:
            values = []

            for source, target, data_type in mappings:
                values.append(
                    convert_value(record[source], data_type)
                )

            prepared_records.append(tuple(values))

        cursor.execute("BEGIN")

        cursor.execute(
            f'DELETE FROM "{target_table}"'
        )

        if prepared_records:
            cursor.executemany(
                insert_sql,
                prepared_records
            )

        connection.commit()

        print(
            f"Successfully loaded {len(prepared_records)} records"
        )
        print(f"Target table: {target_table}")

        return len(prepared_records)

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


def load_incremental_records(
        records,
        pipeline_id,
        target_table,
        primary_key_column,
        watermark_column
):
    """
    Incremental upsert:
    1. Scan all source records.
    2. Insert new primary keys.
    3. Update changed records.
    4. Skip unchanged records.
    5. Update watermark in the same transaction.
    """

    validate_identifier(target_table)
    validate_identifier(primary_key_column)
    validate_identifier(watermark_column)

    if not records:
        print("No source records available.")
        return 0

    connection = sqlite3.connect(
        DB_PATH,
        timeout=30
    )

    try:
        cursor = connection.cursor()

        # Step 1: Read mappings
        mappings = get_column_mappings(
            cursor,
            pipeline_id
        )

        source_columns = [
            source for source, target, data_type in mappings
        ]

        target_columns = [
            target for source, target, data_type in mappings
        ]

        mapping_by_source = {
            source: (target, data_type)
            for source, target, data_type in mappings
        }

        if primary_key_column not in mapping_by_source:
            raise ValueError(
                f"Primary key {primary_key_column} "
                "is not present in column mappings"
            )

        if watermark_column not in mapping_by_source:
            raise ValueError(
                f"Watermark column {watermark_column} "
                "is not present in column mappings"
            )

        target_key_column = mapping_by_source[
            primary_key_column
        ][0]

        target_watermark_column = mapping_by_source[
            watermark_column
        ][0]

        # Step 2: Prepare and convert all incoming records
        prepared_records = []
        seen_keys = set()
        watermark_values = []

        for record in records:

            converted_record = {}

            for source, target, data_type in mappings:
                converted_record[target] = convert_value(
                    record[source],
                    data_type
                )

            key_value = converted_record[target_key_column]

            # Reject duplicate primary keys in the same CSV batch
            if key_value in seen_keys:
                raise ValueError(
                    f"Duplicate primary key found in source: {key_value}"
                )

            seen_keys.add(key_value)

            watermark_value = converted_record[
                target_watermark_column
            ]

            watermark_values.append(str(watermark_value))

            prepared_records.append(converted_record)

        # ISO-formatted dates such as YYYY-MM-DD can be
        # compared lexicographically.
        new_watermark = max(watermark_values)

        # Step 3: Start an explicit write transaction
        cursor.execute("BEGIN IMMEDIATE")

        # Create target table if necessary
        create_target_table(
            cursor,
            target_table,
            mappings
        )

        # Step 4: Create a unique index on the target primary key.
        # This also detects duplicate keys already in the target table.
        index_name = (
            f"ux_{target_table}_{target_key_column}"
        )

        validate_identifier(index_name)

        cursor.execute(f"""
            CREATE UNIQUE INDEX IF NOT EXISTS "{index_name}"
            ON "{target_table}" ("{target_key_column}")
        """)

        # Step 5: Build an UPSERT statement
        quoted_columns = ", ".join(
            f'"{column}"' for column in target_columns
        )

        placeholders = ", ".join(
            "?" for column in target_columns
        )

        non_key_columns = [
            column for column in target_columns
            if column != target_key_column
        ]

        if non_key_columns:

            update_clause = ", ".join(
                f'"{column}" = excluded."{column}"'
                for column in non_key_columns
            )

            # Update only when at least one non-key value changes
            change_conditions = " OR ".join(
                f'"{target_table}"."{column}" '
                f'IS NOT excluded."{column}"'
                for column in non_key_columns
            )

            upsert_sql = f"""
                INSERT INTO "{target_table}"
                ({quoted_columns})
                VALUES ({placeholders})

                ON CONFLICT ("{target_key_column}")
                DO UPDATE SET
                    {update_clause}
                WHERE {change_conditions}
            """

        else:

            upsert_sql = f"""
                INSERT INTO "{target_table}"
                ({quoted_columns})
                VALUES ({placeholders})
                ON CONFLICT ("{target_key_column}")
                DO NOTHING
            """

        # Step 6: Insert new records and update changed records
        processed_count = 0

        for record in prepared_records:

            values = tuple(
                record[column]
                for column in target_columns
            )

            cursor.execute(upsert_sql, values)

            # SQLite rowcount is 1 for insert/update,
            # and 0 when the existing record is unchanged.
            processed_count += max(cursor.rowcount, 0)

        # Step 7: Update watermark in the SAME transaction
        cursor.execute("""
                       INSERT INTO ingestion_watermark
                       (
                           pipeline_id,
                           last_processed_value,
                           updated_at
                       )
                       VALUES (?, ?, ?)

                           ON CONFLICT(pipeline_id)
            DO UPDATE SET
                           last_processed_value =
                                              CASE
                                              WHEN excluded.last_processed_value >
                                              ingestion_watermark.last_processed_value
                                              THEN excluded.last_processed_value
                                              ELSE ingestion_watermark.last_processed_value
                       END,
                updated_at = excluded.updated_at
                       """, (
                           pipeline_id,
                           new_watermark,
                           datetime.now().isoformat(timespec="seconds")
                       ))

        # Step 8: Commit target changes and watermark together
        connection.commit()

        print(
            f"Incrementally applied {processed_count} changed records"
        )
        print(
            f"Scanned source records: {len(prepared_records)}"
        )
        print(f"New watermark: {new_watermark}")

        return processed_count

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()
