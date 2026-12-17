
import sqlite3
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "ingestion.db"



def get_active_pipelines():
    """Fetch active pipelines and their incremental settings."""

    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row

    try:
        cursor = connection.cursor()

        cursor.execute("""
                       SELECT
                           pipeline_id,
                           pipeline_name,
                           source_type,
                           source_path,
                           target_table,
                           load_type,
                           watermark_column,
                           primary_key_column
                       FROM ingestion_config
                       WHERE is_active = 1
                       ORDER BY pipeline_id
                       """)

        return [dict(row) for row in cursor.fetchall()]

    finally:
        connection.close()


if __name__ == "__main__":
    pipelines = get_active_pipelines()

    print("Available Ingestion Pipelines:")
    print("--------------------------------")

    for pipeline in pipelines:
        print(pipeline)
