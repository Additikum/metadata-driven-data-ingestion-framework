
import csv
import json
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent


def extract_csv(source_path):
    """Extract records from a CSV file."""

    file_path = BASE_DIR / source_path

    if not file_path.exists():
        raise FileNotFoundError(
            f"CSV file not found: {file_path}"
        )

    records = []

    with open(file_path, mode="r", newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        records = list(reader)

    return records


def extract_json(source_path):
    """Extract records from a JSON file."""

    file_path = BASE_DIR / source_path

    if not file_path.exists():
        raise FileNotFoundError(
            f"JSON file not found: {file_path}"
        )

    with open(file_path, mode="r", encoding="utf-8") as file:
        data = json.load(file)

    if not isinstance(data, list):
        raise ValueError(
            "JSON source must contain a list of records."
        )

    for index, record in enumerate(data):
        if not isinstance(record, dict):
            raise ValueError(
                f"JSON record at index {index} must be an object."
            )

    return data
