"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import datetime as dt
from pathlib import Path
import csv

def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    folder = Path(landing_dir) / "sales" / business_date.isoformat()
    if not folder.exists():
        return {}
    best_files = {}
    for file in folder.iterdir():
        if not file.is_file():
            continue
        if file.suffix.lower() != ".csv":
            continue
        if file.stat().st_size == 0:
            continue
        name = file.stem
        if "_v" in name.lower():
            parts = name.lower().rsplit("_v", 1)
            store_id = parts[0].upper()
            if not parts[1].isdigit():
                continue
            version = int(parts[1])
        else:
            store_id = name.upper()
            version = 1
        if not store_id:
            continue
        old_version, old_file = best_files.get(store_id, (0, None))
        if version > old_version:
            best_files[store_id] = (version, file)
    result = {}
    for store_id, (version, file) in best_files.items():
        result[store_id] = file
    return result


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    stores_file = Path(landing_dir) / "stores.csv"
    if not stores_file.exists():
        return []
    expected = []
    with open(stores_file, "r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        for row in reader:
            store_id = row["store_id"].strip().upper()
            opened_on = dt.date.fromisoformat(row["opened_on"].strip())
            closed_on_text = row["closed_on"].strip()
            if closed_on_text:
                closed_on = dt.date.fromisoformat(closed_on_text)
            else:
                closed_on = None
            if opened_on <= business_date:
                if closed_on is None or business_date < closed_on:
                    expected.append(store_id)
    return sorted(expected)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = expected_stores(landing_dir, business_date)
    if len(expected) == 0:
        return True
    available_files = list_sales_files(landing_dir, business_date)
    loaded_stores = 0
    for store_id in expected:
        if store_id in available_files:
            loaded_stores += 1
    share = loaded_stores / len(expected)
    return share >= min_share
