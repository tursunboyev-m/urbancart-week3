"""T7: the daily report that operations reads every morning."""
from __future__ import annotations

import datetime as dt
from pathlib import Path


def build_report(conn, business_date: dt.date, expected: list[str], files: dict[str, Path]) -> dict:
    """T7. Build daily sales report."""
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            SELECT store_id
            FROM urbancart.load_audit
            WHERE business_date = %s
            ORDER BY store_id
            """,
            (business_date,)
        )
        loaded_stores = sorted(row[0] for row in cursor.fetchall())
        expected_stores = sorted(store.upper() for store in expected)
        missing_stores = sorted(
            set(expected_stores) - set(loaded_stores)
        )
        ignored_files = sorted(
            path.name
            for store_id, path in files.items()
            if store_id.upper() not in expected_stores
        )
        cursor.execute(
            """
            SELECT
                COALESCE(SUM(rows_loaded), 0),
                COALESCE(SUM(rows_rejected), 0),
                COALESCE(SUM(duplicates), 0)
            FROM urbancart.load_audit
            WHERE business_date = %s
            """,
            (business_date,)
        )
        rows_loaded, rows_rejected, duplicates = cursor.fetchone()
        cursor.execute(
            """
            SELECT reason, COUNT(*)
            FROM urbancart.rejects
            WHERE business_date = %s
            GROUP BY reason
            ORDER BY reason
            """,
            (business_date,)
        )
        rejects_by_reason = {
            reason: count
            for reason, count in cursor.fetchall()
        }
        cursor.execute(
            """
            SELECT COALESCE(SUM(net_amount), 0)
            FROM urbancart.daily_store_sales
            WHERE business_date = %s
            """,
            (business_date,)
        )
        net_amount = cursor.fetchone()[0]
        conn.commit()
        return {
            "business_date": business_date.isoformat(),
            "expected_stores": expected_stores,
            "loaded_stores": loaded_stores,
            "missing_stores": missing_stores,
            "ignored_files": ignored_files,
            "rows_loaded": int(rows_loaded),
            "rows_rejected": int(rows_rejected),
            "duplicates": int(duplicates),
            "rejects_by_reason": rejects_by_reason,
            "net_amount": f"{net_amount:.2f}"
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
