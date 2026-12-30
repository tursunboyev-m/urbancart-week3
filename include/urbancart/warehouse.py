"""T5-T7: load a business date into the warehouse, build the mart, run the quality checks.
`conn` is a DB-API connection, e.g. PostgresHook(postgres_conn_id="urbancart_dw").get_conn()."""
from __future__ import annotations

import datetime as dt

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS urbancart;
CREATE TABLE IF NOT EXISTS urbancart.sales_lines (
    business_date date          NOT NULL,
    store_id      text          NOT NULL,
    receipt_id    text          NOT NULL,
    line_no       integer       NOT NULL,
    sold_at       timestamptz   NOT NULL,
    sku           text          NOT NULL,
    qty           numeric(10,3) NOT NULL,
    unit_price    numeric(12,2) NOT NULL,
    discount      numeric(4,3)  NOT NULL,
    amount        numeric(14,2) NOT NULL,
    payment       text,
    PRIMARY KEY (store_id, receipt_id, line_no)
);
CREATE INDEX IF NOT EXISTS sales_lines_date ON urbancart.sales_lines (business_date);
CREATE TABLE IF NOT EXISTS urbancart.rejects (
    business_date date    NOT NULL,
    store_id      text    NOT NULL,
    file_name     text    NOT NULL,
    line_number   integer NOT NULL,
    reason        text    NOT NULL
);
CREATE TABLE IF NOT EXISTS urbancart.load_audit (
    business_date date    NOT NULL,
    store_id      text    NOT NULL,
    file_name     text    NOT NULL,
    rows_read     integer NOT NULL,
    rows_loaded   integer NOT NULL,
    rows_rejected integer NOT NULL,
    duplicates    integer NOT NULL,
    loaded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (business_date, store_id)
);
CREATE TABLE IF NOT EXISTS urbancart.daily_store_sales (
    business_date  date          NOT NULL,
    store_id       text          NOT NULL,
    receipts       integer       NOT NULL,
    items          numeric(12,3) NOT NULL,
    gross_amount   numeric(16,2) NOT NULL,
    refunds_amount numeric(16,2) NOT NULL,
    net_amount     numeric(16,2) NOT NULL,
    PRIMARY KEY (business_date, store_id)
);
"""


def create_tables(conn) -> None:
    """Given."""
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)
    conn.commit()


def load_sales(conn, business_date: dt.date, batches: dict) -> None:
    """T5. Write sales_lines, rejects and load_audit for this business day. Safe to re-run;
    one transaction."""
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            DELETE FROM urbancart.sales_lines
            WHERE business_date = %s
            """,
            (business_date,)
        )
        cursor.execute(
            """
            DELETE FROM urbancart.rejects
            WHERE business_date = %s
            """,
            (business_date,)
        )
        cursor.execute(
            """
            DELETE FROM urbancart.load_audit
            WHERE business_date = %s
            """,
            (business_date,)
        )
        for store_id, batch in batches.items():
            for row in batch.rows:

                cursor.execute(
                    """
                    INSERT INTO urbancart.sales_lines (
                        business_date,
                        store_id,
                        receipt_id,
                        line_no,
                        sold_at,
                        sku,
                        qty,
                        unit_price,
                        discount,
                        amount,
                        payment
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        business_date,
                        store_id,
                        row["receipt_id"],
                        row["line_no"],
                        row["sold_at"],
                        row["sku"],
                        row["qty"],
                        row["unit_price"],
                        row["discount"],
                        row["amount"],
                        row["payment"]
                    )
                )
            for line_number, reason in batch.rejects:
                cursor.execute(
                    """
                    INSERT INTO urbancart.rejects (
                        business_date,
                        store_id,
                        file_name,
                        line_number,
                        reason
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        business_date,
                        store_id,
                        batch.file_name,
                        line_number,
                        reason
                    )
                )
            rows_loaded = len(batch.rows)
            rows_rejected = len(batch.rejects)
            cursor.execute(
                """
                INSERT INTO urbancart.load_audit (
                    business_date,
                    store_id,
                    file_name,
                    rows_read,
                    rows_loaded,
                    rows_rejected,
                    duplicates
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    business_date,
                    store_id,
                    batch.file_name,
                    batch.rows_read,
                    rows_loaded,
                    rows_rejected,
                    batch.duplicates
                )
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def build_daily_summary(conn, business_date: dt.date) -> None:
    """T6. (Re)build daily_store_sales for this business day."""
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            DELETE FROM urbancart.daily_store_sales
            WHERE business_date = %s
            """,
            (business_date,)
        )
        cursor.execute(
            """
            INSERT INTO urbancart.daily_store_sales (
                business_date,
                store_id,
                receipts,
                items,
                gross_amount,
                refunds_amount,
                net_amount
            )
            SELECT
                a.business_date,
                a.store_id,
                COUNT(DISTINCT s.receipt_id)
                    FILTER (WHERE s.qty > 0) AS receipts,
                COALESCE(
                    SUM(s.qty) FILTER (WHERE s.qty > 0),
                    0
                ) AS items,
                COALESCE(
                    SUM(s.amount) FILTER (WHERE s.qty > 0),
                    0
                ) AS gross_amount,
                COALESCE(
                    -SUM(s.amount) FILTER (WHERE s.qty < 0),
                    0
                ) AS refunds_amount,
                COALESCE(
                    SUM(s.amount),
                    0
                ) AS net_amount
            FROM urbancart.load_audit AS a
            LEFT JOIN urbancart.sales_lines AS s
                ON s.business_date = a.business_date
                AND s.store_id = a.store_id
            WHERE a.business_date = %s
            GROUP BY
                a.business_date,
                a.store_id

            """,
            (business_date,)
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def check_quality(conn, business_date: dt.date, max_reject_rate: float) -> list[str]:
    """T7. [] when the day is fine, else e.g. ['HIGH_REJECTS:S08'] or ['NO_DATA']."""
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            SELECT
                store_id,
                rows_read,
                rows_rejected
            FROM urbancart.load_audit
            WHERE business_date = %s
            ORDER BY store_id
            """,
            (business_date,)
        )
        rows = cursor.fetchall()
        conn.commit()
        if not rows:
            return ["NO_DATA"]
        problems = []
        for store_id, rows_read, rows_rejected in rows:
            if rows_read == 0:
                continue
            reject_rate = rows_rejected / rows_read
            if reject_rate > max_reject_rate:
                problems.append(f"HIGH_REJECTS:{store_id}")
        return problems
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
