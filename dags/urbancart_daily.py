"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report. Requirements: TASKS.md, T8-T10.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report

Useful imports (Airflow 3):
    import pendulum
    from airflow.sdk import DAG, task, Variable
    from airflow.exceptions import AirflowFailException
    from airflow.providers.standard.sensors.python import PythonSensor
    from airflow.providers.postgres.hooks.postgres import PostgresHook

Your pipeline code is the `urbancart` package in include/ (it's on PYTHONPATH):
    from urbancart import files, transform, warehouse, report
"""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pendulum
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException


def _business_date(logical_date) -> dt.date:
    """Run 6-dekabr 06:00 -> business day 5-dekabr."""
    return logical_date.in_timezone("Asia/Tashkent").date() - dt.timedelta(days=1)


def _sales_ready_check(**context):
    from airflow.sdk import Variable
    from urbancart import files
    business_date = _business_date(context["logical_date"])
    landing_dir = Variable.get(
        "urbancart_landing_dir",
        default="/opt/airflow/data/landing"
    )
    min_share = float(
        Variable.get(
            "urbancart_min_store_share",
            default="0.8"
        )
    )
    return files.sales_ready(
        landing_dir,
        business_date,
        min_share
    )


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(
        2026, 12, 2, 0, 0,
        tz="Asia/Tashkent"
    ),
    end_date=pendulum.datetime(
        2026, 12, 15, 6, 0,
        tz="Asia/Tashkent"
    ),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    tags=["urbancart"],
) as dag:

    @task(task_id="create_tables")
    def create_tables_task():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import warehouse
        hook = PostgresHook(postgres_conn_id="urbancart_dw")
        conn = hook.get_conn()
        try:
            warehouse.create_tables(conn)
        finally:
            conn.close()

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=_sales_ready_check,
        mode="reschedule",
        poke_interval=600,
        timeout=10800,
    )

    @task(task_id="load_sales")
    def load_sales_task():
        from airflow.sdk import Variable
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import files, transform, warehouse
        context = get_current_context()
        business_date = _business_date(context["logical_date"])
        landing_dir = Variable.get(
            "urbancart_landing_dir",
            default="/opt/airflow/data/landing"
        )
        expected = set(
            files.expected_stores(landing_dir, business_date)
        )
        sales_files = files.list_sales_files(
            landing_dir,
            business_date
        )
        catalog = transform.load_catalog(landing_dir)
        batches = {}
        for store_id, path in sales_files.items():
            if store_id not in expected:
                continue
            batch = transform.read_sales_file(
                path,
                business_date,
                catalog
            )
            batches[store_id] = batch
        hook = PostgresHook(postgres_conn_id="urbancart_dw")
        conn = hook.get_conn()
        try:
            warehouse.load_sales(
                conn,
                business_date,
                batches
            )
            cursor = conn.cursor()
            try:
                cursor.execute(
                    """
                    SELECT COALESCE(SUM(rows_loaded), 0)
                    FROM urbancart.load_audit
                    WHERE business_date = %s
                    """,
                    (business_date,)
                )
                rows_loaded = cursor.fetchone()[0]
            finally:
                cursor.close()
        finally:
            conn.close()
        return {
            "business_date": business_date.isoformat(),
            "stores": len(batches),
            "rows_loaded": rows_loaded,
        }

    @task(task_id="check_quality")
    def check_quality_task():
        from airflow.sdk import Variable
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import warehouse
        context = get_current_context()
        business_date = _business_date(context["logical_date"])
        max_reject_rate = float(
            Variable.get(
                "urbancart_max_reject_rate",
                default="0.05"
            )
        )
        hook = PostgresHook(postgres_conn_id="urbancart_dw")
        conn = hook.get_conn()
        try:
            problems = warehouse.check_quality(
                conn,
                business_date,
                max_reject_rate
            )
        finally:
            conn.close()

        if problems:
            raise AirflowFailException(
                f"Data quality failed: {problems}"
            )

    @task(task_id="build_daily_summary")
    def build_daily_summary_task():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import warehouse
        context = get_current_context()
        business_date = _business_date(context["logical_date"])
        hook = PostgresHook(postgres_conn_id="urbancart_dw")
        conn = hook.get_conn()
        try:
            warehouse.build_daily_summary(
                conn,
                business_date
            )
        finally:
            conn.close()

    @task(task_id="write_report")
    def write_report_task():
        from airflow.sdk import Variable
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import files, report
        context = get_current_context()
        business_date = _business_date(context["logical_date"])
        landing_dir = Variable.get(
            "urbancart_landing_dir",
            default="/opt/airflow/data/landing"
        )
        reports_dir = Variable.get(
            "urbancart_reports_dir",
            default="/opt/airflow/reports"
        )
        expected = files.expected_stores(
            landing_dir,
            business_date
        )
        sales_files = files.list_sales_files(
            landing_dir,
            business_date
        )
        hook = PostgresHook(postgres_conn_id="urbancart_dw")
        conn = hook.get_conn()
        try:
            report_data = report.build_report(
                conn,
                business_date,
                expected,
                sales_files
            )
        finally:
            conn.close()
        reports_path = Path(reports_dir)
        reports_path.mkdir(parents=True, exist_ok=True)
        report_file = reports_path / f"{business_date.isoformat()}.json"
        with report_file.open("w", encoding="utf-8") as f:
            json.dump(
                report_data,
                f,
                ensure_ascii=False,
                indent=2
            )

    create_tables = create_tables_task()
    load = load_sales_task()
    quality = check_quality_task()
    summary = build_daily_summary_task()
    write = write_report_task()
    [wait_for_sales, create_tables] >> load
    load >> quality >> summary >> write
