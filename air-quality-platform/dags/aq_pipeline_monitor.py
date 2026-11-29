
import logging
import os
import socket
from datetime import datetime, timezone, timedelta

import pyodbc
import requests
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator


RUNNER_URL = "http://runner:8000"

# Heartbeat thresholds
POLLER_MAX_AGE_SECONDS = 300
CONSUMER_MAX_AGE_SECONDS = 90

# Warehouse freshness threshold
WAREHOUSE_MAX_AGE_MINUTES = 180
WAREHOUSE_STATION_ID = "6528506"

FRESHNESS_ALERT_STATE_KEY = "aq_walkthru_freshness_alert_state"
FRESHNESS_HEALTHY = "healthy"
FRESHNESS_STALE = "stale"

# Basic network reachability checks
DEPENDENCIES = {
    "Kafka": ("kafka", 9092),
    "MinIO": ("minio", 9000),
    "SQL Server": ("sqlserver", 1433),
}


def send_telegram_message(message):
    """Send a Telegram message and confirm delivery."""

    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")

    if not token or not chat_id:
        logging.error("Telegram credentials are not configured")
        return False

    try:
        response = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": message},
            timeout=15,
        )
        response.raise_for_status()

        if response.json().get("ok"):
            logging.info("Telegram message sent successfully")
            return True

        logging.error("Telegram API did not confirm delivery")
        return False

    except Exception as exc:
        logging.error(
            "Telegram message delivery failed: %s",
            type(exc).__name__,
        )
        return False


def check_tcp_service(name, host, port):
    try:
        with socket.create_connection(
            (host, port),
            timeout=3,
        ):
            logging.info("%s TCP endpoint is reachable", name)

    except OSError as exc:
        raise RuntimeError(
            f"{name} is not reachable: {type(exc).__name__}"
        )


def heartbeat_age(timestamp_value):
    if not timestamp_value:
        raise RuntimeError("Heartbeat timestamp is missing")

    timestamp = datetime.fromisoformat(timestamp_value)

    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)

    age = (
        datetime.now(timezone.utc) - timestamp
    ).total_seconds()

    return age


def check_warehouse_freshness():
    password = os.environ.get("MSSQL_SA_PASSWORD")

    if not password:
        raise RuntimeError(
            "MSSQL_SA_PASSWORD environment variable is missing"
        )

    connection_string = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        "SERVER=sqlserver,1433;"
        "DATABASE=AirQuality;"
        "UID=sa;"
        f"PWD={password};"
        "Encrypt=yes;"
        "TrustServerCertificate=yes;"
        "Connection Timeout=5"
    )

    query = """
        SELECT
            MAX(f.TimestampUTC) AS LatestReadingUTC,
            DATEDIFF(
                MINUTE,
                MAX(f.TimestampUTC),
                SYSUTCDATETIME()
            ) AS AgeMinutes
        FROM dbo.FactReading f
        JOIN dbo.DimSource s
            ON f.SourceId = s.SourceId
        WHERE s.Kind = 'observed'
          AND f.StationId = ?;
    """

    connection = None

    try:
        connection = pyodbc.connect(connection_string)
        row = connection.cursor().execute(
            query,
            WAREHOUSE_STATION_ID,
        ).fetchone()

    except Exception as exc:
        raise RuntimeError(
            f"Warehouse freshness query failed: {type(exc).__name__}"
        ) from exc

    finally:
        if connection is not None:
            connection.close()

    latest_reading = row[0]
    age_minutes = row[1]

    alert_state = Variable.get(
        FRESHNESS_ALERT_STATE_KEY,
        default_var=FRESHNESS_HEALTHY,
    ).strip().lower()

    if latest_reading is None or age_minutes is None:

        if alert_state != FRESHNESS_STALE:
            message = (
                "AIR QUALITY DATA ALERT\n\n"
                "Status: NO READINGS FOUND\n"
                f"Station ID: {WAREHOUSE_STATION_ID}\n\n"
                "No observed readings are available in the warehouse."
            )

            if send_telegram_message(message):
                Variable.set(
                    FRESHNESS_ALERT_STATE_KEY,
                    FRESHNESS_STALE,
                )

        raise RuntimeError(
            f"No observed warehouse readings found for station "
            f"{WAREHOUSE_STATION_ID}"
        )

    logging.info(
        "Warehouse freshness: station=%s latest_reading_utc=%s "
        "age_minutes=%s threshold_minutes=%s",
        WAREHOUSE_STATION_ID,
        latest_reading,
        age_minutes,
        WAREHOUSE_MAX_AGE_MINUTES,
    )

    if age_minutes > WAREHOUSE_MAX_AGE_MINUTES:

        if alert_state != FRESHNESS_STALE:
            message = (
                "AIR QUALITY DATA ALERT\n\n"
                "Status: STALE\n"
                f"Station ID: {WAREHOUSE_STATION_ID}\n"
                f"Latest reading UTC: {latest_reading}\n"
                f"Data age: {age_minutes} minutes\n"
                f"Allowed maximum: {WAREHOUSE_MAX_AGE_MINUTES} minutes\n\n"
                "Live observed readings are delayed."
            )

            if send_telegram_message(message):
                Variable.set(
                    FRESHNESS_ALERT_STATE_KEY,
                    FRESHNESS_STALE,
                )

        else:
            logging.warning(
                "Freshness alert already active; duplicate suppressed"
            )

        raise RuntimeError(
            f"Warehouse data is stale: {age_minutes} minutes old "
            f"(maximum allowed: {WAREHOUSE_MAX_AGE_MINUTES})"
        )

    if alert_state == FRESHNESS_STALE:
        message = (
            "AIR QUALITY DATA RECOVERED\n\n"
            "Status: HEALTHY\n"
            f"Station ID: {WAREHOUSE_STATION_ID}\n"
            f"Latest reading UTC: {latest_reading}\n"
            f"Current data age: {age_minutes} minutes\n\n"
            "Live observed readings are fresh again."
        )

        if send_telegram_message(message):
            Variable.set(
                FRESHNESS_ALERT_STATE_KEY,
                FRESHNESS_HEALTHY,
            )
            logging.info("Freshness recovery notification confirmed")
        else:
            logging.error(
                "Recovery notification failed; stale state retained"
            )


def check_pipeline():
    # Check the latest warehouse reading first.
    check_warehouse_freshness()

    # 1. Check Runner API and read-only status endpoint.
    response = requests.get(
        RUNNER_URL + "/status",
        timeout=10,
    )
    response.raise_for_status()

    status = response.json()

    # 2. Check Poller heartbeat.
    poller = status.get("poller") or {}

    poller_age = heartbeat_age(
        poller.get("last_attempt")
    )

    if poller_age > POLLER_MAX_AGE_SECONDS:
        raise RuntimeError(
            f"Poller heartbeat is stale: "
            f"{poller_age:.0f} seconds"
        )

    if poller.get("status") == "error":
        raise RuntimeError("Poller reported an error")

    # 3. Check Consumer heartbeat.
    consumer = status.get("consumer") or {}
    consumer_heartbeat = consumer.get("heartbeat") or {}

    consumer_age = heartbeat_age(
        consumer_heartbeat.get("last_heartbeat")
    )

    if consumer_age > CONSUMER_MAX_AGE_SECONDS:
        raise RuntimeError(
            f"Consumer heartbeat is stale: "
            f"{consumer_age:.0f} seconds"
        )

    connection = consumer.get("connection") or {}

    if connection.get("status") != "connected":
        raise RuntimeError(
            "Consumer is not reporting a connected state"
        )

    # 4. Check processing queue without triggering processing.
    queue = status.get("processing_queue") or {}

    logging.info(
        "Processing queue: requested=%s completed=%s pending=%s",
        queue.get("requested_generation"),
        queue.get("completed_generation"),
        queue.get("pending"),
    )

    if queue.get("pending"):
        logging.warning(
            "Processing queue has pending work"
        )

    # 5. Check infrastructure network reachability.
    for name, (host, port) in DEPENDENCIES.items():
        check_tcp_service(name, host, port)

    # 6. Warehouse freshness was checked at the beginning.

    # 7. Report last processed Kafka message if available.
    last_message = consumer.get("last_message")

    if last_message:
        logging.info(
            "Last Kafka message processed: %s",
            last_message.get("timestamp"),
        )
    else:
        logging.info(
            "No Kafka message has been processed yet"
        )

    logging.info(
        "Pipeline monitoring checks completed successfully"
    )
def telegram_failure_alert(context):
    """Send generic alerts; freshness errors have their own alert."""

    exception = context.get("exception")

    if exception is not None and (
        "Warehouse data is stale:" in str(exception)
        or "No observed warehouse readings found for station"
        in str(exception)
    ):
        logging.info(
            "Generic Telegram alert suppressed; "
            "dedicated freshness alert handles this condition"
        )
        return

    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")

    if not token or not chat_id:
        logging.error(
            "Telegram alert skipped: credentials are not configured"
        )
        return

    task_instance = context.get("task_instance")

    dag_id = task_instance.dag_id if task_instance else "Unknown"
    task_id = task_instance.task_id if task_instance else "Unknown"
    run_id = context.get("run_id", "Unknown")

    error_type = (
        type(exception).__name__
        if exception
        else "Unknown error"
    )

    message = (
        "🚨 AIR QUALITY PIPELINE ALERT\n\n"
        "Status: FAILED ❌\n"
        f"DAG: {dag_id}\n"
        f"Task: {task_id}\n"
        f"Run: {run_id}\n"
        f"Error Type: {error_type}"
    )

    try:
        response = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": message,
            },
            timeout=15,
        )

        response.raise_for_status()

        if response.json().get("ok"):
            logging.info("Telegram failure alert sent successfully")
        else:
            logging.error("Telegram API did not confirm alert delivery")

    except Exception as exc:
        # Do not log the exception text because it may contain the bot URL.
        logging.error(
            "Telegram failure alert could not be sent: %s",
            type(exc).__name__,
        )

with DAG(
    dag_id="aq_pipeline_monitor",
    description="Read-only monitoring for the Air Quality pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["air-quality", "monitoring"],
) as dag:

    monitor_pipeline = PythonOperator(on_failure_callback=telegram_failure_alert,
        task_id="check_pipeline_health",
        python_callable=check_pipeline,
        execution_timeout=timedelta(minutes=2),
        retries=0,
    )
