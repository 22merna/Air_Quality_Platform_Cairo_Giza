
import json
import os
import time
import threading
import logging
import urllib.request
from datetime import datetime, timezone

from kafka import KafkaConsumer
from .infra import put_envelope, log, alert, mark


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def safe_mark(key, value):
    try:
        mark(key, value)
    except Exception as exc:
        logging.exception("Failed to update consumer state")
        log(
            "consumer_state_update_failed",
            key=key,
            error_type=type(exc).__name__,
        )


def heartbeat_worker(stop_event):
    while not stop_event.is_set():
        safe_mark(
            "heartbeat:consumer",
            {
                "last_heartbeat": timestamp(),
            },
        )

        stop_event.wait(20)


def notify_runner(bronze_key):
    runner_url = os.getenv(
        "RUNNER_URL",
        "http://runner:8000",
    )

    request = urllib.request.Request(
        runner_url + "/notify",
        data=b"",
        method="POST",
        headers={
            "Content-Type": "application/json",
        },
    )

    with urllib.request.urlopen(
        request,
        timeout=15,
    ) as response:
        if response.status < 200 or response.status >= 300:
            raise RuntimeError("Runner notification failed")

        result = json.loads(response.read().decode("utf-8"))

    if not result.get("accepted"):
        raise RuntimeError("Runner did not accept notification")

    log(
        "runner_notification_sent",
        bronze_key=bronze_key,
        generation=result.get("generation"),
    )


def main():
    consumer = None
    stop_event = None
    heartbeat_thread = None

    while True:
        try:
            consumer = KafkaConsumer(
                "air-quality.raw",
                bootstrap_servers=os.getenv(
                    "KAFKA_BOOTSTRAP",
                    "kafka:9092",
                ),
                group_id="bronze-writer-v1",
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                max_poll_records=1,
                value_deserializer=lambda x: json.loads(x),
            )

            safe_mark(
                "status:consumer",
                {
                    "status": "connected",
                    "connected_at": timestamp(),
                },
            )

            stop_event = threading.Event()
            heartbeat_thread = threading.Thread(
                target=heartbeat_worker,
                args=(stop_event,),
                daemon=True,
            )
            heartbeat_thread.start()

            for message in consumer:
                # 1. Durable Bronze write.
                key = put_envelope(message.value)

                # 2. Notify Runner before acknowledging Kafka.
                notify_runner(key)

                # 3. Commit only after both operations succeed.
                consumer.commit()

                safe_mark(
                    "last_message:consumer",
                    {
                        "timestamp": timestamp(),
                        "bronze_key": key,
                        "offset": message.offset,
                    },
                )

                log(
                    "kafka_to_bronze",
                    bronze_key=key,
                    offset=message.offset,
                )

        except Exception as exc:
            log(
                "consumer_failed",
                error_type=type(exc).__name__,
            )

            safe_mark(
                "status:consumer",
                {
                    "status": "error",
                    "last_error": type(exc).__name__,
                    "last_error_at": timestamp(),
                },
            )

            try:
                alert(
                    "Kafka Bronze consumer retrying after "
                    + type(exc).__name__
                )
            except Exception:
                pass

        finally:
            if stop_event is not None:
                stop_event.set()

            if heartbeat_thread is not None:
                heartbeat_thread.join(timeout=3)

            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass

            consumer = None
            stop_event = None
            heartbeat_thread = None

        time.sleep(10)


if __name__ == "__main__":
    main()
