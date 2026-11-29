
import logging
import os
import time
from datetime import datetime, timezone

from .ingest import poll
from .infra import log, alert, mark, get


def update_heartbeat(status, **fields):
    """Update poller health state without interrupting polling."""
    try:
        current = get("heartbeat:poller") or {}

        current.update({
            "status": status,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        })

        current.update(fields)

        mark("heartbeat:poller", current)

    except Exception as exc:
        logging.exception("Failed to update poller heartbeat")
        log(
            "poller_heartbeat_failed",
            error_type=type(exc).__name__,
        )


def main():
    interval = int(
        os.getenv("OPENAQ_POLL_INTERVAL_SECONDS", "60")
    )

    if interval < 30:
        raise ValueError(
            "OPENAQ_POLL_INTERVAL_SECONDS must be at least 30"
        )

    logging.basicConfig(level=logging.INFO)

    logging.info(
        "OpenAQ continuous poller started; interval=%s seconds",
        interval,
    )

    while True:
        started = time.monotonic()

        attempt_time = datetime.now(timezone.utc).isoformat()

        update_heartbeat(
            "running",
            last_attempt=attempt_time,
        )

        batch_id = (
            "openaq-stream-"
            + datetime.now(timezone.utc).strftime(
                "%Y%m%dT%H%M%S"
            )
        )

        try:
            poll(batch_id)

            success_time = datetime.now(timezone.utc).isoformat()

            update_heartbeat(
                "healthy",
                last_success=success_time,
            )

            elapsed = time.monotonic() - started

            log(
                "openaq_stream_poll_completed",
                batch_id=batch_id,
                duration_seconds=round(elapsed, 2),
                interval_seconds=interval,
            )

            logging.info(
                "Polling cycle completed in %.2f seconds",
                elapsed,
            )

        except Exception as exc:
            logging.exception("OpenAQ polling cycle failed")

            update_heartbeat(
                "error",
                last_error=type(exc).__name__,
                last_error_at=datetime.now(timezone.utc).isoformat(),
            )

            try:
                log(
                    "openaq_stream_poll_failed",
                    batch_id=batch_id,
                    error_type=type(exc).__name__,
                )

                alert(
                    "OpenAQ continuous poller failed: "
                    + type(exc).__name__
                )

            except Exception:
                logging.exception("Failed to report polling error")

        elapsed = time.monotonic() - started
        time.sleep(max(1, interval - elapsed))


if __name__ == "__main__":
    main()
